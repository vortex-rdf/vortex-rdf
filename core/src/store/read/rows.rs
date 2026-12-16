//! The row/code read surface: the one base-row seam every row reader goes
//! through ([`BaseRead`]), code columns, and the selected-rows plumbing the
//! serialization and compaction paths share.

use std::borrow::Cow;

use crate::error::{Result, VortexRdfError};
#[cfg(feature = "file-io")]
use crate::store::FileBase;
use crate::store::RawQuad;
use crate::store::array::{rechunk, with_subject_stamp};
#[cfg(feature = "file-io")]
use crate::store::read::chunks::cut_each;
use crate::store::read::chunks::{RowChunkStream, extract_codes};
#[cfg(feature = "file-io")]
use crate::store::read::file_plan::{CollectedPlan, masked_codes};
use crate::store::read::served::{MemoryRead, ReadShape};
use crate::store::resident::CodeAccess;
#[cfg(feature = "file-io")]
use crate::store::scan::file_scans;
use crate::store::scan::gather::{self, gather_live};
#[cfg(feature = "file-io")]
use crate::store::scan::read_plan::ExactRead;
use crate::store::schema::{self, QuadColumn, RowId, TermCode};
use crate::store::view::selection::SelectedRows;
use crate::store::{Backend, MemoryBase};

use futures::stream::{self, StreamExt};
use vortex_array::ArrayRef;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_buffer::Buffer;

#[cfg(feature = "file-io")]
use vortex_layout::scan::scan_builder::ScanBuilder;

use crate::observe::observe;
use crate::store::VortexRdfStore;

/// A view's base rows as [`base_read`](VortexRdfStore::base_read) reads
/// them: already read, or the scan that reads them.
pub(in crate::store) enum BaseRead {
    /// The rows, gathered in memory or read from the file by id.
    Rows(ArrayRef),
    /// The restricted scan of the file, to run split by split.
    #[cfg(feature = "file-io")]
    Scan(Box<ScanBuilder<ArrayRef>>),
}

impl BaseRead {
    /// The rows as one array, the scan run to completion.
    pub(in crate::store) async fn collect(self) -> Result<ArrayRef> {
        match self {
            BaseRead::Rows(rows) => Ok(rows),
            #[cfg(feature = "file-io")]
            BaseRead::Scan(scan) => file_scans::read_all_rows(*scan).await,
        }
    }

    /// The rows in chunks of at most `batch_rows` rows, in row order: slices
    /// of the rows, or the scan's chunks each cut to the cap, every slice cut
    /// when its chunk is pulled; a chunk's read error, or a slice's, carried
    /// as its error item.
    pub(in crate::store) fn chunks(self, batch_rows: usize) -> Result<RowChunkStream> {
        match self {
            BaseRead::Rows(rows) => Ok(stream::iter(rechunk(rows, batch_rows)).boxed()),
            #[cfg(feature = "file-io")]
            BaseRead::Scan(scan) => Ok(cut_each(file_scans::stream_rows(*scan)?, move |chunk| {
                rechunk(chunk, batch_rows)
            })),
        }
    }
}

/// The codes at `ids` of each of the four code primitives `prims`, in the
/// order of `ids`: one gather per column. Called column by column rather
/// than mapped over the columns, so that each gather stays a loop of its
/// own: mapped, it can be inlined into the array map's iteration, at 9 %
/// more instructions.
pub(in crate::store) fn gather_codes(
    prims: &[PrimitiveArray; 4],
    ids: &[RowId],
) -> [Buffer<TermCode>; 4] {
    observe!(CodeGather { all_four: true });
    let [s, p, o, g] = prims;
    [
        gather(s, ids),
        gather(p, ids),
        gather(o, ids),
        gather(g, ids),
    ]
}

pub(in crate::store) fn gather_column(prim: &PrimitiveArray, ids: &[RowId]) -> Buffer<TermCode> {
    observe!(CodeGather { all_four: false });
    gather(prim, ids)
}

/// The codes of `prim` at `ids`, in the order of `ids`.
fn gather(prim: &PrimitiveArray, ids: &[RowId]) -> Buffer<TermCode> {
    let slice = prim.as_slice::<TermCode>();
    Buffer::from_iter(ids.iter().map(|&i| slice[i as usize]))
}

impl MemoryBase {
    /// The base's `column` code column as a canonical primitive, as
    /// [`base_code_primitives`](VortexRdfStore::base_code_primitives) reads
    /// each of the four: a builder-compressed column is decoded into its own
    /// shared cache, the other columns' caches left as they are. `None` for a
    /// base whose code columns are encoded ([`CodeAccess::Encoded`]), which a
    /// gather would decode again.
    pub(in crate::store) fn base_code_primitive(
        &self,
        column: QuadColumn,
    ) -> Option<PrimitiveArray> {
        use vortex_array::arrays::Struct;
        if self.code_access == CodeAccess::Encoded {
            return None;
        }
        let struct_arr = self.base.clone().try_downcast::<Struct>().ok()?;
        crate::store::resident::shared_code_primitive(
            struct_arr.unmasked_field_by_name(column.name()).ok()?,
        )
    }
}

impl VortexRdfStore {
    /// The rows this view selects as four [`TermCode`] columns (`s`, `p`,
    /// `o`, `g`), with no row read: off the answering index's own columns
    /// when the view's serve plan covers them, else from the base's canonical
    /// code primitives ([`base_code_columns`](Self::base_code_columns)). A
    /// builder-compressed column behind a `vortex.shared` wrapper qualifies:
    /// its primitive is decoded once into the wrapper's cache
    /// (`shared_code_primitive`) and shared zero-copy from then on.
    ///
    /// A served in-memory view's codes are read here, in its index's order,
    /// or the read's error is returned: never the base's codes in base
    /// order. `Ok(None)` for a non-Dictionary layout, a non-empty tail (its
    /// strings are not in the dictionary), a file-backed source, or an
    /// unserved view over base columns the cache cannot hand out as
    /// non-nullable code primitives (encoded); callers then read the rows, as
    /// [`code_columns_gathered`](Self::code_columns_gathered) does after
    /// trying this.
    pub(crate) fn code_columns(&self) -> Result<Option<[Buffer<TermCode>; 4]>> {
        if !self.is_code_view() {
            return Ok(None);
        }
        match self.memory_read(ReadShape::Whole)? {
            // An unserved in-memory view's codes off the base's own columns;
            // none for a file view, whose codes the caller reads off its rows.
            None => self.base_code_columns(),
            // The base's codes gathered at the ids a narrowing holds.
            Some(MemoryRead::Gather { ids, .. }) => {
                let prims = self.base_code_primitives().ok_or_else(|| {
                    VortexRdfError::Vortex(vortex_error::vortex_err!(
                        "the base's code columns failed to decode"
                    ))
                })?;
                Ok(Some(gather_codes(&prims, &ids)))
            }
            // The answering index's columns hold this view's codes: no row ids
            // computed, no scattered gather over the primaries.
            Some(MemoryRead::Component { plan, deleted }) => plan.code_columns(deleted).map(Some),
        }
    }

    /// [`code_columns`](Self::code_columns) of an unserved view: its codes
    /// from the base's own columns in base row order. A pending selection (a
    /// run deferred for a count or a window) materializes here, its error
    /// the read's. `Ok(None)` under the same conditions as `code_columns`.
    fn base_code_columns(&self) -> Result<Option<[Buffer<TermCode>; 4]>> {
        let Some(prims) = self.base_code_primitives() else {
            return Ok(None);
        };
        // A gather by row id needs the exact selection: a deferred run's
        // decode and sort run here.
        let selection = self.quads.selection.materialized()?;
        // Without tombstones a contiguous selection shares the base's buffers
        // (a `Buffer` slice is a refcount bump) and an id list is a
        // branch-free gather; only tombstoned views test liveness per row.
        let rows = selection.as_rows(self.quads.base_len());
        let Some(deleted) = &self.quads.deleted else {
            return Ok(Some(match rows {
                SelectedRows::Run(run) => {
                    prims.map(|prim| prim.into_buffer::<TermCode>().slice(run.clone()))
                }
                SelectedRows::Ids(ids) => gather_codes(&prims, ids),
            }));
        };
        let live = |i: usize| !deleted.value(i);
        let column = |prim: &PrimitiveArray| -> Buffer<TermCode> {
            let slice = prim.as_slice::<TermCode>();
            match &rows {
                SelectedRows::Run(run) => {
                    Buffer::from_iter(run.clone().filter(|&i| live(i)).map(|i| slice[i]))
                }
                SelectedRows::Ids(ids) => Buffer::from_iter(
                    ids.iter()
                        .map(|&i| i as usize)
                        .filter(|&i| live(i))
                        .map(|i| slice[i]),
                ),
            }
        };
        Ok(Some(prims.each_ref().map(column)))
    }

    /// The base's `s`, `p`, `o` and `g` code columns as canonical
    /// primitives: what [`base_code_columns`](Self::base_code_columns) slices
    /// or gathers. A builder-compressed column behind a `vortex.shared`
    /// wrapper is decoded once into the wrapper's cache
    /// (`shared_code_primitive`). `None` on file, or for a base column the
    /// cache cannot hand out as a non-nullable code primitive (chunked or
    /// wire-encoded).
    pub(in crate::store) fn base_code_primitives(&self) -> Option<[PrimitiveArray; 4]> {
        let memory = self.quads.in_memory()?;
        let [s, p, o, g] = QuadColumn::ALL;
        Some([
            memory.base_code_primitive(s)?,
            memory.base_code_primitive(p)?,
            memory.base_code_primitive(o)?,
            memory.base_code_primitive(g)?,
        ])
    }

    /// The rows this view selects as four [`TermCode`] columns (`s`, `p`,
    /// `o`, `g`): the `code_columns` fast path when it answers, a served
    /// file view's codes off the answering index's run while its ids are
    /// deferred, else the view's base rows read as every row reader reads
    /// them (`base_read`), one code column taken per role, so a code view of
    /// any shape answers. A file view's pending filter of code equalities
    /// that a read by id cannot serve is evaluated to its split masks first,
    /// and the rows they keep are read point by point, by one take, or by
    /// projecting each split at its mask, whichever their density makes
    /// cheapest. An [`InvalidOperation`](crate::VortexRdfError::InvalidOperation)
    /// where codes are not the store's vocabulary: a non-Dictionary layout,
    /// or a non-empty tail, whose terms the dictionary lacks. The bindings'
    /// code-column reads go through here.
    pub async fn code_columns_gathered(&self) -> Result<[Buffer<TermCode>; 4]> {
        self.ensure_code_view("code_columns_gathered")?;
        if let Some(columns) = self.code_columns()? {
            return Ok(columns);
        }
        // A few rows of an encoded in-memory base, read point by point
        // straight into the code buffers.
        if let Backend::InMemory(memory) = &self.quads.backend
            && let Some(codes) = self.in_memory_point_codes(memory, &schema::PRIMARY_COLUMNS)?
        {
            return quad_codes(codes);
        }
        // Codes off the index's run, in its order: no row ids read, no
        // gather.
        #[cfg(feature = "file-io")]
        if let Some(FileBase {
            file,
            serve: Some(plan),
            ..
        }) = self.quads.file()
        {
            return plan.code_columns(file, self.quads.deleted.as_ref()).await;
        }
        // On file the read is a one-shot read's plan (`collected_plan`): a
        // filter's kept rows read straight into the code buffers, point by
        // point or read whole; a point-sized read by id fills the code
        // buffers straight from the chunk probes, with the same rows and
        // filter checks; anything else the rows `base_read` reads.
        #[cfg(feature = "file-io")]
        if let Backend::File(base) = &self.quads.backend {
            let (scope, read) = match self.collected_plan(base, &schema::PRIMARY_COLUMNS).await? {
                CollectedPlan::Masked(masked) => return masked_codes(&masked).await,
                CollectedPlan::Exact(scope, read) => (scope, read),
            };
            let rows = match read {
                ExactRead::Points(rows) => match scope.point_codes(rows).await? {
                    Some(codes) => return quad_codes(codes),
                    // Declined as the row read would decline: the scan reads.
                    None => BaseRead::Scan(Box::new(scope.scan()?)),
                },
                read => scope.rows(read).await?,
            }
            .collect()
            .await?;
            return primary_codes(rows);
        }
        let rows = self
            .base_read(&schema::PRIMARY_COLUMNS)
            .await?
            .collect()
            .await?;
        primary_codes(rows)
    }

    /// The base rows this view covers, without the tail, in base row order,
    /// as [`BaseRead`] carries them, read whole: at least the `columns`
    /// (primary column names), each found by name. The whole-base reads
    /// (compaction, serialization) read the base through here; the served
    /// fast paths read the answering index instead.
    ///
    /// The read is over the exact selection: a served view's pending
    /// selection materializes here, since its plan orders the rows by the
    /// index, and so does an in-memory compare left pending, compared once
    /// and kept; deferred ids without a plan sit only on a view built to be
    /// counted or windowed, which is never read
    /// ([`unserved_rows`](crate::store::view::selection::ViewSelection::unserved_rows)).
    /// In memory the live selected rows are gathered, every primary column
    /// ([`in_memory_base_rows`](Self::in_memory_base_rows)). On file it is a
    /// one-shot read's plan ([`collected_plan`](Self::collected_plan)): a
    /// filter's kept rows, a window's masks or a pending filter's evaluated
    /// first; rows by id, through every primary column while a filter is
    /// pending (the read checks it on the columns it reads); anything else,
    /// or a read by id that declines, the restricted scan of `columns`
    /// ([`FileReadScope::rows`](crate::store::read::file_plan::FileReadScope::rows)).
    #[cfg_attr(not(feature = "file-io"), allow(unused_variables))]
    pub(in crate::store) async fn base_read(&self, columns: &[&'static str]) -> Result<BaseRead> {
        match &self.quads.backend {
            Backend::InMemory(memory) => Ok(BaseRead::Rows(self.in_memory_base_rows(memory)?)),
            #[cfg(feature = "file-io")]
            Backend::File(base) => match self.collected_plan(base, columns).await? {
                CollectedPlan::Masked(masked) => Ok(BaseRead::Rows(masked.rows().await?)),
                CollectedPlan::Exact(scope, read) => scope.rows(read).await,
            },
        }
    }

    /// An in-memory view's live base rows in base row order, every primary
    /// column, `memory` its base: its exact selection (see
    /// [`base_read`](Self::base_read)) gathered with the tombstones dropped,
    /// point by point through the base's probes when the selection is small.
    pub(in crate::store) fn in_memory_base_rows(&self, memory: &MemoryBase) -> Result<ArrayRef> {
        let selection = match &memory.serve {
            Some(_) => Cow::Owned(self.quads.selection.materialized()?),
            None => self.quads.selection.unserved_rows()?,
        };
        gather_live(
            &memory.base,
            &selection,
            self.quads.deleted.as_ref(),
            Some(&memory.probes),
        )
    }

    /// An unserved in-memory Dictionary view's live base rows, `memory` its
    /// base, as the code buffers of `columns` (primary column names), in that
    /// order, read point by point through the base's probes when they are
    /// few ([`gather::point_codes`]), as
    /// [`in_memory_base_rows`](Self::in_memory_base_rows) reads them into a
    /// struct: what its quad reads decode, and the bindings' code reads
    /// return. `None` for a served view (its plan reads its index's run), a
    /// string layout, a wider selection, or where a probe declines.
    pub(in crate::store) fn in_memory_point_codes(
        &self,
        memory: &MemoryBase,
        columns: &[&str],
    ) -> Result<Option<Vec<Buffer<TermCode>>>> {
        if memory.serve.is_some() || !self.layout.holds_codes() {
            return Ok(None);
        }
        let selection = self.quads.selection.unserved_rows()?;
        Ok(gather::point_codes(
            &memory.base,
            columns,
            &selection,
            self.quads.deleted.as_ref(),
            Some(&memory.probes),
        ))
    }

    /// The base rows this view covers, without the tail, as one array: the
    /// [`base_read`](Self::base_read) read to completion, with the subject
    /// stamp restored. A read keeps base row order, so the base's
    /// `(s, p, o, g)` provenance (an in-memory base's stamp, the file's
    /// recorded `quads_sorted`) carries to the rows; the gather and a
    /// multi-chunk read drop the stamp, and without it a re-serialization
    /// would write the rows as `quads_sorted:false` and every later reader
    /// would lose the subject binary search.
    pub(in crate::store) async fn base_selected_rows(&self) -> Result<ArrayRef> {
        let rows = self
            .base_read(self.layout.strategy().primary_column_names())
            .await?
            .collect()
            .await?;
        with_subject_stamp(rows, self.quads.subject_sorted())
    }

    /// Every live quad this view covers, decoded to raw N-Triples term strings
    /// (a file-backed dictionary lifted resident for the decode), base rows
    /// first in base row order, then the tail's live rows, and how many of
    /// them came from the base.
    pub(in crate::store) async fn live_raw_quads(&self) -> Result<(Vec<RawQuad>, usize)> {
        observe!(RawQuadsGathered);
        let base = self.base_selected_rows().await?;
        let mut raws = self.layout.raw_quads_async(&base).await?;
        let base_rows = raws.len();
        if let Some(tail) = &self.tail {
            raws.extend(tail.raw_quads()?);
        }
        Ok((raws, base_rows))
    }
}

/// The `(s, p, o, g)` code columns of a read of the primary columns.
/// `codes`, a read's code buffers of the primary columns in `(s, p, o, g)`
/// order, as the four a quad decode and the one-shot code read take.
pub(in crate::store) fn quad_codes(codes: Vec<Buffer<TermCode>>) -> Result<[Buffer<TermCode>; 4]> {
    let read = codes.len();
    codes.try_into().map_err(|_| {
        VortexRdfError::InvalidOperation(format!(
            "a read of a quad's four code columns returned {read}"
        ))
    })
}

fn primary_codes(rows: ArrayRef) -> Result<[Buffer<TermCode>; 4]> {
    Ok(extract_codes(rows, &schema::PRIMARY_COLUMNS)?
        .try_into()
        .expect("one code buffer per primary column"))
}
