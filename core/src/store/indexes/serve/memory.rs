//! [`InMemoryServePlan`]: a resolved in-memory view's quads sliced out of
//! the answering index component's matched run, or read point by point
//! through the component's probes: kept rows whatever their count, as a
//! file view reads them, and a run when it is small.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::arrays::struct_::{StructArray, StructArrayExt};
use vortex_array::dtype::FieldNames;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Buffer, BufferMut};
use vortex_mask::Mask;

use super::{LiveRows, RowsRead, ServeDecode, ServedKeys, ServedRows, ServedSpan};
use crate::error::Result;
use crate::observe::observe;
use crate::store::SortOrder;
use crate::store::array::{batch_ranges, into_struct_array};
use crate::store::indexes::{COL_RID, CheckedRun, ComponentRun, LazyRowIds};
use crate::store::layouts::ChunkDecode;
use crate::store::probes::StructProbes;
use crate::store::schema::{PRIMARY_COLUMNS, RowId, TermCode};
use vortex_rdf_encoded_search::SortedProbe;

/// An index's serving plan for an in-memory view: the matched rows are the
/// contiguous run `range` of the index component's own array, bounded by a
/// binary search over its sorted lead column, so `quads()` slices them from
/// the component (an `Arc` bump) or point-reads kept rows and a small run,
/// instead of gathering the primary columns at scattered row ids. Every read
/// of the view follows the component's order. `MemoryBase` carries only this
/// type; `FileServePlan` (in `file.rs`) is the file-backed half.
#[derive(Clone)]
pub(crate) struct InMemoryServePlan {
    decode: ServeDecode,
    /// The serving component's name (`index:posg`, `index:ospg`).
    component: &'static str,
    /// The index component's rows, in child schema.
    array: ArrayRef,
    /// The rows of the component the match resolved: the run.
    run: Range<u64>,
    /// The rows of the run the view covers: the run, or what a narrowing
    /// left of it.
    span: ServedSpan,
    /// Whether a narrowing (a window, keep, partition or chained match) cut
    /// the view's rows ([`is_narrowed`](Self::is_narrowed)).
    narrowed: bool,
    /// The run's row ids, shared with the view's lazy ids, so they decode
    /// once for the plan's reads and the ids alike.
    ids: Arc<ComponentRun>,
    /// The component's shared probe cache, so kept rows and a small run
    /// read point by point at their global positions instead of a take or a
    /// slice (a slice's probe would be re-resolved per call).
    probes: Arc<StructProbes>,
    /// The component's sort keys beside the codes the match's keys pin.
    keys: ServedKeys,
}

impl InMemoryServePlan {
    /// A plan serving the contiguous `range` of the rows `array` of the
    /// in-memory index component named `component`, decoded through
    /// `decode`; `ids` is the run's row ids, which the view's lazy ids share,
    /// and `terms` the term equalities its rows hold ([`ServedKeys::new`]).
    pub(in crate::store::indexes) fn new(
        decode: ServeDecode,
        component: &'static str,
        array: ArrayRef,
        range: Range<usize>,
        ids: Arc<ComponentRun>,
        probes: Arc<StructProbes>,
        terms: &[(&str, Scalar)],
    ) -> Self {
        let run = range.start as u64..range.end as u64;
        let keys = ServedKeys::new(decode.keys, terms);
        Self {
            decode,
            component,
            array,
            span: ServedSpan::Range(run.clone()),
            run,
            narrowed: false,
            ids,
            probes,
            keys,
        }
    }

    /// The view's sort keys: what its terms pin, and what its rows are
    /// sorted by ([`ServedKeys`]).
    pub(crate) fn keys(&self) -> ServedKeys {
        self.keys
    }

    /// The rows of the component the view covers.
    pub(crate) fn span(&self) -> &ServedSpan {
        &self.span
    }

    pub(crate) fn component(&self) -> &'static str {
        self.component
    }

    /// The order the view's reads follow ([`ServeDecode::order`]).
    pub(crate) fn read_order(&self) -> SortOrder {
        self.decode.order
    }

    /// The decode the plan's reads take, tombstones included.
    pub(crate) fn decoder(&self) -> &ServeDecode {
        &self.decode
    }

    /// How many rows of the component the view covers: the run's, or what a
    /// narrowing left of it, tombstoned rows in a range included.
    pub(crate) fn span_len(&self) -> usize {
        self.span.len()
    }

    /// Whether a narrowing (a window, keep, partition or chained match) left
    /// the view only part of its match's run.
    pub(crate) fn is_narrowed(&self) -> bool {
        self.narrowed
    }

    /// This plan over the rows of its run that its match keeps, where a
    /// graph check narrowed the match to them (`check`): those of the run's
    /// rows that hold the graph the `deleted` tombstones leave live (a served
    /// view's kept rows are live), found now, beside their row ids in the
    /// component's order (a range's a slice of the run's). All of the match's
    /// rows, so not a narrowing of them. `None` when no live row holds the
    /// graph.
    pub(crate) fn located(
        self,
        check: &CheckedRun,
        deleted: Option<&Mask>,
    ) -> Result<Option<(Self, LazyRowIds)>> {
        let live = check.live_rows(deleted)?;
        if live.len() == 0 {
            return Ok(None);
        }
        let (span, ids) =
            live.into_span(|range| Ok(LazyRowIds::from_unsorted_ids(self.range_rids(range)?)))?;
        Ok(Some((Self { span, ..self }, ids)))
    }

    /// This plan over `span`, what a narrowing left of the view's rows.
    #[inline]
    pub(crate) fn with_span(&self, span: ServedSpan) -> Self {
        Self {
            span,
            narrowed: true,
            ..self.clone()
        }
    }

    /// The component rows `runs` (ascending runs of the run) listed, each
    /// beside its base row id sliced off the run's ids, less the `deleted`
    /// tombstones, in the component's order: a narrowing's rows where they
    /// are listed ([`ServedSpan::in_runs`]).
    pub(crate) fn runs_rows(
        &self,
        deleted: Option<&Mask>,
        runs: &[Range<u64>],
    ) -> Result<ServedRows> {
        let run_ids = self.ids.run_order()?;
        let len = runs.iter().map(|run| (run.end - run.start) as usize).sum();
        let rows = runs.iter().flat_map(|run| {
            let rids = &run_ids[self.slots(run)];
            run.clone().zip(rids.iter().copied())
        });
        Ok(ServedRows::live(rows, len, deleted))
    }

    /// The component rows `range` with their base row ids (the rid column
    /// read there through its cached probe), less the `deleted` tombstones,
    /// in the component's order. `None` when no probe resolves the rid
    /// column.
    pub(crate) fn range_rows(
        &self,
        deleted: Option<&Mask>,
        range: Range<u64>,
    ) -> Option<ServedRows> {
        let rid = self.probes.by_name(&self.array, COL_RID).flatten()?.probe();
        let len = (range.end - range.start) as usize;
        let mut rids = vec![0; len];
        rid.read_into(range.start as usize, &mut rids);
        let rows = range.zip(rids.into_iter().map(crate::store::indexes::base_row));
        Some(ServedRows::live(rows, len, deleted))
    }

    /// The view's live rows `admit` keeps, in the component's order: each
    /// row's position in the component and base row id offered to `admit`,
    /// the `deleted` tombstones skipped. What a keep of the view keeps.
    pub(crate) fn kept_rows(
        &self,
        deleted: Option<&Mask>,
        mut admit: impl FnMut(u64, RowId) -> bool,
    ) -> Result<ServedRows> {
        Ok(match &self.span {
            // Kept rows are live: only `admit` tests them.
            ServedSpan::Kept(kept) => {
                ServedRows::collect(kept.positions_and_rids(), kept.len(), |(position, rid)| {
                    admit(position, rid).then_some((position, rid))
                })
            }
            ServedSpan::Range(range) => {
                let run = self.ids.run_order()?;
                let rows = range.clone().zip(run[self.slots(range)].iter().copied());
                let len = (range.end - range.start) as usize;
                match deleted {
                    None => ServedRows::collect(rows, len, |(position, rid)| {
                        admit(position, rid).then_some((position, rid))
                    }),
                    Some(deleted) => ServedRows::collect(rows, len, |(position, rid)| {
                        (!deleted.value(rid as usize) && admit(position, rid))
                            .then_some((position, rid))
                    }),
                }
            }
        })
    }

    /// The view's live rows where `holds` holds, in the component's order:
    /// what a pattern chained on the view keeps. `holds` tests the
    /// component's `columns` over every row the view covers (a slice of a
    /// range, its tombstoned rows among them, or one take at the kept rows'
    /// positions), the other columns never read; the rows are then kept in
    /// one pass, as [`kept_rows`](Self::kept_rows) keeps them.
    pub(crate) fn rows_where(
        &self,
        deleted: Option<&Mask>,
        columns: &[&'static str],
        holds: impl FnOnce(&ArrayRef) -> Result<Mask>,
    ) -> Result<ServedRows> {
        let rows = into_struct_array(self.array.clone())?;
        let kept = match &self.span {
            ServedSpan::Kept(kept) => Some(
                PrimitiveArray::new(kept.positions.clone(), Validity::NonNullable).into_array(),
            ),
            ServedSpan::Range(_) => None,
        };
        let fields = columns
            .iter()
            .map(|name| {
                let column = rows.unmasked_field_by_name(name)?;
                Ok(match (&self.span, &kept) {
                    (ServedSpan::Range(range), _) => {
                        column.slice(range.start as usize..range.end as usize)?
                    }
                    (_, Some(positions)) => column.take(positions.clone())?,
                    (ServedSpan::Kept(_), None) => unreachable!("kept rows take their positions"),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let read = StructArray::try_new(
            FieldNames::from(columns),
            fields,
            self.span.len(),
            Validity::NonNullable,
        )?;
        let holding = holds(&read.into_array())?;
        Ok(match &self.span {
            ServedSpan::Kept(kept) => ServedRows::collect(
                kept.positions_and_rids().zip(0..),
                kept.len(),
                |(row, i)| holding.value(i).then_some(row),
            ),
            ServedSpan::Range(range) => {
                let start = range.start;
                self.kept_rows(deleted, |position, _| {
                    holding.value((position - start) as usize)
                })?
            }
        })
    }

    /// The serving component's `name` column through its cached probe, which
    /// reads it at the rows' positions; `None` when no probe resolves it.
    pub(crate) fn component_probe(&self, name: &str) -> Option<&SortedProbe<'_>> {
        Some(self.probes.by_name(&self.array, name).flatten()?.probe())
    }

    /// The base row ids of the component rows `range` (a part of the run), in
    /// its order: a slice of the run's ids, shared. What a window or
    /// partition of a range holds.
    #[inline]
    pub(crate) fn range_rids(&self, range: Range<u64>) -> Result<Buffer<RowId>> {
        Ok(self.ids.run_order()?.slice(self.slots(&range)))
    }

    /// The base row ids of the view's rows in the component's order, less
    /// the `deleted` tombstones: what a read gathers off the base in the
    /// index's order. A slice of the run's own ids, shared, when nothing is
    /// tombstoned.
    pub(crate) fn live_rids(&self, deleted: Option<&Mask>) -> Result<Buffer<RowId>> {
        let range = match &self.span {
            ServedSpan::Kept(kept) => return Ok(kept.rids.clone()),
            ServedSpan::Range(range) => range,
        };
        let rids = self.ids.run_order()?.slice(self.slots(range));
        let Some(deleted) = deleted else {
            return Ok(rids);
        };
        // Reserved whole: a filter offers no length to reserve by.
        let mut live = BufferMut::with_capacity(rids.len());
        live.extend(
            rids.iter()
                .copied()
                .filter(|&rid| !deleted.value(rid as usize)),
        );
        Ok(live.freeze())
    }

    /// Where the component rows `range` sit in the run: the slots of the
    /// run's ids they cover.
    fn slots(&self, range: &Range<u64>) -> Range<usize> {
        (range.start - self.run.start) as usize..(range.end - self.run.start) as usize
    }

    /// The rows of the component rows `range`, a part of the view's run that
    /// a point read takes ([`RowsRead::PointRange`]): the range when nothing
    /// is tombstoned, else the positions of its live rows (tombstones are
    /// defined over primary row ids, and the rid column says which primary
    /// row each served row mirrors; only a tombstoned view pays for the
    /// liveness pass). `None` declines: a rid column no probe resolves, or a
    /// row id no `usize` holds.
    fn range_point_rows(&self, range: &Range<u64>, deleted: Option<&Mask>) -> Option<PointRows> {
        let range = range.start as usize..range.end as usize;
        let Some(deleted) = deleted else {
            return Some(PointRows::Range(range));
        };
        let rid = self.probes.by_name(&self.array, COL_RID).flatten()?.probe();
        let mut rids = vec![0; range.len()];
        rid.read_into(range.start, &mut rids);
        // A row id no `usize` holds declines to the slice path, whose
        // decode reports it.
        let mut live = Vec::with_capacity(range.len());
        for (pos, rid) in range.zip(rids) {
            let row =
                crate::store::indexes::row_index(crate::store::indexes::base_row(rid)).ok()?;
            if !deleted.value(row) {
                live.push(pos);
            }
        }
        Some(PointRows::At(live))
    }

    /// The four `(s, p, o, g)` columns of the component's rows `read` takes,
    /// read point by point at their global positions through the
    /// component's cached probes, with no slice or take: listed rows at their
    /// positions, and a range whole, or at its live rows' positions under
    /// `deleted` tombstones ([`range_point_rows`](Self::range_point_rows)).
    /// Each column as the `u64`s its probe reads, which are the child's codes
    /// (a code column is `u64`, and a probe reads every width as one), a
    /// range in one pass and positions a chunk of the column at a time. The
    /// point read behind the decoded and the code-payload serve and the chunk
    /// streams alike. `None` for a range a Vortex read takes, and where a
    /// point read declines (a column no probe resolves, such as a string
    /// copy's); the caller takes the rows off the component
    /// ([`chunk`](Self::chunk)).
    fn point_columns(
        &self,
        read: &RowsRead,
        deleted: Option<&Mask>,
    ) -> Option<[Buffer<TermCode>; 4]> {
        let rows = match read {
            RowsRead::Listed(positions) => PointRows::at(positions),
            RowsRead::PointRange(range) => self.range_point_rows(range, deleted)?,
            RowsRead::VortexRange(_) => return None,
        };
        let column = |name: &str| -> Option<Buffer<TermCode>> {
            let probe = self.probes.by_name(&self.array, name).flatten()?.probe();
            Some(match &rows {
                PointRows::Range(range) => {
                    let mut codes = vec![0; range.len()];
                    probe.read_into(range.start, &mut codes);
                    Buffer::from(codes)
                }
                PointRows::At(positions) => {
                    let mut codes = vec![0; positions.len()];
                    probe.read_at(positions, &mut codes);
                    Buffer::from(codes)
                }
            })
        };
        let [s, p, o, g] = PRIMARY_COLUMNS;
        let columns = [column(s)?, column(p)?, column(o)?, column(g)?];
        observe!(ServedComponentPoints(columns[0].len()));
        observe!(PointCodesRead(columns[0].len()));
        Some(columns)
    }

    /// The component's rows `read` takes, in child schema, beside the
    /// tombstones its decode still drops: a slice of a range, under
    /// `deleted`, or one take at listed rows' positions, which are live
    /// (where no probe reads them point by point).
    fn chunk<'a>(
        &self,
        read: &RowsRead,
        deleted: Option<&'a Mask>,
    ) -> Result<(ArrayRef, Option<&'a Mask>)> {
        Ok(match read {
            RowsRead::Listed(positions) => {
                let indices =
                    PrimitiveArray::new(positions.clone(), Validity::NonNullable).into_array();
                (self.array.take(indices)?, None)
            }
            RowsRead::PointRange(range) | RowsRead::VortexRange(range) => (
                self.array.slice(range.start as usize..range.end as usize)?,
                deleted,
            ),
        })
    }

    /// The served rows' four [`TermCode`] columns, read off the index
    /// component's own columns: the code-payload counterpart of
    /// [`decode`](Self::decode), in the index's order as `decode` serves them.
    /// Under the Dictionary layout a copy holds the view's codes contiguously,
    /// so no row id is materialized and no primary column gathered: the rows
    /// are read as [`RowsRead`] decides, point by point through the
    /// component's cached probes, or the component sliced to a wider run,
    /// each column decoded whole.
    ///
    /// Under a Dictionary decode layout only ([`ServeDecode::decodes_codes`]):
    /// the string layouts' copies hold terms, not codes.
    pub(crate) fn code_columns(&self, deleted: Option<&Mask>) -> Result<[Buffer<TermCode>; 4]> {
        let read = self.span.read(0..self.span_len());
        if let Some(columns) = self.point_columns(&read, deleted) {
            return Ok(columns);
        }
        let (rows, deleted) = self.chunk(&read, deleted)?;
        self.decode.chunk_code_columns(&rows, deleted)
    }

    /// The matched rows decoded from the index component's own rows as the
    /// primary `(s, p, o, g)`, read as [`RowsRead`] decides: point reads at
    /// the rows' global positions through the cached probes for kept rows
    /// and a small run, decoded from their code buffers
    /// ([`decode_points`](Self::decode_points)), else the component sliced to
    /// the run.
    pub(crate) fn decode<T: ChunkDecode>(&self, deleted: Option<&Mask>) -> Vec<Result<T>> {
        let read = self.span.read(0..self.span_len());
        if let Some(columns) = self.point_columns(&read, deleted) {
            observe!(ServePointRead);
            return self.decode_points(columns);
        }
        self.decode_chunk(&read, deleted)
    }

    /// The matched rows decoded a chunk at a time, in the component's order,
    /// each chunk read and decoded when the iterator reaches it: a view of
    /// at most `chunk_rows` covered rows as one chunk, read as
    /// [`decode`](Self::decode) reads it; a wider one a window of
    /// `chunk_rows` covered rows a chunk, each read as the view's rows are
    /// ([`ServedSpan::read`]), the `deleted` tombstones among them dropped
    /// as it decodes.
    pub(crate) fn decode_windows<'a, T: ChunkDecode>(
        &'a self,
        deleted: Option<&'a Mask>,
        chunk_rows: usize,
    ) -> impl Iterator<Item = Vec<Result<T>>> + Send + 'a {
        let fits = self.span_len() <= chunk_rows;
        batch_ranges(self.span_len(), chunk_rows).map(move |window| {
            observe!(InMemoryChunk(window.len()));
            if fits {
                return self.decode(deleted);
            }
            let read = self.span.read(window);
            match self.point_columns(&read, deleted) {
                Some(columns) => self.decode_points(columns),
                None => self.decode_chunk(&read, deleted),
            }
        })
    }

    /// Four code columns read point by point, decoded as the primary
    /// `(s, p, o, g)` straight from their buffers
    /// ([`ServeDecode::decode_codes`]): a probe reads only a code column, so
    /// the copy is the Dictionary layout's.
    fn decode_points<T: ChunkDecode>(&self, columns: [Buffer<TermCode>; 4]) -> Vec<Result<T>> {
        self.decode.decode_codes(&columns)
    }

    /// The component's rows `read` takes ([`chunk`](Self::chunk)), decoded,
    /// the `deleted` tombstones among a range's dropped.
    fn decode_chunk<T: ChunkDecode>(
        &self,
        read: &RowsRead,
        deleted: Option<&Mask>,
    ) -> Vec<Result<T>> {
        match self.chunk(read, deleted) {
            Ok((rows, deleted)) => self.decode.decode_columns(&rows, deleted),
            Err(e) => vec![Err(e)],
        }
    }

    /// The view's live rows in the component's order ([`LiveRows`]): a range
    /// with nothing tombstoned as it is, else the live rows listed, each
    /// beside its base row id. What a narrowing of the view cuts, and a
    /// stream of it reads a window at a time
    /// ([`window_rows`](Self::window_rows)).
    #[inline]
    pub(crate) fn live(&self, deleted: Option<&Mask>) -> Result<LiveRows> {
        Ok(match (&self.span, deleted) {
            (ServedSpan::Kept(kept), _) => LiveRows::Kept((**kept).clone()),
            (ServedSpan::Range(range), None) => LiveRows::Range(range.clone()),
            (ServedSpan::Range(_), Some(_)) => {
                LiveRows::Spanned(self.kept_rows(deleted, |_, _| true)?)
            }
        })
    }

    /// The view's live rows `window` (positions in `rows`, as
    /// [`live`](Self::live) lists them) off the component's own columns, as a
    /// primary-named `(s, p, o, g)` struct, read as [`RowsRead`] decides:
    /// point by point, as a file view reads them (kept rows, a tombstoned
    /// run's live ones and a small run), or a slice of a wider run
    /// ([`window_chunk`](Self::window_chunk)). What a served stream reads a
    /// chunk at a time when the base's columns are encoded, where a gather
    /// at the view's ids, in the index's order, would decode them out of
    /// order.
    pub(crate) fn window_rows(&self, rows: &LiveRows, window: Range<usize>) -> Result<ArrayRef> {
        let read = rows.read(window);
        match self.point_columns(&read, None) {
            Some(columns) => primary_struct(columns),
            None => self.decode.chunk_rows(&self.window_chunk(&read)?, None),
        }
    }

    /// [`window_rows`](Self::window_rows) as the four code columns, under
    /// the Dictionary layout ([`ServeDecode::decodes_codes`]).
    pub(crate) fn window_code_columns(
        &self,
        rows: &LiveRows,
        window: Range<usize>,
    ) -> Result<[Buffer<TermCode>; 4]> {
        let read = rows.read(window);
        match self.point_columns(&read, None) {
            Some(columns) => Ok(columns),
            None => self
                .decode
                .chunk_code_columns(&self.window_chunk(&read)?, None),
        }
    }

    /// A window of live rows taken off the component by Vortex
    /// ([`chunk`](Self::chunk)), in child schema: a slice of the run, or,
    /// where no probe reads them point by point, one take at their
    /// positions.
    fn window_chunk(&self, read: &RowsRead) -> Result<ArrayRef> {
        let (chunk, _) = self.chunk(read, None)?;
        observe!(ServedComponentChunk(chunk.len()));
        Ok(chunk)
    }
}

/// The rows a point read of a view takes
/// ([`InMemoryServePlan::point_columns`]).
enum PointRows {
    /// A range, every row of it live.
    Range(Range<usize>),
    /// Live rows' positions.
    At(Vec<usize>),
}

impl PointRows {
    /// The live rows at the component positions `positions`.
    fn at(positions: &[u64]) -> Self {
        PointRows::At(
            positions
                .iter()
                .map(|&position| position as usize)
                .collect(),
        )
    }
}

/// Four `(s, p, o, g)` code columns as a primary-named canonical struct.
fn primary_struct(columns: [Buffer<TermCode>; 4]) -> Result<ArrayRef> {
    let len = columns[0].len();
    Ok(StructArray::try_new(
        FieldNames::from(PRIMARY_COLUMNS),
        Vec::from(columns.map(IntoArray::into_array)),
        len,
        Validity::NonNullable,
    )?
    .into_array())
}
