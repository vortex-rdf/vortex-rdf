//! How a served view's rows are read in its index's order, decided once per
//! read: an in-memory view's for its chunk streams and its one-shot code read
//! alike ([`MemoryRead`]), a file view's for its chunk streams beside it
//! ([`ServedRead`]); and the code and row chunks each way yields.

use std::sync::Arc;

use futures::stream::{self, StreamExt};
use vortex_buffer::Buffer;

use super::chunks::{
    CodeChunkStream, RowChunkStream, gathered_code_chunks, gathered_row_chunks, id_windows,
};
use crate::error::{Result, VortexRdfError};
use crate::observe::observe;
use crate::store::array::batch_ranges;
use crate::store::indexes::InMemoryServePlan;
use crate::store::resident::CodeAccess;
use crate::store::schema::{QuadColumn, RowId};
use crate::store::{MemoryBase, VortexRdfStore};
#[cfg(feature = "file-io")]
use crate::store::{indexes::FileServePlan, persist::native_file::NativeStoreFile};

#[cfg(feature = "file-io")]
mod file;

/// What a read of an in-memory served view takes at once, which decides
/// where it takes the rows from ([`VortexRdfStore::memory_read`]).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadShape {
    /// A chunk at a time: the row and code chunk streams.
    Chunks,
    /// The view's codes in one piece: [`code_columns`](VortexRdfStore::code_columns).
    Whole,
}

/// Where a read takes an in-memory served view's rows from, in its index's
/// order, decided once per read ([`VortexRdfStore::memory_read`]) for chunk
/// streams and one-shot code reads alike.
pub(super) enum MemoryRead<'a> {
    /// The base gathered at the view's row ids in the index's order
    /// (the ids a narrowing of the view holds, else the plan's): a base whose
    /// code columns decode once ([`CodeAccess::Resident`]), or a string
    /// layout's.
    Gather {
        memory: &'a MemoryBase,
        ids: Buffer<RowId>,
    },
    /// The serving component's own columns at the view's rows: a Dictionary
    /// base whose code columns are encoded ([`CodeAccess::Encoded`]), which a
    /// gather at the view's scattered ids would decode again, or a whole read
    /// of a view that holds no ids, which reads the plan's run once rather
    /// than computing them.
    Component { plan: &'a InMemoryServePlan },
}

/// How a chunk stream takes a served view's rows in its index's order,
/// decided once per stream ([`VortexRdfStore::served_read`]).
pub(super) enum ServedRead<'a> {
    /// In memory, as a chunk read takes the rows ([`MemoryRead`]).
    Memory(MemoryRead<'a>),
    /// On file, the plan's rows as it reads them ([`FileServePlan::read`]).
    #[cfg(feature = "file-io")]
    File {
        file: &'a Arc<NativeStoreFile>,
        plan: &'a FileServePlan,
    },
}

impl VortexRdfStore {
    /// How this view's chunk streams read it in its index's order: the one
    /// place a stream asks whether and how a plan serves the view. On file
    /// the plan reads its own rows ([`FileServePlan::read`]); in memory, as
    /// [`memory_read`](Self::memory_read) decides for a chunk read. `None`
    /// for a view no plan serves.
    pub(super) fn served_read(&self) -> Result<Option<ServedRead<'_>>> {
        #[cfg(feature = "file-io")]
        if let Some(base) = self.quads.file() {
            return Ok(base.serve.as_ref().map(|plan| ServedRead::File {
                file: &base.file,
                plan,
            }));
        }
        Ok(self.memory_read(ReadShape::Chunks)?.map(ServedRead::Memory))
    }

    /// Where a read of `shape` takes this in-memory served view's rows from,
    /// in its index's order: the one place an in-memory read, a chunk stream
    /// or the one-shot code read, asks whether and how a plan serves the
    /// view. A Dictionary view reads the serving component's columns when
    /// its base's code columns are encoded (no row id read), and in a whole
    /// read of a view no narrowing holds ids of (the plan's run read once,
    /// its ids never computed); any other read gathers the base at the
    /// view's ids, those a narrowing holds (read at its rows), else the
    /// plan's. `None` for a view no in-memory plan serves.
    #[inline]
    pub(super) fn memory_read(&self, shape: ReadShape) -> Result<Option<MemoryRead<'_>>> {
        let Some(memory) = self.quads.in_memory() else {
            return Ok(None);
        };
        let Some(plan) = &memory.serve else {
            return Ok(None);
        };
        let decodes = plan.decoder().decodes_codes();
        if decodes && memory.code_access == CodeAccess::Encoded {
            return Ok(Some(MemoryRead::Component { plan }));
        }
        let held = self.quads.selection.index_order_ids()?;
        if decodes && shape == ReadShape::Whole && held.is_none() {
            return Ok(Some(MemoryRead::Component { plan }));
        }
        let ids = match held {
            Some(ids) => ids,
            None => plan.span_rids()?,
        };
        Ok(Some(MemoryRead::Gather { memory, ids }))
    }
}

impl ServedRead<'_> {
    /// The view's code chunks of `columns`, `batch_rows` rows each, in its
    /// index's order: in memory the base's code columns gathered at each
    /// window of its ids, or each window of its rows read off the
    /// component; on file each batch of points read straight into code
    /// buffers, or each scanned chunk's codes.
    pub(super) fn code_chunks(
        self,
        store: &VortexRdfStore,
        columns: &[QuadColumn],
        batch_rows: usize,
    ) -> Result<CodeChunkStream> {
        observe!(ServedRunChunks);
        let picked: Arc<[usize]> = columns.iter().map(|c| c.index()).collect();
        Ok(match self {
            ServedRead::Memory(MemoryRead::Gather { ids, .. }) => {
                // A base whose code columns decode once hands them out.
                let (all, asked) = store.base_code_sources(columns).ok_or_else(|| {
                    VortexRdfError::Vortex(vortex_error::vortex_err!(
                        "the base's code columns failed to decode"
                    ))
                })?;
                gathered_code_chunks(all, asked, columns, id_windows(ids, batch_rows))
            }
            ServedRead::Memory(MemoryRead::Component { plan }) => {
                let rows = plan.span()?.clone();
                let plan = plan.clone();
                stream::iter(batch_ranges(rows.len(), batch_rows))
                    .map(move |window| {
                        plan.window_code_columns(&rows, window)
                            .map(|codes| picked.iter().map(|&k| codes[k].clone()).collect())
                    })
                    .boxed()
            }
            #[cfg(feature = "file-io")]
            ServedRead::File { file, plan } => file::code_chunks(file, plan, picked, batch_rows)?,
        })
    }

    /// The view's base rows of at least `columns` (primary column names),
    /// `batch_rows` rows each, in its index's order: in memory the base's
    /// rows gathered at each window of its ids, or each window of its rows
    /// read off the component; on file each of the plan's chunks as the
    /// primary columns, or for a TypedObject `store` each batch of its ids
    /// taken from the base.
    pub(super) async fn row_chunks(
        self,
        #[cfg_attr(not(feature = "file-io"), allow(unused_variables))] store: &VortexRdfStore,
        columns: &[&'static str],
        batch_rows: usize,
    ) -> Result<RowChunkStream> {
        observe!(ServedRunChunks);
        Ok(match self {
            ServedRead::Memory(MemoryRead::Gather { memory, ids }) => {
                gathered_row_chunks(memory, columns, id_windows(ids, batch_rows))?
            }
            ServedRead::Memory(MemoryRead::Component { plan }) => {
                let rows = plan.span()?.clone();
                let plan = plan.clone();
                stream::iter(batch_ranges(rows.len(), batch_rows))
                    .map(move |window| plan.window_rows(&rows, window))
                    .boxed()
            }
            #[cfg(feature = "file-io")]
            ServedRead::File { file, plan } => {
                file::row_chunks(store, file, plan, columns, batch_rows).await?
            }
        })
    }
}
