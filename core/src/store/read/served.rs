//! How a served view's rows are read in its index's order, decided once per
//! read: an in-memory view's for its chunk streams and its one-shot code read
//! alike ([`MemoryRead`]), a file view's for its chunk streams beside it
//! ([`ServedRead`]); and the code and row chunks each way yields.

use std::sync::Arc;

use futures::stream::{self, BoxStream, StreamExt};
use vortex_buffer::Buffer;

use super::chunks::{
    CodeChunkStream, RowChunkStream, code_batches, cut_each, gathered_code_chunks,
    gathered_row_chunks, id_windows,
};
use super::quads::in_memory_chunk_rows;
use crate::error::{Result, VortexRdfError};
use crate::observe::observe;
use crate::store::indexes::InMemoryServePlan;
use crate::store::indexes::serve::{all_four, primary_struct};
use crate::store::resident::CodeAccess;
use crate::store::schema::{QuadColumn, RowId, TermCode};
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
    /// window of its ids, or its rows read off the component
    /// ([`component_chunks`]); on file each batch of points read
    /// straight into code buffers, or each scanned chunk's codes.
    pub(super) fn code_chunks(
        self,
        store: &VortexRdfStore,
        columns: &[QuadColumn],
        batch_rows: usize,
    ) -> Result<CodeChunkStream> {
        observe!(ServedRunChunks);
        let columns: Arc<[QuadColumn]> = Arc::from(columns);
        Ok(match self {
            ServedRead::Memory(MemoryRead::Gather { ids, .. }) => {
                // A base whose code columns decode once hands them out.
                let (all, asked) = store.base_code_sources(&columns).ok_or_else(|| {
                    VortexRdfError::Vortex(vortex_error::vortex_err!(
                        "the base's code columns failed to decode"
                    ))
                })?;
                gathered_code_chunks(all, asked, &columns, id_windows(ids, batch_rows))
            }
            ServedRead::Memory(MemoryRead::Component { plan }) => {
                component_chunks(plan, columns, batch_rows, Ok)?
            }
            #[cfg(feature = "file-io")]
            ServedRead::File { file, plan } => file::code_chunks(file, plan, columns, batch_rows)?,
        })
    }

    /// The view's base rows of at least `columns` (primary column names),
    /// `batch_rows` rows each, in its index's order: in memory the base's
    /// rows gathered at each window of its ids, or its code chunks of all
    /// four columns read off the component ([`component_chunks`]), each as
    /// the primary struct ([`primary_struct`]); on file each of the plan's
    /// chunks as the primary columns, or for a TypedObject `store` each batch
    /// of its ids taken from the base.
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
                component_chunks(plan, QuadColumn::ALL, batch_rows, |codes| {
                    primary_struct(all_four(codes))
                })?
            }
            #[cfg(feature = "file-io")]
            ServedRead::File { file, plan } => {
                file::row_chunks(store, file, plan, columns, batch_rows).await?
            }
        })
    }
}

/// An in-memory served view's chunks off its index component, `batch_rows`
/// rows each, in its index's order, each `chunk` of its code columns
/// `columns`: its span read in the pieces [`ServedSpan::pieces`] cuts it
/// into, each piece's codes read when the stream reaches it
/// ([`InMemoryServePlan::window_code_columns`]). A range past the point-read
/// cap is read up to an in-memory chunk's rows ahead
/// ([`in_memory_chunk_rows`]), each piece cut into the chunks it holds, which
/// share its buffers ([`code_batches`]); any other span's pieces are its
/// windows, each piece's codes a chunk.
///
/// [`ServedSpan::pieces`]: crate::store::indexes::serve::ServedSpan::pieces
fn component_chunks<T: Send + 'static>(
    plan: &InMemoryServePlan,
    columns: impl AsRef<[QuadColumn]> + Send + 'static,
    batch_rows: usize,
    chunk: impl Fn(Vec<Buffer<TermCode>>) -> Result<T> + Copy + Send + 'static,
) -> Result<BoxStream<'static, Result<T>>> {
    let rows = plan.span()?.clone();
    let (pieces, ahead) = (
        rows.pieces(batch_rows, in_memory_chunk_rows()),
        rows.reads_ahead(),
    );
    let plan = plan.clone();
    let codes = stream::iter(pieces)
        .map(move |piece| plan.window_code_columns(&rows, piece, columns.as_ref()));
    if !ahead {
        return Ok(codes.map(move |codes| codes.and_then(chunk)).boxed());
    }
    Ok(cut_each(codes, move |codes| {
        code_batches(codes, batch_rows).map(move |codes| codes.and_then(chunk))
    }))
}
