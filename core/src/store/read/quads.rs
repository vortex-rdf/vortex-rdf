//! Quad streaming: the chunk-granularity decode stream behind `quads`,
//! `quads_vec`, their shared-term twins and the N-Triples/N-Quads export's
//! stream, one pipeline for every row representation ([`ChunkDecode`]).

use futures::stream::BoxStream;
use futures::{Stream, StreamExt, stream};
use oxrdf::Quad;

use crate::common::quad::NQuadLines;
use crate::error::Result;
use crate::store::array::batch_ranges;
use crate::store::layouts::ChunkDecode;
use crate::store::{Backend, MemoryBase, SharedQuad, VortexRdfStore};

use super::deferred;
use super::rows::quad_codes;
use crate::observe::observe;
use crate::store::schema::PRIMARY_COLUMNS;

#[cfg(feature = "file-io")]
mod file;

/// How a file read takes a view's rows, a served view's off its serve plan
/// in its index's order either way. In memory a stream takes 65,536 rows a
/// chunk and a collected read decodes one chunk without a stream, so only a
/// file read tells the two apart.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(feature = "file-io"), allow(dead_code))]
enum QuadRead {
    /// Streamed a chunk at a time (`quads`, `shared_quad_chunks`, the
    /// N-Triples/N-Quads export).
    Streamed,
    /// Collected whole (`quads_vec`, `shared_quads_vec`): a one-shot read,
    /// which on file reads a pending filter's masks first.
    Collected,
}

impl VortexRdfStore {
    // ── quads streaming ───────────────────────────────────────────────────────

    /// Stream every quad this view covers, one at a time, in the serving
    /// index's order for a served view, else in base row order. Nothing is
    /// read until the first poll, and a failure to set the read up arrives
    /// as the stream's first item. An in-memory view is read and decoded
    /// 65,536 rows at a time, as the stream is pulled.
    pub fn quads(&self) -> Box<dyn Stream<Item = Result<Quad>> + Unpin + Send + '_> {
        Box::new(
            self.chunk_stream::<Quad>(QuadRead::Streamed)
                .flat_map(stream::iter),
        )
    }

    /// Every quad this view covers, in [`quads`](Self::quads)' order, in one
    /// exactly-sized `Vec`: the decoded chunks are collected first, so the
    /// total is known before a quad is moved. Prefer it to
    /// `quads().try_collect()`, which grows its `Vec` one quad at a time.
    pub async fn quads_vec(&self) -> Result<Vec<Quad>> {
        self.decoded_vec::<Quad>().await
    }

    /// Every quad this view covers as [`SharedQuad`]s in one exactly-sized
    /// `Vec`, the rows and order of [`quads_vec`](Self::quads_vec): each
    /// distinct term of a chunk is decoded once and shared by reference count
    /// across the rows repeating it, with no per-row parse into oxrdf terms.
    pub async fn shared_quads_vec(&self) -> Result<Vec<SharedQuad>> {
        self.decoded_vec::<SharedQuad>().await
    }

    /// The chunk stream of [`SharedQuad`]s behind
    /// [`shared_quads_vec`](Self::shared_quads_vec): each item is one decoded
    /// chunk (a scan split, a read by id, or at most 65,536 rows of an
    /// in-memory view), for a consumer that converts whole
    /// batches without per-quad stream overhead. A chunk's error, or a
    /// failure to set the read up, arrives as a one-element `vec![Err(..)]`.
    pub fn shared_quad_chunks(
        &self,
    ) -> Box<dyn Stream<Item = Vec<Result<SharedQuad>>> + Unpin + Send + '_> {
        Box::new(self.chunk_stream::<SharedQuad>(QuadRead::Streamed))
    }

    /// This view's chunks as N-Triples/N-Quads lines ([`NQuadLines`]), each
    /// chunk's rows written straight from its columns, every term in the
    /// N-Triples form they store (no oxrdf parse and re-escape per term, as
    /// [`quads`](Self::quads) pays): what the N-Triples/N-Quads export
    /// writes.
    ///
    /// Rows come in [`quads`](Self::quads)' order: a served view's in its
    /// index's order, read off its serve plan, any other's in base row
    /// order.
    pub(in crate::store) fn nquad_line_chunks(&self) -> BoxStream<'_, Vec<Result<NQuadLines>>> {
        self.chunk_stream::<NQuadLines>(QuadRead::Streamed)
    }

    /// Collect every decoded chunk, then flatten into one exactly-sized `Vec`.
    /// An in-memory view is one chunk ([`in_memory_chunk`](Self::in_memory_chunk)),
    /// taken as it decodes, with no chunk stream around it; a file view's
    /// chunks are read as a one-shot read reads them (see `file_chunks`).
    async fn decoded_vec<T: ChunkDecode>(&self) -> Result<Vec<T>> {
        if self.has_pending_keeps() {
            return Box::pin(self.resolved().await?.decoded_vec::<T>()).await;
        }
        match &self.quads.backend {
            Backend::InMemory(memory) => {
                let chunk = self.in_memory_chunk::<T>(memory)?;
                flattened(chunk.len(), [chunk])
            }
            #[cfg(feature = "file-io")]
            Backend::File(_) => {
                let chunks: Vec<Vec<Result<T>>> =
                    self.chunk_stream::<T>(QuadRead::Collected).collect().await;
                flattened(chunks.iter().map(Vec::len).sum(), chunks)
            }
        }
    }

    /// The one chunk stream behind every read above, built on the first poll,
    /// a build failure as one error chunk: in memory chunks of at most
    /// [`IN_MEMORY_CHUNK_ROWS`] rows
    /// ([`in_memory_chunks`](Self::in_memory_chunks)), each decoded when
    /// pulled, without suspending; on file the chunks of `file_chunks`, read
    /// as `mode` asks.
    #[cfg_attr(
        not(feature = "file-io"),
        allow(
            clippy::only_used_in_recursion,
            reason = "without file-io every read is in memory, which takes no mode"
        )
    )]
    fn chunk_stream<T: ChunkDecode>(&self, mode: QuadRead) -> BoxStream<'_, Vec<Result<T>>> {
        if self.has_pending_keeps() {
            return deferred(
                async move { Ok(self.resolved().await?.chunk_stream::<T>(mode)) },
                |e| vec![Err(e)],
            );
        }
        observe!(ChunkStream);
        match &self.quads.backend {
            Backend::InMemory(memory) => deferred(
                self.in_memory_chunks::<T>(memory, in_memory_chunk_rows()),
                |e| vec![Err(e)],
            ),
            #[cfg(feature = "file-io")]
            Backend::File(base) => deferred(self.file_chunks::<T>(base, mode), |e| vec![Err(e)]),
        }
    }

    /// An in-memory view's rows as decoded chunks of at most `chunk_rows`
    /// rows, `memory` its base, in [`quads`](Self::quads)' order, each read
    /// and decoded when it is pulled, without suspending: the rows are in
    /// memory and an in-memory store's dictionary is resident. A served
    /// view's chunks are windows of its plan's run
    /// ([`decode_windows`](crate::store::indexes::InMemoryServePlan::decode_windows)),
    /// any other view's are its base rows as [`row_chunks`](Self::row_chunks)
    /// cuts them (a contiguous selection sliced, an id list gathered a window
    /// of ids a pull), a Dictionary view's few rows read point by point
    /// straight into their code buffers and decoded from them
    /// ([`in_memory_point_codes`](Self::in_memory_point_codes)).
    async fn in_memory_chunks<'a, T: ChunkDecode>(
        &'a self,
        memory: &'a MemoryBase,
        chunk_rows: usize,
    ) -> Result<BoxStream<'a, Vec<Result<T>>>> {
        Ok(match &memory.serve {
            // A served view decodes the matched quads from the index
            // component's run a window at a time; the selection may stay
            // pending (the plan never needs it).
            Some(plan) => stream::iter(plan.decode_windows::<T>(chunk_rows)?).boxed(),
            None => {
                let layout = &self.layout;
                match self.in_memory_point_codes(memory, &PRIMARY_COLUMNS)? {
                    // A few rows of a Dictionary view decode from their code
                    // buffers, read point by point as the bindings' code read
                    // reads them, a window of them a chunk.
                    Some(codes) => {
                        let codes = quad_codes(codes)?;
                        let windows = batch_ranges(codes[0].len(), chunk_rows);
                        stream::iter(windows.map(move |window| {
                            observe!(InMemoryChunk(window.len()));
                            let codes = codes.each_ref().map(|c| c.slice(window.clone()));
                            T::decode_codes(layout, &codes)
                        }))
                        .boxed()
                    }
                    None => self
                        .base_chunks(layout.strategy().primary_column_names(), chunk_rows)
                        .await?
                        .map(move |rows| match rows {
                            Ok(rows) => {
                                observe!(InMemoryChunk(rows.len()));
                                T::decode(layout, &rows)
                            }
                            Err(e) => vec![Err(e)],
                        })
                        .boxed(),
                }
            }
        })
    }

    /// An in-memory view's rows as one decoded chunk, `memory` its base,
    /// without suspending: the rows are in memory and an in-memory store's
    /// dictionary is resident.
    ///
    /// A served view reads its plan's run, a slice or
    /// point reads of the component's run. Every other read is the base's rows
    /// in base row order, gathered over the exact selection
    /// ([`in_memory_base_rows`](Self::in_memory_base_rows)), a Dictionary
    /// view's few rows read point by point straight into their code buffers
    /// ([`in_memory_point_codes`](Self::in_memory_point_codes)).
    fn in_memory_chunk<T: ChunkDecode>(&self, memory: &MemoryBase) -> Result<Vec<Result<T>>> {
        Ok(match &memory.serve {
            // A served view decodes the matched quads from the index
            // component's contiguous run instead of gathering the primary
            // columns at scattered row ids; the selection may stay pending
            // (the plan never needs it).
            Some(plan) => plan.decode::<T>()?,
            // A few rows of a Dictionary view decode from their code buffers,
            // read point by point as the bindings' code read reads them.
            None => match self.in_memory_point_codes(memory, &PRIMARY_COLUMNS)? {
                Some(codes) => T::decode_codes(&self.layout, &quad_codes(codes)?),
                None => T::decode(&self.layout, &self.in_memory_base_rows(memory)?),
            },
        })
    }
}

/// The `total` rows of `chunks`, in order, moved into one exactly-sized `Vec`;
/// a row's error is the result.
fn flattened<T>(total: usize, chunks: impl IntoIterator<Item = Vec<Result<T>>>) -> Result<Vec<T>> {
    let mut rows = Vec::with_capacity(total);
    for chunk in chunks {
        for row in chunk {
            rows.push(row?);
        }
    }
    Ok(rows)
}

/// The most rows a chunk of an in-memory view's chunk stream holds (`quads`,
/// `shared_quad_chunks`, the N-Triples/N-Quads export), and the most a served
/// view's code or row stream reads ahead off its index component: a stream
/// holds one chunk's decoded rows, not the view's.
const IN_MEMORY_CHUNK_ROWS: usize = 65_536;

/// The rows [`chunk_stream`](VortexRdfStore::chunk_stream) cuts an in-memory
/// view's chunks to, and the most a served stream reads ahead off its index
/// component: [`IN_MEMORY_CHUNK_ROWS`], or what a test forced on this thread.
pub(super) fn in_memory_chunk_rows() -> usize {
    #[cfg(test)]
    if let Some(rows) = crate::store::test_hooks::forced_chunk_rows() {
        return rows;
    }
    IN_MEMORY_CHUNK_ROWS
}
