//! A file view's quads as decoded chunks
//! ([`file_chunks`](VortexRdfStore::file_chunks)): read as its serve plan or
//! its file read plan has them, point by point as one chunk or split by
//! split, each chunk decoded inside its split's read or on the stream
//! ([`SplitChunk`], [`ChunkDecoder`]).

use futures::future::{self, BoxFuture};
use futures::stream::{self, BoxStream};
use futures::{FutureExt as _, StreamExt, TryFutureExt as _};
use vortex_array::ArrayRef;
use vortex_buffer::Buffer;
use vortex_error::VortexError;
use vortex_layout::scan::scan_builder::ScanBuilder;

use crate::error::{Result, VortexRdfError};
use crate::io::read::{available_parallelism, inline_splits, spawned_splits};
use crate::observe::observe;
use crate::store::indexes::{PlanRead, serve::ServeDecode};
use crate::store::layouts::{ChunkDecode, ResolvedLayout};
use crate::store::read::file_plan::{CollectedPlan, FileReadScope, StreamedPlan};
use crate::store::read::rows::{BaseRead, quad_codes};
use crate::store::scan::file_reads::{self, KeptRows, MaskedRows};
use crate::store::scan::file_scans::{ScanDriver, split_window};
use crate::store::scan::read_plan::ExactRead;
use crate::store::schema::TermCode;
use crate::store::{FileBase, VortexRdfStore};

use super::QuadRead;

/// A file view's rows as decoded chunks.
type Chunks<T> = BoxStream<'static, Vec<Result<T>>>;

impl VortexRdfStore {
    /// A file view's rows as decoded chunks.
    ///
    /// A served view reads its plan's run: point reads for a point-sized
    /// located run (a Dictionary copy's straight into code buffers, decoded
    /// from them), a row-count-split scan for a wide one, the plan's filter
    /// scan for an unlocated one. Every other read is the base's rows in base
    /// row order, read as the file read's plan has it
    /// ([`file_plan`](crate::store::read::file_plan)), one-shot for a
    /// collected read (`mode`) and streamed otherwise: a filter's kept rows
    /// ([`masked_chunks`](Self::masked_chunks)), or a stream's split by split
    /// ([`decoded_split_reads`](Self::decoded_split_reads)); rows read by id
    /// ([`ExactRead`](crate::store::scan::read_plan::ExactRead)) as one chunk,
    /// and the restricted scan split by split
    /// ([`exact_chunks`](Self::exact_chunks)).
    pub(super) async fn file_chunks<T: ChunkDecode>(
        &self,
        base: &FileBase,
        mode: QuadRead,
    ) -> Result<Chunks<T>> {
        let FileBase {
            file, serve: plan, ..
        } = base;
        // A served view streams from the answering index's own columns,
        // where the matching rows are one contiguous run of zones the scan
        // prunes to, rather than scattering row-id reads across the file.
        // The plan's filter selects exactly the rows this view's selection
        // names (see `FileServePlan`).
        if let Some(plan) = plan {
            return match plan.read()? {
                // Rows taken point by point (kept rows, or a small located
                // run), as one chunk.
                PlanRead::Points(positions) => {
                    let decoder = plan.decoder();
                    // A Dictionary copy's rows decode from their code
                    // buffers, read as the bindings' code read reads them; a
                    // string copy's from its rows.
                    let chunk = if decoder.decodes_codes() {
                        match plan.codes_at(file, &positions).await {
                            Ok(codes) => decoder.decode_codes_async::<T>(&codes).await,
                            Err(e) => vec![Err(e)],
                        }
                    } else {
                        match plan.rows_at(file, &positions).await {
                            Ok(rows) => decoder.decode_columns_async::<T>(&rows).await,
                            Err(e) => vec![Err(e)],
                        }
                    };
                    Ok(stream::iter([chunk]).boxed())
                }
                // Any other run streams the plan's scan.
                PlanRead::Scan(scan) => {
                    let decoder = ServedDecoder {
                        decode: plan.decoder().clone(),
                    };
                    self.scan_chunks(scan, decoder)
                }
            };
        }
        let primary = self.layout.strategy().primary_column_names();
        if mode == QuadRead::Collected {
            return match self.collected_plan(base, primary).await? {
                CollectedPlan::Masked(masked) => self.masked_chunks(&masked).await,
                CollectedPlan::Exact(scope, read) => self.exact_chunks(scope, read).await,
            };
        }
        match self.streamed_plan::<KeptRows>(base, primary).await? {
            // Each split's mask evaluated as the stream reaches it, under the
            // row-scan driver.
            StreamedPlan::SplitReads(reads) => {
                let spawn = ScanDriver::for_row_scan(reads.len()) == ScanDriver::Spawned;
                Ok(self.decoded_split_reads(reads, spawn))
            }
            StreamedPlan::Exact(scope, read) => self.exact_chunks(scope, read).await,
        }
    }

    /// The chunks of `read` over `scope`: rows read by id decode as one
    /// chunk, with no scan machinery, a Dictionary view's
    /// read point by point from their code buffers
    /// ([`FileReadScope::point_codes`]), as the bindings' code read reads
    /// them; the restricted scan decodes split by split
    /// ([`scan_chunks`](Self::scan_chunks)), as a point read that declines
    /// does.
    async fn exact_chunks<T: ChunkDecode>(
        &self,
        scope: FileReadScope<'_>,
        read: ExactRead,
    ) -> Result<Chunks<T>> {
        let read = match read {
            ExactRead::Points(rows) if self.layout.holds_codes() => {
                return match scope.point_codes(rows).await? {
                    Some(codes) => {
                        let chunk = T::decode_codes_async(&self.layout, &quad_codes(codes)?).await;
                        Ok(stream::iter([chunk]).boxed())
                    }
                    None => self.scan_chunks(scope.scan()?, self.layout.clone()),
                };
            }
            read => read,
        };
        match scope.rows(read).await? {
            BaseRead::Rows(rows) => {
                let chunk = T::decode_async(&self.layout, &rows).await;
                Ok(stream::iter([chunk]).boxed())
            }
            BaseRead::Scan(scan) => self.scan_chunks(*scan, self.layout.clone()),
        }
    }

    /// A one-shot read's chunks of the rows `masked` keeps (a filter's split
    /// masks): point by point as one chunk, read inline (a Dictionary view's
    /// straight into its code buffers, as the bindings' code read reads
    /// them), or else one chunk per split with a match
    /// ([`MaskedRows::split_reads`]). Those split reads are spawned onto the
    /// tokio runtime whenever there is more than one and a runtime is
    /// current, whatever the row-scan driver's split limit: the read is
    /// collected whole, so many splits' reads overlap their decodes, where a
    /// single split, read inline, spares a spawn's latency. Each chunk
    /// decodes inside its split's read
    /// ([`decoded_split_reads`](Self::decoded_split_reads)).
    async fn masked_chunks<T: ChunkDecode>(&self, masked: &MaskedRows<'_>) -> Result<Chunks<T>> {
        let points = if self.layout.holds_codes() {
            match masked.point_codes().await? {
                Some(codes) => Some(T::decode_codes_async(&self.layout, &quad_codes(codes)?).await),
                None => None,
            }
        } else {
            match masked.points().await? {
                Some(rows) => Some(T::decode_async(&self.layout, &rows).await),
                None => None,
            }
        };
        if let Some(chunk) = points {
            return Ok(stream::iter([chunk]).boxed());
        }
        let reads: Vec<_> = (masked.split_reads()?.into_iter())
            .map(|read| read.map_ok(|rows| rows.map(KeptRows::Rows)).boxed())
            .collect();
        let spawn = reads.len() > 1 && tokio::runtime::Handle::try_current().is_ok();
        Ok(self.decoded_split_reads(reads, spawn))
    }

    /// The rows of split `reads` (one per split, in split order) decoded into
    /// chunks of `T`: the reads spawned onto the runtime when `spawn`,
    /// [`split_window`] in flight, or polled inline. Each chunk decodes
    /// inside its split's read, from its code buffers where the read read
    /// them point by point, else from its rows, so spawned splits decode on
    /// the runtime's workers, a file-backed dictionary's awaiting its window
    /// reads there; a file-backed chunk of fewer than
    /// [`TASK_DECODE_MIN_ROWS`] rows decodes on the stream.
    fn decoded_split_reads<T: ChunkDecode>(
        &self,
        tasks: Vec<file_reads::SplitRead<KeptRows>>,
        spawn: bool,
    ) -> Chunks<T> {
        let window = split_window();
        let file_backed_dictionary =
            matches!(&self.layout, ResolvedLayout::Dictionary(access) if access.is_file_backed());
        let decoding: Vec<_> = tasks
            .into_iter()
            .map(|task| {
                let layout = self.layout.clone();
                async move {
                    let chunk = match task.await? {
                        None => return Ok(None),
                        Some(KeptRows::Rows(rows)) => {
                            if !file_backed_dictionary {
                                SplitChunk::Decoded(T::decode(&layout, &rows))
                            } else if rows.len() < TASK_DECODE_MIN_ROWS {
                                SplitChunk::Undecoded(rows)
                            } else {
                                SplitChunk::Decoded(T::decode_async(&layout, &rows).await)
                            }
                        }
                        Some(KeptRows::Codes(codes)) => {
                            let codes = quad_codes(codes).map_err(VortexError::from)?;
                            if !file_backed_dictionary {
                                SplitChunk::Decoded(T::decode_codes(&layout, &codes))
                            } else if codes[0].len() < TASK_DECODE_MIN_ROWS {
                                SplitChunk::UndecodedCodes(codes)
                            } else {
                                SplitChunk::Decoded(T::decode_codes_async(&layout, &codes).await)
                            }
                        }
                    };
                    Ok(Some(chunk))
                }
            })
            .collect();
        let rows = if spawn {
            spawned_splits(decoding, window).left_stream()
        } else {
            inline_splits(decoding).right_stream()
        };
        let layout = self.layout.clone();
        rows.filter_map(|split| future::ready(split.transpose()))
            .then(move |chunk| finished_on_stream(&layout, chunk))
            .boxed()
    }

    /// `scan`'s chunks decoded through `decoder`; a split's read error is
    /// one error chunk, which the later chunks still follow, and an error
    /// preparing the scan is the stream's only item, as the masks-first split
    /// reads do. The scan's split futures are driven here
    /// ([`ScanBuilder::build`]): where a tokio runtime is current, every
    /// split is spawned onto it ([`spawned_splits`]), up to the window
    /// Vortex's own scan stream keeps, its concurrency per core; with none
    /// there is nothing to spawn onto, and the splits are polled
    /// inline ([`inline_splits`]), as the other file reads run
    /// ([`ScanDriver::for_row_scan`]). Without a file-backed dictionary the
    /// decode runs inside the split futures (the scan's map function). Under
    /// a file-backed dictionary every chunk passes on undecoded, its compact
    /// code columns, and decodes as the stream reaches it: with a runtime,
    /// spawned onto it with [`STREAM_DECODE_AHEAD`] decodes in flight ahead
    /// of the consumer, so the splits that run ahead hold codes and at most
    /// [`STREAM_DECODE_AHEAD`] chunks beyond the consumer's are decoded; with
    /// none, on the stream itself, a chunk at a time.
    fn scan_chunks<T: ChunkDecode>(
        &self,
        scan: ScanBuilder<ArrayRef>,
        decoder: impl ChunkDecoder<T>,
    ) -> Result<Chunks<T>> {
        observe!(RowScan);
        let window = scan.concurrency() * available_parallelism();
        let file_backed_dictionary =
            matches!(&self.layout, ResolvedLayout::Dictionary(access) if access.is_file_backed());
        let in_task = decoder.clone();
        let splits = scan
            .map(move |chunk| {
                Ok(if file_backed_dictionary {
                    SplitChunk::Undecoded(chunk)
                } else {
                    SplitChunk::Decoded(in_task.decode(&chunk))
                })
            })
            .build()?;
        let runtime = tokio::runtime::Handle::try_current().is_ok();
        let splits = if runtime {
            spawned_splits(splits, window).left_stream()
        } else {
            inline_splits(splits).right_stream()
        };
        let chunks = splits.filter_map(|split| future::ready(split.transpose()));
        let chunks: Chunks<T> = if runtime && file_backed_dictionary {
            use vortex_io::session::RuntimeSessionExt as _;
            let handle = crate::session::VORTEX_SESSION.handle();
            chunks
                .map(move |chunk| handle.spawn(finished_on_stream(&decoder, chunk)))
                .buffered(STREAM_DECODE_AHEAD)
                .boxed()
        } else {
            chunks
                .then(move |chunk| finished_on_stream(&decoder, chunk))
                .boxed()
        };
        Ok(chunks)
    }
}

/// The fewest rows a file-backed Dictionary chunk has for its split read
/// ([`decoded_split_reads`](VortexRdfStore::decoded_split_reads)) to decode
/// it. A smaller chunk gains little from a worker and would decode there
/// against windows out of that core's cache, so it decodes on the stream, on
/// the thread that reads it.
const TASK_DECODE_MIN_ROWS: usize = 1024;

/// The decodes a file-backed Dictionary scan keeps in flight ahead of its
/// consumer ([`scan_chunks`](VortexRdfStore::scan_chunks)): with the chunk
/// the consumer holds, at most this many plus one chunks are decoded at once,
/// whatever the core count, and up to this many decode concurrently.
const STREAM_DECODE_AHEAD: usize = 2;

/// A chunk as a split task hands it on: decoded, or left for the stream to
/// decode (a file-backed dictionary's: every chunk of a scan, and a split
/// read's small one), as rows or as the four code buffers a point read read.
enum SplitChunk<T> {
    Decoded(Vec<Result<T>>),
    Undecoded(ArrayRef),
    UndecodedCodes([Buffer<TermCode>; 4]),
}

/// `chunk` finished on the stream: decoded rows as they are, an undecoded
/// chunk decoded through `decoder` (awaiting a file-backed dictionary's
/// reads), an error as one error chunk. The stream awaits the future, or
/// spawns it ahead of its consumer
/// ([`scan_chunks`](VortexRdfStore::scan_chunks)).
fn finished_on_stream<T: ChunkDecode, D: ChunkDecoder<T>>(
    decoder: &D,
    chunk: vortex_error::VortexResult<SplitChunk<T>>,
) -> impl Future<Output = Vec<Result<T>>> + Send + use<T, D> {
    match chunk {
        Ok(SplitChunk::Decoded(rows)) => future::ready(rows).left_future(),
        Ok(SplitChunk::Undecoded(chunk)) => {
            observe!(StreamDecode(chunk.len()));
            decoder.decode_async(chunk).right_future()
        }
        Ok(SplitChunk::UndecodedCodes(codes)) => {
            observe!(StreamDecode(codes[0].len()));
            decoder.decode_codes_async(codes).right_future()
        }
        Err(e) => future::ready(vec![Err(VortexRdfError::Vortex(e))]).left_future(),
    }
}

/// How a file read's scanned chunks decode into `T` rows: synchronously
/// inside the scan's split tasks, or awaiting a file-backed dictionary.
trait ChunkDecoder<T>: Clone + Send + Sync + 'static {
    /// `chunk`'s rows, decoded without suspending.
    fn decode(&self, chunk: &ArrayRef) -> Vec<Result<T>>;
    /// `chunk`'s rows, resolving a file-backed dictionary's codes with a read
    /// of its child.
    fn decode_async(&self, chunk: ArrayRef) -> BoxFuture<'static, Vec<Result<T>>>;
    /// The rows of the four code buffers `codes` (rows read point by point),
    /// resolving a file-backed dictionary's codes as
    /// [`decode_async`](Self::decode_async) does.
    fn decode_codes_async(
        &self,
        codes: [Buffer<TermCode>; 4],
    ) -> BoxFuture<'static, Vec<Result<T>>>;
}

/// Chunks of the quad table's primary columns.
impl<T: ChunkDecode> ChunkDecoder<T> for ResolvedLayout {
    fn decode(&self, chunk: &ArrayRef) -> Vec<Result<T>> {
        T::decode(self, chunk)
    }

    fn decode_async(&self, chunk: ArrayRef) -> BoxFuture<'static, Vec<Result<T>>> {
        let layout = self.clone();
        async move { T::decode_async(&layout, &chunk).await }.boxed()
    }

    fn decode_codes_async(
        &self,
        codes: [Buffer<TermCode>; 4],
    ) -> BoxFuture<'static, Vec<Result<T>>> {
        let layout = self.clone();
        async move { T::decode_codes_async(&layout, &codes).await }.boxed()
    }
}

/// Chunks of a serving index child's projected columns.
#[derive(Clone)]
struct ServedDecoder {
    decode: ServeDecode,
}

impl<T: ChunkDecode> ChunkDecoder<T> for ServedDecoder {
    fn decode(&self, chunk: &ArrayRef) -> Vec<Result<T>> {
        self.decode.decode_columns::<T>(chunk)
    }

    fn decode_async(&self, chunk: ArrayRef) -> BoxFuture<'static, Vec<Result<T>>> {
        let decode = self.decode.clone();
        async move { decode.decode_columns_async::<T>(&chunk).await }.boxed()
    }

    fn decode_codes_async(
        &self,
        codes: [Buffer<TermCode>; 4],
    ) -> BoxFuture<'static, Vec<Result<T>>> {
        let decode = self.decode.clone();
        async move { decode.decode_codes_async::<T>(&codes).await }.boxed()
    }
}

#[cfg(test)]
mod tests {
    use oxrdf::Quad;

    use super::*;
    use crate::observe::{Event, Recorder};
    use crate::store::SharedQuad;
    use crate::store::layouts::dictionary::{DictAccess, FileBackedDict};
    use crate::{LayoutStrategy, export_rdf};

    /// The rows, shared rows and N-Quads lines of `store`, each read
    /// whole, and the row counts of the chunks behind them that their
    /// streams decoded.
    async fn read_whole(
        store: &VortexRdfStore,
    ) -> ((Vec<Quad>, Vec<SharedQuad>, Vec<u8>), Vec<usize>) {
        let rec = Recorder::start();
        let quads = store.quads_vec().await.unwrap();
        let shared = store.shared_quads_vec().await.unwrap();
        let mut lines = Vec::new();
        export_rdf(store.clone(), &mut lines, oxrdfio::RdfFormat::NQuads)
            .await
            .unwrap();
        let left = rec.picked(|e| match e {
            Event::StreamDecode(rows) => Some(*rows),
            _ => None,
        });
        ((quads, shared, lines), left)
    }

    /// The chunks of the file at `path`, in scan order, by row count.
    async fn chunk_rows(path: &std::path::Path) -> Vec<usize> {
        let native = crate::tests::open_mapped(path).await;
        let chunks: Vec<ArrayRef> = native
            .scan()
            .unwrap()
            .into_stream()
            .unwrap()
            .map(|chunk| chunk.unwrap())
            .collect()
            .await;
        chunks.iter().map(|chunk| chunk.len()).collect()
    }

    /// A file-backed Dictionary store's chunks decode on the stream side,
    /// every chunk at any size, over a mapped file and over dictionary reads
    /// that wait: a scan of the whole store, or of a run an index serves,
    /// leaves each of its chunks to the stream, and the rows are those of the
    /// store loaded in memory. A match read by its filter's masks a split at
    /// a time keeps its own placement: its split reads decode a chunk of
    /// [`TASK_DECODE_MIN_ROWS`] rows or more and leave a smaller one to the
    /// stream, and they read those rows too.
    #[tokio::test]
    async fn file_backed_chunks_decode_on_the_stream() {
        // Each whole read is three: the rows, the shared rows, the export.
        for count in [600, 3000] {
            let quads = crate::tests::modular_quads(count, 7, 50);
            let (_dir, path) =
                crate::tests::write_store_file(quads, LayoutStrategy::Dictionary, vec![]).await;
            assert_eq!(chunk_rows(&path).await, [count]);
            let loaded = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
            let (want, _) = read_whole(&loaded).await;

            let mapped = VortexRdfStore::from_file(&path).await.unwrap();
            assert!(mapped.dict_reader().unwrap().is_file_backed());
            let (got, left) = read_whole(&mapped).await;
            assert!(got == want, "{count} mapped rows");
            assert_eq!(left, [count; 3], "{count} mapped rows");

            let native = crate::tests::open_mapped(&path).await;
            let waiting_dict = FileBackedDict::open_with_waiting_reads(&native)
                .await
                .unwrap()
                .expect("the written dictionary child must be window-searchable");
            let mut waiting = mapped.clone();
            waiting.layout = ResolvedLayout::Dictionary(DictAccess::FileBacked(waiting_dict));
            let (got, left) = read_whole(&waiting).await;
            assert!(got == want, "{count} waiting rows");
            assert_eq!(left, [count; 3], "{count} waiting rows");
        }

        // A predicate's rows over a store without an index: its filter's
        // masks first, then the rows they keep, a split's read at a time,
        // which the export takes for 86 rows too (the one-shot reads take
        // so few point by point, as one chunk on the stream's thread).
        let p = oxrdf::NamedNode::new("http://example.org/p1").unwrap();
        for (count, modulus, small) in [(4000, 3, None), (600, 7, Some(86))] {
            let quads = crate::tests::modular_quads(count, modulus, 50);
            let (_dir, path) =
                crate::tests::write_store_file(quads, LayoutStrategy::Dictionary, vec![]).await;
            let loaded = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
            let loaded = loaded
                .match_pattern(None, Some(&p), None, None)
                .await
                .unwrap();
            let (want, _) = read_whole(&loaded).await;
            let mapped = VortexRdfStore::from_file(&path).await.unwrap();
            let filtered = mapped
                .match_pattern(None, Some(&p), None, None)
                .await
                .unwrap();
            assert!(matches!(
                filtered.quads.file(),
                Some(FileBase {
                    filter: crate::store::FileFilter::Pending(_),
                    serve: None,
                    ..
                })
            ));
            let (got, left) = read_whole(&filtered).await;
            assert!(got == want, "{count} filtered rows");
            assert_eq!(left, Vec::from_iter(small), "{count} filtered rows");
        }

        // The same rows as an index's run, too wide to point-read, scanned
        // as a chunk of 1,024 rows and one of 309, each left to the stream.
        let quads = crate::tests::modular_quads(4000, 3, 50);
        let (_dir, path) = crate::tests::write_store_file(
            quads,
            LayoutStrategy::Dictionary,
            vec![crate::IndexType::SecondaryByCopy],
        )
        .await;
        let loaded = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
        let loaded = loaded
            .match_pattern(None, Some(&p), None, None)
            .await
            .unwrap();
        let (want, _) = read_whole(&loaded).await;
        let mapped = VortexRdfStore::from_file(&path).await.unwrap();
        let served = mapped
            .match_pattern(None, Some(&p), None, None)
            .await
            .unwrap();
        assert!(matches!(
            served.quads.file(),
            Some(FileBase { serve: Some(_), .. })
        ));
        let (got, left) = read_whole(&served).await;
        assert!(got == want, "served rows");
        assert_eq!(
            left,
            [1024, 309].repeat(3),
            "served chunks left to the stream"
        );
    }

    /// The reads that scan a file, with no tokio runtime: a bare executor on
    /// a plain thread reads every row of a Dictionary store (the restricted
    /// scan), over a mapped file and over dictionary reads that wait, every
    /// row of a Default store, and an index's run too wide to read point by
    /// point (its serve plan's scan), each whole, shared and exported. They
    /// run inline, spawning nothing, decode on the stream the same chunks
    /// they decode there inside a runtime (where their splits are spawned),
    /// and read the rows of the store loaded in memory.
    #[tokio::test]
    async fn scanned_reads_read_a_file_outside_a_tokio_runtime() {
        let quads = crate::tests::modular_quads(4000, 3, 50);
        let (_dir, path) = crate::tests::write_store_file(
            quads.clone(),
            LayoutStrategy::Dictionary,
            vec![crate::IndexType::SecondaryByCopy],
        )
        .await;
        let (_default_dir, default_path) =
            crate::tests::write_store_file(quads, LayoutStrategy::Default, vec![]).await;
        let p = oxrdf::NamedNode::new("http://example.org/p1").unwrap();
        let loaded = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
        let mapped = VortexRdfStore::from_file(&path).await.unwrap();
        let served = mapped
            .match_pattern(None, Some(&p), None, None)
            .await
            .unwrap();
        assert!(matches!(
            served.quads.file(),
            Some(FileBase { serve: Some(_), .. })
        ));
        let loaded_served = loaded
            .match_pattern(None, Some(&p), None, None)
            .await
            .unwrap();
        let native = crate::tests::open_mapped(&path).await;
        let waiting_dict = FileBackedDict::open_with_waiting_reads(&native)
            .await
            .unwrap()
            .expect("the written dictionary child must be window-searchable");
        let mut waiting = mapped.clone();
        waiting.layout = ResolvedLayout::Dictionary(DictAccess::FileBacked(waiting_dict));
        let default_loaded = VortexRdfStore::from_file_in_memory(&default_path)
            .await
            .unwrap();
        let default_mapped = VortexRdfStore::from_file(&default_path).await.unwrap();

        let every_row = read_whole(&loaded).await.0;
        // The label, the view, its rows, and whether its chunks decode on the
        // stream (a file-backed dictionary's do; a Default store's decode in
        // their split futures).
        for (label, view, want, decodes_on_stream) in [
            ("every row", mapped, every_row.clone(), true),
            ("every row, waiting reads", waiting, every_row, true),
            (
                "every row, Default layout",
                default_mapped,
                read_whole(&default_loaded).await.0,
                false,
            ),
            (
                "served run",
                served,
                read_whole(&loaded_served).await.0,
                true,
            ),
        ] {
            let rec = Recorder::start();
            let (got, left_inside) = read_whole(&view).await;
            assert!(
                rec.count(&Event::SplitSpawned) > 0,
                "{label}: inside a runtime the splits are spawned"
            );
            drop(rec);
            assert!(got == want, "{label}: rows inside a runtime");
            assert_eq!(
                !left_inside.is_empty(),
                decodes_on_stream,
                "{label}: chunks decoded on the stream inside a runtime: {left_inside:?}"
            );

            let (got, left, spawned) = std::thread::spawn(move || {
                futures::executor::block_on(async {
                    let rec = Recorder::start();
                    let (got, left) = read_whole(&view).await;
                    (got, left, rec.count(&Event::SplitSpawned))
                })
            })
            .join()
            .unwrap_or_else(|_| panic!("{label}: a scan must not panic without a tokio runtime"));
            assert_eq!(
                spawned, 0,
                "{label}: no runtime to spawn onto, so nothing spawned"
            );
            assert!(got == want, "{label}: rows outside a runtime");
            assert_eq!(
                left, left_inside,
                "{label}: the same chunks decoded on the stream outside a runtime"
            );
        }
    }

    /// A file scan decodes at most [`STREAM_DECODE_AHEAD`] chunks beyond
    /// those its consumer has pulled, however far the scan's splits run
    /// ahead: a file-backed Dictionary store of eight chunks, its chunk
    /// stream polled a chunk at a time, has after each poll decoded no more
    /// chunks than that, and by its end every chunk once. The polls that
    /// wait count too: the decodes ahead peak while the consumer waits for
    /// its next chunk, and are one fewer once it has it.
    #[tokio::test]
    async fn a_file_scan_decodes_at_most_its_decode_ahead_beyond_the_consumer() {
        const CHUNKS: usize = 8;
        const ROWS: usize = 1024;
        let quads = crate::tests::modular_quads(CHUNKS * ROWS, 7, 50);
        let (_dir, path) = crate::tests::write_chunked_store_file(&quads, ROWS).await;
        assert_eq!(chunk_rows(&path).await, [ROWS; CHUNKS]);
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        assert!(store.dict_reader().unwrap().is_file_backed());

        let rec = Recorder::start();
        let decoded_so_far = || rec.count_where(|e| matches!(e, Event::StreamDecode(_)));
        let mut chunks = store.shared_quad_chunks();
        let (mut pulled, mut rows) = (0, 0);
        loop {
            let polled = futures::poll!(chunks.next());
            let decoded = decoded_so_far();
            assert!(
                decoded <= pulled + STREAM_DECODE_AHEAD,
                "{decoded} chunks decoded with {pulled} pulled"
            );
            match polled {
                std::task::Poll::Pending => tokio::task::yield_now().await,
                std::task::Poll::Ready(Some(chunk)) => {
                    pulled += 1;
                    rows += chunk.into_iter().map(Result::unwrap).count();
                }
                std::task::Poll::Ready(None) => break,
            }
        }
        assert_eq!(decoded_so_far(), CHUNKS, "every chunk decoded once");
        assert_eq!((pulled, rows), (CHUNKS, CHUNKS * ROWS));
    }
}
