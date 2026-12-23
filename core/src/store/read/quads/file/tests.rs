use oxrdf::Quad;

use super::*;
use crate::observe::{Event, Recorder};
use crate::store::SharedQuad;
use crate::store::layouts::dictionary::{DictAccess, FileBackedDict};
use crate::{LayoutStrategy, export_rdf};

/// The rows, shared rows and N-Quads lines of `store`, each read
/// whole, and the row counts of the chunks behind them that their
/// streams decoded.
async fn read_whole(store: &VortexRdfStore) -> ((Vec<Quad>, Vec<SharedQuad>, Vec<u8>), Vec<usize>) {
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
