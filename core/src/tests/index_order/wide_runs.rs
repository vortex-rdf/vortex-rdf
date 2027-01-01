//! A served file view whose rows are one range of its index wider than a
//! point read takes. Its code reads, one-shot and streamed, take the range
//! through the index's chunk probes on the thread that reads, only the
//! columns its terms leave free, where a scan would decode every column in
//! splits; the small windows of a stream are read ahead of it. Where no
//! probe reads the index's columns, a scan of the range's rows does.

use super::*;
use crate::store::test_hooks::{ForcedPointReadsDecline, ForcedYieldRows};
use crate::store::view::selection::point_sized;

/// `?p2??` of the by-copy file ([`file_store`]), one range of `index:posg`
/// past the point-read cap, beside its rows in the index's order.
async fn wide_view() -> (tempfile::TempDir, VortexRdfStore, Vec<[TermCode; 4]>) {
    let (dir, store) = file_store().await;
    let (view, want) = p2_view(&store).await;
    assert!(!point_sized(want.len() as u64), "a range past the cap");
    (dir, view, want)
}

/// The rows of each read of codes `rec` saw go through the probes, in order.
fn probe_reads(rec: &Recorder) -> Vec<usize> {
    rec.picked(|e| match e {
        Event::PointCodesRead(rows) => Some(*rows),
        _ => None,
    })
}

/// How many scans `rec` saw, and how many splits spawned.
fn scans_and_spawns(rec: &Recorder) -> (usize, usize) {
    (rec.count(&Event::RowScan), rec.count(&Event::SplitSpawned))
}

/// A wide range's one-shot code read, and a wide window's of it, take it in
/// one read of the columns the view's terms leave free, with no scan and
/// nothing spawned.
#[tokio::test]
async fn a_wide_range_is_read_whole_through_the_probes() {
    let (_dir, view, want) = wide_view().await;
    let window = view.window(100, 2_000).await.unwrap();
    for (tag, view, want) in [
        ("the range", &view, want.clone()),
        ("a window of it", &window, slice_of(&want, 100, 2_000)),
    ] {
        let rec = Recorder::start();
        assert_eq!(row_list(view).await, want, "{tag}: in the index's order");
        assert_eq!(scans_and_spawns(&rec), (0, 0), "{tag}");
        assert_eq!(probe_reads(&rec), [want.len()], "{tag}: in one read");
        assert_eq!(
            served_codes_read(&rec),
            [["s", "o", "g"]],
            "{tag}: not the pinned predicate"
        );
    }
}

/// A code stream reads a wide range ahead of its windows, in pieces that
/// grow from one window fourfold, each cut into the windows it holds, with
/// no scan and nothing spawned: dropped after its first window it has read
/// that window alone, and a window as wide as the range is one read. Only
/// the columns asked are read.
#[tokio::test]
async fn code_streams_read_a_wide_range_ahead() {
    let (_dir, view, want) = wide_view().await;
    let rec = Recorder::start();
    let (rows, sizes) = collect_code_chunks(&view, &[QuadColumn::O, QuadColumn::S], 64).await;
    let asked: Vec<_> = want.iter().map(|&[s, _, o, _]| [o, s]).collect();
    assert_eq!(rows, asked, "the columns asked, in the index's order");
    assert!(
        sizes[..sizes.len() - 1].iter().all(|&n| n == 64),
        "windows of 64 rows but the last: {sizes:?}"
    );
    assert_eq!(scans_and_spawns(&rec), (0, 0), "drained");
    let pieces = [64, 256, 1_024, want.len() - 1_344];
    assert_eq!(probe_reads(&rec), pieces, "in growing pieces");
    assert_eq!(served_codes_read(&rec), [["s", "o"]; 4]);

    let rec = Recorder::start();
    let mut stream = view.code_chunks(&QuadColumn::ALL, 64).unwrap();
    let first = stream.next().await.unwrap().unwrap();
    drop(stream);
    assert_eq!(code_chunk_rows::<4>(&first), want[..64]);
    assert_eq!(scans_and_spawns(&rec), (0, 0), "the first window");
    assert_eq!(probe_reads(&rec), [64], "the first window alone");

    let rec = Recorder::start();
    let (rows, sizes) = collect_code_chunks(&view, &QuadColumn::ALL, 100_000).await;
    assert_eq!((rows, sizes), (want.clone(), vec![want.len()]));
    assert_eq!(probe_reads(&rec), [want.len()], "one window, one read");
}

/// A wide range that spans several leaves of the index's columns is read from
/// each in turn, one-shot and by a stream whose pieces end inside them.
#[tokio::test]
async fn a_wide_range_over_several_leaves_is_read_in_order() {
    let leaf_rows = 1_000;
    let quads = modular_quads(20_000, 7, 11);
    let index = Some(IndexType::SecondaryByCopy);
    let (_dir, path) = write_chunked_store(&quads, leaf_rows, index, false, None).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let (view, want) = p2_view(&store).await;
    assert!(want.len() > 2 * leaf_rows);
    let rec = Recorder::start();
    assert_eq!(row_list(&view).await, want, "one-shot");
    for batch in [64, 300] {
        let (rows, _) = collect_code_chunks(&view, &QuadColumn::ALL, batch).await;
        assert_eq!(rows, want, "streamed, {batch} rows a chunk");
    }
    assert_eq!(scans_and_spawns(&rec), (0, 0));
}

/// A wide range's one-shot code read yields to the runtime as it decodes:
/// between every 1,000 rows here of each of its three free columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_wide_range_read_yields_to_the_runtime() {
    let (_dir, view, want) = wide_view().await;
    assert_eq!(want.len().div_ceil(1_000), 3);
    let _yields = ForcedYieldRows::set(1_000);
    let (rows, yields) = polled(row_list(&view));
    assert_eq!(rows, want);
    assert_eq!(yields, 3 * 2, "between the three pieces of each column");
}

/// A code stream of a wide range yields to the runtime between the pieces it
/// reads ahead, each too short to yield within: of its 500, 2,000 and last
/// few hundred rows, before the last, once 2,100 rows have passed.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_wide_ranges_stream_yields_between_its_pieces() {
    let (_dir, view, want) = wide_view().await;
    assert!((2_501..4_600).contains(&want.len()));
    let _yields = ForcedYieldRows::set(2_100);
    let ((rows, _), yields) = polled(collect_code_chunks(&view, &QuadColumn::ALL, 500));
    assert_eq!(rows, want);
    assert_eq!(yields, 1);
}

/// Where no probe reads the index's columns, a wide range is read by a scan
/// of its rows on the calling task: the one-shot read by one, a stream by
/// one a piece.
#[tokio::test]
async fn a_wide_range_without_probes_is_scanned() {
    let (_dir, view, want) = wide_view().await;
    let _decline = ForcedPointReadsDecline::set(true);
    let scanned = |rec: &Recorder| -> Vec<u64> {
        rec.picked(|e| match e {
            Event::ServedPositionsScanned(rows) => Some(rows.end - rows.start),
            _ => None,
        })
    };
    let listed = |rec: &Recorder| rec.count_where(|e| matches!(e, Event::ServedPositionsListed(_)));
    let rows = want.len() as u64;

    let rec = Recorder::start();
    assert_eq!(row_list(&view).await, want, "one-shot");
    assert_eq!(scans_and_spawns(&rec), (1, 0), "one-shot");
    assert_eq!(scanned(&rec), [rows], "one-shot");
    assert_eq!(listed(&rec), 0, "one-shot");
    assert!(probe_reads(&rec).is_empty(), "one-shot");

    let rec = Recorder::start();
    let (streamed, _) = collect_code_chunks(&view, &QuadColumn::ALL, 1_000).await;
    assert_eq!(streamed, want, "streamed");
    assert_eq!(scans_and_spawns(&rec), (2, 0), "streamed");
    assert_eq!(scanned(&rec), [1_000, rows - 1_000], "streamed");
    assert_eq!(listed(&rec), 0, "streamed");
    assert!(probe_reads(&rec).is_empty(), "streamed");
}

/// A run whose rows a residual graph scatters is no range: its codes come
/// from one scan of the run under that filter, which spreads over the workers
/// as a base scan comparing the graph's codes alone does, past 32 splits, a
/// stream from its first rows on.
#[tokio::test]
async fn a_scattered_runs_scan_spreads_by_what_its_filter_compares() {
    let leaf_rows = 32;
    for (leaves, spawned) in [(32, 0), (33, 33)] {
        // `p2`'s run fills whole leaves of the index, the third `leaves` of
        // the seven predicates' runs.
        let quads = graphed_quads(7 * leaves * leaf_rows);
        let index = Some(IndexType::SecondaryByCopy);
        let (_dir, path) = write_chunked_store(&quads, leaf_rows, index, false, None).await;
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        let (p2, default) = (iri("p2"), GraphName::DefaultGraph);
        let view = matched_view(&store, None, Some(&p2), None, Some(&default)).await;
        assert_eq!(view.debug_serve_row_range(), None, "scattered");
        let rec = Recorder::start();
        let rows = row_list(&view).await;
        assert!(rows.len() > leaves * leaf_rows / 2);
        assert_eq!(scans_and_spawns(&rec), (1, spawned), "{leaves} leaves");
        let rec = Recorder::start();
        let (streamed, _) = collect_code_chunks(&view, &QuadColumn::ALL, 256).await;
        assert_eq!(streamed, rows, "{leaves} leaves");
        let after_the_first = spawned.saturating_sub(1);
        assert_eq!(scans_and_spawns(&rec), (1, after_the_first), "streamed");
    }
}

/// The quads of a wide range still come from a scan of it in splits, so the
/// first of them wait for one split's terms and not for the range's.
#[tokio::test]
async fn a_wide_range_decodes_its_quads_split_by_split() {
    let (_dir, view, want) = wide_view().await;
    let rec = Recorder::start();
    let quads: Vec<Quad> = view.quads().try_collect().await.unwrap();
    assert_eq!(quads.len(), want.len());
    assert_eq!(rec.count(&Event::RowScan), 1);
    assert!(probe_reads(&rec).is_empty(), "no read of the whole range");
    let decoded = rec.count_where(|e| matches!(e, Event::StreamDecode(_)));
    assert!(decoded > 1, "{decoded} chunks decoded");
}
