//! A keep's pass over a served file view reads the view's rows a bounded
//! piece at a time, on the thread that reads: the keeps' codes and the row
//! ids of a piece come through the index's chunk probes and are tested
//! before the next piece is read, so the codes of a wide run are never held
//! whole. Every shape of view whose rows are known is passed so
//! ([`shapes`]), and so are the rows a pass finds in an unlocated run. The
//! fixture's runs are short, so these tests force the most rows a pass reads
//! at once down to [`PIECE`].

use super::*;
use crate::store::test_hooks::{ForcedPassReadRows, ForcedPointReadsDecline, ForcedYieldRows};

/// The most rows a pass reads at once here.
const PIECE: usize = 500;

/// A view a pass reads: its name, itself, its rows in the index's order, and
/// whether it lists them beside their row ids.
type Shape = (&'static str, VortexRdfStore, Vec<[TermCode; 4]>, bool);

/// `?p2??` of `store` in each shape a pass reads: its whole run, one range
/// of `index:posg`; the runs of six of its objects, every other one, as a
/// keep's searches found them; and the rows of every third subject, as a
/// pass kept them, held by a window of them all so that no keep waits on
/// them.
async fn shapes(store: &VortexRdfStore) -> [Shape; 3] {
    let (run, want) = p2_view(store).await;
    let objects = Keep::set(objects_of(&want).into_iter().step_by(2));
    let searched = kept_now(&run, QuadColumn::O, &objects).await;
    let thirds = Keep::set(subject_codes(&want).into_iter().step_by(3));
    let listed = brute_keep(&want, QuadColumn::S, &thirds);
    let kept = kept_now(&run, QuadColumn::S, &thirds).await;
    let kept = kept.window(0, listed.len()).await.unwrap();
    let in_runs = brute_keep(&want, QuadColumn::O, &objects);
    [
        ("the whole run", run, want, false),
        ("searched runs", searched, in_runs, false),
        ("kept rows", kept, listed, true),
    ]
}

/// All but the first and the last few subjects of `rows`, as one range of
/// codes: too wide to move the run to the base's rows of it, so a pass tests
/// every row.
fn most_subjects(rows: &[[TermCode; 4]]) -> Keep {
    let subjects = subject_codes(rows);
    Keep::range(subjects[20]..subjects[subjects.len() - 20])
}

/// The rows of each read of its index's row ids `rec` saw a pass make, in
/// order.
fn ids_read(rec: &Recorder) -> Vec<usize> {
    rec.picked(|e| match e {
        Event::RidsRead(rows) => Some(*rows),
        _ => None,
    })
}

/// `rows` rows cut into pieces of [`PIECE`], the last of what is left.
fn pieces_of(rows: usize) -> Vec<usize> {
    (0..rows)
        .step_by(PIECE)
        .map(|start| PIECE.min(rows - start))
        .collect()
}

/// That the rows of `kept`, which are `expected`, carry their own base row
/// ids: those a window of 97 of them selects, read off the base, are the
/// window's rows, whichever window.
async fn assert_own_ids(kept: &VortexRdfStore, expected: &[[TermCode; 4]], tag: &str) {
    for (i, rows) in expected.chunks(97).enumerate() {
        let window = kept.window(97 * i, 97).await.unwrap();
        let mut rows = rows.to_vec();
        rows.sort_unstable();
        let by_id = base_ordered_codes(&window).await;
        assert_eq!(by_id, rows, "{tag}: the ids of window {i}");
    }
}

/// A pass of every row reads each shape of view a piece at a time through
/// the probes, with no scan and nothing spawned: it keeps the rows brute
/// force keeps, in the index's order, each with its own base row id. So too
/// where the pieces cross the leaves of the index's columns.
#[tokio::test]
async fn a_pass_reads_a_view_a_piece_at_a_time() {
    let (_dir, stock) = file_store().await;
    let quads = modular_quads(20_000, 7, 11);
    let index = Some(IndexType::SecondaryByCopy);
    let (_leaves, path) = write_chunked_store(&quads, 700, index, false, None).await;
    let leaves = VortexRdfStore::from_file(&path).await.unwrap();
    for (file, store) in [("one leaf", stock), ("leaves of 700 rows", leaves)] {
        for (shape, view, rows, carries_ids) in shapes(&store).await {
            let tag = format!("{file}, {shape}");
            let keep = most_subjects(&rows);
            let expected = brute_keep(&rows, QuadColumn::S, &keep);
            assert!(rows.len() > PIECE, "{tag}: several pieces");
            let _piece = ForcedPassReadRows::set(PIECE);
            let rec = Recorder::start();
            let (kept, paths) = keep_recorded(&view, QuadColumn::S, &keep).await;
            let read = if carries_ids {
                vec![]
            } else {
                pieces_of(rows.len())
            };
            assert_eq!(ids_read(&rec), read, "{tag}: the pieces read");
            assert_eq!(scans_and_spawns(&rec), (0, 0), "{tag}: no scan");
            let passed = KeepPaths::passed(rows.len());
            assert_kept(&kept, paths, passed, &expected, "index:posg", &tag).await;
            assert_own_ids(&kept, &expected, &tag).await;
        }
    }
}

/// A window's pass stops at the piece that holds the last row it reaches,
/// whatever the view's shape.
#[tokio::test]
async fn a_windows_pass_stops_at_the_piece_it_reaches() {
    let (_dir, store) = file_store().await;
    for (shape, view, rows, _) in shapes(&store).await {
        let keep = most_subjects(&rows);
        let expected = brute_keep(&rows, QuadColumn::S, &keep);
        let _piece = ForcedPassReadRows::set(PIECE);
        for (offset, pieces) in [(0, 1), (600, 2)] {
            let tag = format!("{shape}: ten rows from {offset}");
            let want = &expected[offset..offset + 10];
            let last = rows.iter().position(|row| *row == want[9]).unwrap();
            assert_eq!(last / PIECE + 1, pieces, "{tag}: the piece of the last");
            let rec = Recorder::start();
            let kept = view.keep(QuadColumn::S, &keep).await.unwrap();
            let window = kept.window(offset, 10).await.unwrap();
            assert_eq!(row_list(&window).await, want, "{tag}");
            let tested = (pieces * PIECE).min(rows.len());
            assert_eq!(reached(&rec), [(tested, offset + 10)], "{tag}");
        }
    }
}

/// `?pg?` of a by-copy store, matched afresh, and its rows in the index's
/// order: a run that its graph filters, unlocated until a read finds its
/// rows.
async fn unlocated_view(
    store: &VortexRdfStore,
    predicate: &str,
    graph: GraphName,
) -> (VortexRdfStore, Vec<[TermCode; 4]>) {
    let predicate = iri(predicate);
    let fresh = || matched_view(store, None, Some(&predicate), None, Some(&graph));
    let want = posg(base_ordered_codes(&fresh().await).await);
    let view = fresh().await;
    assert_eq!(served_component(&view), Some("index:posg"));
    assert_eq!(view.debug_serve_row_range(), None, "unlocated");
    (view, want)
}

/// A window's pass over a run no read has located reads the codes of the
/// rows it finds there a piece at a time too: of the one stretch of the run
/// it searches, it tests the pieces as far as the one that holds the last
/// row it reaches, and keeps the run located for the reads after it.
#[tokio::test]
async fn a_pass_reads_the_rows_it_finds_in_a_run_a_piece_at_a_time() {
    let (_dir, path) = write_store_file(
        graphed_quads(20_000),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    for (offset, pieces) in [(0, 1), (600, 2), (1_200, 3)] {
        let tag = format!("ten rows from {offset}");
        let (view, rows) = unlocated_view(&store, "p2", GraphName::DefaultGraph).await;
        let keep = most_subjects(&rows);
        let expected = brute_keep(&rows, QuadColumn::S, &keep);
        let _piece = ForcedPassReadRows::set(PIECE);
        let want = &expected[offset..offset + 10];
        let last = rows.iter().position(|row| *row == want[9]).unwrap();
        assert_eq!(last / PIECE + 1, pieces, "{tag}: the piece of the last");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::S, &keep).await.unwrap();
        let window = kept.window(offset, 10).await.unwrap();
        assert_eq!(row_list(&window).await, want, "{tag}");
        assert_eq!(reached(&rec), [(pieces * PIECE, offset + 10)], "{tag}");
        assert_eq!(rec.count(&Event::ServedRunLocated), 1, "{tag}: located");
        let whole = kept_now(&view, QuadColumn::S, &keep).await;
        assert_eq!(row_list(&whole).await, expected, "{tag}: every row after");
        assert_own_ids(&whole, &expected, &tag).await;
        assert_eq!(rec.count(&Event::ServedRunLocated), 1, "{tag}: once");
    }
}

/// A by-copy file of 20,000 quads of one predicate `p`, one run of
/// `index:posg` in the quads' order, and its store: the first 9,000 in the
/// default graph, the others in `g1`.
async fn two_graphs_store() -> (tempfile::TempDir, VortexRdfStore) {
    let quad = |i| {
        let subject = format!("http://example.org/s{i:05}");
        let graph = numbered_graph(usize::from(i >= 9_000));
        let object = format!("o{}", i / 2_500);
        make_quad(&subject, "http://example.org/p", &object, graph)
    };
    let (dir, path) = write_store_file(
        (0..20_000).map(quad).collect(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    (dir, VortexRdfStore::from_file(&path).await.unwrap())
}

/// A window's pass searches an unlocated run as far as the piece that holds
/// the last row it reaches, and leaves it unlocated then: ten rows of the
/// default graph lie in the first 8,192 of the run, and a read after the
/// window still finds all 9,000.
#[tokio::test]
async fn a_windows_pass_searches_a_run_as_far_as_it_reaches() {
    let (_dir, store) = two_graphs_store().await;
    let (view, rows) = unlocated_view(&store, "p", GraphName::DefaultGraph).await;
    assert_eq!(rows.len(), 9_000);
    let keep = most_subjects(&rows);
    let expected = brute_keep(&rows, QuadColumn::S, &keep);
    let rec = Recorder::start();
    let kept = view.keep(QuadColumn::S, &keep).await.unwrap();
    let window = kept.window(0, 10).await.unwrap();
    assert_eq!(row_list(&window).await, expected[..10]);
    let searched = rec.picked(|e| match e {
        Event::ServedRunPiece(rows) => Some(rows.end - rows.start),
        _ => None,
    });
    assert_eq!(searched, [8_192], "the rows searched");
    assert_eq!(rec.count(&Event::ServedRunLocated), 0, "unlocated");
    let whole = kept_now(&view, QuadColumn::S, &keep).await;
    assert_eq!(row_list(&whole).await, expected, "every row after");
}

/// A pass that finds its rows in an unlocated run yields to the runtime
/// between its reads too, its searches of the run among them: of a run of
/// 20,000 rows, those of graph `g1` its last 11,000, before it searches past
/// the first 8,192, which hold none, before it tests the first of the three
/// pieces of the rows it found, and before it tests the last.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_pass_yields_between_the_reads_of_an_unlocated_run() {
    let (_dir, store) = two_graphs_store().await;
    let (view, rows) = unlocated_view(&store, "p", iri_graph("g1")).await;
    assert_eq!(rows.len(), 11_000);
    let keep = most_subjects(&rows);
    let expected = brute_keep(&rows, QuadColumn::S, &keep);
    let kept = view.keep(QuadColumn::S, &keep).await.unwrap();
    let _piece = ForcedPassReadRows::set(4_000);
    let _yields = ForcedYieldRows::set(8_000);
    let (window, yields) = polled(kept.window(1, expected.len()));
    assert_eq!(yields, 3);
    assert_eq!(row_list(&window.unwrap()).await, expected[1..]);
}

/// A pass yields to the runtime between its pieces, each too short to yield
/// within: of six pieces, before the third and the fifth, once the rows of
/// two have been read since the last yield.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_pass_yields_between_its_pieces() {
    let (_dir, store) = file_store().await;
    let (run, rows) = p2_view(&store).await;
    assert_eq!(pieces_of(rows.len()).len(), 6);
    let keep = most_subjects(&rows);
    let _piece = ForcedPassReadRows::set(PIECE);
    let _yields = ForcedYieldRows::set(2 * PIECE as u64);
    let (kept, yields) = polled(kept_now(&run, QuadColumn::S, &keep));
    assert_eq!(yields, 2);
    let expected = brute_keep(&rows, QuadColumn::S, &keep);
    assert_eq!(row_list(&kept).await, expected);
}

/// Where no probe reads the index's columns, a pass scans each piece's rows
/// alone, whatever the view's shape.
#[tokio::test]
async fn a_pass_without_probes_scans_a_piece_at_a_time() {
    let (_dir, store) = file_store().await;
    for (shape, view, rows, _) in shapes(&store).await {
        let keep = most_subjects(&rows);
        let _piece = ForcedPassReadRows::set(PIECE);
        let _decline = ForcedPointReadsDecline::set(true);
        let rec = Recorder::start();
        let kept = kept_now(&view, QuadColumn::S, &keep).await;
        let scans = rec.count_where(|e| matches!(e, Event::ServedPositionsScanned(_)));
        assert_eq!(scans, rows.len().div_ceil(PIECE), "{shape}: a scan a piece");
        let expected = brute_keep(&rows, QuadColumn::S, &keep);
        assert_eq!(row_list(&kept).await, expected, "{shape}");
    }
}

/// A pass reads what no probe does through Vortex, a piece at a time too:
/// here one leaf of the index's subjects, its rows 6,300..7,000, compressed
/// with pcodec. Each piece of a range takes its own rows off that leaf, and
/// a piece of runs or kept rows that reaches it is scanned; every other
/// leaf, and every piece that misses this one, is read through the probes.
#[tokio::test]
async fn a_pass_reads_a_leaf_without_a_probe_a_piece_at_a_time() {
    let unprobed = Some(Unprobed::IndexLeaf {
        component: "index:posg",
        column: "s",
        leaf: 9,
    });
    let quads = modular_quads(20_000, 7, 11);
    let index = Some(IndexType::SecondaryByCopy);
    let (_dir, path) = write_chunked_store(&quads, 700, index, false, unprobed).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let (run, in_run) = p2_view(&store).await;
    let first = run.debug_serve_row_range().unwrap().start as usize;
    assert!(first < 6_300 && first + in_run.len() > 7_000);
    for (shape, view, rows, _) in shapes(&store).await {
        // The places of the view's rows in the index, ascending as they are.
        let mut places = (first..).zip(&in_run);
        let at = |row| places.find(|(_, other)| *other == row).unwrap().0;
        let places: Vec<usize> = rows.iter().map(at).collect();
        let in_leaf = |place: &usize| (6_300..7_000).contains(place);
        let reaching = (places.chunks(PIECE)).filter(|piece| piece.iter().any(in_leaf));
        let (reaching, pieces) = (reaching.count(), places.len().div_ceil(PIECE));
        assert!(0 < reaching && reaching < pieces, "{shape}: {reaching}");

        let keep = most_subjects(&rows);
        let _piece = ForcedPassReadRows::set(PIECE);
        let rec = Recorder::start();
        let kept = kept_now(&view, QuadColumn::S, &keep).await;
        let taken = rec.rows(|e| match e {
            Event::LocatedVortexRead(rows) => Some(*rows),
            _ => None,
        });
        let scans = rec.count(&Event::RowScan);
        let want = match shape {
            "the whole run" => (700, 0),
            _ => (0, reaching),
        };
        assert_eq!((taken, scans), want, "{shape}: read through Vortex");
        let expected = brute_keep(&rows, QuadColumn::S, &keep);
        assert_eq!(row_list(&kept).await, expected, "{shape}");
        assert_own_ids(&kept, &expected, shape).await;
    }
}
