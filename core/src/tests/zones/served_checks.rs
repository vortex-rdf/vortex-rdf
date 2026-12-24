//! A by-copy run bound to a graph, served off its index (`index:posg`) in
//! the index's order: in memory the run's graph is checked inside its
//! component, on file its child is scanned under the graph's filter. A
//! match tests no row of the run, and a window tests it only up to its last
//! row: in memory the run's zones in run order, on file, with no offset, the
//! run's first pieces. Windows and partitions answer as slices of the whole
//! view, in both residencies. On file a count reads the run's graph inside
//! its keys' run, and no row id: once, kept for every count after, or not
//! at all once a narrowing located the run; a capped count reads it in the
//! growing pieces a window of its first rows reads, up to the piece that
//! meets the cap. Narrowings count their own rows.

use std::num::NonZeroUsize;
use std::ops::Range;

use super::*;
use crate::store::scan::pieces::FIRST_PIECE_ROWS;
use crate::store::test_hooks::ForcedZones;

/// The graph of no row of the `type` run: [`served_stores`] holds it on one
/// quad of another predicate, so the run's check keeps no row.
const NO_RUN_GRAPH: usize = 18;

/// [`Graphs::Seventeen`]'s quads, by copy, beside one quad of another
/// predicate in graph [`NO_RUN_GRAPH`]: every zone of the `type` run holds
/// all seventeen graphs, more than a zone records, so the check neither
/// skips a zone nor counts one from its record. Read from one file into
/// memory and from the file.
pub(super) async fn served_stores() -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 2]) {
    let mut quads = zone_quads(Graphs::Seventeen);
    quads.push(make_quad(
        "http://example.org/other",
        "http://example.org/other",
        "elsewhere",
        numbered_graph(NO_RUN_GRAPH),
    ));
    let (dir, path) =
        write_store_file(quads, LayoutStrategy::Dictionary, IndexConfig::Copy.types()).await;
    let memory = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    (dir, [("memory", memory), ("file", file)])
}

/// Rows of [`wide_store`]'s `type` run: more than the first two pieces a
/// window of a run's first rows reads on file (40,960 rows).
const WIDE_RUN: usize = 50_000;

/// [`WIDE_RUN`] quads `(s{i}, type, "Taxon", g(i))`, their graphs
/// [`Graphs::Seventeen`]'s, by copy, read from the file: a served run its
/// graph filters, wider than a window's first two pieces.
async fn wide_store() -> (tempfile::TempDir, VortexRdfStore) {
    let quads = (0..WIDE_RUN)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:05}"),
                "http://example.org/type",
                "Taxon",
                numbered_graph(Graphs::Seventeen.of(i)),
            )
        })
        .collect();
    let (dir, path) =
        write_store_file(quads, LayoutStrategy::Dictionary, IndexConfig::Copy.types()).await;
    (dir, VortexRdfStore::from_file(&path).await.unwrap())
}

/// `(? type ? g{k})`, matched for its rows.
pub(super) async fn graph_view(store: &VortexRdfStore, k: usize) -> VortexRdfStore {
    store
        .match_pattern(None, Some(&iri("type")), None, Some(&numbered_graph(k)))
        .await
        .unwrap()
}

/// Rows `offset..offset + limit` of `rows`, clamped to them.
fn slice_of(rows: &[String], offset: usize, limit: usize) -> &[String] {
    let start = offset.min(rows.len());
    &rows[start..offset.saturating_add(limit).min(rows.len())]
}

/// In memory, a served run bound to a graph is matched with its check left
/// pending: the match reads no graph inside the component, and the view's
/// rows are bounded by the run's width until a count or read finds them.
#[tokio::test]
async fn in_memory_matches_check_no_row() {
    let _zones = ForcedZones::set(true);
    let (_dir, [(_, memory), _]) = served_stores().await;
    let rec = Recorder::start();
    let view = graph_view(&memory, 1).await;
    assert_eq!(
        rec.count_where(|e| matches!(e, Event::ComponentChecked(_))),
        0,
        "the match checks no row"
    );
    assert_eq!(served_component(&view), Some("index:posg"));
    assert_eq!(
        view.view_statistics().rows,
        RowCountHint::at_most(RUN),
        "the run's width bounds the rows"
    );
    let size = view.size().await.unwrap();
    assert_eq!(size, RUN.div_ceil(17), "graph 1's rows");
    assert_eq!(view.view_statistics().rows, RowCountHint::exact(size));
}

/// In memory, a window of a served run bound to a graph checks the run's
/// zones only up to its last row: ten rows from its start, its first zone.
#[tokio::test]
async fn in_memory_windows_check_only_their_zones() {
    let _zones = ForcedZones::set(true);
    let (_dir, [(_, memory), _]) = served_stores().await;
    let whole = quads_of(&graph_view(&memory, 1).await).await;
    let view = graph_view(&memory, 1).await;
    let rec = Recorder::start();
    let windowed = view.window(0, 10).await.unwrap();
    let checked = rec.rows(|e| match e {
        Event::ComponentChecked(rows) => Some(*rows),
        _ => None,
    });
    assert!(
        (1..=ZONE_ROWS as u64).contains(&checked),
        "{checked} rows checked for a window of ten"
    );
    assert_eq!(served_component(&windowed), Some("index:posg"));
    assert_eq!(quads_of(&windowed).await, &whole[..10]);
}

/// On file, a window with no offset of a served run its graph filters reads
/// the run's rows only up to its last: its first piece, with no read of the
/// whole run. A window past the run's matches reads every piece, which
/// locates the run once for every narrowing after it.
#[tokio::test]
async fn file_windows_read_their_first_pieces() {
    let (_dir, [_, (_, file)]) = served_stores().await;
    let whole = quads_of(&graph_view(&file, 1).await).await;
    let view = graph_view(&file, 1).await;
    let mut rec = Recorder::start();
    let windowed = view.window(0, 10).await.unwrap();
    let events = rec.take();
    let pieces: Vec<&std::ops::Range<u64>> = events
        .iter()
        .filter_map(|e| match e {
            Event::ServedRunPiece(rows) => Some(rows),
            _ => None,
        })
        .collect();
    assert_eq!(pieces.len(), 1, "one piece read: {pieces:?}");
    assert!(
        pieces[0].end - pieces[0].start <= FIRST_PIECE_ROWS as u64,
        "the first piece: {pieces:?}"
    );
    assert!(
        !events.contains(&Event::ServedRunLocated),
        "the run not located"
    );
    assert_eq!(served_component(&windowed), Some("index:posg"));
    assert_eq!(quads_of(&windowed).await, &whole[..10]);

    // A limit short of the run's width may cut, so the window reads.
    let rec = Recorder::start();
    let past = view.window(0, RUN - 1).await.unwrap();
    assert_eq!(quads_of(&past).await, whole, "every match");
    assert_eq!(rec.count(&Event::ServedRunLocated), 1, "the run located");
    let rec = Recorder::start();
    let later = view.window(10, 10).await.unwrap();
    assert_eq!(quads_of(&later).await, &whole[10..20]);
    assert_eq!(
        rec.count_where(|e| matches!(e, Event::ServedRunLocated | Event::ServedRunPiece(_))),
        0,
        "a later window cuts the located run"
    );
}

/// On file, a window with no offset of a served run its graph filters
/// stops at the piece that holds its last row, though that piece is not
/// the first: here the second, short of the run's end, so the run is not
/// located. The window is the run's first rows, the second piece's cut.
#[tokio::test]
async fn file_windows_stop_inside_a_later_piece() {
    let (_dir, file) = wide_store().await;
    let whole = quads_of(&graph_view(&file, 1).await).await;
    // Graph 1 holds every 17th row: 482 in the first piece, 2,410 in the
    // first two.
    let limit = 1_000;
    let view = graph_view(&file, 1).await;
    let mut rec = Recorder::start();
    let windowed = view.window(0, limit).await.unwrap();
    let events = rec.take();
    let pieces: Vec<&Range<u64>> = events
        .iter()
        .filter_map(|e| match e {
            Event::ServedRunPiece(rows) => Some(rows),
            _ => None,
        })
        .collect();
    assert_eq!(pieces.len(), 2, "two pieces read: {pieces:?}");
    assert!(
        pieces[1].end - pieces[0].start < WIDE_RUN as u64,
        "short of the run's end: {pieces:?}"
    );
    assert!(
        !events.contains(&Event::ServedRunLocated),
        "the run not located"
    );
    assert_eq!(served_component(&windowed), Some("index:posg"));
    assert_eq!(quads_of(&windowed).await, &whole[..limit]);
}

/// Windows and partitions of a served run bound to a graph, each of a view
/// matched afresh (nothing found before it), answer as slices of the whole
/// view, counts and rows, in the index's order, in memory and on file: for
/// two graphs, and a graph whose check keeps no row.
#[tokio::test]
async fn windows_and_partitions_answer_as_slices() {
    let _zones = ForcedZones::set(true);
    let (_dir, stores) = served_stores().await;
    for (residency, store) in &stores {
        for k in [1, 5, NO_RUN_GRAPH] {
            let tag = format!("{residency} g{k}");
            let whole = quads_of(&graph_view(store, k).await).await;
            let n = whole.len();
            assert_eq!(n, if k == NO_RUN_GRAPH { 0 } else { RUN / 17 + 1 });
            let windows = [
                (0, 1),
                (0, 10),
                (5, 100),
                (n / 2, 64),
                (n.saturating_sub(3), 10),
                (n, 10),
                (0, n),
                (0, n + 1),
                (1, n),
                (0, RUN),
            ];
            for (offset, limit) in windows {
                let windowed = graph_view(store, k)
                    .await
                    .window(offset, limit)
                    .await
                    .unwrap();
                let want = slice_of(&whole, offset, limit);
                assert_eq!(
                    windowed.size().await.unwrap(),
                    want.len(),
                    "{tag} ({offset}, {limit}): the count"
                );
                let windowed = graph_view(store, k)
                    .await
                    .window(offset, limit)
                    .await
                    .unwrap();
                assert_eq!(quads_of(&windowed).await, want, "{tag} ({offset}, {limit})");
            }
            for parts in 2..=4 {
                let view = graph_view(store, k).await;
                let mut rows = Vec::new();
                for part in view
                    .partitions(NonZeroUsize::new(parts).unwrap())
                    .await
                    .unwrap()
                {
                    rows.extend(quads_of(&part).await);
                }
                assert_eq!(rows, whole, "{tag}: {parts} partitions");
            }
        }
    }
}

/// What a count of a served file view must not show: the keys' run's row
/// ids read (scanned off the child, sorted, or read at rows), the base
/// filter evaluated, or the run located or read for a window.
fn reads_ids_or_base(e: &Event) -> bool {
    matches!(
        e,
        Event::RidScan
            | Event::IdsSorted(_)
            | Event::RidsRead(_)
            | Event::SplitEvaluated
            | Event::ServedRunLocated
            | Event::ServedRunPiece(_)
    )
}

/// The child rows each count of a served file run read, in order.
fn counted(rec: &Recorder) -> Vec<Range<u64>> {
    rec.picked(|e| match e {
        Event::ServedRunCounted(rows) => Some(rows.clone()),
        _ => None,
    })
}

/// On file, the count of a served run bound to a graph reads the run's
/// graph column inside its keys' run, once, and no row id, nor the base:
/// the rows the view reads, as in memory, for two graphs and a graph of no
/// row of the run, zones off and on.
#[tokio::test]
async fn file_counts_read_no_row_id() {
    let (_dir, [(_, memory), (_, file)]) = served_stores().await;
    for zones in [false, true] {
        let _zones = ForcedZones::set(zones);
        for k in [1, 5, NO_RUN_GRAPH] {
            let tag = format!("zones {zones}, g{k}");
            let rows = quads_of(&graph_view(&file, k).await).await.len();
            let view = graph_view(&file, k).await;
            let rec = Recorder::start();
            assert_eq!(view.size().await.unwrap(), rows, "{tag}");
            let reads = counted(&rec);
            assert_eq!(reads.len(), 1, "{tag}: one read: {reads:?}");
            assert_eq!(
                reads[0].end - reads[0].start,
                RUN as u64,
                "{tag}: the keys' run"
            );
            assert_eq!(
                rec.count_where(reads_ids_or_base),
                0,
                "{tag}: no row id read, no base filter"
            );
            assert_eq!(
                graph_view(&memory, k).await.size().await.unwrap(),
                rows,
                "{tag}: in memory"
            );
        }
    }
}

/// On file, a served run bound to the default graph counts as one bound to
/// a named graph does: [`Graphs::DefaultAndThree`]'s `type` run holds the
/// default graph on even rows and graph 3 on odd ones.
#[tokio::test]
async fn file_counts_the_default_graph() {
    let (_dir, path) = write_store_file(
        zone_quads(Graphs::DefaultAndThree),
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    )
    .await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    for k in [0, 3] {
        assert_eq!(quads_of(&graph_view(&file, k).await).await.len(), RUN / 2);
        let view = graph_view(&file, k).await;
        assert_eq!(served_component(&view), Some("index:posg"), "g{k}: served");
        let rec = Recorder::start();
        assert_eq!(view.size().await.unwrap(), RUN / 2, "g{k}");
        assert_eq!(counted(&rec).len(), 1, "g{k}: one read of the run");
        assert_eq!(rec.count_where(reads_ids_or_base), 0, "g{k}: no row id");
    }
}

/// On file, a count reuses what the plan found: a run a window with an
/// offset located counts its rows unread; a window of the run's first rows
/// locates nothing, so the count after it reads the run once, and keeps
/// what it counted for the count after that.
#[tokio::test]
async fn file_counts_reuse_what_the_plan_found() {
    let (_dir, [_, (_, file)]) = served_stores().await;
    let n = quads_of(&graph_view(&file, 1).await).await.len();

    let located = graph_view(&file, 1).await;
    located.window(10, 10).await.unwrap();
    let rec = Recorder::start();
    assert_eq!(located.size().await.unwrap(), n);
    assert!(counted(&rec).is_empty(), "the located rows answer");
    assert_eq!(rec.count_where(reads_ids_or_base), 0, "nothing read");

    let first = graph_view(&file, 1).await;
    first.window(0, 10).await.unwrap();
    let mut rec = Recorder::start();
    assert_eq!(first.size().await.unwrap(), n);
    assert_eq!(counted(&rec).len(), 1, "the run read once");
    rec.take();
    assert_eq!(first.size().await.unwrap(), n);
    assert!(counted(&rec).is_empty(), "the count kept");
}

/// Narrowings of a counted match count their own rows, not the count the
/// match kept on the plan they share: a window of its first rows, a window
/// past its rows, and its partitions. The match's count still answers it,
/// unread.
#[tokio::test]
async fn narrowings_of_a_counted_match_count_their_own_rows() {
    let (_dir, [_, (_, file)]) = served_stores().await;
    let view = graph_view(&file, 1).await;
    let n = view.size().await.unwrap();
    assert_eq!(n, RUN.div_ceil(17));

    let first = view.window(0, 10).await.unwrap();
    let rec = Recorder::start();
    assert_eq!(
        first.size_capped(100).await.unwrap(),
        10,
        "first rows, capped"
    );
    assert_eq!(first.size().await.unwrap(), 10, "first rows");
    assert!(first.exists().await.unwrap(), "first rows exist");
    assert!(counted(&rec).is_empty(), "the window's rows answer");

    let past = view.window(n, 10).await.unwrap();
    assert!(!past.exists().await.unwrap(), "past the rows");
    assert_eq!(past.size().await.unwrap(), 0, "past the rows");

    let parts = view
        .partitions(NonZeroUsize::new(3).unwrap())
        .await
        .unwrap();
    assert!(parts.len() > 1, "{} partitions", parts.len());
    let mut total = 0;
    for part in &parts {
        let count = part.size().await.unwrap();
        assert_eq!(count, quads_of(part).await.len(), "a part counts its rows");
        total += count;
    }
    assert_eq!(total, n, "the parts hold the rows");

    let rec = Recorder::start();
    assert_eq!(view.size().await.unwrap(), n, "the match's count");
    assert!(counted(&rec).is_empty(), "kept");
}

/// A served run its index did not locate (a string layout's, whose child
/// has no chunk probes) has no keys' run to count in: its counts, capped or
/// not, each of a view matched afresh, take the general path, which reads
/// the run's row ids or evaluates the base, and are the rows it reads.
#[tokio::test]
async fn string_layout_counts_take_the_general_count() {
    let (_dir, path) = write_store_file(
        zone_quads(Graphs::Seventeen),
        LayoutStrategy::Default,
        IndexConfig::Copy.types(),
    )
    .await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let rows = quads_of(&graph_view(&file, 1).await).await.len();
    assert_eq!(rows, RUN.div_ceil(17));
    let view = graph_view(&file, 1).await;
    assert_eq!(served_component(&view), Some("index:posg"), "served");
    for count in ["size", "size_capped(5)", "exists"] {
        let view = graph_view(&file, 1).await;
        let rec = Recorder::start();
        match count {
            "size" => assert_eq!(view.size().await.unwrap(), rows),
            "size_capped(5)" => assert_eq!(view.size_capped(5).await.unwrap(), rows.min(5)),
            _ => assert!(view.exists().await.unwrap()),
        }
        assert!(
            counted(&rec).is_empty(),
            "{count}: no keys' run to count in"
        );
        assert!(
            rec.count_where(reads_ids_or_base) > 0,
            "{count}: the general count: {:?}",
            rec.events()
        );
    }
}

/// On file, a capped count of a served run bound to a graph reads the run's
/// graph column in the growing pieces a window of its first rows reads,
/// stopping at the piece that meets the cap, and no row id: a cap the first
/// piece holds reads that piece alone; one past the matches reads to the
/// run's end. `exists` is the count capped at one.
#[tokio::test]
async fn file_capped_counts_stop_at_their_cap() {
    let (_dir, [_, (_, file)]) = served_stores().await;
    for k in [1, 5, NO_RUN_GRAPH] {
        let n = quads_of(&graph_view(&file, k).await).await.len();
        for cap in [1, 10, n.saturating_sub(1), n, n + 1, RUN, usize::MAX] {
            let tag = format!("g{k}, cap {cap}");
            let view = graph_view(&file, k).await;
            let rec = Recorder::start();
            assert_eq!(view.size_capped(cap).await.unwrap(), n.min(cap), "{tag}");
            assert_eq!(
                rec.count_where(reads_ids_or_base),
                0,
                "{tag}: no row id read, no base filter"
            );
            if k != NO_RUN_GRAPH && (1..=10).contains(&cap) {
                let pieces = counted(&rec);
                assert_eq!(pieces.len(), 1, "{tag}: the first piece holds them");
                assert!(
                    pieces[0].end - pieces[0].start <= FIRST_PIECE_ROWS as u64,
                    "{tag}: a first piece: {pieces:?}"
                );
            }
        }
        let view = graph_view(&file, k).await;
        let rec = Recorder::start();
        assert_eq!(view.exists().await.unwrap(), n > 0, "g{k}: exists");
        assert_eq!(
            rec.count_where(reads_ids_or_base),
            0,
            "g{k}: exists reads no id"
        );
    }
}

/// A capped count whose pieces reach the run's end has counted the run:
/// the count is kept, so a count after it reads nothing; and a capped count
/// after a count answers from the count kept.
#[tokio::test]
async fn capped_counts_that_reach_the_end_keep_the_count() {
    let (_dir, [_, (_, file)]) = served_stores().await;
    let view = graph_view(&file, NO_RUN_GRAPH).await;
    let mut rec = Recorder::start();
    assert!(!view.exists().await.unwrap());
    let read: u64 = counted(&rec).iter().map(|p| p.end - p.start).sum();
    assert_eq!(read, RUN as u64, "every piece of the run");
    rec.take();
    assert_eq!(view.size().await.unwrap(), 0);
    assert!(counted(&rec).is_empty(), "the count kept");

    let counted_first = graph_view(&file, 1).await;
    let n = counted_first.size().await.unwrap();
    let rec = Recorder::start();
    assert_eq!(counted_first.size_capped(5).await.unwrap(), n.min(5));
    assert!(
        counted(&rec).is_empty(),
        "a capped count after a count reads nothing"
    );
}

/// A cap of at least the run's rows cannot stop at a piece: the capped
/// count reads the run once, as a count does, and keeps the count.
#[tokio::test]
async fn caps_past_the_run_read_it_once() {
    let (_dir, [_, (_, file)]) = served_stores().await;
    let n = RUN.div_ceil(17);
    for cap in [RUN, RUN + 1, usize::MAX] {
        let view = graph_view(&file, 1).await;
        let mut rec = Recorder::start();
        assert_eq!(view.size_capped(cap).await.unwrap(), n, "cap {cap}");
        let reads = counted(&rec);
        assert_eq!(reads.len(), 1, "cap {cap}: one read: {reads:?}");
        assert_eq!(
            reads[0].end - reads[0].start,
            RUN as u64,
            "cap {cap}: the run"
        );
        assert_eq!(
            rec.count_where(reads_ids_or_base),
            0,
            "cap {cap}: no row id"
        );
        rec.take();
        assert_eq!(view.size().await.unwrap(), n, "cap {cap}: the count");
        assert!(counted(&rec).is_empty(), "cap {cap}: the count kept");
    }
}

/// A cap the first piece does not hold stops at the later piece that meets
/// it: of a 60,000-row run whose graph holds every seventeenth row, a cap
/// of 1,000 reads the first two pieces (8,192 and 32,768 rows), not the
/// run's last rows. A count stopped short is not kept: a count after it
/// reads the run.
#[tokio::test]
async fn capped_counts_stop_at_a_later_piece() {
    const LONG_RUN: usize = 60_000;
    let mut quads: Vec<_> = (0..LONG_RUN)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:05}"),
                "http://example.org/type",
                "Taxon",
                numbered_graph(1 + i % 17),
            )
        })
        .collect();
    quads.push(make_quad(
        "http://example.org/other",
        "http://example.org/other",
        "elsewhere",
        numbered_graph(NO_RUN_GRAPH),
    ));
    let (_dir, path) =
        write_store_file(quads, LayoutStrategy::Dictionary, IndexConfig::Copy.types()).await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let view = graph_view(&file, 1).await;
    assert_eq!(served_component(&view), Some("index:posg"), "served");

    let mut rec = Recorder::start();
    assert_eq!(view.size_capped(1000).await.unwrap(), 1000);
    let pieces = counted(&rec);
    let first = FIRST_PIECE_ROWS as u64;
    let widths: Vec<u64> = pieces.iter().map(|p| p.end - p.start).collect();
    assert_eq!(widths, [first, 4 * first], "two pieces: {pieces:?}");
    assert_eq!(pieces[1].start, pieces[0].end, "in run order: {pieces:?}");
    assert_eq!(rec.count_where(reads_ids_or_base), 0, "no row id read");

    rec.take();
    assert_eq!(view.size().await.unwrap(), LONG_RUN.div_ceil(17));
    let reads = counted(&rec);
    assert_eq!(reads.len(), 1, "the run read once: {reads:?}");
    assert_eq!(
        reads[0].end - reads[0].start,
        LONG_RUN as u64,
        "the whole run"
    );
}

/// A served run of at most 256 rows has its row ids read by the match, which
/// checks the graph at them and leaves no filter pending: the view's rows
/// are known, so its counts, capped or not, read nothing, as before the plan
/// counted. The `type` run's 40 rows hold four graphs, ten rows each.
#[tokio::test]
async fn small_runs_count_the_rows_their_match_read() {
    let mut quads: Vec<_> = (0..RUN)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:05}"),
                "http://example.org/link",
                "linked",
                numbered_graph(1),
            )
        })
        .collect();
    quads.extend((0..40).map(|i| {
        make_quad(
            &format!("http://example.org/t{i:02}"),
            "http://example.org/type",
            "Taxon",
            numbered_graph(1 + i % 4),
        )
    }));
    let (_dir, path) =
        write_store_file(quads, LayoutStrategy::Dictionary, IndexConfig::Copy.types()).await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let view = graph_view(&file, 1).await;
    assert_eq!(served_component(&view), Some("index:posg"), "served");
    assert_eq!(
        view.view_statistics().rows,
        RowCountHint::exact(10),
        "the match knows the rows"
    );
    let rec = Recorder::start();
    assert!(view.exists().await.unwrap());
    assert_eq!(view.size_capped(5).await.unwrap(), 5);
    assert_eq!(view.size().await.unwrap(), 10);
    assert!(
        counted(&rec).is_empty(),
        "no run counted: {:?}",
        rec.events()
    );
    assert_eq!(
        rec.count_where(|e| matches!(e, Event::RowScan)),
        0,
        "nothing read"
    );
}
