//! A by-copy run bound to a graph, served off its index (`index:posg`) in
//! the index's order: in memory the run's graph is checked inside its
//! component, on file its child is scanned under the graph's filter. A
//! match tests no row of the run, and a window tests it only up to its last
//! row: in memory the run's zones in run order, on file, with no offset, the
//! run's first pieces. Windows and partitions answer as slices of the whole
//! view, in both residencies.

use std::num::NonZeroUsize;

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
async fn served_stores() -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 2]) {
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

/// `(? type ? g{k})`, matched for its rows.
async fn graph_view(store: &VortexRdfStore, k: usize) -> VortexRdfStore {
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
