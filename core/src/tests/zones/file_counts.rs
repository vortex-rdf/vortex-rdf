//! File general-match counts take zones unread. A pushed filter of code
//! equalities prunes the zones none of its rows can match. Of the rest, a
//! zone where no row can differ from any of its codes is taken from its
//! size, and a mixed zone that leaves one equality to its rows is counted
//! from the values that equality's column recorded there, where the count's
//! range holds the whole zone and selects its every row. The filter runs
//! over the rest.

use super::*;
use crate::store::test_hooks::ForcedZones;

/// Rows of [`whole_quads`]: eight zones.
const ROWS: usize = 8 * ZONE_ROWS;

/// The graph of row `i`, by zone: zones 0 to 3 graph A, zones 4 and 5
/// graph B, zone 6 A and B in turn row by row, and zone 7 C and D in turn,
/// so C and D are alone in no zone.
fn graph_of(i: usize) -> GraphName {
    let name = match (i / ZONE_ROWS, i % 2) {
        (0..=3, _) => "A",
        (4 | 5, _) => "B",
        (6, 0) => "A",
        (6, _) => "B",
        (_, 0) => "C",
        _ => "D",
    };
    iri_graph(name)
}

/// [`graph_of`], but seventeen graphs in turn in zone 6 (A, B, then `E02`
/// to `E16`): past the sixteen `vortexrdf.value_counts` records, so zone 6
/// records none.
fn graph_past_records(i: usize) -> GraphName {
    match (i / ZONE_ROWS, i % 17) {
        (6, 0) => iri_graph("A"),
        (6, 1) => iri_graph("B"),
        (6, k) => iri_graph(&format!("E{k:02}")),
        _ => graph_of(i),
    }
}

/// The predicate of row `i`: `type`, but `name` on every other pair of rows
/// of zone 6, so there neither `p` nor `g` is one code.
fn p_mixed_in_zone_6(i: usize) -> &'static str {
    match (i / ZONE_ROWS, i % 4) {
        (6, 2 | 3) => "name",
        _ => "type",
    }
}

/// [`ROWS`] quads `(s{i:05}, p(i), "Taxon", graph(i))`, in row order.
fn quads_of(graph: impl Fn(usize) -> GraphName, p: impl Fn(usize) -> &'static str) -> Vec<Quad> {
    (0..ROWS)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:05}"),
                &format!("http://example.org/{}", p(i)),
                "Taxon",
                graph(i),
            )
        })
        .collect()
}

/// [`quads_of`] [`graph_of`], every predicate `type`: the layout of the
/// located bench's whole file (its `whole_*` cells), its last zone split
/// between two graphs.
fn whole_quads() -> Vec<Quad> {
    quads_of(graph_of, |_| "type")
}

/// The quads of `quads` matching `(?, p, ?, g)`.
fn matching(quads: &[Quad], p: Option<&str>, g: &str) -> usize {
    quads
        .iter()
        .filter(|q| q.graph_name == iri_graph(g) && p.is_none_or(|p| q.predicate == iri(p)))
        .count()
}

/// What a recorder saw a file filter do with a count's rows: the rows it
/// took from every-row zones, the rows of each mixed zone it counted from
/// its record, in order, and the rows it evaluated.
fn split_rows(rec: &Recorder) -> (u64, Vec<u64>, u64) {
    let all = rec.rows(|e| match e {
        Event::SplitAllRows(rows) => Some(*rows),
        _ => None,
    });
    let evaluated = rec.rows(|e| match e {
        Event::SplitFilterRows(rows) => Some(*rows),
        _ => None,
    });
    (all, zone_recorded(rec), evaluated)
}

/// The count of `(?, p, ?, g)` on `store`, through the general match.
async fn count(store: &VortexRdfStore, p: Option<&str>, g: &str) -> usize {
    let probe = Probe::new(None, p.map(iri), None, Some(iri_graph(g)));
    store.count_probe(&probe).await.unwrap()
}

/// The view of `(? ? ? g)` on `store`, through the general match.
async fn graph_view(store: &VortexRdfStore, g: &str) -> VortexRdfStore {
    let probe = Probe::new(None, None, None, Some(iri_graph(g)));
    store.run_probe(&probe).await.unwrap()
}

/// On a file without an index, `(? ? ? A)` and `(? type ? A)` count the four
/// zones of graph A alone from their sizes and zone 6, half of it A, from
/// its recorded graphs, evaluating no row, the zones of other graphs pruned;
/// `(? ? ? C)`, alone in no zone, counts zone 7 from its record. Zones off,
/// no zone is taken and every zone of A is evaluated.
#[tokio::test]
async fn file_counts_take_zones_from_sizes_and_records() {
    let _zones_on = ForcedZones::set(true);
    let (_dir, path) = write_store_file(whole_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let zone = ZONE_ROWS as u64;
    for (shape, p) in [("(? ? ? A)", None), ("(? type ? A)", Some("type"))] {
        let rec = Recorder::start();
        assert_eq!(
            count(&store, p, "A").await,
            4 * ZONE_ROWS + ZONE_ROWS / 2,
            "{shape}"
        );
        assert_eq!(
            split_rows(&rec),
            (4 * zone, vec![zone], 0),
            "{shape}: zones 0 to 3 taken, zone 6 counted from its record"
        );
    }
    let rec = Recorder::start();
    assert_eq!(count(&store, None, "C").await, ZONE_ROWS / 2);
    assert_eq!(
        split_rows(&rec),
        (0, vec![zone], 0),
        "C: zone 7 counted from its record"
    );

    let _zones = ForcedZones::set(false);
    let rec = Recorder::start();
    assert_eq!(
        count(&store, None, "A").await,
        4 * ZONE_ROWS + ZONE_ROWS / 2
    );
    assert_eq!(
        split_rows(&rec),
        (0, vec![], 5 * zone),
        "zones off: every zone of A evaluated"
    );
}

/// A mixed zone whose column recorded none of its values, past the sixteen
/// the statistic keeps, is evaluated: `(? ? ? A)` takes zones 0 to 3 from
/// their sizes and evaluates zone 6.
#[tokio::test]
async fn file_counts_evaluate_a_zone_past_the_recorded_graphs() {
    let _zones = ForcedZones::set(true);
    let quads = quads_of(graph_past_records, |_| "type");
    let want = matching(&quads, None, "A");
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let zone = ZONE_ROWS as u64;
    let rec = Recorder::start();
    assert_eq!(count(&store, None, "A").await, want);
    assert_eq!(
        split_rows(&rec),
        (4 * zone, vec![], zone),
        "zone 6 evaluated"
    );
}

/// A mixed zone that leaves two equalities to its rows is evaluated, though
/// one of them its column records: `(? type ? A)` evaluates zone 6, where
/// neither `p` nor `g` is one code, and `(? ? ? A)` counts it from its
/// record.
#[tokio::test]
async fn file_counts_evaluate_a_zone_two_equalities_leave() {
    let _zones = ForcedZones::set(true);
    let quads = quads_of(graph_of, p_mixed_in_zone_6);
    let typed = matching(&quads, Some("type"), "A");
    let any = matching(&quads, None, "A");
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let zone = ZONE_ROWS as u64;
    let rec = Recorder::start();
    assert_eq!(count(&store, Some("type"), "A").await, typed);
    assert_eq!(
        split_rows(&rec),
        (4 * zone, vec![], zone),
        "(? type ? A): zone 6 evaluated"
    );
    let rec = Recorder::start();
    assert_eq!(count(&store, None, "A").await, any);
    assert_eq!(
        split_rows(&rec),
        (4 * zone, vec![zone], 0),
        "(? ? ? A): zone 6 counted from its record"
    );
}

/// [`ZONE_ROWS`] × 15 quads `(s{i:06}, type, "Taxon", A or B)`, A on even
/// rows and B on odd ones: every zone mixed and recorded, and past 100,000
/// rows, so Vortex cuts the file into two even splits, the second starting
/// inside zone 7.
fn alternating_quads() -> Vec<Quad> {
    (0..15 * ZONE_ROWS)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:06}"),
                "http://example.org/type",
                "Taxon",
                iri_graph(["A", "B"][i % 2]),
            )
        })
        .collect()
}

/// A count's splits keep every zone whole: Vortex cuts
/// [`alternating_quads`] into two even splits, the second starting inside
/// zone 7, and a count moves that boundary down to zone 7's start, so
/// `(? ? ? A)` counts all fifteen zones from their records.
#[tokio::test]
async fn file_counts_take_a_zone_the_splits_cut() {
    let _zones = ForcedZones::set(true);
    let (_dir, path) =
        write_store_file(alternating_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let zone = ZONE_ROWS as u64;
    let splits = crate::tests::open_mapped(&path).await.splits().unwrap();
    assert!(
        splits
            .iter()
            .any(|split| 7 * zone < split.start && split.start < 8 * zone),
        "a split starts inside zone 7: {splits:?}"
    );
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let rec = Recorder::start();
    assert_eq!(count(&store, None, "A").await, 15 * ZONE_ROWS / 2);
    assert_eq!(
        split_rows(&rec),
        (0, vec![zone; 15], 0),
        "all fifteen zones from their records, zone 7 too"
    );
}

/// A capped count's splits keep every zone whole too: a cap past the first
/// split's matches counts both splits' zones of [`alternating_quads`] from
/// their records, zone 7 too.
#[tokio::test]
async fn capped_file_counts_take_a_zone_the_splits_cut() {
    let _zones = ForcedZones::set(true);
    let (_dir, path) =
        write_store_file(alternating_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let view = graph_view(&store, "A").await;
    let rec = Recorder::start();
    assert_eq!(
        view.size_capped(4 * ZONE_ROWS).await.unwrap(),
        4 * ZONE_ROWS
    );
    assert_eq!(
        split_rows(&rec),
        (0, vec![ZONE_ROWS as u64; 15], 0),
        "every zone from its record"
    );
}

/// A count over a row window counts a mixed zone from its record only where
/// the window holds the whole zone: a window from 100 rows into zone 6
/// evaluates the rest of it, and one from 100 rows before it counts it
/// from its record.
#[tokio::test]
async fn windowed_file_counts_take_only_whole_zones_from_records() {
    let _zones = ForcedZones::set(true);
    let (_dir, path) = write_store_file(whole_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let zone = ZONE_ROWS as u64;
    let inside = store.window(6 * ZONE_ROWS + 100, ZONE_ROWS).await.unwrap();
    let rec = Recorder::start();
    assert_eq!(count(&inside, None, "A").await, (ZONE_ROWS - 100) / 2);
    assert_eq!(
        split_rows(&rec),
        (0, vec![], zone - 100),
        "zone 6 in part: evaluated"
    );
    let around = store
        .window(6 * ZONE_ROWS - 100, ZONE_ROWS + 200)
        .await
        .unwrap();
    let rec = Recorder::start();
    assert_eq!(count(&around, None, "A").await, ZONE_ROWS / 2);
    assert_eq!(
        split_rows(&rec),
        (0, vec![zone], 0),
        "zone 6 whole: counted from its record"
    );
}

/// A capped count evaluates a mixed zone its first piece cuts, as no piece
/// holds all of it: over a window from 100 rows before zone 6, the first
/// piece of 8,192 rows stops 100 rows short of zone 6's end, so its rows of
/// zone 6 are evaluated, and they meet the cap of 100.
#[tokio::test]
async fn capped_file_counts_evaluate_a_zone_their_piece_cuts() {
    let _zones = ForcedZones::set(true);
    let (_dir, path) = write_store_file(whole_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let around = store
        .window(6 * ZONE_ROWS - 100, ZONE_ROWS + 200)
        .await
        .unwrap();
    let view = graph_view(&around, "A").await;
    let rec = Recorder::start();
    assert_eq!(view.size_capped(100).await.unwrap(), 100);
    let (all, recorded, evaluated) = split_rows(&rec);
    assert_eq!((all, recorded), (0, vec![]), "no zone taken unread");
    // The second piece, zone 6's last 100 rows and zone 7's first, may be
    // evaluated ahead of the fold's exit.
    let first = ZONE_ROWS as u64 - 100;
    assert!(
        evaluated == first || evaluated == first + 100,
        "zone 6's rows in the first piece evaluated: {evaluated}"
    );
}

/// A count over a view that holds only some rows of a mixed zone counts
/// those alone, never the zone's record: kept to the subjects of every
/// other pair of zone 6's rows (too many to read point by point),
/// `(? ? ? A)` evaluates those 4,096 rows and counts the 2,048 of graph A,
/// where the record holds 4,096.
#[tokio::test]
async fn file_counts_evaluate_a_zone_the_view_holds_in_part() {
    let _zones = ForcedZones::set(true);
    let (_dir, path) = write_store_file(whole_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let dict = store.dict_reader().unwrap();
    let mut subjects = Vec::new();
    for row in (6 * ZONE_ROWS..7 * ZONE_ROWS).filter(|row| row % 4 < 2) {
        let s = format!("<http://example.org/s{row:05}>");
        subjects.push(dict.encode(&s).await.unwrap().unwrap());
    }
    let kept = store
        .keep(QuadColumn::S, &Keep::set(subjects))
        .await
        .unwrap();
    let rec = Recorder::start();
    assert_eq!(count(&kept, None, "A").await, ZONE_ROWS / 4);
    assert_eq!(
        split_rows(&rec),
        (0, vec![], ZONE_ROWS as u64 / 2),
        "the kept rows of zone 6 evaluated"
    );
}

/// A capped count and `exists` take a mixed zone from its record: the first
/// 100 rows of `(? ? ? C)`, which zone 7 alone holds, are counted unread,
/// as are the 100 rows of `(? ? ? A)` past its four whole zones, in zone 6.
#[tokio::test]
async fn capped_file_counts_take_recorded_zones_unread() {
    let _zones = ForcedZones::set(true);
    let (_dir, path) = write_store_file(whole_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let zone = ZONE_ROWS as u64;
    let view = graph_view(&store, "C").await;
    let rec = Recorder::start();
    assert_eq!(view.size_capped(100).await.unwrap(), 100);
    assert_eq!(split_rows(&rec), (0, vec![zone], 0), "C capped at 100");
    let view = graph_view(&store, "C").await;
    let rec = Recorder::start();
    assert!(view.exists().await.unwrap());
    assert_eq!(split_rows(&rec), (0, vec![zone], 0), "C exists");
    let cap = 4 * ZONE_ROWS + 100;
    let view = graph_view(&store, "A").await;
    let rec = Recorder::start();
    assert_eq!(view.size_capped(cap).await.unwrap(), cap);
    assert_eq!(
        split_rows(&rec),
        (4 * zone, vec![zone], 0),
        "A capped past its whole zones"
    );
}

/// A filter's every-row zones come from the quad table's zone maps, each
/// read once per file whatever the splits and the filters: the first count
/// of `(? ? ? A)` reads `g`'s, a count of graph B reads none more, and
/// `(? type ? A)` reads `p`'s alone.
#[tokio::test]
async fn every_row_zones_read_each_zone_map_once() {
    let _zones = ForcedZones::set(true);
    let (_dir, path) = write_store_file(whole_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let zone = ZONE_ROWS;
    for (p, g, want, taken, read) in [
        (None, "A", 4 * zone + zone / 2, 4 * zone, 1),
        (None, "B", 2 * zone + zone / 2, 2 * zone, 0),
        (Some("type"), "A", 4 * zone + zone / 2, 4 * zone, 1),
        (Some("type"), "B", 2 * zone + zone / 2, 2 * zone, 0),
    ] {
        let rec = Recorder::start();
        assert_eq!(count(&store, p, g).await, want, "{p:?} {g}");
        assert_eq!(split_rows(&rec).0, taken as u64, "{p:?} {g}: zones taken");
        assert_eq!(
            rec.count(&Event::ZoneMapRead),
            read,
            "{p:?} {g}: zone maps read"
        );
    }
}

/// Zones on or off, a file counts each graph of a zone-quads layout as its
/// rows hold it, in full and capped, and alike over a window whose ends cut
/// zones. One test per layout.
mod graph_counts_agree {
    use super::*;

    /// The counts of every graph of `graphs`, a graph the store lacks
    /// included.
    async fn counts_agree(graphs: Graphs) {
        let quads = zone_quads(graphs);
        let (_dir, path) = zone_file(ZoneFile::new(graphs, IndexConfig::NoIndex)).await;
        let whole = VortexRdfStore::from_file(&path).await.unwrap();
        let window = whole.window(5_000, 60_000).await.unwrap();
        for k in 0..=graphs.last() + 1 {
            let g = numbered_graph(k);
            let probe = &Probe::new(None, None, None, Some(g.clone()));
            for (tag, store) in [("whole", &whole), ("window", &window)] {
                let what = format!("{graphs:?} {tag} g{k}");
                let (count, _) =
                    zones_agree(
                        &what,
                        || async move { store.count_probe(probe).await.unwrap() },
                    )
                    .await;
                if tag == "whole" {
                    let want = quads.iter().filter(|q| q.graph_name == g).count();
                    assert_eq!(count, want, "{what}");
                }
                for cap in [1, 10_000] {
                    let what = format!("{what} capped at {cap}");
                    let (capped, _) = zones_agree(&what, || async move {
                        let view = store.run_probe(probe).await.unwrap();
                        view.size_capped(cap).await.unwrap()
                    })
                    .await;
                    assert_eq!(capped, count.min(cap), "{what}");
                }
            }
        }
    }

    layout_tests!(zone_graphs: counts_agree);
}
