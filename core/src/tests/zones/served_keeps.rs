//! A served view's keep pass by the zones of the index rows it covers: the
//! `type` run, `index:posg`'s rows 40,000..80,000, whose subjects ascend,
//! so zone 4 holds its first 960 rows beside the `link` run's, zones 5 to 8
//! hold 8,192 of its rows each, and zone 9 its last 6,272. A zone whose
//! bounds or records hold none of the kept codes is skipped, one holding
//! only kept codes is taken untested, and the rest are tested: in memory
//! by the component's zone maps, on file by the child's. A pass of every
//! row classes every zone; a window's pass tests its first rows as they
//! are and classes the zones past them, so a first page reads no zone map.
//! The rows are the view's own, in the index's order, zones on or off, and
//! carry their own base row ids. Each keep of subjects is too wide for the
//! run to move to the quad table's rows of it, one a subject, where testing
//! the run costs less (`RunToBase`), so the pass answers it. A keep
//! searched into several runs of the index (two objects of `(? kind ? ?)`)
//! is passed run by run, each run cut by the zones it lies in.

use super::*;
use crate::store::indexes::COL_RID;
use crate::store::scan::pieces::FIRST_PIECE_ROWS;
use crate::store::schema::COL_S;
use crate::store::test_hooks::{ForcedPassReadRows, ForcedZones};
use crate::{Keep, QuadColumn};

/// [`zone_quads`] of `graphs` by copy, read from one file into memory and
/// from the file.
async fn copy_stores(graphs: Graphs) -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 2]) {
    let (dir, path) = zone_file(ZoneFile::new(graphs, IndexConfig::Copy)).await;
    let memory = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    (dir, [("memory", memory), ("file", file)])
}

/// `(? type ? ?)`: the `type` run, served off `index:posg`, whose rows it
/// sorts by object before subject, so a keep of subjects is passed.
async fn type_view(store: &VortexRdfStore) -> VortexRdfStore {
    let view = store
        .match_pattern(None, Some(&iri("type")), None, None)
        .await
        .unwrap();
    assert_eq!(served_component(&view), Some("index:posg"));
    view
}

/// The code of subject `s{i}` (below 40,000).
async fn subject_code(store: &VortexRdfStore, i: usize) -> TermCode {
    code_of(store, &format!("<http://example.org/s{i:05}>")).await
}

/// The keep of subjects `s{lo}..s{hi}` (each below 40,000).
async fn subjects(store: &VortexRdfStore, lo: usize, hi: usize) -> Keep {
    Keep::range(subject_code(store, lo).await..subject_code(store, hi).await)
}

/// The keep of graph `g{k}`.
async fn graph(store: &VortexRdfStore, k: usize) -> Keep {
    Keep::set([code_of(store, &format!("<http://example.org/g{k}>")).await])
}

/// The rows of `view` every keep of `keeps` admits, in its order: what
/// keeps of it keep.
async fn admitted_rows(view: &VortexRdfStore, keeps: &[(QuadColumn, &Keep)]) -> Vec<[TermCode; 4]> {
    let mut rows = row_list(view).await;
    rows.retain(|row| {
        keeps
            .iter()
            .all(|(column, keep)| keep.admits(row[column.index()]))
    });
    rows
}

/// `view` kept by every keep of `keeps`, in order.
async fn kept(view: &VortexRdfStore, keeps: &[(QuadColumn, &Keep)]) -> VortexRdfStore {
    let mut kept = view.clone();
    for (column, keep) in keeps {
        kept = kept.keep(*column, keep).await.unwrap();
    }
    kept
}

/// How many of a view's rows [`rows_and_ids`] reads at their ids at a time.
const ID_ROWS: usize = 997;

/// `view`'s rows in its order beside its rows read at its base row ids, each
/// [`ID_ROWS`] of them sorted: what its rows are, and whether the ids they
/// carry are theirs.
async fn rows_and_ids(view: &VortexRdfStore) -> (Vec<[TermCode; 4]>, Vec<[TermCode; 4]>) {
    let rows = row_list(view).await;
    let mut by_id = Vec::with_capacity(rows.len());
    for start in (0..rows.len()).step_by(ID_ROWS) {
        let window = view.window(start, ID_ROWS).await.unwrap();
        let mut read = base_ordered_codes(&window).await;
        read.sort_unstable();
        by_id.extend(read);
    }
    (rows, by_id)
}

/// `rows` beside themselves, each [`ID_ROWS`] of them sorted: what
/// [`rows_and_ids`] reads of a view whose rows they are.
fn with_ids(rows: &[[TermCode; 4]]) -> (Vec<[TermCode; 4]>, Vec<[TermCode; 4]>) {
    let mut by_id = rows.to_vec();
    by_id
        .chunks_mut(ID_ROWS)
        .for_each(|rows| rows.sort_unstable());
    (rows.to_vec(), by_id)
}

/// [`RUN`] quads `(s{i}, kind, "k{i / 5,000}", g)`, graph 1 for the first
/// half and graph 2 for the second ([`Graphs::Long`]), beside 1,000 quads
/// of a predicate after `kind`: in `index:posg` object `k{j}`'s rows are
/// its rows `5,000 j..5,000 (j + 1)`, so zones 0 and 1 (rows 0..16,384)
/// hold graph 1 alone, zone 2 (16,384..24,576) both graphs and zone 3
/// (24,576..32,768) graph 2 alone.
fn kind_quads() -> Vec<Quad> {
    let kinds = (0..RUN).map(|i| {
        make_quad(
            &format!("http://example.org/s{i:05}"),
            "http://example.org/kind",
            &format!("k{}", i / 5_000),
            numbered_graph(Graphs::Long.of(i)),
        )
    });
    let others = (0..1_000).map(|i| {
        make_quad(
            &format!("http://example.org/s{i:05}"),
            "http://example.org/other",
            "x",
            numbered_graph(1),
        )
    });
    kinds.chain(others).collect()
}

/// [`kind_quads`] by copy, read from one file into memory and from the
/// file.
async fn kind_stores() -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 2]) {
    let (dir, path) = write_store_file(
        kind_quads(),
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    )
    .await;
    let memory = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    (dir, [("memory", memory), ("file", file)])
}

/// `(? kind ? ?)` kept to objects `k1` and `k4`: searched in `index:posg`,
/// whose rows it sorts by object, its rows 5,000..10,000 and
/// 20,000..25,000, two runs.
async fn two_kinds(store: &VortexRdfStore) -> VortexRdfStore {
    let view = store
        .match_pattern(None, Some(&iri("kind")), None, None)
        .await
        .unwrap();
    assert_eq!(served_component(&view), Some("index:posg"));
    let kinds = Keep::set([
        code_of(store, "\"k1\"").await,
        code_of(store, "\"k4\"").await,
    ]);
    let rec = Recorder::start();
    let kept = view.keep(QuadColumn::O, &kinds).await.unwrap();
    assert_eq!(rec.count(&Event::ServedKeepSearched(10_000)), 1, "searched");
    kept
}

/// A pass of every row of a served view skips the zones holding none of
/// the kept subjects and tests the one holding some: subjects
/// `s01000..s09000` lie in zone 5, so the run's other 31,808 rows are
/// skipped.
#[tokio::test]
async fn a_whole_pass_tests_only_mixed_zones() {
    let (_dir, stores) = copy_stores(Graphs::One).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        let keep = subjects(store, 1_000, 9_000).await;
        let keeps = [(QuadColumn::S, &keep)];
        let want = admitted_rows(&view, &keeps).await;
        assert_eq!(want.len(), 8_000);
        let (rows, rec) = zones_agree(residency, || async {
            row_list(&kept(&view, &keeps).await).await
        })
        .await;
        assert_eq!(rows, want, "{residency}");
        assert_eq!(keep_zones(&rec), [(31_808, 0, 8_192)], "{residency}");
    }
}

/// Zones holding only kept codes are taken untested: subjects
/// `s00960..s17344` fill zones 5 and 6, whose 16,384 rows are taken, the
/// 23,616 others skipped. With zones off the bounds alone skip zones, and
/// the zones they leave are tested.
#[tokio::test]
async fn a_whole_pass_takes_the_zones_of_kept_codes_alone() {
    let (_dir, stores) = copy_stores(Graphs::One).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        let keep = subjects(store, 960, 17_344).await;
        let keeps = [(QuadColumn::S, &keep)];
        let want = admitted_rows(&view, &keeps).await;
        assert_eq!(want.len(), 16_384);
        {
            let _zones = ForcedZones::set(false);
            let rec = Recorder::start();
            assert_eq!(row_list(&kept(&view, &keeps).await).await, want);
            assert_eq!(keep_zones(&rec), [(23_616, 0, 16_384)], "{residency}: off");
        }
        let (rows, rec) = zones_agree(residency, || async {
            row_list(&kept(&view, &keeps).await).await
        })
        .await;
        assert_eq!(rows, want, "{residency}");
        assert_eq!(keep_zones(&rec), [(23_616, 16_384, 0)], "{residency}");
    }
}

/// A window's pass tests its first rows as they are, then classes the
/// zones past them as it reaches them: ten rows of subjects
/// `s26000..s33000` test the run's first 8,192 rows, skip the zones up to
/// zone 8 and test zone 8, where the pass stops; ten of `s09152..s17344`,
/// which fill zone 6, take its first ten rows untested.
#[tokio::test]
async fn a_window_classes_the_zones_past_its_first_rows() {
    let (_dir, stores) = copy_stores(Graphs::One).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        for (lo, hi, zones, tested) in [
            (26_000, 33_000, (17_344, 0, 8_192), 16_384),
            (9_152, 17_344, (960, 10, 0), 8_192),
        ] {
            let keep = subjects(store, lo, hi).await;
            let keeps = [(QuadColumn::S, &keep)];
            let want = admitted_rows(&view, &keeps).await;
            let what = format!("{residency}: s{lo:05}..s{hi:05}");
            let (rows, rec) = zones_agree(&what, || async {
                let window = kept(&view, &keeps).await.window(0, 10).await.unwrap();
                row_list(&window).await
            })
            .await;
            assert_eq!(rows, want[..10], "{what}");
            assert_eq!(keep_zones(&rec), [zones], "{what}");
            assert_eq!(reached(&rec), [(tested, 10)], "{what}");
        }
    }
}

/// A pass on file reads at most 32,768 rows of its view at once, whether it
/// tests them or takes them by their zones: subjects `s00100..s39900` leave
/// zones 5 to 8 taken and the run's ends tested, and the run's 40,000 rows
/// are read in two pieces, a window's in the zone's rows it starts with and
/// the rest.
#[tokio::test]
async fn a_file_pass_reads_a_wide_run_in_bounded_pieces() {
    let (_dir, [_, (_, store)]) = copy_stores(Graphs::One).await;
    let view = type_view(&store).await;
    let keep = subjects(&store, 100, 39_900).await;
    let keeps = [(QuadColumn::S, &keep)];
    let want = admitted_rows(&view, &keeps).await;
    let ids_read = |rec: &Recorder| -> Vec<usize> {
        rec.picked(|e| match e {
            Event::RidsRead(rows) => Some(*rows),
            _ => None,
        })
    };
    for zones in [false, true] {
        let _zones = ForcedZones::set(zones);
        let rec = Recorder::start();
        let whole = kept(&view, &keeps).await;
        assert_eq!(whole.size().await.unwrap(), want.len(), "zones {zones}");
        assert_eq!(ids_read(&rec), [32_768, 7_232], "zones {zones}");
        assert_eq!(row_list(&whole).await, want, "zones {zones}");

        let rec = Recorder::start();
        let window = kept(&view, &keeps).await.window(20_000, 10).await.unwrap();
        assert_eq!(row_list(&window).await, want[20_000..20_010]);
        assert_eq!(ids_read(&rec), [8_192, 31_808], "zones {zones}: a window");
    }
}

/// A pass on file reads the kept column only where it tests rows: zones 5
/// and 6, which subjects `s00960..s17344` fill, give their row ids alone,
/// and with zones off, when they are tested, their subjects too.
#[tokio::test]
async fn a_file_pass_reads_no_codes_of_the_zones_it_takes() {
    let (_dir, [_, (_, store)]) = copy_stores(Graphs::One).await;
    let view = type_view(&store).await;
    let keep = subjects(&store, 960, 17_344).await;
    for (zones, columns) in [(true, vec![COL_RID]), (false, vec![COL_S, COL_RID])] {
        let _zones = ForcedZones::set(zones);
        let rec = Recorder::start();
        let whole = kept(&view, &[(QuadColumn::S, &keep)]).await;
        assert_eq!(whole.size().await.unwrap(), 16_384, "zones {zones}");
        assert_eq!(served_codes_read(&rec), [columns], "zones {zones}");
    }
}

/// A window its first rows fill classes no zone: on file it reads no zone
/// map of the child.
#[tokio::test]
async fn a_first_page_reads_no_zone_map() {
    let _zones = ForcedZones::set(true);
    let (_dir, stores) = copy_stores(Graphs::One).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        let keep = subjects(store, 0, 7_000).await;
        let keeps = [(QuadColumn::S, &keep)];
        let rec = Recorder::start();
        let window = kept(&view, &keeps).await.window(0, 10).await.unwrap();
        assert_eq!(reached(&rec), [(FIRST_PIECE_ROWS, 10)], "{residency}");
        assert_eq!(keep_zones(&rec), [], "{residency}");
        assert_eq!(zone_maps_read(&rec), 0, "{residency}");
        assert_eq!(row_list(&window).await.len(), 10);
    }
}

/// A keep of the rows another kept passes them grouped by the zones they
/// lie in: graph 1's rows of four graphs in turn, every zone holding all
/// four, are tested whole by a count, then kept by a window of them all
/// (no keep waiting on it, which the subject keep would plan again,
/// first); of those, subjects `s00960..s17344` are taken from zones 5 and
/// 6, which hold them alone, and the rest skipped. On file a pass reads
/// them 3,000 at a time here, the zones cutting each piece.
#[tokio::test]
async fn kept_rows_pass_by_the_zones_they_lie_in() {
    let (_dir, stores) = copy_stores(Graphs::Alternating).await;
    let _piece = ForcedPassReadRows::set(3_000);
    for (residency, store) in &stores {
        let view = type_view(store).await;
        let (g1, keep) = (graph(store, 1).await, subjects(store, 960, 17_344).await);
        let keeps = [(QuadColumn::G, &g1), (QuadColumn::S, &keep)];
        let want = admitted_rows(&view, &keeps).await;
        assert_eq!(want.len(), 4_096);
        let (rows, rec) = zones_agree(residency, || async {
            let by_graph = view.keep(QuadColumn::G, &g1).await.unwrap();
            let rows = by_graph.size().await.unwrap();
            let by_graph = by_graph.window(0, rows).await.unwrap();
            rows_and_ids(&by_graph.keep(QuadColumn::S, &keep).await.unwrap()).await
        })
        .await;
        assert_eq!(rows, with_ids(&want), "{residency}");
        assert_eq!(
            keep_zones(&rec),
            [(0, 0, 40_000), (5_904, 4_096, 0)],
            "{residency}"
        );
    }
}

/// A keep `keep_many` runs first, kept after a read ran the keep waiting
/// on the view, passes only the rows that read kept where planning the two
/// together would leave both waiting as passes: of graph 1's 10,000 rows,
/// read, subjects `s00100..s39900` take the 8,192 in zones 5 to 8 untested
/// and test the 1,808 in zones 4 and 9, no other row of the run tested
/// again.
#[tokio::test]
async fn a_keep_after_a_read_passes_only_the_rows_it_kept() {
    let (_dir, stores) = copy_stores(Graphs::Alternating).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        let (g1, keep) = (graph(store, 1).await, subjects(store, 100, 39_900).await);
        let keeps = [(QuadColumn::G, &g1), (QuadColumn::S, &keep)];
        let want = admitted_rows(&view, &keeps).await;
        let by_graph = view.keep(QuadColumn::G, &g1).await.unwrap();
        assert_eq!(by_graph.size().await.unwrap(), 10_000, "{residency}");
        let (rows, rec) = zones_agree(residency, || async {
            row_list(&by_graph.keep(QuadColumn::S, &keep).await.unwrap()).await
        })
        .await;
        assert_eq!(rows, want, "{residency}");
        assert_eq!(keep_zones(&rec), [(0, 8_192, 1_808)], "{residency}");
    }
}

/// Two keeps a window waits on pass together, each zone classed by both:
/// of two graphs a half of the run each, graph 2 with subjects
/// `s09152..s25536` skips zone 6, all graph 1's, and tests zone 7, where
/// graph 2 starts.
#[tokio::test]
async fn two_keeps_class_their_zones_together() {
    let (_dir, stores) = copy_stores(Graphs::Long).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        let (keep, g2) = (subjects(store, 9_152, 25_536).await, graph(store, 2).await);
        let keeps = [(QuadColumn::S, &keep), (QuadColumn::G, &g2)];
        let want = admitted_rows(&view, &keeps).await;
        let (rows, rec) = zones_agree(residency, || async {
            row_list(&kept(&view, &keeps).await.window(0, 10).await.unwrap()).await
        })
        .await;
        assert_eq!(rows, want[..10], "{residency}");
        assert_eq!(keep_zones(&rec), [(9_152, 0, 8_192)], "{residency}");
        assert_eq!(reached(&rec), [(16_384, 10)], "{residency}");
    }
}

/// A pass of every row of runs a keep searched cuts each run by the zones
/// it lies in: graph 2 of objects `k1` and `k4` skips `k1`'s run, whose
/// zones 0 and 1 hold graph 1 alone, tests the 4,576 rows of `k4`'s run in
/// zone 2 and takes its 424 in zone 3, which holds graph 2 alone. On file a
/// pass reads the runs 3,000 rows at a time here, one piece of them across
/// both, the zones cutting each.
#[tokio::test]
async fn a_pass_over_searched_runs_cuts_each_by_its_zones() {
    let (_dir, stores) = kind_stores().await;
    let _piece = ForcedPassReadRows::set(3_000);
    for (residency, store) in &stores {
        let view = two_kinds(store).await;
        let g2 = graph(store, 2).await;
        let keeps = [(QuadColumn::G, &g2)];
        let want = admitted_rows(&view, &keeps).await;
        assert_eq!(want.len(), 5_000);
        let (rows, rec) = zones_agree(residency, || async {
            rows_and_ids(&kept(&view, &keeps).await).await
        })
        .await;
        assert_eq!(rows, with_ids(&want), "{residency}");
        assert_eq!(keep_zones(&rec), [(5_000, 424, 4_576)], "{residency}");
    }
}

/// A window's pass over runs a keep searched tests its first rows across
/// the runs as they are, then cuts the rest by zone: 4,800 rows of graph 2
/// of objects `k1` and `k4` test the first 8,192 of their 10,000 rows (all
/// `k1`'s, then `k4`'s first 3,192), then the 1,384 of `k4`'s left in zone
/// 2, and take 224 from zone 3, where the pass stops.
#[tokio::test]
async fn a_window_over_searched_runs_cuts_them_past_its_first_rows() {
    let (_dir, stores) = kind_stores().await;
    for (residency, store) in &stores {
        let view = two_kinds(store).await;
        let g2 = graph(store, 2).await;
        let keeps = [(QuadColumn::G, &g2)];
        let want = admitted_rows(&view, &keeps).await;
        let (rows, rec) = zones_agree(residency, || async {
            let window = kept(&view, &keeps).await.window(0, 4_800).await.unwrap();
            rows_and_ids(&window).await
        })
        .await;
        assert_eq!(rows, with_ids(&want[..4_800]), "{residency}");
        assert_eq!(keep_zones(&rec), [(0, 224, 1_384)], "{residency}");
        assert_eq!(reached(&rec), [(9_576, 4_800)], "{residency}");
    }
}

/// A window's pass over the rows a keep kept takes a zone holding only its
/// codes with the base row ids its rows carry: graph 2's rows of the run,
/// kept by a window of them all (no keep waiting on it, which a subject
/// keep would plan again), are its rows 20,000..40,000; ten of subjects
/// `s33728..=s39999` test the first 8,192 of them, skip the 5,536 left in
/// zone 8 and take ten from zone 9, which holds those subjects alone.
#[tokio::test]
async fn a_window_over_kept_rows_takes_a_zone_with_their_row_ids() {
    let (_dir, stores) = copy_stores(Graphs::Long).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        let g2 = graph(store, 2).await;
        let by_graph = view.keep(QuadColumn::G, &g2).await.unwrap();
        assert_eq!(by_graph.size().await.unwrap(), 20_000, "{residency}");
        let by_graph = by_graph.window(0, 20_000).await.unwrap();
        let last = subject_code(store, 39_999).await;
        let tail = Keep::range(subject_code(store, 33_728).await..last + 1);
        let want = admitted_rows(&view, &[(QuadColumn::G, &g2), (QuadColumn::S, &tail)]).await;
        let (rows, rec) = zones_agree(residency, || async {
            let kept = by_graph.keep(QuadColumn::S, &tail).await.unwrap();
            rows_and_ids(&kept.window(0, 10).await.unwrap()).await
        })
        .await;
        assert_eq!(rows, with_ids(&want[..10]), "{residency}");
        assert_eq!(keep_zones(&rec), [(5_536, 10, 0)], "{residency}");
        assert_eq!(reached(&rec), [(8_192, 10)], "{residency}");
    }
}

/// A fresh `(? link ? g{graph})` view of `store` kept by `keep`, served off
/// `index:posg` with the graph checked inside the run (in memory) or
/// filtered in it (on file): no read has run its check or located it yet.
async fn fresh_link_kept(store: &VortexRdfStore, graph: usize, keep: &Keep) -> VortexRdfStore {
    let view = store
        .match_pattern(None, Some(&iri("link")), None, Some(&numbered_graph(graph)))
        .await
        .unwrap();
    assert_eq!(served_component(&view), Some("index:posg"));
    view.keep(QuadColumn::S, keep).await.unwrap()
}

/// A window or capped count of a run checked against its graph, a keep
/// waiting on it, checks the run only as far as it reaches: `(? link ? g1)`
/// on [`Graphs::Long`], `index:posg`'s rows 0..40,000 with graph 1 the first
/// half, so zones 0 and 1 hold graph 1 alone and the walk's first part, zone
/// 0, is taken as one run of positions in memory, and on file the first
/// pieces are taken whole. The keep, a range of subjects holding `hub`, is
/// passed. Each read is of a fresh view, whose check no earlier read ran,
/// and holds the rows of a brute force over the base at its positions, in
/// the index's order.
#[tokio::test]
async fn windows_of_a_kept_graph_checked_run_take_its_parts_of_the_graph_whole() {
    let _zones = ForcedZones::set(true);
    let (_dir, stores) = copy_stores(Graphs::Long).await;
    for (residency, store) in &stores {
        let link = code_of(store, "<http://example.org/link>").await;
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let hub = code_of(store, "<http://example.org/hub>").await;
        let keep = Keep::range(hub..hub + 1);
        let mut want: Vec<[TermCode; 4]> = row_list(store)
            .await
            .into_iter()
            .filter(|r| r[1] == link && r[3] == g1 && keep.admits(r[0]))
            .collect();
        want.sort_unstable_by_key(|r| (r[2], r[0], r[3]));
        assert_eq!(want.len(), RUN / 2, "{residency}");
        for (offset, limit) in [(0, 10), (4_000, 64), (RUN / 2 - 10, 64)] {
            let window = fresh_link_kept(store, 1, &keep)
                .await
                .window(offset, limit)
                .await
                .unwrap();
            let end = (offset + limit).min(want.len());
            assert_eq!(
                row_list(&window).await,
                want[offset..end],
                "{residency}: window ({offset}, {limit})"
            );
        }
        let capped = fresh_link_kept(store, 1, &keep)
            .await
            .size_capped(100)
            .await;
        assert_eq!(capped.unwrap(), 100, "{residency}");
    }
}

/// A window of a run filtered against its graph on file, a keep waiting on
/// it, steps over the pieces of the run's bound that hold no row of the
/// graph: `(? link ? g2)` on [`Graphs::Long`], whose rows are the second
/// half of `index:posg`'s rows 0..40,000, so the walk's first piece finds
/// none of them and tests nothing. Each read is of a fresh view, whose run
/// no earlier read checked or located, and holds the rows of a brute force
/// over the base, in the index's order.
#[tokio::test]
async fn windows_of_a_kept_run_step_over_pieces_without_its_graph() {
    let _zones = ForcedZones::set(true);
    let (_dir, stores) = copy_stores(Graphs::Long).await;
    for (residency, store) in &stores {
        let link = code_of(store, "<http://example.org/link>").await;
        let g2 = code_of(store, "<http://example.org/g2>").await;
        let hub = code_of(store, "<http://example.org/hub>").await;
        let keep = Keep::range(hub..hub + 1);
        let mut want: Vec<[TermCode; 4]> = row_list(store)
            .await
            .into_iter()
            .filter(|r| r[1] == link && r[3] == g2 && keep.admits(r[0]))
            .collect();
        want.sort_unstable_by_key(|r| (r[2], r[0], r[3]));
        assert_eq!(want.len(), RUN / 2, "{residency}");
        for (offset, limit) in [(0, 10), (3_000, 64)] {
            let window = fresh_link_kept(store, 2, &keep)
                .await
                .window(offset, limit)
                .await
                .unwrap();
            assert_eq!(
                row_list(&window).await,
                want[offset..offset + limit],
                "{residency}: window ({offset}, {limit})"
            );
        }
    }
}
