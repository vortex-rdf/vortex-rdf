//! A served view's keep pass by the zones of the index rows it covers: the
//! `type` run, `index:posg`'s rows 40,000..80,000, whose subjects ascend,
//! so zone 4 holds its first 960 rows beside the `link` run's, zones 5 to 8
//! hold 8,192 of its rows each, and zone 9 its last 6,272. A zone whose
//! bounds or records hold none of the kept codes is skipped, one holding
//! only kept codes is taken untested, and the rest are tested: in memory
//! by the component's zone maps, on file by the child's. A pass of every
//! row classes every zone; a window's pass tests its first rows as they
//! are and classes the zones past them, so a first page reads no zone map.
//! The rows are the view's own, in the index's order, zones on or off.

use super::*;
use crate::store::scan::pieces::FIRST_PIECE_ROWS;
use crate::store::test_hooks::ForcedZones;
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

/// The keep of subjects `s{lo}..s{hi}` (each below 40,000).
async fn subjects(store: &VortexRdfStore, lo: usize, hi: usize) -> Keep {
    let subject = |i: usize| format!("<http://example.org/s{i:05}>");
    Keep::range(code_of(store, &subject(lo)).await..code_of(store, &subject(hi)).await)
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

/// The rows tested and kept of each pass that stopped at its reach `rec`
/// saw, in order.
fn reached(rec: &Recorder) -> Vec<(usize, usize)> {
    rec.picked(|e| match e {
        Event::ServedKeepReached { tested, kept } => Some((*tested, *kept)),
        _ => None,
    })
}

/// A pass of every row of a served view skips the zones holding none of
/// the kept subjects and tests the one holding some: subjects
/// `s04090..s04200` lie in zone 5, so the run's other 31,808 rows are
/// skipped.
#[tokio::test]
async fn a_whole_pass_tests_only_mixed_zones() {
    let (_dir, stores) = copy_stores(Graphs::One).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        let keep = subjects(store, 4_090, 4_200).await;
        let keeps = [(QuadColumn::S, &keep)];
        let want = admitted_rows(&view, &keeps).await;
        assert_eq!(want.len(), 110);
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
/// `s30000..s30100` test the run's first 8,192 rows, skip the zones up to
/// zone 8 and test zone 8, where the pass stops; ten of `s09152..s17344`,
/// which fill zone 6, take its first ten rows untested.
#[tokio::test]
async fn a_window_classes_the_zones_past_its_first_rows() {
    let (_dir, stores) = copy_stores(Graphs::One).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        for (lo, hi, zones, tested) in [
            (30_000, 30_100, (17_344, 0, 8_192), 16_384),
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

/// A window its first rows fill classes no zone: on file it reads no zone
/// map of the child.
#[tokio::test]
async fn a_first_page_reads_no_zone_map() {
    let _zones = ForcedZones::set(true);
    let (_dir, stores) = copy_stores(Graphs::One).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        let keep = subjects(store, 0, 100).await;
        let keeps = [(QuadColumn::S, &keep)];
        let rec = Recorder::start();
        let window = kept(&view, &keeps).await.window(0, 10).await.unwrap();
        assert_eq!(reached(&rec), [(FIRST_PIECE_ROWS, 10)], "{residency}");
        assert_eq!(keep_zones(&rec), [], "{residency}");
        assert_eq!(zone_maps_read(&rec), 0, "{residency}");
        assert_eq!(row_list(&window).await.len(), 10);
    }
}

/// A keep after another passes the rows the first kept, grouped by the
/// zones they lie in: graph 1's rows of four graphs in turn, every zone
/// holding all four, are tested whole; of those, subjects `s00960..s17344`
/// are taken from zones 5 and 6, which hold them alone, and the rest
/// skipped.
#[tokio::test]
async fn kept_rows_pass_by_the_zones_they_lie_in() {
    let (_dir, stores) = copy_stores(Graphs::Alternating).await;
    for (residency, store) in &stores {
        let view = type_view(store).await;
        let (g1, keep) = (graph(store, 1).await, subjects(store, 960, 17_344).await);
        let keeps = [(QuadColumn::G, &g1), (QuadColumn::S, &keep)];
        let want = admitted_rows(&view, &keeps).await;
        assert_eq!(want.len(), 4_096);
        let (rows, rec) = zones_agree(residency, || async {
            row_list(&kept(&view, &keeps).await).await
        })
        .await;
        assert_eq!(rows, want, "{residency}");
        assert_eq!(
            keep_zones(&rec),
            [(0, 0, 40_000), (5_904, 4_096, 0)],
            "{residency}"
        );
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
