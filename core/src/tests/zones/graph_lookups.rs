//! Lookup keeps of a by-copy run bound to a graph, served off its index
//! (`index:posg`) with its graph check pending: a set or range of the
//! objects the run sorts, searched in the run, and a subject set, located
//! in the subject-sorted base, find their rows before any check, and the
//! graph is checked at the rows they find alone: in memory by the run's
//! check inside its component, on file off the child's graph column at
//! those rows. Neither reads the run's whole graph, and the rows kept are
//! those a keep of the whole view keeps. A probe's keeps its located run
//! declines take the same lookups in memory as on file.

use super::served_checks::{graph_view, served_stores};
use super::*;
use crate::store::test_hooks::ForcedZones;
use crate::{Keep, Probe, QuadColumn};

/// `(? link ? g{k})`: the `link` run, served off `index:posg`, which sorts
/// it by object, `o{i}` on its row `i`, in graph `1 + i % 17`.
async fn link_view(store: &VortexRdfStore, k: usize) -> VortexRdfStore {
    let view = store
        .match_pattern(None, Some(&iri("link")), None, Some(&numbered_graph(k)))
        .await
        .unwrap();
    assert_eq!(served_component(&view), Some("index:posg"));
    view
}

/// The code of object `o{i}` (below 40,000).
async fn object_code(store: &VortexRdfStore, i: usize) -> TermCode {
    code_of(store, &format!("\"o{i:05}\"")).await
}

/// The keep of objects `o{i}` for each `i` of `rows`: those rows of the
/// `link` run.
async fn objects(store: &VortexRdfStore, rows: impl IntoIterator<Item = usize>) -> Keep {
    let mut codes = Vec::new();
    for i in rows {
        codes.push(object_code(store, i).await);
    }
    Keep::set(codes)
}

/// A probe of `(? link ? g{k})` keeping `keep` on the object.
fn link_probe(k: usize, keep: Keep) -> Probe {
    Probe {
        keeps: vec![(QuadColumn::O, keep)],
        ..Probe::new(None, Some(iri("link")), None, Some(numbered_graph(k)))
    }
}

/// Rows of a run `rec` saw checked inside its component, in memory.
fn checked(rec: &Recorder) -> u64 {
    rec.rows(|e| match e {
        Event::ComponentChecked(rows) => Some(*rows),
        _ => None,
    })
}

/// Rows `rec` saw read off a file child's rid column.
fn rids_read(rec: &Recorder) -> usize {
    rec.rows(|e| match e {
        Event::RidsRead(rows) => Some(*rows),
        _ => None,
    })
}

/// The rows of `view` (matched afresh by `fresh`) `keep` on `column`
/// admits, in its order, checked against `fresh`'s view kept and read
/// while `check` reads what a recorder saw of the keep and the read.
async fn keeps_alike<F, V>(
    name: &str,
    fresh: F,
    column: QuadColumn,
    keep: &Keep,
    check: impl Fn(&Recorder),
) where
    F: Fn() -> V,
    V: std::future::Future<Output = VortexRdfStore>,
{
    let whole = row_list(&fresh().await).await;
    let want = admitted(&whole, &[(column, keep.clone())]);
    let view = fresh().await;
    let rec = Recorder::start();
    let kept = view.keep(column, keep).await.unwrap();
    let (mut rows, mut want) = (row_list(&kept).await, want);
    // A subject set located in the base reads in base order.
    if column == QuadColumn::S {
        rows.sort_unstable();
        want.sort_unstable();
    }
    assert_eq!(rows, want, "{name}: the rows kept");
    check(&rec);
}

/// A set of the objects the run sorts, searched in the run, checks the
/// graph at the rows the search finds alone: o00000 and o00340 in graph 1
/// and o00001 in graph 2, three of the run's 40,000 rows, keep the first
/// two. In memory three rows are checked; on file the child's graph and
/// row ids are read at three rows, the run never located.
#[tokio::test]
async fn object_sets_check_the_graph_at_the_rows_found() {
    let _zones = ForcedZones::set(true);
    let (_dir, stores) = served_stores().await;
    for (name, store) in &stores {
        let keep = objects(store, [0, 1, 340]).await;
        keeps_alike(
            name,
            || link_view(store, 1),
            QuadColumn::O,
            &keep,
            |rec| {
                assert_eq!(
                    rec.count(&Event::ServedKeepSearched(2)),
                    1,
                    "{name}: searched"
                );
                assert!(checked(rec) <= 3, "{name}: {} rows checked", checked(rec));
                assert_eq!(rec.count(&Event::ServedRunLocated), 0, "{name}: located");
                assert!(rids_read(rec) <= 3, "{name}: {} ids read", rids_read(rec));
            },
        )
        .await;
    }
}

/// A range of the objects the run sorts, searched in the run, checks the
/// graph at the rows it spans alone: o00000 to o00100, 101 of the run's
/// rows, keep the six of graph 1.
#[tokio::test]
async fn object_ranges_check_the_graph_at_the_rows_found() {
    let _zones = ForcedZones::set(true);
    let (_dir, stores) = served_stores().await;
    for (name, store) in &stores {
        let keep = Keep::range(object_code(store, 0).await..object_code(store, 101).await);
        keeps_alike(
            name,
            || link_view(store, 1),
            QuadColumn::O,
            &keep,
            |rec| {
                assert_eq!(
                    rec.count(&Event::ServedKeepSearched(6)),
                    1,
                    "{name}: searched"
                );
                assert!(checked(rec) <= 101, "{name}: {} rows checked", checked(rec));
                assert_eq!(rec.count(&Event::ServedRunLocated), 0, "{name}: located");
                assert!(rids_read(rec) <= 101, "{name}: {} ids read", rids_read(rec));
            },
        )
        .await;
    }
}

/// A subject set of the `type` run, located in the subject-sorted base,
/// reads none of the run: s00000 in graph 1 and s00001 in graph 2 keep the
/// first, no row of the run checked in memory, and on file the run neither
/// located nor its row ids read.
#[tokio::test]
async fn subject_sets_read_no_row_of_the_run() {
    let _zones = ForcedZones::set(true);
    let (_dir, stores) = served_stores().await;
    for (name, store) in &stores {
        let mut codes = Vec::new();
        for i in [0, 1] {
            codes.push(code_of(store, &format!("<http://example.org/s{i:05}>")).await);
        }
        let keep = Keep::set(codes);
        keeps_alike(
            name,
            || graph_view(store, 1),
            QuadColumn::S,
            &keep,
            |rec| {
                assert_eq!(
                    rec.count_where(|e| matches!(e, Event::SubjectsLocated(_))),
                    1,
                    "{name}: located in the base"
                );
                assert_eq!(checked(rec), 0, "{name}: rows checked");
                assert_eq!(rec.count(&Event::ServedRunLocated), 0, "{name}: located");
                assert_eq!(rids_read(rec), 0, "{name}: ids read");
            },
        )
        .await;
    }
}

/// In memory as on file, a probe's keep its located run declines is the
/// served view's lookup: a count of `(? link ? g1)` keeping o00000, o00001
/// and o39984, spread over the whole run, searches the run and checks the
/// graph at the three rows it finds.
#[tokio::test]
async fn probes_keep_served_runs_by_their_lookups() {
    let _zones = ForcedZones::set(true);
    let (_dir, stores) = served_stores().await;
    for (name, store) in &stores {
        let probe = link_probe(1, objects(store, [0, 1, 39_984]).await);
        let rec = Recorder::start();
        assert_eq!(store.count_probe(&probe).await.unwrap(), 2, "{name}");
        assert_eq!(
            rec.count(&Event::LocatedKeepDeclined),
            1,
            "{name}: declined"
        );
        assert_eq!(
            rec.count(&Event::ServedKeepSearched(2)),
            1,
            "{name}: searched"
        );
        assert!(checked(&rec) <= 3, "{name}: {} rows checked", checked(&rec));
        assert_eq!(rec.count(&Event::ServedRunLocated), 0, "{name}: located");
    }
}
