//! A served run that holds no row of its graph: its keeps, and a window of
//! a keep waiting on it, find the run empty before any search or pass.

use super::*;

/// `2 * RUN` quads `s{i:06} p{i % 2} "o{i % 11}"`, in the default graph for
/// an even `i` and in `g1` for an odd one: `p0`'s run lies wholly in the
/// default graph, so it holds no row of `g1`, though `g1` is in the
/// dictionary.
fn graph_apart_quads() -> Vec<Quad> {
    graph_modular_quads(2 * RUN, 6, 2, 11, &graphs()[..2])
}

/// [`graph_apart_quads`]' by-copy Dictionary stores, as
/// [`served_keep_stores`] gives its own: built in memory, and its file read
/// into memory and read off the file. Keep the `TempDir` alive while the
/// stores are used.
async fn graph_apart_stores() -> (tempfile::TempDir, Vec<(&'static str, VortexRdfStore)>) {
    let (dir, path) = write_store_file(
        graph_apart_quads(),
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    )
    .await;
    let built = built_store(
        graph_apart_quads(),
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    )
    .await;
    let stores = vec![
        ("built in memory", built),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
    ];
    (dir, stores)
}

/// A served run that holds no row of its graph: `(? p0 ? g1)`, served by
/// `index:posg` with its graph checked (in memory) or filtered (on file)
/// only as a read needs, the check finding no row. A keep a lookup answers
/// (an object range, the column the run is sorted by) runs when called: it
/// searches the run, checks the graph at the rows it finds alone and keeps
/// none of them. One only a pass answers (a subject range) waits, and the
/// read that runs it finds the run empty before any pass of it, keeping
/// nothing, and finds it empty for every view of it: a window of a keep
/// waiting on it then tests no row.
#[tokio::test]
async fn keeps_of_a_served_run_without_a_row_of_its_graph_read_nothing() {
    // Zone maps on: an in-memory run bound to a graph is served only so.
    let _zones = crate::store::test_hooks::ForcedZones::set(true);
    let (_dir, stores) = graph_apart_stores().await;
    let p0 = iri("p0");
    let g1 = GraphName::NamedNode(iri("g1"));
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        assert_eq!(rows.len(), RUN, "{residency}: p0's run");
        let subjects = subject_codes(&rows);
        let mut objects: Vec<TermCode> = rows.iter().map(|row| row[2]).collect();
        objects.sort_unstable();
        objects.dedup();
        assert_eq!(objects.len(), 11, "{residency}: p0's objects");
        let object_range = Keep::range(objects[2]..objects[5]);
        let subject_range = Keep::range(subjects[10]..subjects[RUN / 2]);
        let fresh = || matched_view(store, None, Some(&p0), None, Some(&g1));

        let view = fresh().await;
        assert_eq!(served_component(&view), Some("index:posg"), "{residency}");
        let rec = Recorder::start();
        let searched = view.keep(QuadColumn::O, &object_range).await.unwrap();
        assert_eq!(
            rec.count(&Event::KeepPending),
            0,
            "{residency}: run when called"
        );
        assert_eq!(
            rec.count(&Event::ServedKeepSearched(0)),
            1,
            "{residency}: searched, none kept"
        );
        assert!(
            row_list(&searched).await.is_empty(),
            "{residency}: searched"
        );
        assert_eq!(searched.size().await.unwrap(), 0, "{residency}: its count");

        let rec = Recorder::start();
        let passed = fresh()
            .await
            .keep(QuadColumn::S, &subject_range)
            .await
            .unwrap();
        assert_eq!(rec.count(&Event::KeepPending), 1, "{residency}: waits");
        assert!(row_list(&passed).await.is_empty(), "{residency}: passed");
        assert_eq!(rec.count(&Event::PendingKeepsRun(1)), 1, "{residency}");
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::ServedKeepPass(_))),
            0,
            "{residency}: no pass"
        );

        let found = fresh().await;
        let first = found.keep(QuadColumn::S, &subject_range).await.unwrap();
        assert!(row_list(&first).await.is_empty(), "{residency}: the run");
        let waiting = found.keep(QuadColumn::S, &subject_range).await.unwrap();
        let rec = Recorder::start();
        // From its second row, so the window may cut what the run holds.
        let window = waiting.window(1, 10).await.unwrap();
        assert!(row_list(&window).await.is_empty(), "{residency}: window");
        assert!(
            reached(&rec)
                .iter()
                .all(|&tested_kept| tested_kept == (0, 0)),
            "{residency}: no row tested, {:?}",
            reached(&rec)
        );
    }
}
