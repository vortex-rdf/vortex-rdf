//! Subject keeps on by-reference runs, whose ids a match leaves unread:
//! located in the base where it is sorted by subject, kept through the
//! run's ids where it is not, and emptying a probe before the pass an
//! earlier keep waits for.

use super::*;

/// A subject set kept on a by-reference run whose ids no read has taken
/// (`(? p1 ? ?)`, 2,000 rows: wide enough for its view to name its pattern)
/// over a base not sorted by subject (an unstamped file of 10,000 quads, the
/// reference index built over its rows as written) locates no subject in
/// the base, where no search can, and keeps through the run's ids instead:
/// in memory and on file, the rows brute force keeps.
#[tokio::test]
async fn test_s_keeps_of_a_reference_run_on_an_unsorted_base_locate_nothing() {
    let quads = graph_modular_quads(10_000, 5, 5, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_unsorted_reference_store_file(&quads, 7).await;
    let stores = [
        (
            "memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
        ("file", VortexRdfStore::from_file(&path).await.unwrap()),
    ];
    for (residency, store) in &stores {
        let dict = store.dict_reader().unwrap();
        let (lo, _) = dict.prefix_range("<http://example.org/s").await.unwrap();
        let p1 = dict
            .encode("<http://example.org/p1>")
            .await
            .unwrap()
            .unwrap();
        // Subjects 1, 1501 and 2996 hold `p1` (i % 5 == 1), subject 2 `p2`.
        let keep = Keep::set([lo + 1, lo + 2, lo + 1501, lo + 2996]);
        let mut want = brute_keep(&row_list(store).await, QuadColumn::S, &keep);
        want.retain(|row| row[1] == p1);
        assert_eq!(want.len(), 3, "{residency}");
        let view = matched_view(store, None, Some(&iri("p1")), None, None).await;
        assert!(
            selection_pending(&view),
            "{residency}: the run's ids unread"
        );
        assert_eq!(served_component(&view), None, "{residency}");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::S, &keep).await.unwrap();
        let rows = row_list(&kept).await;
        let located = rec.count_where(|e| matches!(e, Event::SubjectsLocated(_)));
        drop(rec);
        assert_eq!(located, 0, "{residency}: no subject located");
        assert_eq!(rows, want, "{residency}");
    }
}

/// A probe whose subject keep, located in the sorted file, empties its view
/// before the pass an earlier keep waits for: on a by-reference file store,
/// `p0`'s 5,000 rows are too many to read point by point, so the object keep
/// is left to a pass, and the subject set, of subjects holding only `p1`,
/// keeps none of `p0`'s rows. The pass then reads nothing: the probe keeps
/// no row, and no split is spawned or evaluated.
#[tokio::test]
async fn test_a_subject_keep_emptying_a_probe_leaves_its_pass_nothing() {
    let quads = graph_modular_quads(10_000, 5, 2, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_store_file(
        quads,
        LayoutStrategy::Dictionary,
        IndexConfig::Reference.types(),
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let dict = store.dict_reader().unwrap();
    let (lo, _) = dict.prefix_range("<http://example.org/s").await.unwrap();
    let mut objects = Vec::new();
    for k in [1, 2] {
        objects.push(dict.encode(&format!("\"o{k}\"")).await.unwrap().unwrap());
    }
    let objects = Keep::set(objects);
    let p0 = || Probe::new(None, Some(iri("p0")), None, None);
    let objects_only = p0()
        .keep(QuadColumn::O, objects.clone())
        .window(0, Some(10));
    let rows = row_list(&store.run_probe(&objects_only).await.unwrap()).await;
    assert_eq!(rows.len(), 10, "the object keep alone keeps rows");
    // Subjects 1, 3 and 5 hold `p1` alone (i % 2 == 1).
    let probe = p0()
        .keep(QuadColumn::O, objects)
        .keep(QuadColumn::S, Keep::set([lo + 1, lo + 3, lo + 5]))
        .window(0, Some(10));
    let rec = Recorder::start();
    let view = store.run_probe(&probe).await.unwrap();
    assert!(row_list(&view).await.is_empty(), "no row kept");
    assert_eq!(rec.count(&Event::SplitSpawned), 0, "no split spawned");
    assert_eq!(rec.count(&Event::SplitEvaluated), 0, "no split evaluated");
}

/// A subject set kept on a by-reference run bound to a graph every base
/// quad is in (`(? p1 ? g1)`, 2,000 of 10,000 quads all in `g1`, whose
/// match drops the graph): the graph pins nothing past the run's predicate,
/// so the subjects' rows are located in the base with no column read at
/// them and no planner question asked about reading one. In memory and on
/// file, the rows brute force keeps.
#[tokio::test]
async fn test_s_keeps_of_a_reference_run_bound_to_every_quads_graph_read_no_column() {
    let g1 = iri_graph("g1");
    let quads = graph_modular_quads(10_000, 5, 5, 7, std::slice::from_ref(&g1));
    let indexes = IndexConfig::Reference.types();
    let (_dir, path) =
        write_store_file(quads.clone(), LayoutStrategy::Dictionary, indexes.clone()).await;
    let stores = [
        (
            "built in memory",
            built_store(quads, LayoutStrategy::Dictionary, indexes).await,
        ),
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
    ];
    for (residency, store) in &stores {
        let dict = store.dict_reader().unwrap();
        let (lo, _) = dict.prefix_range("<http://example.org/s").await.unwrap();
        let p1 = dict
            .encode("<http://example.org/p1>")
            .await
            .unwrap()
            .unwrap();
        // Subjects 1, 6 and 11 hold `p1` (i % 5 == 1), subject 2 `p2`.
        let keep = Keep::set([lo + 1, lo + 2, lo + 6, lo + 11]);
        let mut want = brute_keep(&row_list(store).await, QuadColumn::S, &keep);
        want.retain(|row| row[1] == p1);
        assert_eq!(want.len(), 3, "{residency}");
        let view = matched_view(store, None, Some(&iri("p1")), None, Some(&g1)).await;
        assert!(
            selection_pending(&view),
            "{residency}: the run's ids unread"
        );
        assert_eq!(served_component(&view), None, "{residency}");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::S, &keep).await.unwrap();
        let rows = row_list(&kept).await;
        let located = rec.picked(|e| match e {
            Event::SubjectsLocated(rows) => Some(*rows),
            _ => None,
        });
        let planned = rec.planned();
        drop(rec);
        assert_eq!(located, vec![3], "{residency}: the subjects' rows located");
        assert!(
            !planned.iter().any(|(kind, _)| *kind == "LocatedRowsRead"),
            "{residency}: no column read weighed: {planned:?}"
        );
        assert_eq!(rows, want, "{residency}");
    }
}

/// A probe of a by-reference run's subjects (`(? p1 ? ?)`, 2,000 of 10,000
/// quads, with a subject set) locates them in the base as its view does,
/// whatever it reads: its count and a window of it each locate the
/// subjects' rows, none of the run's ids read, and answer as brute force
/// does, in base order. In memory and on file.
#[tokio::test]
async fn test_s_keeps_of_a_reference_probe_locate_its_subjects_as_its_view_does() {
    let quads = graph_modular_quads(10_000, 5, 5, 7, &[GraphName::DefaultGraph]);
    let indexes = IndexConfig::Reference.types();
    let (_dir, path) =
        write_store_file(quads.clone(), LayoutStrategy::Dictionary, indexes.clone()).await;
    let stores = [
        (
            "built in memory",
            built_store(quads, LayoutStrategy::Dictionary, indexes).await,
        ),
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
    ];
    let located = |rec: &Recorder| {
        rec.picked(|e| match e {
            Event::SubjectsLocated(rows) => Some(*rows),
            _ => None,
        })
    };
    // The questions a match asks where it reads the run's ids.
    let ids_read = |rec: &Recorder| {
        let planned = rec.planned();
        planned
            .into_iter()
            .filter(|(kind, _)| ["MemorySearch", "FileLocate"].contains(kind))
            .collect::<Vec<_>>()
    };
    for (residency, store) in &stores {
        let dict = store.dict_reader().unwrap();
        let (lo, _) = dict.prefix_range("<http://example.org/s").await.unwrap();
        let p1 = dict
            .encode("<http://example.org/p1>")
            .await
            .unwrap()
            .unwrap();
        // Subjects 1, 6 and 11 hold `p1` (i % 5 == 1), subject 2 `p2`.
        let keep = Keep::set([lo + 1, lo + 2, lo + 6, lo + 11]);
        let mut want = brute_keep(&row_list(store).await, QuadColumn::S, &keep);
        want.retain(|row| row[1] == p1);
        assert_eq!(want.len(), 3, "{residency}");
        let probe = Probe::new(None, Some(iri("p1")), None, None).keep(QuadColumn::S, keep);

        let rec = Recorder::start();
        let count = store.count_probe(&probe).await.unwrap();
        assert_eq!(located(&rec), vec![3], "{residency}: the count locates");
        assert_eq!(ids_read(&rec), [], "{residency}: the count reads no id");
        drop(rec);
        assert_eq!(count, 3, "{residency}");

        let rec = Recorder::start();
        let window = store.run_probe(&probe.clone().window(1, Some(5))).await;
        let rows = row_list(&window.unwrap()).await;
        assert_eq!(located(&rec), vec![3], "{residency}: the window locates");
        assert_eq!(ids_read(&rec), [], "{residency}: the window reads no id");
        drop(rec);
        assert_eq!(rows, want[1..], "{residency}");
    }
}
