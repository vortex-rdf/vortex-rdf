//! A small subject set kept of a by-reference index's whole run, whose ids
//! the match leaves pending with no plan to read them through, is located
//! in the subject-sorted base as a served view's whole run is: the kept view
//! is a view on the base, in base order, and the run's ids stay unread.

use super::*;

/// A small subject keep of a by-reference index's whole run (`?p2??`, whose
/// view leaves the run's ids pending) is located in the subject-sorted base
/// as a served view's is, from the pattern the view names: each subject's
/// run found by binary search, narrowed to the predicate the same way. It
/// keeps the rows brute force keeps, as a view on the base in base order,
/// and never reads the run's ids; subjects without a row in the view keep
/// nothing, the empty view. A set too large for its lookups to cost less
/// than a pass over the run is kept over the run's ids instead. Built in
/// memory, read into memory and on file.
#[tokio::test]
async fn subject_keeps_of_a_reference_view_locate_in_the_base() {
    let p2 = iri("p2");
    for (residency, _dir, store) in reference_stores().await {
        let in_base =
            base_ordered_codes(&matched_view(&store, None, Some(&p2), None, None).await).await;
        let subjects = subject_codes(&in_base);
        // A subject of `p3` (row 3), and one of `p2` (row 51).
        let other = code_of(&store, "<http://example.org/s03>").await;
        let s51 = code_of(&store, "<http://example.org/s51>").await;
        // The predicate's code: no subject.
        let absent = in_base[0][1];
        for codes in [
            vec![subjects[0], s51, subjects[500], other],
            vec![subjects[subjects.len() - 1], absent],
            vec![other, absent],
        ] {
            let tag = format!("{residency}: {codes:?}");
            let view = matched_view(&store, None, Some(&p2), None, None).await;
            assert!(view.debug_pending_without_plan(), "{tag}: ids pending");
            let keep = Keep::set(codes);
            let (kept, paths) = keep_recorded(&view, QuadColumn::S, &keep).await;
            let expected = kept_of(&in_base, QuadColumn::S, &keep);
            let located = KeepPaths::located(keep.set_len_in(&subjects));
            assert_located(&kept, paths, located, &expected, &tag).await;
            if expected.is_empty() {
                let empty = view.empty_view().view_statistics();
                assert_eq!(kept.view_statistics(), empty, "{tag}: the empty view");
            }
            assert_eq!(
                view.debug_row_ids_materialized(),
                Some(false),
                "{tag}: the run's ids unread"
            );
        }
        let view = matched_view(&store, None, Some(&p2), None, None).await;
        let many = Keep::set(subjects.iter().copied().step_by(2));
        let (kept, paths) = keep_recorded(&view, QuadColumn::S, &many).await;
        let tag = format!("{residency}: a dense set, kept over the run's ids");
        assert_eq!(paths, KeepPaths::default(), "{tag}: not located");
        let expected = kept_of(&in_base, QuadColumn::S, &many);
        assert_eq!(window_rows(&kept).await, expected, "{tag}");
    }
}

/// A subject keep of a by-reference view a graph bound beside its predicate
/// (`?p2? <default>` of [`graphed_quads`]) is located in the base in memory,
/// where the run checks its own graph rows and leaves its ids pending: each
/// located row's graph is read there, and the rows of another graph left
/// out, none of the run's ids read. On file the bound graph is a filter the
/// match pushes down beside the run, whose ids it reads at once, so the
/// keep takes them. Either way it keeps the rows brute force keeps, in base
/// order.
#[tokio::test]
async fn subject_keeps_of_a_graph_bound_reference_view_locate_in_memory() {
    let quads = graphed_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, path) =
        write_store_file(quads.clone(), LayoutStrategy::Dictionary, indexes.clone()).await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let memory = built_store(quads, LayoutStrategy::Dictionary, indexes).await;
    let (p2, default) = (iri("p2"), GraphName::DefaultGraph);
    for (residency, store) in [("file", file), ("memory", memory)] {
        let tag = residency;
        let rows = matched_view(&store, None, Some(&p2), None, Some(&default)).await;
        let in_base = base_ordered_codes(&rows).await;
        let view = matched_view(&store, None, Some(&p2), None, Some(&default)).await;
        // Subjects of the predicate (rows 7k + 2), one row each: row 9's
        // quad in `g1` (every third row), the others' in the default graph.
        let mut codes: Vec<TermCode> = vec![];
        for row in [2, 9, 16, 23] {
            codes.push(code_of(&store, &format!("<http://example.org/s{row:02}>")).await);
        }
        let keep = Keep::set(codes);
        let (kept, paths) = keep_recorded(&view, QuadColumn::S, &keep).await;
        let expected = kept_of(&in_base, QuadColumn::S, &keep);
        assert_eq!(expected.len(), 3, "{tag}: row 9's quad is in another graph");
        if residency == "memory" {
            assert_located(&kept, paths, KeepPaths::located(4), &expected, tag).await;
            assert_eq!(view.debug_row_ids_materialized(), Some(false), "{tag}");
        } else {
            assert!(!view.debug_pending_without_plan(), "{tag}: ids read");
            assert_eq!(paths, KeepPaths::default(), "{tag}: not located");
            assert_eq!(window_rows(&kept).await, expected, "{tag}");
        }
    }
}
