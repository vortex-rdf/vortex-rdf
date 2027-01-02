//! A kept view's rows come in one order, the one its statistics name,
//! whatever was read before the keep: of a graph's rows in a predicate's run
//! nobody knows how many there are until a read has checked the run, and a
//! keep that may leave the index's order for the base's is weighed against
//! the run, not against what a read found of it.

use super::*;
use crate::store::SortOrder;

/// 20,000 quads of one predicate, 499 objects in turn, every tenth in the
/// graph `g1`: a run of 20,000 rows holding 2,000 of the graph.
fn one_predicate_quads() -> Vec<Quad> {
    let graphs: Vec<GraphName> = (0..10)
        .map(|i| match i {
            0 => iri_graph("g1"),
            _ => GraphName::DefaultGraph,
        })
        .collect();
    graph_modular_quads(20_000, 5, 1, 499, &graphs)
}

/// The view `?p0?g1` of `store`, [`one_predicate_quads`]' rows of the graph,
/// none read: as many as its predicate's run, for all anyone knows.
async fn graph_view(store: &VortexRdfStore) -> VortexRdfStore {
    let graph = iri_graph("g1");
    let view = matched_view(store, None, Some(&iri("p0")), None, Some(&graph)).await;
    assert_eq!(view.view_statistics().rows.upper_bound, 20_000);
    view
}

/// `rows` (in base order) in the order `statistics` name.
fn in_order_of(rows: Vec<[TermCode; 4]>, statistics: &ViewStatistics) -> Vec<[TermCode; 4]> {
    match statistics.sort_order {
        Some(SortOrder::Posg) => posg(rows),
        order => {
            assert_eq!(order, Some(SortOrder::Spog));
            rows
        }
    }
}

/// `count` of `codes`, every other one from the first: no two of them
/// consecutive, so a set of them is no range.
fn apart(codes: Vec<TermCode>, count: usize) -> Keep {
    let set = Keep::set(codes.into_iter().step_by(2).take(count));
    assert!(
        matches!(&set, Keep::Set(codes) if codes.len() == count),
        "codes enough"
    );
    set
}

/// A view kept once, or twice, holds its rows in one order whether each view
/// on the way was read before the next keep or not. A hundred subjects are
/// located in the base where weighed against the run's 20,000 rows, and not
/// against the graph's 2,000; a hundred objects are searched in the run, and
/// a range of subjects kept before them is then passed rather than moved to
/// the base, where weighed so too.
#[tokio::test]
async fn a_read_before_a_keep_leaves_the_order_of_its_rows() {
    let (_dir, stores) = residencies(
        &one_predicate_quads(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    for (residency, store) in stores {
        let rows = base_ordered_codes(&graph_view(&store).await).await;
        assert_eq!(rows.len(), 2_000, "{residency}: the graph's rows");
        let subjects = subject_codes(&rows);
        let range = Keep::range(subjects[100]..subjects[300]);
        let cases = [
            (
                "subjects",
                SortOrder::Spog,
                vec![(QuadColumn::S, apart(subjects, 100))],
            ),
            (
                "a range of subjects, then objects",
                SortOrder::Posg,
                vec![
                    (QuadColumn::S, range),
                    (QuadColumn::O, apart(objects_of(&rows), 100)),
                ],
            ),
        ];
        for (name, order, keeps) in cases {
            for read in [[false, false], [true, false], [false, true], [true, true]] {
                let tag = format!("{residency}: {name}, read before: {read:?}");
                let mut view = graph_view(&store).await;
                for ((column, keep), read) in keeps.iter().zip(read) {
                    if read {
                        row_list(&view).await;
                    }
                    view = view.keep(*column, keep).await.unwrap();
                }
                let statistics = view.view_statistics();
                assert_eq!(statistics.sort_order, Some(order), "{tag}");
                let want = in_order_of(admitted(&rows, &keeps), &statistics);
                assert!(want.len() > 10, "{tag}: rows enough to have an order");
                assert_eq!(row_list(&view).await, want, "{tag}");
            }
        }
    }
}

/// A view two keeps wait on, both to test its every row, holds its rows in
/// one order, read whole or window by window: two hundred objects are
/// searched in the run as long as nobody checks the rows found for their
/// graph, so a range of subjects beside them waits to be passed; checked,
/// they cost more than the pass, and wait for it too.
#[tokio::test]
async fn keeps_that_wait_to_be_passed_are_passed_by_every_read() {
    let (_dir, stores) = residencies(
        &one_predicate_quads(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    for (residency, store) in stores {
        let rows = base_ordered_codes(&graph_view(&store).await).await;
        let subjects = subject_codes(&rows);
        let keeps = [
            (QuadColumn::S, Keep::range(subjects[100]..subjects[300])),
            (QuadColumn::O, apart(objects_of(&rows), 200)),
        ];
        let kept = (graph_view(&store).await).keep_many(&keeps).await.unwrap();
        let statistics = kept.view_statistics();
        assert!(statistics.pending_filter, "{residency}: the keeps wait");
        let want = in_order_of(admitted(&rows, &keeps), &statistics);
        assert!(want.len() > 10, "{residency}: rows enough");
        for (offset, limit) in [(0, 5), (5, 5), (10, usize::MAX)] {
            let window = kept.window(offset, limit).await.unwrap();
            assert_eq!(
                window_rows(&window).await,
                slice_of(&want, offset, limit),
                "{residency}: window {offset}, {limit}"
            );
        }
        assert_eq!(row_list(&kept).await, want, "{residency}: read whole");
    }
}
