use super::*;
use vortex_expr::{and, eq, get_item, lit, root};

/// A filter of code equalities orders its conjuncts by column rank, ties
/// in the filter's order; any other filter keeps its order.
#[test]
fn prior_order_ranks_columns() {
    let filter = and(
        and(
            eq(get_item("s", root()), lit(1u64)),
            eq(get_item("p", root()), lit(2u64)),
        ),
        and(
            eq(get_item("o", root()), lit(3u64)),
            eq(get_item("g", root()), lit(4u64)),
        ),
    );
    assert_eq!(prior_order(&PushedFilter::new(filter), 4), vec![0, 2, 1, 3]);
    assert_eq!(prior_order(&PushedFilter::new(lit(false)), 1), vec![0]);
}

/// Only a fold stopping at fewer matches than the first piece's rows is
/// cut into pieces.
#[test]
fn only_a_fold_short_of_the_first_piece_is_cut() {
    assert!(cut_into_pieces(1));
    assert!(cut_into_pieces(FIRST_PIECE_ROWS - 1));
    assert!(!cut_into_pieces(FIRST_PIECE_ROWS));
    assert!(!cut_into_pieces(usize::MAX));
}

/// An id selection evaluates only the splits holding its ids, each whole,
/// its mask narrowing it to the ids; a range evaluates the splits it
/// touches, clamped to its bounds; a whole-file selection, every split.
#[tokio::test]
async fn selection_split_ranges_skip_splits_holding_no_id() {
    let quads = crate::tests::modular_quads(8 * 32, 3, 4);
    let (_dir, path) = crate::tests::write_chunked_store_file(&quads, 32).await;
    let file = crate::tests::open_mapped(&path).await;
    let splits = file.splits().unwrap().to_vec();
    assert_eq!(splits.len(), 8, "one split per 32-row leaf");
    let ranges = |selection: RowSelection| selection_split_ranges(&file, &selection).unwrap().1;
    let ids = Buffer::from_iter([33u64, 40, 70, 200]);
    assert_eq!(
        ranges(RowSelection::Ids(ids)),
        [1, 2, 6].map(|k| splits[k].clone()),
        "the splits holding an id, the one holding two once"
    );
    assert_eq!(
        ranges(RowSelection::Range(40..100)),
        [40..64, 64..96, 96..100]
    );
    assert_eq!(ranges(RowSelection::All), splits);
}

/// The prior holds until every conjunct has been tested; from then on the
/// sequence follows ascending observed selectivity.
#[test]
fn sequence_follows_observed_selectivity() {
    let order = ConjunctOrder {
        conjuncts: Vec::new(),
        prior: vec![1, 0],
        observed: Mutex::new(vec![(0, 0); 2]),
    };
    order.report(1, 100, 50);
    assert_eq!(order.sequence(), vec![1, 0]);
    order.report(0, 50, 50);
    assert_eq!(order.sequence(), vec![1, 0]);
    order.report(0, 1000, 1);
    assert_eq!(order.sequence(), vec![0, 1]);
}
