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
