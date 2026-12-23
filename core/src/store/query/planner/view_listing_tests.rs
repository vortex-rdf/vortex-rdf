//! A view's listing ([`Question::ViewListing`]): a set's codes and the rows
//! their runs list, priced against a pass over the view's rows and its
//! fixed cost, the rows listed projected from the 16th search on.

use super::{Question, decide};
use crate::store::test_hooks::ForcedViewListingRows;

/// Whether a set of `codes` codes, `searched` of them listing `listed` rows,
/// is listed for a served view of `rows` rows.
fn lists(codes: usize, searched: usize, listed: u64, rows: usize) -> bool {
    lists_for(true, codes, searched, listed, rows)
}

/// [`lists`], for a view `served` or not.
fn lists_for(served: bool, codes: usize, searched: usize, listed: u64, rows: usize) -> bool {
    decide(Question::ViewListing {
        codes,
        searched,
        listed,
        rows,
        served,
    })
    .is_lookup()
}

/// An unserved view's pass costs less before its first row than a served
/// view's: over 20 rows, 30 codes pass where a served view lists them,
/// and 4 codes listing a row each still list.
#[test]
fn an_unserved_pass_counts_a_smaller_fixed_cost() {
    assert!(lists_for(true, 30, 0, 0, 20));
    assert!(!lists_for(false, 30, 0, 0, 20));
    assert!(lists_for(false, 4, 4, 4, 20));
}

/// With no row to pass and none listed, a pass's fixed cost alone pays for
/// the searches: 8 codes for an unserved view's pass, 32 for a served
/// one's.
#[test]
fn a_fixed_cost_alone_pays_for_8_or_32_searches() {
    assert!(lists_for(false, 8, 0, 0, 0));
    assert!(!lists_for(false, 9, 0, 0, 0));
    assert!(lists_for(true, 32, 0, 0, 0));
    assert!(!lists_for(true, 33, 0, 0, 0));
}

/// Three codes listing a few rows each cost less than a pass over a hub's
/// 6,000 rows, or a store's 27,004; 3,000 codes cost more than a pass over
/// 6,000.
#[test]
fn a_few_codes_list_and_many_pass() {
    assert!(lists(3, 0, 0, 6_000));
    assert!(lists(3, 3, 24, 27_004));
    assert!(!lists(3_000, 0, 0, 6_000));
}

/// From the 16th search on, the codes not yet searched are taken to list
/// as many rows each as those searched did: 100 codes whose first 16 list
/// 1,600 rows project to 10,000 rows, which cost more than a pass over
/// 60,000 rows, while the 1,600 listed by 15 searches do not.
#[test]
fn rows_listed_are_projected_from_the_sixteenth_search() {
    assert!(!lists(100, 16, 1_600, 60_000));
    assert!(lists(100, 15, 1_600, 60_000));
}

/// The pass's fixed cost counts in: a code listing no row lists for a view
/// of no row.
#[test]
fn the_pass_counts_its_fixed_cost() {
    assert!(lists(1, 0, 0, 0));
}

/// A test's forced rates replace the measured ones: free, any facts list;
/// priced past any pass, none does.
#[test]
fn forced_rates_decide() {
    {
        let _free = ForcedViewListingRows::set((0, 0));
        assert!(lists(usize::MAX, 1, u64::MAX, 0));
    }
    let _costly = ForcedViewListingRows::set((u64::MAX, 0));
    assert!(!lists(1, 0, 0, 1 << 30));
}
