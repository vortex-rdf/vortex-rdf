use super::Grouped;

/// Each part's positions are the ones located in it, in the list's order,
/// a part with none is empty, and the parts that hold one come ascending.
#[test]
fn positions_are_grouped_by_part_in_the_lists_order() {
    let grouped = Grouped::by_part(&[(7, 0), (4, 1), (7, 3), (5, 4), (4, 6)], 4..8);
    assert_eq!(grouped.parts().collect::<Vec<_>>(), [4, 5, 7]);
    assert_eq!(grouped.positions(4), [1, 6]);
    assert_eq!(grouped.positions(5), [4]);
    assert!(grouped.positions(6).is_empty());
    assert_eq!(grouped.positions(7), [0, 3]);
}
