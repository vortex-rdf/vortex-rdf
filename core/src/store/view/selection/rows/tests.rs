use super::*;

fn ids(values: &[RowId]) -> Buffer<RowId> {
    Buffer::from_iter(values.iter().copied())
}

fn as_vec(selection: &RowSelection) -> Vec<u64> {
    match selection {
        RowSelection::Ids(ids) => ids.as_slice().to_vec(),
        RowSelection::Range(range) => range.clone().collect(),
        RowSelection::All => panic!("All has no explicit ids"),
    }
}

/// The intersection of two ascending id lists, by merge or, past the
/// length ratio, by searching the longer for each id of the shorter, in
/// either order, equals the ids both hold: none, some at either end or
/// in the middle, and every one.
#[test]
fn intersect_sorted_ids_merges_or_searches() {
    let long: Vec<RowId> = (0..4_000).map(|i| i * 3).collect();
    let cases: [Vec<RowId>; 6] = [
        vec![],
        vec![1, 2, 4],
        vec![0, 3, 11_997],
        vec![5, 300, 301, 302, 6_000, 11_999],
        (0..200).map(|i| i * 60).collect(),
        long.clone(),
    ];
    for short in cases {
        let want: Vec<RowId> = short
            .iter()
            .copied()
            .filter(|id| long.binary_search(id).is_ok())
            .collect();
        for (left, right) in [(&short, &long), (&long, &short)] {
            let got = intersect_sorted_ids(left, right);
            assert_eq!(got.as_slice(), want.as_slice(), "{} ids", short.len());
        }
    }
}

#[test]
fn intersect_range_narrows() {
    assert_eq!(
        as_vec(&RowSelection::All.intersect_range(2..5)),
        vec![2, 3, 4]
    );
    assert_eq!(
        as_vec(&RowSelection::Range(1..8).intersect_range(4..20)),
        vec![4, 5, 6, 7]
    );
    assert_eq!(
        as_vec(&RowSelection::Ids(ids(&[1, 4, 9, 12])).intersect_range(4..10)),
        vec![4, 9]
    );
    // Disjoint ranges collapse to empty rather than an inverted range.
    assert!(RowSelection::Range(1..3).intersect_range(7..9).is_empty(10));
}

#[test]
#[allow(
    clippy::single_range_in_vec_init,
    reason = "the runs are a slice of ranges, and these cases offer just one"
)]
fn intersect_runs_keeps_one_run_a_range() {
    // Several runs over every row: ids, in order.
    assert_eq!(
        as_vec(&RowSelection::All.intersect_runs(&[1..3, 6..7, 9..11])),
        vec![1, 2, 6, 9, 10]
    );
    // A range clips the runs to itself, and one survivor is a range.
    let clipped = RowSelection::Range(2..8).intersect_runs(&[0..3, 6..12]);
    assert_eq!(as_vec(&clipped), vec![2, 6, 7]);
    let one = RowSelection::Range(4..8).intersect_runs(&[0..3, 6..12, 20..30]);
    assert!(matches!(one, RowSelection::Range(ref r) if *r == (6..8)));
    let single = RowSelection::All.intersect_runs(&[5..9]);
    assert!(matches!(single, RowSelection::Range(ref r) if *r == (5..9)));
    // Nothing survives: the canonical empty selection.
    assert!(
        RowSelection::Range(0..2)
            .intersect_runs(&[5..9])
            .is_empty(10)
    );
    assert!(RowSelection::All.intersect_runs(&[]).is_empty(10));
    // An id list stays an id list, windowed by each run.
    let list = RowSelection::Ids(ids(&[1, 4, 5, 9, 12, 20]));
    assert_eq!(
        as_vec(&list.clone().intersect_runs(&[0..2, 4..6, 10..13])),
        vec![1, 4, 5, 12]
    );
    assert_eq!(
        as_vec(&list.clone().intersect_runs(&[4..10])),
        vec![4, 5, 9]
    );
    assert!(matches!(
        list.clone().intersect_runs(&[4..10]),
        RowSelection::Ids(_)
    ));
    assert!(list.clone().intersect_runs(&[6..8, 14..19]).is_empty(30));
    assert!(list.intersect_runs(&[]).is_empty(30));
}

#[test]
fn narrow_to_ids_keeps_a_contiguous_stretch_a_range() {
    // A contiguous stretch of every row, or of a range, is a range.
    let stretch = RowSelection::All.narrow_to_ids(vec![3, 4, 5], 10);
    assert!(matches!(stretch, RowSelection::Range(ref r) if *r == (3..6)));
    let within = RowSelection::Range(10..20).narrow_to_ids(vec![13, 14, 15], 10);
    assert!(matches!(within, RowSelection::Range(ref r) if *r == (13..16)));
    // Gaps make ids; an id list stays one even over a contiguous stretch.
    assert_eq!(
        as_vec(&RowSelection::Range(10..20).narrow_to_ids(vec![11, 12, 15], 10)),
        vec![11, 12, 15]
    );
    let list = RowSelection::Ids(ids(&[2, 4, 5, 6, 8])).narrow_to_ids(vec![4, 5, 6], 5);
    assert!(matches!(list, RowSelection::Ids(_)));
    assert_eq!(as_vec(&list), vec![4, 5, 6]);
    // Every row surviving changes nothing; none survives empties it.
    assert!(matches!(
        RowSelection::Range(10..14).narrow_to_ids(vec![10, 11, 12, 13], 4),
        RowSelection::Range(ref r) if *r == (10..14)
    ));
    assert!(matches!(
        RowSelection::All.narrow_to_ids(vec![0, 1, 2], 3),
        RowSelection::All
    ));
    assert!(RowSelection::All.narrow_to_ids(vec![], 4).is_empty(4));
}

#[test]
fn intersect_ids_narrows() {
    assert_eq!(
        as_vec(&RowSelection::All.intersect_ids(ids(&[3, 7]))),
        vec![3, 7]
    );
    assert_eq!(
        as_vec(&RowSelection::Range(2..6).intersect_ids(ids(&[1, 3, 5, 9]))),
        vec![3, 5]
    );
    assert_eq!(
        as_vec(&RowSelection::Ids(ids(&[1, 3, 5, 9])).intersect_ids(ids(&[3, 4, 9]))),
        vec![3, 9]
    );
}

#[test]
fn window_slices_every_variant() {
    assert_eq!(as_vec(&RowSelection::All.window(2, 3, 10)), vec![2, 3, 4]);
    assert_eq!(as_vec(&RowSelection::All.window(8, 5, 10)), vec![8, 9]);
    assert!(RowSelection::All.window(12, 5, 10).is_empty(10));
    assert!(RowSelection::All.window(0, 0, 10).is_empty(10));
    assert_eq!(
        as_vec(&RowSelection::Range(5..9).window(1, 2, 10)),
        vec![6, 7]
    );
    assert_eq!(
        as_vec(&RowSelection::Range(5..9).window(3, 10, 10)),
        vec![8]
    );
    assert_eq!(
        as_vec(&RowSelection::Ids(ids(&[1, 4, 6, 9])).window(1, 2, 10)),
        vec![4, 6]
    );
    assert!(
        RowSelection::Ids(ids(&[1, 4]))
            .window(2, 2, 10)
            .is_empty(10)
    );
    // A selection of no row splits into no piece: the empty range, and
    // an empty id list (what narrowing an id list to a disjoint range
    // leaves).
    assert!(RowSelection::empty().split(4, 10).is_empty());
    let disjoint = RowSelection::Ids(ids(&[1, 4])).intersect_range(5..9);
    assert!(matches!(&disjoint, RowSelection::Ids(ids) if ids.is_empty()));
    assert!(disjoint.split(4, 10).is_empty());
}

#[test]
fn refine_maps_local_positions_to_base_ids() {
    // Local positions 0 and 2 of the whole base are base rows 0 and 2.
    let keep = Mask::from_indices(4, [0, 2]);
    assert_eq!(as_vec(&RowSelection::All.refine(&keep)), vec![0, 2]);

    // Of rows 10..14, local 0 and 2 are base rows 10 and 12.
    assert_eq!(
        as_vec(&RowSelection::Range(10..14).refine(&keep)),
        vec![10, 12]
    );

    // Of ids [5, 6, 8, 11], local 0 and 2 are base rows 5 and 8.
    assert_eq!(
        as_vec(&RowSelection::Ids(ids(&[5, 6, 8, 11])).refine(&keep)),
        vec![5, 8]
    );

    // An all-true mask keeps the selection as-is (no id list is built).
    assert!(matches!(
        RowSelection::Range(10..14).refine(&Mask::new_true(4)),
        RowSelection::Range(r) if r == (10..14)
    ));
    assert!(RowSelection::All.refine(&Mask::new_false(4)).is_empty(4));
}
