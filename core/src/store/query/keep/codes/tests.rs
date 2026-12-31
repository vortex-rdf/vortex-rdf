use super::*;

#[test]
fn keep_set_sorts_and_dedups() {
    let keep = Keep::set([5, 1, 3, 3, 1]);
    assert_eq!(keep, Keep::Set(Buffer::from(vec![1u64, 3, 5])));
    assert!(keep.admits(3) && !keep.admits(4));
    assert!(Keep::set([]).is_empty());
    assert!(Keep::range(4..4).is_empty());
    let (lo, hi) = (9, 4);
    assert!(Keep::range(lo..hi).is_empty());
    assert!(Keep::range(2..5).admits(4) && !Keep::range(2..5).admits(5));
}

#[test]
fn keep_from_a_buffer_shares_a_sorted_one_and_sorts_any_other() {
    let sorted = Buffer::from(vec![1u64, 3, 5]);
    let Keep::Set(shared) = Keep::from(sorted.clone()) else {
        panic!("a code buffer is a set keep");
    };
    assert_eq!(
        shared.as_ptr(),
        sorted.as_ptr(),
        "the sorted buffer was copied"
    );
    // Out of order, or ascending with a repeat: sorted and folded.
    for codes in [vec![5u64, 1, 3, 3, 1], vec![1, 3, 3, 5]] {
        assert_eq!(Keep::from(Buffer::from(codes)), Keep::Set(sorted.clone()));
    }
    assert!(Keep::from(Buffer::<TermCode>::empty()).is_empty());
}

#[test]
fn keep_test_matches_admits() {
    let dense = Keep::set((100..140).step_by(3));
    // Three codes over a span within the bitmap floor, and over one past
    // it, where three codes are far from 8 bits per member.
    let spread = Keep::set([1, 1_000, 1_000_000]);
    let far = BITMAP_SPAN_FLOOR as TermCode + 2;
    let sparse = Keep::set([1, 1_000, far]);
    let range = Keep::range(10..20);
    // A set of one code, a bitmap of no span, at either end of the
    // codes; a range up to the last code; one built reversed, empty.
    let one = Keep::set([500]);
    let first = Keep::set([0]);
    let last = Keep::set([TermCode::MAX]);
    let widest = Keep::range(1..TermCode::MAX);
    let reversed = Keep::Range(20, 10);
    // Several ranges: close together, far apart, and at both ends of the
    // codes.
    let near = Keep::ranges([10..20, 30..33, 500..600]);
    let apart = Keep::ranges([3..9, 1_000_000..1_000_002, far - 1..far + 1]);
    let ends = Keep::ranges([0..3, TermCode::MAX - 3..TermCode::MAX]);
    let rows = usize::MAX;
    for keep in [
        &dense, &spread, &sparse, &range, &one, &first, &last, &widest, &reversed, &near, &apart,
        &ends,
    ] {
        let test = keep.test(rows);
        let edges = [
            999_999,
            1_000_000,
            1_000_001,
            far - 1,
            far,
            far + 1,
            TermCode::MAX - 1,
            TermCode::MAX,
        ];
        let codes: Vec<TermCode> = (0..1_100).chain(edges).collect();
        for &code in &codes {
            assert_eq!(test.admits(code), keep.admits(code), "{keep:?} at {code}");
        }
        // Narrowing a list, by each kind's own loop: to the items whose
        // codes `admits` admits, in order, given by item or by index.
        let mut kept = codes.clone();
        test.retain(&mut kept, |_, code| code);
        let admitted: Vec<TermCode> = codes.iter().copied().filter(|&c| keep.admits(c)).collect();
        assert_eq!(kept, admitted, "{keep:?}");
        let mut at: Vec<usize> = (0..codes.len()).rev().collect();
        test.retain(&mut at, |i, _| codes[codes.len() - 1 - i]);
        let mut admitted_at: Vec<usize> = (0..codes.len())
            .filter(|&k| keep.admits(codes[k]))
            .collect();
        admitted_at.reverse();
        assert_eq!(at, admitted_at, "{keep:?}");
        // Gathering rows, by each kind's own loop: the row of each item
        // whose code `admits` admits, in order, after what `kept` holds.
        let mut rows = vec![7];
        test.admit_into(&mut rows, codes.iter().map(|&code| (code ^ 1, code)));
        let admitted_rows: Vec<RowId> = std::iter::once(7)
            .chain(admitted.iter().map(|&code| code ^ 1))
            .collect();
        assert_eq!(rows, admitted_rows, "{keep:?}");
    }
    assert!(matches!(one.test(rows), KeepTest::Bitmap { .. }));
    assert!(matches!(last.test(rows), KeepTest::Bitmap { .. }));
    assert!(matches!(dense.test(rows), KeepTest::Bitmap { .. }));
    assert!(matches!(spread.test(rows), KeepTest::Bitmap { .. }));
    assert!(matches!(sparse.test(rows), KeepTest::Sorted(_)));
    for keep in [&near, &apart, &ends] {
        assert!(matches!(keep, Keep::Ranges(_)), "{keep:?}");
        assert!(matches!(keep.test(rows), KeepTest::Ranges(_)), "{keep:?}");
    }
    // Over fewer rows a sparse set's bitmap is capped by them: the spread
    // set's span of 999,999 codes takes one from 3,907 rows (256 codes
    // each), while a dense set takes one however few the rows.
    assert!(matches!(spread.test(3_906), KeepTest::Sorted(_)));
    assert!(matches!(spread.test(3_907), KeepTest::Bitmap { .. }));
    assert!(matches!(dense.test(1), KeepTest::Bitmap { .. }));
}

#[test]
fn a_set_of_consecutive_codes_is_searched_as_the_range_it_fills() {
    // Two or more consecutive codes, in any order given: the range they
    // fill, tested by a compare.
    for (codes, lo, hi) in [(vec![7u64, 8], 7, 9), (vec![9, 7, 8], 7, 10)] {
        let keep = Keep::set(codes);
        assert_eq!(*keep.as_searched(), Keep::Range(lo, hi), "{keep:?}");
        assert!(
            matches!(keep.test(usize::MAX), KeepTest::Range(l, h) if (l, h) == (lo, hi)),
            "{keep:?}"
        );
    }
    // One code, a gap, none, and codes whose range would end past the
    // last code: the set as it is.
    let top = Keep::set([TermCode::MAX - 1, TermCode::MAX]);
    for keep in [Keep::set([7]), Keep::set([7, 9]), Keep::set([]), top] {
        assert!(
            matches!(keep.as_searched(), Cow::Borrowed(same) if *same == keep),
            "{keep:?}"
        );
    }
    // A set built as `Keep::Set` by hand, out of order or with a repeat,
    // is never read as a range.
    for codes in [vec![7u64, 9, 8], vec![7, 8, 8, 9], vec![9, 8, 7]] {
        let keep = Keep::Set(Buffer::from(codes));
        assert_eq!(*keep.as_searched(), keep, "{keep:?}");
    }
    let range = Keep::range(3..6);
    assert_eq!(*range.as_searched(), range);
}

#[test]
fn one_code_is_the_code_a_keep_admits_alone() {
    assert_eq!(Keep::set([7]).one_code(), Some(7));
    assert_eq!(
        Keep::Set(Buffer::from(vec![7u64, 7, 7])).one_code(),
        Some(7)
    );
    assert_eq!(Keep::range(7..8).one_code(), Some(7));
    assert_eq!(
        Keep::range(TermCode::MAX - 1..TermCode::MAX).one_code(),
        Some(TermCode::MAX - 1)
    );
    for keep in [
        Keep::set([7, 8]),
        Keep::Set(Buffer::from(vec![8u64, 7])),
        Keep::set([]),
        Keep::range(7..9),
        Keep::range(7..7),
        Keep::Range(9, 7),
        Keep::Range(TermCode::MAX, TermCode::MAX),
    ] {
        assert_eq!(keep.one_code(), None, "{keep:?}");
    }
}

/// The ranges a keep of several holds, in order.
fn ranges_of(keep: &Keep) -> Vec<Range<TermCode>> {
    match keep {
        Keep::Ranges(ranges) => ranges.iter().collect(),
        other => panic!("{other:?} is not a keep of several ranges"),
    }
}

#[test]
fn keep_ranges_are_ascending_and_apart() {
    // In any order given: ascending.
    assert_eq!(ranges_of(&Keep::ranges([9..12, 3..6])), [3..6, 9..12]);
    // Ranges that overlap or abut are one; one inside another adds nothing.
    assert_eq!(
        ranges_of(&Keep::ranges([20..30, 3..6, 5..8, 8..10, 22..25])),
        [3..10, 20..30]
    );
    // A range of no code, built so or reversed, is dropped.
    let (lo, hi) = (9, 2);
    assert_eq!(
        ranges_of(&Keep::ranges([4..4, lo..hi, 10..14, 3..7])),
        [3..7, 10..14]
    );
    assert_eq!(Keep::ranges([10..14, 3..7]), Keep::ranges([3..7, 10..14]));
    assert_eq!(
        format!("{:?}", Keep::ranges([10..14, 3..7])),
        "Ranges([3..7, 10..14])"
    );
}

#[test]
fn keep_ranges_of_one_range_or_none_are_that_range() {
    assert!(Keep::ranges([]).is_empty());
    assert!(Keep::ranges([4..4, 7..7]).is_empty());
    assert_eq!(Keep::ranges(std::iter::once(3..7)), Keep::Range(3, 7));
    assert_eq!(Keep::ranges([5..7, 3..5, 4..4]), Keep::Range(3, 7));
    assert_eq!(Keep::ranges(std::iter::once(7..8)), Keep::Range(7, 8));
}

/// Ranges of one or two codes each cost a search a code as a set, where
/// each costs two as a range.
#[test]
fn keep_ranges_of_two_codes_at_most_each_are_their_set() {
    assert_eq!(Keep::ranges([7..9, 3..4]), Keep::set([3, 7, 8]));
    assert_eq!(Keep::ranges([3..4, 9..10, 5..6]), Keep::set([3, 5, 9]));
    // One range of three codes among them: ranges.
    assert_eq!(ranges_of(&Keep::ranges([7..10, 3..4])), [3..4, 7..10]);
    // Two ranges that are one of four codes: that range.
    assert_eq!(Keep::ranges([3..5, 5..7]), Keep::Range(3, 7));
}

#[test]
fn keep_ranges_admit_the_codes_of_each_range() {
    let top = TermCode::MAX;
    for ranges in [
        vec![3..6, 9..12],
        vec![0..3, 4..5, 20..30],
        vec![1..4, 35..40],
        vec![0..3, top - 3..top],
    ] {
        let keep = Keep::ranges(ranges.clone());
        assert!(matches!(keep, Keep::Ranges(_)), "{keep:?}");
        assert!(!keep.is_empty() && keep.is_ascending(), "{keep:?}");
        assert_eq!(keep.one_code(), None, "{keep:?}");
        assert!(
            matches!(keep.as_searched(), Cow::Borrowed(same) if *same == keep),
            "{keep:?}"
        );
        assert!(
            matches!(keep.ascending(), Cow::Borrowed(same) if *same == keep),
            "{keep:?}"
        );
        for code in (0..45).chain(top - 5..=top) {
            let held = ranges.iter().any(|range| range.contains(&code));
            assert_eq!(keep.admits(code), held, "{keep:?} at {code}");
        }
    }
}
