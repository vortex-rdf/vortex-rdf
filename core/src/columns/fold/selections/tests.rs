use std::fmt::Debug;

use super::super::tests::{
    Folded, ROWS, check_f32_sums, check_f64_sums, check_i64_sums, check_i128_sums, check_no_sums,
    seeded, seeded_columns,
};
use super::*;

/// The sums over `lists` of `values`, read as `typed`, null where `validity`
/// says so, with every column but the sums and the flags checked against a
/// walk of each selection's rows. Answers the sums, the flags, and each
/// selection's values that are not null, in the order they are added.
fn check_lists<V: Copy + PartialOrd + Debug>(
    values: &[V],
    typed: FoldValues<'_>,
    validity: Option<&[bool]>,
    lists: &[Vec<u64>],
    all_but: bool,
) -> Folded<V> {
    let rows = lists.concat();
    let mut offsets = vec![0];
    for list in lists {
        offsets.push(offsets[offsets.len() - 1] + list.len() as u64);
    }
    let answer = sum_selections(typed, validity, &rows, &offsets, all_but).unwrap();

    let mut kept = Vec::new();
    for (at, list) in lists.iter().enumerate() {
        let selected: Vec<u64> = if all_but {
            let every = 0..values.len() as u64;
            every
                .filter(|row| list.binary_search(row).is_err())
                .collect()
        } else {
            list.clone()
        };
        let values: Vec<V> = selected
            .iter()
            .map(|&row| row as usize)
            .filter(|&r| validity.is_none_or(|valid| valid[r]))
            // A NaN alone does not compare with itself.
            .filter(|&r| values[r].partial_cmp(&values[r]).is_some())
            .map(|r| values[r])
            .collect();
        assert_eq!(answer.counts[at], values.len() as u64, "count of {at}");
        let nulls = (selected.len() - values.len()) as u64;
        assert_eq!(answer.nulls[at], nulls, "nulls of {at}");
        kept.push(values);
    }
    assert_eq!(answer.counts.len(), lists.len());
    assert_eq!(answer.nulls.len(), lists.len());
    assert_eq!(answer.overflowed.len(), lists.len());
    (answer.sums, answer.overflowed, kept)
}

/// Checks the sums of each value type over `lists` against each selection's
/// values added one at a time, the float sums to the bit, every fifth row
/// null by validity.
fn check_each_type(lists: &[Vec<u64>], all_but: bool) {
    let columns = seeded_columns();
    let validity: Vec<bool> = (0..ROWS).map(|row| row % 5 != 0).collect();
    let valid = Some(&validity[..]);
    let values = &columns.bools;
    let typed = FoldValues::Bool(values);
    check_no_sums(check_lists(values, typed, valid, lists, all_but));
    let values = &columns.i16s;
    let typed = FoldValues::I16(values);
    check_no_sums(check_lists(values, typed, valid, lists, all_but));
    let values = &columns.i32s;
    let typed = FoldValues::I32(values);
    check_no_sums(check_lists(values, typed, valid, lists, all_but));
    let values = &columns.i64s;
    let typed = FoldValues::I64(values);
    check_i64_sums(check_lists(values, typed, valid, lists, all_but));
    let values = &columns.i128s;
    let typed = FoldValues::I128(values);
    check_i128_sums(check_lists(values, typed, valid, lists, all_but));
    let values = &columns.f64s;
    let typed = FoldValues::F64(values);
    check_f64_sums(check_lists(values, typed, valid, lists, all_but));
    let values = &columns.f32s;
    let typed = FoldValues::F32(values);
    check_f32_sums(check_lists(values, typed, valid, lists, all_but));
}

/// Each value type's sums over overlapping selections, and over every row but
/// each of some lists, equal their rows added one at a time, float sums to
/// the bit.
#[test]
fn selections_sum_as_their_rows_one_at_a_time() {
    let every: Vec<u64> = (0..ROWS as u64).collect();
    let mut next = seeded();

    let mut lists = vec![
        every.clone(),
        vec![],
        vec![7, 3, 7],
        every.iter().rev().step_by(3).copied().collect(),
    ];
    for len in [1, 2, 3, 40, 150, 400, 700, 1200] {
        lists.push((0..len).map(|_| next() % ROWS as u64).collect());
    }
    assert_eq!(lists.len(), 12);
    check_each_type(&lists, false);

    // Each list leaves out one row in `left` of those it could hold.
    let mut lists = vec![vec![], every.clone(), vec![0], vec![ROWS as u64 - 1]];
    for left in [2, 3, 5, 20, 100, 250, 400, 500] {
        let listed = every.iter().filter(|_| !next().is_multiple_of(left));
        lists.push(listed.copied().collect());
    }
    assert_eq!(lists.len(), 12);
    check_each_type(&lists, true);
}

/// The float sums of every row but each of any number of lists, over a
/// column of any length, equal their rows added one at a time in row order,
/// to the bit: with no null, with NaNs alone, and with rows null by validity
/// too.
#[test]
fn every_row_but_a_list_adds_in_row_order_however_many_lists() {
    const LISTS: usize = 67;
    let columns = seeded_columns();
    let mut next = seeded();
    for rows in [1, 40, 1023, 1024, 1025, 2500] {
        // Lists of every density, and of the rows about each 1,024th.
        let edges = [0, 1022, 1023, 1024, 1025, 2047, 2048, rows - 1];
        let mut lists: Vec<Vec<u64>> = vec![vec![], (0..rows).collect()];
        for edge in edges {
            lists.push((edge..rows.min(edge + 2)).collect());
        }
        for left in [2, 3, 5, 20, 100, 250].into_iter().cycle() {
            if lists.len() == LISTS {
                break;
            }
            let listed = (0..rows).filter(|_| next().is_multiple_of(left));
            lists.push(listed.collect());
        }
        // Any list at any place among those summed with it.
        for at in (1..LISTS).rev() {
            lists.swap(at, next() as usize % (at + 1));
        }
        // And lists of most rows, whose sums are not worth a pass.
        for list in &mut lists[32..64] {
            *list = (0..rows).filter(|_| !next().is_multiple_of(50)).collect();
        }

        let filled = |nan: bool| -> Vec<f64> {
            let values = columns.f64s.iter().filter(|v| nan || !v.is_nan());
            values.copied().cycle().take(rows as usize).collect()
        };
        let validity: Vec<bool> = (0..rows).map(|row| row % 5 != 3).collect();
        for (values, validity) in [
            (filled(false), None),
            (filled(true), None),
            (filled(true), Some(&validity[..])),
        ] {
            let narrow: Vec<f32> = values.iter().map(|&v| v as f32).collect();
            for count in [1, 3, 12, 16, 17, 28, 32, 48, 64, LISTS] {
                let lists = &lists[..count];
                let typed = FoldValues::F64(&values);
                check_f64_sums(check_lists(&values, typed, validity, lists, true));
                let typed = FoldValues::F32(&narrow);
                check_f32_sums(check_lists(&narrow, typed, validity, lists, true));
            }
        }
    }
}

/// The sums of every row of `values` but each list, as 64-bit floats and as
/// the same ones in 32 bits, where either width sums them side by side.
fn side_by_side_sums(
    values: &[f64],
    validity: Option<&[bool]>,
    lists: &[Vec<u64>],
) -> [Vec<f64>; 2] {
    for block in lists.chunks(16).chain(lists.chunks(32)) {
        let listed = block.iter().map(|list| list.len() as u64).sum();
        assert!(side_by_side_pays(block.len(), values.len(), listed));
    }
    let narrow: Vec<f32> = values.iter().map(|&v| v as f32).collect();
    let typed = [FoldValues::F64(values), FoldValues::F32(&narrow)];
    let (wide, ..) = check_lists(values, typed[0], validity, lists, true);
    let (narrow, ..) = check_lists(&narrow, typed[1], validity, lists, true);
    match (wide, narrow) {
        (Sums::F64(wide), Sums::F32(narrow)) => [wide, narrow.into_iter().map(f64::from).collect()],
        sums => panic!("not the sums of floats: {sums:?}"),
    }
}

/// An infinity is in the sums that keep its row and in no other, where a sum
/// that keeps one of either sign is a NaN, and in none where its row is null.
#[test]
fn an_infinity_is_only_in_the_sums_that_keep_its_row() {
    let mut values = [1.0; 100];
    (values[1], values[3], values[5]) = (f64::INFINITY, f64::NEG_INFINITY, f64::INFINITY);
    let validity: Vec<bool> = (0..100).map(|row| row != 5).collect();
    let lists = vec![[vec![], vec![1], vec![3], vec![1, 3]]; 8].concat();
    for sums in side_by_side_sums(&values, Some(&validity), &lists) {
        for sums in sums.chunks(4) {
            assert!(sums[0].is_nan(), "{}", sums[0]);
            assert_eq!(sums[1..], [f64::NEG_INFINITY, f64::INFINITY, 97.0]);
        }
    }
}

/// Negative zeros sum to `+0`, which every sum starts at, whichever of their
/// rows a sum keeps.
#[test]
fn negative_zeros_sum_to_positive_zero() {
    let lists = vec![[vec![], vec![1], vec![0, 99], (0..100).collect()]; 8].concat();
    for sums in side_by_side_sums(&[-0.0; 100], None, &lists) {
        assert!(sums.iter().all(|sum| sum.to_bits() == 0), "{sums:?}");
    }
}

/// Sums go side by side where that takes less time, which depends on how many
/// rows they keep and on how many a list holds.
#[test]
fn sums_go_side_by_side_where_that_takes_less_time() {
    for (selections, rows, listed, pays, shape) in [
        (3, 100_000, 0, false, "three of every row"),
        (4, 100_000, 1_600, true, "four of all but a few rows"),
        (8, 100_000, 100_000, false, "all but each of eight groups"),
        (9, 100_000, 100_000, true, "all but each of nine groups"),
        (16, 100_000, 800_000, true, "sixteen of half the rows"),
        (32, 100_000, 2_880_000, false, "32 of a tenth of the rows"),
        (32, 100_000, 3_200_000, false, "32 of no row"),
        (32, 1, 0, false, "32 of one row"),
        (4, 20, 0, false, "four of twenty rows"),
        (32, 20, 0, true, "32 of twenty rows"),
        (32, 0, 0, false, "32 of an empty column"),
    ] {
        assert_eq!(side_by_side_pays(selections, rows, listed), pays, "{shape}");
    }
}

/// A float sum over a list adds in the order listed, not in row order.
#[test]
fn listed_rows_add_in_the_order_listed() {
    let values = FoldValues::F64(&[1e16, 1.0, -1e16]);
    let answer = sum_selections(values, None, &[0, 1, 2, 0, 2, 1], &[0, 3, 6], false).unwrap();
    assert_eq!(answer.sums, Sums::F64(vec![0.0, 1.0]));
    assert_eq!(answer.counts.as_slice(), &[3, 3]);
}

/// The sum of every row but a list is flagged by whether its own exact total
/// fits, whatever the total of the whole buffer does.
#[test]
fn every_row_but_a_list_keeps_the_flag() {
    let values = FoldValues::I64(&[i64::MAX, 1, -1]);
    let answer = sum_selections(values, None, &[2], &[0, 1, 1], true).unwrap();
    assert_eq!(answer.sums, Sums::I64(vec![i64::MIN, i64::MAX]));
    assert_eq!(answer.overflowed, [true, false]);

    let values = FoldValues::I64(&[i64::MIN, -1, 5]);
    let answer = sum_selections(values, None, &[0], &[0, 1], true).unwrap();
    assert_eq!(answer.sums, Sums::I64(vec![4]));
    assert_eq!(answer.overflowed, [false]);

    // Without its positive value the total is past the least one.
    let values = FoldValues::I128(&[i128::MIN, 1, -1]);
    let answer = sum_selections(values, None, &[1], &[0, 1, 1], true).unwrap();
    assert_eq!(answer.sums, Sums::I128(vec![i128::MAX, i128::MIN]));
    assert_eq!(answer.overflowed, [true, false]);
}

/// The selections of a column of integers with a null, whose stored value is
/// not read.
#[test]
fn selections_of_the_typed_integers() {
    let values = FoldValues::I64(&[-7, 9, 10, 10, 9007199254740993, 77]);
    let validity = [true, true, true, true, true, false];

    let rows = [0, 2, 2, 5];
    let answer = sum_selections(values, Some(&validity), &rows, &[0, 2, 3, 4, 4], false).unwrap();
    assert_eq!(answer.counts.as_slice(), &[2, 1, 0, 0]);
    assert_eq!(answer.nulls.as_slice(), &[0, 0, 1, 0]);
    assert_eq!(answer.sums, Sums::I64(vec![3, 10, 0, 0]));
    assert_eq!(answer.overflowed, [false; 4]);

    let rows = [4, 5, 0];
    let answer = sum_selections(values, Some(&validity), &rows, &[0, 2, 3, 3], true).unwrap();
    assert_eq!(answer.counts.as_slice(), &[4, 4, 5]);
    assert_eq!(answer.nulls.as_slice(), &[0, 1, 1]);
    assert_eq!(
        answer.sums,
        Sums::I64(vec![22, 9007199254741022, 9007199254741015])
    );
    assert_eq!(answer.overflowed, [false; 3]);
}

/// No selection gives empty columns, and a selection of no value counts
/// nothing and sums to 0.
#[test]
fn no_selection_and_no_value() {
    for all_but in [false, true] {
        let answer = sum_selections(FoldValues::I64(&[1, 2]), None, &[], &[0], all_but).unwrap();
        assert!(answer.counts.is_empty() && answer.nulls.is_empty());
        assert_eq!(answer.sums, Sums::I64(vec![]));
        assert!(answer.overflowed.is_empty());
    }

    let answer = sum_selections(FoldValues::I64(&[]), None, &[], &[0, 0], true).unwrap();
    assert_eq!(answer.counts.as_slice(), &[0]);
    assert_eq!(answer.nulls.as_slice(), &[0]);
    assert_eq!(answer.sums, Sums::I64(vec![0]));
    assert_eq!(answer.overflowed, [false]);
}

/// Offsets that do not cut the listed rows into lists, a row past the values,
/// and a list out of order where every row but it is summed are errors that
/// say where.
#[test]
fn sum_selections_refuses_a_malformed_list() {
    let values = FoldValues::I64(&[1, 2, 3, 4, 5, 6]);
    let refused = |rows: &[u64], offsets: &[u64], all_but, error: FoldError, message: &str| {
        assert_eq!(error.to_string(), message);
        let answer = sum_selections(values, None, rows, offsets, all_but);
        assert_eq!(answer, Err(error));
    };
    refused(
        &[],
        &[],
        false,
        FoldError::NoOffsets,
        "the offsets are empty: n selections have n + 1 offsets",
    );
    refused(
        &[0],
        &[1, 1],
        false,
        FoldError::OffsetsStart { first: 1 },
        "the offsets start at 1, not at 0",
    );
    refused(
        &[0, 1],
        &[0, 2, 1, 2],
        false,
        FoldError::OffsetsDescend { at: 2 },
        "the offset at position 2 is below the one before it",
    );
    refused(
        &[0, 1, 2, 3],
        &[0, 3],
        false,
        FoldError::OffsetsEnd { last: 3, rows: 4 },
        "the offsets end at 3, where 4 rows are listed",
    );
    refused(
        &[0, 6],
        &[0, 2],
        false,
        FoldError::RowOutOfRange {
            at: 1,
            row: 6,
            values: 6,
        },
        "the listed row at position 1 is 6, where the values have 6 rows",
    );
    refused(
        &[2, 2],
        &[0, 2],
        true,
        FoldError::RowsNotAscending { at: 1 },
        "the listed row at position 1 is not above the one before it, \
         as every row but a list needs",
    );

    // The position is among all the listed rows, not within its own list.
    let answer = sum_selections(values, None, &[0, 1, 5, 3], &[0, 2, 4], true);
    assert_eq!(answer, Err(FoldError::RowsNotAscending { at: 3 }));

    let twice = sum_selections(values, None, &[2, 2], &[0, 2], false).unwrap();
    assert_eq!(twice.sums, Sums::I64(vec![6]));
    let apart = sum_selections(values, None, &[4, 1], &[0, 1, 2], true).unwrap();
    assert_eq!(apart.sums, Sums::I64(vec![16, 19]));

    assert_eq!(
        sum_selections(values, Some(&[true, true]), &[], &[0], false),
        Err(FoldError::ValidityLength {
            validity: 2,
            values: 6
        })
    );
}
