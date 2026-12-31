use std::fmt::Debug;

use super::*;

/// The fold of `values`, none null by validity, as one group.
fn fold_all(values: FoldValues<'_>, rows: usize) -> GroupFold {
    fold_by_group(values, None, &vec![0; rows], 1).unwrap()
}

/// The fold of 64-bit floats as one group, with its sum.
fn fold_f64(values: &[f64]) -> (GroupFold, f64) {
    let fold = fold_all(FoldValues::F64(values), values.len());
    let Sums::F64(sums) = &fold.sums else {
        panic!("not the sums of 64-bit floats: {:?}", fold.sums);
    };
    let sum = sums[0];
    (fold, sum)
}

/// A generator of numbers below 2^31, the same on every run. The tests of
/// the selections use it too.
pub(super) fn seeded() -> impl FnMut() -> u64 {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    move || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        state >> 33
    }
}

/// The rows of a seeded column.
pub(super) const ROWS: usize = 1000;
const GROUPS: usize = 19;

/// Folds `values`, read as `typed`, into 19 groups of which 5 and 18 have no
/// row, every fifth row null by validity, and checks every column but the
/// sums against a walk of each group's rows. Answers the fold's sums and
/// flags, and each group's values that are not null, in row order.
fn check_fold<V: Copy + PartialOrd + Debug>(
    values: &[V],
    typed: FoldValues<'_>,
) -> (Sums, Vec<bool>, Vec<Vec<V>>) {
    let mut next = seeded();
    let ids: Vec<u64> = (0..ROWS)
        .map(|_| next() % 17)
        .map(|id| if id < 5 { id } else { id + 1 })
        .collect();
    let validity: Vec<bool> = (0..ROWS).map(|row| row % 5 != 0).collect();
    let fold = fold_by_group(typed, Some(&validity), &ids, GROUPS).unwrap();

    let mut kept = Vec::new();
    for group in 0..GROUPS {
        let all: Vec<usize> = (0..ROWS).filter(|&r| ids[r] == group as u64).collect();
        assert_eq!(all.is_empty(), group == 5 || group == 18);
        let rows: Vec<usize> = all
            .iter()
            .copied()
            // A NaN alone does not compare with itself.
            .filter(|&r| validity[r] && values[r].partial_cmp(&values[r]).is_some())
            .collect();
        let least = rows
            .iter()
            .copied()
            .reduce(|best, r| if values[r] < values[best] { r } else { best });
        let greatest = rows
            .iter()
            .copied()
            .reduce(|best, r| if values[r] > values[best] { r } else { best });
        let row = |r: Option<usize>| r.map_or(u64::MAX, |r| r as u64);
        assert_eq!(fold.counts[group], rows.len() as u64, "count of {group}");
        let nulls = (all.len() - rows.len()) as u64;
        assert_eq!(fold.nulls[group], nulls, "nulls of {group}");
        assert_eq!(fold.least[group], row(least), "least of {group}");
        assert_eq!(fold.greatest[group], row(greatest), "greatest of {group}");
        kept.push(rows.iter().map(|&r| values[r]).collect());
    }
    assert_eq!(fold.counts.len(), GROUPS);
    assert_eq!(fold.nulls.len(), GROUPS);
    assert_eq!(fold.least.len(), GROUPS);
    assert_eq!(fold.greatest.len(), GROUPS);
    assert_eq!(fold.overflowed.len(), GROUPS);
    (fold.sums, fold.overflowed, kept)
}

/// Each value type's fold equals a walk of each group's rows in row order,
/// its float sums to the bit.
#[test]
fn each_type_folds_as_its_rows_one_at_a_time() {
    let mut next = seeded();
    let none = vec![false; GROUPS];

    let values: Vec<bool> = (0..ROWS).map(|_| next() % 2 == 1).collect();
    let (sums, overflowed, _) = check_fold(&values, FoldValues::Bool(&values));
    assert_eq!((sums, overflowed), (Sums::None, none.clone()));

    // Few enough values that a group holds one more than once.
    let values: Vec<i16> = (0..ROWS).map(|_| (next() % 40) as i16 - 20).collect();
    let (sums, overflowed, _) = check_fold(&values, FoldValues::I16(&values));
    assert_eq!((sums, overflowed), (Sums::None, none.clone()));

    let values: Vec<i32> = (0..ROWS).map(|_| next() as i32 - (1 << 30)).collect();
    let (sums, overflowed, _) = check_fold(&values, FoldValues::I32(&values));
    assert_eq!((sums, overflowed), (Sums::None, none.clone()));

    // Over the whole range of 64 bits, so some totals do not fit.
    let values: Vec<i64> = (0..ROWS)
        .map(|_| ((next() << 33) ^ (next() << 10)) as i64)
        .collect();
    let (sums, overflowed, kept) = check_fold(&values, FoldValues::I64(&values));
    let totals: Vec<i128> = kept
        .iter()
        .map(|rows| rows.iter().map(|&v| i128::from(v)).sum())
        .collect();
    assert_eq!(sums, Sums::I64(totals.iter().map(|&t| t as i64).collect()));
    let past: Vec<bool> = totals.iter().map(|&t| i64::try_from(t).is_err()).collect();
    assert!(past.contains(&true) && past.contains(&false));
    assert_eq!(overflowed, past);

    let values: Vec<i128> = (0..ROWS)
        .map(|_| {
            let wide = (i128::from(next()) << 69) | (i128::from(next()) << 30);
            if next().is_multiple_of(2) {
                wide
            } else {
                -wide
            }
        })
        .collect();
    let (sums, overflowed, kept) = check_fold(&values, FoldValues::I128(&values));
    let totals = kept.iter().map(|rows| rows.iter().sum()).collect();
    assert_eq!((sums, overflowed), (Sums::I128(totals), none.clone()));

    // Magnitudes from 1e-8 to 1e16 of either sign, every seventh row NaN.
    let values: Vec<f64> = (0..ROWS)
        .map(|row| {
            let digits = 1.0 + (next() % 9_000_000) as f64 / 1e6;
            let size = digits * 10f64.powi((next() % 24) as i32 - 8);
            let signed = if next().is_multiple_of(2) {
                size
            } else {
                -size
            };
            if row % 7 == 0 { f64::NAN } else { signed }
        })
        .collect();
    let (sums, overflowed, kept) = check_fold(&values, FoldValues::F64(&values));
    let Sums::F64(sums) = sums else {
        panic!("not the sums of 64-bit floats: {sums:?}");
    };
    assert_eq!(sums.len(), GROUPS);
    for (group, rows) in kept.iter().enumerate() {
        let total = rows.iter().fold(0f64, |total, v| total + v);
        assert_eq!(sums[group].to_bits(), total.to_bits(), "sum of {group}");
    }
    assert_eq!(overflowed, none);

    let values: Vec<f32> = values.iter().map(|&v| v as f32).collect();
    let (sums, overflowed, kept) = check_fold(&values, FoldValues::F32(&values));
    let Sums::F32(sums) = sums else {
        panic!("not the sums of 32-bit floats: {sums:?}");
    };
    assert_eq!(sums.len(), GROUPS);
    for (group, rows) in kept.iter().enumerate() {
        let total = rows.iter().fold(0f32, |total, v| total + v);
        assert_eq!(sums[group].to_bits(), total.to_bits(), "sum of {group}");
    }
    assert_eq!(overflowed, none);
}

/// A float sum adds in row order in its own width, rounding each time.
#[test]
fn a_float_sum_rounds_at_each_addition_in_row_order() {
    assert_eq!(fold_f64(&[1e16, 1.0, -1e16]).1, 0.0);
    assert_eq!(fold_f64(&[1e16, -1e16, 1.0]).1, 1.0);
    // Added in 64 bits it is 1.
    let fold = fold_all(FoldValues::F32(&[16777216.0, 1.0, -16777216.0]), 3);
    assert_eq!(fold.sums, Sums::F32(vec![0.0]));
}

/// A NaN counts as a null and nowhere else; a signed zero and an infinity
/// are values, and a null row's value is not read.
#[test]
fn a_nan_is_a_null_and_a_signed_zero_is_a_value() {
    let (fold, sum) = fold_f64(&[2.5, f64::NAN, 1.0]);
    assert_eq!((fold.counts[0], fold.nulls[0], sum), (2, 1, 3.5));
    assert_eq!((fold.least[0], fold.greatest[0]), (2, 0));

    let (fold, sum) = fold_f64(&[-0.0]);
    assert_eq!(fold.counts[0], 1);
    assert_eq!(sum.to_bits(), 0.0f64.to_bits());

    let (fold, _) = fold_f64(&[-0.0, 0.0]);
    assert_eq!((fold.least[0], fold.greatest[0]), (0, 0));

    let (fold, sum) = fold_f64(&[f64::INFINITY, f64::NEG_INFINITY]);
    assert_eq!((fold.counts[0], fold.nulls[0]), (2, 0));
    assert!(sum.is_nan());

    let fold = fold_by_group(FoldValues::I64(&[0, 5]), Some(&[false, true]), &[0, 0], 1).unwrap();
    assert_eq!(fold.least[0], 1);
}

/// An integer sum wraps, and is flagged by whether its exact total fits,
/// whatever its partial sums do.
#[test]
fn a_sum_is_flagged_only_where_the_exact_total_does_not_fit() {
    let cases: [(&[i64], i64, bool); 4] = [
        (&[i64::MAX, 1, -1], i64::MAX, false),
        (&[i64::MAX, 1], i64::MIN, true),
        (&[i64::MIN, -1], i64::MAX, true),
        (&[i64::MAX; 4], -4, true),
    ];
    for (values, sum, overflowed) in cases {
        let fold = fold_all(FoldValues::I64(values), values.len());
        assert_eq!(fold.sums, Sums::I64(vec![sum]), "{values:?}");
        assert_eq!(fold.overflowed, [overflowed], "{values:?}");
    }
    let cases: [(&[i128], i128, bool); 3] = [
        (&[i128::MAX, 1, -1], i128::MAX, false),
        (&[i128::MAX, 1], i128::MIN, true),
        (&[i128::MIN, -1], i128::MAX, true),
    ];
    for (values, sum, overflowed) in cases {
        let fold = fold_all(FoldValues::I128(values), values.len());
        assert_eq!(fold.sums, Sums::I128(vec![sum]), "{values:?}");
        assert_eq!(fold.overflowed, [overflowed], "{values:?}");
    }
}

/// Of equal values the first row is the least and the greatest.
#[test]
fn equal_values_give_their_first_row() {
    let fold = fold_all(FoldValues::I64(&[3, 1, 3, 1]), 4);
    assert_eq!((fold.least[0], fold.greatest[0]), (1, 0));
    let fold = fold_all(FoldValues::Bool(&[true, false, true, false]), 4);
    assert_eq!((fold.least[0], fold.greatest[0]), (1, 0));
    assert_eq!(fold.sums, Sums::None);
    assert_eq!(fold.overflowed, [false]);
}

/// A group with no row counts nothing, sums to 0 and has no least and no
/// greatest row; no group gives empty columns.
#[test]
fn a_group_with_no_row_and_no_group() {
    let fold = fold_by_group(FoldValues::I64(&[]), None, &[], 2).unwrap();
    assert_eq!(fold.counts.as_slice(), &[0, 0]);
    assert_eq!(fold.nulls.as_slice(), &[0, 0]);
    assert_eq!(fold.sums, Sums::I64(vec![0, 0]));
    assert_eq!(fold.least.as_slice(), &[u64::MAX; 2]);
    assert_eq!(fold.greatest.as_slice(), &[u64::MAX; 2]);
    assert_eq!(fold.overflowed, [false, false]);

    let fold = fold_by_group(FoldValues::I64(&[]), None, &[], 0).unwrap();
    assert!(fold.counts.is_empty() && fold.nulls.is_empty());
    assert!(fold.least.is_empty() && fold.greatest.is_empty());
    assert_eq!(fold.sums, Sums::I64(vec![]));
    assert!(fold.overflowed.is_empty());
}

/// More groups than memory holds are an error, not an abort.
#[test]
fn more_groups_than_memory_is_an_error() {
    assert_eq!(
        fold_by_group(FoldValues::I64(&[]), None, &[], usize::MAX),
        Err(FoldError::TooManyGroups { groups: usize::MAX })
    );
    assert_eq!(
        FoldError::TooManyGroups { groups: 9 }.to_string(),
        "cannot hold the partials of 9 groups"
    );
}

/// A validity or group ids of another length than the values, and a group id
/// past the groups, are errors that say where.
#[test]
fn a_fold_refuses_uneven_columns_and_an_unknown_group() {
    let values = FoldValues::I64(&[1, 2, 3]);
    let refused = |validity, group_ids: &[u64], error: FoldError, message: &str| {
        assert_eq!(error.to_string(), message);
        assert_eq!(fold_by_group(values, validity, group_ids, 3), Err(error));
    };
    refused(
        Some(&[true, true][..]),
        &[0, 1, 2],
        FoldError::ValidityLength {
            validity: 2,
            values: 3,
        },
        "the validity has 2 rows, the values 3",
    );
    refused(
        None,
        &[0, 1],
        FoldError::GroupIdsLength {
            group_ids: 2,
            values: 3,
        },
        "the group ids have 2 rows, the values 3",
    );
    refused(
        None,
        &[0, 3, 1],
        FoldError::GroupOutOfRange {
            row: 1,
            id: 3,
            groups: 3,
        },
        "row 1 has group id 3, where there are 3 groups",
    );
}
