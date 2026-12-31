//! The fold of a value column by group ids ([`fold_by_group`]): each group's
//! count of values and of nulls, its least and its greatest row, and its sum
//! ([`GroupFold`]), in one pass over the rows. [`FoldValues`] is the column
//! in its native type, on which the fold dispatches once, and [`Sums`] the
//! sums in theirs. A row is null where its validity is false or its value is
//! NaN; it counts as a null and nowhere else. `Totals` holds the rule of a
//! count, a null count and a sum, whatever the rows are grouped by; the sums
//! over row selections ([`sum_selections`]), in `selections.rs`, keep it too.

mod selections;

pub use selections::{SelectionSums, sum_selections};

use thiserror::Error;
use vortex_buffer::Buffer;

/// The least and the greatest row of a group with no value.
const NO_ROW: u64 = u64::MAX;

/// A column of values to fold, a value a row, in its native type.
#[derive(Clone, Copy, Debug)]
pub enum FoldValues<'a> {
    /// Booleans, `false` below `true`, with no sum.
    Bool(&'a [bool]),
    /// 16-bit integers, with no sum.
    I16(&'a [i16]),
    /// 32-bit integers, with no sum.
    I32(&'a [i32]),
    /// 64-bit integers, summed in 64 bits.
    I64(&'a [i64]),
    /// 128-bit integers, summed in 128 bits.
    I128(&'a [i128]),
    /// 32-bit floats, summed in 32 bits.
    F32(&'a [f32]),
    /// 64-bit floats, summed in 64 bits.
    F64(&'a [f64]),
}

/// The sums of a fold, one a group or a selection, in the type of its values.
#[derive(Clone, Debug, PartialEq)]
pub enum Sums {
    /// The values' type has no sum: booleans, 16-bit and 32-bit integers.
    None,
    /// The sums of 64-bit integers, wrapped where they overflow.
    I64(Vec<i64>),
    /// The sums of 128-bit integers, wrapped where they overflow.
    I128(Vec<i128>),
    /// The sums of 32-bit floats.
    F32(Vec<f32>),
    /// The sums of 64-bit floats.
    F64(Vec<f64>),
}

/// The partials of each group of a fold: parallel columns, a row a group. A
/// group with no value has a count and a sum of 0, and no least and no
/// greatest row.
#[derive(Clone, Debug, PartialEq)]
pub struct GroupFold {
    /// The rows of each group that hold a value.
    pub counts: Buffer<u64>,
    /// The rows of each group that are null.
    pub nulls: Buffer<u64>,
    /// The row of each group's least value, the first of equal ones;
    /// `u64::MAX` for a group with no value.
    pub least: Buffer<u64>,
    /// The row of each group's greatest value, the first of equal ones;
    /// `u64::MAX` for a group with no value.
    pub greatest: Buffer<u64>,
    /// The sum of each group's values. A float sum starts at `+0` and adds in
    /// row order in the values' own type, rounding at each addition.
    pub sums: Sums,
    /// Whether each group's exact sum does not fit its type, so that the
    /// integer in `sums` is wrapped. `false` for the floats and for a type
    /// with no sum.
    pub overflowed: Vec<bool>,
}

/// Why a fold by group or a sum over selections refuses its arguments.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum FoldError {
    /// The validity is not one entry a value.
    #[error("the validity has {validity} rows, the values {values}")]
    ValidityLength {
        /// The length of the validity.
        validity: usize,
        /// The number of values.
        values: usize,
    },
    /// The group ids are not one a value.
    #[error("the group ids have {group_ids} rows, the values {values}")]
    GroupIdsLength {
        /// The number of group ids.
        group_ids: usize,
        /// The number of values.
        values: usize,
    },
    /// A row's group id is not below the number of groups.
    #[error("row {row} has group id {id}, where there are {groups} groups")]
    GroupOutOfRange {
        /// The first such row.
        row: usize,
        /// Its group id.
        id: u64,
        /// The number of groups.
        groups: usize,
    },
    /// The memory for a row a group, or a selection, cannot be had.
    #[error("cannot hold the partials of {groups} groups")]
    TooManyGroups {
        /// The number of groups, or of selections.
        groups: usize,
    },
    /// There is no offset, not even the one that no selection has.
    #[error("the offsets are empty: n selections have n + 1 offsets")]
    NoOffsets,
    /// The first offset is not 0.
    #[error("the offsets start at {first}, not at 0")]
    OffsetsStart {
        /// The first offset.
        first: u64,
    },
    /// An offset is below the one before it.
    #[error("the offset at position {at} is below the one before it")]
    OffsetsDescend {
        /// The position of the first such offset.
        at: usize,
    },
    /// The last offset is not the number of listed rows.
    #[error("the offsets end at {last}, where {rows} rows are listed")]
    OffsetsEnd {
        /// The last offset.
        last: u64,
        /// The number of listed rows.
        rows: usize,
    },
    /// A listed row is not below the number of values.
    #[error("the listed row at position {at} is {row}, where the values have {values} rows")]
    RowOutOfRange {
        /// The position of the first such row among the listed rows.
        at: usize,
        /// The row.
        row: u64,
        /// The number of values.
        values: usize,
    },
    /// A list of the rows to leave out does not strictly ascend: a row in it
    /// is not above the one before it.
    #[error(
        "the listed row at position {at} is not above the one before it, \
         as every row but a list needs"
    )]
    RowsNotAscending {
        /// The position of the first such row among the listed rows.
        at: usize,
    },
}

/// Folds `values` by group: `group_ids` holds each row's group, below
/// `groups`, as [`group_ids`](super::group_ids) numbers them. A row is null
/// where `validity`, when given, is false or its value is NaN. Every group has
/// a row in the answer, those no row is in too. A refusal answers no partials.
pub fn fold_by_group(
    values: FoldValues<'_>,
    validity: Option<&[bool]>,
    group_ids: &[u64],
    groups: usize,
) -> Result<GroupFold, FoldError> {
    match values {
        FoldValues::Bool(values) => fold_typed(values, validity, group_ids, groups),
        FoldValues::I16(values) => fold_typed(values, validity, group_ids, groups),
        FoldValues::I32(values) => fold_typed(values, validity, group_ids, groups),
        FoldValues::I64(values) => fold_typed(values, validity, group_ids, groups),
        FoldValues::I128(values) => fold_typed(values, validity, group_ids, groups),
        FoldValues::F32(values) => fold_typed(values, validity, group_ids, groups),
        FoldValues::F64(values) => fold_typed(values, validity, group_ids, groups),
    }
}

/// [`fold_by_group`] over one value type.
fn fold_typed<V: FoldValue>(
    values: &[V],
    validity: Option<&[bool]>,
    group_ids: &[u64],
    groups: usize,
) -> Result<GroupFold, FoldError> {
    check_validity(validity, values.len())?;
    if group_ids.len() != values.len() {
        return Err(FoldError::GroupIdsLength {
            group_ids: group_ids.len(),
            values: values.len(),
        });
    }
    // Compared as ids: a `usize` is at most 64 bits on every target.
    if let Some(row) = group_ids.iter().position(|&id| id >= groups as u64) {
        return Err(FoldError::GroupOutOfRange {
            row,
            id: group_ids[row],
            groups,
        });
    }

    let mut partials = column(groups, (0..groups).map(|_| Partial::<V>::new()))?;
    for (row, (&value, &id)) in values.iter().zip(group_ids).enumerate() {
        // Every id is below `groups`, which is a `usize`.
        let partial = &mut partials[id as usize];
        if partial.totals.add(value, validity.is_none_or(|v| v[row])) {
            partial.compare(value, row as u64);
        }
    }

    Ok(GroupFold {
        counts: column(groups, partials.iter().map(|p| p.totals.count))?.into(),
        nulls: column(groups, partials.iter().map(|p| p.totals.nulls))?.into(),
        least: column(groups, partials.iter().map(|p| p.least.1))?.into(),
        greatest: column(groups, partials.iter().map(|p| p.greatest.1))?.into(),
        sums: V::sums(column(groups, partials.iter().map(|p| p.totals.sum))?),
        overflowed: column(groups, partials.iter().map(|p| p.totals.overflowed()))?,
    })
}

/// Refuses a validity that is not one entry for each of `values` values.
fn check_validity(validity: Option<&[bool]>, values: usize) -> Result<(), FoldError> {
    match validity {
        Some(v) if v.len() != values => Err(FoldError::ValidityLength {
            validity: v.len(),
            values,
        }),
        _ => Ok(()),
    }
}

/// A column of one row for each of `groups` groups, an error where the
/// memory for it cannot be had.
fn column<T>(groups: usize, rows: impl Iterator<Item = T>) -> Result<Vec<T>, FoldError> {
    let mut column = Vec::new();
    column
        .try_reserve_exact(groups)
        .map_err(|_| FoldError::TooManyGroups { groups })?;
    column.extend(rows);
    Ok(column)
}

/// A type of values the kernels fold.
trait FoldValue: Copy + Default + PartialOrd {
    /// The type its values are summed in, `()` for no sum. Its default is
    /// the sum of no value.
    type Sum: Copy + Default;

    /// Whether the value is a NaN, which counts as a null.
    fn is_nan(self) -> bool {
        false
    }

    /// `sum` with the value added, and what the addition carries out of the
    /// type: 1 past its greatest value, -1 past its least, else 0.
    fn add_to(self, sum: Self::Sum) -> (Self::Sum, i64);

    /// A column of sums as the public type.
    fn sums(sums: Vec<Self::Sum>) -> Sums;
}

/// A type of values whose sums are exact, up to their carry, so a value can
/// be taken back out of one.
trait ExactValue: FoldValue {
    /// `sum` with the value taken out, and what the subtraction carries out
    /// of the type, as [`FoldValue::add_to`] counts it.
    fn take_from(self, sum: Self::Sum) -> (Self::Sum, i64);
}

/// [`FoldValue`] and [`ExactValue`] for a type with no sum.
macro_rules! unsummed_value {
    ($type:ty) => {
        impl FoldValue for $type {
            type Sum = ();

            fn add_to(self, (): ()) -> ((), i64) {
                ((), 0)
            }

            fn sums(_: Vec<()>) -> Sums {
                Sums::None
            }
        }

        impl ExactValue for $type {
            fn take_from(self, (): ()) -> ((), i64) {
                ((), 0)
            }
        }
    };
}

/// [`FoldValue`] and [`ExactValue`] for an integer summed in its own type,
/// wrapping.
macro_rules! integer_value {
    ($type:ty, $sums:path) => {
        impl FoldValue for $type {
            type Sum = $type;

            fn add_to(self, sum: $type) -> ($type, i64) {
                let (sum, wrapped) = sum.overflowing_add(self);
                let carry = match (wrapped, self > 0) {
                    (false, _) => 0,
                    (true, true) => 1,
                    (true, false) => -1,
                };
                (sum, carry)
            }

            fn sums(sums: Vec<$type>) -> Sums {
                $sums(sums)
            }
        }

        impl ExactValue for $type {
            fn take_from(self, sum: $type) -> ($type, i64) {
                let (sum, wrapped) = sum.overflowing_sub(self);
                let carry = match (wrapped, self < 0) {
                    (false, _) => 0,
                    (true, true) => 1,
                    (true, false) => -1,
                };
                (sum, carry)
            }
        }
    };
}

/// [`FoldValue`] for a float summed in its own type.
macro_rules! float_value {
    ($type:ty, $sums:path) => {
        impl FoldValue for $type {
            type Sum = $type;

            fn is_nan(self) -> bool {
                self.is_nan()
            }

            fn add_to(self, sum: $type) -> ($type, i64) {
                (sum + self, 0)
            }

            fn sums(sums: Vec<$type>) -> Sums {
                $sums(sums)
            }
        }
    };
}

unsummed_value!(bool);
unsummed_value!(i16);
unsummed_value!(i32);
integer_value!(i64, Sums::I64);
integer_value!(i128, Sums::I128);
float_value!(f32, Sums::F32);
float_value!(f64, Sums::F64);

/// The count, the null count and the sum of the rows added so far.
#[derive(Clone, Copy, Default)]
struct Totals<V: FoldValue> {
    /// The rows that hold a value.
    count: u64,
    /// The rows that are null.
    nulls: u64,
    /// The sum of the values, wrapped.
    sum: V::Sum,
    /// How many times the type's whole range `sum` is short of the exact
    /// sum, which fits the type only at 0.
    carry: i64,
}

impl<V: FoldValue> Totals<V> {
    /// Adds a row, null where it is not `valid` or its value is NaN, and
    /// says whether it holds a value.
    #[inline]
    fn add(&mut self, value: V, valid: bool) -> bool {
        if !valid || value.is_nan() {
            self.nulls += 1;
            return false;
        }
        self.count += 1;
        let (sum, carry) = value.add_to(self.sum);
        self.sum = sum;
        self.carry += carry;
        true
    }

    /// Whether the exact sum does not fit the type.
    fn overflowed(&self) -> bool {
        self.carry != 0
    }
}

impl<V: ExactValue> Totals<V> {
    /// Takes back a row that [`add`](Self::add) added, of the same value and
    /// `valid`.
    #[inline]
    fn remove(&mut self, value: V, valid: bool) {
        if !valid || value.is_nan() {
            self.nulls -= 1;
            return;
        }
        self.count -= 1;
        let (sum, carry) = value.take_from(self.sum);
        self.sum = sum;
        self.carry += carry;
    }
}

/// What [`fold_by_group`] keeps of a group while it reads the rows.
struct Partial<V: FoldValue> {
    totals: Totals<V>,
    /// The least value so far and its row, [`NO_ROW`] before the first.
    least: (V, u64),
    /// The greatest value so far and its row, [`NO_ROW`] before the first.
    greatest: (V, u64),
}

impl<V: FoldValue> Partial<V> {
    /// A group before its first row.
    fn new() -> Self {
        Self {
            totals: Totals::default(),
            least: (V::default(), NO_ROW),
            greatest: (V::default(), NO_ROW),
        }
    }

    /// Compares the value of a row that is not null with the least and the
    /// greatest so far, an equal one leaving the earlier row in place.
    #[inline]
    fn compare(&mut self, value: V, row: u64) {
        if self.least.1 == NO_ROW || value < self.least.0 {
            self.least = (value, row);
        }
        if self.greatest.1 == NO_ROW || value > self.greatest.0 {
            self.greatest = (value, row);
        }
    }
}

#[cfg(test)]
mod tests;
