//! The sums of a value column over row selections ([`sum_selections`]): each
//! selection's count of values and of nulls, and its sum
//! ([`SelectionSums`]). A selection is a list of rows, or every row but a
//! list. Selections may overlap, where the groups of a fold
//! ([`fold_by_group`](super::fold_by_group)) do not.

use std::ops::Range;
use std::{array, iter};

use vortex_buffer::Buffer;

use super::{ExactValue, FoldError, FoldValue, FoldValues, Sums, Totals, check_validity, column};

/// The rows that [`sum_side_by_side`] takes at a time.
const PIECE_ROWS: usize = 1024;

/// The partials of each selection of a column of values: parallel columns, a
/// row a selection. A selection with no value has a count and a sum of 0.
#[derive(Clone, Debug, PartialEq)]
pub struct SelectionSums {
    /// The rows of each selection that hold a value.
    pub counts: Buffer<u64>,
    /// The rows of each selection that are null.
    pub nulls: Buffer<u64>,
    /// The sum of each selection's values. A float sum starts at `+0` and
    /// adds in the order the rows are listed, or in row order over every row
    /// but a list, in the values' own type, rounding at each addition.
    pub sums: Sums,
    /// Whether each selection's exact sum does not fit its type, so that the
    /// integer in `sums` is wrapped. `false` for the floats and for a type
    /// with no sum.
    pub overflowed: Vec<bool>,
}

/// Sums `values` over row selections. Selection `i` lists
/// `rows[offsets[i]..offsets[i + 1]]`, so `n` selections have `n + 1`
/// offsets, from 0 to the number of listed rows. It is those rows, in any
/// order, each added as often as it is listed; or, with `all_but`, every row
/// of `values` but those, which then strictly ascend within the list (each is
/// above the one before it, so none is listed twice). A row is null where
/// `validity`, when given, is false or its value is NaN. A refusal answers no
/// partials.
///
/// A selection costs its listed rows. With `all_but` that holds for the
/// integers and the booleans after one pass over `values`, whose totals each
/// list is taken back out of. A rounded sum cannot be taken back, so a float
/// selection also adds the rows it keeps. It does so side by side with others
/// where that takes less time, and one pass over `values` then serves up to
/// 32 selections of `f32`, or 16 of `f64`.
pub fn sum_selections(
    values: FoldValues<'_>,
    validity: Option<&[bool]>,
    rows: &[u64],
    offsets: &[u64],
    all_but: bool,
) -> Result<SelectionSums, FoldError> {
    let lists = Lists {
        rows,
        offsets,
        all_but,
    };
    match values {
        FoldValues::Bool(values) => sum_exact(Rows { values, validity }, lists),
        FoldValues::I16(values) => sum_exact(Rows { values, validity }, lists),
        FoldValues::I32(values) => sum_exact(Rows { values, validity }, lists),
        FoldValues::I64(values) => sum_exact(Rows { values, validity }, lists),
        FoldValues::I128(values) => sum_exact(Rows { values, validity }, lists),
        // 128 bytes of sums fill half of the 16 registers of 16 bytes that
        // x86-64 has at least, and leave half for the values.
        FoldValues::F32(values) => sum_rounded::<_, 32>(Rows { values, validity }, lists),
        FoldValues::F64(values) => sum_rounded::<_, 16>(Rows { values, validity }, lists),
    }
}

/// [`sum_selections`] over a type whose sums are exact: every row but a list
/// is the whole column with the list taken back out.
fn sum_exact<V: ExactValue>(
    column: Rows<'_, V>,
    lists: Lists<'_>,
) -> Result<SelectionSums, FoldError> {
    let mut answer = Answer::checked(&column, &lists)?;
    if !lists.all_but {
        answer.sum_listed(&column, &lists);
        return Ok(answer.finish());
    }
    let mut whole = Totals::default();
    column.add_all(&mut whole, 0..column.values.len());
    for (at, list) in lists.iter().enumerate() {
        let mut totals = whole;
        for &row in list {
            let row = row as usize;
            totals.remove(column.values[row], column.valid(row));
        }
        answer.set(at, totals);
    }
    Ok(answer.finish())
}

/// [`sum_selections`] over a type whose sums round: every row but a list is
/// added in row order, up to `LANES` selections side by side.
fn sum_rounded<V: FoldValue<Sum = V>, const LANES: usize>(
    column: Rows<'_, V>,
    lists: Lists<'_>,
) -> Result<SelectionSums, FoldError> {
    let mut answer = Answer::checked(&column, &lists)?;
    if !lists.all_but {
        answer.sum_listed(&column, &lists);
        return Ok(answer.finish());
    }
    let rows = column.values.len();
    let selections = lists.offsets.len() - 1;
    let mut rest = lists.iter();
    // The nulls of the whole column, counted once sums go side by side.
    let mut column_nulls = None;
    for first in (0..selections).step_by(LANES) {
        let block = first..selections.min(first + LANES);
        let listed = lists.offsets[block.end] - lists.offsets[block.start];
        if !side_by_side_pays(block.len(), rows, listed) {
            for (at, list) in block.zip(&mut rest) {
                answer.set(at, column.sum_all_but(list));
            }
            continue;
        }
        let column_nulls = *column_nulls.get_or_insert_with(|| column.nulls(0..rows));
        let block_lists: [&[u64]; LANES] = array::from_fn(|_| rest.next().unwrap_or_default());
        let sums = sum_side_by_side(&column, column_nulls > 0, block_lists);
        for (at, (list, sum)) in block.zip(iter::zip(block_lists, sums)) {
            let nulls = match column_nulls {
                0 => 0,
                _ => column_nulls - column.nulls(list.iter().map(|&row| row as usize)),
            };
            let totals = Totals {
                count: (rows - list.len()) as u64 - nulls,
                nulls,
                sum,
                carry: 0,
            };
            answer.set(at, totals);
        }
    }
    Ok(answer.finish())
}

/// Whether `selections` of `rows` rows each but a list, of `listed` rows in
/// all, take less time side by side than one after another.
///
/// One after another they take an addition for each row that one keeps. Side
/// by side they take the time of about 100 additions to begin, of 3 for each
/// row, and of 4 more for a row that a list holds.
fn side_by_side_pays(selections: usize, rows: usize, listed: u64) -> bool {
    let rows = rows as u64;
    let kept = selections as u64 * rows - listed;
    kept > 100 + 3 * rows + 4 * listed.min(rows)
}

/// The sums of every row of `column` but those in each of `LANES` lists. Each
/// row is added to every sum before the next row is, so each sum adds its
/// rows in row order. Where a list holds the row, its sum adds a zero, and
/// where the column has `nulls`, every sum adds a zero for each. A zero leaves
/// a sum as it is, to the bit: one that starts at `+0` is never `-0`.
fn sum_side_by_side<V: FoldValue<Sum = V>, const LANES: usize>(
    column: &Rows<'_, V>,
    nulls: bool,
    mut lists: [&[u64]; LANES],
) -> [V; LANES] {
    const { assert!(LANES <= u32::BITS as usize, "a bit a list") };
    let mut sums = [V::default(); LANES];
    for (piece, values) in column.values.chunks(PIECE_ROWS).enumerate() {
        let start = piece * PIECE_ROWS;
        let end = start + values.len();
        // Which lists hold each row of the piece, a bit a list.
        let mut left_out = [0u32; PIECE_ROWS];
        for (lane, list) in lists.iter_mut().enumerate() {
            while let Some((&row, rest)) = list.split_first()
                && row < end as u64
            {
                left_out[row as usize - start] |= 1 << lane;
                *list = rest;
            }
        }
        let zeroed;
        let values = if nulls {
            zeroed = column.zeroed(start..end);
            &zeroed[..values.len()]
        } else {
            values
        };
        let mut next = 0;
        for (at, &out) in left_out[..values.len()].iter().enumerate() {
            if out != 0 {
                add_to_all(&mut sums, &values[next..at]);
                add_to_all_but(&mut sums, values[at], out);
                next = at + 1;
            }
        }
        add_to_all(&mut sums, &values[next..]);
    }
    sums
}

/// Adds `values` to each of `sums`, in their order.
#[inline]
fn add_to_all<V: FoldValue<Sum = V>, const LANES: usize>(sums: &mut [V; LANES], values: &[V]) {
    // A copy of its own, which stays in registers.
    let mut lanes = *sums;
    for value in values {
        for sum in &mut lanes {
            *sum = value.add_to(*sum).0;
        }
    }
    *sums = lanes;
}

/// Adds `value` to each of `sums`, a zero to those with their bit set in
/// `out`.
#[inline]
fn add_to_all_but<V: FoldValue<Sum = V>, const LANES: usize>(
    sums: &mut [V; LANES],
    value: V,
    out: u32,
) {
    for (lane, sum) in sums.iter_mut().enumerate() {
        let value = if out >> lane & 1 == 1 {
            V::default()
        } else {
            value
        };
        *sum = value.add_to(*sum).0;
    }
}

/// A column of values with its validity.
struct Rows<'a, V> {
    values: &'a [V],
    validity: Option<&'a [bool]>,
}

impl<V: FoldValue> Rows<'_, V> {
    /// Whether a row is valid.
    #[inline]
    fn valid(&self, row: usize) -> bool {
        self.validity.is_none_or(|v| v[row])
    }

    /// How many of `rows` are null.
    fn nulls(&self, rows: impl Iterator<Item = usize>) -> u64 {
        rows.filter(|&row| is_null(self.values[row], self.valid(row)))
            .count() as u64
    }

    /// The values of `rows`, at most [`PIECE_ROWS`] of them, with a zero for
    /// each null.
    fn zeroed(&self, rows: Range<usize>) -> [V; PIECE_ROWS] {
        let given = |value: V, valid| {
            if is_null(value, valid) {
                V::default()
            } else {
                value
            }
        };
        let mut zeroed = [V::default(); PIECE_ROWS];
        let values = iter::zip(&mut zeroed, &self.values[rows.clone()]);
        match self.validity {
            None => values.for_each(|(zeroed, &value)| *zeroed = given(value, true)),
            Some(validity) => iter::zip(values, &validity[rows])
                .for_each(|((zeroed, &value), &valid)| *zeroed = given(value, valid)),
        }
        zeroed
    }

    /// The totals of every row but those of `list`, which ascends: the gaps
    /// between them, one after another.
    fn sum_all_but(&self, list: &[u64]) -> Totals<V> {
        let mut totals = Totals::default();
        let mut gap = 0;
        for &row in list {
            let row = row as usize;
            self.add_all(&mut totals, gap..row);
            gap = row + 1;
        }
        self.add_all(&mut totals, gap..self.values.len());
        totals
    }

    /// Adds `rows` to `totals`, in their order.
    #[inline]
    fn add_all(&self, totals: &mut Totals<V>, rows: impl Iterator<Item = usize>) {
        for row in rows {
            totals.add(self.values[row], self.valid(row));
        }
    }
}

/// Whether a row is null: one that is not `valid`, or a NaN. It takes no
/// branch, so a loop over rows can ask it of several at once.
#[inline]
fn is_null<V: FoldValue>(value: V, valid: bool) -> bool {
    !valid | value.is_nan()
}

/// The lists of rows the selections are given by, one after another in
/// `rows` and cut by `offsets`.
struct Lists<'a> {
    rows: &'a [u64],
    offsets: &'a [u64],
    /// Whether a selection is every row but its list.
    all_but: bool,
}

impl<'a> Lists<'a> {
    /// Refuses offsets that do not cut `rows` into lists, a row that is not
    /// below `values`, and, where a selection is every row but its list, a
    /// list that does not strictly ascend. Past it every offset and every row
    /// fits a `usize`.
    fn check(&self, values: usize) -> Result<(), FoldError> {
        let (Some(&first), Some(&last)) = (self.offsets.first(), self.offsets.last()) else {
            return Err(FoldError::NoOffsets);
        };
        if first != 0 {
            return Err(FoldError::OffsetsStart { first });
        }
        if let Some(before) = self.offsets.windows(2).position(|pair| pair[1] < pair[0]) {
            return Err(FoldError::OffsetsDescend { at: before + 1 });
        }
        // Compared as offsets and rows: a `usize` is at most 64 bits on every
        // target.
        if last != self.rows.len() as u64 {
            return Err(FoldError::OffsetsEnd {
                last,
                rows: self.rows.len(),
            });
        }
        if let Some(at) = self.rows.iter().position(|&row| row >= values as u64) {
            return Err(FoldError::RowOutOfRange {
                at,
                row: self.rows[at],
                values,
            });
        }
        if self.all_but {
            for (list, &start) in self.iter().zip(self.offsets) {
                if let Some(before) = list.windows(2).position(|pair| pair[1] <= pair[0]) {
                    return Err(FoldError::RowsNotAscending {
                        at: start as usize + before + 1,
                    });
                }
            }
        }
        Ok(())
    }

    /// Each selection's list, of offsets that are checked.
    fn iter(&self) -> impl Iterator<Item = &'a [u64]> {
        let rows = self.rows;
        self.offsets
            .windows(2)
            .map(move |pair| &rows[pair[0] as usize..pair[1] as usize])
    }
}

/// The columns of a [`SelectionSums`] while the selections are summed.
struct Answer<V: FoldValue> {
    counts: Vec<u64>,
    nulls: Vec<u64>,
    sums: Vec<V::Sum>,
    overflowed: Vec<bool>,
}

impl<V: FoldValue> Answer<V> {
    /// A row for each selection of `lists`, each with no value yet, once the
    /// arguments are checked.
    fn checked(given: &Rows<'_, V>, lists: &Lists<'_>) -> Result<Self, FoldError> {
        let values = given.values.len();
        check_validity(given.validity, values)?;
        lists.check(values)?;
        let selections = lists.offsets.len() - 1;
        Ok(Self {
            counts: column(selections, iter::repeat_n(0, selections))?,
            nulls: column(selections, iter::repeat_n(0, selections))?,
            sums: column(selections, iter::repeat_n(V::Sum::default(), selections))?,
            overflowed: column(selections, iter::repeat_n(false, selections))?,
        })
    }

    /// Sums each selection as the rows it lists, in their order.
    fn sum_listed(&mut self, column: &Rows<'_, V>, lists: &Lists<'_>) {
        for (at, list) in lists.iter().enumerate() {
            let mut totals = Totals::default();
            column.add_all(&mut totals, list.iter().map(|&row| row as usize));
            self.set(at, totals);
        }
    }

    /// Sets the row of the selection `at`.
    fn set(&mut self, at: usize, totals: Totals<V>) {
        self.counts[at] = totals.count;
        self.nulls[at] = totals.nulls;
        self.sums[at] = totals.sum;
        self.overflowed[at] = totals.overflowed();
    }

    /// The columns as the public type.
    fn finish(self) -> SelectionSums {
        SelectionSums {
            counts: self.counts.into(),
            nulls: self.nulls.into(),
            sums: V::sums(self.sums),
            overflowed: self.overflowed,
        }
    }
}

#[cfg(test)]
mod tests;
