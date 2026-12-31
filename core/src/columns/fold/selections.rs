//! The sums of a value column over row selections ([`sum_selections`]): each
//! selection's count of values and of nulls, and its sum
//! ([`SelectionSums`]). A selection is a list of rows, or every row but a
//! list. Selections may overlap, where the groups of a fold
//! ([`fold_by_group`](super::fold_by_group)) do not.

use std::iter;

use vortex_buffer::Buffer;

use super::{ExactValue, FoldError, FoldValue, FoldValues, Sums, Totals, check_validity, column};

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
/// list is taken back out of; a float selection costs the rows it keeps, as
/// a rounded sum cannot be taken back.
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
        FoldValues::F32(values) => sum_rounded(Rows { values, validity }, lists),
        FoldValues::F64(values) => sum_rounded(Rows { values, validity }, lists),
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
/// added in row order, the gaps between the listed rows one after another.
fn sum_rounded<V: FoldValue>(
    column: Rows<'_, V>,
    lists: Lists<'_>,
) -> Result<SelectionSums, FoldError> {
    let mut answer = Answer::checked(&column, &lists)?;
    if !lists.all_but {
        answer.sum_listed(&column, &lists);
        return Ok(answer.finish());
    }
    for (at, list) in lists.iter().enumerate() {
        let mut totals = Totals::default();
        let mut gap = 0;
        for &row in list {
            let row = row as usize;
            column.add_all(&mut totals, gap..row);
            gap = row + 1;
        }
        column.add_all(&mut totals, gap..column.values.len());
        answer.set(at, totals);
    }
    Ok(answer.finish())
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

    /// Adds `rows` to `totals`, in their order.
    #[inline]
    fn add_all(&self, totals: &mut Totals<V>, rows: impl Iterator<Item = usize>) {
        for row in rows {
            totals.add(self.values[row], self.valid(row));
        }
    }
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
