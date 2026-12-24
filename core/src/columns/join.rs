//! The equi-join of two [`TermCode`] key columns: its pair count
//! ([`join_count`]), its row pairs ([`equi_join_indices`]), refused past a cap
//! before either output is allocated, and its build side ([`CodeGroups`]),
//! which joins a left column slice by slice and can gather the joined
//! columns. Two ascending columns take one merge pass over their equal-code
//! runs; otherwise the right rows are grouped by code, under a table over a
//! span of codes when one fits ([`dense_table_fits`]) or a hash map of
//! distinct codes, and the left column probes them in order. The codes are
//! the right column's own, unless the left column is much smaller and the
//! right one costly to group ([`CodeGroups::for_join`]): then they are the
//! left column's, and the right rows no left row can match are dropped.
//! Pairs come out in nested-loop order whichever path runs.

use std::ops::Range;

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_buffer::Buffer;

use super::dense_table_fits;
use crate::store::schema::TermCode;

/// The smallest and the largest code in `codes`, or `None` for an empty
/// column.
fn code_range(codes: &[TermCode]) -> Option<(TermCode, TermCode)> {
    let (&first, rest) = codes.split_first()?;
    Some(
        rest.iter()
            .fold((first, first), |(lo, hi), &c| (lo.min(c), hi.max(c))),
    )
}

/// A row index as the `u64` the index columns carry. Lossless: a `usize` is
/// at most 64 bits on every target.
#[inline]
fn row(i: usize) -> u64 {
    i as u64
}

/// The matching row pairs of two key columns as parallel index columns
/// `(left_idx, right_idx)`: for every left row in order, each right row with
/// the same code in the right column's order (nested-loop order, whichever
/// strategy runs). The right rows are grouped once and the left probed in
/// order, the groups keyed by the right column's codes or, when the left
/// column is much smaller and the right one costly to group, by the left
/// column's; two ascending columns take one merge pass. A counting pass
/// ([`join_count`]) sizes each output, allocated once; a count past
/// `max_pairs` is refused before either is allocated, as `Err(pairs)`, and
/// `None` admits any count.
pub fn equi_join_indices(
    left: &[TermCode],
    right: &[TermCode],
    max_pairs: Option<usize>,
) -> Result<(Buffer<u64>, Buffer<u64>), usize> {
    let (out_l, out_r) = if left.is_empty() || right.is_empty() {
        (Vec::new(), Vec::new())
    } else if left.is_sorted() && right.is_sorted() {
        merge_join(left, right, max_pairs)?
    } else {
        CodeGroups::for_join(left, right).pairs(left, max_pairs)?
    };
    Ok((Buffer::from(out_l), Buffer::from(out_r)))
}

/// The number of pairs [`equi_join_indices`] produces for the same columns,
/// saturating at `usize::MAX`, from its counting pass alone: no pair column
/// is allocated.
pub fn join_count(left: &[TermCode], right: &[TermCode]) -> usize {
    if left.is_empty() || right.is_empty() {
        0
    } else if left.is_sorted() && right.is_sorted() {
        merge_join_len(left, right)
    } else {
        CodeGroups::for_join(left, right).count(left)
    }
}

/// `Err(pairs)` when a join of `pairs` pairs exceeds `max_pairs`; `None`
/// admits any count.
fn within_cap(pairs: usize, max_pairs: Option<usize>) -> Result<(), usize> {
    match max_pairs {
        Some(max) if pairs > max => Err(pairs),
        _ => Ok(()),
    }
}

/// Calls `visit(left_run, right_run)`, in order, for each pair of equal-code
/// runs of two ascending columns.
fn for_each_run_pair(
    left: &[TermCode],
    right: &[TermCode],
    mut visit: impl FnMut(Range<usize>, Range<usize>),
) {
    let (mut i, mut j) = (0usize, 0usize);
    while i < left.len() && j < right.len() {
        let (a, b) = (left[i], right[j]);
        if a < b {
            i += 1;
        } else if a > b {
            j += 1;
        } else {
            let run_l = i + left[i..].iter().take_while(|&&c| c == a).count();
            let run_r = j + right[j..].iter().take_while(|&&c| c == a).count();
            visit(i..run_l, j..run_r);
            i = run_l;
            j = run_r;
        }
    }
}

/// The number of pairs [`merge_join`] produces: the product of the two run
/// lengths, summed over the equal runs, saturating at `usize::MAX`.
fn merge_join_len(left: &[TermCode], right: &[TermCode]) -> usize {
    let mut total: usize = 0;
    for_each_run_pair(left, right, |run_l, run_r| {
        total = total.saturating_add(run_l.len().saturating_mul(run_r.len()));
    });
    total
}

/// The join of two ascending key columns: the cross product of each pair of
/// equal-code runs, in nested-loop order. A counting walk sizes both outputs
/// and refuses a count past `max_pairs` with `Err(pairs)` before either is
/// allocated.
fn merge_join(
    left: &[TermCode],
    right: &[TermCode],
    max_pairs: Option<usize>,
) -> Result<(Vec<u64>, Vec<u64>), usize> {
    let total = merge_join_len(left, right);
    within_cap(total, max_pairs)?;
    let mut out_l = Vec::with_capacity(total);
    let mut out_r = Vec::with_capacity(total);
    for_each_run_pair(left, right, |run_l, run_r| {
        for li in run_l {
            out_l.extend(std::iter::repeat_n(row(li), run_r.len()));
            out_r.extend(run_r.clone().map(row));
        }
    });
    Ok((out_l, out_r))
}

/// The right column grouped by code: [`Groups`] holds each code's right rows
/// in a slot of their own, and `slots` finds a code's slot, through a table
/// over the column's code [`Span`] or a [`Hashed`] map of its codes.
struct RightIndex<S> {
    slots: S,
    groups: Groups,
}

/// How a [`RightIndex`] finds a code's group: the slot holding the right
/// rows with that code, or the empty slot for a code the right column lacks.
trait Slots {
    fn slot(&self, code: TermCode) -> usize;
}

/// A slot per code of a right column's span `[min, min + width)`: code
/// `min + k` is in slot `k`. Every other code is clamped to the empty slot
/// `width` (a code below `min` wraps past the span), so a miss takes no
/// branch. The table costs the span, not the largest code: one code, however
/// large, gets one slot.
struct Span {
    min: TermCode,
    width: usize,
}

impl Span {
    /// The span of `codes`, when a table over it fits
    /// ([`dense_table_fits`]); `None` for a span too wide for one, or an
    /// empty column.
    fn of(codes: &[TermCode]) -> Option<Span> {
        let (min, max) = code_range(codes)?;
        // `max - min` fits a `usize` when the table fits.
        dense_table_fits(max - min, codes.len()).then(|| Span {
            min,
            width: (max - min) as usize + 1,
        })
    }
}

impl Slots for Span {
    #[inline]
    fn slot(&self, code: TermCode) -> usize {
        // At most `width`, which is a `usize`.
        code.wrapping_sub(self.min).min(self.width as TermCode) as usize
    }
}

/// A slot per distinct code of a right column, numbered in first-seen order
/// and found through an FxHash map; every other code takes the empty slot,
/// numbered after them.
struct Hashed(FxHashMap<TermCode, usize>);

impl Slots for Hashed {
    #[inline]
    fn slot(&self, code: TermCode) -> usize {
        self.0.get(&code).copied().unwrap_or(self.0.len())
    }
}

/// Right rows grouped by slot, CSR style: the rows in slot `k` are
/// `rows[starts[k]..starts[k + 1]]`, ascending. The last slot is the empty
/// one, where a code the right column lacks is looked up.
struct Groups {
    starts: Vec<usize>,
    rows: Vec<u64>,
}

impl Groups {
    /// Groups a column's rows by `row_slots`, the slot of each row in order
    /// (each at most `slots`), with two counting passes. A row in slot
    /// `slots`, the empty one, is dropped: its code has no slot of its own.
    fn build(slots: usize, row_slots: impl Iterator<Item = usize> + Clone) -> Self {
        let mut starts = vec![0usize; slots + 2];
        for k in row_slots.clone() {
            if k < slots {
                starts[k + 1] += 1;
            }
        }
        for k in 0..slots {
            starts[k + 1] += starts[k];
        }
        starts[slots + 1] = starts[slots];
        let mut fill = starts[..slots].to_vec();
        let mut rows = vec![0u64; starts[slots]];
        for (r, k) in row_slots.enumerate() {
            if let Some(at) = fill.get_mut(k) {
                rows[*at] = row(r);
                *at += 1;
            }
        }
        Groups { starts, rows }
    }

    /// The number of rows in slot `k`.
    #[inline]
    fn count(&self, k: usize) -> usize {
        self.starts[k + 1] - self.starts[k]
    }

    /// The rows in slot `k`, ascending.
    #[inline]
    fn rows(&self, k: usize) -> &[u64] {
        &self.rows[self.starts[k]..self.starts[k + 1]]
    }
}

impl RightIndex<Span> {
    /// `right`'s rows grouped under a table over `span`: the span of its own
    /// codes, or of the left column it is joined with, which drops the right
    /// rows whose code is outside it.
    fn dense(right: &[TermCode], span: Span) -> Self {
        let groups = Groups::build(span.width, right.iter().map(|&c| span.slot(c)));
        RightIndex {
            slots: span,
            groups,
        }
    }
}

impl RightIndex<Hashed> {
    /// A map over `right`'s distinct codes.
    fn hashed(right: &[TermCode]) -> Self {
        let mut map = FxHashMap::default();
        let row_slots: Vec<usize> = right
            .iter()
            .map(|&code| {
                let next = map.len();
                *map.entry(code).or_insert(next)
            })
            .collect();
        let groups = Groups::build(map.len(), row_slots.iter().copied());
        RightIndex {
            slots: Hashed(map),
            groups,
        }
    }

    /// `right`'s rows grouped under a map over the distinct codes of `keys`,
    /// the left column it is joined with, numbered in first-seen order; a
    /// right row whose code `keys` lacks is dropped. Each right row's slot is
    /// looked up once.
    fn hashed_by(keys: &[TermCode], right: &[TermCode]) -> Self {
        let mut map = FxHashMap::default();
        for &code in keys {
            let next = map.len();
            map.entry(code).or_insert(next);
        }
        let slots = Hashed(map);
        let row_slots: Vec<usize> = right.iter().map(|&code| slots.slot(code)).collect();
        let groups = Groups::build(slots.0.len(), row_slots.iter().copied());
        RightIndex { slots, groups }
    }
}

/// Codes a strided sample of a hashed column reads to tell whether it holds
/// many distinct codes.
const DISTINCT_SAMPLE: usize = 256;

/// Repeats among the [`DISTINCT_SAMPLE`] codes that still tell a column of
/// many distinct codes: at most 8 stands for some thousands of codes or more.
const SAMPLE_REPEATS: usize = 8;

/// Whether grouping `codes` by their own codes costs more than reading them
/// through a much smaller column's slots: under a table (`span`, from
/// [`Span::of`]) wider than the 65,536 slots [`dense_table_fits`] lets any
/// column take, whose passes leave the caches, or under a map of many
/// distinct codes, which a strided sample of [`DISTINCT_SAMPLE`] codes
/// repeating at most [`SAMPLE_REPEATS`] times stands for. A column shorter
/// than the sample is never costly.
fn costly_to_group(codes: &[TermCode], span: Option<&Span>) -> bool {
    match span {
        Some(span) => span.width > 1 << 16,
        None => {
            let step = (codes.len() / DISTINCT_SAMPLE).max(1);
            let mut seen = FxHashSet::default();
            let distinct = codes
                .iter()
                .step_by(step)
                .take(DISTINCT_SAMPLE)
                .filter(|&&code| seen.insert(code))
                .count();
            distinct + SAMPLE_REPEATS >= DISTINCT_SAMPLE
        }
    }
}

impl<S: Slots> RightIndex<S> {
    /// The number of pairs `left` forms with the indexed column: the rows
    /// holding each left code, summed over the left column, saturating at
    /// `usize::MAX`.
    fn match_count(&self, left: &[TermCode]) -> usize {
        let counts = left
            .iter()
            .map(|&code| self.groups.count(self.slots.slot(code)));
        // A left row matches at most every right row, so the sum fits a
        // `usize` whenever `left.len()` times the right rows does; only past
        // that bound does the sum need to saturate.
        if left.len().checked_mul(self.groups.rows.len()).is_some() {
            counts.sum()
        } else {
            counts.fold(0, usize::saturating_add)
        }
    }

    /// The right rows holding `code`, ascending.
    #[inline]
    fn rows_for(&self, code: TermCode) -> &[u64] {
        self.groups.rows(self.slots.slot(code))
    }

    /// For each left row in order, its right matches. A counting pass sizes
    /// both outputs before they are filled, and refuses a count past
    /// `max_pairs` with `Err(pairs)` before either is allocated.
    fn join(
        &self,
        left: &[TermCode],
        max_pairs: Option<usize>,
    ) -> Result<(Vec<u64>, Vec<u64>), usize> {
        let total = self.match_count(left);
        within_cap(total, max_pairs)?;
        let mut out_l = Vec::with_capacity(total);
        let mut out_r = Vec::with_capacity(total);
        for (i, &code) in left.iter().enumerate() {
            let rows = self.rows_for(code);
            if rows.is_empty() {
                continue;
            }
            out_l.extend(std::iter::repeat_n(row(i), rows.len()));
            out_r.extend_from_slice(rows);
        }
        Ok((out_l, out_r))
    }

    /// For each left row in order, its right matches as values rather than
    /// row indices: one output per column, each of `left_columns` at the left
    /// row, then each of `right_columns` at the right row. A counting pass
    /// sizes every output and refuses a count past `max_pairs` with
    /// `Err(pairs)` before any is allocated; each output is then filled in a
    /// pass of its own over the left rows.
    fn gather(
        &self,
        left: &[TermCode],
        left_columns: &[&[TermCode]],
        right_columns: &[&[TermCode]],
        max_pairs: Option<usize>,
    ) -> Result<Vec<Vec<TermCode>>, usize> {
        let total = self.match_count(left);
        within_cap(total, max_pairs)?;
        let mut outputs = Vec::with_capacity(left_columns.len() + right_columns.len());
        for column in left_columns {
            let mut out = Vec::with_capacity(total);
            for (&code, &value) in left.iter().zip(column.iter()) {
                let matches = self.groups.count(self.slots.slot(code));
                out.extend(std::iter::repeat_n(value, matches));
            }
            outputs.push(out);
        }
        for column in right_columns {
            let mut out = Vec::with_capacity(total);
            for &code in left {
                // A grouped row is a `usize` row of the right column, widened.
                out.extend(self.rows_for(code).iter().map(|&r| column[r as usize]));
            }
            outputs.push(out);
        }
        Ok(outputs)
    }
}

/// A right key column's rows grouped by code: the build side of
/// [`equi_join_indices`], built once and probed by any number of left
/// columns, so a join too large for one call runs as a loop over slices of
/// its left column. It holds one `u64` per right row and one slot per code
/// of the column's span (a table, when the span is narrow enough) or per
/// distinct code (a hash map otherwise).
pub struct CodeGroups(Grouping);

/// The [`RightIndex`] behind a [`CodeGroups`], of the kind [`Span::of`]
/// picks. Each kind's methods are compiled separately, so a lookup inlines
/// into both of a join's passes and the kind is matched once per call.
enum Grouping {
    Dense(RightIndex<Span>),
    Hashed(RightIndex<Hashed>),
}

impl CodeGroups {
    /// The rows of `right` grouped by code: under a table over its codes'
    /// span when one fits, else under a hashed map of its distinct codes.
    pub fn build(right: &[TermCode]) -> Self {
        CodeGroups::over_span(right, Span::of(right))
    }

    /// [`build`](Self::build), given `right`'s span from [`Span::of`].
    fn over_span(right: &[TermCode], span: Option<Span>) -> Self {
        CodeGroups(match span {
            Some(span) => Grouping::Dense(RightIndex::dense(right, span)),
            None => Grouping::Hashed(RightIndex::hashed(right)),
        })
    }

    /// The groups a one-shot join of `left` against `right` probes with
    /// `left`. They are keyed by `right`'s own codes ([`build`](Self::build)),
    /// unless `right` is costly to group by them ([`costly_to_group`]) and
    /// `left` is much smaller: at most half of `right`'s rows when a table
    /// over its codes fits, at most an eighth when they need a map. Then the
    /// right rows are grouped under a table or map over `left`'s codes, and
    /// the ones no slot takes are dropped: reading `right` through `left`'s
    /// slots costs about one lookup a row, far less than grouping `right` by
    /// its own codes. The pairs are the same either way.
    /// Groups keyed by `left` answer `left`'s probes only: another column
    /// may hold a code whose right rows they dropped.
    fn for_join(left: &[TermCode], right: &[TermCode]) -> Self {
        let span = Span::of(right);
        if left.len() <= right.len() / 2 && costly_to_group(right, span.as_ref()) {
            match Span::of(left) {
                Some(left_span) => {
                    return CodeGroups(Grouping::Dense(RightIndex::dense(right, left_span)));
                }
                None if left.len() <= right.len() / 8 => {
                    return CodeGroups(Grouping::Hashed(RightIndex::hashed_by(left, right)));
                }
                None => {}
            }
        }
        CodeGroups::over_span(right, span)
    }

    /// The number of right rows grouped.
    pub fn len(&self) -> usize {
        match &self.0 {
            Grouping::Dense(index) => index.groups.rows.len(),
            Grouping::Hashed(index) => index.groups.rows.len(),
        }
    }

    /// Whether no right row is grouped.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The number of pairs `left` forms with the grouped rows, saturating at
    /// `usize::MAX`: what [`join`](Self::join) produces, without allocating
    /// it.
    pub fn count(&self, left: &[TermCode]) -> usize {
        match &self.0 {
            Grouping::Dense(index) => index.match_count(left),
            Grouping::Hashed(index) => index.match_count(left),
        }
    }

    /// The pairs `left` forms with the grouped rows, as parallel index
    /// columns `(left_idx, right_idx)` in nested-loop order (left rows in
    /// order, each with its right rows in their column's order), the left
    /// indices counted from `left`'s first row. A count past `max_pairs` is
    /// refused before either output is allocated: `Err(pairs)` carries it,
    /// and `None` admits any count.
    ///
    /// For consecutive slices of a left column, the concatenation of their
    /// joins, each slice's left indices offset by the slice's start, equals
    /// [`equi_join_indices`] of the whole column against the grouped one with
    /// no cap.
    pub fn join(
        &self,
        left: &[TermCode],
        max_pairs: Option<usize>,
    ) -> Result<(Buffer<u64>, Buffer<u64>), usize> {
        let (out_l, out_r) = self.pairs(left, max_pairs)?;
        Ok((Buffer::from(out_l), Buffer::from(out_r)))
    }

    /// The columns [`join`](Self::join)'s pairs gather, filled while the
    /// pairs are found: one output per column, left columns first, each of
    /// `left_columns` read at a pair's left row and each of `right_columns` at
    /// its right row, in nested-loop order. Each output equals
    /// [`take`](super::take) of its column at the matching index column of
    /// [`join`](Self::join). A count past `max_pairs` is refused before any
    /// output is allocated: `Err(pairs)` carries it, and `None` admits any
    /// count.
    ///
    /// # Panics
    ///
    /// When a left column is not as long as `left`, or a right column not as
    /// long as the grouped column.
    pub fn gather(
        &self,
        left: &[TermCode],
        left_columns: &[&[TermCode]],
        right_columns: &[&[TermCode]],
        max_pairs: Option<usize>,
    ) -> Result<Vec<Buffer<TermCode>>, usize> {
        assert!(
            left_columns.iter().all(|column| column.len() == left.len()),
            "a left column runs parallel to the left keys"
        );
        assert!(
            right_columns
                .iter()
                .all(|column| column.len() == self.len()),
            "a right column runs parallel to the grouped column"
        );
        let outputs = match &self.0 {
            Grouping::Dense(index) => index.gather(left, left_columns, right_columns, max_pairs),
            Grouping::Hashed(index) => index.gather(left, left_columns, right_columns, max_pairs),
        }?;
        Ok(outputs.into_iter().map(Buffer::from).collect())
    }

    /// The pair columns of [`join`](Self::join), each allocated once at its
    /// final length.
    fn pairs(
        &self,
        left: &[TermCode],
        max_pairs: Option<usize>,
    ) -> Result<(Vec<u64>, Vec<u64>), usize> {
        match &self.0 {
            Grouping::Dense(index) => index.join(left, max_pairs),
            Grouping::Hashed(index) => index.join(left, max_pairs),
        }
    }

    /// Whether the groups sit under a table over the right column's span.
    #[cfg(test)]
    fn is_dense(&self) -> bool {
        matches!(self.0, Grouping::Dense(_))
    }
}

#[cfg(test)]
mod tests;
