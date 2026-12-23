//! [`RowSelection`]: the base rows a view covers, as base row ids that
//! refinements narrow and never re-base, and the arithmetic on ascending id
//! lists it narrows by.

use std::ops::Range;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Buffer, BufferMut};
use vortex_mask::{AllOr, Mask};

use crate::error::{Result, VortexRdfError};
use crate::store::indexes::serve::positions_of;
use crate::store::schema::RowId;

/// The base rows a view covers, as base row ids; refinements narrow, never
/// re-base.
#[derive(Clone, Debug)]
pub(crate) enum RowSelection {
    All,
    /// A contiguous run of base rows (a sorted-column binary search, a
    /// zone-map envelope).
    Range(Range<u64>),
    /// An ascending, unique list of base row ids (an index lookup, a mask
    /// scan).
    Ids(Buffer<RowId>),
}

impl RowSelection {
    /// The canonical "matches nothing" selection.
    pub(crate) fn empty() -> Self {
        RowSelection::Range(0..0)
    }

    /// `Ids(ids)`, or the canonical empty selection for an empty list.
    pub(crate) fn from_ids(ids: Buffer<RowId>) -> Self {
        if ids.is_empty() {
            RowSelection::empty()
        } else {
            RowSelection::Ids(ids)
        }
    }

    pub(crate) fn len(&self, base_len: usize) -> usize {
        match self {
            RowSelection::All => base_len,
            RowSelection::Range(range) => {
                usize::try_from(range.end.saturating_sub(range.start)).unwrap_or(usize::MAX)
            }
            RowSelection::Ids(ids) => ids.len(),
        }
    }

    /// Whether the selection covers no row; `All` over an empty base counts
    /// as empty.
    pub(crate) fn is_empty(&self, base_len: usize) -> bool {
        self.len(base_len) == 0
    }

    /// The selected rows of `base`. Row identity is lost, so index columns
    /// must not cross this boundary.
    pub(crate) fn apply(&self, base: &ArrayRef) -> Result<ArrayRef> {
        match self {
            RowSelection::All => Ok(base.clone()),
            RowSelection::Range(range) => base
                .slice(clamped(range, base.len()))
                .map_err(VortexRdfError::Vortex),
            RowSelection::Ids(ids) => {
                let indices = PrimitiveArray::new(ids.clone(), Validity::NonNullable).into_array();
                base.take(indices).map_err(VortexRdfError::Vortex)
            }
        }
    }

    /// This selection cut into at most `max(n, 1)` contiguous pieces of about
    /// equal size, in base row order: sub-ranges of a range or of every row,
    /// slices of an id list. A selection of no row has no piece.
    pub(crate) fn split(&self, n: usize, base_len: usize) -> Vec<RowSelection> {
        let n = n.max(1);
        fn ranges(range: Range<u64>, n: usize) -> Vec<RowSelection> {
            let len = range.end.saturating_sub(range.start);
            if len == 0 {
                return Vec::new();
            }
            let per = len.div_ceil(n as u64);
            (range.start..range.end)
                .step_by(usize::try_from(per).unwrap_or(usize::MAX))
                .map(|start| RowSelection::Range(start..start.saturating_add(per).min(range.end)))
                .collect()
        }
        match self.as_rows(base_len) {
            SelectedRows::Run(run) => ranges(run.start as u64..run.end as u64, n),
            SelectedRows::Ids(ids) => {
                let len = ids.len();
                if len == 0 {
                    return Vec::new();
                }
                let per = len.div_ceil(n);
                (0..len)
                    .step_by(per)
                    .map(|start| RowSelection::Ids(ids.slice(start..(start + per).min(len))))
                    .collect()
            }
        }
    }

    /// Narrow to the base rows also covered by `range`.
    pub(crate) fn intersect_range(self, range: Range<u64>) -> Self {
        match self {
            RowSelection::All => RowSelection::Range(range),
            RowSelection::Range(current) => {
                // The overlap, clamped to a non-negative width when disjoint.
                let start = current.start.max(range.start);
                let end = current.end.min(range.end);
                RowSelection::Range(start..end.max(start))
            }
            RowSelection::Ids(ids) => RowSelection::Ids(restrict_ids(ids, &range)),
        }
    }

    /// Narrow to the base rows also named by `ids`, which must be ascending
    /// and unique.
    pub(crate) fn intersect_ids(self, ids: Buffer<RowId>) -> Self {
        match self {
            RowSelection::All => RowSelection::Ids(ids),
            RowSelection::Range(range) => RowSelection::Ids(restrict_ids(ids, &range)),
            RowSelection::Ids(current) => {
                RowSelection::Ids(intersect_sorted_ids(current.as_slice(), ids.as_slice()))
            }
        }
    }

    /// The `limit` rows after skipping `offset`, in base row order, as base
    /// row ids: a sub-run of a range, or a slice of an id list.
    pub(crate) fn window(&self, offset: usize, limit: usize, base_len: usize) -> Self {
        match self.as_rows(base_len) {
            SelectedRows::Run(run) => {
                let start = run.start.saturating_add(offset).min(run.end);
                let end = start.saturating_add(limit).min(run.end);
                Self::range_or_empty(start as u64..end as u64)
            }
            SelectedRows::Ids(ids) => {
                let start = offset.min(ids.len());
                let end = start.saturating_add(limit).min(ids.len());
                if start == end {
                    RowSelection::empty()
                } else {
                    RowSelection::Ids(ids.slice(start..end))
                }
            }
        }
    }

    /// `Range(range)`, or the canonical empty selection for an empty one.
    fn range_or_empty(range: Range<u64>) -> Self {
        if range.end <= range.start {
            RowSelection::empty()
        } else {
            RowSelection::Range(range)
        }
    }

    /// Whether the selection has at most `rows` rows; `All` never does.
    pub(crate) fn holds_at_most(&self, rows: u64) -> bool {
        match self {
            RowSelection::All => false,
            RowSelection::Range(range) => range.end - range.start <= rows,
            RowSelection::Ids(ids) => ids.len() as u64 <= rows,
        }
    }

    /// The base row ids this selection covers out of `base_len` that `keep`
    /// admits, ascending: one loop per shape of its rows ([`SelectedRows`]),
    /// each compiled for the caller's own `keep`.
    #[inline]
    pub(crate) fn filter_rows(&self, base_len: usize, keep: impl Fn(usize) -> bool) -> Vec<u64> {
        match self.as_rows(base_len) {
            SelectedRows::Run(run) => (run.start as u64..run.end as u64)
                .filter(|&i| keep(i as usize))
                .collect(),
            SelectedRows::Ids(ids) => ids.iter().copied().filter(|&i| keep(i as usize)).collect(),
        }
    }

    /// The rows this selection covers out of `base_len`, in the shape its
    /// readers consume: every row as one run, a range clamped to the base
    /// as one run, an id list as itself.
    pub(crate) fn as_rows(&self, base_len: usize) -> SelectedRows<'_> {
        match self {
            RowSelection::All => SelectedRows::Run(0..base_len),
            RowSelection::Range(range) => SelectedRows::Run(clamped(range, base_len)),
            RowSelection::Ids(ids) => SelectedRows::Ids(ids),
        }
    }

    /// The base row ids of a selection of at most `rows` rows out of
    /// `base_len`, ascending; `None` for a wider selection.
    pub(crate) fn rows_up_to(&self, rows: u64, base_len: usize) -> Option<Vec<u64>> {
        self.holds_at_most(rows)
            .then(|| self.filter_rows(base_len, |_| true))
    }

    /// Narrow by a mask over this selection's own rows (one bit per row of
    /// `self.apply(base)`, in that order), mapping the surviving positions
    /// back to base row ids: a mask scan over the gathered rows folds back
    /// into the view without re-evaluating the base.
    pub(crate) fn refine(self, keep: &Mask) -> Self {
        let local = match keep.indices() {
            AllOr::All => return self,
            AllOr::None => return RowSelection::empty(),
            AllOr::Some(indices) => indices,
        };
        let ids = match &self {
            RowSelection::All => Buffer::from_iter(local.iter().map(|&i| i as u64)),
            RowSelection::Range(range) => {
                Buffer::from_iter(local.iter().map(|&i| range.start + i as u64))
            }
            RowSelection::Ids(ids) => {
                let ids = ids.as_slice();
                Buffer::from_iter(local.iter().map(|&i| ids[i]))
            }
        };
        RowSelection::Ids(ids)
    }

    /// Narrow to `ids`, the ascending base rows of this selection's `len`
    /// that passed a test: every row passing leaves the selection as it is,
    /// a contiguous stretch of every row or of a range stays a range (no id
    /// list kept), and other survivors are an id list; an id list stays one
    /// even over a contiguous stretch.
    #[cfg(feature = "file-io")]
    pub(crate) fn narrow_to_ids(self, ids: Vec<RowId>, len: usize) -> Self {
        let (Some(&first), Some(&last)) = (ids.first(), ids.last()) else {
            return RowSelection::empty();
        };
        if ids.len() == len {
            return self;
        }
        let contiguous = last - first + 1 == ids.len() as u64;
        match self {
            RowSelection::All | RowSelection::Range(_) if contiguous => {
                RowSelection::Range(first..last + 1)
            }
            _ => RowSelection::Ids(Buffer::from(ids)),
        }
    }

    /// Narrow to the base rows also covered by any of `runs` (ascending,
    /// disjoint ranges, as a sorted column's per-code runs are). One surviving
    /// run is a [`Range`](RowSelection::Range) however many were offered, so
    /// a keep admitting one contiguous run builds no id list; several become
    /// an id list, and an id list stays one.
    pub(crate) fn intersect_runs(self, runs: &[Range<u64>]) -> Self {
        let ids = match self {
            RowSelection::Ids(ids) => ids,
            selection => {
                let clipped = selection
                    .clip_runs(runs)
                    .expect("every row or a range clips runs");
                return match clipped.as_slice() {
                    [] => RowSelection::empty(),
                    [run] => RowSelection::Range(run.clone()),
                    runs => RowSelection::Ids(positions_of(runs)),
                };
            }
        };
        // Each run keeps one window of the ascending id list, and the runs
        // ascend, so the windows follow each other.
        let slice = ids.as_slice();
        let mut windows: Vec<Range<usize>> = Vec::new();
        let mut from = 0;
        for run in runs {
            let lo = from + slice[from..].partition_point(|&id| id < run.start);
            let hi = lo + slice[lo..].partition_point(|&id| id < run.end);
            if lo < hi {
                windows.push(lo..hi);
            }
            from = hi;
        }
        match windows.as_slice() {
            [] => RowSelection::empty(),
            [window] => RowSelection::Ids(ids.slice(window.clone())),
            windows => {
                // Sized once: a buffer grown as it fills copies at each growth.
                let mut kept = BufferMut::with_capacity(windows.iter().map(|w| w.len()).sum());
                for window in windows {
                    kept.extend_from_slice(&slice[window.clone()]);
                }
                RowSelection::Ids(kept.freeze())
            }
        }
    }

    /// `runs` (ascending, disjoint) clipped to the rows of every row or of a
    /// range, the empty ones dropped; `None` for an id list, whose rows are
    /// no run.
    pub(crate) fn clip_runs(&self, runs: &[Range<u64>]) -> Option<Vec<Range<u64>>> {
        let within = match self {
            RowSelection::All => 0..u64::MAX,
            RowSelection::Range(range) => range.clone(),
            RowSelection::Ids(_) => return None,
        };
        Some(
            runs.iter()
                .map(|run| run.start.max(within.start)..run.end.min(within.end))
                .filter(|run| run.start < run.end)
                .collect(),
        )
    }
}

/// An ascending id list restricted to `range`: a zero-copy slice, as the
/// survivors are a contiguous window of the list.
fn restrict_ids(ids: Buffer<RowId>, range: &Range<RowId>) -> Buffer<RowId> {
    let slice = ids.as_slice();
    let lo = slice.partition_point(|&id| id < range.start);
    let hi = slice.partition_point(|&id| id < range.end);
    ids.slice(lo..hi)
}

/// A selection's base rows ([`RowSelection::as_rows`]): one run of base row
/// positions, or an ascending id list, borrowed so a slice of it stays a
/// refcount bump.
pub(crate) enum SelectedRows<'a> {
    /// Every base row of this run, in order.
    Run(Range<usize>),
    /// The base rows these ids name, ascending and unique.
    Ids(&'a Buffer<RowId>),
}

impl SelectedRows<'_> {
    /// The base rows from the first selected row to the last, `None` for
    /// no row.
    pub(crate) fn span(&self) -> Option<Range<u64>> {
        match self {
            SelectedRows::Run(run) if !run.is_empty() => Some(run.start as u64..run.end as u64),
            SelectedRows::Ids(ids) => Some(*ids.first()?..*ids.last()? + 1),
            SelectedRows::Run(_) => None,
        }
    }
}

/// A base row range as `usize` positions, clamped to `base_len` (an
/// out-of-range end lands on the base's end; an inverted range is empty).
fn clamped(range: &Range<u64>, base_len: usize) -> Range<usize> {
    let start = usize::try_from(range.start)
        .unwrap_or(usize::MAX)
        .min(base_len);
    let end = usize::try_from(range.end)
        .unwrap_or(usize::MAX)
        .min(base_len);
    start..end.max(start)
}

/// Intersection of two ascending id lists: by sorted merge, or, when one is
/// more than [`GALLOP_RATIO`] times the other's length, by searching the
/// longer for each id of the shorter, each search starting where the last
/// one ended.
fn intersect_sorted_ids(left: &[RowId], right: &[RowId]) -> Buffer<RowId> {
    let (short, long) = if left.len() <= right.len() {
        (left, right)
    } else {
        (right, left)
    };
    if long.len() / GALLOP_RATIO > short.len() {
        let mut out = Vec::with_capacity(short.len());
        let mut rest = long;
        for &id in short {
            let at = rest.partition_point(|&other| other < id);
            rest = &rest[at..];
            if rest.first() == Some(&id) {
                out.push(id);
            }
        }
        return Buffer::from(out);
    }
    let mut i = 0usize;
    let mut j = 0usize;
    let mut out = Vec::with_capacity(left.len().min(right.len()));
    while i < left.len() && j < right.len() {
        use std::cmp::Ordering;
        match left[i].cmp(&right[j]) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => {
                out.push(left[i]);
                i += 1;
                j += 1;
            }
        }
    }
    Buffer::from(out)
}

/// How many times longer one id list must be than the other for
/// [`intersect_sorted_ids`] to search the longer for each id of the shorter,
/// a binary search costing about as much as this many merge steps.
const GALLOP_RATIO: usize = 32;

#[cfg(test)]
mod tests;
