//! How a read takes a served view's rows: the one choice both plans make
//! between point reads and one Vortex read ([`RowsRead`]), and the rows a
//! point read takes, runs of the index or kept rows ([`PointRead`]).

use std::ops::Range;

use vortex_buffer::{Buffer, BufferMut};

#[cfg(feature = "file-io")]
use crate::observe::observe;
#[cfg(any(test, feature = "file-io"))]
use crate::store::array::batch_ranges;
use crate::store::view::selection::point_sized;
#[cfg(test)]
use vortex_rdf_encoded_search::WHOLE_RUN_MIN_ROWS;

/// How a read takes rows of a served view: the one decision both plans make
/// between point reads through the index's probes and one Vortex read, for
/// the view's span ([`ServedSpan::read`]). Kept rows and the runs a keep's
/// searches found are read point by point whatever their count, and so is a
/// range within the point-read cap ([`point_sized`]) ([`PointRead`]); a
/// wider range is read by one Vortex read, a slice of the component in
/// memory and a scan of the child's range on file. A file view's codes are
/// the exception, read through the probes whatever the range
/// (`ServedSpan::points`). A window of a range is read as the whole range
/// is, so every window of a stream of it reads alike, and a stream reads a
/// wider range ahead, a piece of whole windows at a time
/// ([`ServedSpan::pieces`]).
///
/// [`ServedSpan::read`]: super::ServedSpan::read
/// [`ServedSpan::pieces`]: super::ServedSpan::pieces
pub(crate) enum RowsRead {
    /// Rows a point read takes.
    Points(PointRead),
    /// Rows of a range a Vortex read takes.
    VortexRange(Range<u64>),
}

impl RowsRead {
    /// How a read takes rows `window` (positions in it) of the range
    /// `range`: as the whole range is read.
    pub(super) fn window(range: &Range<u64>, window: Range<usize>) -> Self {
        let rows = range.start + window.start as u64..range.start + window.end as u64;
        if point_sized(range.end - range.start) {
            RowsRead::Points(PointRead::Run(rows))
        } else {
            RowsRead::VortexRange(rows)
        }
    }
}

/// The rows of the index a point read takes through its probes
/// ([`RowsRead::Points`]), in the index's order: runs of the index, which
/// the probes read as planned by their lengths once for every column
/// ([`RunReads`](vortex_rdf_encoded_search::RunReads): a long run in one
/// pass, a chunk unpacked and a dictionary's values decoded once for it, and
/// a stretch of short runs at their rows, listed once, in one batched read),
/// or rows at their positions: those a keep or a chained match tested and
/// kept, which are not contiguous.
#[derive(Clone)]
pub(crate) enum PointRead {
    /// Kept rows: these positions of the index (ascending).
    At(Buffer<u64>),
    /// One run of the index: a range within the point-read cap, or of any
    /// width for a file view's codes, or a window of one.
    Run(Range<u64>),
    /// Runs of the index (ascending, disjoint, none empty): those a keep's
    /// searches found, or a window of them.
    Runs(Vec<Range<u64>>),
}

impl PointRead {
    /// How many rows these are.
    #[cfg(any(test, feature = "file-io"))]
    pub(crate) fn len(&self) -> usize {
        match self {
            PointRead::At(positions) => positions.len(),
            PointRead::Run(run) => (run.end - run.start) as usize,
            PointRead::Runs(runs) => runs.iter().map(|run| (run.end - run.start) as usize).sum(),
        }
    }

    /// The runs of the index these rows are; `None` for kept rows.
    pub(crate) fn runs(&self) -> Option<&[Range<u64>]> {
        match self {
            PointRead::At(_) => None,
            PointRead::Run(run) => Some(std::slice::from_ref(run)),
            PointRead::Runs(runs) => Some(runs),
        }
    }

    /// The rows' positions in the index, in order: kept rows' own (shared),
    /// or a run's or runs' rows listed ([`positions_of`]).
    pub(crate) fn positions(&self) -> Buffer<u64> {
        match self {
            PointRead::At(positions) => positions.clone(),
            PointRead::Run(run) => positions_of(std::slice::from_ref(run)),
            PointRead::Runs(runs) => positions_of(runs),
        }
    }

    /// These rows in batches of `batch_rows` (not zero), in order, each of
    /// that many rows but the last, each cut as it is taken, where cutting
    /// them all up front would hold every batch before the first is read:
    /// kept rows' positions shared ([`batch_ranges`]), and a run or runs
    /// cut where the batches end, in one walk over them, each batch the
    /// runs it holds ([`PointRead::Runs`], a run's batches too), none of
    /// them empty.
    #[cfg(any(test, feature = "file-io"))]
    pub(crate) fn batches(self, batch_rows: usize) -> Box<dyn Iterator<Item = PointRead> + Send> {
        assert!(batch_rows > 0, "batches of no rows");
        let runs = match self {
            PointRead::At(positions) => {
                return Box::new(
                    batch_ranges(positions.len(), batch_rows)
                        .map(move |batch| PointRead::At(positions.slice(batch))),
                );
            }
            PointRead::Run(run) => vec![run],
            PointRead::Runs(runs) => runs,
        };
        let mut runs = runs.into_iter().filter(|run| !run.is_empty());
        // The rows still to batch of the run at hand: a whole run, or the
        // part of one the last batch left.
        let mut rest = runs.next();
        Box::new(std::iter::from_fn(move || {
            let (mut batch, mut left) = (Vec::new(), batch_rows as u64);
            while left > 0
                && let Some(run) = rest.take()
            {
                let end = run.end.min(run.start.saturating_add(left));
                batch.push(run.start..end);
                left -= end - run.start;
                rest = if end < run.end {
                    Some(end..run.end)
                } else {
                    runs.next()
                };
            }
            (!batch.is_empty()).then_some(PointRead::Runs(batch))
        }))
    }

    /// Notes the runs a read of these rows takes whole, by their lengths
    /// (`whole_runs`, `ServedRunsRead`): kept rows, short runs and no rows
    /// note nothing.
    #[cfg(feature = "file-io")]
    #[inline]
    pub(crate) fn observe_runs(&self) {
        observe!(
            let (runs, rows) = whole_runs(
                self.runs().unwrap_or_default().iter().map(|run| (run.end - run.start) as usize),
            );
            when runs > 0,
            ServedRunsRead { runs, rows }
        );
    }
}

/// How many of the runs of rows `lens` a probe reads whole, each in one
/// pass, as it does those of at least [`WHOLE_RUN_MIN_ROWS`] rows, and the
/// rows they hold: what a read of them notes (`ServedRunsRead`).
#[cfg(test)]
pub(crate) fn whole_runs(lens: impl IntoIterator<Item = usize>) -> (usize, usize) {
    lens.into_iter()
        .filter(|&len| len >= WHOLE_RUN_MIN_ROWS)
        .fold((0, 0), |(runs, rows), len| (runs + 1, rows + len))
}

/// The positions of the rows of `runs` (ascending, disjoint runs of an
/// index), in order.
pub(crate) fn positions_of(runs: &[Range<u64>]) -> Buffer<u64> {
    let len = runs.iter().map(|run| (run.end - run.start) as usize).sum();
    let mut positions = BufferMut::with_capacity(len);
    for run in runs {
        positions.extend(run.clone());
    }
    positions.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::heap::peak_growth;

    /// A read notes the runs it takes whole: those of at least
    /// [`WHOLE_RUN_MIN_ROWS`] rows, however many short ones beside them.
    #[test]
    fn whole_runs_are_those_of_the_fewest_rows_or_more() {
        let rows = WHOLE_RUN_MIN_ROWS;
        assert_eq!(whole_runs([]), (0, 0), "no runs");
        assert_eq!(whole_runs([rows - 1, 2, 3]), (0, 0), "short runs");
        assert_eq!(whole_runs([rows]), (1, rows), "a run of the fewest rows");
        assert_eq!(
            whole_runs([2, 100 * rows, 1, 3, rows + 1, 2]),
            (2, 101 * rows + 1),
            "long runs among short ones"
        );
    }

    /// A point read in batches of any size holds its rows once, in order,
    /// every batch but the last as many as asked: kept rows' positions,
    /// and a run's and runs' rows cut where the batches end, no run empty.
    #[test]
    #[allow(
        clippy::single_range_in_vec_init,
        reason = "a batch's runs are a list of ranges, and the last batch across runs holds just one"
    )]
    fn point_reads_batch_their_rows_in_order() {
        let reads = [
            (
                "kept rows",
                PointRead::At(Buffer::from(vec![1, 4, 9, 16, 25, 36, 49])),
            ),
            ("a run", PointRead::Run(10..30)),
            ("runs", PointRead::Runs(vec![3..5, 20..40, 41..42, 60..95])),
            ("no rows", PointRead::Runs(Vec::new())),
            ("an empty run", PointRead::Runs(vec![3..5, 7..7, 9..12])),
        ];
        for (shape, read) in reads {
            let positions = read.positions().to_vec();
            assert_eq!(positions.len(), read.len(), "{shape}");
            // Any size from one up, past every read's rows too: a binding
            // may ask for batches as large as it likes.
            for batch_rows in [1, 2, 3, 7, read.len().max(1), read.len() + 5, usize::MAX] {
                let tag = format!("{shape} in batches of {batch_rows}");
                let batches: Vec<_> = read.clone().batches(batch_rows).collect();
                assert_eq!(batches.len(), read.len().div_ceil(batch_rows), "{tag}");
                let rows: Vec<u64> = (batches.iter())
                    .flat_map(|batch| batch.positions().to_vec())
                    .collect();
                assert_eq!(rows, positions, "{tag}");
                for (n, batch) in batches.iter().enumerate() {
                    let left = read.len() - n * batch_rows;
                    assert_eq!(batch.len(), left.min(batch_rows), "{tag}: batch {n}");
                    let runs = batch.runs().unwrap_or_default();
                    assert!(runs.iter().all(|run| !run.is_empty()), "{tag}: {runs:?}");
                }
            }
        }
        let crossing: Vec<_> = PointRead::Runs(vec![0..64, 128..192]).batches(65).collect();
        assert_eq!(
            crossing[0].runs(),
            Some(&[0..64, 128..129][..]),
            "a batch across runs"
        );
        assert_eq!(crossing[1].runs(), Some(&[129..192][..]));
    }

    /// A read's batches are cut as they are taken: taking the first of a
    /// read over 100,000 runs holds that batch, not all 1,563 of them.
    #[test]
    fn batches_are_cut_as_they_are_taken() {
        let runs = PointRead::Runs((0..100_000u64).map(|i| 2 * i..2 * i + 1).collect());
        let (first, peak) = peak_growth(move || runs.batches(64).next());
        assert_eq!(first.map(|batch| batch.len()), Some(64));
        assert!(peak < 16 << 10, "the first batch held {peak} bytes");
    }
}
