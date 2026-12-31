//! Runs of rows planned for reading by their lengths ([`RunReads`]).

use std::ops::Range;

/// Minimum length for reading a run in one pass. [`RunReads`] batches
/// shorter runs to share the cost of unpacking a chunk.
pub const WHOLE_RUN_MIN_ROWS: usize = 64;

/// A reusable plan for reading the same row ranges from several columns.
/// [`SortedProbe::read_runs`](crate::SortedProbe::read_runs) and, with
/// `layout`, `ColumnChunks::values_in` read long ranges directly and use
/// a shared list of row indices for each group of short ranges.
#[derive(Clone, Debug, Default)]
pub struct RunReads {
    /// The reads, in the runs' order.
    reads: Vec<Planned>,
    /// The rows of every stretch of short runs, one stretch after another.
    rows: Vec<usize>,
    /// How many rows the runs hold.
    len: usize,
    /// One past the last row a run holds; 0 for none.
    end: usize,
}

/// A read a [`RunReads`] plans.
#[derive(Clone, Debug)]
enum Planned {
    /// A run to read whole.
    Whole(Range<usize>),
    /// A stretch of short runs: where its rows lie in [`RunReads::rows`].
    Listed(Range<usize>),
}

/// A read of runs, as [`RunReads::reads`] hands it out.
pub(crate) enum RunRead<'a> {
    /// A run of at least [`WHOLE_RUN_MIN_ROWS`] rows, to read whole.
    Whole(Range<usize>),
    /// A stretch of shorter runs' rows, to read in one batched read.
    Listed(&'a [usize]),
}

impl RunReads {
    /// Preserves range order and overlaps, skipping empty ranges. The first
    /// pass sizes the list of rows in short ranges.
    ///
    /// # Panics
    /// Panics if the total number of rows exceeds `usize::MAX`.
    pub fn new<I>(runs: I) -> Self
    where
        I: IntoIterator<Item = Range<usize>>,
        I::IntoIter: Clone,
    {
        let runs = runs.into_iter();
        let mut len = 0usize;
        let mut listed = 0;
        for run in runs.clone() {
            let rows = run.len();
            len = len.checked_add(rows).expect("too many rows in runs");
            if rows < WHOLE_RUN_MIN_ROWS {
                listed += rows;
            }
        }
        let mut plan = Self {
            len,
            rows: Vec::with_capacity(listed),
            ..Self::default()
        };
        for run in runs {
            if run.is_empty() {
                continue;
            }
            plan.end = plan.end.max(run.end);
            if run.len() >= WHOLE_RUN_MIN_ROWS {
                plan.reads.push(Planned::Whole(run));
                continue;
            }
            let from = plan.rows.len();
            plan.rows.extend(run);
            match plan.reads.last_mut() {
                // The stretch the reads end with goes on.
                Some(Planned::Listed(rows)) => rows.end = plan.rows.len(),
                _ => plan.reads.push(Planned::Listed(from..plan.rows.len())),
            }
        }
        plan
    }

    /// How many rows the runs hold: as many values as a column's read at
    /// them takes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the runs hold no rows.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// One past the last row the runs hold, 0 for none: the fewest rows a
    /// column read at them holds.
    pub fn end(&self) -> usize {
        self.end
    }

    /// The planned reads, in the runs' order.
    pub(crate) fn reads(&self) -> impl Iterator<Item = RunRead<'_>> {
        self.reads.iter().map(|read| match read {
            Planned::Whole(run) => RunRead::Whole(run.clone()),
            Planned::Listed(rows) => RunRead::Listed(&self.rows[rows.clone()]),
        })
    }
}

#[cfg(test)]
mod tests;
