//! Runs of rows planned for reading by their lengths ([`RunReads`]).

use std::ops::Range;

/// The fewest rows a run holds for a read of runs ([`RunReads`]) to take it
/// whole, in one pass. A shorter run is read at its rows beside the short
/// runs next to it, in one batched read that unpacks each chunk they share
/// once, where a whole read costs a call a run. Measured over runs of 4 to
/// 4,000 rows spread through a dictionary-coded column, on file and in
/// memory: whole reads were slower at 4 and 8 rows a run, about as fast at
/// 16 and 32, and 1.3 to 3 times as fast from 64.
pub const WHOLE_RUN_MIN_ROWS: usize = 64;

/// Runs of rows planned for reading by their lengths, once for every column
/// read at them ([`SortedProbe::read_runs`](crate::SortedProbe::read_runs),
/// and a file column's `ColumnChunks::values_in` with the `layout`
/// feature): each run of at least [`WHOLE_RUN_MIN_ROWS`] rows read whole, in
/// one pass, and each stretch of shorter runs between them listed at its
/// rows, for one batched read
/// ([`SortedProbe::read_at`](crate::SortedProbe::read_at)) that unpacks a
/// FastLanes chunk once for every run of the stretch inside it. Listing a
/// stretch's rows costs about what one column's read at them does, so a read
/// of several columns at the same runs plans them once. An empty run plans
/// nothing; the runs need no order.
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
    /// `runs` planned by their lengths. Reads `runs` twice: first to count
    /// the rows of the short ones, so their list is sized once rather than
    /// copied over each time it would double.
    pub fn new<I>(runs: I) -> Self
    where
        I: IntoIterator<Item = Range<usize>>,
        I::IntoIter: Clone,
    {
        let runs = runs.into_iter();
        let listed = runs
            .clone()
            .map(|run| run.len())
            .filter(|&rows| rows < WHOLE_RUN_MIN_ROWS)
            .sum();
        let mut plan = Self {
            rows: Vec::with_capacity(listed),
            ..Self::default()
        };
        for run in runs {
            if run.is_empty() {
                continue;
            }
            plan.len += run.len();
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
