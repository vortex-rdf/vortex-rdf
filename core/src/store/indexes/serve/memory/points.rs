//! [`PointRows`]: the rows of an in-memory component a point read takes
//! through its probes (a range, runs or listed positions), walked in order
//! beside the values the probes read there.

use std::ops::Range;

use crate::observe::observe;
use crate::store::indexes::serve::RowsRead;
use crate::store::schema::TermCode;
use vortex_rdf_encoded_search::{RunReads, SortedProbe};

/// The rows a point read of a view takes
/// ([`InMemoryServePlan::point_columns`]), or a piece of a pass reads
/// (`keep::codes_in_pieces`).
///
/// [`InMemoryServePlan::point_columns`]: super::InMemoryServePlan::point_columns
pub(super) enum PointRows {
    /// A range.
    Range(Range<usize>),
    /// Runs (ascending, disjoint, none empty).
    Runs(Vec<Range<usize>>),
    /// Rows' positions.
    At(Vec<usize>),
}

impl PointRows {
    /// The rows `read` takes, read point by point however wide: a range in
    /// one pass, runs as runs, kept rows at their positions.
    pub(super) fn of(read: &RowsRead) -> Self {
        let usize_range = |run: &Range<u64>| run.start as usize..run.end as usize;
        let points = match read {
            RowsRead::Points(points) => points,
            RowsRead::VortexRange(range) => return PointRows::Range(usize_range(range)),
        };
        match points.runs() {
            Some([run]) => PointRows::Range(usize_range(run)),
            Some(runs) => PointRows::Runs(runs.iter().map(usize_range).collect()),
            None => PointRows::At(
                (points.positions().iter())
                    .map(|&position| position as usize)
                    .collect(),
            ),
        }
    }

    /// How many rows these are.
    pub(super) fn len(&self) -> usize {
        match self {
            PointRows::Range(range) => range.len(),
            PointRows::Runs(runs) => runs.iter().map(Range::len).sum(),
            PointRows::At(positions) => positions.len(),
        }
    }

    /// Calls `each` with every row's index among these rows and its
    /// position in the component, in order.
    pub(super) fn each_position(&self, mut each: impl FnMut(usize, u64)) {
        match self {
            PointRows::Range(range) => {
                for (k, position) in range.clone().enumerate() {
                    each(k, position as u64);
                }
            }
            PointRows::Runs(runs) => {
                let mut k = 0;
                for run in runs {
                    for position in run.clone() {
                        each(k, position as u64);
                        k += 1;
                    }
                }
            }
            PointRows::At(positions) => {
                for (k, &position) in positions.iter().enumerate() {
                    each(k, position as u64);
                }
            }
        }
    }

    /// Calls `each` with every row's index among these rows, its position
    /// in the component and its value in `codes` (one a row, as
    /// [`read`](Self::read) fills it), in order: one loop over the codes
    /// beside a range's, each run's or the listed positions, inlined into
    /// the pass. Over 4,000-row runs a pass took 1.4 times the instructions
    /// with this called out of line, and 2.2 times looking each code up by
    /// its index beside chained iterators over the runs.
    #[inline(always)]
    pub(super) fn each_coded(
        &self,
        codes: &[TermCode],
        mut each: impl FnMut(usize, u64, TermCode),
    ) {
        debug_assert_eq!(codes.len(), self.len(), "a code a row");
        match self {
            PointRows::Range(range) => {
                for (k, &code) in codes.iter().enumerate() {
                    each(k, (range.start + k) as u64, code);
                }
            }
            PointRows::Runs(runs) => {
                let mut k = 0;
                for run in runs {
                    for (position, &code) in run.clone().zip(&codes[k..k + run.len()]) {
                        each(k, position as u64, code);
                        k += 1;
                    }
                }
            }
            PointRows::At(positions) => {
                for (k, (&position, &code)) in positions.iter().zip(codes).enumerate() {
                    each(k, position as u64, code);
                }
            }
        }
    }

    /// Calls `each` with every index of `picked` (indices among these rows,
    /// ascending) beside its row's position in the component, in order: a
    /// range's and listed rows' found at once, runs' in one walk over them.
    pub(super) fn each_position_of(&self, picked: &[usize], mut each: impl FnMut(usize, u64)) {
        match self {
            PointRows::Range(range) => {
                for &k in picked {
                    each(k, (range.start + k) as u64);
                }
            }
            PointRows::Runs(runs) => {
                // `run` holds the rows from index `first` on.
                let (mut runs, mut run, mut first) = (runs.iter(), 0..0, 0);
                for &k in picked {
                    while k >= first + run.len() {
                        first += run.len();
                        run = runs.next().expect("a picked row among these").clone();
                    }
                    each(k, (run.start + (k - first)) as u64);
                }
            }
            PointRows::At(positions) => {
                for &k in picked {
                    each(k, positions[k] as u64);
                }
            }
        }
    }

    /// The values `probe`'s column holds at these rows into `out` (one a
    /// row): a range in one pass, runs as planned by their lengths
    /// ([`RunReads`]: a long one in one pass, a stretch of short ones in one
    /// batched read), positions in one batched read.
    pub(super) fn read(&self, probe: &SortedProbe<'_>, out: &mut [u64]) {
        match self {
            PointRows::Range(range) => probe.read_into(range.start, out),
            PointRows::Runs(runs) => probe.read_runs(&RunReads::new(runs.iter().cloned()), out),
            PointRows::At(positions) => probe.read_at(positions, out),
        }
    }

    /// The values each of `probes`' columns holds at these rows, one a row,
    /// read as [`read`](Self::read) reads one column, with runs planned once
    /// for them all: listing a stretch of short runs' rows costs about what
    /// one column's read at them does. A range's values, and each whole
    /// run's, are appended to each column as its probe reads them
    /// ([`SortedProbe::extend_into`], [`SortedProbe::extend_runs`]), no
    /// column allocated zeroed; a stretch of short runs' rows is zeroed just
    /// before their read.
    pub(super) fn read_columns(&self, probes: &[&SortedProbe<'_>]) -> Vec<Vec<u64>> {
        if probes.is_empty() {
            return Vec::new();
        }
        let planned = match self {
            PointRows::Runs(runs) => Some(RunReads::new(runs.iter().cloned())),
            PointRows::Range(_) | PointRows::At(_) => None,
        };
        let len = planned.as_ref().map_or_else(|| self.len(), RunReads::len);
        (probes.iter())
            .map(|probe| match (&planned, self) {
                (Some(planned), _) => {
                    let mut out = Vec::with_capacity(len);
                    probe.extend_runs(planned, &mut out);
                    out
                }
                (None, PointRows::Range(range)) => {
                    let mut out = Vec::with_capacity(len);
                    probe.extend_into(range.start, len, &mut out);
                    out
                }
                (None, _) => {
                    let mut out = vec![0; len];
                    self.read(probe, &mut out);
                    out
                }
            })
            .collect()
    }

    /// Notes the runs a read of these rows takes whole, by their lengths
    /// (`whole_runs`, `ServedRunsRead`): listed rows, short runs and no rows
    /// note nothing.
    #[inline]
    pub(super) fn observe_runs(&self) {
        observe!(
            let (runs, rows) = match self {
                PointRows::Range(range) => super::super::whole_runs([range.len()]),
                PointRows::Runs(runs) => super::super::whole_runs(runs.iter().map(Range::len)),
                PointRows::At(_) => (0, 0),
            };
            when runs > 0,
            ServedRunsRead { runs, rows }
        );
    }
}

#[cfg(test)]
mod tests {
    use super::PointRows;
    use crate::store::schema::TermCode;

    /// Rows walk in order, each with its index among them and its position
    /// in the component, beside its code where the walk takes codes: a
    /// range's, several runs' and listed rows' alike. A walk of picked
    /// indices finds each one's position, across runs too.
    #[test]
    fn point_rows_walk_their_rows_in_order() {
        let shapes = [
            ("a range", PointRows::Range(10..14), vec![10, 11, 12, 13]),
            (
                "runs",
                PointRows::Runs(vec![3..5, 20..23, 40..41]),
                vec![3, 4, 20, 21, 22, 40],
            ),
            ("listed rows", PointRows::At(vec![2, 7, 9]), vec![2, 7, 9]),
        ];
        for (shape, rows, positions) in &shapes {
            let want: Vec<(usize, u64)> = positions.iter().copied().enumerate().collect();
            let mut walked = Vec::new();
            rows.each_position(|k, position| walked.push((k, position)));
            assert_eq!(walked, want, "{shape}: each position");

            let codes: Vec<TermCode> = positions.iter().map(|&position| position * 10).collect();
            let mut coded = Vec::new();
            rows.each_coded(&codes, |k, position, code| coded.push((k, position, code)));
            let want_coded: Vec<(usize, u64, TermCode)> = (want.iter())
                .map(|&(k, position)| (k, position, position * 10))
                .collect();
            assert_eq!(coded, want_coded, "{shape}: each coded");

            let picked: Vec<usize> = (0..positions.len()).step_by(2).collect();
            let mut found = Vec::new();
            rows.each_position_of(&picked, |k, position| found.push((k, position)));
            let want_found: Vec<(usize, u64)> = picked.iter().map(|&k| (k, positions[k])).collect();
            assert_eq!(found, want_found, "{shape}: each picked position");
        }
    }
}
