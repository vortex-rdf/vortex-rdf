//! How a [`FileServePlan`] reads its rows ([`PlanRead`]): point by point,
//! or by one Vortex scan of the child under the plan's projection, bound on
//! first use with its filter: a located range's scan split across the
//! workers, or an unlocated run's scan under the filter.

use std::ops::Range;

use vortex_array::ArrayRef;
use vortex_expr::{BoundExpression, root};
use vortex_functions::expr::select;
use vortex_layout::scan::scan_builder::ScanBuilder;
use vortex_layout::scan::split_by::SplitBy;

use super::FileServePlan;
use crate::error::Result;
use crate::session::VORTEX_SESSION;
use crate::store::indexes::get_or_try_init;
use crate::store::indexes::serve::{PointRead, RowsRead};
use crate::store::scan::file_exprs::eq_conjunction;
use crate::store::schema::PRIMARY_COLUMNS;

/// How a [`FileServePlan`] reads the view's rows, decided once from what it
/// covers ([`FileServePlan::read`]).
// Returned once per read and matched at once: boxing the scan would cost
// every served file read an allocation for nothing.
#[allow(clippy::large_enum_variant)]
pub(crate) enum PlanRead {
    /// Point by point at these child rows: the kept rows at their positions,
    /// or the runs a keep's searches found, or a located range a point read
    /// takes, each run whole ([`PointRead`]).
    Points(PointRead),
    /// A wider located range by row range, split across the workers, or an
    /// unlocated run under the plan's filter.
    Scan(ScanBuilder<ArrayRef>),
}

/// The fewest rows a located run's scan split carries: below this the
/// per-split overhead (a spawned task, its segment requests, one decode
/// call) outweighs what spreading the decode buys.
const SERVE_SPLIT_MIN_ROWS: u64 = 1024;

/// Rows per split for the located run of child rows `range`: enough splits to
/// hand each of `workers` a couple, never fewer than [`SERVE_SPLIT_MIN_ROWS`]
/// rows each.
fn run_split_rows(range: &Range<u64>, workers: u64) -> usize {
    (range.end - range.start)
        .div_ceil(2 * workers)
        .max(SERVE_SPLIT_MIN_ROWS) as usize
}

impl FileServePlan {
    /// The plan's projection, the quad's columns under the primary names
    /// ([`PRIMARY_COLUMNS`]), not the row id: a view's quads need none, and
    /// its ids are read where it needs them (a keep, a partition, a chained
    /// match). Bound through the handle's memo on first use and shared
    /// across clones thereafter.
    fn projection(&self) -> Result<BoundExpression> {
        get_or_try_init(&self.cells.projection, || {
            self.child.bind(&select(PRIMARY_COLUMNS, root()))
        })
    }

    /// The plan's filter, the conjunction of the equalities its run's rows
    /// are tested on ([`tested`](Self::tested)), bound as
    /// [`projection`](Self::projection) is. A serve plan always carries at
    /// least one constraint (the resolved lead component), and a bound at
    /// least one residual term, so the conjunction is never empty.
    pub(super) fn filter(&self) -> Result<BoundExpression> {
        get_or_try_init(&self.cells.filter, || {
            let filter = eq_conjunction(self.tested().iter().cloned())
                .expect("a serve plan tests at least one column");
            self.child.bind(&filter)
        })
    }

    /// How the plan reads the view's rows, decided once from what it covers
    /// ([`RowsRead`]): the kept rows, or a located range a point read takes,
    /// point by point; a wider located range by row range, split across the
    /// workers (`run_split_rows`); an unlocated run under the plan's filter.
    /// A scan's plan is bound before the read starts, so a bind failure fails
    /// this call rather than the read; rows read point by point bind nothing
    /// of the plan's.
    ///
    /// The range is split by row count, about two splits per worker
    /// (`run_split_rows`): the child's natural splits are its leaf chunks,
    /// which cluster a run into one split however wide it is, where row
    /// splits spread the run's reads over the workers. A stream of the
    /// view's quads (`quads()`, through Vortex's own scan stream) spawns its
    /// splits where a runtime runs, and decodes inside each split's task
    /// under every layout but a file-backed dictionary's: there the chunks
    /// leave their tasks as codes and decode two at a time ahead of the
    /// consumer (`scan_chunks`). A code read drives the splits as
    /// `ScanDriver::for_splits` says: spawned onto the runtime from two
    /// splits up, so a wide run's reads spread over the workers, and inline
    /// for one. No filter rides along a located run: its range is exactly
    /// the constrained rows (the same fact `size` and the point reads rely
    /// on).
    pub(crate) fn read(&self) -> Result<PlanRead> {
        let Some(span) = self.span() else {
            return Ok(PlanRead::Scan(self.filtered_scan()?));
        };
        Ok(match span.read(0..span.len()) {
            RowsRead::Points(rows) => PlanRead::Points(rows),
            RowsRead::VortexRange(range) => {
                let projection = self.projection()?;
                let workers = crate::io::read::available_parallelism() as u64;
                let split_rows = run_split_rows(&range, workers);
                let scan = self
                    .child_scan()
                    .with_projection(projection)
                    .with_row_range(range)
                    .with_split_by(SplitBy::RowCount(split_rows));
                PlanRead::Scan(scan)
            }
        })
    }

    /// A scan over the serving index child, to which the plan's projection
    /// and filter apply.
    pub(super) fn child_scan(&self) -> ScanBuilder<ArrayRef> {
        ScanBuilder::new(VORTEX_SESSION.clone(), self.child.reader.clone())
    }

    /// [`Self::child_scan`] with the plan's projection and pushed-down
    /// filter (bound on first use) applied over the run's bound
    /// ([`run_bound`](Self::run_bound)): an unlocated run's scan, which
    /// within a [`RunBound`] filters on its residual terms alone.
    ///
    /// [`RunBound`]: super::RunBound
    fn filtered_scan(&self) -> Result<ScanBuilder<ArrayRef>> {
        Ok(self
            .child_scan()
            .with_projection(self.projection()?)
            .with_filter(self.filter()?)
            .with_row_range(self.run_bound()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_split_rows_floor_and_arithmetic() {
        // Small runs never split below the per-split floor, nor does a wide
        // one shared by many workers.
        for (range, workers) in [(0..100, 4), (5..5, 4), (10_000..20_000, 22)] {
            assert_eq!(
                run_split_rows(&range, workers),
                SERVE_SPLIT_MIN_ROWS as usize,
                "{range:?} over {workers}"
            );
        }

        // A wide run hands every worker a couple of splits: its width, not
        // where it sits, over twice the workers.
        for (range, workers, split) in [
            (10_000..20_000, 4, 1_250),
            (0..1 << 20, 8, 65_536),
            (1 << 20..1 << 21, 8, 65_536),
            (0..1 << 20, 22, 23_832),
        ] {
            assert_eq!(
                run_split_rows(&range, workers),
                split,
                "{range:?} over {workers}"
            );
        }
    }
}
