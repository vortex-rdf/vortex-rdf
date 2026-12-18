//! A probe's keeps on the located run of its pattern
//! ([`LocatedRun::keep`]): each keep narrows the run by the cheapest step
//! its slot allows, as a served view's keep does (`query/served/keep.rs`).
//! A slot the pattern binds holds one code over the run, which the keep
//! admits or not; the slot the run sorts, the key after its bound prefix,
//! is searched for the keep's span, which a range, or a set of one code,
//! fills; a set on the other reference slot of a reference run is read from
//! its codes' own runs where those cost less than the test, which a window
//! ends at its last row ([`listed`](LocatedRun::listed)), or by a window
//! from where its test has cost more ([`relisted`](LocatedRun::relisted));
//! any other keep is tested on the run's rows as its blocks are read
//! ([`kept`](LocatedRun::kept)). Before any set is listed, the run
//! declines, for the general match, a keep that match looks up for less
//! than the test costs: one on the slot the run sorts, which it searches,
//! or a set of subjects, which it locates in the base, sorted by subject
//! ([`lookups_cost_less`]), on a copy index's run only while that match
//! looks the keep up rather than pass over its view
//! ([`cheaper_than_pass`]), its read of a gap run's checks counted in
//! ([`still_declines`](LocatedRun::still_declines)). So does a run longer
//! than a checked run is read row by row ([`GAP_ROWS`]). A run whose keeps
//! are tested still has its checks decided by its base's statistics, but
//! counts the rows it reads: a zone's count is of the checks alone.
//!
//! [`GAP_ROWS`]: super::statistics::GAP_ROWS

use std::ops::Range;

use super::plan::sorted_slot;
use super::run::{LocatedRun, Rows, RunTable};
use super::statistics::{gap_rows, passing};
use crate::Probe;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::StoreTable;
use crate::store::query::keep::cost::{
    GAP_VIEW_ROWS_PER_TEST_ROW, LOCATED_CODE_ROWS, LOCATED_TEST_ROWS, SEARCHED_CODE_ROWS,
    SEARCHED_TEST_ROWS, cheaper_than_pass, lookups_cost_less,
};
use crate::store::query::keep::{Keep, KeepTest};
use crate::store::schema::QuadColumn;

/// The general match's view of a located run's rows, as the run weighs
/// declining a keep to it ([`declines`](LocatedRun::declines)): the rows it
/// holds, which that match passes over or looks the keep up in, and the
/// rows whose checks it reads first, none for an exact run.
#[derive(Clone, Copy)]
struct GeneralView {
    rows: u64,
    checked: u64,
}

impl GeneralView {
    /// The view of `rows` rows with no check to read.
    fn exact(rows: u64) -> Self {
        Self { rows, checked: 0 }
    }
}

/// A probe's keep that a [`LocatedRun`] tests on its rows as they are read
/// ([`kept`](LocatedRun::kept)).
pub(super) struct RunKeep {
    /// The slot whose codes the keep tests, `(s, p, o, g)`: one the pattern
    /// leaves free.
    slot: usize,
    test: KeepTest,
}

impl LocatedRun {
    /// The run narrowed by `probe`'s keeps: an empty keep leaves no row; a
    /// keep on a bound slot leaves the run as it is or no row, by the bound
    /// code alone; one on the slot the run sorts narrows it to the keep's
    /// span by binary search ([`searched`](Self::searched)), which applies
    /// a range, or a set of one code, whole. `false` then declines, for the
    /// general match, a run left with a keep that match looks up for less
    /// ([`declines`](Self::declines)), its read of a gap run's view weighed
    /// ([`still_declines`](Self::still_declines)), or longer than a checked
    /// run is read row by row ([`gap_rows`]): decided before any listing,
    /// by the store and the probe alone, never by its window. A reference
    /// run that answers turns a set on its other reference slot into the
    /// rows its codes list in `store`'s index of that slot
    /// ([`listed`](Self::listed)), where they cost less than the test of
    /// the rows the probe's window reaches (all of them without a limit,
    /// none for a window taking no row), or leaves one a window passes up
    /// for the window to list once its test costs more
    /// ([`relisted`](Self::relisted)). Every other keep is left to test on
    /// the run's rows as its blocks are read ([`kept`](Self::kept)), the
    /// statistics still deciding the run's checks.
    pub(super) async fn keep(&mut self, store: &VortexRdfStore, probe: &Probe) -> Result<bool> {
        let view = self.positions();
        let mut tested = Vec::new();
        for (column, keep) in &probe.keeps {
            if self.len() == 0 {
                return Ok(true);
            }
            let slot = column.index();
            if keep.is_empty() {
                self.clear_rows();
            } else if let Some(code) = self.codes[slot] {
                observe!(LocatedKeepPinned);
                if !keep.admits(code) {
                    self.clear_rows();
                }
            } else if !self.searched(slot, keep).await? {
                tested.push((slot, keep));
            }
        }
        let rows = self.len();
        if tested.is_empty() || rows == 0 {
            return Ok(true);
        }
        let exact = GeneralView::exact(view.end - view.start);
        if rows > gap_rows()
            || (self.declines(&tested, exact) && self.still_declines(&tested, view).await?)
        {
            observe!(LocatedKeepDeclined);
            return Ok(false);
        }
        // A reference run lists one set at most, and is then no reference
        // run; no other run lists one, nor asks. A window taking no row
        // reads none of the run, which no listing beats.
        if matches!(self.table, RunTable::Reference { .. })
            && probe.limit != Some(0)
            && let Some(at) = self.listed(store, &tested, probe.reach()).await?
        {
            tested.remove(at);
        }
        let rows = self.len();
        if tested.is_empty() || rows == 0 {
            return Ok(true);
        }
        observe!(LocatedKeepTested(rows));
        let rows = usize::try_from(rows).unwrap_or(usize::MAX);
        self.keeps = tested
            .into_iter()
            .map(|(slot, keep)| RunKeep {
                slot,
                test: keep.test(rows),
            })
            .collect();
        Ok(true)
    }

    /// Of a block's `rows`, which passed the run's checks, those every keep
    /// left to test admits ([`keep`](Self::keep)), in order: each keep's
    /// slot read at the rows the keeps before it left. With no keep to test,
    /// `rows` as they are.
    pub(super) async fn kept(&self, mut rows: Rows) -> Result<Rows> {
        for keep in &self.keeps {
            if rows.is_empty() {
                break;
            }
            // A keep's slot is free (`keep` applies one on a bound slot), so
            // its codes are read from the table's column, not through
            // `column`: every read of a run calls that, and a third caller
            // would have it called out of line on all of them.
            let column = &self.table.columns()[keep.slot];
            let codes = match &rows {
                Rows::Run(run) => column.read(run.clone()).await?,
                Rows::Ids(ids) => column.take(ids).await?,
            };
            let admitted = rows
                .into_ids()
                .into_iter()
                .zip(codes.iter())
                .filter(|&(_, &code)| keep.test.admits(code))
                .map(|(row, _)| row)
                .collect();
            rows = Rows::Ids(admitted);
        }
        Ok(rows)
    }

    /// Whether the general match finds the rows `keep` on `slot` admits for
    /// less than testing the run's `rows` rows costs ([`lookups_cost_less`]): a
    /// keep it searches, a set code by code and a range by its bounds
    /// ([`SEARCHED_TEST_ROWS`] each), on the slot a sorted run sorts or on the
    /// subject of a reference run, whose rows come in the quad table's order
    /// (by subject where the store sorts it, as the general match then searches
    /// them; on another it tests the keep, so a decline costs the run's test,
    /// never more than the general match); and a set of subjects, which it
    /// locates in the base, sorted by subject, and reads there in base order
    /// ([`LOCATED_TEST_ROWS`] a code). On a copy index's run, whose view the
    /// general match serves, only while it looks them up rather than pass over
    /// the rows of its view, `general` ([`cheaper_than_pass`]:
    /// [`SEARCHED_CODE_ROWS`] a code searched, [`LOCATED_CODE_ROWS`] a subject
    /// located), as that pass costs more than the run's test: by copy, over a
    /// predicate's 99,999 rows kept to 256 to 1,024 objects, 1.5 to 1.9 times
    /// on file and 5.4 to 5.8 in memory. The rows a location reads in every
    /// graph, where the view binds one
    /// ([`CHECKED_ROW_ROWS`](crate::store::query::keep::cost::CHECKED_ROW_ROWS)),
    /// are not known before it searches for them: the run declines as though
    /// they fit the pass, and the general match passes over a view whose kept
    /// subjects hold more rows in other graphs. The general match reads the
    /// checks of a gap run's view first, which the lookups are weighed with
    /// ([`GAP_VIEW_ROWS_PER_TEST_ROW`] rows read a row of the test). Any other
    /// keep it tests at every row, as the run does. It is asked before any set
    /// is listed ([`keep`](Self::keep)), so never of a listed run.
    fn looked_up(&self, slot: usize, keep: &Keep, rows: u64, general: GeneralView) -> bool {
        let subject = slot == QuadColumn::S.index();
        let (searched, copy) = match &self.table {
            RunTable::Sorted { table, .. } => (
                sorted_slot(*table, &self.codes) == Some(slot),
                *table != StoreTable::Quads,
            ),
            RunTable::Reference { .. } => (subject, false),
            RunTable::Listed { .. } => return false,
        };
        let (lookups, per_lookup, per_pass) = match keep {
            Keep::Set(codes) if searched => (codes.len(), SEARCHED_TEST_ROWS, SEARCHED_CODE_ROWS),
            Keep::Range(..) if searched => (1, SEARCHED_TEST_ROWS, SEARCHED_CODE_ROWS),
            Keep::Set(codes) if subject => (codes.len(), LOCATED_TEST_ROWS, LOCATED_CODE_ROWS),
            _ => return false,
        };
        let view = usize::try_from(general.rows).unwrap_or(usize::MAX);
        let tested = rows.saturating_sub(general.checked / GAP_VIEW_ROWS_PER_TEST_ROW);
        (!copy || cheaper_than_pass(lookups, per_pass, view))
            && lookups_cost_less(lookups, per_lookup, tested)
    }

    /// Whether the run declines its keeps left to test, `tested`, for the
    /// general match whose view is `general`: one that match looks up for
    /// less than the run's test costs ([`looked_up`](Self::looked_up)).
    fn declines(&self, tested: &[(usize, &Keep)], general: GeneralView) -> bool {
        let rows = self.len();
        tested
            .iter()
            .any(|&(slot, keep)| self.looked_up(slot, keep, rows, general))
    }

    /// Whether a run that declines `tested` for the general match's exact
    /// view of its positions before its keeps, `view`, still declines them
    /// once that view is weighed as the general match reads it. A gap run of
    /// a copy index asks its statistics, as the general match serving the
    /// index reads the view's checks at every row before it looks a keep up
    /// in the rows they pass, or passes over those: a check the column's
    /// bounds settle is dropped, as the general match drops it; with none
    /// left the view stands, and with some, its rows are those the zones
    /// count them passing ([`passing`]), the read of every row's checks
    /// charged to the general match. Any other run's view is exact.
    async fn still_declines(
        &mut self,
        tested: &[(usize, &Keep)],
        view: Range<u64>,
    ) -> Result<bool> {
        let copy =
            matches!(self.table, RunTable::Sorted { table, .. } if table != StoreTable::Quads);
        if !copy || self.checks.is_empty() {
            return Ok(true);
        }
        self.ask_statistics().await?;
        if self.len() == 0 {
            return Ok(false);
        }
        let len = view.end - view.start;
        let general = match self.checks.is_empty() {
            true => GeneralView::exact(len),
            false => GeneralView {
                rows: self.zones().map_or(len, |zones| passing(zones, view)),
                checked: len,
            },
        };
        Ok(self.declines(tested, general))
    }

    /// Whether `keep` on `slot` is applied whole by searching the run: on
    /// the slot a sorted run sorts, the run is narrowed to the keep's span,
    /// from the first row holding its first code to the last holding its
    /// last ([`span`](Self::span)), which holds exactly the rows a range, or
    /// a set of one code, admits. `false` leaves a wider set to test on the
    /// narrowed run, and a keep on any other slot, or one whose search a
    /// chunk declines, to test on the run as it is.
    async fn searched(&mut self, slot: usize, keep: &Keep) -> Result<bool> {
        let Some(span) = self.span(slot, keep).await? else {
            return Ok(false);
        };
        observe!(LocatedKeepSearched);
        self.narrow(span);
        Ok(match keep {
            Keep::Range(..) => true,
            Keep::Set(codes) => codes.len() == 1,
        })
    }

    /// The run's positions from the first holding `keep`'s first code to the
    /// last holding its last, found by binary search in `slot`'s column,
    /// where the run is a sorted table's and `slot` the key after its bound
    /// prefix ([`sorted_slot`]): a range's `lo..hi`, a set's first code to
    /// its last. `None` where the run does not sort `slot`, or a chunk
    /// declines a search.
    async fn span(&self, slot: usize, keep: &Keep) -> Result<Option<Range<u64>>> {
        let RunTable::Sorted { columns, table } = &self.table else {
            return Ok(None);
        };
        if sorted_slot(*table, &self.codes) != Some(slot) {
            return Ok(None);
        }
        let run = self.positions();
        // A range's span ends where `hi`'s rows start, a set's past its last
        // code's rows.
        let (codes, past_last) = match keep {
            Keep::Range(lo, hi) => ([*lo, *hi], false),
            Keep::Set(codes) => match (codes.first(), codes.last()) {
                (Some(&first), Some(&last)) => ([first, last], true),
                _ => return Ok(Some(run.start..run.start)),
            },
        };
        let Some([from, to]) = columns[slot].bounds_of(run, codes).await? else {
            return Ok(None);
        };
        Ok(Some(from.start..if past_last { to.end } else { to.start }))
    }
}
