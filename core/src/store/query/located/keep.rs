//! A probe's keeps on the located run of its pattern
//! ([`LocatedRun::keep`]): each keep narrows the run by the cheapest step
//! its slot allows, as a served view's keep does (`query/served/keep.rs`).
//! A slot the pattern binds holds one code over the run, which the keep
//! admits or not; the slot the run sorts, the key after its bound prefix,
//! is searched for the keep's span, which a range, or a set of one code,
//! fills; a set on the other reference slot of a reference run is read from
//! its codes' own runs where those cost less than the test, which a window
//! ends at its last row ([`listed`](LocatedRun::listed)); any other keep is
//! tested on the run's rows as its blocks are read
//! ([`kept`](LocatedRun::kept)). Before any set is listed, the run
//! declines, for the general match, a keep that match looks up for less
//! than the test costs: one on the slot the run sorts, which it searches,
//! or a set of subjects, which it locates in the base, sorted by subject
//! ([`lookups_cost_less`]). So does a run longer than a checked run is read
//! row by row ([`GAP_ROWS`]). A run whose keeps are tested still has its
//! checks decided by its base's statistics, but counts the rows it reads: a
//! zone's count is of the checks alone.
//!
//! [`GAP_ROWS`]: super::statistics::GAP_ROWS

use std::ops::Range;

use super::plan::sorted_slot;
use super::run::{LocatedRun, Rows, RunTable};
use super::statistics::gap_rows;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::query::keep::cost::{LOCATED_TEST_ROWS, SEARCHED_TEST_ROWS, lookups_cost_less};
use crate::store::query::keep::{Keep, KeepTest};
use crate::store::schema::QuadColumn;

/// A probe's keep that a [`LocatedRun`] tests on its rows as they are read
/// ([`kept`](LocatedRun::kept)).
pub(super) struct RunKeep {
    /// The slot whose codes the keep tests, `(s, p, o, g)`: one the pattern
    /// leaves free.
    slot: usize,
    test: KeepTest,
}

impl LocatedRun {
    /// The run narrowed by `keeps`: an empty keep leaves no row; a keep on
    /// a bound slot leaves the run as it is or no row, by the bound code
    /// alone; one on the slot the run sorts narrows it to the keep's span
    /// by binary search ([`searched`](Self::searched)), which applies a
    /// range, or a set of one code, whole. `false` then declines, for the
    /// general match, a run left with a keep that match looks up for less
    /// ([`looked_up`](Self::looked_up)), or longer than a checked run is
    /// read row by row ([`gap_rows`]): decided before any listing, by the
    /// store and the probe alone, never by its window. A run that answers
    /// turns a set on the other reference slot of a reference run into the
    /// rows its codes list in `store`'s index of that slot
    /// ([`listed`](Self::listed)), where they cost less than the test of
    /// the rows a window reaching `reach` of the run's matches reads
    /// (`usize::MAX`: all of them). Every other keep is left to test on the
    /// run's rows as its blocks are read ([`kept`](Self::kept)), the
    /// statistics still deciding the run's checks.
    pub(super) async fn keep(
        &mut self,
        store: &VortexRdfStore,
        keeps: &[(QuadColumn, Keep)],
        reach: usize,
    ) -> Result<bool> {
        let mut tested = Vec::new();
        for (column, keep) in keeps {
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
        if rows > gap_rows()
            || tested
                .iter()
                .any(|&(slot, keep)| self.looked_up(slot, keep, rows))
        {
            observe!(LocatedKeepDeclined);
            return Ok(false);
        }
        let mut left = Vec::with_capacity(tested.len());
        for (slot, keep) in tested {
            if !self.listed(store, slot, keep, reach).await? {
                left.push((slot, keep));
            }
        }
        let (tested, rows) = (left, self.len());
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
    /// less than testing the run's `rows` rows costs
    /// ([`lookups_cost_less`]): a keep it searches, a set code by code and a
    /// range by its bounds ([`SEARCHED_TEST_ROWS`] each), on the slot a
    /// sorted run sorts or on the subject of a reference run, whose rows come
    /// in the quad table's order (by subject where the store sorts it, as
    /// the general match then searches them; on another it tests the keep,
    /// so a decline costs the run's test, never more than the general
    /// match); and a set of subjects, which it locates in the base, sorted
    /// by subject ([`LOCATED_TEST_ROWS`] a code). Any other keep it tests at
    /// every row, as the run does. It is asked before any set is listed
    /// ([`keep`](Self::keep)), so never of a listed run.
    fn looked_up(&self, slot: usize, keep: &Keep, rows: u64) -> bool {
        let subject = slot == QuadColumn::S.index();
        let searched = match &self.table {
            RunTable::Sorted { table, .. } => sorted_slot(*table, &self.codes) == Some(slot),
            RunTable::Reference { .. } => subject,
            RunTable::Listed { .. } => return false,
        };
        let (lookups, per_lookup) = match keep {
            Keep::Set(codes) if searched => (codes.len(), SEARCHED_TEST_ROWS),
            Keep::Range(..) if searched => (1, SEARCHED_TEST_ROWS),
            Keep::Set(codes) if subject => (codes.len(), LOCATED_TEST_ROWS),
            _ => return false,
        };
        lookups_cost_less(lookups, per_lookup, rows)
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
