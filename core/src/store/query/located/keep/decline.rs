//! Whether a located run declines its keeps for the general match
//! ([`LocatedRun::declined`]): where that match looks one of them up for
//! less than the run's test of its rows costs. A copy index's gap run
//! weighs a set of subjects again over the rows its statistics leave it to
//! read.

use super::super::plan::sorted_slot;
use super::super::run::{LocatedRun, RunTable};
use super::super::statistics::left_rows;
use crate::error::Result;
use crate::store::VortexRdfStore;
use crate::store::indexes::StoreTable;
use crate::store::query::keep::Keep;
use crate::store::query::planner::{Question, RunLookup, decide, locates_over_any_view};
use crate::store::schema::QuadColumn;

impl LocatedRun {
    /// The question of whether the general match finds the rows `keep` on
    /// `slot` admits for less than testing the run's rows costs
    /// ([`Question::RunDecline`]), asked of a keep it looks up: one it
    /// searches, a set code by code and a range by its bounds, on the slot a
    /// sorted run sorts or on the subject of a reference run, whose rows come
    /// in the quad table's order (by subject where the store sorts it, as the
    /// general match then searches them, and as the run then searches a range
    /// itself; on another it tests the keep, so a decline costs the run's
    /// test, never more than the general match); and a set of subjects, which
    /// it locates in the base, sorted by subject, and reads there in base
    /// order. On a copy index's run, whose view the general match serves,
    /// only while it looks them up rather than pass over the `view_rows` rows
    /// of its view, the run's positions before its keeps: on a gap run the
    /// most it may hold, as the general match weighs its lookups, which check
    /// the graph only at the rows they find where that costs less than
    /// checking the run, or, weighing a set of subjects again, the run's rows
    /// in the zones its checks leave it to read
    /// ([`declined`](Self::declined)). On a copy index's gap run, a set on
    /// the slot the run sorts is weighed with the rows its searches find
    /// ([`found_rows`](Self::found_rows), `end_rows` its end codes' fewer)
    /// against the run's test of the set's span, the run's rows
    /// ([`Question::CopyGapDecline`]); several ranges there, whose rows no
    /// count tells before they are searched, are tested on their span.
    /// Several ranges it searches on any other run are weighed as the codes
    /// it searches them by, two a range ([`Keep::searched_codes`]); those of
    /// subjects on a copy index's run it passes. Any other keep the general
    /// match tests at every row, as the run does: no question. It is asked
    /// before any set or range is listed ([`keep`](Self::keep)), so never of
    /// a listed run.
    fn lookup_question(
        &self,
        store: &VortexRdfStore,
        slot: usize,
        keep: &Keep,
        view_rows: u64,
        end_rows: Option<u64>,
    ) -> Option<Question> {
        let rows = self.len();
        let subject = slot == QuadColumn::S.index();
        let (searched, copy) = match &self.table {
            RunTable::Sorted { table, .. } => (
                sorted_slot(*table, &self.codes) == Some(slot),
                *table != StoreTable::Quads,
            ),
            RunTable::Reference { .. } => (subject, false),
            RunTable::Listed { .. } => return None,
        };
        let (lookups, lookup) = match keep {
            Keep::Ranges(_) if searched && !self.checked_copy() => {
                (keep.searched_codes()?, RunLookup::Searched)
            }
            Keep::Set(codes) if searched && self.checked_copy() => {
                return Some(Question::CopyGapDecline {
                    codes: codes.len(),
                    found: self.found_rows(store, codes.len(), end_rows),
                    view_rows,
                    rows,
                });
            }
            Keep::Set(codes) if searched => (codes.len(), RunLookup::Searched),
            Keep::Range(..) if searched => (1, RunLookup::Searched),
            Keep::Set(codes) if subject => (codes.len(), RunLookup::Located),
            _ => return None,
        };
        Some(Question::RunDecline {
            lookups,
            lookup,
            copy,
            view_rows,
            rows,
        })
    }

    /// The question on which the run declines its keeps left to test,
    /// `tested`, in column order, for the general match whose view holds
    /// `view_rows` rows, if one does: that of a keep the match looks up for
    /// less than the run's test costs
    /// ([`lookup_question`](Self::lookup_question)), on a copy index's run
    /// with checks the first. A window of that match looks its keeps up
    /// first and passes the others over the rows they find, but a read of
    /// every row takes them in column order, so a keep only a pass answers,
    /// first, passes over its whole view before the lookup: as dear as the
    /// run's test on another run, dearer on that one, whose checks the view
    /// then runs at every row. `end_rows`: the fewer rows either end code
    /// holds of the set the run was narrowed to the span of.
    fn declining(
        &self,
        store: &VortexRdfStore,
        tested: &[(usize, &Keep)],
        view_rows: u64,
        end_rows: Option<u64>,
    ) -> Option<Question> {
        let weighed = match self.checked_copy() {
            true => &tested[..tested.len().min(1)],
            false => tested,
        };
        weighed
            .iter()
            .filter_map(|&(slot, keep)| {
                self.lookup_question(store, slot, keep, view_rows, end_rows)
            })
            .find(|&question| decide(question).is_lookup())
    }

    /// Whether the run declines its keeps left to test, `tested`, for the
    /// general match whose view holds `view_rows` rows
    /// ([`declining`](Self::declining)), weighed again where a copy index's
    /// gap run declines a set of subjects, which that match locates in the
    /// base, unless it locates them rather than pass over any view
    /// ([`locates_over_any_view`]): the run asks its statistics for its
    /// checks ([`ask_statistics`](Self::ask_statistics)) and weighs the set
    /// against its rows in the zones they leave it to read ([`left_rows`]),
    /// or, with no zones, its view's again; a run they leave no row tests
    /// none, so declines nothing. Those locations cost the general match the
    /// same wherever the checked rows lie, but the run's test reads no zone
    /// the statistics rule out, so where those rows gather in few zones it
    /// costs less than the run's rows price it. Asked before its keeps are
    /// set, the statistics are asked again with the keeps the run then tests
    /// where it holds a zone's rows ([`arm`](Self::arm)); a shorter run
    /// tests them row by row.
    pub(super) async fn declined(
        &mut self,
        store: &VortexRdfStore,
        tested: &[(usize, &Keep)],
        view_rows: u64,
        end_rows: Option<u64>,
    ) -> Result<bool> {
        match self.declining(store, tested, view_rows, end_rows) {
            None => return Ok(false),
            Some(Question::RunDecline {
                lookup: RunLookup::Located,
                lookups,
                ..
            }) if self.checked_copy() && !locates_over_any_view(lookups) => {}
            Some(_) => return Ok(true),
        }
        self.ask_statistics().await?;
        let positions = self.positions();
        let view_rows = self
            .zones()
            .map_or(view_rows, |zones| left_rows(zones, positions));
        Ok(self.declining(store, tested, view_rows, end_rows).is_some())
    }

    /// Whether the run is a copy index's gap run: a run of a copy index
    /// with checks, which the general match serves with its rows pending.
    fn checked_copy(&self) -> bool {
        !self.checks.is_empty()
            && matches!(self.table, RunTable::Sorted { table, .. } if table != StoreTable::Quads)
    }

    /// The rows the general match's searches of `codes` codes on the slot
    /// the run sorts find, at most the run's: where the run is a predicate's
    /// in `index:posg`, sorted by object, the predicate's rows an object by
    /// `store`'s counts of it; else the fewer rows either end code of the
    /// set holds, `end_rows`, a code; with neither, every row of the run.
    fn found_rows(&self, store: &VortexRdfStore, codes: usize, end_rows: Option<u64>) -> u64 {
        let rows = self.len();
        let predicate = match &self.table {
            RunTable::Sorted {
                table: StoreTable::Posg,
                ..
            } if sorted_slot(StoreTable::Posg, &self.codes) == Some(QuadColumn::O.index()) => {
                self.codes[QuadColumn::P.index()]
            }
            _ => None,
        };
        let counts = predicate.and_then(|p| store.predicate_stats.as_ref()?.get(p));
        let found = match (counts, end_rows) {
            (Some(counts), _) => {
                let found = u128::from(codes as u64) * u128::from(counts.rows)
                    / u128::from(counts.objects.max(1));
                u64::try_from(found).unwrap_or(u64::MAX)
            }
            (None, Some(end_rows)) => (codes as u64).saturating_mul(end_rows),
            (None, None) => rows,
        };
        found.min(rows)
    }
}
