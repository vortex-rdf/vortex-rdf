//! A probe's keeps on the located run of its pattern ([`LocatedRun::keep`]),
//! settled first by the store's bounds and taken in column order, as
//! `keep_many`'s are: each keep narrows the run by the cheapest step its slot
//! allows, as a served view's keep does (`query/served/keep.rs`). A slot the
//! pattern binds holds one code over the run, which the keep admits or not;
//! the slot the run sorts, the key after its bound prefix, is searched for
//! the keep's span, which a range, or a set of one code, fills; over a base
//! sorted by subject, which holds a subject range's rows as one run, a
//! reference run is cut to the positions listing those rows, and a copy
//! index's run that would test the range moves to them where reading them
//! costs less ([`moved_to_base`](LocatedRun::moved_to_base)), a view's read
//! taking a copy index's run only so ([`EveryRow::Passed`]); a set or range
//! on `p` or `o` that the run neither binds nor sorts is read from its codes'
//! own runs in that slot's own index (a range's as one slice of it where its
//! codes would cost more) where those cost less than the test, which a window
//! ends at its last row ([`listed`](LocatedRun::listed)), or, on a reference
//! run, by a window from where its test has cost more
//! ([`relisted`](LocatedRun::relisted)); any other keep is tested on the
//! run's rows as its blocks are read, after the run's checks by row id
//! ([`kept`](LocatedRun::kept)), where the zone maps of the table it is read
//! from class those rows, only in the zones they leave unsettled. Before any
//! keep is listed, the run declines, for the general match, its keeps left
//! to test where one of them is a keep that match looks up for less than the
//! test costs: one on the slot the run sorts, which it searches, or a set of
//! subjects, which it locates in the base, sorted by subject
//! ([`Question::RunDecline`]), on a copy index's run only while that match
//! looks the keep up rather than pass over its view (`query/served/keep.rs`).
//! On a copy index's gap run, whose view's rows that match leaves pending, it
//! checks the graph at the rows its lookups find, so a set on the slot the
//! run sorts is weighed with the rows its searches find against the run's
//! test of the rows the set spans ([`Question::CopyGapDecline`]); a set of
//! subjects, which it locates, declines as on an exact run and, unless it
//! would over any view, again over the run's rows in the zones its statistics
//! leave it to read ([`declined`](LocatedRun::declined)); and a
//! read of every row of that match takes the keeps in column order, its view
//! running them at every row under a pass before the lookup, so the keep is
//! the first in column order. The run also declines when longer than a
//! checked run is read row by row ([`GAP_ROWS`], [`Question::RunLength`]). A
//! run whose keeps are tested asks its base's statistics for them beside its
//! checks: their whole columns' bounds settle a keep for every row, and the
//! zone maps class the run's rows against the keeps left
//! (`located/statistics.rs`).
//!
//! [`GAP_ROWS`]: super::statistics::GAP_ROWS

use std::ops::Range;

use super::RunMove;
use super::column::Column;
use super::plan::{Tables, sorted_run, sorted_slot};
use super::run::{Check, CheckKind, LocatedRun, OtherReference, Rows, RunTable};
use super::statistics::{admit, gap_rows, left_rows};
use crate::Probe;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::StoreTable;
use crate::store::query::keep::{Keep, KeepTest, in_column_order};
use crate::store::query::planner::{
    Question, RunLookup, decide, locates_over_any_view, moves_to_some_base,
};
use crate::store::schema::{QuadColumn, TermCode};
use crate::zone_stats::codes::ZoneCodes;

/// A probe's keep that a [`LocatedRun`] tests on its rows as they are read
/// ([`kept`](LocatedRun::kept)).
pub(super) struct RunKeep {
    /// The slot whose codes the keep tests, `(s, p, o, g)`: one the pattern
    /// leaves free.
    pub(super) slot: usize,
    /// What a code of the slot passes to be kept.
    pub(super) test: KeepTest,
    /// The keep itself, whose codes the statistics check once the run asks
    /// them ([`codes`](Self::codes)).
    keep: Keep,
    /// The keep's bit in a zone's unsettled checks ([`keep_bit`]), which
    /// names it while the run lives, other keeps dropped or not.
    pub(super) bit: u32,
}

impl RunKeep {
    /// The keep's bit as a class's unsettled bits hold it (`1 << bit`): 0
    /// for a bit past them, which no zone classes.
    pub(super) fn mask(&self) -> u32 {
        1u32.checked_shl(self.bit).unwrap_or(0)
    }

    /// The keep's codes, as the zone maps check them: worked out when the
    /// run asks its statistics, so a run that never does costs no pass over
    /// a set's codes.
    pub(super) fn codes(&self) -> ZoneCodes {
        self.keep.zone_codes()
    }
}

/// The bit of the `at`th keep a run tests, in a zone's unsettled checks:
/// past the bits of the run's checks, which are their slots'.
pub(super) fn keep_bit(at: usize) -> u32 {
    let at = u32::try_from(at).unwrap_or(u32::MAX);
    (QuadColumn::ALL.len() as u32).saturating_add(at)
}

/// What a block's rows are tested for at their row ids once the run's
/// positional checks kept them ([`kept`](LocatedRun::kept)), each read at
/// the rows the tests before it left: a check by row id, of the quad
/// table's column or listed by the other reference's run of its code, or a
/// keep left to test.
#[derive(Clone, Copy)]
pub(super) enum RowTest<'a> {
    ById(&'a Check, Option<&'a OtherReference>),
    Keep(&'a RunKeep),
}

/// Who answers a read of every row of a reference run that would test a
/// keep at every row ([`keep`](LocatedRun::keep)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EveryRow {
    /// The run, testing the keep: a probe's read, which nothing else
    /// answers.
    Tested,
    /// The caller's pass over the run's ids, which costs less: a view's
    /// read, which keeps the base's rows, so a run of another sorted table
    /// left in its own order declines.
    Passed,
}

/// What a run makes of a probe's keeps ([`keep`](LocatedRun::keep)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RunKept {
    /// Declined for the general match, by the store and the keeps alone.
    Declined,
    /// Narrowed by the keeps, a set or range listed, and any keep left to
    /// test set up at the run's rows.
    Kept,
    /// A read of every row left to the caller's pass ([`EveryRow::Passed`])
    /// before the run's test of the keeps left is set up.
    Passed,
}

/// How a search of the run applies a keep on a free slot
/// ([`searched`](LocatedRun::searched)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Search {
    /// The run narrowed to exactly the rows the keep admits: a range's, or
    /// a set of one code's, on the slot it sorts; a subject range's, on a
    /// reference run cut to them.
    Applied,
    /// The run narrowed to a set's span, the set left to test on it; its end
    /// codes hold `end_rows` rows at the fewer.
    Spanned { end_rows: u64 },
    /// The run as it was, the keep left to test on it: one the run does not
    /// search, or whose search a chunk declined.
    Unsearched,
}

impl RowTest<'_> {
    /// The test's bit as a class's unsettled bits hold it: a check's slot's,
    /// a keep's own ([`RunKeep::mask`]).
    pub(super) fn mask(self) -> u32 {
        match self {
            RowTest::ById(check, _) => 1 << check.slot,
            RowTest::Keep(keep) => keep.mask(),
        }
    }
}

impl LocatedRun {
    /// The run narrowed by `probe`'s keeps, planned together as
    /// [`keep_many`](VortexRdfStore::keep_many) plans a list: settled first
    /// by `store`'s bounds ([`settled_keeps`](VortexRdfStore::settled_keeps)),
    /// a keep holding none of its codes leaving no row before any other is
    /// searched and one holding every code dropped, then taken in column
    /// order ([`in_column_order`]) and applied ([`applied`](Self::applied)):
    /// a keep on a bound slot leaves the run as it is or no row, by the
    /// bound code alone; one the run searches narrows it to the keep's span
    /// by binary search ([`searched`](Self::searched)), which applies a
    /// range, or a set of one code, whole on the slot it sorts, and a
    /// subject range on a reference run over a base sorted by subject. A
    /// copy index's run that would test a subject range moves to the quad
    /// table's rows of it instead, where reading them costs less, and its
    /// keeps apply again there ([`moved_to_base`](Self::moved_to_base)). A
    /// view's read (`every_row` [`EveryRow::Passed`]) declines a run of
    /// another sorted table left in that table's order, whose rows are not
    /// the base's. It then declines, for the general match, a run left with
    /// a keep that match looks up for less (a copy index's run with checks,
    /// its first, a set of subjects there weighed again once its statistics
    /// are read: [`declined`](Self::declined)), or longer than a checked run
    /// is read row by row ([`gap_rows`]): decided before any listing, by the
    /// store and the probe alone, never by its window. A run that
    /// answers turns a set or range on `p` or `o` it neither binds nor sorts
    /// into the rows its codes, or a range's slice, list in `store`'s own
    /// index of that slot ([`listed`](Self::listed)), where they cost less
    /// than the test of the rows the probe's window reaches (all of them
    /// without a limit, none for a window taking no row), or, a reference
    /// run, leaves one a window passes up for the window to list once its
    /// test costs more ([`relisted`](Self::relisted)). Every other keep is
    /// left to test on the run's rows as its blocks are read
    /// ([`kept`](Self::kept)), the statistics, asked when a read first needs
    /// them, deciding the run's checks and those keeps ([`arm`](Self::arm)),
    /// as they decide a listed run's. A read of every row of a reference run
    /// left with a keep to test is left first, where `every_row` passes it,
    /// but on a run cut to a subject range's rows, whose test reads those
    /// rows alone.
    pub(super) async fn keep(
        &mut self,
        store: &VortexRdfStore,
        probe: &Probe,
        every_row: EveryRow,
    ) -> Result<RunKept> {
        let view = self.positions();
        let ordered = in_column_order(&probe.keeps);
        let Some(keeps) = store.settled_keeps(&ordered) else {
            self.clear_rows();
            return Ok(RunKept::Kept);
        };
        let (mut tested, mut end_rows) = self.applied(store, keeps.iter()).await?;
        if self.moved_to_base(store, &tested).await? {
            // A move binds no slot, so the keeps on bound slots, applied
            // before it, hold of its rows too. Gathered first: a filter
            // held across the searches' awaits would leave the future not
            // `Send`.
            let free: Vec<_> = keeps
                .iter()
                .filter(|(column, _)| self.codes[column.index()].is_none())
                .collect();
            (tested, end_rows) = self.applied(store, free).await?;
        }
        let rows = self.len();
        // A view keeps the base's rows: a run of another sorted table, left
        // in that table's order, answers none of its reads.
        if every_row == EveryRow::Passed
            && rows > 0
            && matches!(self.table, RunTable::Sorted { table, .. } if table != StoreTable::Quads)
        {
            return Ok(RunKept::Declined);
        }
        if tested.is_empty() || rows == 0 {
            return Ok(RunKept::Kept);
        }
        if decide(Question::RunLength {
            rows,
            gap_rows: gap_rows(),
        })
        .is_lookup()
            || self
                .declined(store, &tested, view.end - view.start, end_rows)
                .await?
        {
            observe!(LocatedKeepDeclined);
            return Ok(RunKept::Declined);
        }
        // A run lists one keep at most, and is then a listed run. A window
        // taking no row reads none of the run, which no listing beats.
        let narrowed = self.positions() != view;
        if probe.limit != Some(0)
            && let Some(at) = self.listed(store, &tested, probe.reach(), narrowed).await?
        {
            tested.remove(at);
        }
        let rows = self.len();
        let tests_rows = !tested.is_empty() && rows > 0;
        // A run cut to a subject range's rows tests them alone, where the
        // pass would read every id of the run.
        if tests_rows
            && every_row == EveryRow::Passed
            && probe.limit.is_none()
            && matches!(self.table, RunTable::Reference { span: None, .. })
        {
            return Ok(RunKept::Passed);
        }
        if tests_rows {
            observe!(LocatedKeepTested(rows));
            let rows = usize::try_from(rows).unwrap_or(usize::MAX);
            self.keeps = tested
                .into_iter()
                .enumerate()
                .map(|(at, (slot, keep))| RunKeep {
                    slot,
                    test: keep.test(rows),
                    keep: keep.clone(),
                    bit: keep_bit(at),
                })
                .collect();
        }
        // Armed for its keeps, or, listed, as the run of another table it
        // now is, whose graph it checks by row id.
        if let Some(tables) = Tables::of(store) {
            self.arm(&tables);
        }
        Ok(RunKept::Kept)
    }

    /// The run narrowed by the settled `keeps` that need no test, in order,
    /// while it holds a row: a keep on a bound slot leaves the run or none
    /// by the bound code, and one the run searches narrows it to the keep's
    /// span ([`searched`](Self::searched)). The keeps left to test, each
    /// beside its slot, and the fewer rows either end code holds of the
    /// first set the run was narrowed to the span of ([`Search::Spanned`]),
    /// which weigh the general match's searches of it where the run weighs
    /// that set ([`declining`](Self::declining)).
    async fn applied<'k>(
        &mut self,
        store: &VortexRdfStore,
        keeps: impl IntoIterator<Item = &'k (QuadColumn, Keep)>,
    ) -> Result<(Vec<(usize, &'k Keep)>, Option<u64>)> {
        let mut tested = Vec::new();
        let mut end_rows = None;
        for (column, keep) in keeps {
            if self.len() == 0 {
                break;
            }
            let slot = column.index();
            if let Some(code) = self.codes[slot] {
                observe!(LocatedKeepPinned);
                if !keep.admits(code) {
                    self.clear_rows();
                }
                continue;
            }
            match self.searched(store, slot, keep).await? {
                Search::Applied => continue,
                Search::Spanned { end_rows: rows } => end_rows = end_rows.or(Some(rows)),
                Search::Unsearched => {}
            }
            tested.push((slot, keep));
        }
        Ok((tested, end_rows))
    }

    /// Whether the run, a sorted table's left to test a subject range among
    /// `tested`, moved to the quad table's rows of the range: over a base
    /// sorted by subject, which holds them as one run, found by two
    /// searches ([`subject_rows`]), where checking the pattern's bound slots
    /// at those rows costs less than testing the range at the run's
    /// ([`Question::RunToBase`]). The moved run is the quad table's run of
    /// those rows, checked there against every bound slot ([`sorted_run`])
    /// and admitted as a planned run is ([`admit`]), its rows in base order:
    /// one longer than [`gap_rows`] that its zones leave to check row by
    /// row is not taken. Its keeps on free slots are to apply again, the
    /// range then searched. A run that sorts the subject has already
    /// searched the range (it is left to test only where a chunk declined)
    /// and stays, as does one too short to move to any rows of the quad
    /// table ([`moves_to_some_base`]), which is not searched for them.
    /// Decided by the store and the keeps alone, never by a window.
    async fn moved_to_base(
        &mut self,
        store: &VortexRdfStore,
        tested: &[(usize, &Keep)],
    ) -> Result<bool> {
        let subject = QuadColumn::S.index();
        if !self.may_move_to_base(store) {
            return Ok(false);
        }
        let Some(range) = tested.iter().find_map(|&(slot, keep)| match keep {
            Keep::Range(lo, hi) if slot == subject => Some([*lo, *hi]),
            _ => None,
        }) else {
            return Ok(false);
        };
        // A located run's base has its tables (`located_run`), the quad
        // table first.
        let Some(tables) = Tables::of(store) else {
            return Ok(false);
        };
        let Some(moved) = moved_run(self.codes, range, self.len(), &tables).await? else {
            return Ok(false);
        };
        *self = moved;
        Ok(true)
    }

    /// Whether the run may move to the quad table's rows of a subject range
    /// ([`moved_to_base`](Self::moved_to_base)), by the store and the run
    /// alone, nothing read: a sorted table's run that does not sort the
    /// subject, long enough to move to some rows of the quad table
    /// ([`moves_to_some_base`]), over a base sorted by subject.
    pub(super) fn may_move_to_base(&self, store: &VortexRdfStore) -> bool {
        let RunTable::Sorted { table, .. } = &self.table else {
            return false;
        };
        sorted_slot(*table, &self.codes) != Some(QuadColumn::S.index())
            && moves_to_some_base(self.len())
            && store.quads.subject_sorted()
    }

    /// Of a block's `rows`, which passed the run's positional checks and the
    /// keeps its positions' zones class (`zoned`, their bits), those its
    /// checks by row id and every other keep left to test
    /// ([`keep`](Self::keep)) pass, in order ([`RowTest`]): by the zones of
    /// the rows they are read at where the statistics class them
    /// ([`kept_by_zones`](Self::kept_by_zones)), else each test's slot read
    /// at the rows the tests before it left ([`tested`](Self::tested)).
    /// With no test left, `rows` as they are.
    pub(super) async fn kept(&self, rows: Rows, zoned: u32) -> Result<Rows> {
        let checks = self.checks.iter().filter_map(|check| match &check.kind {
            CheckKind::ById { other } => Some(RowTest::ById(check, other.as_ref())),
            CheckKind::Positional { .. } => None,
        });
        let keeps = self.keeps.iter().filter(|keep| keep.mask() & zoned == 0);
        // Collected: an iterator of them held across the reads would leave
        // the read's future short of `Send`.
        let tests: Vec<RowTest> = checks.chain(keeps.map(RowTest::Keep)).collect();
        if tests.is_empty() {
            return Ok(rows);
        }
        match self.row_zones() {
            // Boxed: its state would otherwise enlarge every read's future.
            Some(zones) => Box::pin(self.kept_by_zones(zones, rows, &tests)).await,
            None => self.tested(rows, &tests).await,
        }
    }

    /// Of `rows`, those every test of `tests` passes, in order: each test's
    /// slot read at the rows the tests before it left.
    pub(super) async fn tested(&self, mut rows: Rows, tests: &[RowTest<'_>]) -> Result<Rows> {
        for &test in tests {
            if rows.is_empty() {
                break;
            }
            rows = Rows::Ids(match test {
                RowTest::ById(check, other) => self.by_id(check, other, rows.into_ids()).await?,
                RowTest::Keep(keep) => {
                    // A keep's slot is free (`keep` applies one on a bound
                    // slot), so its codes are read from the table's column,
                    // not through `column`: every read of a run calls that,
                    // and a third caller would have it called out of line on
                    // all of them.
                    let column = &self.table.columns()[keep.slot];
                    observe!(LocatedKeepRead(rows.len()));
                    let codes = match &rows {
                        Rows::Run(run) => column.read(run.clone()).await?,
                        Rows::Ids(ids) => column.take(ids).await?,
                    };
                    let mut ids = rows.into_ids();
                    // One code a row, in the rows' order.
                    ids.truncate(codes.len());
                    keep.test.retain(&mut ids, |at, _| codes[at]);
                    ids
                }
            });
        }
        Ok(rows)
    }

    /// The question of whether the general match finds the rows `keep` on
    /// `slot` admits for less than testing the run's rows costs
    /// ([`Question::RunDecline`]), asked of a keep it looks up: one it
    /// searches, a set code by code and a range by its bounds, on the slot a
    /// sorted run sorts or on the subject of a reference run, whose rows
    /// come in the quad table's order (by subject where the store sorts it,
    /// as the general match then searches them, and as the run then searches
    /// a range itself; on another it tests the keep, so a decline costs the
    /// run's test, never more than the general match); and a set of
    /// subjects, which it locates in the base, sorted by subject, and reads
    /// there in base order. On a copy index's run, whose view the general
    /// match serves, only while it looks them up rather than pass over the
    /// `view_rows` rows of its view, the run's positions before its keeps:
    /// on a gap run the most it may hold, as the general match weighs its
    /// lookups, which check the graph only at the rows they find where that
    /// costs less than checking the run, or, weighing a set of subjects
    /// again, the run's rows in the zones its checks leave it to read
    /// ([`declined`](Self::declined)). On a copy index's gap run, a set on
    /// the slot the run sorts is weighed with the rows its searches find
    /// ([`found_rows`](Self::found_rows), `end_rows` its end codes' fewer)
    /// against the run's test of the set's span, the run's rows
    /// ([`Question::CopyGapDecline`]). Any other keep the general match
    /// tests at every row, as the run does: no question. It is asked before
    /// any set or range is listed ([`keep`](Self::keep)), so never of a
    /// listed run.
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
    async fn declined(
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

    /// How searching the run applies `keep` on `slot` ([`Search`]): on the
    /// slot a sorted run sorts, the run is narrowed to the keep's span, from
    /// the first row holding its first code to the last holding its last
    /// ([`span`](Self::span)), which holds exactly the rows a range, or a
    /// set of one code, admits, and a wider set is left to test on it; a
    /// reference run over a base sorted by subject is cut to a subject
    /// range's rows ([`cut`](Self::cut)), which applies it whole. Any other
    /// keep, or one whose search a chunk declines, is left to test on the
    /// run as it is.
    async fn searched(
        &mut self,
        store: &VortexRdfStore,
        slot: usize,
        keep: &Keep,
    ) -> Result<Search> {
        if matches!(self.table, RunTable::Reference { .. }) {
            return Ok(match self.cut(store, slot, keep).await? {
                true => Search::Applied,
                false => Search::Unsearched,
            });
        }
        let Some((span, end_rows)) = self.span(slot, keep).await? else {
            return Ok(Search::Unsearched);
        };
        observe!(LocatedKeepSearched);
        self.narrow(span);
        Ok(match keep {
            Keep::Set(codes) if codes.len() != 1 => Search::Spanned { end_rows },
            Keep::Set(..) | Keep::Range(..) => Search::Applied,
        })
    }

    /// The run's positions from the first holding `keep`'s first code to the
    /// last holding its last, found by binary search in `slot`'s column,
    /// where the run is a sorted table's and `slot` the key after its bound
    /// prefix ([`sorted_slot`]): a range's `lo..hi`, a set's first code to
    /// its last; with the fewer rows either end code holds. `None` where the
    /// run does not sort `slot`, or a chunk declines a search.
    async fn span(&self, slot: usize, keep: &Keep) -> Result<Option<(Range<u64>, u64)>> {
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
                _ => return Ok(Some((run.start..run.start, 0))),
            },
        };
        let Some([from, to]) = columns[slot].bounds_of(run, codes).await? else {
            return Ok(None);
        };
        let end_rows = from
            .end
            .saturating_sub(from.start)
            .min(to.end.saturating_sub(to.start));
        let span = from.start..if past_last { to.end } else { to.start };
        Ok(Some((span, end_rows)))
    }

    /// Whether the run, a reference run, is cut to the quad table's rows of
    /// `keep` on `slot`, a subject range over a base sorted by subject,
    /// which applies it whole: the rows, one run of the base found by two
    /// searches ([`subject_rows`]), and the run's positions listing them,
    /// found by two more in its row ids, which ascend. The run keeps the
    /// rows as its span, which a set or range listed from its other
    /// reference index is cut to as well ([`RunTable::Reference`]), each
    /// cut's within the last's. `false` for any other keep, or one whose
    /// search a chunk declines.
    async fn cut(&mut self, store: &VortexRdfStore, slot: usize, keep: &Keep) -> Result<bool> {
        let subject = QuadColumn::S.index();
        let (
            RunTable::Reference {
                rid, quads, span, ..
            },
            &Keep::Range(lo, hi),
        ) = (&self.table, keep)
        else {
            return Ok(false);
        };
        if slot != subject || !store.quads.subject_sorted() {
            return Ok(false);
        }
        let Some(rows) = subject_rows(&quads[subject], [lo, hi]).await? else {
            return Ok(false);
        };
        let ids = rid.bounds_of(self.positions(), [rows.start, rows.end]);
        let Some([from, to]) = ids.await? else {
            return Ok(false);
        };
        let rows = match span {
            Some(span) => shared(span, &rows),
            None => rows,
        };
        observe!(LocatedKeepSearched);
        self.narrow(from.start..to.start);
        if let RunTable::Reference { span, .. } = &mut self.table {
            *span = Some(rows);
        }
        Ok(true)
    }
}

/// The rows `a` and `b` share: none, at the later start, where they share
/// none.
fn shared(a: &Range<u64>, b: &Range<u64>) -> Range<u64> {
    let start = a.start.max(b.start);
    start..a.end.min(b.end).max(start)
}

/// The quad table's run of the rows of the subject range `range` in
/// `tables`' base, where a run of `run_rows` rows moves to them
/// ([`moving_rows`]): checked there against every bound slot of `codes`
/// and admitted as a planned run is ([`moved_run_at`]), its rows in base
/// order. Decided by the store and the range alone, so a run whose rows are
/// known asks it unlocated
/// ([`run_move_now`](VortexRdfStore::run_move_now)). `None` where the run
/// stays: a chunk declines a search, the move costs more, or the moved run
/// is not admitted.
pub(super) async fn moved_run(
    codes: [Option<TermCode>; 4],
    range: [TermCode; 2],
    run_rows: u64,
    tables: &Tables<'_>,
) -> Result<Option<LocatedRun>> {
    let Some(rows) = moving_rows(range, run_rows, tables).await? else {
        return Ok(None);
    };
    moved_run_at(codes, rows, tables).await
}

/// The quad table's run of `rows`, found for a move ([`moving_rows`]),
/// checked against every bound slot of `codes` ([`sorted_run`]) and
/// admitted as a planned run is ([`admit`]): `None` where it is not.
pub(super) async fn moved_run_at(
    codes: [Option<TermCode>; 4],
    rows: Range<u64>,
    tables: &Tables<'_>,
) -> Result<Option<LocatedRun>> {
    let Some(quads) = tables.sorted(0) else {
        return Ok(None);
    };
    // The quad table's run, led by no bound slot.
    admit(sorted_run(codes, 0, 0, quads, rows), tables).await
}

/// The quad table's rows of the subject range `range` in `tables`' base,
/// sorted by subject, found by two searches ([`subject_rows`]), where
/// checking a run's bound slots at those rows costs less than testing the
/// range at the run's `run_rows` rows ([`Question::RunToBase`]). `None`
/// where the run stays: the base has no quad table to search, a chunk
/// declines a search, or the move costs more.
async fn moving_rows(
    range: [TermCode; 2],
    run_rows: u64,
    tables: &Tables<'_>,
) -> Result<Option<Range<u64>>> {
    let Some(quads) = tables.sorted(0) else {
        return Ok(None);
    };
    let Some(rows) = subject_rows(&quads[QuadColumn::S.index()], range).await? else {
        return Ok(None);
    };
    Ok(moving(rows, run_rows))
}

/// [`moving_rows`] told now, where the base's subject column searches for
/// the range's rows read nothing (in memory, or a file's chunks they need
/// already fetched): the run stays, or moves to the rows found
/// ([`RunMove::To`]), searched and asked of the planner once, as
/// [`moving_rows`] does. [`RunMove::Unsearched`] where a search needs a
/// chunk not fetched yet.
pub(super) fn moving_now(range: [TermCode; 2], run_rows: u64, tables: &Tables<'_>) -> RunMove {
    let Some(quads) = tables.sorted(0) else {
        return RunMove::Stays;
    };
    let subjects = &quads[QuadColumn::S.index()];
    let mut bounds = [0; 2];
    for (bound, code) in bounds.iter_mut().zip(range) {
        match subjects.lower_bound_now(code) {
            Some(Some(row)) => *bound = row,
            // A chunk declines the search: the run stays.
            Some(None) => return RunMove::Stays,
            None => return RunMove::Unsearched { range, run_rows },
        }
    }
    match moving(bounds[0]..bounds[1], run_rows) {
        Some(rows) => RunMove::To(rows),
        None => RunMove::Stays,
    }
}

/// `rows`, the quad table's of a subject range, where a run of `run_rows`
/// rows moves to them ([`Question::RunToBase`]); `None` where it stays.
fn moving(rows: Range<u64>, run_rows: u64) -> Option<Range<u64>> {
    let base_rows = rows.end - rows.start;
    decide(Question::RunToBase {
        base_rows,
        rows: run_rows,
    })
    .is_lookup()
    .then_some(rows)
}

/// The quad table's rows whose subjects range over `lo..hi`, one run of a
/// base sorted by subject, found by binary search in its subject column
/// `subjects`: from the first row holding `lo` or a later code to the first
/// holding `hi` or a later one. `None` where a chunk declines a search.
async fn subject_rows(subjects: &Column, [lo, hi]: [TermCode; 2]) -> Result<Option<Range<u64>>> {
    let Some(from) = subjects.lower_bound(lo).await? else {
        return Ok(None);
    };
    let Some(to) = subjects.lower_bound(hi).await? else {
        return Ok(None);
    };
    Ok(Some(from..to))
}
