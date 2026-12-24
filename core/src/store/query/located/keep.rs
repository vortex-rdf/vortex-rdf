//! A probe's keeps on the located run of its pattern
//! ([`LocatedRun::keep`]), settled first by the store's bounds and taken in
//! column order, as `keep_many`'s are: each keep narrows the run by the
//! cheapest step its slot allows, as a served view's keep does
//! (`query/served/keep.rs`).
//! A slot the pattern binds holds one code over the run, which the keep
//! admits or not; the slot the run sorts, the key after its bound prefix,
//! is searched for the keep's span, which a range, or a set of one code,
//! fills; a set on `p` or `o` that the run neither binds nor sorts is read
//! from its codes' own runs in that slot's own index where those cost less
//! than the test, which a window ends at its last row
//! ([`listed`](LocatedRun::listed)), or, on a reference run, by a window
//! from where its test has cost more ([`relisted`](LocatedRun::relisted));
//! any other keep is tested on the run's rows as its blocks are read, after
//! the run's checks by row id ([`kept`](LocatedRun::kept)), where the zone
//! maps of the table it is read from class those rows, only in the zones
//! they leave unsettled.
//! Before any set is listed, the run
//! declines, for the general match, its keeps left to test where one of
//! them is a keep that match looks up for less than the test costs: one on
//! the slot the run sorts, which it searches, or a set of subjects, which
//! it locates in the base, sorted by subject ([`Question::RunDecline`]), on
//! a copy index's run only while that match looks the keep up rather than
//! pass over its view (`query/served/keep.rs`). On a copy index's gap run,
//! whose view's rows that match leaves pending, it checks the graph at the
//! rows its lookups find, so a set on the slot the run sorts is weighed
//! with the rows its searches find against the run's test of the rows the
//! set spans ([`Question::CopyGapDecline`]); and a read of every row of
//! that match takes the keeps in column order, its view running them at
//! every row under a pass before the lookup, so the keep is the first in
//! column order. The run also declines when longer than a checked run is
//! read row by row ([`GAP_ROWS`], [`Question::RunLength`]). A run whose keeps
//! are tested asks its base's statistics for them beside its checks: their
//! whole columns' bounds settle a keep for every row, and the zone maps
//! class the run's rows against the keeps left (`located/statistics.rs`).
//!
//! [`GAP_ROWS`]: super::statistics::GAP_ROWS

use std::ops::Range;

use super::plan::{Tables, sorted_slot};
use super::run::{Check, CheckKind, LocatedRun, OtherReference, Rows, RunTable};
use super::statistics::gap_rows;
use crate::Probe;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::StoreTable;
use crate::store::query::keep::{Keep, KeepTest, in_column_order};
use crate::store::query::planner::{Question, RunLookup, decide};
use crate::store::schema::QuadColumn;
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
    /// The caller's pass over the run's ids, which costs less: a
    /// by-reference view's read.
    Passed,
}

/// What a run makes of a probe's keeps ([`keep`](LocatedRun::keep)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RunKept {
    /// Declined for the general match, by the store and the keeps alone.
    Declined,
    /// Narrowed by the keeps, a set listed, and any keep left to test set
    /// up at the run's rows.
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
    /// a set of one code's.
    Applied,
    /// The run narrowed to a set's span, the set left to test on it; its end
    /// codes hold `end_rows` rows at the fewer.
    Spanned { end_rows: u64 },
    /// The run as it was, the keep left to test on it: its slot is not the
    /// one the run sorts, or a chunk declined the search.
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
    /// order ([`in_column_order`]). A keep on a bound slot leaves the run as
    /// it is or no row, by the bound code alone; one on the slot the run
    /// sorts narrows it to the keep's
    /// span by binary search ([`searched`](Self::searched)), which applies
    /// a range, or a set of one code, whole. `false` then declines, for the
    /// general match, a run left with a keep that match looks up for less
    /// (a copy index's run with checks, its first: [`declines`](Self::declines)),
    /// or longer than a checked run is read row by row ([`gap_rows`]): decided before any listing,
    /// by the store and the probe alone, never by its window. A run that
    /// answers turns a set on `p` or `o` it neither binds nor sorts into the
    /// rows its codes list in `store`'s own index of that slot
    /// ([`listed`](Self::listed)), where they cost less than the test of
    /// the rows the probe's window reaches (all of them without a limit,
    /// none for a window taking no row), or, a reference run, leaves one a
    /// window passes up for the window to list once its test costs more
    /// ([`relisted`](Self::relisted)). Every other keep is left to test on
    /// the run's rows as its blocks are read ([`kept`](Self::kept)), the
    /// statistics, asked when a read first needs them, deciding the run's
    /// checks and those keeps ([`arm`](Self::arm)), as they decide a listed
    /// run's. A read of every row of a reference run left with a keep to
    /// test is left first, where `every_row` passes it.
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
        let mut tested = Vec::new();
        // The fewer rows either end code holds of the first set whose span
        // the run was narrowed to, which weigh the general match's searches
        // of it where the run weighs that set (`declines`).
        let mut end_rows = None;
        for (column, keep) in keeps.iter() {
            if self.len() == 0 {
                return Ok(RunKept::Kept);
            }
            let slot = column.index();
            if let Some(code) = self.codes[slot] {
                observe!(LocatedKeepPinned);
                if !keep.admits(code) {
                    self.clear_rows();
                }
                continue;
            }
            match self.searched(slot, keep).await? {
                Search::Applied => continue,
                Search::Spanned { end_rows: rows } => end_rows = end_rows.or(Some(rows)),
                Search::Unsearched => {}
            }
            tested.push((slot, keep));
        }
        let rows = self.len();
        if tested.is_empty() || rows == 0 {
            return Ok(RunKept::Kept);
        }
        if decide(Question::RunLength {
            rows,
            gap_rows: gap_rows(),
        })
        .is_lookup()
            || self.declines(store, &tested, view.end - view.start, end_rows)
        {
            observe!(LocatedKeepDeclined);
            return Ok(RunKept::Declined);
        }
        // A run lists one set at most, and is then a listed run. A window
        // taking no row reads none of the run, which no listing beats.
        let narrowed = self.positions() != view;
        if probe.limit != Some(0)
            && let Some(at) = self.listed(store, &tested, probe.reach(), narrowed).await?
        {
            tested.remove(at);
        }
        let rows = self.len();
        let tests_rows = !tested.is_empty() && rows > 0;
        if tests_rows
            && every_row == EveryRow::Passed
            && probe.limit.is_none()
            && matches!(self.table, RunTable::Reference { .. })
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

    /// Whether the general match finds the rows `keep` on `slot` admits for
    /// less than testing the run's `rows` rows costs
    /// ([`Question::RunDecline`]): a keep it searches, a set code by code and
    /// a range by its bounds, on the slot a sorted run sorts or on the
    /// subject of a reference run, whose rows come in the quad table's order
    /// (by subject where the store sorts it, as the general match then
    /// searches them; on another it tests the keep, so a decline costs the
    /// run's test, never more than the general match); and a set of
    /// subjects, which it locates in the base, sorted by subject, and reads
    /// there in base order. On a copy index's run, whose view the general
    /// match serves, only while it looks them up rather than pass over the
    /// `view_rows` rows of its view, the run's positions before its keeps:
    /// on a gap run the most it may hold, as the general match weighs its
    /// lookups, which check the graph only at the rows they find where that
    /// costs less than checking the run. On a copy index's gap run, a set on
    /// the slot the run sorts is weighed with the rows its searches find
    /// ([`found_rows`](Self::found_rows), `end_rows` its end codes' fewer)
    /// against the run's test of the set's span, the run's rows
    /// ([`Question::CopyGapDecline`]). Any other
    /// keep it tests at every row, as the run does. It is asked before any
    /// set is listed ([`keep`](Self::keep)), so never of a listed run.
    fn looked_up(
        &self,
        store: &VortexRdfStore,
        slot: usize,
        keep: &Keep,
        view_rows: u64,
        end_rows: Option<u64>,
    ) -> bool {
        let rows = self.len();
        let subject = slot == QuadColumn::S.index();
        let (searched, copy) = match &self.table {
            RunTable::Sorted { table, .. } => (
                sorted_slot(*table, &self.codes) == Some(slot),
                *table != StoreTable::Quads,
            ),
            RunTable::Reference { .. } => (subject, false),
            RunTable::Listed { .. } => return false,
        };
        let (lookups, lookup) = match keep {
            Keep::Set(codes) if searched && self.checked_copy() => {
                return decide(Question::CopyGapDecline {
                    codes: codes.len(),
                    found: self.found_rows(store, codes.len(), end_rows),
                    view_rows,
                    rows,
                })
                .is_lookup();
            }
            Keep::Set(codes) if searched => (codes.len(), RunLookup::Searched),
            Keep::Range(..) if searched => (1, RunLookup::Searched),
            Keep::Set(codes) if subject => (codes.len(), RunLookup::Located),
            _ => return false,
        };
        decide(Question::RunDecline {
            lookups,
            lookup,
            copy,
            view_rows,
            rows,
        })
        .is_lookup()
    }

    /// Whether the run declines its keeps left to test, `tested`, in column
    /// order, for the general match whose view holds `view_rows` rows: one
    /// of them a keep that match looks up for less than the run's test
    /// costs ([`looked_up`](Self::looked_up)), on a copy index's run with
    /// checks the first. A window of that match looks its keeps up first
    /// and passes the others over the rows they find, but a read of every
    /// row takes them in column order, so a keep only a pass answers, first,
    /// passes over its whole view before the lookup: as dear as the run's
    /// test on another run, dearer on that one, whose checks the view then
    /// runs at every row. `end_rows`: the fewer rows either end code holds of
    /// the set the run was narrowed to the span of.
    fn declines(
        &self,
        store: &VortexRdfStore,
        tested: &[(usize, &Keep)],
        view_rows: u64,
        end_rows: Option<u64>,
    ) -> bool {
        let weighed = match self.checked_copy() {
            true => &tested[..tested.len().min(1)],
            false => tested,
        };
        weighed
            .iter()
            .any(|&(slot, keep)| self.looked_up(store, slot, keep, view_rows, end_rows))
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
    /// keep on any other slot, or one whose search a chunk declines, is left
    /// to test on the run as it is.
    async fn searched(&mut self, slot: usize, keep: &Keep) -> Result<Search> {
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
}
