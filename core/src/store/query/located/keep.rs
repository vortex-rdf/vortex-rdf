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
//! ([`kept`](LocatedRun::kept)), where the zone maps of the table it is
//! read from class those rows, only in the zones they leave unsettled.
//! Before any set is listed, the run
//! declines, for the general match, a keep that match looks up for less
//! than the test costs: one on the slot the run sorts, which it searches,
//! or a set of subjects, which it locates in the base, sorted by subject
//! ([`lookups_cost_less`]), on a copy index's run only while that match
//! looks the keep up rather than pass over its view
//! ([`cheaper_than_pass`]), its read of a gap run's checks counted in
//! ([`still_declines`](LocatedRun::still_declines)). So does a run longer
//! than a checked run is read row by row ([`GAP_ROWS`]). A run whose keeps
//! are tested asks its base's statistics for them beside its checks: their
//! whole columns' bounds settle a keep for every row, and the zone maps
//! class the run's rows against the keeps left (`located/statistics.rs`).
//!
//! [`GAP_ROWS`]: super::statistics::GAP_ROWS

use std::ops::Range;

use super::plan::{Tables, sorted_slot};
use super::run::{LocatedRun, Rows, RunTable};
use super::statistics::{gap_rows, passing};
use crate::Probe;
use crate::counters::{self, note};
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
use crate::store::schema::TermCode;
use crate::zone_stats::codes::ZoneCodes;
use crate::zone_stats::zone_set::{ZoneClass, ZoneSet};
use vortex_buffer::Buffer;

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
    pub(super) slot: usize,
    test: KeepTest,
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
    /// statistics, asked when a read first needs them, deciding the run's
    /// checks and those keeps ([`arm_for_keeps`](Self::arm_for_keeps)).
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
            .enumerate()
            .map(|(at, (slot, keep))| RunKeep {
                slot,
                test: keep.test(rows),
                keep: keep.clone(),
                bit: keep_bit(at),
            })
            .collect();
        if let Some(tables) = Tables::of(store) {
            self.arm_for_keeps(&tables);
        }
        Ok(true)
    }

    /// Of a block's `rows`, which passed the run's checks and the keeps its
    /// positions' zones class (`zoned`, their bits), those every other keep
    /// left to test admits ([`keep`](Self::keep)), in order: by the zones
    /// of the rows they are read at where the statistics class them
    /// ([`kept_by_zones`](Self::kept_by_zones)), else each keep's slot read
    /// at the rows the keeps before it left ([`tested`](Self::tested)).
    /// With no keep to test, `rows` as they are.
    pub(super) async fn kept(&self, rows: Rows, zoned: u32) -> Result<Rows> {
        let keeps = self.keeps.iter().filter(|keep| keep.mask() & zoned == 0);
        match self.keep_zones() {
            // Boxed: its state would otherwise enlarge every read's future.
            Some(zones) => Box::pin(self.kept_by_zones(zones, rows, keeps)).await,
            None => self.tested(rows, keeps).await,
        }
    }

    /// Of `rows`, those every keep of `keeps` admits, in order: each keep's
    /// slot read at the rows the keeps before it left.
    pub(super) async fn tested<'a>(
        &'a self,
        mut rows: Rows,
        keeps: impl Iterator<Item = &'a RunKeep>,
    ) -> Result<Rows> {
        for keep in keeps {
            if rows.is_empty() {
                break;
            }
            // A keep's slot is free (`keep` applies one on a bound slot), so
            // its codes are read from the table's column, not through
            // `column`: every read of a run calls that, and a third caller
            // would have it called out of line on all of them.
            let column = &self.table.columns()[keep.slot];
            observe!(LocatedKeepRead(rows.len()));
            let codes = match &rows {
                Rows::Run(run) => column.read(run.clone()).await?,
                Rows::Ids(ids) => column.take(ids).await?,
            };
            rows = Rows::Ids(admitted(rows.into_ids(), &codes, &keep.test));
        }
        Ok(rows)
    }

    /// Of `rows`, those every keep of `keeps` admits, as `zones` (the keeps'
    /// zone maps over the table `rows` are read from) class them: a row in a
    /// zone of class none is dropped and one of class all kept unread; the
    /// rows of the zones of class mixed are read once for each keep they
    /// leave unsettled, in order, at the rows the keeps before it left, one
    /// read a keep for every such zone of `rows`. The rows are narrowed in
    /// place, so a keep every zone leaves unsettled costs the zones' classes
    /// beside its test, and no copy of the rows.
    async fn kept_by_zones<'a>(
        &'a self,
        zones: &ZoneSet,
        rows: Rows,
        keeps: impl Iterator<Item = &'a RunKeep>,
    ) -> Result<Rows> {
        let mut ids = rows.into_ids();
        let mut runs = zone_runs(zones, &mut ids);
        for keep in keeps {
            if ids.is_empty() {
                break;
            }
            let mask = keep.mask();
            let unsettled = |bits: u32| bits & mask != 0;
            let column = &self.table.columns()[keep.slot];
            let codes = if runs.iter().all(|&(_, bits)| unsettled(bits)) {
                observe!(LocatedKeepRead(ids.len() as u64));
                column.take(&ids).await?
            } else {
                let (mut read, mut start) = (Vec::new(), 0);
                for &(end, bits) in &runs {
                    if unsettled(bits) {
                        read.extend_from_slice(&ids[start..end]);
                    }
                    start = end;
                }
                if read.is_empty() {
                    continue;
                }
                observe!(LocatedKeepRead(read.len() as u64));
                column.take(&read).await?
            };
            let mut admits = codes.iter().map(|&code| keep.test.admits(code));
            let (mut kept, mut start) = (0, 0);
            for (end, bits) in &mut runs {
                if unsettled(*bits) {
                    for at in start..*end {
                        if admits.next() == Some(true) {
                            ids[kept] = ids[at];
                            kept += 1;
                        }
                    }
                } else {
                    if kept != start {
                        ids.copy_within(start..*end, kept);
                    }
                    kept += *end - start;
                }
                start = *end;
                *end = kept;
            }
            ids.truncate(kept);
        }
        Ok(Rows::Ids(ids))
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

/// The rows of `ids` whose `codes`, read at them in order, `test` admits,
/// in order: narrowed in place by a plain loop, which a filtering
/// iterator's collect is not always compiled to.
fn admitted(mut ids: Vec<u64>, codes: &Buffer<TermCode>, test: &KeepTest) -> Vec<u64> {
    let mut kept = 0;
    for (at, &code) in codes.iter().enumerate().take(ids.len()) {
        if test.admits(code) {
            ids[kept] = ids[at];
            kept += 1;
        }
    }
    ids.truncate(kept);
    ids
}

/// `ids`, ascending, by the zones of `zones` they fall in: the rows of the
/// zones of class none dropped, in place, and the rest as runs of zones of
/// one class, each the index of `ids` its rows end at beside the keeps that
/// class leaves unsettled (none where every keep admits its rows). A zone's
/// rows are found by binary search, so the runs cost a class a zone.
fn zone_runs(zones: &ZoneSet, ids: &mut Vec<u64>) -> Vec<(usize, u32)> {
    let zone_len = zones.zone_len();
    let mut runs: Vec<(usize, u32)> = Vec::new();
    let (mut kept, mut start) = (0, 0);
    while let Some(&first) = ids.get(start) {
        let zone = first / zone_len;
        let zone_end = (zone + 1).saturating_mul(zone_len);
        let end = start + ids[start..].partition_point(|&id| id < zone_end);
        let rows = (end - start) as u64;
        let unsettled = match zones.class(zone) {
            ZoneClass::None => {
                note(counters::ZONE_NONE, rows);
                start = end;
                continue;
            }
            ZoneClass::All => {
                note(counters::ZONE_ALL, rows);
                0
            }
            ZoneClass::Mixed { unsettled } => unsettled,
        };
        if kept != start {
            ids.copy_within(start..end, kept);
        }
        kept += end - start;
        match runs.last_mut() {
            Some((run_end, bits)) if *bits == unsettled => *run_end = kept,
            _ => runs.push((kept, unsettled)),
        }
        start = end;
    }
    ids.truncate(kept);
    runs
}
