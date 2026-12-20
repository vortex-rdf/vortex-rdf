//! A located run's statistics: the quad table's whole-column bounds (a
//! file's footer, an in-memory base's zone maps) settle a checked slot, or
//! a keep left to test, for the whole table, then the zone maps class the
//! run's zones against the slots and keeps left, and the zones of the rows
//! it reads by row id against its graph checked there and its other keeps,
//! asked once, when a read first needs them.

use super::keep::RunKeep;
use super::plan::Tables;
use super::run::{Check, LocatedRun, RunTable};
use crate::counters::{self, note};
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::StoreTable;
#[cfg(feature = "file-io")]
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::schema::GRAPH_SLOT;
#[cfg(feature = "file-io")]
use crate::store::schema::QuadColumn;
use crate::zone_stats::codes::ZoneCodes;
use crate::zone_stats::quad_zones::QuadZones;
use crate::zone_stats::rules::zones_enabled;
use crate::zone_stats::zone_map::{ColumnZones, ZONE_ROWS, eq_on_bounds};
use crate::zone_stats::zone_set::{ZoneCheck, ZoneClass, ZoneSet};
use std::ops::Range;
use std::sync::Arc;

/// What a located run knows of its base's statistics.
pub(super) enum Statistics {
    /// To ask, on the first read that needs them, of the base whose
    /// statistics answer for the run's table.
    Unasked(StatisticsSource),
    /// Asked: the zones that class the run's rows ([`RunZones`]).
    Zoned(RunZones),
    /// Nothing left to class: asked, with no zones left (the footer settled
    /// the checks and keeps, or no checked or kept column has a zone map),
    /// or never to ask (a run with no check zones may decide and no keep
    /// left to test, zones off, or fewer positions than a zone holds).
    Settled,
}

impl Statistics {
    /// What a run listed from this one's rows (`located/listed.rs`) keeps
    /// of these statistics: the zones of the quad table its graph checked
    /// by row id and its keeps are read from, or the base to ask them of;
    /// never its positions' zones, which class another table's rows. The
    /// zones it keeps still class the keep the listing applied, which every
    /// listed row admits, so they drop no listed row for it and test it on
    /// none.
    pub(super) fn listed(self) -> Statistics {
        match self {
            Statistics::Unasked(source) => Statistics::Unasked(source),
            Statistics::Zoned(RunZones {
                rows: Some(rows), ..
            }) => Statistics::Zoned(RunZones {
                positions: None,
                rows: Some(rows),
            }),
            Statistics::Zoned(_) | Statistics::Settled => Statistics::Settled,
        }
    }
}

/// The zones that class a located run's rows, once its statistics are
/// asked: one of the two at least.
pub(super) struct RunZones {
    /// The run's positions in its table, classed against its positional
    /// checks and, on a sorted run, whose keeps read that table too, its
    /// keeps left to test.
    positions: Option<ZoneSet>,
    /// The rows the run reads by row id, classed by the zones of the table
    /// they are read in against its graph checked there and the keeps
    /// `positions` leaves: the quad table's, at a reference or listed run's
    /// row ids; a sorted run's own, for the keeps its positions' zones leave
    /// out (where a checked column has no zone map).
    rows: Option<ZoneSet>,
}

/// The base whose statistics answer for a located run's table, until they
/// are asked.
#[derive(Clone)]
pub(super) enum StatisticsSource {
    /// A store file: its footer's bounds of the quad table's columns, and
    /// the zone maps of every table's ([`ZoneMaps`]), read on first use.
    ///
    /// [`ZoneMaps`]: crate::zone_stats::file_maps::ZoneMaps
    #[cfg(feature = "file-io")]
    File(Arc<NativeStoreFile>),
    /// An in-memory base: its quad code columns' zone maps
    /// ([`QuadZones`]), whose whole bounds stand for a footer's, and those of
    /// the code columns of the index component holding the run's table,
    /// where it is one ([`IndexComponent::zones`]). A keep on a column
    /// without a map (one its file wrote no zone table for, or zoned in
    /// zones of another length) is tested row by row, and a positional
    /// check on one leaves its run with no zones.
    ///
    /// [`IndexComponent::zones`]: crate::store::indexes::IndexComponent::zones
    Memory {
        quads: Arc<QuadZones>,
        component: Option<Arc<QuadZones>>,
    },
}

impl StatisticsSource {
    /// The exact `(min, max)` of the quad table's whole column at `slot`:
    /// the file's footer (a file of rows), or the base's zone map. `None`
    /// where neither keeps them.
    fn column_bounds(&self, slot: usize) -> Option<(u64, u64)> {
        match self {
            #[cfg(feature = "file-io")]
            StatisticsSource::File(file) => file
                .column_bounds(QuadColumn::ALL[slot])
                .filter(|_| file.row_count() > 0),
            StatisticsSource::Memory { quads, .. } => quads.get(slot)?.column_bounds(),
        }
    }

    /// The zone map of `table`'s column at `slot`: the file's, read on first
    /// use; in memory the base's for the quad table, and the index
    /// component's for another table.
    async fn zones(&self, table: StoreTable, slot: usize) -> Result<Option<Arc<ColumnZones>>> {
        match self {
            #[cfg(feature = "file-io")]
            StatisticsSource::File(file) => file.zone_maps().get(table, slot).await,
            StatisticsSource::Memory { quads, component } => Ok(match table {
                StoreTable::Quads => quads.get(slot).cloned(),
                _ => component
                    .as_ref()
                    .and_then(|zones| zones.get(slot).cloned()),
            }),
        }
    }
}

/// `run`, if it answers its pattern, its statistics set ([`arm`]): asked
/// when a read needs them, so a first page its first block fills asks none,
/// or at once when the run is longer than [`gap_rows`] and its zones may
/// decide every check (each one positional), as whether it answers depends on
/// what they decide. A shorter run reads its few rows faster than they answer
/// (a join's one-row probe: 1 against 45 µs). A run answers with no check,
/// its checks decided by zones, or within [`gap_rows`]; a longer one, still
/// checked row by row (a check by row id among its checks), declines
/// (`None`), as without zones.
///
/// [`arm`]: LocatedRun::arm
pub(super) async fn admit(mut run: LocatedRun, tables: &Tables<'_>) -> Result<Option<LocatedRun>> {
    run.arm(tables);
    if run.len() > gap_rows() && run.checks.iter().all(Check::is_positional) {
        run.ask_statistics().await?;
    }
    let answers = run.checks.is_empty() || run.zones().is_some() || run.len() <= gap_rows();
    Ok(answers.then_some(run))
}

impl LocatedRun {
    /// Asks the base's statistics for the run's checks
    /// ([`decide_by_statistics`]) if they are still to ask; once asked, or
    /// with none to ask, it does nothing.
    pub(super) async fn ask_statistics(&mut self) -> Result<()> {
        let source = match &self.statistics {
            Statistics::Unasked(source) => source.clone(),
            Statistics::Zoned(_) | Statistics::Settled => return Ok(()),
        };
        self.statistics = Statistics::Settled;
        // Boxed: its state would otherwise enlarge every read's future.
        Box::pin(decide_by_statistics(&source, self)).await
    }

    /// The zones that class the run's positions against its positional
    /// checks and a sorted run's keeps, once asked.
    pub(super) fn zones(&self) -> Option<&ZoneSet> {
        match &self.statistics {
            Statistics::Zoned(zones) => zones.positions.as_ref(),
            Statistics::Unasked(_) | Statistics::Settled => None,
        }
    }

    /// The zones that class the rows the run reads by row id against its
    /// graph checked there and the keeps [`zones`](Self::zones) leaves, once
    /// asked.
    pub(super) fn row_zones(&self) -> Option<&ZoneSet> {
        match &self.statistics {
            Statistics::Zoned(zones) => zones.rows.as_ref(),
            Statistics::Unasked(_) | Statistics::Settled => None,
        }
    }

    /// The run's statistics, those of `tables`, to ask on the first read
    /// that needs them ([`ask_statistics`](Self::ask_statistics)): where
    /// zones are on, the run holds a zone's rows or more, and a zone map may
    /// class a check of it ([`Check::zoned`]) or a keep is left to test. A
    /// run's positions' zones class its checks and a sorted run's keeps as
    /// one set, so statistics asked before its keeps were set (by [`admit`],
    /// or by a keep weighing its decline) are asked again. A shorter run arms
    /// none, and tests its keeps row by row unless [`admit`] armed it before
    /// a search narrowed it.
    pub(super) fn arm(&mut self, tables: &Tables<'_>) {
        let decidable = self.checks.iter().any(Check::zoned) || !self.keeps.is_empty();
        if !decidable || !zones_enabled() || self.len() < STATISTICS_ROWS {
            return;
        }
        let table = self.table.store_table().unwrap_or(StoreTable::Quads);
        self.statistics = Statistics::Unasked(tables.statistics(table));
    }
}

/// The statistics' decisions on `run` (a sorted table's gap run, a
/// reference or listed run checked against the graph, or a run with keeps
/// left to test), in ladder order: the quad table's exact bounds of each
/// check's column (a file's footer, an in-memory base's zone map) settle it
/// for the whole table ([`eq_on_bounds`]), leaving the run empty where no
/// row holds the check's code and dropping a check every row holds, and so
/// do they each keep's ([`ZoneCodes::on_bounds`]); the zone maps then class
/// the run's zones against the checks and keeps left ([`run_zones`],
/// [`row_zones`]). The quad table's bounds speak for an index child's
/// columns, which hold its values.
pub(super) async fn decide_by_statistics(
    source: &StatisticsSource,
    run: &mut LocatedRun,
) -> Result<()> {
    observe!(StatisticsAsked);
    let rows = run.len();
    let mut settled = Vec::new();
    for (at, check) in run.checks.iter().enumerate() {
        let whole = source
            .column_bounds(check.slot)
            .and_then(|(min, max)| eq_on_bounds(min, max, check.code));
        match whole {
            Some(false) => {
                note(counters::ZONE_COLUMN, rows);
                run.clear();
                return Ok(());
            }
            Some(true) => {
                note(counters::ZONE_COLUMN, rows);
                settled.push(at);
            }
            None => {}
        }
    }
    for at in settled.into_iter().rev() {
        run.checks.remove(at);
    }
    // The codes of each keep left, beside it in `run.keeps`.
    let mut codes = Vec::with_capacity(run.keeps.len());
    for keep in std::mem::take(&mut run.keeps) {
        let keep_codes = keep.codes();
        let whole = source
            .column_bounds(keep.slot)
            .and_then(|(min, max)| keep_codes.on_bounds(min, max));
        match whole {
            Some(false) => {
                note(counters::ZONE_COLUMN, rows);
                observe!(KeepSettled { none: true });
                run.clear();
                return Ok(());
            }
            // Every row admits it, so a set the run would list for it lists
            // every row.
            Some(true) => {
                note(counters::ZONE_COLUMN, rows);
                observe!(KeepSettled { none: false });
                if run
                    .relisting
                    .as_ref()
                    .is_some_and(|set| set.keep == keep.bit)
                {
                    run.relisting = None;
                }
            }
            None => {
                run.keeps.push(keep);
                codes.push(keep_codes);
            }
        }
    }
    let positions = run_zones(source, run, &codes).await?;
    let covered = positions.as_ref().map_or(0, ZoneSet::bits);
    let rows = row_zones(source, run, &codes, covered).await?;
    if positions.is_some() || rows.is_some() {
        run.statistics = Statistics::Zoned(RunZones { positions, rows });
    }
    Ok(())
}

/// The rows of `positions` (of a run's table) that the checks of `zones`
/// pass, as the zones count them unread: none of a zone of class none,
/// every row of one of class all, and of a whole mixed zone with one check
/// unsettled there, the rows its zone map records holding the check's code
/// ([`ZoneSet::recorded_in`]); every row of any other part. So at least the
/// rows the checks pass, exactly where every part records them.
pub(super) fn passing(zones: &ZoneSet, positions: Range<u64>) -> u64 {
    zones
        .parts(positions)
        .map(|part| {
            let rows = part.rows.end - part.rows.start;
            match zones.class(part.zone) {
                ZoneClass::None => 0,
                ZoneClass::All => rows,
                ZoneClass::Mixed { unsettled } if unsettled.count_ones() == 1 => zones
                    .recorded_in(unsettled.trailing_zeros(), &part)
                    .unwrap_or(rows),
                ZoneClass::Mixed { .. } => rows,
            }
        })
        .sum()
}

/// The zone checks of `run`'s positions over its table ([`ZoneSet`]): its
/// checks' columns' zone maps ([`StatisticsSource::zones`]), a file's read
/// once per file, each check named by its slot, and on a sorted run, whose
/// keeps read its own table, its keeps' ([`keep_checks`]), of `codes`, each
/// keep's beside it; a check by row id, which reads the quad table at the
/// rows, is left to [`row_zones`]. `None` when a positional check's column
/// has no zone map, the run's positions are in no table (a listed run's),
/// or neither a check nor a keep has one, for the run to check every row.
pub(super) async fn run_zones(
    source: &StatisticsSource,
    run: &LocatedRun,
    codes: &[ZoneCodes],
) -> Result<Option<ZoneSet>> {
    let Some(table) = run.table.store_table() else {
        return Ok(None);
    };
    let mut checks = Vec::with_capacity(run.checks.len());
    for check in run.checks.iter().filter(|check| check.is_positional()) {
        let Some(zones) = source.zones(table, check.slot).await? else {
            return Ok(None);
        };
        checks.push(ZoneCheck::eq(check.slot as u32, check.code, zones));
    }
    let keeps: Vec<(&RunKeep, &ZoneCodes)> = match run.table {
        RunTable::Sorted { .. } => run.keeps.iter().zip(codes).collect(),
        RunTable::Reference { .. } | RunTable::Listed { .. } => Vec::new(),
    };
    let (kept, unzoned) = keep_checks(source, table, &keeps).await?;
    checks.extend(kept);
    Ok(ZoneSet::new(checks, unzoned))
}

/// The zone checks of the rows `run` reads by row id, over the table it
/// reads them in, a sorted run's own or the quad table at a reference or
/// listed run's row ids: its graph checked there, named by its slot, and its
/// keeps left to test that `covered` (the bits its positions' zones class)
/// leaves ([`keep_checks`]), of `codes`, each keep's beside it. A check of
/// another slot by row id is left to the rows' reads ([`Check::zoned`]).
/// `None` with no such check or keep, or none with a zone map.
pub(super) async fn row_zones(
    source: &StatisticsSource,
    run: &LocatedRun,
    codes: &[ZoneCodes],
    covered: u32,
) -> Result<Option<ZoneSet>> {
    let graph = run
        .checks
        .iter()
        .find(|check| check.slot == GRAPH_SLOT && !check.is_positional());
    let keeps: Vec<(&RunKeep, &ZoneCodes)> = run
        .keeps
        .iter()
        .zip(codes)
        .filter(|(keep, _)| keep.mask() & covered == 0)
        .collect();
    if graph.is_none() && keeps.is_empty() {
        return Ok(None);
    }
    let table = match run.table {
        RunTable::Sorted { table, .. } => table,
        RunTable::Reference { .. } | RunTable::Listed { .. } => StoreTable::Quads,
    };
    let (mut checks, unzoned) = keep_checks(source, table, &keeps).await?;
    if let Some(check) = graph
        && let Some(zones) = source.zones(table, GRAPH_SLOT).await?
    {
        checks.push(ZoneCheck::eq(GRAPH_SLOT as u32, check.code, zones));
    }
    Ok(ZoneSet::new(checks, unzoned))
}

/// The zone checks of `keeps`, each beside its codes, over `table`'s
/// columns, each named by the keep's bit: those of the keeps whose column
/// has a zone map, beside the bits of those without, which every zone
/// leaves unsettled. None where a keep's bit is past a class's (`u32`'s), so
/// every keep is tested row by row.
async fn keep_checks(
    source: &StatisticsSource,
    table: StoreTable,
    keeps: &[(&RunKeep, &ZoneCodes)],
) -> Result<(Vec<ZoneCheck>, u32)> {
    if keeps.iter().any(|(keep, _)| keep.mask() == 0) {
        return Ok((Vec::new(), 0));
    }
    let (mut checks, mut unzoned) = (Vec::with_capacity(keeps.len()), 0);
    for &(keep, codes) in keeps {
        match source.zones(table, keep.slot).await? {
            Some(zones) => checks.push(ZoneCheck {
                bit: keep.bit,
                codes: codes.clone(),
                zones,
            }),
            None => unzoned |= keep.mask(),
        }
    }
    Ok((checks, unzoned))
}

/// The longest gap run checked row by row: [`GAP_ROWS`], or what a test
/// forced on this thread.
pub(super) fn gap_rows() -> u64 {
    #[cfg(test)]
    if let Some(rows) = crate::store::test_hooks::forced_gap_rows() {
        return rows;
    }
    GAP_ROWS
}

/// Rows of a run whose rows are checked row by row (a prefix run with bound
/// slots past it that the statistics do not decide, or a reference run with
/// other slots bound) up to which it answers; a longer one declines, for the
/// caller's other paths, as a window of it checks every row to count them.
/// A run the zone maps decide is not capped.
pub(super) const GAP_ROWS: u64 = 1 << 23;

/// The fewest rows of a gap run for it to ask its base's statistics before
/// its rows (a zone's): a shorter run reads its rows faster than a file's
/// footer and zone maps decide them, about 1 against 45 µs for a one-row
/// probe. An in-memory base's cost no read, but answer by the same rule, so
/// a run is read alike on either.
pub(super) const STATISTICS_ROWS: u64 = ZONE_ROWS as u64;
