//! A located run's statistics: the quad table's whole-column bounds (a
//! file's footer, an in-memory base's zone maps) settle a checked slot for
//! the whole table, then the zone maps class the run's zones against the
//! slots left, asked once, when a read first needs them.

use super::plan::Tables;
use super::run::{Check, LocatedRun};
use crate::counters::{self, note};
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::StoreTable;
#[cfg(feature = "file-io")]
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::schema::GRAPH_SLOT;
#[cfg(feature = "file-io")]
use crate::store::schema::PRIMARY_COLUMNS;
use crate::zone_stats::quad_zones::QuadZones;
use crate::zone_stats::rules::zones_enabled;
#[cfg(feature = "file-io")]
use crate::zone_stats::zone_map::footer_bounds;
use crate::zone_stats::zone_map::{ColumnZones, ZONE_ROWS, eq_on_bounds};
use crate::zone_stats::zone_set::{ZoneCheck, ZoneClass, ZoneSet};
use std::ops::Range;
use std::sync::Arc;

/// What a located run knows of its base's statistics.
pub(super) enum Statistics {
    /// To ask, on the first read that needs them, of the base whose
    /// statistics answer for the run's table.
    Unasked(StatisticsSource),
    /// Asked: the zones class the run's positional checks.
    Zoned(ZoneSet),
    /// Nothing left to class: asked, with no zones left (the footer settled
    /// the checks, or a checked column has no zone map), or never to ask (a
    /// run with no check or one by row id, zones off, or fewer positions
    /// than a zone holds).
    Settled,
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
    /// ([`QuadZones`]), whose whole bounds stand for a footer's, and the
    /// zone map of the graph column of the index component holding the
    /// run's table, where it is one and keeps it
    /// ([`IndexComponent::graph_zones`]). A component's other columns have
    /// none, so a check of them is made row by row.
    ///
    /// [`IndexComponent::graph_zones`]: crate::store::indexes::IndexComponent::graph_zones
    Memory {
        quads: Arc<QuadZones>,
        graph: Option<Arc<ColumnZones>>,
    },
}

impl StatisticsSource {
    /// The exact `(min, max)` of the quad table's whole column at `slot`:
    /// the file's footer (a file of rows), or the base's zone map. `None`
    /// where neither keeps them.
    fn column_bounds(&self, slot: usize) -> Option<(u64, u64)> {
        match self {
            #[cfg(feature = "file-io")]
            StatisticsSource::File(file) => {
                footer_bounds(file, PRIMARY_COLUMNS[slot]).filter(|_| file.row_count() > 0)
            }
            StatisticsSource::Memory { quads, .. } => quads.get(slot)?.column_bounds(),
        }
    }

    /// The zone map of `table`'s column at `slot`: the file's, read on first
    /// use; in memory the base's for the quad table, and the component's
    /// graph zones for another table's `g`.
    async fn zones(&self, table: StoreTable, slot: usize) -> Result<Option<Arc<ColumnZones>>> {
        match self {
            #[cfg(feature = "file-io")]
            StatisticsSource::File(file) => file.zone_maps().get(table, slot).await,
            StatisticsSource::Memory { quads, graph } => Ok(match table {
                StoreTable::Quads => quads.get(slot).cloned(),
                _ if slot == GRAPH_SLOT => graph.clone(),
                _ => None,
            }),
        }
    }
}

/// `run`, if it answers its pattern, its statistics set. A run whose checks
/// the zones may decide (at least one, and every one positional) of a
/// zone's positions or more asks them with zones on: when a read needs them,
/// so a first page its first block fills asks none, or at once when it is
/// longer than [`gap_rows`], as whether it answers depends on what they
/// decide. A shorter run reads its few rows faster than they answer (a
/// join's one-row probe: 1 against 45 µs). A run answers with no check, its
/// checks decided by zones, or within [`gap_rows`]; a longer one, still
/// checked row by row, declines (`None`), as without zones.
pub(super) async fn admit(mut run: LocatedRun, tables: &Tables<'_>) -> Result<Option<LocatedRun>> {
    let decidable = !run.checks.is_empty() && run.checks.iter().all(Check::is_positional);
    if decidable
        && zones_enabled()
        && run.len() >= STATISTICS_ROWS
        && let Some(table) = run.table.store_table()
    {
        run.statistics = Statistics::Unasked(tables.statistics(table));
        if run.len() > gap_rows() {
            run.ask_statistics().await?;
        }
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

    /// The zones that class the run's positional checks, once asked.
    pub(super) fn zones(&self) -> Option<&ZoneSet> {
        match &self.statistics {
            Statistics::Zoned(zones) => Some(zones),
            Statistics::Unasked(_) | Statistics::Settled => None,
        }
    }
}

/// The statistics' decisions on `run` (a sorted table's gap run, or a
/// reference child's run checked against the graph), in ladder order: the
/// quad table's exact bounds of each check's column (a file's footer, an
/// in-memory base's zone map) settle it for the whole table
/// ([`eq_on_bounds`]), leaving the run empty where no row holds the check's
/// code and dropping a check every row holds; the zone maps then class the
/// run's zones against the checks left ([`run_zones`]). The quad table's
/// bounds speak for an index child's columns, which hold its values.
pub(super) async fn decide_by_statistics(
    source: &StatisticsSource,
    run: &mut LocatedRun,
) -> Result<()> {
    observe!(StatisticsAsked);
    let rows = run.positions();
    let mut settled = Vec::new();
    for (at, check) in run.checks.iter().enumerate() {
        let whole = source
            .column_bounds(check.slot)
            .and_then(|(min, max)| eq_on_bounds(min, max, check.code));
        match whole {
            Some(false) => {
                note(counters::ZONE_COLUMN, rows.end - rows.start);
                run.clear_rows();
                run.checks.clear();
                return Ok(());
            }
            Some(true) => {
                note(counters::ZONE_COLUMN, rows.end - rows.start);
                settled.push(at);
            }
            None => {}
        }
    }
    for at in settled.into_iter().rev() {
        run.checks.remove(at);
    }
    if !run.checks.is_empty()
        && let Some(zones) = run_zones(source, run).await?
    {
        run.statistics = Statistics::Zoned(zones);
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

/// The zone checks of `run`'s checks, each named by its slot, over the
/// run's table ([`ZoneSet`]): its positional checks' columns' zone maps
/// ([`StatisticsSource::zones`]), a file's read once per file. `None` when a
/// check reads by row id, a checked column has no zone map, or the run's
/// positions are in no table (a listed run's), for the run to check every
/// row.
pub(super) async fn run_zones(
    source: &StatisticsSource,
    run: &LocatedRun,
) -> Result<Option<ZoneSet>> {
    let Some(table) = run.table.store_table() else {
        return Ok(None);
    };
    let mut checks = Vec::with_capacity(run.checks.len());
    for check in &run.checks {
        if !check.is_positional() {
            return Ok(None);
        }
        let Some(zones) = source.zones(table, check.slot).await? else {
            return Ok(None);
        };
        checks.push(ZoneCheck {
            bit: check.slot as u32,
            code: check.code,
            zones,
        });
    }
    Ok(ZoneSet::new(checks, 0))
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
