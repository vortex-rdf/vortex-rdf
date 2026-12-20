//! A keep's pass by its column's zones: the zones of the selected rows are
//! classed against the keep's codes ([`ZoneSet::class_runs`]) before a row
//! is read. A zone whose bounds, or recorded values, hold none of the codes
//! is skipped; a zone holding only kept codes is taken whole, untested; the
//! rows of the zones left are passed in one call
//! ([`keep_by_pass`](VortexRdfStore::keep_by_pass)), and the taken and the
//! passed rows are merged in base order. With zones off
//! (`VORTEX_RDF_ZONES=0`) the bounds alone skip zones and none is taken.
//! Before any of it, the column's bounds over the whole base may settle the
//! keep for every view ([`settled_by_bounds`](VortexRdfStore::settled_by_bounds)).
//! In memory, a compare left pending skips the zones holding none of the
//! codes as it walks the rows it still has to compare
//! ([`compare_narrowed_by_zones`]), so neither the compare nor the pass
//! reads them where it goes zone by zone.

use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::arrays::StructArray;

use super::{Keep, KeepTest, ascending_unique};
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::probes::StructProbes;
use crate::store::scan::residual::asks_statistics;
use crate::store::schema::{QuadColumn, RowId};
use crate::store::view::selection::{RowSelection, SelectedRows, ViewSelection};
use crate::zone_stats::codes::ZoneCodes;
use crate::zone_stats::quad_zones::QuadZones;
use crate::zone_stats::rules::zones_enabled;
use crate::zone_stats::zone_map::ColumnZones;
use crate::zone_stats::zone_set::{ZoneCheck, ZoneSet};

impl Keep {
    /// The codes this keep admits, as a zone check reads them: a set's
    /// ascending and unique, as the check counts them, whatever order and
    /// repeats a set built by hand holds them in.
    pub(in crate::store::query) fn zone_codes(&self) -> ZoneCodes {
        match self {
            Keep::Set(codes) => ZoneCodes::Set(ascending_unique(codes.clone())),
            Keep::Range(lo, hi) => ZoneCodes::Range(*lo..*hi),
        }
    }
}

/// The zone checks of `keep` against `zones`, its column's zone map, for a
/// pass over `rows` selected rows ([`keeps_zone_set`] of the one keep):
/// `None` without a zone map, or for a pass of no more than a zone's rows,
/// which no zone can narrow by much ([`asks_statistics`]); by the bounds
/// alone with zones off ([`ZoneSet::bounds_only`]).
pub(super) fn keep_zone_set(
    zones: Option<Arc<ColumnZones>>,
    keep: &Keep,
    rows: usize,
) -> Option<ZoneSet> {
    keeps_zone_set([(keep, zones)], rows)
}

/// The zone checks of `keeps` passed together over `rows` rows, each keep
/// beside its column's zone map (`None` for a column without one), bit `i`
/// the `i`-th keep's: one set, in which a keep without a map leaves every
/// zone unsettled, so no zone is taken whole while it waits. `None` where
/// no keep has a map, for a pass of no more than a zone's rows
/// ([`asks_statistics`]), for more keeps than a set has bits, or for maps
/// of different zones; by the bounds alone with zones off
/// ([`ZoneSet::bounds_only`]).
pub(in crate::store::query) fn keeps_zone_set<'k>(
    keeps: impl IntoIterator<Item = (&'k Keep, Option<Arc<ColumnZones>>)>,
    rows: usize,
) -> Option<ZoneSet> {
    if !asks_statistics(rows) {
        return None;
    }
    let (mut checks, mut unzoned) = (Vec::new(), 0);
    for (i, (keep, zones)) in keeps.into_iter().enumerate() {
        let bit = u32::try_from(i).ok().filter(|&bit| bit < u32::BITS)?;
        match zones {
            Some(zones) => checks.push(ZoneCheck {
                bit,
                codes: keep.zone_codes(),
                zones,
            }),
            None => unzoned |= 1 << bit,
        }
    }
    let set = ZoneSet::new(checks, unzoned)?;
    Some(match zones_enabled() {
        true => set,
        false => set.bounds_only(),
    })
}

/// `selection`'s compare left pending, narrowed for a read of its first
/// `reach` matches (`usize::MAX`: every one) by the zones of `keeps` (each
/// a column and its keep), as [`keep_zone_set`] asks them of a pass over
/// the rows it still has to compare: the zones a keep rules out, holding
/// none of its codes, are vetoed from the compare's own zone walk
/// ([`PendingResidual::narrowed`]), so it compares no row of them where it
/// goes zone by zone. A read that takes every match narrows the compare
/// only where a keep rules out a zone of its rows, so one no keep narrows
/// stays the view's own and its matches are kept for every clone of the
/// view; its rows stay as they are, so a compare of every row of the base
/// still compares the whole base where it compares most of it. A read that
/// may stop short classes no zone up front: its rows start at the first
/// zone no keep rules out ([`ZoneSet::first_left`]), and the walk asks the
/// vetoes of the zones it reaches. `None` where the selection has no
/// compare pending, no keep has zone checks, or a read of every match
/// finds no zone ruled out.
///
/// The narrowed compare's matches are the keeps' to narrow: they lack the
/// matches in the vetoed zones, which the keeps drop, so they never stand
/// for the view's selection alone.
///
/// [`PendingResidual::narrowed`]: crate::store::view::pending::PendingResidual::narrowed
pub(super) fn compare_narrowed_by_zones(
    selection: &ViewSelection,
    zones: &QuadZones,
    keeps: &[(QuadColumn, &Keep)],
    base_len: usize,
    reach: usize,
) -> Result<Option<ViewSelection>> {
    let ViewSelection::Residual(pending) = selection else {
        return Ok(None);
    };
    let Some(rows) = pending.rows_to_compare() else {
        return Ok(None);
    };
    let Some(span) = rows.as_rows(base_len).span() else {
        return Ok(None);
    };
    let compared = rows.len(base_len);
    let sets: Vec<ZoneSet> = keeps
        .iter()
        .filter_map(|(column, keep)| {
            keep_zone_set(zones.of_column(column.name()).cloned(), keep, compared)
        })
        .collect();
    if sets.is_empty() {
        return Ok(None);
    }
    let rows = if reach >= compared {
        if !sets.iter().any(|set| set.rules_out(span.clone())) {
            return Ok(None);
        }
        rows.clone()
    } else {
        match ZoneSet::first_left(&sets, span.clone()) {
            Some(first) if first > span.start => rows.clone().intersect_range(first..span.end),
            Some(_) => rows.clone(),
            None => RowSelection::empty(),
        }
    };
    pending.narrowed(rows, &sets).map(Some)
}

impl VortexRdfStore {
    /// Whether `column`'s bounds over the whole base settle `keep` for every
    /// view of it, no row read: `Some(false)` where they hold none of its
    /// codes, `Some(true)` where they hold only its codes, with zones on
    /// (with them off the bounds only refute, as a zone's do); `None` where
    /// they hold some, or the column has no exact bounds
    /// ([`Backend::column_bounds`](crate::store::Backend::column_bounds)).
    pub(super) fn settled_by_bounds(&self, column: QuadColumn, keep: &Keep) -> Option<bool> {
        let (min, max) = self.quads.backend.column_bounds(column)?;
        let all = keep
            .zone_codes()
            .on_bounds(min, max)
            .filter(|&all| !all || zones_enabled())?;
        observe!(KeepSettled { none: !all });
        Some(all)
    }

    /// The rows of `selection` whose code in `column` the keep's `test`
    /// admits, its zones classed first where `zones` has the keep's checks
    /// ([`keep_zone_set`]): the selected rows in zones holding none of its
    /// codes skipped, those in zones holding only its codes taken, and the
    /// rest passed ([`keep_by_pass`](Self::keep_by_pass)), the kept rows in
    /// base order. A run of rows (every row, or a range) is passed a run of
    /// mixed zones at a time, so no row of it is listed to be tested; an id
    /// list at once, its ids in mixed zones. A selection whose zones are all
    /// mixed is passed as it is.
    pub(super) fn keep_by_zones(
        struct_arr: &StructArray,
        base: &ArrayRef,
        probes: &StructProbes,
        selection: &RowSelection,
        column: QuadColumn,
        test: &KeepTest,
        zones: Option<&ZoneSet>,
    ) -> Result<RowSelection> {
        let base_len = base.len();
        let pass =
            |part: &RowSelection| Self::keep_by_pass(struct_arr, base, probes, part, column, test);
        let runs = zones
            .zip(selection.as_rows(base_len).span())
            .map(|(zones, span)| zones.class_runs(span));
        let Some(runs) = runs.filter(|runs| !runs.none.is_empty() || !runs.all.is_empty()) else {
            return pass(selection);
        };
        let taken = selection.clone().intersect_runs(&runs.all);
        let mixed: Vec<RowSelection> = match selection.clip_runs(&runs.mixed) {
            Some(runs) => runs.into_iter().map(RowSelection::Range).collect(),
            None => vec![selection.clone().intersect_runs(&runs.mixed)],
        };
        observe!(KeepZones {
            skipped: (selection.len(base_len) - taken.len(base_len)) as u64
                - mixed
                    .iter()
                    .map(|part| part.len(base_len) as u64)
                    .sum::<u64>(),
            taken: taken.len(base_len) as u64,
            tested: mixed.iter().map(|part| part.len(base_len) as u64).sum(),
        });
        let tested = mixed
            .iter()
            .filter(|part| !part.is_empty(base_len))
            .map(pass)
            .collect::<Result<Vec<_>>>()?;
        Ok(merged(taken, concatenated(tested, base_len), base_len))
    }
}

/// `parts`, disjoint selections of a base of `base_len` rows in base order,
/// as one selection: a lone part as it is, else their ids one part after
/// another.
fn concatenated(parts: Vec<RowSelection>, base_len: usize) -> RowSelection {
    let mut parts = parts.into_iter().filter(|part| !part.is_empty(base_len));
    let Some(first) = parts.next() else {
        return RowSelection::empty();
    };
    let Some(second) = parts.next() else {
        return first;
    };
    let mut ids: Vec<RowId> = rows(&first, base_len)
        .chain(rows(&second, base_len))
        .collect();
    for part in parts {
        ids.extend(rows(&part, base_len));
    }
    RowSelection::from_ids(ids.into())
}

/// The rows of `a` and `b`, disjoint selections of a base of `base_len`
/// rows, as one selection in base order: either as it is where the other
/// is empty, else their ids merged.
fn merged(a: RowSelection, b: RowSelection, base_len: usize) -> RowSelection {
    if b.is_empty(base_len) {
        return a;
    }
    if a.is_empty(base_len) {
        return b;
    }
    let mut ids = Vec::with_capacity(a.len(base_len) + b.len(base_len));
    let (mut a, mut b) = (rows(&a, base_len).peekable(), rows(&b, base_len).peekable());
    while let (Some(&x), Some(&y)) = (a.peek(), b.peek()) {
        ids.extend(if x < y { a.next() } else { b.next() });
    }
    ids.extend(a);
    ids.extend(b);
    RowSelection::from_ids(ids.into())
}

/// The base rows of `selection`, ascending.
fn rows(selection: &RowSelection, base_len: usize) -> impl Iterator<Item = RowId> + '_ {
    let (run, ids) = match selection.as_rows(base_len) {
        SelectedRows::Run(run) => (run.start as RowId..run.end as RowId, None),
        SelectedRows::Ids(ids) => (0..0, Some(ids.as_slice())),
    };
    run.chain(ids.into_iter().flatten().copied())
}

#[cfg(test)]
mod tests {
    use vortex_buffer::Buffer;

    use super::*;
    use crate::zone_stats::zone_map::ZONE_ROWS;
    use crate::zone_stats::zone_set::ZoneClass;

    /// A zone map of three full zones of these bounds.
    fn map(bounds: [(u64, u64); 3]) -> Option<Arc<ColumnZones>> {
        let mins = bounds.iter().map(|bound| bound.0).collect();
        let maxes = bounds.iter().map(|bound| bound.1).collect();
        let zones = ColumnZones::from_bounds(mins, maxes, ZONE_ROWS as u64, 3 * ZONE_ROWS as u64);
        Some(Arc::new(zones.unwrap()))
    }

    /// Several keeps' checks are one set, bit `i` the `i`-th keep's: a
    /// zone none of them rules out is all only where every keep's map holds
    /// only its codes, and a keep without a map is unsettled in every zone,
    /// so then no zone is all. No map, or a pass of no more than a zone's
    /// rows, asks no set.
    #[test]
    fn several_keeps_check_as_one_set() {
        let rows = 3 * ZONE_ROWS;
        let (s, g) = (Keep::Range(10, 20), Keep::Set(Buffer::from(vec![7])));
        let s_map = || map([(10, 19), (0, 5), (10, 19)]);
        let g_map = || map([(7, 7), (7, 7), (1, 9)]);
        let classes = |set: ZoneSet| (0..3).map(|zone| set.class(zone)).collect::<Vec<_>>();
        let both = keeps_zone_set([(&s, s_map()), (&g, g_map())], rows).unwrap();
        assert_eq!(
            classes(both),
            [
                ZoneClass::All,
                ZoneClass::None,
                ZoneClass::Mixed { unsettled: 1 << 1 }
            ]
        );
        let unzoned = keeps_zone_set([(&s, s_map()), (&g, None)], rows).unwrap();
        assert_eq!(
            classes(unzoned),
            [
                ZoneClass::Mixed { unsettled: 1 << 1 },
                ZoneClass::None,
                ZoneClass::Mixed { unsettled: 1 << 1 }
            ]
        );
        assert!(keeps_zone_set([(&s, None), (&g, None)], rows).is_none());
        assert!(keeps_zone_set([(&s, s_map())], ZONE_ROWS).is_none());
        assert!(keep_zone_set(s_map(), &s, rows).is_some());
    }

    /// Two disjoint selections merge in base order, whatever their shapes;
    /// an empty one leaves the other as it is.
    #[test]
    fn merged_selections_keep_base_order() {
        let ids = |ids: &[RowId]| RowSelection::from_ids(ids.iter().copied().collect());
        let rows_of = |selection: RowSelection| rows(&selection, 100).collect::<Vec<_>>();
        assert_eq!(
            rows_of(merged(RowSelection::Range(10..13), ids(&[2, 14, 40]), 100)),
            [2, 10, 11, 12, 14, 40]
        );
        assert_eq!(
            rows_of(merged(ids(&[1, 50]), RowSelection::Range(20..22), 100)),
            [1, 20, 21, 50]
        );
        assert!(matches!(
            merged(RowSelection::Range(3..9), RowSelection::empty(), 100),
            RowSelection::Range(range) if range == (3..9)
        ));
        assert!(matches!(
            merged(RowSelection::empty(), ids(&[4]), 100),
            RowSelection::Ids(ids) if ids.as_slice() == [4]
        ));
    }

    /// Selections in base order concatenate into their rows one after
    /// another, empty ones dropped; a lone one stays as it is.
    #[test]
    fn concatenated_selections_follow_each_other() {
        let ids = |ids: &[RowId]| RowSelection::from_ids(ids.iter().copied().collect());
        let parts = vec![
            ids(&[1, 4]),
            RowSelection::empty(),
            RowSelection::Range(10..12),
            ids(&[30]),
        ];
        assert_eq!(
            rows(&concatenated(parts, 100), 100).collect::<Vec<_>>(),
            [1, 4, 10, 11, 30]
        );
        assert!(matches!(
            concatenated(vec![RowSelection::empty(), RowSelection::Range(3..9)], 100),
            RowSelection::Range(range) if range == (3..9)
        ));
        assert!(concatenated(vec![RowSelection::empty()], 100).is_empty(100));
    }
}
