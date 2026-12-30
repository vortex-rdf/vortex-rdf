//! A keep's pass by its column's zones: the zones of the selected rows are
//! classed against the keep's codes ([`ZoneSet::class_runs`]) before a row
//! is read. A zone whose bounds, or recorded values, hold none of the codes
//! is skipped; a zone holding only kept codes is taken whole, untested; the
//! rows of the zones left are passed in one call
//! ([`keep_by_pass`](VortexRdfStore::keep_by_pass)), and the taken and the
//! passed rows are merged in base order. With zones off
//! (`VORTEX_RDF_ZONES=0`) the bounds alone skip zones and none is taken.
//! Before any of it, the view's own bounds, or its column's over the whole
//! base, may settle the keep
//! ([`settled_by_bounds`](VortexRdfStore::settled_by_bounds)), and a list of
//! keeps is settled whole before any of them runs
//! ([`settled_keeps`](VortexRdfStore::settled_keeps)).
//! In memory, a compare left pending skips the zones holding none of the
//! codes as it walks the rows it still has to compare
//! ([`compare_narrowed_by_zones`]), so neither the compare nor the pass
//! reads them where it goes zone by zone.

use std::borrow::Cow;
use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::arrays::StructArray;

use super::codes::{Keep, KeepTest, ascending_unique};
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::probes::StructProbes;
use crate::store::scan::residual::asks_statistics;
use crate::store::schema::{QuadColumn, RowId, TermCode};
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
            Keep::Ranges(ranges) => ZoneCodes::Ranges(ranges.bounds().clone()),
        }
    }

    /// How rows of exact bounds `min..=max` stand on this keep, as
    /// [`ZoneCodes::on_bounds`] answers on its codes (crossed bounds settling
    /// nothing), with no pass over a
    /// set's codes: a binary search finds those within the bounds, and they
    /// fill the bounds only where they are as many as the codes the bounds
    /// span, a code a set built by hand names twice counted once.
    pub(super) fn on_bounds(&self, min: TermCode, max: TermCode) -> Option<bool> {
        let Keep::Set(codes) = self else {
            return self.zone_codes().on_bounds(min, max);
        };
        if min > max {
            return None;
        }
        let codes = &codes[codes.partition_point(|&code| code < min)..];
        let inside = &codes[..codes.partition_point(|&code| code <= max)];
        if inside.is_empty() {
            return Some(false);
        }
        let span = u128::from(max - min) + 1;
        if (inside.len() as u128) < span {
            return None;
        }
        let distinct = 1 + inside.windows(2).filter(|pair| pair[0] != pair[1]).count();
        (distinct as u128 == span).then_some(true)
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
            Some(zones) => checks.push(ZoneCheck::codes(bit, keep.zone_codes(), zones)),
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
    /// Whether bounds on `column` settle `keep` for this view, no row read
    /// and no pass over a set's codes ([`Keep::on_bounds`]): `Some(false)`
    /// where they hold none of its codes, `Some(true)` where they hold only
    /// its codes, `None` where they hold some, or no exact bounds are known.
    /// The view's own bounds where it knows them for free
    /// ([`view_code_bounds`](Self::view_code_bounds): the code an unserved
    /// pending run's named pattern binds, a code a file view's pushed-down
    /// equality binds, a subject-sorted in-memory run's first and last
    /// subjects) settle it as a pinned code does, and where they settle
    /// nothing the base's, which hold them, settle nothing either;
    /// else the column's over the whole base
    /// ([`Backend::column_bounds`](crate::store::Backend::column_bounds)),
    /// which hold only its codes only with zones on (with them off they
    /// only refute, as a zone's do).
    pub(super) fn settled_by_bounds(&self, column: QuadColumn, keep: &Keep) -> Option<bool> {
        let all = match self.view_code_bounds(column) {
            Some((min, max)) => keep.on_bounds(min, max)?,
            None => {
                let (min, max) = self.quads.backend.column_bounds(column)?;
                keep.on_bounds(min, max)
                    .filter(|&all| !all || zones_enabled())?
            }
        };
        observe!(KeepSettled { none: !all });
        Some(all)
    }

    /// `keeps`, a list run together, settled before any of them runs, in
    /// the order given: `None` where one holds none of the view's codes (an
    /// empty keep, or one its bounds settle so,
    /// [`settled_by_bounds`](Self::settled_by_bounds)), the view then empty
    /// before any other keep is looked up or passed; else the keeps the
    /// bounds leave unsettled, those holding every code dropped. Borrowed
    /// where none is dropped.
    pub(in crate::store::query) fn settled_keeps<'k>(
        &self,
        keeps: &'k [(QuadColumn, Keep)],
    ) -> Option<Cow<'k, [(QuadColumn, Keep)]>> {
        let mut left: Option<Vec<(QuadColumn, Keep)>> = None;
        for (at, (column, keep)) in keeps.iter().enumerate() {
            let settled = if keep.is_empty() {
                Some(false)
            } else {
                self.settled_by_bounds(*column, keep)
            };
            match settled {
                Some(false) => return None,
                Some(true) => {
                    left.get_or_insert_with(|| keeps[..at].to_vec());
                }
                None => {
                    if let Some(left) = &mut left {
                        left.push((*column, keep.clone()));
                    }
                }
            }
        }
        Some(left.map_or(Cow::Borrowed(keeps), Cow::Owned))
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

    /// A keep settles on exact bounds as counting the codes of the bounds it
    /// admits does: every range and every set of a small code space, a
    /// set's codes each named once, each twice, or every other one twice (a
    /// set built by hand may name a code twice), and every keep of the
    /// ranges its codes fill ([`Keep::ranges`]), over every bounds within
    /// it; and at the top of the codes, where the bounds' count of codes
    /// would overflow.
    #[test]
    fn a_keep_on_bounds_counts_the_codes_it_admits() {
        let counted = |keep: &Keep, min: u64, max: u64| match (min..=max)
            .filter(|&code| keep.admits(code))
            .count() as u64
        {
            0 => Some(false),
            held if held == max - min + 1 => Some(true),
            _ => None,
        };
        let mut keeps: Vec<Keep> = Vec::new();
        for lo in 0..=9 {
            for hi in lo..=9 {
                keeps.push(Keep::Range(lo, hi));
            }
        }
        for bits in 1u32..1 << 8 {
            let codes: Vec<u64> = (0..8).filter(|code| bits >> code & 1 == 1).collect();
            let named = |times: &dyn Fn(usize) -> usize| {
                let named = codes.iter().enumerate();
                Keep::Set(
                    named
                        .flat_map(|(at, &code)| vec![code; times(at)])
                        .collect(),
                )
            };
            keeps.push(named(&|_| 1));
            keeps.push(named(&|_| 2));
            keeps.push(named(&|at| 1 + at % 2));
            keeps.push(Keep::ranges(codes.iter().map(|&code| code..code + 1)));
        }
        // The sets of several runs of codes, one of three codes or more.
        let several = keeps.iter().filter(|keep| matches!(keep, Keep::Ranges(_)));
        assert_eq!(several.count(), 86, "keeps of several ranges");
        for keep in &keeps {
            for min in 0..=8 {
                for max in min..=8 {
                    assert_eq!(
                        keep.on_bounds(min, max),
                        counted(keep, min, max),
                        "{keep:?} on {min}..={max}"
                    );
                }
            }
        }
        let top = u64::MAX;
        assert_eq!(Keep::set([top]).on_bounds(top, top), Some(true));
        assert_eq!(
            Keep::set([top, top - 1]).on_bounds(top - 1, top),
            Some(true)
        );
        assert_eq!(Keep::set([0, top]).on_bounds(0, top), None);
        assert_eq!(Keep::Range(0, top).on_bounds(0, top), None);
        assert_eq!(Keep::Range(1, top).on_bounds(0, 0), Some(false));
        let ends = Keep::ranges([0..3, top - 3..top]);
        assert_eq!(ends.on_bounds(top - 3, top - 1), Some(true));
        assert_eq!(ends.on_bounds(3, top - 4), Some(false));
        assert_eq!(ends.on_bounds(top - 1, top), None);
    }

    /// Crossed bounds, a minimum above the maximum, which no valid zone or
    /// footer holds, settle no keep.
    #[test]
    fn crossed_bounds_settle_no_keep() {
        assert_eq!(Keep::set([3, 5, 9]).on_bounds(9, 3), None);
        assert_eq!(Keep::set([4]).on_bounds(9, 3), None);
        assert_eq!(Keep::range(0..100).on_bounds(50, 10), None);
        assert_eq!(Keep::ranges([0..100, 200..300]).on_bounds(50, 10), None);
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
