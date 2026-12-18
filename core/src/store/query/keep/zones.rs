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

use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::arrays::StructArray;

use super::{Keep, KeepTest};
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::probes::StructProbes;
use crate::store::scan::residual::asks_statistics;
use crate::store::schema::{QuadColumn, RowId};
use crate::store::view::selection::{RowSelection, SelectedRows};
use crate::zone_stats::codes::ZoneCodes;
use crate::zone_stats::rules::zones_enabled;
use crate::zone_stats::zone_map::ColumnZones;
use crate::zone_stats::zone_set::{ZoneCheck, ZoneSet};

impl Keep {
    /// The codes this keep admits, as a zone check reads them.
    pub(super) fn zone_codes(&self) -> ZoneCodes {
        match self {
            Keep::Set(codes) => ZoneCodes::Set(codes.clone()),
            Keep::Range(lo, hi) => ZoneCodes::Range(*lo..*hi),
        }
    }
}

/// The zone checks of `keep` against `zones`, its column's zone map, for a
/// pass over `rows` selected rows: `None` without a zone map, or for a pass
/// of no more than a zone's rows, which no zone can narrow by much
/// ([`asks_statistics`]); by the bounds alone with zones off
/// ([`ZoneSet::bounds_only`]).
pub(super) fn keep_zone_set(
    zones: Option<Arc<ColumnZones>>,
    keep: &Keep,
    rows: usize,
) -> Option<ZoneSet> {
    if !asks_statistics(rows) {
        return None;
    }
    let check = ZoneCheck {
        bit: 0,
        codes: keep.zone_codes(),
        zones: zones?,
    };
    let set = ZoneSet::new(vec![check], 0)?;
    Some(match zones_enabled() {
        true => set,
        false => set.bounds_only(),
    })
}

impl VortexRdfStore {
    /// Whether `column`'s bounds over the whole base settle `keep` for every
    /// view of it, no row read: `Some(false)` where they hold none of its
    /// codes, `Some(true)` where they hold only its codes, with zones on
    /// (with them off the bounds only refute, as a zone's do); `None` where
    /// they hold some, or the column has no exact bounds
    /// ([`Backend::column_bounds`](crate::store::Backend::column_bounds)).
    pub(super) fn settled_by_bounds(&self, column: QuadColumn, keep: &Keep) -> Option<bool> {
        let (min, max) = self.quads.backend.column_bounds(column.name())?;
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
    /// rest passed at once ([`keep_by_pass`](Self::keep_by_pass)), the kept
    /// rows in base order. A selection whose zones are all mixed is passed
    /// as it is.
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
        let runs = zones
            .zip(selection.as_rows(base_len).span())
            .map(|(zones, span)| zones.class_runs(span));
        let Some(runs) = runs.filter(|runs| !runs.none.is_empty() || !runs.all.is_empty()) else {
            return Self::keep_by_pass(struct_arr, base, probes, selection, column, test);
        };
        let taken = selection.clone().intersect_runs(&runs.all);
        let mixed = selection.clone().intersect_runs(&runs.mixed);
        observe!(KeepZones {
            skipped: (selection.len(base_len) - taken.len(base_len) - mixed.len(base_len)) as u64,
            taken: taken.len(base_len) as u64,
            tested: mixed.len(base_len) as u64,
        });
        let tested = match mixed.is_empty(base_len) {
            true => mixed,
            false => Self::keep_by_pass(struct_arr, base, probes, &mixed, column, test)?,
        };
        Ok(merged(taken, tested, base_len))
    }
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
    use super::*;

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
}
