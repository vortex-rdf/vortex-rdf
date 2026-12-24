//! The graph check of an in-memory index run bound to a graph
//! ([`GraphCheck`]): the run's rows are contiguous in its component, so the
//! component's own graph column checks them zone by zone, as a file's located
//! run checks its rows, in place of the graph compared at the base rows the
//! run lists, scattered over the base.
//!
//! The check is the residual compare over the component's rows
//! ([`ResidualCompare`]), with the graph its one equality and the run its
//! selection: each zone the run touches is decided by the component's zone
//! map of its graph column, a one-check [`ZoneSet`]. A mixed zone is counted
//! from its recorded graphs when the run holds the whole zone, else on the
//! graph column's encoding (`count_eq`), else by comparing its graphs; its
//! matching rows are found on the encoding (`eq_offsets`). A string graph
//! column's (the `Default` and `TypedObject` layouts') zones are decided by
//! its string zone map, and its mixed zones compared. A window of a run
//! whose ids ascend, or of a served run, read in the component's order,
//! skips the zones before it by their counts, then reads the zones from the
//! one holding its first match in runs that grow in the rows they read,
//! until it fills. The matches' positions map to row ids through the run's
//! slice of the `rid` column, each zone holding matches decoded once.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::scalar::Scalar;
use vortex_buffer::{Buffer, BufferMut};

use super::components::IndexComponent;
use super::row_ids::run_order_row_ids;
use super::serve::{ServedRows, ServedSpan};
use crate::error::Result;
use crate::store::probes::StructProbes;
use crate::store::scan::residual::{Classes, ResidualCompare, ResidualTable, extend_rows};
use crate::store::schema::{COL_G, RowId};
use crate::store::view::selection::{RowSelection, SelectedRows};
use crate::zone_stats::zone_map::ZONE_ROWS;
use crate::zone_stats::zone_set::{ZoneCheck, ZoneSet};

/// A run's check of its bound graph inside its component: the residual
/// compare of the component's graph column against the graph (its code, or
/// under a string layout its spelling) over the run's rows of the
/// component.
pub(crate) struct GraphCheck {
    /// The run's rows of the component.
    rows: Range<usize>,
    /// The component's rows, whose address its probes are resolved for.
    table: ArrayRef,
    /// The component's encoded-search probes over its columns.
    probes: Arc<StructProbes>,
    /// The run's rows, as the compare's selection.
    selection: RowSelection,
    /// The one equality: the graph column against the bound graph.
    eqs: [(&'static str, Scalar); 1],
    /// The graph checked against the zone map of the component's graph
    /// column (a code column's with each zone's recorded graphs, or a
    /// string column's), as bit 0.
    classes: Classes,
}

impl GraphCheck {
    /// The check of the graph `graph` (its native probe value: a code, or a
    /// string layout's spelling) over `component`'s rows `rows` (a run, not
    /// empty), `check` being the graph's check against the zone map of the
    /// component's graph column ([`IndexComponent::zones`]), as bit 0.
    pub(crate) fn new(
        component: &IndexComponent,
        rows: Range<usize>,
        graph: Scalar,
        check: ZoneCheck,
    ) -> Result<Self> {
        let set = ZoneSet::new(vec![check], 0).expect("one check is of one geometry");
        Ok(Self {
            selection: RowSelection::Range(rows.start as u64..rows.end as u64),
            rows,
            table: component.rows()?.as_ref().clone(),
            probes: component.probes_arc(),
            eqs: [(COL_G, graph)],
            classes: Classes::Zoned(set),
        })
    }

    /// The compare of the run's graph.
    fn compare(&self) -> ResidualCompare<'_> {
        self.compare_over(&self.selection)
    }

    /// The compare of the graph over `selection`, rows of the run: its zones
    /// decided by the zone map as the whole run's are.
    fn compare_over<'c>(&'c self, selection: &'c RowSelection) -> ResidualCompare<'c> {
        ResidualCompare {
            table: ResidualTable {
                rows: &self.table,
                probes: &self.probes,
                component: true,
            },
            selection,
            eqs: &self.eqs,
            classes: &self.classes,
            t: None,
        }
    }

    /// How many of the run's rows hold the graph.
    pub(crate) fn count(&self) -> Result<usize> {
        self.compare().count(None)
    }

    /// `min(matches, limit)` at least, and never more than the matches: the
    /// zones counted in run order only until `limit` matches are, so a
    /// capped count stops at the zone that meets its cap.
    pub(crate) fn count_capped(&self, limit: usize) -> Result<usize> {
        self.compare().count(Some(limit))
    }

    /// The run's matches part by part, in run order, each handed to `take`
    /// as component rows until it answers `false`: the zones in runs that
    /// grow in the rows they read ([`ResidualCompare::walk`]), so a pass
    /// that stops early checks only the zones it reached. `want` is how many
    /// matches the walk is for.
    pub(crate) fn walk(
        &self,
        want: usize,
        take: impl FnMut(RowSelection) -> Result<bool>,
    ) -> Result<()> {
        self.compare().walk(want, take)
    }

    /// The ids of the run's rows that hold the graph, in run order, `rids`
    /// being the run's slice of the rid column: the zones of the graph alone
    /// decoded whole, the mixed ones' matching rows picked, and a zone
    /// holding none of the graph's rows neither read nor decoded.
    pub(crate) fn ids(&self, rids: &ArrayRef) -> Result<Buffer<RowId>> {
        let matched = self.compare().rows()?;
        self.ids_at(rids, &matched)
    }

    /// The run's rows that hold the graph, in run order, as the span a
    /// served view covers ([`ServedSpan`]), `rids` being the run's slice of
    /// the rid column: one range of the component, its ids unread, when they
    /// are contiguous; else each one's position in the component beside its
    /// row id. Found as [`ids`](Self::ids) finds them.
    pub(crate) fn served_span(&self, rids: &ArrayRef) -> Result<ServedSpan> {
        self.span_of(rids, self.compare().rows()?)
    }

    /// The run's matches among the component rows `runs` (ascending runs of
    /// the run), in run order, as the span a served view covers
    /// ([`span_of`](Self::span_of)), `rids` being the run's slice of the rid
    /// column: each run compared on its own ([`compare_over`](Self::compare_over)),
    /// so no row past them is read. What a lookup of the run keeps of the
    /// rows it found while the run's check is pending.
    pub(crate) fn served_span_in(
        &self,
        rids: &ArrayRef,
        runs: &[Range<u64>],
    ) -> Result<ServedSpan> {
        let matched =
            |run: &Range<u64>| self.compare_over(&RowSelection::Range(run.clone())).rows();
        if let [run] = runs {
            return self.span_of(rids, matched(run)?);
        }
        let mut positions = Vec::new();
        for run in runs {
            extend_rows(&mut positions, &matched(run)?, self.table.len());
        }
        self.span_of(rids, RowSelection::from_ids(positions.into()))
    }

    /// The run's matches `offset..offset + limit`, in run order, as the span
    /// a served window covers, `rids` being the run's slice of the rid
    /// column: found as [`window`](Self::window) finds them, each beside its
    /// row id. `None` for a window that holds no match.
    pub(crate) fn window_span(
        &self,
        rids: &ArrayRef,
        offset: usize,
        limit: usize,
    ) -> Result<Option<ServedSpan>> {
        let positions = self.compare().window(offset, limit)?;
        if positions.is_empty() {
            return Ok(None);
        }
        self.span_of(rids, RowSelection::Ids(positions)).map(Some)
    }

    /// The component rows `matched` (matches of the run, in run order) as
    /// the span a served view covers: one range of the component, its ids
    /// unread, for a run of them; else each one's position beside its row
    /// id, `rids` being the run's slice of the rid column.
    fn span_of(&self, rids: &ArrayRef, matched: RowSelection) -> Result<ServedSpan> {
        let positions: Buffer<u64> = match matched.as_rows(self.table.len()) {
            SelectedRows::Run(run) => {
                return Ok(ServedSpan::Range(run.start as u64..run.end as u64));
            }
            SelectedRows::Ids(positions) => positions.clone(),
        };
        let ids = self.ids_at(rids, &matched)?;
        let rows = positions.iter().copied().zip(ids.iter().copied());
        Ok(ServedSpan::Kept(Arc::new(ServedRows::collect(
            rows,
            ids.len(),
            Some,
        ))))
    }

    /// The ids of the run's matches `offset..offset + limit`, in run order,
    /// `rids` being the run's slice of the rid column: the zones before the
    /// window skipped by their counts, the rest read in growing runs only
    /// until it fills ([`ResidualCompare::window`]); a window of no rows
    /// reads nothing.
    pub(crate) fn window(
        &self,
        rids: &ArrayRef,
        offset: usize,
        limit: usize,
    ) -> Result<Buffer<RowId>> {
        let positions = self.compare().window(offset, limit)?;
        self.ids_at(rids, &RowSelection::Ids(positions))
    }

    /// The row ids `rids` (the run's slice of the rid column) lists at the
    /// component rows `matched`, in order: a run's decoded at once, an id
    /// list's a zone at a time, each zone's span of them decoded once.
    fn ids_at(&self, rids: &ArrayRef, matched: &RowSelection) -> Result<Buffer<RowId>> {
        let start = self.rows.start as u64;
        let in_run = |rows: Range<u64>| (rows.start - start) as usize..(rows.end - start) as usize;
        let positions = match matched.as_rows(self.table.len()) {
            SelectedRows::Run(run) if run.is_empty() => return Ok(Buffer::empty()),
            SelectedRows::Run(run) => {
                return run_order_row_ids(rids.slice(in_run(run.start as u64..run.end as u64))?);
            }
            SelectedRows::Ids(positions) => positions,
        };
        let zone = ZONE_ROWS as u64;
        let mut ids = BufferMut::with_capacity(positions.len());
        let mut at = 0;
        while at < positions.len() {
            let first = positions[at];
            let zone_end = (first / zone + 1) * zone;
            let end = at + positions[at..].partition_point(|&row| row < zone_end);
            let decoded = run_order_row_ids(rids.slice(in_run(first..positions[end - 1] + 1))?)?;
            ids.extend(
                positions[at..end]
                    .iter()
                    .map(|&row| decoded[(row - first) as usize]),
            );
            at = end;
        }
        Ok(ids.freeze())
    }
}
