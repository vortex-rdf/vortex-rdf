//! The in-memory runs lazy row ids read: a component's matched run, shared
//! with a served view's plan ([`ComponentRun`]); the rows a narrowing left
//! of it ([`NarrowedRun`]); and a run that keeps only its bound graph's
//! rows, checked inside its component ([`CheckedRun`]). Each finds its ids
//! once and keeps them.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use vortex_array::ArrayRef;
use vortex_buffer::Buffer;
use vortex_rdf_encoded_search::{OwnedSortedProbe, SortedProbe};

use crate::error::Result;
use crate::store::indexes::get_or_try_init;
use crate::store::indexes::graph_check::GraphCheck;
use crate::store::indexes::row_ids::{probed_row_ids, probed_row_ids_at, run_order_row_ids};
use crate::store::indexes::serve::ServedSpan;
use crate::store::schema::RowId;
use crate::store::view::selection::{RowSelection, window_rows};

/// An in-memory component's matched run of base row ids, which the view's
/// lazy ids and its serve plan share: the run's slice of the component's rid
/// column, and the ids it decodes to in base order and in the component's
/// own order, each computed once. A served read takes the run order; a
/// consumer that needs base order sorts once, from the run order when that
/// is decoded.
///
pub(crate) struct ComponentRun {
    /// The run's slice of the component's rid column.
    pub(super) rids: ArrayRef,
    /// Whether the rids are already in row id order, as a reference
    /// component's are within one value (its rows are ordered by
    /// `(val, rid)`), so a window of the run can be cut before anything is
    /// decoded.
    pub(super) ascending: bool,
    /// The ids in base order.
    pub(super) sorted: OnceLock<Buffer<RowId>>,
    /// The ids in the component's order.
    pub(super) run_order: OnceLock<Buffer<RowId>>,
}

impl ComponentRun {
    /// The run whose rid-column slice is `rids`, `ascending` when those rids
    /// are already in row id order.
    pub(crate) fn new(rids: ArrayRef, ascending: bool) -> Self {
        Self {
            rids,
            ascending,
            sorted: OnceLock::new(),
            run_order: OnceLock::new(),
        }
    }

    /// The run's ids in the component's order, decoded on the first call
    /// ([`run_order_row_ids`]) and kept: the one decode a served view's reads
    /// and its lazy ids share.
    pub(crate) fn run_order(&self) -> Result<Buffer<RowId>> {
        get_or_try_init(&self.run_order, || run_order_row_ids(self.rids.clone()))
    }

    /// The run's ids in the component's order, once a read has decoded them
    /// ([`run_order`](Self::run_order)): what a part of the run is cut from
    /// rather than read again.
    pub(crate) fn decoded(&self) -> Option<&Buffer<RowId>> {
        self.run_order.get()
    }

    /// The ids of the component rows `runs` (ascending runs of this run,
    /// which starts at component row `start`), in the component's order:
    /// cut from the run's ids where a read has decoded them, or where `runs`
    /// take a quarter of the run or more ([`decodes_whole`](Self::decodes_whole)),
    /// which decodes them once for this and every later read of the run;
    /// else read off the component's rid column at those rows alone through
    /// its `probe` ([`probed_row_ids`]), so a smaller part never decodes the
    /// whole unless no probe reads the column.
    pub(crate) fn ids_at(
        &self,
        start: u64,
        probe: Option<&SortedProbe<'_>>,
        runs: &[Range<u64>],
    ) -> Result<Buffer<RowId>> {
        let rows = runs.iter().map(|run| (run.end - run.start) as usize).sum();
        if !self.decodes_whole(rows)
            && self.decoded().is_none()
            && let Some(probe) = probe
        {
            return probed_row_ids(probe, runs);
        }
        let ids = self.run_order()?;
        let slots = |run: &Range<u64>| (run.start - start) as usize..(run.end - start) as usize;
        Ok(match runs {
            [run] => ids.slice(slots(run)),
            _ => runs
                .iter()
                .flat_map(|run| ids[slots(run)].iter().copied())
                .collect(),
        })
    }

    /// The ids of the component rows at `positions` (ascending rows of this
    /// run, which starts at component row `start`), in their order: picked
    /// from the run's ids where a read has decoded them, or where
    /// `positions` is every row of the run; else read off the component's
    /// rid column at those rows alone through its `probe`
    /// ([`probed_row_ids_at`]). Unlike [`ids_at`](Self::ids_at)'s runs, a
    /// quarter of the run or more is read at its rows too: the rows a keep's
    /// pass admits cost less to read there than the run's whole decode, and
    /// the pass, not this read, is most of a repeated keep.
    pub(crate) fn ids_at_positions(
        &self,
        start: u64,
        probe: Option<&SortedProbe<'_>>,
        positions: &[u64],
    ) -> Result<Buffer<RowId>> {
        if positions.len() < self.rids.len()
            && self.decoded().is_none()
            && let Some(probe) = probe
        {
            return probed_row_ids_at(probe, positions);
        }
        let ids = self.run_order()?;
        Ok(positions
            .iter()
            .map(|&position| ids[(position - start) as usize])
            .collect())
    }

    /// Whether `rows` of the run take a quarter of it or more (a deep
    /// window, each of four partitions): their ids are then cut from the
    /// run's, decoded whole once, rather than read at those rows. Reading
    /// that many rows' ids through the rid probe costs a good part of the
    /// whole decode, which every later narrowing of the run cuts from, as an
    /// engine paging or partitioning a view reads it again.
    fn decodes_whole(&self, rows: usize) -> bool {
        rows.saturating_mul(4) >= self.rids.len()
    }
}

/// The rows a narrowing of an in-memory served view left of its
/// component's matched run, as runs of the component, and their ids in the
/// component's order and in base order, each read once at those rows and
/// kept ([`ComponentRun::ids_at`]): a count of them reads none.
pub(crate) struct NarrowedRun {
    /// The matched run the rows are part of.
    run: Arc<ComponentRun>,
    /// Where that run starts in the component.
    start: u64,
    /// The component's rid column through its probe, which reads it at the
    /// rows alone; `None` where no probe reads the column.
    probe: Option<Arc<OwnedSortedProbe>>,
    /// The rows: ascending, disjoint runs of the component.
    runs: Box<[Range<u64>]>,
    /// How many rows the runs hold.
    pub(super) len: usize,
    run_order: OnceLock<Buffer<RowId>>,
    pub(super) sorted: OnceLock<Buffer<RowId>>,
}

impl NarrowedRun {
    /// The rows `runs` (ascending runs) of `run`, which starts at component
    /// row `start`, their ids read through `probe`, the component's rid
    /// column's.
    pub(crate) fn new(
        run: Arc<ComponentRun>,
        start: u64,
        probe: Option<Arc<OwnedSortedProbe>>,
        runs: &[Range<u64>],
    ) -> Self {
        Self {
            run,
            start,
            probe,
            runs: runs.into(),
            len: runs.iter().map(|run| (run.end - run.start) as usize).sum(),
            run_order: OnceLock::new(),
            sorted: OnceLock::new(),
        }
    }

    /// The rows' ids in the component's order, read on the first call and
    /// kept.
    pub(super) fn run_order(&self) -> Result<Buffer<RowId>> {
        get_or_try_init(&self.run_order, || {
            let probe = self.probe.as_deref().map(OwnedSortedProbe::probe);
            self.run.ids_at(self.start, probe, &self.runs)
        })
    }
}

/// An in-memory component's matched run that keeps only the rows of its bound
/// graph, checked inside the component ([`GraphCheck`]): the run's slice of
/// the component's rid column, and, each found once and kept, the matches'
/// count, their ids in the component's order and in base order, and the
/// span a serve plan of the run covers. The plan serves the matches: found
/// whole on its first read ([`served_span`](Self::served_span)), or a
/// window's alone ([`served_window`](Self::served_window)).
pub(crate) struct CheckedRun {
    /// The run's slice of the component's rid column.
    pub(super) rids: ArrayRef,
    /// Whether the rids are already in row id order (a reference
    /// component's), so a window of the matches is cut in run order.
    pub(super) ascending: bool,
    check: GraphCheck,
    count: OnceLock<usize>,
    run_order: OnceLock<Buffer<RowId>>,
    pub(super) sorted: OnceLock<Buffer<RowId>>,
    served: OnceLock<ServedSpan>,
}

impl CheckedRun {
    /// The run whose rid-column slice is `rids` (`ascending` when those rids
    /// are in row id order), keeping the rows of the graph `check` checks.
    pub(crate) fn new(rids: ArrayRef, ascending: bool, check: GraphCheck) -> Self {
        Self {
            rids,
            ascending,
            check,
            count: OnceLock::new(),
            run_order: OnceLock::new(),
            sorted: OnceLock::new(),
            served: OnceLock::new(),
        }
    }

    /// How many rows match, when known without counting: once counted, or
    /// once the ids or the served span are found.
    pub(super) fn known_len(&self) -> Option<usize> {
        self.count
            .get()
            .copied()
            .or_else(|| self.sorted.get().or(self.run_order.get()).map(Buffer::len))
            .or_else(|| self.served.get().map(ServedSpan::len))
    }

    /// How many rows match: known, else counted zone by zone
    /// ([`GraphCheck::count`]) and kept.
    pub(super) fn count(&self) -> Result<usize> {
        match self.known_len() {
            Some(known) => Ok(known),
            None => get_or_try_init(&self.count, || self.check.count()),
        }
    }

    /// `min(matches, limit)`: from the count when known, else the zones
    /// counted only until `limit` matches are ([`GraphCheck::count_capped`]).
    pub(super) fn count_capped(&self, limit: usize) -> Result<usize> {
        Ok(match self.known_len() {
            Some(known) => known,
            None => self.check.count_capped(limit)?,
        }
        .min(limit))
    }

    /// The matches' ids in the component's order, found on the first call
    /// ([`GraphCheck::ids`]) and kept.
    pub(super) fn run_order(&self) -> Result<Buffer<RowId>> {
        get_or_try_init(&self.run_order, || self.check.ids(&self.rids))
    }

    /// The matches, in the component's order, as the span a served view
    /// covers, found on the first call ([`GraphCheck::served_span`]) and
    /// kept: what a serve plan of the run serves
    /// ([`span`](crate::store::indexes::InMemoryServePlan::span)).
    pub(crate) fn served_span(&self) -> Result<&ServedSpan> {
        if let Some(span) = self.served.get() {
            return Ok(span);
        }
        let span = self.check.served_span(&self.rids)?;
        Ok(self.served.get_or_init(|| span))
    }

    /// The matches' served span, once a read has found it
    /// ([`served_span`](Self::served_span)).
    pub(crate) fn found_span(&self) -> Option<&ServedSpan> {
        self.served.get()
    }

    /// The matches among the component rows `runs` (ascending runs of the
    /// run), in the component's order, as the span a served view covers:
    /// cut from the served span once a read has found it, else checked over
    /// those rows alone ([`GraphCheck::served_span_in`]) and not kept. What
    /// a lookup of the run keeps of the rows it found.
    pub(crate) fn served_in(&self, runs: &[Range<u64>]) -> Result<ServedSpan> {
        match self.served.get() {
            Some(span) => Ok(span.in_runs(runs)),
            None => self.check.served_span_in(&self.rids, runs),
        }
    }

    /// The matches part by part, in the component's order, each handed to
    /// `take` as component rows until it answers `false`, and none kept
    /// ([`GraphCheck::walk`]): what a keep's pass that stops at a read's
    /// reach walks, checking the run only as far as it reaches.
    pub(crate) fn walk(
        &self,
        want: usize,
        take: impl FnMut(RowSelection) -> Result<bool>,
    ) -> Result<()> {
        self.check.walk(want, take)
    }

    /// The matches `offset..offset + limit`, in the component's order, as
    /// the span a served window covers: cut from the served span when it is
    /// found, else read from the zones the window spans
    /// ([`GraphCheck::window_span`]). `None` for a window that holds no
    /// match.
    pub(crate) fn served_window(&self, offset: usize, limit: usize) -> Result<Option<ServedSpan>> {
        match self.served.get() {
            Some(span) => Ok(span.window(offset, limit)),
            None => self.check.window_span(&self.rids, offset, limit),
        }
    }

    /// The matches `offset..offset + limit` of a run whose rids ascend, in
    /// base row order: cut from the ids when they are found, else read from
    /// the zones the window spans ([`GraphCheck::window`]).
    pub(super) fn window(&self, offset: usize, limit: usize) -> Result<Buffer<RowId>> {
        match self.sorted.get().or(self.run_order.get()) {
            Some(ids) => {
                let rows = window_rows(offset, limit, ids.len() as u64)
                    .map_or(0..0, |rows| rows.start as usize..rows.end as usize);
                Ok(ids.slice(rows))
            }
            None => self.check.window(&self.rids, offset, limit),
        }
    }
}
