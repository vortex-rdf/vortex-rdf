//! Lazy row ids: the exact base row ids of an index resolution, run by the
//! first consumer that needs them ([`LazyRowIds`]); the in-memory run a
//! served view's plan reads beside them ([`ComponentRun`]); and the run that
//! keeps only its bound graph's rows, checked inside its component
//! ([`CheckedRun`]).

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use vortex_array::ArrayRef;
#[cfg(feature = "file-io")]
use vortex_array::scalar::Scalar;
use vortex_buffer::Buffer;
use vortex_rdf_encoded_search::{OwnedSortedProbe, SortedProbe};

use super::get_or_try_init;
use super::graph_check::GraphCheck;
#[cfg(feature = "file-io")]
use super::rid_reads::{read_located_rids, read_located_runs_rids, scan_index_row_ids};
use super::row_ids::{self, probed_row_ids, probed_row_ids_at, run_order_row_ids, sorted_row_ids};
use super::serve::ServedSpan;
use crate::error::Result;
use crate::observe::observe;
#[cfg(feature = "file-io")]
use crate::store::persist::native_file::{ChildReader, NativeStoreFile};
use crate::store::schema::RowId;
use crate::store::view::selection::{RowSelection, window_rows};

/// The exact base row ids of an index resolution whose consumer may not need
/// them (a served one, or a located run that is only counted or windowed):
/// the *recipe*, run by the first consumer that needs the selection, its
/// result in a cell shared by every clone of the view that carries it (a
/// narrowed view's excepted: [`Unsorted`](Self::Unsorted)). A serve plan
/// reads without the ids, which on file cost a whole extra scan of the index
/// child, and a located run's width counts without them.
///
/// Two consumers racing on first need may both run the recipe; the source is
/// immutable, so they compute the same ids, whichever stores first wins and
/// both return the stored buffer. No lock is held across the computation.
#[derive(Clone)]
pub(crate) enum LazyRowIds {
    /// In-memory: a component's matched run ([`ComponentRun`]), decoded and
    /// sorted on demand, shared with every clone and, for a served view, its
    /// serve plan.
    Component(Arc<ComponentRun>),
    /// In-memory: a component's matched run that keeps only its bound
    /// graph's rows, checked inside the component ([`CheckedRun`]), its
    /// count and ids found on demand and shared with every clone.
    Checked(Arc<CheckedRun>),
    /// In-memory: the rows a narrowing of a served view (a window, keep,
    /// partition or graph check) left of its component's matched run, as
    /// runs of the component ([`NarrowedRun`]): counted up front, their ids
    /// read at those rows alone on first need and shared with every clone.
    Narrowed(Arc<NarrowedRun>),
    /// A narrowed served view's ids, in any order (its index's), which count
    /// as they are; sorted into base order only on first need, into
    /// `sorted`: a cache each clone made before that copies rather than
    /// shares, as base-order consumers of a narrowed view are rare, so a
    /// narrowing allocates none.
    Unsorted {
        ids: Buffer<RowId>,
        sorted: OnceLock<Buffer<RowId>>,
    },
    /// File-backed: the rid-only pushed-down scan of the index child
    /// ([`scan_index_row_ids`]) the eager path would have run at match time,
    /// its ids kept in `sorted` for every clone. The child binds through its
    /// file's memo under its own name, so the deferred scan binds with the
    /// same identity every plan and eager scan of this component uses (see
    /// `BoundExprMemo`). `located` is the run of child rows the constraints
    /// select, when the resolver located it: exactly the rows the scan keeps,
    /// so its width is the ids' count. It answers
    /// [`len_if_known`](LazyRowIds::len_if_known) and nothing else: a serving
    /// child's rids follow its own sort order, so no window of the run is a
    /// window of its ids.
    #[cfg(feature = "file-io")]
    IndexChild {
        child: ChildReader,
        constraints: Vec<(&'static str, Scalar)>,
        located: Option<Range<u64>>,
        sorted: Arc<OnceLock<Buffer<RowId>>>,
    },
    /// File-backed: a located run of an index child's rid column, read on
    /// first need through [`read_located_rids`] and kept in `sorted` for
    /// every clone; its width is known up front, so a count reads none of
    /// it. `ascending` when the run's rids are already in row order, which a
    /// window of it reads by position.
    #[cfg(feature = "file-io")]
    LocatedRun {
        file: Arc<NativeStoreFile>,
        child: ChildReader,
        range: Range<u64>,
        ascending: bool,
        sorted: Arc<OnceLock<Buffer<RowId>>>,
    },
    /// File-backed: two or more runs of an index child's rows, ascending,
    /// that a narrowing of a served view kept or that a reference child's
    /// own `g` narrowed a located run to; their rids read on first need in
    /// one pass ([`read_located_runs_rids`]: the runs' span a piece at a
    /// time, or their rows alone where they are sparse in it), and kept in
    /// `sorted` for every clone; their count is known up front, so a count
    /// reads none of them. `ascending` when the rids are in row order across
    /// the runs (the runs of one value of a reference child), which a window
    /// of them reads by position.
    #[cfg(feature = "file-io")]
    LocatedRuns {
        file: Arc<NativeStoreFile>,
        child: ChildReader,
        runs: Arc<[Range<u64>]>,
        ascending: bool,
        sorted: Arc<OnceLock<Buffer<RowId>>>,
    },
}

/// An in-memory component's matched run of base row ids, which the view's
/// lazy ids and its serve plan share: the run's slice of the component's rid
/// column, and the ids it decodes to in base order and in the component's
/// own order, each computed once. A served read takes the run order; a
/// consumer that needs base order sorts once, from the run order when that
/// is decoded.
///
pub(crate) struct ComponentRun {
    /// The run's slice of the component's rid column.
    rids: ArrayRef,
    /// Whether the rids are already in row id order, as a reference
    /// component's are within one value (its rows are ordered by
    /// `(val, rid)`), so a window of the run can be cut before anything is
    /// decoded.
    ascending: bool,
    /// The ids in base order.
    sorted: OnceLock<Buffer<RowId>>,
    /// The ids in the component's order.
    run_order: OnceLock<Buffer<RowId>>,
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
    len: usize,
    run_order: OnceLock<Buffer<RowId>>,
    sorted: OnceLock<Buffer<RowId>>,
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
    fn run_order(&self) -> Result<Buffer<RowId>> {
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
    rids: ArrayRef,
    /// Whether the rids are already in row id order (a reference
    /// component's), so a window of the matches is cut in run order.
    ascending: bool,
    check: GraphCheck,
    count: OnceLock<usize>,
    run_order: OnceLock<Buffer<RowId>>,
    sorted: OnceLock<Buffer<RowId>>,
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
    fn known_len(&self) -> Option<usize> {
        self.count
            .get()
            .copied()
            .or_else(|| self.sorted.get().or(self.run_order.get()).map(Buffer::len))
            .or_else(|| self.served.get().map(ServedSpan::len))
    }

    /// How many rows match: known, else counted zone by zone
    /// ([`GraphCheck::count`]) and kept.
    fn count(&self) -> Result<usize> {
        match self.known_len() {
            Some(known) => Ok(known),
            None => get_or_try_init(&self.count, || self.check.count()),
        }
    }

    /// `min(matches, limit)`: from the count when known, else the zones
    /// counted only until `limit` matches are ([`GraphCheck::count_capped`]).
    fn count_capped(&self, limit: usize) -> Result<usize> {
        Ok(match self.known_len() {
            Some(known) => known,
            None => self.check.count_capped(limit)?,
        }
        .min(limit))
    }

    /// The matches' ids in the component's order, found on the first call
    /// ([`GraphCheck::ids`]) and kept.
    fn run_order(&self) -> Result<Buffer<RowId>> {
        get_or_try_init(&self.run_order, || self.check.ids(&self.rids))
    }

    /// The matches, in the component's order, as the span a served view
    /// covers, found on the first call ([`GraphCheck::served_span`]) and
    /// kept: what a serve plan of the run serves
    /// ([`span`](super::InMemoryServePlan::span)).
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
    fn window(&self, offset: usize, limit: usize) -> Result<Buffer<RowId>> {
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

impl LazyRowIds {
    /// Whether the ids have been read into base order, by this or any clone:
    /// reading them again reads nothing.
    pub(crate) fn is_read(&self) -> bool {
        self.sorted_cell().get().is_some()
    }

    /// Test-only hook: whether the ids have been computed, so a test can pin
    /// a read answered without them.
    #[cfg(test)]
    pub(crate) fn debug_materialized(&self) -> bool {
        self.is_read()
    }

    /// Where the ids sorted into base order are kept.
    fn sorted_cell(&self) -> &OnceLock<Buffer<RowId>> {
        match self {
            LazyRowIds::Component(run) => &run.sorted,
            LazyRowIds::Checked(run) => &run.sorted,
            LazyRowIds::Narrowed(run) => &run.sorted,
            LazyRowIds::Unsorted { sorted, .. } => sorted,
            #[cfg(feature = "file-io")]
            LazyRowIds::IndexChild { sorted, .. }
            | LazyRowIds::LocatedRun { sorted, .. }
            | LazyRowIds::LocatedRuns { sorted, .. } => sorted,
        }
    }

    /// Lazy ids of a narrowed served view: its rows' `ids` in any order,
    /// sorted into base order on first need.
    pub(crate) fn from_unsorted_ids(ids: Buffer<RowId>) -> Self {
        LazyRowIds::Unsorted {
            ids,
            sorted: OnceLock::new(),
        }
    }

    /// Lazy ids scanned from a file's index child on first need, counted by
    /// `located`, the constraints' run of child rows when the resolver
    /// located it.
    #[cfg(feature = "file-io")]
    pub(crate) fn from_index_child_scan(
        child: ChildReader,
        constraints: Vec<(&'static str, Scalar)>,
        located: Option<Range<u64>>,
    ) -> Self {
        LazyRowIds::IndexChild {
            child,
            constraints,
            located,
            sorted: Arc::default(),
        }
    }

    /// Lazy ids over the located run `range` of a file index `child`;
    /// `ascending` when the run's rids are already in row order, as a
    /// [`window`](Self::window) of them requires (a reference child's within
    /// one value; a copy child's follow its own sort order, never taken to
    /// ascend).
    #[cfg(feature = "file-io")]
    pub(crate) fn from_located_run(
        file: Arc<NativeStoreFile>,
        child: ChildReader,
        range: Range<u64>,
        ascending: bool,
    ) -> Self {
        LazyRowIds::LocatedRun {
            file,
            child,
            range,
            ascending,
            sorted: Arc::default(),
        }
    }

    /// Lazy ids over `runs` (two or more, ascending) of a file index
    /// `child`, read on first need; `ascending` when their rids are in row
    /// order across the runs, as a [`window`](Self::window) of them
    /// requires.
    #[cfg(feature = "file-io")]
    pub(crate) fn from_located_runs(
        file: Arc<NativeStoreFile>,
        child: ChildReader,
        runs: &[Range<u64>],
        ascending: bool,
    ) -> Self {
        LazyRowIds::LocatedRuns {
            file,
            child,
            runs: runs.into(),
            ascending,
            sorted: Arc::default(),
        }
    }

    /// The ids of rows `offset..offset + limit` of a run whose rids ascend,
    /// in base row order, read from the window's own rows and no others: an
    /// in-memory run's cut out of its rid column before they are decoded, a
    /// located file run's, or the runs a bound graph narrowed one to, read
    /// from those rows of its child. A reference child's rows are ordered by
    /// `(val, rid)` (the order this crate's writers emit, docs/file-format.md
    /// §6), so within one value the rids ascend: row `k` of the run holds the
    /// run's `k`-th smallest rid, and a window of the run's rows is the same
    /// window of its ids in base order. A deep page costs its limit, and an
    /// empty window (no limit, or an offset at or past the run's end) reads
    /// nothing. `None` for any other source.
    pub(crate) async fn window(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<Buffer<RowId>>> {
        let ids = match self {
            // The window's rids ascend: their decode is in base order.
            LazyRowIds::Component(run) if run.ascending => {
                match window_rows(offset, limit, run.rids.len() as u64) {
                    Some(rows) => {
                        run_order_row_ids(run.rids.slice(rows.start as usize..rows.end as usize)?)?
                    }
                    None => Buffer::empty(),
                }
            }
            // A checked run skips the zones before the window by their
            // counts and reads the rest in growing runs until it fills.
            LazyRowIds::Checked(run) if run.ascending => run.window(offset, limit)?,
            #[cfg(feature = "file-io")]
            LazyRowIds::LocatedRun {
                file,
                child,
                range,
                ascending: true,
                ..
            } => match window_rows(offset, limit, range.end - range.start) {
                Some(rows) => {
                    let rows = range.start + rows.start..range.start + rows.end;
                    read_located_rids(file, child, rows, true).await?
                }
                None => Buffer::empty(),
            },
            // Runs whose rids ascend across them, as one run's do: the
            // window's rows are taken from the runs one after another.
            #[cfg(feature = "file-io")]
            LazyRowIds::LocatedRuns {
                file,
                child,
                runs,
                ascending: true,
                ..
            } => {
                let width = runs.iter().map(|run| run.end - run.start).sum();
                match window_rows(offset, limit, width) {
                    Some(rows) => {
                        let runs = runs_window(runs, rows);
                        read_located_runs_rids(file, child, &runs, true).await?
                    }
                    None => Buffer::empty(),
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(ids))
    }

    /// `min(rows, limit)` exactly, for a run checked against its graph: its
    /// zones counted only until `limit` matches are, unless its count is
    /// known ([`CheckedRun::count_capped`]). `None` for any other ids, whose
    /// capped count is their count ([`count`](Self::count)).
    pub(crate) fn count_capped(&self, limit: usize) -> Result<Option<usize>> {
        match self {
            LazyRowIds::Checked(run) => run.count_capped(limit).map(Some),
            _ => Ok(None),
        }
    }

    /// How many rows the ids cover, counted without I/O: what
    /// [`len_if_known`](Self::len_if_known) knows, and a run checked against
    /// its graph's matches, counted zone by zone and kept
    /// ([`CheckedRun::count`]). `None` for a file child's ids not read yet.
    pub(crate) fn count(&self) -> Result<Option<usize>> {
        match self {
            LazyRowIds::Checked(run) => run.count().map(Some),
            _ => Ok(self.len_if_known()),
        }
    }

    /// A narrowed in-memory served view's ids in the index's order (a
    /// window's, keep's, partition's or chained match's): what a read in
    /// the index's order gathers at, with no run decoded; read at its rows
    /// on the first call where a narrowing left them unread. `None` for any
    /// other source.
    pub(crate) fn index_order_ids(&self) -> Result<Option<Buffer<RowId>>> {
        Ok(match self {
            LazyRowIds::Unsorted { ids, .. } => Some(ids.clone()),
            LazyRowIds::Narrowed(run) => Some(run.run_order()?),
            _ => None,
        })
    }

    /// How many rows the ids cover, when known without reading or counting
    /// anything: an in-memory run knows its width up front (so a count on a
    /// served match never decodes), and so does a located file run, whether
    /// its ids come from the run itself or from the child scan it bounds; a
    /// run checked against its graph once its matches are counted or found
    /// ([`count`](Self::count) counts them), and an unlocated child scan
    /// once its ids are read.
    pub(crate) fn len_if_known(&self) -> Option<usize> {
        match self {
            LazyRowIds::Component(run) => Some(run.rids.len()),
            LazyRowIds::Checked(run) => run.known_len(),
            LazyRowIds::Narrowed(run) => Some(run.len),
            LazyRowIds::Unsorted { ids, .. } => Some(ids.len()),
            #[cfg(feature = "file-io")]
            LazyRowIds::IndexChild {
                located, sorted, ..
            } => sorted
                .get()
                .map(Buffer::len)
                .or_else(|| located.as_ref().map(|run| (run.end - run.start) as usize)),
            #[cfg(feature = "file-io")]
            LazyRowIds::LocatedRun { range, .. } => Some((range.end - range.start) as usize),
            #[cfg(feature = "file-io")]
            LazyRowIds::LocatedRuns { runs, .. } => {
                Some(runs.iter().map(|run| (run.end - run.start) as usize).sum())
            }
        }
    }

    /// How many rows finding the ids reads, known without reading or
    /// counting anything: a run checked against its graph reads its whole
    /// run, which its matches are a part of; any other ids read as many rows
    /// as they hold ([`len_if_known`](Self::len_if_known)). What a consumer
    /// that answers without the ids weighs itself against.
    pub(crate) fn width_if_known(&self) -> Option<usize> {
        match self {
            LazyRowIds::Checked(run) => Some(run.rids.len()),
            _ => self.len_if_known(),
        }
    }

    /// The ids, computed and cached on the first call; the awaiting form,
    /// which also runs a file child's deferred read.
    #[cfg(feature = "file-io")]
    pub(crate) async fn materialized_async(&self) -> Result<Buffer<RowId>> {
        if let Some(ids) = self.sorted_cell().get() {
            return Ok(ids.clone());
        }
        let ids = match self {
            LazyRowIds::Component(_)
            | LazyRowIds::Checked(_)
            | LazyRowIds::Narrowed(_)
            | LazyRowIds::Unsorted { .. } => {
                return self.materialized();
            }
            LazyRowIds::IndexChild {
                child, constraints, ..
            } => scan_index_row_ids(child, constraints).await?,
            LazyRowIds::LocatedRun {
                file,
                child,
                range,
                ascending,
                ..
            } => read_located_rids(file, child, range.clone(), *ascending).await?,
            LazyRowIds::LocatedRuns {
                file,
                child,
                runs,
                ascending,
                ..
            } => read_located_runs_rids(file, child, runs, *ascending).await?,
        };
        observe!(IdsSorted(ids.len()));
        Ok(self.sorted_cell().get_or_init(|| ids).clone())
    }

    /// The ids, computed and cached on the first call; the synchronous form,
    /// for in-memory sources (a file child's ids take I/O, and every consumer
    /// of a file view's selection is async: see
    /// [`materialized_async`](Self::materialized_async)). A file child's ids
    /// that `materialized_async` has already read come from the cache, which
    /// is how the file match folds them; unread ones never reach here.
    pub(crate) fn materialized(&self) -> Result<Buffer<RowId>> {
        get_or_try_init(self.sorted_cell(), || {
            let ids = match self {
                // A run whose rids ascend is in base order as it decodes:
                // its one decode serves both orders, neither copied nor
                // sorted.
                LazyRowIds::Component(run) if run.ascending => {
                    let ids = run.run_order()?;
                    debug_assert!(ids.is_sorted(), "an ascending run's rids ascend");
                    ids
                }
                // A run already decoded in its component's order sorts a copy
                // of that, rather than decoding the rids again.
                LazyRowIds::Component(run) => match run.run_order.get() {
                    Some(run_order) => row_ids::sorted_copy(run_order)?,
                    None => sorted_row_ids(run.rids.clone())?,
                },
                // A checked run's matching ids are kept as they are where
                // they ascend.
                LazyRowIds::Checked(run) => {
                    let ids = run.run_order()?;
                    match run.ascending || ids.is_sorted() {
                        true => ids,
                        false => row_ids::sorted_copy(&ids)?,
                    }
                }
                LazyRowIds::Narrowed(run) => row_ids::sorted_copy(&run.run_order()?)?,
                LazyRowIds::Unsorted { ids, .. } => row_ids::sorted_copy(ids)?,
                #[cfg(feature = "file-io")]
                LazyRowIds::IndexChild { .. }
                | LazyRowIds::LocatedRun { .. }
                | LazyRowIds::LocatedRuns { .. } => {
                    unreachable!(
                        "an in-memory view only ever carries a component's pending ids, and \
                         the file match reads a file run's ids before it folds them"
                    )
                }
            };
            observe!(IdsSorted(ids.len()));
            Ok(ids)
        })
    }
}

/// The child rows at positions `rows` (not empty, within the runs' rows) of
/// `runs` taken one after another: the runs a window of them reads.
#[cfg(feature = "file-io")]
fn runs_window(runs: &[Range<u64>], rows: Range<u64>) -> Vec<Range<u64>> {
    let mut window = Vec::new();
    let mut at = 0;
    for run in runs {
        let next = at + (run.end - run.start);
        let (from, to) = (rows.start.max(at), rows.end.min(next));
        if from < to {
            window.push(run.start + (from - at)..run.start + (to - at));
        }
        if next >= rows.end {
            break;
        }
        at = next;
    }
    window
}
