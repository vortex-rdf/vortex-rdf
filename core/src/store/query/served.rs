//! Narrowings of a served view: a [`window`](VortexRdfStore::window),
//! [`partitions`](VortexRdfStore::partitions), a
//! [`keep`](VortexRdfStore::keep) or a pattern chained on a view a by-copy
//! index serves cut or filter its rows in the index's order ("index order,
//! filtered") and stay served, so the narrowed view reads off the index too.
//! A subject set kept of a view's whole run whose sort keys put the subject
//! behind the object is located in the base instead, as a view on the base
//! in base order (`served/keep.rs`, through `query/keep/subjects.rs`).
//! Each is written once over [`Served`], the view's plan beside its base: the
//! one place a narrowing reads through a backend (the view's rows, the
//! index's columns at them) and builds the narrowed view.

mod keep;

use std::ops::Range;
use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::scalar::Scalar;
use vortex_mask::Mask;

use crate::error::Result;
#[cfg(feature = "file-io")]
use crate::store::FileBase;
use crate::store::array::batch_ranges;
use crate::store::array::bool_array_to_mask;
#[cfg(feature = "file-io")]
use crate::store::indexes::FileServePlan;
#[cfg(feature = "file-io")]
use crate::store::indexes::StoreTable;
use crate::store::indexes::{InMemoryServePlan, ServedKeys, ServedRows, ServedSpan};
use crate::store::layouts::{PatternCodes, QuadPattern};
use crate::store::query::keep::{Keep, KeepTest, SortedColumn, keeps_zone_set};
use crate::store::query::planner::{Question, decide};
use crate::store::scan::residual::{asks_statistics, mask_for};
use crate::store::schema::QuadColumn;
use crate::store::view::selection::{RowSelection, ViewSelection};
use crate::store::{MemoryBase, QuadsSource, VortexRdfStore};
use crate::zone_stats::zone_map::ColumnZones;
use crate::zone_stats::zone_set::ZoneSet;

/// The rows a lookup of a served view searches in or locates against
/// ([`Served::lookup_rows`]): the rows the view covers, once found, or,
/// while its run's graph check (in memory) or location (on file) is
/// pending, the run, none of it read: the lookup then checks only the rows
/// it found where that costs less than checking the run, else the run whole
/// ([`Served::rows_in`]).
pub(in crate::store::query) enum LookupRows {
    Found(ServedSpan),
    Pending(Range<u64>),
}

impl LookupRows {
    /// The rows a lookup weighs its cost against: the view's, or the most a
    /// pending run may hold.
    fn len(&self) -> usize {
        match self {
            LookupRows::Found(span) => span.len(),
            LookupRows::Pending(run) => usize::try_from(run.end - run.start).unwrap_or(usize::MAX),
        }
    }

    /// The index rows from the first the view may hold to the last.
    fn extent(&self) -> Range<u64> {
        match self {
            LookupRows::Found(span) => span.extent(),
            LookupRows::Pending(run) => run.clone(),
        }
    }
}

/// A served view's plan beside its base: what every narrowing of the view
/// reads and builds through.
pub(in crate::store::query) struct Served<'a> {
    quads: &'a QuadsSource,
    backend: Backend<'a>,
}

enum Backend<'a> {
    Memory {
        memory: &'a MemoryBase,
        plan: &'a InMemoryServePlan,
    },
    #[cfg(feature = "file-io")]
    File {
        base: &'a FileBase,
        plan: &'a FileServePlan,
    },
}

impl<'a> Served<'a> {
    /// The view `quads` selects, when a plan serves it; `None` for a view no
    /// plan serves. Nothing is read.
    pub(in crate::store::query) fn of(quads: &'a QuadsSource) -> Option<Self> {
        if let Some((served, _)) = Self::in_memory(quads) {
            return Some(served);
        }
        #[cfg(feature = "file-io")]
        if let Some((served, ..)) = Self::file(quads) {
            return Some(served);
        }
        None
    }

    /// [`of`](Self::of) an in-memory view, beside its plan.
    #[inline]
    fn in_memory(quads: &'a QuadsSource) -> Option<(Self, &'a InMemoryServePlan)> {
        let memory = quads.in_memory()?;
        let plan = memory.serve.as_ref()?;
        let backend = Backend::Memory { memory, plan };
        Some((Served { quads, backend }, plan))
    }

    /// [`of`](Self::of) a file view, beside its base and plan.
    #[cfg(feature = "file-io")]
    fn file(quads: &'a QuadsSource) -> Option<(Self, &'a FileBase, &'a FileServePlan)> {
        let base = quads.file()?;
        let plan = base.serve.as_ref()?;
        let backend = Backend::File { base, plan };
        Some((Served { quads, backend }, base, plan))
    }

    /// A file served view beside its span, its run located.
    #[cfg(feature = "file-io")]
    async fn file_span(quads: &'a QuadsSource) -> Result<Option<(Self, ServedSpan)>> {
        let Some((served, _, plan)) = Self::file(quads) else {
            return Ok(None);
        };
        let span = plan.located_span().await?;
        Ok(Some((served, span)))
    }

    /// Whether a narrowing left the view part of its run (a window, keep,
    /// partition or chained match of a served view): what a pattern chained
    /// on the view filters in the index's order.
    pub(in crate::store::query) fn is_narrowed(&self) -> bool {
        match &self.backend {
            Backend::Memory { plan, .. } => plan.is_narrowed(),
            #[cfg(feature = "file-io")]
            Backend::File { plan, .. } => plan.is_narrowed(),
        }
    }

    /// The view's sort keys: what its terms pin, and what its rows are
    /// sorted by ([`ServedKeys`]).
    fn keys(&self) -> ServedKeys {
        match &self.backend {
            Backend::Memory { plan, .. } => plan.keys(),
            #[cfg(feature = "file-io")]
            Backend::File { plan, .. } => plan.keys(),
        }
    }

    /// The most rows the view may hold, known without reading (the plans'
    /// `rows_at_most`): what a lookup's cost is weighed against before the
    /// view's rows are found.
    fn rows_at_most(&self) -> usize {
        match &self.backend {
            Backend::Memory { plan, .. } => plan.rows_at_most(),
            #[cfg(feature = "file-io")]
            Backend::File { plan, .. } => plan.rows_at_most(),
        }
    }

    /// The rows of the match's run its resolution located, whatever the
    /// view's span (the plans' `run_rows`): those a located run of the
    /// view's pattern holds, which a move to the base is weighed against.
    /// `None` where a file's location declined; a match in memory always
    /// locates its run.
    pub(in crate::store::query) fn run_rows(&self) -> Option<usize> {
        match &self.backend {
            Backend::Memory { plan, .. } => Some(plan.run_rows()),
            #[cfg(feature = "file-io")]
            Backend::File { plan, .. } => plan.run_rows(),
        }
    }

    /// Whether a pass over the view's rows reads `column`: on file always,
    /// in memory where a probe of the component reads it.
    pub(in crate::store::query) fn passes(&self, column: QuadColumn) -> bool {
        match &self.backend {
            Backend::Memory { plan, .. } => plan.component_probe(column.name()).is_some(),
            #[cfg(feature = "file-io")]
            Backend::File { .. } => true,
        }
    }

    /// The rows of the index the view covers: in memory, a run's pending
    /// graph check run first ([`InMemoryServePlan::span`]); on file, an
    /// unlocated run located first, read once by row index
    /// ([`located_span`](FileServePlan::located_span)).
    async fn span(&self) -> Result<ServedSpan> {
        Ok(match &self.backend {
            Backend::Memory { plan, .. } => plan.span()?.clone(),
            #[cfg(feature = "file-io")]
            Backend::File { plan, .. } => plan.located_span().await?,
        })
    }

    /// The rows a lookup of the view searches or locates against
    /// ([`LookupRows`]): the run, read no further, while its graph check
    /// (in memory, [`InMemoryServePlan::pending_run`]) or location (on
    /// file, [`FileServePlan::pending_run`]) is pending; else the rows the
    /// view covers ([`span`](Self::span)).
    async fn lookup_rows(&self) -> Result<LookupRows> {
        Ok(match self.pending_run() {
            Some(run) => LookupRows::Pending(run),
            None => LookupRows::Found(self.span().await?),
        })
    }

    /// The view's run while no read has found its rows (its graph check
    /// pending in memory, unlocated on file).
    fn pending_run(&self) -> Option<Range<u64>> {
        match &self.backend {
            Backend::Memory { plan, .. } => plan.pending_run(),
            #[cfg(feature = "file-io")]
            Backend::File { plan, .. } => plan.pending_run(),
        }
    }

    /// The view's rows among the index rows `runs` (ascending runs a lookup
    /// found among `rows`): cut from the rows the view covers, or, over a
    /// pending run, checked at `runs` alone where that costs less than the
    /// run's whole check ([`Question::FoundRowsCheck`]): in memory by the
    /// run's graph check ([`InMemoryServePlan::span_in`]), on file by the
    /// residual terms read there ([`FileServePlan::pending_rows_in`]).
    /// Else the run's rows are found whole, once for the view's later reads
    /// ([`span`](Self::span)), and cut.
    async fn rows_in(&self, rows: &LookupRows, runs: &[Range<u64>]) -> Result<ServedSpan> {
        let run = match rows {
            LookupRows::Found(span) => return Ok(span.in_runs(runs)),
            LookupRows::Pending(run) => run,
        };
        let (found_rows, found_runs) = runs
            .iter()
            .filter(|run| !run.is_empty())
            .fold((0, 0), |(rows, n), run| {
                (rows + (run.end - run.start), n + 1)
            });
        if found_runs == 0 {
            return Ok(ServedSpan::Range(0..0));
        }
        let on_file = !matches!(self.backend, Backend::Memory { .. });
        if !decide(Question::FoundRowsCheck {
            found: found_rows,
            runs: found_runs,
            rows: run.end - run.start,
            on_file,
        })
        .is_lookup()
        {
            return Ok(self.span().await?.in_runs(runs));
        }
        match &self.backend {
            Backend::Memory { plan, .. } => plan.span_in(runs),
            #[cfg(feature = "file-io")]
            Backend::File { base, plan } => plan.pending_rows_in(&base.file, runs).await,
        }
    }

    /// The index's `column`, searched through its cached probes: the
    /// component's in memory, the child's chunk probes on file. Sorted over
    /// the view's run where its key is the first the view's terms leave
    /// free. `None` for a column without probes.
    fn index_column(&self, column: QuadColumn) -> Option<SortedColumn<'a>> {
        match &self.backend {
            Backend::Memory { plan, .. } => plan
                .component_probe(column.name())
                .map(SortedColumn::Memory),
            #[cfg(feature = "file-io")]
            Backend::File { base, plan } => base
                .file
                .component_column_chunks(plan.component(), column.name())
                .map(|chunks| SortedColumn::File {
                    chunks,
                    file: &base.file,
                }),
        }
    }

    /// The view's rows where `holds` holds of the index's `columns`
    /// there, in the index's order: the columns read once over the rows the
    /// view covers (the plans' `rows_where`). What a chained pattern keeps.
    async fn rows_where(
        &self,
        columns: &[&'static str],
        holds: impl FnOnce(&ArrayRef) -> Result<Mask>,
    ) -> Result<ServedRows> {
        match &self.backend {
            Backend::Memory { plan, .. } => plan.rows_where(columns, holds),
            #[cfg(feature = "file-io")]
            Backend::File { base, plan } => plan.rows_where(&base.file, columns, holds).await,
        }
    }

    /// The zone checks of `keeps` (each beside its column) passed together
    /// over `rows` of the view's rows, against the index's zone maps
    /// ([`keeps_zone_set`]): the component's in memory, the child's on file,
    /// read on first use and concurrently. `None` for a pass no zone can
    /// narrow by much ([`asks_statistics`]), which reads no map, and where
    /// no keep's column has one.
    async fn keep_zones(
        &self,
        keeps: &[(QuadColumn, &Keep)],
        rows: usize,
    ) -> Result<Option<ZoneSet>> {
        if !asks_statistics(rows) {
            return Ok(None);
        }
        let maps = keeps.iter().map(|&(column, _)| self.column_zones(column));
        let maps = futures::future::try_join_all(maps).await?;
        let zoned = keeps.iter().map(|&(_, keep)| keep).zip(maps);
        Ok(keeps_zone_set(zoned, rows))
    }

    /// The zone map of the index's `column`: the component's in memory, the
    /// child's on file, read on first use. `None` for a column without one.
    async fn column_zones(&self, column: QuadColumn) -> Result<Option<Arc<ColumnZones>>> {
        match &self.backend {
            Backend::Memory { plan, .. } => Ok(plan.column_zones(column)),
            #[cfg(feature = "file-io")]
            Backend::File { base, plan } => match StoreTable::of_component(plan.component()) {
                Some(table) => base.file.zone_maps().get(table, column.index()).await,
                None => Ok(None),
            },
        }
    }

    /// The view's rows whose `column` code `test` admits, in the index's
    /// order: what a keep keeps, its rows cut by `zones`, the keep's zone
    /// checks (see [`keep_zones`](Self::keep_zones)). In memory the
    /// component's column is read through its probe a piece of the rows at
    /// a time, each code tested, and the ids of the rows kept alone
    /// ([`rows_admitted`](InMemoryServePlan::rows_admitted)); on file the
    /// column is read over the rows, or at the kept rows, a read's rows
    /// narrowed at once ([`kept_rows`](FileServePlan::kept_rows)). `None`
    /// for an in-memory column no probe reads.
    async fn admitted(
        &self,
        column: QuadColumn,
        zones: Option<&ZoneSet>,
        test: KeepTest,
    ) -> Result<Option<ServedRows>> {
        match &self.backend {
            Backend::Memory { plan, .. } => {
                // The test is moved into the closure, not borrowed: a pass
                // then reads its bounds one load away at every row, rather
                // than behind a reference it reloads there.
                plan.rows_admitted(column.name(), zones, move |code| test.admits(code))
            }
            #[cfg(feature = "file-io")]
            Backend::File { base, plan } => {
                let retain = move |kept: &mut _, codes: &[_]| test.retain(kept, |_, k| codes[k]);
                (plan.kept_rows(&base.file, column.name(), zones, retain))
                    .await
                    .map(Some)
            }
        }
    }

    /// The first `reach` of the view's rows whose code in the column of
    /// every one of `passes` is admitted (`tests` holds each keep's test, in
    /// their order), in the index's order, beside how many rows were
    /// tested: in memory a piece of the rows at a time through the
    /// component's probes, as
    /// [`rows_admitted_reaching`](InMemoryServePlan::rows_admitted_reaching)
    /// tests them; on file the run's rows in growing pieces
    /// ([`kept_rows_reaching`](FileServePlan::kept_rows_reaching)). Past the
    /// first piece the keeps' zone checks over the most rows the view may
    /// hold cut the rows ([`keep_zones`](Self::keep_zones)), built then, so
    /// a read the first piece answers builds none and reads no zone map.
    /// `None` for an in-memory column no probe reads.
    async fn admitted_reaching(
        &self,
        passes: &[(QuadColumn, &Keep)],
        mut tests: Vec<KeepTest>,
        reach: usize,
    ) -> Result<Option<(ServedRows, usize)>> {
        let columns: Vec<&'static str> = passes.iter().map(|(column, _)| column.name()).collect();
        let rows = self.rows_at_most();
        match &self.backend {
            Backend::Memory { plan, .. } => {
                let zones = || {
                    let maps = passes
                        .iter()
                        .map(|&(column, keep)| (keep, plan.column_zones(column)));
                    keeps_zone_set(maps, rows)
                };
                // The first keep's test is held in the closure itself, the
                // others in the vector: the pass tests the first keep's
                // column at every row it reads, in a loop that reads a test
                // the closure holds once, and one behind the vector again
                // at every row.
                let first = (!tests.is_empty()).then(|| tests.remove(0));
                let admits = move |i: usize, code| match &first {
                    Some(test) if i == 0 => test.admits(code),
                    _ => tests[i - 1].admits(code),
                };
                plan.rows_admitted_reaching(&columns, zones, admits, reach)
            }
            #[cfg(feature = "file-io")]
            Backend::File { base, plan } => {
                let zones = self.keep_zones(passes, rows);
                let retain = move |i: usize, kept: &mut _, codes: &[_]| {
                    tests[i].retain(kept, |_, k| codes[k])
                };
                (plan.kept_rows_reaching(&base.file, &columns, zones, retain, reach))
                    .await
                    .map(Some)
            }
        }
    }

    /// The view narrowed to `rows` (some of its rows), served: its plan over
    /// the span they cover, its ids theirs in the index's order (a range's
    /// or runs' read off those rows of the rid column alone on first need,
    /// so a count of them reads none).
    // Inlined, so a narrowing of a view known to be in memory (its windows)
    // builds the view in place, the file arm left out.
    #[inline(always)]
    fn narrowed(&self, rows: ServedSpan) -> Result<QuadsSource> {
        match &self.backend {
            Backend::Memory { memory, plan } => {
                let (span, ids) = rows.with_ids(|runs| plan.ids_of(runs))?;
                let plan = Some(plan.with_span(span));
                Ok(self
                    .quads
                    .in_memory_with(memory, ViewSelection::pending(ids), plan))
            }
            // Every narrowed row passes the view's filter, so its counts and
            // reads take the plan's rows, the filter's pinned codes kept for
            // reads by id.
            #[cfg(feature = "file-io")]
            Backend::File { base, plan } => {
                let (span, ids) = rows.with_ids(|runs| Ok(plan.runs_ids(&base.file, runs)))?;
                let (filter, plan) = (base.filter.clone(), Some(plan.with_span(span)));
                Ok(self
                    .quads
                    .file_with(base, filter, ViewSelection::pending(ids), plan)
                    .with_filter_resolved())
            }
        }
    }
}

impl VortexRdfStore {
    /// The window of a view an in-memory plan serves, itself served: rows
    /// `offset..offset + limit` of the view in its index's order, cut from
    /// the plan's span or, while a run's graph check is pending, found alone
    /// ([`window_span`](InMemoryServePlan::window_span)), and built as
    /// [`served_window_of`](Self::served_window_of) builds it; nothing is
    /// awaited. `None` for a view no in-memory plan serves.
    #[inline]
    pub(in crate::store) fn served_window_in_memory(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<Self>> {
        let Some((served, plan)) = Served::in_memory(&self.quads) else {
            return Ok(None);
        };
        let rows = plan.window_span(offset, limit)?;
        self.served_window_of(&served, rows).map(Some)
    }

    /// The window of a view a file plan serves, itself served: rows
    /// `offset..offset + limit` of the view in its index's order, an
    /// unlocated run's first rows read in pieces up to them and any other
    /// window cut from the run, located first
    /// ([`window_span`](FileServePlan::window_span)), built as
    /// [`served_window_of`](Self::served_window_of) builds it. `None` for a
    /// view no file plan serves.
    #[cfg(feature = "file-io")]
    pub(in crate::store) async fn served_window_file(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<Self>> {
        let Some((served, _, plan)) = Served::file(&self.quads) else {
            return Ok(None);
        };
        let rows = plan.window_span(offset, limit).await?;
        self.served_window_of(&served, rows).map(Some)
    }

    /// The window of a served view (`served`) over `rows`, its rows the
    /// window holds, itself served: a part of its range (whose ids are read
    /// off those rows of the rid column alone: in memory at once, on file on
    /// first need) or kept rows, their ids kept unsorted
    /// ([`LazyRowIds::from_unsorted_ids`]). A window that holds no row
    /// (`None`) selects none, with no plan.
    // Inlined into both shells, so the in-memory one builds its view in
    // place: the hottest narrowing, on views of a few rows.
    #[inline(always)]
    fn served_window_of(&self, served: &Served<'_>, rows: Option<ServedSpan>) -> Result<Self> {
        let quads = match rows {
            Some(rows) => served.narrowed(rows)?,
            None => self
                .quads
                .with_selection(ViewSelection::Exact(RowSelection::empty())),
        };
        Ok(self.derived(quads))
    }

    /// A view an in-memory plan serves cut into served windows, as
    /// [`served_partitions_of`](Self::served_partitions_of) cuts it, a run's
    /// pending graph check run first; nothing is awaited. `None` for a view
    /// no in-memory plan serves, or with no row.
    pub(in crate::store) fn served_partitions_in_memory(
        &self,
        n: usize,
    ) -> Result<Option<Vec<Self>>> {
        let Some((served, plan)) = Served::in_memory(&self.quads) else {
            return Ok(None);
        };
        let span = plan.span()?.clone();
        self.served_partitions_of(&served, &span, n)
    }

    /// A view a file plan serves cut into served windows, as
    /// [`served_partitions_of`](Self::served_partitions_of) cuts it, an
    /// unlocated run located first. `None` for a view no file plan serves,
    /// or with no row.
    #[cfg(feature = "file-io")]
    pub(in crate::store) async fn served_partitions_file(
        &self,
        n: usize,
    ) -> Result<Option<Vec<Self>>> {
        let Some((served, span)) = Served::file_span(&self.quads).await? else {
            return Ok(None);
        };
        self.served_partitions_of(&served, &span, n)
    }

    /// A served view (`served`, its rows `span`) cut into at most `n` served
    /// windows of `ceil(rows / n)` of those rows each, in its index's order,
    /// each built as [`served_window_of`](Self::served_window_of) builds one. `None` for a
    /// view that holds no row, which is cut as an unserved view is: there
    /// are no rows to cut in the index's order.
    fn served_partitions_of(
        &self,
        served: &Served<'_>,
        span: &ServedSpan,
        n: usize,
    ) -> Result<Option<Vec<Self>>> {
        let rows = span.len();
        if rows == 0 {
            return Ok(None);
        }
        let size = rows.div_ceil(n);
        let mut parts = Vec::with_capacity(rows.div_ceil(size));
        for piece in batch_ranges(rows, size) {
            parts.push(self.derived(served.narrowed(span.slice(piece))?));
        }
        Ok(Some(parts))
    }

    /// `pattern` matched over the base of a view a narrowing left part of a
    /// served run (`served`): each bound role's probe value, as the copy's
    /// columns spell it (`codes`), compared with the copy's columns over the
    /// rows the view covers, read once ([`Served::rows_where`]: the
    /// component's in memory, the child's on file), the matching rows
    /// kept on the plan with their row ids unsorted. A term the layout proves
    /// absent, or no row matching, gives the empty view; a pattern binding
    /// nothing, the view as it is.
    pub(in crate::store::query) async fn served_chain(
        &self,
        served: Served<'_>,
        pattern: QuadPattern<'_>,
        codes: &mut PatternCodes,
    ) -> Result<Self> {
        let mut eqs: Vec<(&'static str, Scalar)> = Vec::new();
        for term in pattern.bound_roles() {
            let Some(value) = codes.probe_scalar(term)? else {
                return Ok(self.empty_view());
            };
            eqs.push((term.role().name(), value));
        }
        if eqs.is_empty() {
            return Ok(self.clone());
        }
        let names: Vec<&'static str> = eqs.iter().map(|(name, _)| *name).collect();
        let kept = served
            .rows_where(&names, |read| bool_array_to_mask(mask_for(read, &eqs)?))
            .await?;
        self.served_kept(&served, ServedSpan::Kept(Arc::new(kept)))
    }

    /// The view `served` narrowed to the `kept` rows (some of its rows: a
    /// keep's or a chained match's); the empty view when none was kept.
    fn served_kept(&self, served: &Served<'_>, kept: ServedSpan) -> Result<Self> {
        if kept.len() == 0 {
            return Ok(self.empty_view());
        }
        Ok(self.derived(served.narrowed(kept)?))
    }
}
