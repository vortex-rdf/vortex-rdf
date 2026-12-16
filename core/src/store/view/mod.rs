//! A view's data: [`QuadsSource`] (the base, in memory or in a file as its
//! [`Backend`], with the [`ViewSelection`] and tombstones that pick the rows
//! a view exposes), [`Tail`] (the rows appended since construction) and
//! `selection` (the selection types). A derived view is built from its
//! parent's source through the constructors here
//! ([`QuadsSource::in_memory_with`], [`QuadsSource::with_selection`], …),
//! never field by field.

pub(crate) mod pending;
pub(crate) mod selection;

use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_mask::Mask;

use crate::error::Result;
use crate::store::SortOrder;
use crate::store::array::subject_sorted;
use crate::store::indexes::{InMemoryServePlan, IndexComponent};
use crate::store::layouts::{ChunkDecode, ResolvedLayout, StringLayout};
use crate::store::probes::StructProbes;
use crate::store::query::located::LocatedTables;
use crate::store::read::live::Live;
use crate::store::resident::CodeAccess;
use crate::store::scan::gather::gather_live;
use crate::store::view::selection::{RowSelection, ViewSelection};
use crate::zone_stats::quad_zones::QuadZones;

#[cfg(feature = "file-io")]
use crate::store::indexes::FileServePlan;
#[cfg(feature = "file-io")]
use crate::store::persist::native_file::NativeStoreFile;
#[cfg(feature = "file-io")]
use crate::store::scan::file_exprs::{CodeEqs, PushedFilter};
#[cfg(feature = "file-io")]
use crate::store::scan::file_filter::SplitMasks;

/// A view's base rows: the base the store was constructed from, never
/// rewritten, and the selection and tombstones that narrow it. Base row ids
/// stay valid for as long as the view lives, so the index components' `rid`
/// columns address them across matches.
#[derive(Clone)]
pub(crate) struct QuadsSource {
    /// The base rows this view covers. It may be pending: on a served match
    /// (the backend's `serve`), or on a view built only to be counted or
    /// windowed (see [`ViewSelection`]).
    pub(crate) selection: ViewSelection,
    /// The tombstones: one bit per base row, set for deleted rows; `None`
    /// on every store now, as nothing deletes. Every read applies them
    /// ([`RowSelection::live_mask`]); those reads go with the tombstones.
    pub(crate) deleted: Option<Mask>,
    /// Where the base rows live, with what the backend keeps beside them.
    pub(crate) backend: Backend,
}

/// Where a [`QuadsSource`]'s base rows live.
#[derive(Clone)]
pub(crate) enum Backend {
    /// A base held as an array in memory.
    InMemory(MemoryBase),
    /// A base read from a native store file as reads need it.
    #[cfg(feature = "file-io")]
    File(FileBase),
}

impl Backend {
    /// The exact `(min, max)` of the base's whole code column `column`: an
    /// in-memory base's zone map keeps them, as a file's footer does. `None`
    /// for a column without them (a string layout's).
    pub(crate) fn column_bounds(&self, column: &str) -> Option<(u64, u64)> {
        match self {
            Backend::InMemory(memory) => memory
                .zones
                .of_column(column)
                .and_then(|zones| zones.column_bounds()),
            #[cfg(feature = "file-io")]
            Backend::File(base) => crate::zone_stats::zone_map::footer_bounds(&base.file, column),
        }
    }
}

/// An in-memory base: the array, the index components and probes held
/// beside it, and the serve plan of a served view.
#[derive(Clone)]
pub(crate) struct MemoryBase {
    /// The whole base array; selections, tombstones and index row ids
    /// address its rows.
    pub(crate) base: ArrayRef,
    /// The index components over `base`, in a native file's index child
    /// schema; empty without indexes. Shared across views (`Arc`): their
    /// `rid` columns address base rows, which views and tombstones never
    /// renumber.
    pub(crate) components: Arc<[IndexComponent]>,
    /// The encoded-search probes over `base`'s columns ([`StructProbes`]),
    /// resolved lazily and shared by every view of this base; a new base
    /// takes a new cache.
    pub(crate) probes: Arc<StructProbes>,
    /// The zone maps of `base`'s code columns ([`QuadZones`]), `g`'s with
    /// its recorded graphs, shared by every view of this base; empty when the
    /// base has none.
    pub(crate) zones: Arc<QuadZones>,
    /// How `base`'s code columns read ([`CodeAccess`]), fixed when the base
    /// was built.
    pub(crate) code_access: CodeAccess,
    /// The index's plan for reading this view's rows from the index's own
    /// columns ([`InMemoryServePlan`]), in its order. A match keeps it only
    /// when its resolution is the view's sole restriction; a window, keep,
    /// partition or chained match of a served view narrows it (its range, or
    /// the rows it kept), the selection staying pending beside it (see
    /// [`ViewSelection`]).
    pub(crate) serve: Option<InMemoryServePlan>,
    /// The columns of the tables a located run of a code pattern searches
    /// and reads ([`LocatedTables`]): `base`'s and its index components',
    /// each table resolved on its first search and shared by every view of
    /// this base, as a file keeps its own.
    pub(crate) located: Arc<LocatedTables>,
}

/// A file base: the file handle, the filter a match pushed down to its
/// reads, and the serve plan of a served view.
#[cfg(feature = "file-io")]
#[derive(Clone)]
pub(crate) struct FileBase {
    /// The shared file handle: its cached schema, metadata and layout
    /// reader. Every root row is a quad row, the dictionary and
    /// the index children having row spaces of their own, so
    /// `file.row_count()` is the base's row count.
    pub(crate) file: Arc<NativeStoreFile>,
    /// The filter the view's selected rows pass, in the state its windows
    /// left it ([`FileFilter`]).
    pub(crate) filter: FileFilter,
    /// The index's plan for reading this view's rows from the index's own
    /// columns ([`FileServePlan`]), in its order. A match keeps it only
    /// when its resolution is the view's sole restriction (the filter it
    /// leaves beside the plan is a residual the plan's terms cover); a
    /// window, keep, partition or chained match of a served view narrows it
    /// (its located range, or the rows it kept), the selection staying
    /// pending and the filter resolved beside it (see [`ViewSelection`]).
    pub(crate) serve: Option<FileServePlan>,
}

/// The filter a file view's selected rows pass: none, pending, evaluated by
/// a window into masks it kept, or resolved by a window into the selection.
/// Every view derived from this one over another selection starts from the
/// filter its rows must still pass, pending ([`derived`](Self::derived)).
#[cfg(feature = "file-io")]
#[derive(Clone, Default)]
pub(crate) enum FileFilter {
    /// No filter: every selected row is the view's.
    #[default]
    None,
    /// Pattern components no index resolved, pushed down to the reads,
    /// which evaluate them over the selection.
    Pending(PushedFilter),
    /// A pending filter a window evaluated over the whole selection and
    /// found to cut no row, beside its masks, one per evaluated split in file
    /// order: the view's reads take their rows from the masks, and its
    /// counts their bits, so no read evaluates the filter again. The filter
    /// stays for what narrows the view (a chained match, a keep, a delete),
    /// which evaluates it with the narrowing. Kept only for a filter of code
    /// equalities over columns with chunk probes, the one the reads by id
    /// check, and only while the masks are smaller than the ids of the rows
    /// they keep; they are read off their bits, so nothing caches beside
    /// them.
    Kept {
        filter: PushedFilter,
        masks: Arc<SplitMasks>,
    },
    /// A filter a window resolved into the exact selection, leaving its code
    /// equalities: every selected row passed it, so a read of those rows by
    /// id reads only the columns the equalities leave free and fills these
    /// with their codes ([`CodeEqs::for_points`]).
    Resolved(CodeEqs),
}

#[cfg(feature = "file-io")]
impl FileFilter {
    /// `filter` pending, or no filter.
    pub(crate) fn pending(filter: Option<PushedFilter>) -> Self {
        filter.map_or(FileFilter::None, FileFilter::Pending)
    }

    /// The filter the reads evaluate over the selection: a pending one; none
    /// once a window kept its masks or resolved it.
    pub(crate) fn to_evaluate(&self) -> Option<&PushedFilter> {
        match self {
            FileFilter::Pending(filter) => Some(filter),
            _ => None,
        }
    }

    /// The filter every selected row must still pass: a pending one, or one
    /// a window kept the masks of.
    pub(crate) fn over_selection(&self) -> Option<&PushedFilter> {
        match self {
            FileFilter::Pending(filter) | FileFilter::Kept { filter, .. } => Some(filter),
            FileFilter::None | FileFilter::Resolved(_) => None,
        }
    }

    /// The masks a window kept of the filter.
    pub(crate) fn kept_masks(&self) -> Option<&Arc<SplitMasks>> {
        match self {
            FileFilter::Kept { masks, .. } => Some(masks),
            _ => None,
        }
    }

    /// The codes every row the view's reads take holds in the columns they
    /// name: a kept filter's equalities, a resolved one's; none otherwise (a
    /// pending filter's reads by id check its equalities themselves).
    pub(crate) fn pins(&self) -> &CodeEqs {
        match self {
            FileFilter::Kept { filter, .. } => filter.eqs().unwrap_or(CodeEqs::NONE),
            FileFilter::Resolved(eqs) => eqs,
            FileFilter::None | FileFilter::Pending(_) => CodeEqs::NONE,
        }
    }

    /// The filter a view derived from this one over another selection starts
    /// with: the filter its rows must still pass, pending, without the masks
    /// or the codes kept for this view's selection.
    fn derived(&self) -> Self {
        FileFilter::pending(self.over_selection().cloned())
    }

    /// This filter resolved into an exact selection: the codes its
    /// equalities pin; none without a filter, or for one of another shape.
    fn resolved(&self) -> Self {
        match self.over_selection().and_then(PushedFilter::eqs) {
            Some(eqs) => FileFilter::Resolved(eqs.clone()),
            None => FileFilter::None,
        }
    }
}

impl QuadsSource {
    /// Every row of `backend`, nothing deleted: a store's own source after a
    /// construction or an open.
    pub(crate) fn new(backend: Backend) -> Self {
        QuadsSource {
            selection: ViewSelection::all(),
            deleted: None,
            backend,
        }
    }

    pub(crate) fn in_memory(&self) -> Option<&MemoryBase> {
        match &self.backend {
            Backend::InMemory(memory) => Some(memory),
            #[cfg(feature = "file-io")]
            Backend::File(_) => None,
        }
    }

    #[cfg(feature = "file-io")]
    pub(crate) fn file(&self) -> Option<&FileBase> {
        match &self.backend {
            Backend::InMemory(_) => None,
            Backend::File(base) => Some(base),
        }
    }

    /// The file and the filter a match pushed down to its reads, while one
    /// is pending ([`FileFilter::to_evaluate`]); `None` in memory, with no
    /// filter, or once a window kept its masks or resolved it.
    #[cfg(feature = "file-io")]
    pub(crate) fn pending_filter(&self) -> Option<(&NativeStoreFile, &PushedFilter)> {
        let base = self.file()?;
        Some((&base.file, base.filter.to_evaluate()?))
    }

    /// Whether the selection is pending with no serve plan: an index run's
    /// ids deferred ([`defers_run_without_plan`](Self::defers_run_without_plan))
    /// or an in-memory compare left pending, which a window resolves only as
    /// far as it reaches.
    pub(crate) fn is_pending_without_plan(&self) -> bool {
        !matches!(self.selection, ViewSelection::Exact(_)) && self.served_component().is_none()
    }

    /// Whether an index run's ids are deferred with no serve plan: a view
    /// built only to be counted or windowed (`IdsNeed::CountOrWindow`).
    /// Counting, windowing or keeping resolves it; nothing that reads rows
    /// holds one, so no view a caller gets back is in this state.
    pub(crate) fn defers_run_without_plan(&self) -> bool {
        matches!(self.selection, ViewSelection::Pending { .. }) && self.served_component().is_none()
    }

    /// Whether this source still covers every base row: no pushed-down
    /// filter and an all-rows selection.
    pub(crate) fn is_unrefined(&self) -> bool {
        !self.has_filter() && self.selection.is_all()
    }

    /// The number of base rows: the in-memory array's length, or the file's
    /// row count.
    pub(crate) fn base_len(&self) -> usize {
        match &self.backend {
            Backend::InMemory(memory) => memory.base.len(),
            #[cfg(feature = "file-io")]
            Backend::File(FileBase { file, .. }) => file.row_count() as usize,
        }
    }

    pub(crate) fn is_file_backed(&self) -> bool {
        match &self.backend {
            Backend::InMemory(_) => false,
            #[cfg(feature = "file-io")]
            Backend::File(_) => true,
        }
    }

    /// Whether the base's rows are in global `(s, p, o, g)` order: an
    /// in-memory base's subject stamp, or the file's recorded
    /// `quads_sorted` provenance.
    pub(crate) fn subject_sorted(&self) -> bool {
        match &self.backend {
            Backend::InMemory(memory) => subject_sorted(&memory.base),
            #[cfg(feature = "file-io")]
            Backend::File(FileBase { file, .. }) => file.quads_sorted(),
        }
    }

    /// The live base rows a window's kept filter masks hold
    /// ([`FileFilter::Kept`]), counted off the masks; `None` without them,
    /// and in memory.
    pub(crate) fn evaluated_len(&self) -> Option<usize> {
        #[cfg(feature = "file-io")]
        if let Some(masks) = self.file().and_then(|base| base.filter.kept_masks()) {
            return Some(masks.kept());
        }
        None
    }

    /// This file source with `masks`, its filter evaluated over its exact
    /// selection, kept for its reads ([`FileFilter::Kept`]).
    #[cfg(feature = "file-io")]
    pub(crate) fn with_evaluated_masks(&self, masks: Arc<SplitMasks>) -> Self {
        debug_assert!(self.has_filter(), "masks are a pending filter's");
        debug_assert!(
            self.served_component().is_none(),
            "a served view reads through its plan"
        );
        debug_assert!(
            matches!(self.selection, ViewSelection::Exact(_)),
            "masks cover an exact selection"
        );
        let mut source = self.clone();
        if let Backend::File(base) = &mut source.backend
            && let Some(filter) = base.filter.over_selection().cloned()
        {
            base.filter = FileFilter::Kept { filter, masks };
        }
        source
    }

    /// Whether the selected rows must still pass a pushed-down file filter,
    /// pending or with its masks kept ([`FileFilter::over_selection`]); never
    /// for an in-memory source, whose matches resolve to exact row ids.
    pub(crate) fn has_filter(&self) -> bool {
        match &self.backend {
            Backend::InMemory(_) => false,
            #[cfg(feature = "file-io")]
            Backend::File(base) => base.filter.over_selection().is_some(),
        }
    }

    /// The order the view's base rows read in, when it is a known sort: a
    /// served view's, its plan's (`(p, o, s, g)` for an `index:posg` run with
    /// the object unbound, else base order), any other view's `(s, p, o, g)`
    /// over a globally sorted base.
    pub(crate) fn read_order(&self) -> Option<SortOrder> {
        match &self.backend {
            Backend::InMemory(memory) => {
                if let Some(plan) = &memory.serve {
                    return Some(plan.read_order());
                }
            }
            #[cfg(feature = "file-io")]
            Backend::File(base) => {
                if let Some(plan) = &base.serve {
                    return Some(plan.read_order());
                }
            }
        }
        self.subject_sorted().then_some(SortOrder::Spog)
    }

    /// The index component whose serve plan answers this view's reads, if
    /// any.
    pub(crate) fn served_component(&self) -> Option<&'static str> {
        match &self.backend {
            Backend::InMemory(memory) => memory.serve.as_ref().map(|plan| plan.component()),
            #[cfg(feature = "file-io")]
            Backend::File(base) => base.serve.as_ref().map(|plan| plan.component()),
        }
    }

    /// The exact selection. A pending selection's ids are computed once and
    /// cached for every clone of the view: synchronously in memory, where they
    /// take no I/O, and through the index child's read on file.
    pub(crate) async fn materialized_selection(&self) -> Result<RowSelection> {
        match &self.backend {
            Backend::InMemory(_) => self.selection.materialized(),
            #[cfg(feature = "file-io")]
            Backend::File(_) => self.selection.materialized_async().await,
        }
    }

    /// The `limit` rows after skipping `offset` of a selection held pending
    /// for a window (`IdsNeed::CountOrWindow`), beside the base's live rows
    /// as far as the window knows them ([`Live`]), read without the
    /// selection's other ids ([`ViewSelection::window`]). `None` for a view
    /// with a pending file filter, and for any selection that window does
    /// not cut, whose window comes from its materialized selection.
    pub(crate) async fn located_window(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<(RowSelection, Live)>> {
        if self.has_filter() {
            return Ok(None);
        }
        self.selection
            .window(offset, limit, self.deleted.as_ref())
            .await
    }

    /// This source under `selection`, its reads served by `serve`, over
    /// `memory` (its own in-memory base): the same base, components, probes
    /// and tombstones.
    #[inline]
    pub(crate) fn in_memory_with(
        &self,
        memory: &MemoryBase,
        selection: ViewSelection,
        serve: Option<InMemoryServePlan>,
    ) -> Self {
        QuadsSource {
            selection,
            deleted: self.deleted.clone(),
            backend: Backend::InMemory(MemoryBase {
                base: memory.base.clone(),
                components: Arc::clone(&memory.components),
                probes: Arc::clone(&memory.probes),
                zones: Arc::clone(&memory.zones),
                code_access: memory.code_access,
                serve,
                located: Arc::clone(&memory.located),
            }),
        }
    }

    /// This source under `filter` and `selection`, its reads served by
    /// `serve`, over `base` (its own file base): the same file handle and
    /// tombstones.
    #[inline]
    #[cfg(feature = "file-io")]
    pub(crate) fn file_with(
        &self,
        base: &FileBase,
        filter: FileFilter,
        selection: ViewSelection,
        serve: Option<FileServePlan>,
    ) -> Self {
        QuadsSource {
            selection,
            deleted: self.deleted.clone(),
            backend: Backend::File(FileBase {
                file: Arc::clone(&base.file),
                filter,
                serve,
            }),
        }
    }

    /// This source under `selection`, with no serve plan; a file source keeps
    /// the filter its rows must still pass, pending
    /// ([`FileFilter::derived`]). A pending `selection` keeps its deferred
    /// ids without a plan, which only a view built to be counted or windowed
    /// may hold ([`defers_run_without_plan`](Self::defers_run_without_plan)).
    #[inline]
    pub(crate) fn with_selection(&self, selection: ViewSelection) -> Self {
        match &self.backend {
            Backend::InMemory(memory) => self.in_memory_with(memory, selection, None),
            #[cfg(feature = "file-io")]
            Backend::File(base) => self.file_with(base, base.filter.derived(), selection, None),
        }
    }

    /// This source over every base row, with no filter and no serve plan:
    /// the same base (or file), components and tombstones, as an owner holds
    /// them.
    pub(crate) fn unrestricted(&self) -> Self {
        match &self.backend {
            Backend::InMemory(memory) => self.in_memory_with(memory, ViewSelection::all(), None),
            #[cfg(feature = "file-io")]
            Backend::File(base) => {
                self.file_with(base, FileFilter::None, ViewSelection::all(), None)
            }
        }
    }

    /// This source with its pushed-down filter resolved into its exact
    /// selection: the filter dropped, and the masks a window kept of it, the
    /// codes its equalities pin kept for the reads by id
    /// ([`FileFilter::Resolved`]); a no-op in memory.
    pub(crate) fn with_filter_resolved(mut self) -> Self {
        match &mut self.backend {
            Backend::InMemory(_) => {}
            #[cfg(feature = "file-io")]
            Backend::File(base) => base.filter = base.filter.resolved(),
        }
        self
    }

    /// This source selecting no base row, with no serve plan and (in memory)
    /// no index components; a file source keeps its filter.
    pub(crate) fn emptied(&self) -> Self {
        let mut source = self.with_selection(ViewSelection::Exact(RowSelection::empty()));
        match &mut source.backend {
            Backend::InMemory(memory) => memory.components = Arc::from(Vec::new()),
            #[cfg(feature = "file-io")]
            Backend::File(_) => {}
        }
        source
    }
}

/// Rows held apart from the base, which a match unions with the base's own
/// paths by a mask scan. Nothing builds one any more: a store never changes
/// once built or opened, so every store's tail is `None`, and the reads of
/// a tail go with this type.
///
/// Selection and tombstones work as the base's do, in tail-local row ids
/// (`0..rows.len()`): views narrow `selection`, and every read applies both
/// (`scan::gather::gather_live`).
#[derive(Clone)]
pub(crate) struct Tail {
    /// The tail's rows.
    pub(crate) rows: ArrayRef,
    /// The tail rows visible through this store or derived view, in tail-local
    /// ids.
    pub(crate) selection: RowSelection,
    /// Tombstoned tail rows, one bit per tail row (`None` without any).
    pub(crate) deleted: Option<Mask>,
    /// The string layout `rows` are stored in: [`layout_for`](Self::layout_for)
    /// the store's.
    pub(crate) layout: StringLayout,
}

impl Tail {
    /// The layout of a tail beside a base in `base`, always one that stores
    /// strings: the base's, except Default under the Dictionary layout, whose
    /// sorted dictionary has no code for an appended term; patterns then
    /// probe the base by code and the tail by string.
    pub(crate) fn layout_for(base: &ResolvedLayout) -> StringLayout {
        match base {
            ResolvedLayout::Default | ResolvedLayout::Dictionary(_) => StringLayout::Default,
            ResolvedLayout::TypedObject => StringLayout::TypedObject,
        }
    }

    /// The same rows and tombstones under a different `selection`.
    pub(crate) fn with_selection(&self, selection: RowSelection) -> Tail {
        Tail {
            rows: self.rows.clone(),
            selection,
            deleted: self.deleted.clone(),
            layout: self.layout,
        }
    }

    /// How many tail rows this view selects that are not tombstoned.
    pub(crate) fn live_len(&self) -> usize {
        self.selection
            .live_len(self.deleted.as_ref(), self.rows.len())
    }

    /// This tail narrowed to its `limit` live rows after skipping `offset`,
    /// in tail order.
    pub(crate) fn window(&self, offset: usize, limit: usize) -> Tail {
        self.with_selection(self.selection.window(
            offset,
            limit,
            self.deleted.as_ref(),
            self.rows.len(),
        ))
    }

    /// The tail rows visible through this store, tombstones dropped, in tail
    /// order.
    pub(crate) fn live_rows(&self) -> Result<ArrayRef> {
        gather_live(&self.rows, &self.selection, self.deleted.as_ref(), None)
    }

    /// The tail rows visible through this store decoded to `T`, in tail
    /// order; a gather failure is the one `Err` element.
    pub(crate) fn decode<T: ChunkDecode>(&self) -> Vec<Result<T>> {
        match self.live_rows() {
            Ok(rows) => T::from_strings(self.layout, &rows),
            Err(e) => vec![Err(e)],
        }
    }
}
