//! A view's data: [`QuadsSource`] (the base, in memory or in a file as its
//! [`Backend`], with the [`ViewSelection`] that picks the rows a view
//! exposes) and `selection` (the selection types). A derived view is
//! built from its parent's source through the constructors here and in
//! `file` ([`QuadsSource::in_memory_with`], [`QuadsSource::with_selection`],
//! …), never field by field. A file base, the filter its reads evaluate and
//! the source methods only a file has are in `file`.

#[cfg(feature = "file-io")]
mod file;
pub(crate) mod pending;
pub(crate) mod selection;

#[cfg(feature = "file-io")]
pub(crate) use file::{ConstantRun, FileBase, FileFilter};

use std::sync::Arc;

use vortex_array::ArrayRef;

use crate::error::Result;
use crate::store::SortOrder;
use crate::store::indexes::{InMemoryServePlan, IndexComponent};
use crate::store::probes::StructProbes;
use crate::store::query::located::LocatedTables;
use crate::store::resident::CodeAccess;
use crate::store::schema::QuadColumn;
use crate::store::view::selection::{RowSelection, ViewSelection};
use crate::zone_stats::quad_zones::QuadZones;

/// A view's base rows: the base the store was constructed from, never
/// rewritten, and the selection that narrows it. Base row ids stay valid for
/// as long as the view lives, so the index components' `rid` columns address
/// them across matches.
#[derive(Clone)]
pub(crate) struct QuadsSource {
    /// The base rows this view covers. It may be pending: on a served match
    /// (the backend's `serve`), or on a view built only to be counted or
    /// windowed (see [`ViewSelection`]).
    pub(crate) selection: ViewSelection,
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
    pub(crate) fn column_bounds(&self, column: QuadColumn) -> Option<(u64, u64)> {
        match self {
            Backend::InMemory(memory) => memory
                .zones
                .of_column(column.name())
                .and_then(|zones| zones.column_bounds()),
            #[cfg(feature = "file-io")]
            Backend::File(base) => base.file.column_bounds(column),
        }
    }
}

/// An in-memory base: the array, the index components and probes held
/// beside it, and the serve plan of a served view.
#[derive(Clone)]
pub(crate) struct MemoryBase {
    /// The whole base array; selections and index row ids address its
    /// rows.
    pub(crate) base: ArrayRef,
    /// The index components over `base`, in a native file's index child
    /// schema; empty without indexes. Shared across views (`Arc`): their
    /// `rid` columns address base rows, which views never renumber.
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
    /// Whether `base`'s rows are in global `(s, p, o, g)` order: its `s`
    /// column's sorted stamp, read once when the base was built, where
    /// every located probe and listing asks.
    pub(crate) subject_sorted: bool,
    /// The index's plan for reading this view's rows from the index's own
    /// columns ([`InMemoryServePlan`]), in its order. A match keeps it only
    /// when its resolution is the view's sole restriction; a window, keep,
    /// partition or chained match of a served view narrows it (its range, or
    /// the rows it kept), the selection staying pending beside it (see
    /// [`ViewSelection`]), but a set of subjects a keep locates in the base,
    /// which drops it (`query/served/keep.rs`).
    pub(crate) serve: Option<InMemoryServePlan>,
    /// The columns of the tables a located run of a code pattern searches
    /// and reads ([`LocatedTables`]): `base`'s and its index components',
    /// each table resolved on its first search and shared by every view of
    /// this base, as a file keeps its own.
    pub(crate) located: Arc<LocatedTables>,
}

impl QuadsSource {
    /// Every row of `backend`: a store's own source after a construction or
    /// an open.
    pub(crate) fn new(backend: Backend) -> Self {
        QuadsSource {
            selection: ViewSelection::all(),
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
    /// in-memory base's subject stamp, read when it was built, or the
    /// file's recorded `quads_sorted` provenance.
    pub(crate) fn subject_sorted(&self) -> bool {
        match &self.backend {
            Backend::InMemory(memory) => memory.subject_sorted,
            #[cfg(feature = "file-io")]
            Backend::File(FileBase { file, .. }) => file.quads_sorted(),
        }
    }

    /// The base rows a window's kept filter masks hold
    /// ([`FileFilter::Kept`]), counted off the masks; `None` without them,
    /// and in memory.
    pub(crate) fn evaluated_len(&self) -> Option<usize> {
        #[cfg(feature = "file-io")]
        if let Some(masks) = self.file().and_then(|base| base.filter.kept_masks()) {
            return Some(masks.kept());
        }
        None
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
        self.base_order()
    }

    /// The order a view on the base reads its rows in, no plan serving it:
    /// `(s, p, o, g)` over a globally sorted base.
    pub(crate) fn base_order(&self) -> Option<SortOrder> {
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

    /// The `limit` rows after skipping `offset` of a pending selection with
    /// no plan to serve it (a run whose ids a match left to the first read,
    /// or a compare left pending), read without the selection's other ids
    /// ([`ViewSelection::window`]). `None` for a view with a
    /// pending file filter, and for any selection that window does not cut,
    /// whose window comes from its materialized selection.
    pub(crate) async fn located_window(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<RowSelection>> {
        if self.has_filter() {
            return Ok(None);
        }
        self.selection.window(offset, limit).await
    }

    /// This source under `selection`, its reads served by `serve`, over
    /// `memory` (its own in-memory base): the same base, components and
    /// probes.
    #[inline]
    pub(crate) fn in_memory_with(
        &self,
        memory: &MemoryBase,
        selection: ViewSelection,
        serve: Option<InMemoryServePlan>,
    ) -> Self {
        QuadsSource {
            selection,
            backend: Backend::InMemory(MemoryBase {
                base: memory.base.clone(),
                components: Arc::clone(&memory.components),
                probes: Arc::clone(&memory.probes),
                zones: Arc::clone(&memory.zones),
                code_access: memory.code_access,
                subject_sorted: memory.subject_sorted,
                serve,
                located: Arc::clone(&memory.located),
            }),
        }
    }

    /// This source under `selection`, with no serve plan; a file source keeps
    /// the filter its rows must still pass, pending
    /// ([`FileFilter::derived`]). A pending `selection` keeps its deferred
    /// ids without a plan, for the first read that needs them.
    #[inline]
    pub(crate) fn with_selection(&self, selection: ViewSelection) -> Self {
        match &self.backend {
            Backend::InMemory(memory) => self.in_memory_with(memory, selection, None),
            #[cfg(feature = "file-io")]
            Backend::File(base) => self.file_with(base, base.filter.derived(), selection, None),
        }
    }

    /// This source over every base row, with no filter and no serve plan:
    /// the same base (or file) and components, as an owner holds them.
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
