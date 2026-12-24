//! A file base ([`FileBase`]): the file handle, the filter a match pushed
//! down to its reads ([`FileFilter`]), the serve plan of a served view and
//! the rows a bound subject's run holds constant ([`ConstantRun`]); with the
//! [`QuadsSource`] methods only a file source has.

use std::sync::Arc;

use super::{Backend, QuadsSource};
use crate::store::indexes::FileServePlan;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::scan::file_exprs::{CodeEqs, PushedFilter};
use crate::store::scan::file_filter::SplitMasks;
use crate::store::schema::QuadColumn;
use crate::store::view::selection::ViewSelection;

/// A file base: the file handle, the filter a match pushed down to its
/// reads, and the serve plan of a served view.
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
    /// pending and the filter resolved beside it (see [`ViewSelection`]),
    /// but a set of subjects a keep locates in the base, which drops it
    /// (`query/served/keep.rs`).
    pub(crate) serve: Option<FileServePlan>,
    /// Rows of the file whose first columns hold one value each, as the
    /// match that located a bound subject's run left them
    /// ([`ConstantRun`]); `None` where none is known. A fact about the
    /// file's rows, not the view's, so every view derived from this one
    /// carries it whatever rows it selects.
    pub(crate) constant_run: Option<ConstantRun>,
}

/// Rows of a file sorted by `(s, p, o, g)` over which its first `columns`
/// columns in that order hold one value each: a bound subject's run, and
/// the roles behind the subject its match narrowed it by. Any run inside
/// them is ordered by the next column, so a keep on that column searches
/// it with no read of the columns before it.
#[derive(Clone, Debug)]
pub(crate) struct ConstantRun {
    pub(crate) rows: std::ops::Range<u64>,
    pub(crate) columns: usize,
}

impl ConstantRun {
    /// Whether `run` lies inside these rows, every column before `column`
    /// constant over them.
    pub(crate) fn orders(&self, run: &std::ops::Range<u64>, column: QuadColumn) -> bool {
        column.index() <= self.columns && self.rows.start <= run.start && run.end <= self.rows.end
    }
}

/// The filter a file view's selected rows pass: none, pending, evaluated by
/// a window into masks it kept, or resolved by a window into the selection.
/// Every view derived from this one over another selection starts from the
/// filter its rows must still pass, pending ([`derived`](Self::derived)).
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
    /// stays for what narrows the view (a chained match, a keep), which
    /// evaluates it with the narrowing. Kept only for a filter of code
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
    pub(super) fn derived(&self) -> Self {
        FileFilter::pending(self.over_selection().cloned())
    }

    /// This filter resolved into an exact selection: the codes its
    /// equalities pin; none without a filter, or for one of another shape.
    pub(super) fn resolved(&self) -> Self {
        match self.over_selection().and_then(PushedFilter::eqs) {
            Some(eqs) => FileFilter::Resolved(eqs.clone()),
            None => FileFilter::None,
        }
    }
}

impl QuadsSource {
    pub(crate) fn file(&self) -> Option<&FileBase> {
        match &self.backend {
            Backend::InMemory(_) => None,
            Backend::File(base) => Some(base),
        }
    }

    /// The file and the filter a match pushed down to its reads, while one
    /// is pending ([`FileFilter::to_evaluate`]); `None` in memory, with no
    /// filter, or once a window kept its masks or resolved it.
    pub(crate) fn pending_filter(&self) -> Option<(&NativeStoreFile, &PushedFilter)> {
        let base = self.file()?;
        Some((&base.file, base.filter.to_evaluate()?))
    }

    /// The plan serving this view off a file's index, when one does
    /// ([`FileServePlan`]); `None` in memory.
    pub(crate) fn file_plan(&self) -> Option<&FileServePlan> {
        self.file()?.serve.as_ref()
    }

    /// This file source with `masks`, its filter evaluated over its exact
    /// selection, kept for its reads ([`FileFilter::Kept`]).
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

    /// This source under `filter` and `selection`, its reads served by
    /// `serve`, over `base` (its own file base): the same file handle.
    #[inline]
    pub(crate) fn file_with(
        &self,
        base: &FileBase,
        filter: FileFilter,
        selection: ViewSelection,
        serve: Option<FileServePlan>,
    ) -> Self {
        QuadsSource {
            selection,
            backend: Backend::File(FileBase {
                file: Arc::clone(&base.file),
                filter,
                serve,
                constant_run: base.constant_run.clone(),
            }),
        }
    }
}
