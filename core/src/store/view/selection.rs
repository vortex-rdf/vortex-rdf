//! Which base rows a view covers, on both backends: [`RowSelection`], base
//! row ids that refinements narrow and never re-base, so the index
//! components' `rid` columns keep addressing them; and [`ViewSelection`],
//! which adds the *pending* states: an index-resolved match whose ids the
//! first consumer that needs them computes (serving reads never do, nor does
//! a count of a located run), and an in-memory residual compare a read runs
//! once, keeping the matches, and a count or a window only as far as needed.
//!
//! A range and an id list are mutually exclusive: a selection is one or the
//! other, so a file scan gets a row range or row indices, never both (Vortex
//! would read their intersection).

use std::borrow::Cow;
use std::ops::Range;
use std::sync::Arc;

use vortex_buffer::Buffer;

use crate::error::Result;
use crate::store::indexes::LazyRowIds;
use crate::store::layouts::OwnedQuadPattern;
use crate::store::schema::{RowId, TermCode};
use crate::store::view::pending::PendingResidual;
pub(crate) use rows::{RowSelection, SelectedRows};

mod rows;

/// A view's base-row selection, exact or *pending*: an index resolution's
/// uncomputed ids ([`LazyRowIds`]), or an in-memory residual compare not yet
/// run ([`PendingResidual`]), which any view a match leaves may hold and any
/// read runs. A pending index run rides with a serve plan that reads without
/// the ids (`serve: Some` on its `QuadsSource`), or sits alone over a run no
/// plan serves (a by-reference index's): a count takes its width, a window
/// its rows, a subject keep of a whole match locates its rows in the base,
/// and the first read that needs the ids computes them. Every consumer
/// either reads through the plan or materializes first, and a pending
/// selection materializes to the ids the eager path would have produced, so
/// laziness changes only when the ids are paid for, never what a view
/// covers.
#[derive(Clone)]
pub(crate) enum ViewSelection {
    Exact(RowSelection),
    /// An index resolution's ids, computed on first need, and the pattern
    /// they are the matches of when a match over every base row left them
    /// for its rows (`matches`, with whatever filter the match left beside
    /// them): a chained match on such a view is one match of both patterns,
    /// which never computes the ids.
    Pending {
        ids: LazyRowIds,
        matches: Option<Arc<NamedRun>>,
    },
    /// An in-memory residual compare not yet run: a read compares it once
    /// and keeps the matches, a count or a window only as far as it reaches.
    Residual(Arc<PendingResidual>),
}

/// The pattern a pending selection's ids are the matches of
/// ([`ViewSelection::Pending`]'s `matches`), beside the code its match
/// resolved for each role it binds, by column
/// ([`QuadColumn::index`](crate::QuadColumn::index)): every row of the
/// matches holds that code there, so a keep on that column is settled by it
/// with no read and no second search. `None` for a role the pattern leaves
/// unbound, and for every role under the string layouts, which have no
/// codes.
#[derive(Debug)]
pub(crate) struct NamedRun {
    pub(crate) pattern: OwnedQuadPattern,
    pub(crate) codes: [Option<TermCode>; 4],
}

impl ViewSelection {
    pub(crate) fn all() -> Self {
        ViewSelection::Exact(RowSelection::All)
    }

    /// `ids` pending, naming no pattern.
    pub(crate) fn pending(ids: LazyRowIds) -> Self {
        ViewSelection::Pending { ids, matches: None }
    }

    /// The ids a narrowing of a served view (a window, keep, partition or
    /// chained match) holds, in the index's order, read at its rows on first
    /// need: what a read in the index's order gathers at, no run decoded.
    /// `None` for any other selection.
    pub(crate) fn index_order_ids(&self) -> Result<Option<Buffer<RowId>>> {
        match self {
            ViewSelection::Pending { ids, .. } => ids.index_order_ids(),
            ViewSelection::Exact(_) | ViewSelection::Residual(_) => Ok(None),
        }
    }

    /// The rows an in-memory compare left pending still has to compare;
    /// `None` once compared, and for any other selection.
    pub(crate) fn rows_to_compare(&self) -> Option<&RowSelection> {
        match self {
            ViewSelection::Residual(residual) => residual.rows_to_compare(),
            ViewSelection::Exact(_) | ViewSelection::Pending { .. } => None,
        }
    }

    /// Whether every base row is selected. A pending selection never is: it
    /// exists only on a view an index resolution or a compare restricted.
    pub(crate) fn is_all(&self) -> bool {
        matches!(self, ViewSelection::Exact(RowSelection::All))
    }

    /// The base rows an exact selection covers out of `base_len`, when they
    /// are one run: every row, or a range clamped to the base (empty past
    /// its end). `None` for an id list, and for a pending selection, whose
    /// rows are known only once it materializes.
    pub(crate) fn exact_run(&self, base_len: usize) -> Option<Range<u64>> {
        match self {
            ViewSelection::Exact(selection) => match selection.as_rows(base_len) {
                SelectedRows::Run(run) => Some(run.start as u64..run.end as u64),
                SelectedRows::Ids(_) => None,
            },
            ViewSelection::Pending { .. } | ViewSelection::Residual(_) => None,
        }
    }

    /// The exact selection, computing a pending selection's ids on first need
    /// (cached across the view's clones, see [`LazyRowIds`]); the awaiting
    /// form, which also runs a file child's read.
    #[cfg(feature = "file-io")]
    pub(crate) async fn materialized_async(&self) -> Result<RowSelection> {
        match self {
            ViewSelection::Exact(selection) => Ok(selection.clone()),
            ViewSelection::Pending { ids, .. } => {
                Ok(RowSelection::Ids(ids.materialized_async().await?))
            }
            ViewSelection::Residual(residual) => residual.materialized(),
        }
    }

    /// The exact selection; the synchronous form, for in-memory views, whose
    /// pending ids take no I/O (see
    /// [`materialized_async`](Self::materialized_async)).
    pub(crate) fn materialized(&self) -> Result<RowSelection> {
        match self {
            ViewSelection::Exact(selection) => Ok(selection.clone()),
            ViewSelection::Pending { ids, .. } => Ok(RowSelection::Ids(ids.materialized()?)),
            ViewSelection::Residual(residual) => residual.materialized(),
        }
    }

    /// The rows this selection covers out of `base_len`, when known without
    /// reading or counting anything: an exact selection's rows; a pending
    /// run's width, or a checked run's matches once counted
    /// ([`LazyRowIds::len_if_known`]); a pending residual's matches once
    /// compared.
    pub(crate) fn len_if_known(&self, base_len: usize) -> Option<usize> {
        match self {
            ViewSelection::Exact(selection) => Some(selection.len(base_len)),
            ViewSelection::Pending { ids, .. } => ids.len_if_known(),
            ViewSelection::Residual(residual) => residual.len_if_known(),
        }
    }

    /// The rows this selection covers out of `base_len`, counted without
    /// I/O: an exact selection's rows; a pending run's ids
    /// ([`LazyRowIds::count`]: its width, or a checked run's matches counted
    /// zone by zone); a pending residual's matches
    /// ([`PendingResidual::count`]). `None` for a file run's ids not read
    /// yet.
    ///
    /// [`PendingResidual::count`]: crate::store::view::pending::PendingResidual::count
    pub(crate) fn count(&self, base_len: usize) -> Result<Option<usize>> {
        match self {
            ViewSelection::Exact(selection) => Ok(Some(selection.len(base_len))),
            ViewSelection::Pending { ids, .. } => ids.count(),
            ViewSelection::Residual(residual) => residual.count().map(Some),
        }
    }

    /// `min(rows, limit)` exactly, where the selection counts only as far
    /// as `limit`: a pending residual ([`PendingResidual::count_capped`])
    /// and a checked run ([`LazyRowIds::count_capped`]). `None` for any
    /// other selection, whose capped count is its count
    /// ([`count`](Self::count)).
    ///
    /// [`PendingResidual::count_capped`]: crate::store::view::pending::PendingResidual::count_capped
    pub(crate) fn count_capped(&self, limit: usize) -> Result<Option<usize>> {
        match self {
            ViewSelection::Residual(residual) => residual.count_capped(limit).map(Some),
            ViewSelection::Pending { ids, .. } => ids.count_capped(limit),
            ViewSelection::Exact(_) => Ok(None),
        }
    }

    /// The rows `offset..offset + limit` of a pending selection, read
    /// without its other ids: a pending residual compared only as far as the
    /// window's last row, or whole, its matches kept, where the window
    /// reaches every row ([`PendingResidual::window`]); a run whose rids
    /// ascend cut by position, before its ids are decoded
    /// ([`LazyRowIds::window`]: a checked run's zones counted only until the
    /// window fills, a located file run's window read from its rows). `None`
    /// for an exact selection, or a run of unknown width or whose rids do
    /// not ascend, whose window comes from the materialized selection.
    ///
    /// [`PendingResidual::window`]: crate::store::view::pending::PendingResidual::window
    pub(crate) async fn window(&self, offset: usize, limit: usize) -> Result<Option<RowSelection>> {
        match self {
            ViewSelection::Residual(residual) => residual.window(offset, limit).map(Some),
            ViewSelection::Pending { ids, .. } => {
                Ok(ids.window(offset, limit).await?.map(RowSelection::from_ids))
            }
            ViewSelection::Exact(_) => Ok(None),
        }
    }

    /// The rows a read of an in-memory view covers, in base order: the
    /// exact selection, or a pending one materialized, its ids computed once
    /// for every clone of the view, a compare run once and kept
    /// ([`materialized`](Self::materialized)).
    pub(crate) fn rows(&self) -> Result<Cow<'_, RowSelection>> {
        match self {
            ViewSelection::Exact(selection) => Ok(Cow::Borrowed(selection)),
            pending => pending.materialized().map(Cow::Owned),
        }
    }

    /// [`rows`](Self::rows) of a file view, whose pending ids take the index
    /// child's read ([`materialized_async`](Self::materialized_async)).
    #[cfg(feature = "file-io")]
    pub(crate) async fn rows_async(&self) -> Result<Cow<'_, RowSelection>> {
        match self {
            ViewSelection::Exact(selection) => Ok(Cow::Borrowed(selection)),
            pending => pending.materialized_async().await.map(Cow::Owned),
        }
    }
}

/// The rows `offset..offset + limit` of a run `width` rows wide, clamped to
/// it; `None` when the window holds no row.
pub(crate) fn window_rows(offset: usize, limit: usize, width: u64) -> Option<Range<u64>> {
    let start = (offset as u64).min(width);
    let end = (offset as u64).saturating_add(limit as u64).min(width);
    (start < end).then_some(start..end)
}

/// Rows up to which rows already located are read point by point through
/// encoded-search probes, on either backend, instead of a Vortex slice, take
/// or scan, when a consumer asks for them: a served view's run, the rows a
/// list of ids names ([`point_sized`]). A Vortex read costs a fixed amount
/// per column (optimizer pass, execution context, decoding whole chunks)
/// whatever the row count, a probe read a little per row per column, and
/// batched probe reads cost less on every encoding up to this many rows. A
/// located run's consecutive rows read through probes at any length, on
/// file and in memory: a probe decodes each chunk they span once, as a
/// Vortex slice of them does, without that fixed cost.
pub(crate) const LOCATED_POINT_READ_MAX_ROWS: usize = 1_024;

/// Rows up to which rows that may lie anywhere in a base, or that a probe
/// reads one value a call, are read point by point rather than by one
/// Vortex take, decode or scan: a base gather's selection
/// ([`gather_by_point_reads`](crate::store::scan::gather::gather_by_point_reads)),
/// a file's exact ids ([`ExactRead`](crate::store::scan::read_plan::ExactRead))
/// and a keep's row tests. Each such row costs more than a located one
/// ([`LOCATED_POINT_READ_MAX_ROWS`]): rows one to a leaf cost a fetch and a
/// probe each, probes resolved for one read alone cost their resolving, and
/// a value a call forgoes the batched reads.
pub(crate) const SCATTERED_POINT_READ_MAX_ROWS: u64 = 256;

/// Whether `rows` rows already located fit a point read (see
/// [`LOCATED_POINT_READ_MAX_ROWS`]).
pub(crate) fn point_sized(rows: u64) -> bool {
    rows <= point_cap() as u64
}

/// [`LOCATED_POINT_READ_MAX_ROWS`], or the cap a test forces in its place.
fn point_cap() -> usize {
    #[cfg(test)]
    if let Some(rows) = crate::store::test_hooks::forced_point_cap() {
        return rows;
    }
    LOCATED_POINT_READ_MAX_ROWS
}
