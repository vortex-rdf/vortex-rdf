//! Counting a view's rows: the exact size, the capped count behind `exists`,
//! and the base count without I/O ([`QuadsSource::selection_count`],
//! [`QuadsSource::base_rows`]) that the counts, the planner metadata and the
//! window start from.

use crate::error::Result;
use crate::store::layouts::QuadPattern;
use crate::store::predicate_counts::HeldPredicate;
#[cfg(feature = "file-io")]
use crate::store::scan::file_filter;
use crate::store::view::selection::ViewSelection;
use crate::store::{QuadsSource, VortexRdfStore};

impl VortexRdfStore {
    /// The number of quads this view holds: the rows the selection and a
    /// pending file filter cover. Keeps waiting on the view
    /// ([`keep`](Self::keep)) are run first, once for the view and its
    /// clones, and their run counted, but subject ranges over a base sorted
    /// by subject that cut a by-reference view's pattern's run to rows it
    /// checks nothing at count as the cut's length, no row id read, and the
    /// cut is kept with the waiting keeps the view and its clones share for
    /// later counts and reads. A served view's subject range whose run moves
    /// to the quad table's rows of it counts the run its reads take as a
    /// probe's count counts it, its zones deciding what they can, none of
    /// its rows gathered into a view, and the count is kept with the waiting
    /// keeps for later counts; a read still moves the run to read its rows,
    /// and a window past the first row then reads them all, once, for the
    /// view's later windows to cut.
    /// A view holding every quad with a predicate
    /// (a match binding only it over every row, its graph free or every base
    /// quad's) that matched with a compare or filter left to run is counted
    /// by the store's counts of it, read or not, as are its statistics'
    /// ([`view_statistics`](Self::view_statistics)). The masks a window kept
    /// of its filter answer when the view holds them; with no filter pending,
    /// the selection's count without I/O
    /// ([`selection_count`](QuadsSource::selection_count)) does: a pending
    /// residual's or a checked run's by their zones, never materializing
    /// their ids. A pending file filter is counted by the plan serving the
    /// view, where one does ([`FileServePlan::count`]): rows a narrowing
    /// located answer unread, and a run its residual terms filter is counted
    /// inside its keys' run, those rows' residual columns read by row range
    /// and compared, no row id read, the count kept on the plan. Otherwise
    /// the selection materializes (a file run's ids, read once and cached on
    /// the view) and a pending filter is counted split by split, a zone its
    /// size or its recorded graphs count taken unread and the other rows
    /// counted off the filter's masks: only the columns it references are
    /// read, and no row is projected or decoded to a quad.
    ///
    /// [`FileServePlan::count`]: crate::store::indexes::FileServePlan::count
    pub async fn size(&self) -> Result<usize> {
        if self.has_pending_keeps() {
            if let Some(rows) = self.pending_count().await? {
                return Ok(rows);
            }
            if let Some(rows) = self.pending_moved_count().await? {
                return Ok(rows);
            }
            return Box::pin(self.resolved().await?.size()).await;
        }
        if let Some(rows) = self.counted_rows().or_else(|| self.quads.evaluated_len()) {
            return Ok(rows);
        }
        if !self.quads.has_filter()
            && let Some(count) = self.quads.selection_count()?
        {
            return Ok(count);
        }
        #[cfg(feature = "file-io")]
        if let Some((file, filter)) = self.quads.pending_filter() {
            if let Some(plan) = self.quads.file_plan()
                && let Some(count) = plan.count().await?
            {
                return Ok(count);
            }
            let selection = self.quads.materialized_selection().await?;
            return file_filter::count_matching_rows(file, filter, &selection).await;
        }
        let selection = self.quads.materialized_selection().await?;
        Ok(selection.len(self.quads.base_len()))
    }

    /// `min(size, limit)`, stopping once `limit` rows are known to exist.
    /// Waiting subject ranges cutting a by-reference view's run count by the
    /// cut's length, no row id read, as in [`size`](Self::size). A served
    /// view's subject range whose run moves to the quad table's rows of it
    /// counts that run, as in [`size`](Self::size), at a cap of every row,
    /// and at any cap once a count has counted it; a smaller cap before then
    /// reads the moved run only as far as it reaches. Any other keeps
    /// waiting on the view ([`keep`](Self::keep)) are tested first, in
    /// one pass over its rows in base order that stops once `limit` are kept
    /// (a cap of every row, `usize::MAX`, runs them over every row instead,
    /// once for the view and its clones, and counts their run, as does any
    /// count once a read has run them). Otherwise the store's predicate
    /// counts answer first where they count the view, as in
    /// [`size`](Self::size), then a window's kept masks; a pending file filter
    /// is counted by the plan serving the view, where one does
    /// ([`FileServePlan::count_capped`]: a run its residual terms filter, in
    /// the growing pieces of its keys' run, in run order, stopping at the
    /// piece that meets the cap, no row id read), else its splits are counted
    /// in file order, a zone its size or its recorded graphs count taken
    /// unread, stopping at the first that reaches the cap; a selection that
    /// counts only as far as its limit
    /// ([`ViewSelection::count_capped`]: an in-memory residual compare not
    /// yet run, which walks its zones, or without zone classes its pieces, in
    /// base row order, or a checked run) stops at the first that does; any
    /// other view is counted whole ([`size`](Self::size)). Available on every
    /// layout.
    ///
    /// [`ViewSelection::count_capped`]: crate::store::view::selection::ViewSelection::count_capped
    /// [`FileServePlan::count_capped`]: crate::store::indexes::FileServePlan::count_capped
    pub async fn size_capped(&self, limit: usize) -> Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        if let Some(counted) = self.pending_count_capped(limit).await? {
            return Ok(counted);
        }
        if let Some(rows) = self.counted_rows().or_else(|| self.quads.evaluated_len()) {
            return Ok(rows.min(limit));
        }
        if !self.quads.has_filter()
            && let Some(counted) = self.quads.selection.count_capped(limit)?
        {
            return Ok(counted);
        }
        #[cfg(feature = "file-io")]
        if let Some((file, filter)) = self.quads.pending_filter() {
            if let Some(plan) = self.quads.file_plan()
                && let Some(counted) = plan.count_capped(limit).await?
            {
                return Ok(counted);
            }
            // The selection resolves first (a served view's ids come from its
            // index child); the filter then counts within it.
            let selection = self.quads.materialized_selection().await?;
            return file_filter::count_matching_rows_capped(file, filter, &selection, limit).await;
        }
        Ok(self.size().await?.min(limit))
    }

    /// Whether the view holds any quad: [`size_capped`](Self::size_capped) at
    /// one, so a filtered file view reads only up to its first match, and
    /// keeps waiting on the view are tested only until they keep a row.
    pub async fn exists(&self) -> Result<bool> {
        Ok(self.size_capped(1).await? > 0)
    }

    /// The rows of this view by the store's counts, when they count it.
    fn counted_rows(&self) -> Option<usize> {
        self.predicate_counts.and_then(HeldPredicate::counted_rows)
    }

    /// Whether the store's counts of the predicate `pattern` binds count this
    /// view, `pattern`'s match over every base row: the pattern binds nothing
    /// else, so the view holds every quad with the predicate, and the match
    /// left a compare or filter to run, which a count would otherwise run
    /// (over the zones the statistics leave, on file). An index's run counts
    /// a match it answers, which leaves neither, and so do rows compared as
    /// they matched.
    pub(crate) fn counted_by_predicate(&self, pattern: QuadPattern<'_>) -> bool {
        let rows_to_test =
            matches!(self.quads.selection, ViewSelection::Residual(_)) || self.quads.has_filter();
        pattern.binds_predicate_alone() && rows_to_test
    }
}

impl QuadsSource {
    /// The base rows the selection covers, counted without I/O
    /// ([`ViewSelection::count`]), on either backend. A pending filter is not
    /// applied, so with one the count is a bound on the view's rows.
    ///
    /// [`ViewSelection::count`]: crate::store::view::selection::ViewSelection::count
    pub(crate) fn selection_count(&self) -> Result<Option<usize>> {
        self.selection.count(self.base_len())
    }

    /// The base's rows as far as they are known without I/O ([`BaseRows`]),
    /// the bound a window tests and `view_statistics` reports before a bound
    /// predicate's counts cap it: the selected rows wherever those are known.
    /// An in-memory compare not yet run counts as a pending filter does: the
    /// rows it compares, never running it; a run checked against its graph
    /// and not yet counted, as an unread run does: its width, never checking
    /// it.
    pub(crate) fn base_rows(&self) -> BaseRows {
        let base_len = self.base_len();
        if let Some(rows) = self.selection.rows_to_compare() {
            let selected = rows.len(base_len);
            return BaseRows {
                rows: Some(selected),
                selected,
            };
        }
        let known = self.selection.len_if_known(base_len);
        let width = match &self.selection {
            ViewSelection::Pending { ids, .. } => ids.width_if_known(),
            ViewSelection::Exact(_) | ViewSelection::Residual(_) => known,
        };
        BaseRows {
            rows: self.evaluated_len().or(known),
            selected: width.unwrap_or(base_len),
        }
    }
}

/// What a view's base rows number, as far as that is known without I/O
/// ([`QuadsSource::base_rows`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BaseRows {
    /// The base rows: the matches a window's kept masks hold, or the
    /// selection's rows. `None` when they take I/O. A pending filter or
    /// compare is not applied: with one they bound the view's base rows.
    pub(crate) rows: Option<usize>,
    /// The selection's rows: a pending run's width, a pending compare's rows
    /// to compare, or every base row while that is unknown.
    pub(crate) selected: usize,
}

impl BaseRows {
    /// The most rows the base holds: its rows where known, else the
    /// selected rows.
    pub(crate) fn upper_bound(&self) -> usize {
        self.rows.unwrap_or(self.selected)
    }
}
