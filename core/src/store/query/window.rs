//! Windows: a view's rows after skipping `offset` and taking at most
//! `limit`, the `LIMIT`/`OFFSET` a query engine pushes below a pattern. A
//! window is a derived view that composes with
//! [`match_pattern`](VortexRdfStore::match_pattern) and the keeps in either
//! order and reads through the same paths (`size`, `code_columns_gathered`,
//! `quads`). A window that cannot cut a row is the view as it is; any other
//! over a file view with a pending filter evaluates its splits in file order
//! and stops at the first split that fills it, and one that finds it cuts no
//! row keeps the view, the filter's evaluation with it. A window over a view
//! whose keeps wait ([`keep`](VortexRdfStore::keep)) runs them only as far
//! as its last row.

#[cfg(feature = "file-io")]
use std::sync::Arc;

#[cfg(feature = "file-io")]
use vortex_buffer::Buffer;

use crate::debug;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
#[cfg(feature = "file-io")]
use crate::store::scan::{file_filter, read_plan};
use crate::store::view::selection::{RowSelection, ViewSelection};
#[cfg(feature = "file-io")]
use crate::store::{FileBase, FileFilter};

impl VortexRdfStore {
    /// The view's rows after skipping `offset` and taking at most `limit`.
    /// Available on every layout.
    ///
    /// A window that cannot cut a row is the view as it is, its serve plan,
    /// pending filter and row order included: one with no `offset` whose
    /// `limit` is at least the view's row count, or a bound on it, known
    /// without reading (the `rows.upper_bound` of
    /// [`view_statistics`](Self::view_statistics) before a bound predicate's
    /// counts cap it, as counts never decide which rows a read returns). Two
    /// views are never the view as it is, whatever the bound, as their windows
    /// read what their reads would anyway: a file view whose reads take a
    /// pending filter of code equalities by its masks first, whose window
    /// evaluates the filter, as below, and so finds whether it cuts; and an
    /// in-memory view whose residual compare is still pending, whose window
    /// compares as far as it reaches (the whole compare, its matches kept for
    /// the view, under such a limit) and holds the window's ids.
    ///
    /// A window of a view a by-copy index serves is served too: rows
    /// `offset..offset + limit` of the view in its index's order, read off
    /// the index as the view's are, found only as far as the window reaches
    /// where the run's rows are not known yet: an in-memory run whose graph
    /// check is pending checks only the zones up to the window's last row,
    /// and a window of the first rows of a file run whose width is unknown (a
    /// string layout's, or one a residual term filters) reads the run by row
    /// index in growing pieces, stopping at the piece that holds its last
    /// row. Any other window of such a file run reads it once by row index
    /// first, kept on the view for every narrowing of it. Either is windowed
    /// whether or not the limit cuts. Any other window is a position
    /// range over base order, with no serve plan. Either order is the same on
    /// every call, so paging by repeated windows reads each row once. A
    /// pending file filter is resolved only as far as the window reaches (its
    /// splits evaluated in file order, stopping at the first that fills the
    /// window), so `LIMIT` over a filtered scan costs the matching prefix of
    /// the file. A window with no `offset` whose filter matches fewer rows
    /// than its limit finds that it cuts no row: the view keeps its rows,
    /// known exactly from then on, its reads and counts taking them from the
    /// filter's evaluation, which is never run again.
    ///
    /// A window of a view whose keeps wait ([`keep`](Self::keep)) runs them
    /// only as far as its last row: one pass over the view's rows that stops
    /// once `offset + limit` are kept, and a window of the rows it kept. On
    /// a view a by-copy index serves the pass runs in the index's order,
    /// reading the run only as far as it reaches, and the window is served;
    /// on any other it runs in base order, on file over the splits in file
    /// order, in memory part by part, and the window is a position range. A
    /// window of no row reads nothing, one that cannot cut a row (as above)
    /// is the view as it is, its keeps still waiting, and one whose
    /// `offset + limit` saturates, or of a view whose keeps a read has run,
    /// is a window of their run over every row, kept for the view and its
    /// clones.
    pub async fn window(&self, offset: usize, limit: usize) -> Result<Self> {
        Ok(self
            .window_cutting(offset, limit)
            .await?
            .unwrap_or_else(|| self.clone()))
    }

    /// [`window`](Self::window), `None` when the window cannot cut a row and
    /// so is the view as it is: a caller that holds the view keeps it, with
    /// no clone.
    pub(in crate::store) async fn window_cutting(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<Self>> {
        let t = debug::timer();
        if !self.window_may_cut(offset, limit)? {
            debug::step!(t, "[window] limit {limit} cuts no row: the view as it is");
            return Ok(None);
        }
        observe!(Window);
        // Keeps that wait on the view run only as far as the window reaches.
        if let Some(windowed) = self.pending_window(offset, limit).await? {
            debug::step!(t, "[window] offset {offset} limit {limit} of waiting keeps");
            return Ok(Some(windowed));
        }
        // A served view's window is served too, in its index's order.
        if let Some(windowed) = self.served_window_in_memory(offset, limit)? {
            debug::step!(t, "[window] offset {offset} limit {limit} of a served run");
            return Ok(Some(windowed));
        }
        #[cfg(feature = "file-io")]
        if let Some(windowed) = self.served_window_file(offset, limit).await? {
            debug::step!(
                t,
                "[window] offset {offset} limit {limit} of a served file run"
            );
            return Ok(Some(windowed));
        }
        #[cfg(feature = "file-io")]
        if offset == 0
            && let Some(windowed) = self.filter_window(limit).await?
        {
            debug::step!(t, "[window] limit {limit} over the filter's masks");
            return Ok(Some(windowed));
        }
        // A located run left pending reads only the window's own rows; any
        // other view windows its materialized selection.
        let windowed = match self.quads.located_window(offset, limit).await? {
            Some(located) => located,
            None => {
                let selection = self.quads.materialized_selection().await?;
                self.base_window(&selection, offset, limit).await?
            }
        };
        debug::step!(
            t,
            "[window] offset {offset} limit {limit}: {} rows",
            windowed.len(self.quads.base_len())
        );
        // The window is a position range over base order with the filter it
        // resolved applied, so the view carries exact ids, no filter and no
        // plan, only the codes the filter pinned, for its reads by id.
        let quads = self
            .quads
            .with_selection(ViewSelection::Exact(windowed))
            .with_filter_resolved();
        Ok(Some(self.derived(quads)))
    }

    /// Whether a window of `limit` rows after `offset` can cut a row of this
    /// view, known without reading one. It cannot with no offset and a limit at
    /// least the base's rows from
    /// [`QuadsSource::base_rows`](crate::store::QuadsSource::base_rows): the
    /// selected rows (a pending run's width, or every base row while that is
    /// unknown), which decodes nothing. That is the `rows.upper_bound` of
    /// [`view_statistics`](Self::view_statistics) before a bound predicate's
    /// counts cap it: a store's counts are trusted for statistics and counts,
    /// never for which rows a read returns. A view whose window kept its
    /// filter's masks knows its rows exactly from them. An in-memory compare
    /// left pending always may cut: its window
    /// ([`QuadsSource::located_window`](crate::store::QuadsSource::located_window))
    /// compares only as far as it reaches, every row under a limit past them,
    /// and holds the window's exact ids. So does a file view whose reads take
    /// its pending filter by the masks first
    /// ([`reads_masks_first`](Self::reads_masks_first)), whatever its bound:
    /// its window evaluates the filter, which its reads would evaluate anyway,
    /// so its one-shot reads take the rows from that evaluation, its streams
    /// read the matches' ids, and its statistics are exact. That test runs
    /// after the bound's, which costs less.
    fn window_may_cut(&self, offset: usize, limit: usize) -> Result<bool> {
        if offset != 0 || self.quads.selection.rows_to_compare().is_some() {
            return Ok(true);
        }
        let cut = self.quads.base_rows().upper_bound() > limit;
        #[cfg(feature = "file-io")]
        if !cut {
            return self.reads_masks_first();
        }
        Ok(cut)
    }

    /// Whether this view's one-shot reads take its pending filter by the
    /// filter's masks first ([`ExactRead::Masks`](read_plan::ExactRead::Masks)):
    /// a file view with no serve plan and no masks a window kept, an exact
    /// selection, and a filter of code equalities over columns with chunk
    /// probes, at a selection the reads by id decline. The choice those
    /// reads make, made here without reading.
    #[cfg(feature = "file-io")]
    pub(in crate::store) fn reads_masks_first(&self) -> Result<bool> {
        let (
            Some(FileBase {
                file,
                filter: FileFilter::Pending(filter),
                serve: None,
                ..
            }),
            ViewSelection::Exact(selection),
        ) = (self.quads.file(), &self.quads.selection)
        else {
            return Ok(false);
        };
        let primary = self.layout.strategy().primary_column_names();
        read_plan::ExactRead::reads_masks(file, primary, Some(filter), selection)
    }

    /// `window(0, limit)` of a file view with a filter its selected rows must
    /// still pass, an exact selection and no serve plan: the filter's masks,
    /// a pending filter's evaluated in file order up to the split that brings
    /// the matches to `limit` ([`file_filter::split_masks_until`]), the ones
    /// a window kept taken as they are, the filter not evaluated again.
    /// `None` for any other view.
    ///
    /// With `limit` matches the window is their ids, in base order, with no
    /// filter (only the codes its equalities pin, for the reads by id). With
    /// fewer it cuts no row: the view keeps its filter with the masks kept
    /// for its reads ([`FileFilter::Kept`]) where the masks are smaller than
    /// the matches' ids ([`SplitMasks::smaller_than_ids`]) and the filter is
    /// one the reads by id check ([`read_plan::point_readable`]), else holds
    /// those ids the same way.
    #[cfg(feature = "file-io")]
    async fn filter_window(&self, limit: usize) -> Result<Option<Self>> {
        let (Some(base), ViewSelection::Exact(selection)) =
            (self.quads.file(), &self.quads.selection)
        else {
            return Ok(None);
        };
        debug_assert!(
            base.serve.is_none(),
            "a served view's window is cut in its index's order first"
        );
        let file = &base.file;
        let masks = match &base.filter {
            FileFilter::Kept { masks, .. } => Arc::clone(masks),
            FileFilter::Pending(filter) => {
                Arc::new(file_filter::split_masks_until(file, filter, selection, limit).await?)
            }
            FileFilter::None | FileFilter::Resolved(_) => return Ok(None),
        };
        let found = masks.kept();
        let primary = self.layout.strategy().primary_column_names();
        let keep_masks = found < limit
            && masks.smaller_than_ids()
            && read_plan::point_readable(file, primary, base.filter.over_selection());
        let quads = if keep_masks {
            self.quads.with_evaluated_masks(masks)
        } else {
            // The matches' ids, the filter resolved into them: no filter
            // left, only the codes it pinned, for the reads by id.
            let ids = Buffer::from(masks.first_ids(found.min(limit)));
            let selection = ViewSelection::Exact(RowSelection::from_ids(ids));
            self.quads.with_selection(selection).with_filter_resolved()
        };
        Ok(Some(self.derived(quads)))
    }

    /// The base's window over its exact `selection`: a position range over
    /// the selection; or, under a file filter, the window of the first
    /// matches: a pending filter's evaluated only as far as the window
    /// reaches, a window's kept masks' read off their bits.
    async fn base_window(
        &self,
        selection: &RowSelection,
        offset: usize,
        limit: usize,
    ) -> Result<RowSelection> {
        let base_len = self.quads.base_len();
        #[cfg(feature = "file-io")]
        if let Some(base) = self.quads.file() {
            // Only the matches the window can reach are read.
            let want = offset.saturating_add(limit);
            let found = match &base.filter {
                FileFilter::Kept { masks, .. } => Some(Buffer::from(masks.first_ids(want))),
                FileFilter::Pending(filter) => Some(
                    file_filter::first_matching_rows(&base.file, filter, selection, want).await?,
                ),
                FileFilter::None | FileFilter::Resolved(_) => None,
            };
            if let Some(found) = found {
                return Ok(RowSelection::Ids(found).window(offset, limit, base_len));
            }
        }
        Ok(selection.window(offset, limit, base_len))
    }
}
