//! What a window reads of a file view's filter: the masks a first window
//! takes its matches from ([`filter_window`](VortexRdfStore::filter_window)),
//! the first matches of any other window over a filter
//! ([`first_matches_file`](VortexRdfStore::first_matches_file)), the matches
//! past an offset as far as a read of them all needs
//! ([`rows_past`](VortexRdfStore::rows_past)), and whether the view's one-shot
//! reads take the filter by its masks first
//! ([`reads_masks_first`](VortexRdfStore::reads_masks_first)).

use std::sync::Arc;

use vortex_buffer::Buffer;

use crate::debug;
use crate::error::Result;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::scan::file_exprs::PushedFilter;
use crate::store::scan::file_filter::MatchesPast;
use crate::store::scan::{file_filter, read_plan};
use crate::store::schema::RowId;
use crate::store::view::selection::{RowSelection, ViewSelection};
use crate::store::{FileBase, FileFilter, VortexRdfStore};

/// The fewest matches past an offset whose density decides how a read of them
/// all goes on ([`rows_past`](VortexRdfStore::rows_past)). Fewer may mislead:
/// dense in their first splits and sparse in the rest, all of them take less
/// time to read by their ids.
pub(crate) const DENSE_MATCHES: usize = 65_536;

impl VortexRdfStore {
    /// Whether this view's one-shot reads take its pending filter by the
    /// filter's masks first ([`ExactRead::Masks`](read_plan::ExactRead::Masks)):
    /// a file view with no serve plan and no masks a window kept, an exact
    /// selection, and a filter of code equalities over columns with chunk
    /// probes, at a selection the reads by id decline. The choice those
    /// reads make, made here without reading.
    pub(in crate::store) fn reads_masks_first(&self) -> Result<bool> {
        let Some((file, filter, selection)) = self.filtered_selection() else {
            return Ok(false);
        };
        let primary = self.layout.strategy().primary_column_names();
        read_plan::ExactRead::reads_masks(file, primary, Some(filter), selection)
    }

    /// The file, the filter and the selection of a file view with no serve
    /// plan whose exact selected rows a filter is still to be evaluated over;
    /// `None` for any other view.
    fn filtered_selection(&self) -> Option<(&NativeStoreFile, &PushedFilter, &RowSelection)> {
        match (self.quads.file()?, &self.quads.selection) {
            (
                FileBase {
                    file,
                    filter: FileFilter::Pending(filter),
                    serve: None,
                    ..
                },
                ViewSelection::Exact(selection),
            ) => Some((file, filter, selection)),
            _ => None,
        }
    }

    /// The rows past this view's first `offset`, for a read that takes them
    /// all: of a view with a [`filtered_selection`](Self::filtered_selection),
    /// its matches' ids, as [`window`](Self::window) finds them, or, where the
    /// first [`DENSE_MATCHES`] of them are too dense to read by their ids, the
    /// selection from the first of them on, the filter pending still
    /// ([`file_filter::matches_past`]), so that their read need not wait for
    /// the last. How many rows such a view has is not known, so it is no
    /// window for a caller to chain on. `None` for any other view.
    pub(in crate::store) async fn rows_past(&self, offset: usize) -> Result<Option<Self>> {
        let Some((file, filter, selection)) = self.filtered_selection() else {
            return Ok(None);
        };
        let t = debug::timer();
        let past = file_filter::matches_past(file, filter, selection, offset, DENSE_MATCHES);
        let quads = match past.await? {
            MatchesPast::Ids(ids) => {
                debug::step!(t, "[window] offset {offset} of a filter: {} ids", ids.len());
                let ids = ViewSelection::Exact(RowSelection::from_ids(ids));
                self.quads.with_selection(ids).with_filter_resolved()
            }
            MatchesPast::From(first) => {
                debug::step!(
                    t,
                    "[window] offset {offset} of a filter: on from row {first}"
                );
                let rest = selection.clone().intersect_range(first..file.row_count());
                self.quads.with_selection(ViewSelection::Exact(rest))
            }
        };
        Ok(Some(self.derived(quads)))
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
    /// the matches' ids ([`file_filter::SplitMasks::smaller_than_ids`]) and
    /// the filter is one the reads by id check
    /// ([`read_plan::point_readable`]), else holds those ids the same way.
    pub(super) async fn filter_window(&self, limit: usize) -> Result<Option<Self>> {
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

    /// The ids of the first `want` rows of the exact `selection` a file
    /// view's filter keeps, in base order: a pending filter's evaluated only
    /// as far as they reach, a window's kept masks' read off their bits.
    /// `None` for a view whose selected rows pass no filter: in memory, or a
    /// file view with none pending or kept.
    pub(super) async fn first_matches_file(
        &self,
        selection: &RowSelection,
        want: usize,
    ) -> Result<Option<Buffer<RowId>>> {
        let Some(base) = self.quads.file() else {
            return Ok(None);
        };
        Ok(match &base.filter {
            FileFilter::Kept { masks, .. } => Some(Buffer::from(masks.first_ids(want))),
            FileFilter::Pending(filter) => {
                Some(file_filter::first_matching_rows(&base.file, filter, selection, want).await?)
            }
            FileFilter::None | FileFilter::Resolved(_) => None,
        })
    }
}
