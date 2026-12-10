//! The file backend of [`keep`](VortexRdfStore::keep): on a file sorted by
//! subject a keep on `s` is located as runs in the mapped leaf metadata, so
//! nothing is read and a pending filter stays pending; any other keep, and
//! any the location declines, is one pass over the view's splits: the
//! pending filter, then the column read at the rows it left and tested.

use super::{Keep, SortedColumn};
use crate::debug;
use crate::error::Result;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::scan::{file_filter, file_reads, subject_runs};
use crate::store::schema::QuadColumn;
use crate::store::view::selection::{RowSelection, ViewSelection};
use crate::store::{FileBase, FileFilter, VortexRdfStore};

impl VortexRdfStore {
    /// The file backend of [`keep`](Self::keep). On a file sorted by subject a
    /// keep on `s` is first located (see [`keep_located`](Self::keep_located)):
    /// the rows it admits are runs of the sorted column, found in the mapped
    /// leaf metadata, so the selection narrows to them and a pending filter
    /// stays pending. Every other keep, and any the location declines, is one
    /// pass over the splits the view's rows touch
    /// ([`kept_file_rows`](file_filter::kept_file_rows)): deferred row ids
    /// materialize, then each split evaluates the pending filter, reads the
    /// column at the rows it left and tests them (a range by Vortex's
    /// `between` kernel over the chunk, a set against the decoded codes),
    /// and the survivors are the narrowed selection, the filter consumed. A
    /// keep never becomes a filter expression: its code list is per query,
    /// and every distinct expression would pin new entries in vortex's
    /// identity-keyed reader caches; the test runs on the values read.
    #[cfg(feature = "file-io")]
    pub(super) async fn keep_file(
        &self,
        base: &FileBase,
        column: QuadColumn,
        keep: &Keep,
    ) -> Result<Self> {
        let t = debug::timer();
        let file = &base.file;
        let filter = base.filter.over_selection();
        let row_count = file.row_count() as usize;
        let selection = self.quads.selection.materialized_async().await?;
        if selection.is_empty(row_count) {
            return Ok(self.empty_view());
        }
        let located = match column {
            QuadColumn::S => Self::keep_located(file, &selection, keep, row_count).await?,
            _ => None,
        };
        let (filter, narrowed) = match located {
            Some(narrowed) => {
                debug::step!(
                    t,
                    "[keep] {:?} located as runs of the sorted column",
                    column
                );
                (FileFilter::pending(filter.cloned()), narrowed)
            }
            None => {
                let selected = selection.len(row_count);
                let ids =
                    match Self::keep_by_points(file, filter, &selection, column, keep, selected)
                        .await?
                    {
                        Some(ids) => ids,
                        None => {
                            file_filter::kept_file_rows(
                                file,
                                filter,
                                &selection,
                                column.name(),
                                keep.chunk_test(selected),
                            )
                            .await?
                        }
                    };
                let narrowed = selection.narrow_to_ids(ids, selected);
                debug::step!(
                    t,
                    "[keep] {:?} tested in one pass over {} file rows",
                    column,
                    selected
                );
                (FileFilter::None, narrowed)
            }
        };
        if narrowed.is_empty(row_count) {
            return Ok(self.empty_view());
        }
        Ok(self.derived(
            self.quads
                .file_with(base, filter, ViewSelection::Exact(narrowed), None),
            self.tail.clone(),
        ))
    }

    /// The ids of a small `selection` (of `selected` rows) whose `column`
    /// `keep` admits, read point by point ([`kept_point_ids`](file_reads::kept_point_ids)):
    /// a keep after a located one (a few subjects' runs) reads a few rows
    /// where the pass would evaluate every split they touch. `None` declines
    /// to the pass.
    #[cfg(feature = "file-io")]
    async fn keep_by_points(
        file: &NativeStoreFile,
        filter: Option<&crate::store::scan::file_exprs::PushedFilter>,
        selection: &RowSelection,
        column: QuadColumn,
        keep: &Keep,
        selected: usize,
    ) -> Result<Option<Vec<crate::store::schema::RowId>>> {
        if selected > file_reads::POINT_KEEP_MAX_ROWS {
            return Ok(None);
        }
        let ids: vortex_buffer::Buffer<crate::store::schema::RowId> = match selection {
            RowSelection::Ids(ids) => ids.clone(),
            RowSelection::Range(range) => range.clone().collect(),
            RowSelection::All => return Ok(None),
        };
        let test = keep.test(ids.len());
        file_reads::kept_point_ids(file, filter, &ids, column.name(), |code| test.admits(code))
            .await
    }

    /// A keep on the subject column by located runs: in a file sorted by `s`
    /// the rows with `lo <= s < hi` are one run, and each of a set's codes one
    /// run, found by binary search over the mapped column's leaf metadata, so
    /// no column is read, no expression bound, and a pending filter stays
    /// pending beside the narrowed selection. The runs intersect `selection`,
    /// which stays a range wherever the admitted rows are one run of it.
    ///
    /// `None` declines to the stream: the file is not sorted by `s`, a chunk
    /// has no probe, or the set is too large to look up code by code (see
    /// [`set_is_located`]).
    #[cfg(feature = "file-io")]
    async fn keep_located(
        file: &NativeStoreFile,
        selection: &RowSelection,
        keep: &Keep,
        row_count: usize,
    ) -> Result<Option<RowSelection>> {
        Ok(match keep {
            Keep::Range(lo, hi) => subject_runs::locate_subject_code_range(file, *lo..*hi)
                .await?
                .map(|run| selection.clone().intersect_range(run)),
            Keep::Set(codes) if set_is_located(codes.len(), selection.len(row_count)) => {
                let Some(chunks) = subject_runs::sorted_subject_chunks(file) else {
                    return Ok(None);
                };
                SortedColumn::File { chunks, file }
                    .runs(0..row_count as u64, keep)
                    .await?
                    .map(|runs| selection.clone().intersect_runs(&runs))
            }
            Keep::Set(_) => None,
        })
    }
}

/// The selected rows one code of a subject set keep is worth when choosing
/// between looking the set up and streaming the column: a lookup costs two
/// binary searches over the mapped chunk metadata per code, whatever the
/// selection, the stream a little per selected row plus a fixed scan, and the
/// two meet near this many rows per code.
#[cfg(feature = "file-io")]
const LOCATED_SET_ROWS_PER_CODE: usize = 16;

/// Whether a set of `codes` codes on the subject column is looked up code by
/// code over a selection of `rows` rows rather than streamed: while it has at
/// most one code per [`LOCATED_SET_ROWS_PER_CODE`] rows, rounded up, so at
/// least one code over any non-empty selection.
#[cfg(feature = "file-io")]
fn set_is_located(codes: usize, rows: usize) -> bool {
    codes <= rows.div_ceil(LOCATED_SET_ROWS_PER_CODE)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A set is looked up while it has at most one code per sixteen rows of
    /// the selection, rounded up.
    #[test]
    fn located_sets_are_bounded_by_the_selection() {
        assert!(set_is_located(1, 1));
        assert!(set_is_located(1, 16));
        assert!(!set_is_located(2, 16));
        assert!(set_is_located(2, 17));
        assert!(set_is_located(500_000, 8_000_000));
        assert!(!set_is_located(500_001, 8_000_000));
        assert!(!set_is_located(1, 0));
    }
}
