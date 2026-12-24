//! The file backend of [`keep`](VortexRdfStore::keep): on a file sorted by
//! subject a keep on `s` is located as runs in the mapped leaf metadata, and
//! a keep on the column that orders a run of the sorted file is searched
//! inside the run through the column's chunk probes, so no other column is
//! read and a pending filter stays pending; a small selection is read point
//! by point; any other keep, and any those decline, is one pass over the
//! view's splits: the pending filter, then the column read at the rows it
//! left and tested.

use std::ops::Range;

use super::zones::keep_zone_set;
use super::{Keep, SortedColumn};
use crate::debug;
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::StoreTable;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::query::planner::{Question, decide};
use crate::store::scan::file_keeps::KeptColumn;
use crate::store::scan::residual::asks_statistics;
use crate::store::scan::{file_keeps, file_reads, subject_runs};
use crate::store::schema::QuadColumn;
use crate::store::view::selection::{RowSelection, SelectedRows, ViewSelection};
use crate::store::{FileBase, FileFilter, VortexRdfStore};

impl VortexRdfStore {
    /// The file backend of [`keep`](Self::keep). On a file sorted by subject a
    /// keep on `s` is first located (see [`keep_located`](Self::keep_located)):
    /// the rows it admits are runs of the sorted column, found in the mapped
    /// leaf metadata, so the selection narrows to them and a pending filter
    /// stays pending. A keep on the column that orders a run of a file sorted
    /// by `(s, p, o, g)` is searched inside the run
    /// ([`keep_sorted_run_file`](Self::keep_sorted_run_file)), the filter
    /// pending too. A small selection is read point by point
    /// ([`keep_by_points`](Self::keep_by_points)). Every other keep, and any
    /// those decline, is one pass over the splits the view's rows touch
    /// ([`passed_file`](Self::passed_file)): deferred row ids materialize,
    /// then each split evaluates the pending filter, reads the column at the
    /// rows it left and tests them (a range by Vortex's `between` kernel over
    /// the chunk, a set against the decoded codes), and the survivors are the
    /// narrowed selection, the filter consumed. A keep never becomes a filter
    /// expression: its code list is per query, and every distinct expression
    /// would pin new entries in vortex's identity-keyed reader caches; the
    /// test runs on the values read.
    #[cfg(feature = "file-io")]
    pub(super) async fn keep_file(
        &self,
        base: &FileBase,
        column: QuadColumn,
        keep: &Keep,
    ) -> Result<Self> {
        match self.keep_without_pass_file(base, column, keep).await? {
            Some(kept) => Ok(kept),
            None => self.passed_file(base, &[(column, keep)], usize::MAX).await,
        }
    }

    /// The keep of this file view, `base` its base, where no pass over its
    /// splits answers it: located on a file sorted by subject (a keep on
    /// `s`, [`keep_located`](Self::keep_located)) or searched inside a run
    /// of the sorted file that its column orders
    /// ([`keep_sorted_run_file`](Self::keep_sorted_run_file)), the pending
    /// filter left pending, or read point by point at a small selection
    /// ([`keep_by_points`](Self::keep_by_points)), the filter consumed, or
    /// else a keep on `p` or `o` listed from that slot's own index
    /// ([`listed_keep`](Self::listed_keep)), the filter left pending; the
    /// empty view for a selection of no row. `None` where only a pass
    /// answers it ([`passed_file`](Self::passed_file)).
    #[cfg(feature = "file-io")]
    pub(super) async fn keep_without_pass_file(
        &self,
        base: &FileBase,
        column: QuadColumn,
        keep: &Keep,
    ) -> Result<Option<Self>> {
        let t = debug::timer();
        let file = &base.file;
        let filter = base.filter.over_selection();
        let row_count = file.row_count() as usize;
        let selection = self.quads.selection.materialized_async().await?;
        if selection.is_empty(row_count) {
            return Ok(Some(self.empty_view()));
        }
        if matches!(column, QuadColumn::S)
            && let Some(narrowed) = Self::keep_located(file, &selection, keep, row_count).await?
        {
            debug::step!(
                t,
                "[keep] {:?} located as runs of the sorted column",
                column
            );
            let filter = FileFilter::pending(filter.cloned());
            return Ok(Some(self.file_kept(base, filter, narrowed, row_count)));
        }
        if let Some(narrowed) =
            Self::keep_sorted_run_file(file, &selection, column, keep, row_count).await?
        {
            observe!(SortedRunKeep);
            debug::step!(
                t,
                "[keep] {:?} narrowed by binary search inside a sorted run",
                column
            );
            let filter = FileFilter::pending(filter.cloned());
            return Ok(Some(self.file_kept(base, filter, narrowed, row_count)));
        }
        let selected = selection.len(row_count);
        let Some(ids) =
            Self::keep_by_points(file, filter, &selection, column, keep, selected).await?
        else {
            let listed = self.listed_keep(column, keep, &selection, row_count);
            let Some(listed) = listed.await? else {
                return Ok(None);
            };
            debug::step!(t, "[keep] {:?} listed from its own index", column);
            let filter = FileFilter::pending(filter.cloned());
            return Ok(Some(self.file_kept(base, filter, listed, row_count)));
        };
        debug::step!(
            t,
            "[keep] {:?} read point by point at {} file rows",
            column,
            selected
        );
        let narrowed = selection.narrow_to_ids(ids, selected);
        Ok(Some(self.file_kept(
            base,
            FileFilter::None,
            narrowed,
            row_count,
        )))
    }

    /// The rows of this file view, `base` its base, that every keep of
    /// `passes` admits, by one pass over the splits its rows touch
    /// ([`kept_file_rows`](file_keeps::kept_file_rows)), the pending filter
    /// evaluated on the way and consumed: the first `reach` of them in file
    /// order, the pass stopping at the split that brings them, or every one
    /// for `usize::MAX`. Each keep's column reads no row of a zone its zone
    /// checks settle ([`keep_zone_set`]).
    #[cfg(feature = "file-io")]
    pub(super) async fn passed_file(
        &self,
        base: &FileBase,
        passes: &[(QuadColumn, &Keep)],
        reach: usize,
    ) -> Result<Self> {
        let t = debug::timer();
        let file = &base.file;
        let filter = base.filter.over_selection();
        let row_count = file.row_count() as usize;
        let selection = self.quads.selection.materialized_async().await?;
        if selection.is_empty(row_count) {
            return Ok(self.empty_view());
        }
        let selected = selection.len(row_count);
        let mut tests = Vec::with_capacity(passes.len());
        for (column, keep) in passes {
            // A pass too short for zones to narrow reads no zone map.
            let zones = match asks_statistics(selected) {
                true => {
                    file.zone_maps()
                        .get(StoreTable::Quads, column.index())
                        .await?
                }
                false => None,
            };
            tests.push(KeptColumn {
                column: column.name(),
                test: keep.chunk_test(selected),
                zones: keep_zone_set(zones, keep, selected),
            });
        }
        let ids = file_keeps::kept_file_rows(file, filter, &selection, &tests, reach).await?;
        debug::step!(
            t,
            "[keep] {:?} tested in one pass over {} file rows",
            passes.iter().map(|(column, _)| column).collect::<Vec<_>>(),
            selected
        );
        let narrowed = selection.narrow_to_ids(ids, selected);
        Ok(self.file_kept(base, FileFilter::None, narrowed, row_count))
    }

    /// The view of `base`'s rows `narrowed` (of its `row_count`) under
    /// `filter`, exact and unserved: the empty view where none is left.
    #[cfg(feature = "file-io")]
    fn file_kept(
        &self,
        base: &FileBase,
        filter: FileFilter,
        narrowed: RowSelection,
        row_count: usize,
    ) -> Self {
        if narrowed.is_empty(row_count) {
            return self.empty_view();
        }
        self.derived(
            self.quads
                .file_with(base, filter, ViewSelection::Exact(narrowed), None),
        )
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
        if !decide(Question::FilePoints { selected }).is_lookup() {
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
    /// [`Question::FileLocate`]).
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
            Keep::Set(codes)
                if decide(Question::FileLocate {
                    codes: codes.len(),
                    rows: selection.len(row_count),
                })
                .is_lookup() =>
            {
                let Some(chunks) = subject_runs::sorted_subject_chunks(file) else {
                    return Ok(None);
                };
                SortedColumn::File { chunks, file }
                    .runs(0..row_count as u64, keep, usize::MAX)
                    .await?
                    .map(|runs| selection.clone().intersect_runs(&runs))
            }
            Keep::Set(_) => None,
        })
    }

    /// The keep by binary search inside a run of a file sorted by `(s, p,
    /// o, g)`, as in memory ([`SortedColumn::runs`]): when the selection is
    /// a run that `column` orders
    /// ([`sorted_run_window_file`](Self::sorted_run_window_file)) and its
    /// searches cost less than reading the run's rows point by point or
    /// passing them ([`Question::FileSearch`]), each a bounded search
    /// through the column's chunk probes, which fetch only the leaves the
    /// searches touch. The runs are intersected with the selection; no
    /// other column is read, and a pending filter stays pending beside them.
    ///
    /// `None` declines to the next way the file keeps the view: any other
    /// selection, a set too large to search code by code, or a column
    /// whose chunks have no probe.
    #[cfg(feature = "file-io")]
    async fn keep_sorted_run_file(
        file: &NativeStoreFile,
        selection: &RowSelection,
        column: QuadColumn,
        keep: &Keep,
        row_count: usize,
    ) -> Result<Option<RowSelection>> {
        let Some(window) = Self::sorted_run_window_file(file, selection, column, row_count).await?
        else {
            return Ok(None);
        };
        let search = Question::FileSearch {
            codes: match keep {
                Keep::Set(codes) => Some(codes.len()),
                Keep::Range(..) => None,
            },
            rows: (window.end - window.start) as usize,
        };
        if !decide(search).is_lookup() {
            return Ok(None);
        }
        let Some(chunks) = file.column_chunks(column.name()) else {
            return Ok(None);
        };
        let runs = SortedColumn::File { chunks, file }
            .runs(window, keep, usize::MAX)
            .await?;
        Ok(runs.map(|runs| selection.clone().intersect_runs(&runs)))
    }

    /// The run [`keep_sorted_run_file`](Self::keep_sorted_run_file)
    /// searches: the selection itself when it is a run of a file sorted by
    /// `(s, p, o, g)` that `column` orders, every earlier column of that
    /// order constant over it, as a subject-bound match leaves. Each earlier
    /// column is read at the run's first and last rows through its chunk
    /// probes, but over a run of every row, which the footer's bounds
    /// answer: one value from the smallest to the largest, or more than
    /// one, with no leaf fetched. `None` for a keep on `s`
    /// ([`keep_located`](Self::keep_located)'s), any other selection, a file
    /// not sorted, or an earlier column whose chunks have no probe.
    #[cfg(feature = "file-io")]
    async fn sorted_run_window_file(
        file: &NativeStoreFile,
        selection: &RowSelection,
        column: QuadColumn,
        row_count: usize,
    ) -> Result<Option<Range<u64>>> {
        if column == QuadColumn::S || !file.quads_sorted() {
            return Ok(None);
        }
        let run = match selection.as_rows(row_count) {
            SelectedRows::Run(run) if !run.is_empty() => run.start as u64..run.end as u64,
            _ => return Ok(None),
        };
        let every_row = run == (0..row_count as u64);
        let source = file.segment_source();
        for earlier in &QuadColumn::ALL[..column.index()] {
            if every_row && let Some((min, max)) = file.column_bounds(*earlier) {
                if min != max {
                    return Ok(None);
                }
                continue;
            }
            let Some(chunks) = file.column_chunks(earlier.name()) else {
                return Ok(None);
            };
            let first = chunks.value_at(run.start, &source, file.session()).await?;
            let last = chunks
                .value_at(run.end - 1, &source, file.session())
                .await?;
            if first.is_none() || first != last {
                return Ok(None);
            }
        }
        Ok(Some(run))
    }
}
