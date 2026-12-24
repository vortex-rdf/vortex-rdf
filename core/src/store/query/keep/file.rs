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
    /// of the sorted file that its column orders, every earlier column known
    /// constant ([`known_sorted_run`](Self::known_sorted_run),
    /// [`keep_sorted_run_file`](Self::keep_sorted_run_file)), the pending
    /// filter left pending, or read point by point at a small selection
    /// ([`keep_by_points`](Self::keep_by_points)), the filter consumed, or
    /// else a keep on `p` or `o` listed from that slot's own index
    /// ([`listed_keep`](Self::listed_keep)), or searched inside a run whose
    /// earlier columns its ends show constant
    /// ([`read_sorted_run`](Self::read_sorted_run)), the filter left
    /// pending; the empty view for a selection of no row. `None` where only
    /// a pass answers it ([`passed_file`](Self::passed_file)).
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
        let known = Self::known_sorted_run(base, &selection, column, row_count);
        if let Some(window) = known.clone()
            && let Some(narrowed) =
                Self::keep_sorted_run_file(file, &selection, window, column, keep).await?
        {
            debug::step!(
                t,
                "[keep] {:?} narrowed by binary search inside a known sorted run",
                column
            );
            return Ok(Some(self.file_searched(base, narrowed, row_count)));
        }
        let selected = selection.len(row_count);
        let Some(ids) =
            Self::keep_by_points(file, filter, &selection, column, keep, selected).await?
        else {
            let listed = self.listed_keep(column, keep, &selection, row_count);
            if let Some(listed) = listed.await? {
                debug::step!(t, "[keep] {:?} listed from its own index", column);
                let filter = FileFilter::pending(filter.cloned());
                return Ok(Some(self.file_kept(base, filter, listed, row_count)));
            }
            // Nothing short of a pass is left: the run's ends tell an
            // earlier column the view does not know constant.
            if known.is_none()
                && let Some(window) =
                    Self::read_sorted_run(base, &selection, column, row_count).await?
                && let Some(narrowed) =
                    Self::keep_sorted_run_file(file, &selection, window, column, keep).await?
            {
                debug::step!(
                    t,
                    "[keep] {:?} narrowed by binary search inside a sorted run its ends show",
                    column
                );
                return Ok(Some(self.file_searched(base, narrowed, row_count)));
            }
            return Ok(None);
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

    /// This file view, `base` its base, narrowed to `narrowed`, the rows a
    /// search inside its sorted run found
    /// ([`keep_sorted_run_file`](Self::keep_sorted_run_file)), the pending
    /// filter left pending over them.
    #[cfg(feature = "file-io")]
    fn file_searched(&self, base: &FileBase, narrowed: RowSelection, row_count: usize) -> Self {
        observe!(SortedRunKeep);
        let filter = FileFilter::pending(base.filter.over_selection().cloned());
        self.file_kept(base, filter, narrowed, row_count)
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

    /// The keep by binary search inside `window`, the selection's run of a
    /// file sorted by `(s, p, o, g)` that `column` orders
    /// ([`known_sorted_run`](Self::known_sorted_run),
    /// [`read_sorted_run`](Self::read_sorted_run)), as in memory
    /// ([`SortedColumn::runs`]): when its searches cost less than reading
    /// the run's rows point by point or passing them
    /// ([`Question::FileSearch`]), each a bounded search through the
    /// column's chunk probes, which fetch only the leaves the searches
    /// touch. The runs are intersected with the selection; no other column
    /// is read, and a pending filter stays pending beside them.
    ///
    /// `None` declines to the next way the file keeps the view: a set too
    /// large to search code by code, or a column whose chunks have no
    /// probe.
    #[cfg(feature = "file-io")]
    async fn keep_sorted_run_file(
        file: &NativeStoreFile,
        selection: &RowSelection,
        window: Range<u64>,
        column: QuadColumn,
        keep: &Keep,
    ) -> Result<Option<RowSelection>> {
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

    /// The selection's run when
    /// [`keep_sorted_run_file`](Self::keep_sorted_run_file) may search it for
    /// a keep on `column`: a non-empty run of a file sorted by `(s, p, o,
    /// g)`, the column not `s` ([`keep_located`](Self::keep_located)'s).
    /// Whether `column` orders it is for
    /// [`known_sorted_run`](Self::known_sorted_run) and
    /// [`read_sorted_run`](Self::read_sorted_run) to tell.
    #[cfg(feature = "file-io")]
    fn sorted_run_file(
        file: &NativeStoreFile,
        selection: &RowSelection,
        column: QuadColumn,
        row_count: usize,
    ) -> Option<Range<u64>> {
        if column == QuadColumn::S || !file.quads_sorted() {
            return None;
        }
        match selection.as_rows(row_count) {
            SelectedRows::Run(run) if !run.is_empty() => Some(run.start as u64..run.end as u64),
            _ => None,
        }
    }

    /// The run of [`sorted_run_file`](Self::sorted_run_file) when every
    /// column before `column` is known constant over it with no read: it
    /// lies inside the rows a match located for a bound subject and the
    /// roles behind it ([`ConstantRun`](crate::store::ConstantRun)), or it
    /// is every row and the footer's bounds hold one value a column. The
    /// keep searches such a run before any other way.
    #[cfg(feature = "file-io")]
    fn known_sorted_run(
        base: &FileBase,
        selection: &RowSelection,
        column: QuadColumn,
        row_count: usize,
    ) -> Option<Range<u64>> {
        let file = &base.file;
        let run = Self::sorted_run_file(file, selection, column, row_count)?;
        if let Some(known) = &base.constant_run
            && known.orders(&run, column)
        {
            return Some(run);
        }
        let every_row = run == (0..row_count as u64);
        let constant = |earlier: &QuadColumn| {
            file.column_bounds(*earlier)
                .is_some_and(|(min, max)| min == max)
        };
        (every_row && QuadColumn::ALL[..column.index()].iter().all(constant)).then_some(run)
    }

    /// The run of [`sorted_run_file`](Self::sorted_run_file) when every
    /// column before `column` holds one value over it, each the view does
    /// not know constant ([`known_sorted_run`](Self::known_sorted_run)) read
    /// at the run's first and last rows through its chunk probes; over a run
    /// of every row the footer's bounds answer, one value from the smallest
    /// to the largest or more, with no leaf fetched. Asked once the point
    /// reads and the listing decline: two reads a column cost less than the
    /// pass the search may spare, where before them a run that declines
    /// would pay them for nothing. `None` for an earlier column that varies
    /// or whose chunks have no probe.
    #[cfg(feature = "file-io")]
    async fn read_sorted_run(
        base: &FileBase,
        selection: &RowSelection,
        column: QuadColumn,
        row_count: usize,
    ) -> Result<Option<Range<u64>>> {
        let file = &base.file;
        let Some(run) = Self::sorted_run_file(file, selection, column, row_count) else {
            return Ok(None);
        };
        let known = base
            .constant_run
            .as_ref()
            .filter(|known| known.rows.start <= run.start && run.end <= known.rows.end)
            .map_or(0, |known| known.columns.min(column.index()));
        let every_row = run == (0..row_count as u64);
        let source = file.segment_source();
        for earlier in &QuadColumn::ALL[known..column.index()] {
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
