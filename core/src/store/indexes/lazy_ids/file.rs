//! A file's lazy row ids ([`FileRowIds`]): an index child's deferred scan,
//! or one or more located runs of its rid column, read on first need; with
//! the constructors that build them and the awaiting read
//! ([`materialized_async`](LazyRowIds::materialized_async)).

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use vortex_array::scalar::Scalar;
use vortex_buffer::Buffer;

use super::LazyRowIds;
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::rid_reads::{
    read_located_rids, read_located_runs_rids, scan_index_row_ids,
};
use crate::store::persist::native_file::{ChildReader, NativeStoreFile};
use crate::store::schema::RowId;
use crate::store::view::selection::window_rows;

/// A file's ids, the [`LazyRowIds::File`] recipe.
#[derive(Clone)]
pub(crate) enum FileRowIds {
    /// The rid-only pushed-down scan of the index child
    /// ([`scan_index_row_ids`]) the eager path would have run at match time,
    /// its ids kept in `sorted` for every clone. The child binds through its
    /// file's memo under its own name, so the deferred scan binds with the
    /// same identity every plan and eager scan of this component uses (see
    /// `BoundExprMemo`). `located` is the run of child rows the constraints
    /// select, when the resolver located it: exactly the rows the scan keeps,
    /// so its width is the ids' count. It answers
    /// [`len_if_known`](LazyRowIds::len_if_known) and nothing else: a serving
    /// child's rids follow its own sort order, so no window of the run is a
    /// window of its ids.
    IndexChild {
        child: ChildReader,
        constraints: Vec<(&'static str, Scalar)>,
        located: Option<Range<u64>>,
        sorted: Arc<OnceLock<Buffer<RowId>>>,
    },
    /// A located run of an index child's rid column, read on first need
    /// through [`read_located_rids`] and kept in `sorted` for every clone; its
    /// width is known up front, so a count reads none of it. `ascending` when
    /// the run's rids are already in row order, which a window of it reads by
    /// position.
    LocatedRun {
        file: Arc<NativeStoreFile>,
        child: ChildReader,
        range: Range<u64>,
        ascending: bool,
        sorted: Arc<OnceLock<Buffer<RowId>>>,
    },
    /// Two or more runs of an index child's rows, ascending, that a narrowing
    /// of a served view kept or that a reference child's own `g` narrowed a
    /// located run to; their rids read on first need in one pass
    /// ([`read_located_runs_rids`]: the runs' span a piece at a time, or their
    /// rows alone where they are sparse in it), and kept in `sorted` for every
    /// clone; their count is known up front, so a count reads none of them.
    /// `ascending` when the rids are in row order across the runs (the runs of
    /// one value of a reference child), which a window of them reads by
    /// position.
    LocatedRuns {
        file: Arc<NativeStoreFile>,
        child: ChildReader,
        runs: Arc<[Range<u64>]>,
        ascending: bool,
        sorted: Arc<OnceLock<Buffer<RowId>>>,
    },
}

impl FileRowIds {
    /// Where the ids sorted into base order are kept, shared by every clone.
    pub(super) fn sorted_cell(&self) -> &OnceLock<Buffer<RowId>> {
        match self {
            FileRowIds::IndexChild { sorted, .. }
            | FileRowIds::LocatedRun { sorted, .. }
            | FileRowIds::LocatedRuns { sorted, .. } => sorted,
        }
    }

    /// [`LazyRowIds::window`] of a file's ids: a located run's, or the runs
    /// a bound graph narrowed one to, read from those rows of its child,
    /// where their rids ascend. `None` for any other file ids.
    pub(super) async fn window(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<Buffer<RowId>>> {
        let ids = match self {
            FileRowIds::LocatedRun {
                file,
                child,
                range,
                ascending: true,
                ..
            } => match window_rows(offset, limit, range.end - range.start) {
                Some(rows) => {
                    let rows = range.start + rows.start..range.start + rows.end;
                    read_located_rids(file, child, rows, true).await?
                }
                None => Buffer::empty(),
            },
            // Runs whose rids ascend across them, as one run's do: the
            // window's rows are taken from the runs one after another.
            FileRowIds::LocatedRuns {
                file,
                child,
                runs,
                ascending: true,
                ..
            } => {
                let width = runs.iter().map(|run| run.end - run.start).sum();
                match window_rows(offset, limit, width) {
                    Some(rows) => {
                        let runs = runs_window(runs, rows);
                        read_located_runs_rids(file, child, &runs, true).await?
                    }
                    None => Buffer::empty(),
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(ids))
    }

    /// The ids, read on the first call and kept for every clone: the child
    /// scan's, or the located runs' rids.
    async fn read(&self) -> Result<Buffer<RowId>> {
        if let Some(ids) = self.sorted_cell().get() {
            return Ok(ids.clone());
        }
        let ids = match self {
            FileRowIds::IndexChild {
                child, constraints, ..
            } => scan_index_row_ids(child, constraints).await?,
            FileRowIds::LocatedRun {
                file,
                child,
                range,
                ascending,
                ..
            } => read_located_rids(file, child, range.clone(), *ascending).await?,
            FileRowIds::LocatedRuns {
                file,
                child,
                runs,
                ascending,
                ..
            } => read_located_runs_rids(file, child, runs, *ascending).await?,
        };
        observe!(IdsSorted(ids.len()));
        Ok(self.sorted_cell().get_or_init(|| ids).clone())
    }

    /// [`LazyRowIds::len_if_known`] of a file's ids: the located rows'
    /// count, whether the ids come from those rows themselves or from the
    /// child scan a run bounds, and an unlocated child scan's once its ids
    /// are read. `None` for an unlocated child scan not read yet.
    pub(super) fn len_if_known(&self) -> Option<usize> {
        match self {
            FileRowIds::IndexChild {
                located, sorted, ..
            } => sorted
                .get()
                .map(Buffer::len)
                .or_else(|| located.as_ref().map(|run| (run.end - run.start) as usize)),
            FileRowIds::LocatedRun { range, .. } => Some((range.end - range.start) as usize),
            FileRowIds::LocatedRuns { runs, .. } => {
                Some(runs.iter().map(|run| (run.end - run.start) as usize).sum())
            }
        }
    }
}

impl LazyRowIds {
    /// Lazy ids scanned from a file's index child on first need, counted by
    /// `located`, the constraints' run of child rows when the resolver
    /// located it.
    pub(crate) fn from_index_child_scan(
        child: ChildReader,
        constraints: Vec<(&'static str, Scalar)>,
        located: Option<Range<u64>>,
    ) -> Self {
        LazyRowIds::File(FileRowIds::IndexChild {
            child,
            constraints,
            located,
            sorted: Arc::default(),
        })
    }

    /// Lazy ids over the located run `range` of a file index `child`;
    /// `ascending` when the run's rids are already in row order, as a
    /// [`window`](Self::window) of them requires (a reference child's within
    /// one value; a copy child's follow its own sort order, never taken to
    /// ascend).
    pub(crate) fn from_located_run(
        file: Arc<NativeStoreFile>,
        child: ChildReader,
        range: Range<u64>,
        ascending: bool,
    ) -> Self {
        LazyRowIds::File(FileRowIds::LocatedRun {
            file,
            child,
            range,
            ascending,
            sorted: Arc::default(),
        })
    }

    /// Lazy ids over `runs` (two or more, ascending) of a file index
    /// `child`, read on first need; `ascending` when their rids are in row
    /// order across the runs, as a [`window`](Self::window) of them
    /// requires.
    pub(crate) fn from_located_runs(
        file: Arc<NativeStoreFile>,
        child: ChildReader,
        runs: &[Range<u64>],
        ascending: bool,
    ) -> Self {
        LazyRowIds::File(FileRowIds::LocatedRuns {
            file,
            child,
            runs: runs.into(),
            ascending,
            sorted: Arc::default(),
        })
    }

    /// The ids, computed and cached on the first call; the awaiting form,
    /// which also runs a file child's deferred read
    /// ([`FileRowIds::read`]); any other ids are
    /// [`materialized`](Self::materialized).
    pub(crate) async fn materialized_async(&self) -> Result<Buffer<RowId>> {
        match self {
            LazyRowIds::File(ids) => ids.read().await,
            _ => self.materialized(),
        }
    }
}

/// The child rows at positions `rows` (not empty, within the runs' rows) of
/// `runs` taken one after another: the runs a window of them reads.
fn runs_window(runs: &[Range<u64>], rows: Range<u64>) -> Vec<Range<u64>> {
    let mut window = Vec::new();
    let mut at = 0;
    for run in runs {
        let next = at + (run.end - run.start);
        let (from, to) = (rows.start.max(at), rows.end.min(next));
        if from < to {
            window.push(run.start + (from - at)..run.start + (to - at));
        }
        if next >= rows.end {
            break;
        }
        at = next;
    }
    window
}

#[cfg(test)]
mod tests {
    use super::runs_window;

    /// A window of runs taken one after another maps its positions to the
    /// runs' rows: within one run, across a run's end into the next, over a
    /// run of no rows, exactly one run, and every run. Catches a window
    /// shifted by a run's start, cut short at a run's end, or carried past
    /// its own end.
    #[test]
    #[allow(
        clippy::single_range_in_vec_init,
        reason = "a window is a list of runs, and a window inside one run holds just one"
    )]
    fn a_window_of_runs_takes_their_rows_one_after_another() {
        let runs = [10..15, 20..22, 22..22, 30..40];
        let cases = [
            (0..1, vec![10..11]),
            (1..4, vec![11..14]),
            (3..6, vec![13..15, 20..21]),
            (5..7, vec![20..22]),
            (6..9, vec![21..22, 30..32]),
            (16..17, vec![39..40]),
            (0..17, vec![10..15, 20..22, 30..40]),
        ];
        for (rows, want) in cases {
            assert_eq!(runs_window(&runs, rows.clone()), want, "rows {rows:?}");
        }
    }
}
