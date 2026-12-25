//! Lazy row ids: the exact base row ids of an index resolution, run by the
//! first consumer that needs them ([`LazyRowIds`]); the in-memory run a
//! served view's plan reads beside them ([`ComponentRun`]); and the run that
//! keeps only its bound graph's rows, checked inside its component
//! ([`CheckedRun`]). The in-memory runs, with the rows a narrowing left of
//! one ([`NarrowedRun`]), are in [`memory`]; a file's ids, an index child's
//! deferred scan or located runs of its rid column, are in `file`.

#[cfg(feature = "file-io")]
mod file;
mod memory;

pub(crate) use memory::{CheckedRun, ComponentRun, NarrowedRun};

use std::sync::{Arc, OnceLock};

use vortex_buffer::Buffer;

use super::get_or_try_init;
use super::row_ids::{self, run_order_row_ids, sorted_row_ids};
use crate::error::Result;
use crate::observe::observe;
use crate::store::schema::RowId;
use crate::store::view::selection::window_rows;

/// The exact base row ids of an index resolution whose consumer may not need
/// them (a served one, or a located run that is only counted or windowed):
/// the *recipe*, run by the first consumer that needs the selection, its
/// result in a cell shared by every clone of the view that carries it (a
/// narrowed view's excepted: [`Unsorted`](Self::Unsorted)). A serve plan
/// reads without the ids, which on file cost a whole extra scan of the index
/// child, and a located run's width counts without them.
///
/// Two consumers racing on first need may both run the recipe; the source is
/// immutable, so they compute the same ids, whichever stores first wins and
/// both return the stored buffer. No lock is held across the computation.
#[derive(Clone)]
pub(crate) enum LazyRowIds {
    /// In-memory: a component's matched run ([`ComponentRun`]), decoded and
    /// sorted on demand, shared with every clone and, for a served view, its
    /// serve plan.
    Component(Arc<ComponentRun>),
    /// In-memory: a component's matched run that keeps only its bound
    /// graph's rows, checked inside the component ([`CheckedRun`]), its
    /// count and ids found on demand and shared with every clone.
    Checked(Arc<CheckedRun>),
    /// In-memory: the rows a narrowing of a served view (a window, keep,
    /// partition or graph check) left of its component's matched run, as
    /// runs of the component ([`NarrowedRun`]): counted up front, their ids
    /// read at those rows alone on first need and shared with every clone.
    Narrowed(Arc<NarrowedRun>),
    /// A narrowed served view's ids, in any order (its index's), which count
    /// as they are; sorted into base order only on first need, into
    /// `sorted`: a cache each clone made before that copies rather than
    /// shares, as base-order consumers of a narrowed view are rare, so a
    /// narrowing allocates none.
    Unsorted {
        ids: Buffer<RowId>,
        sorted: OnceLock<Buffer<RowId>>,
    },
    /// File-backed: an index child's ids, read on first need and kept for
    /// every clone ([`FileRowIds`](file::FileRowIds): the child's deferred
    /// scan, or one or more located runs of its rid column).
    #[cfg(feature = "file-io")]
    File(file::FileRowIds),
}

impl LazyRowIds {
    /// Whether the ids have been read into base order, by this or any clone:
    /// reading them again reads nothing.
    pub(crate) fn is_read(&self) -> bool {
        self.sorted_cell().get().is_some()
    }

    /// Test-only hook: whether the ids have been computed, so a test can pin
    /// a read answered without them.
    #[cfg(test)]
    pub(crate) fn debug_materialized(&self) -> bool {
        self.is_read()
    }

    /// Where the ids sorted into base order are kept.
    fn sorted_cell(&self) -> &OnceLock<Buffer<RowId>> {
        match self {
            LazyRowIds::Component(run) => &run.sorted,
            LazyRowIds::Checked(run) => &run.sorted,
            LazyRowIds::Narrowed(run) => &run.sorted,
            LazyRowIds::Unsorted { sorted, .. } => sorted,
            #[cfg(feature = "file-io")]
            LazyRowIds::File(ids) => ids.sorted_cell(),
        }
    }

    /// Lazy ids of a narrowed served view: its rows' `ids` in any order,
    /// sorted into base order on first need.
    pub(crate) fn from_unsorted_ids(ids: Buffer<RowId>) -> Self {
        LazyRowIds::Unsorted {
            ids,
            sorted: OnceLock::new(),
        }
    }

    /// The ids of rows `offset..offset + limit` of a run whose rids ascend,
    /// in base row order, read from the window's own rows and no others: an
    /// in-memory run's cut out of its rid column before they are decoded, a
    /// located file run's, or the runs a bound graph narrowed one to, read
    /// from those rows of its child. A reference child's rows are ordered by
    /// `(val, rid)` (the order this crate's writers emit, docs/file-format.md
    /// §6), so within one value the rids ascend: row `k` of the run holds the
    /// run's `k`-th smallest rid, and a window of the run's rows is the same
    /// window of its ids in base order. A deep page costs its limit, and an
    /// empty window (no limit, or an offset at or past the run's end) reads
    /// nothing. `None` for any other source.
    pub(crate) async fn window(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<Buffer<RowId>>> {
        let ids = match self {
            // The window's rids ascend: their decode is in base order.
            LazyRowIds::Component(run) if run.ascending => {
                match window_rows(offset, limit, run.rids.len() as u64) {
                    Some(rows) => {
                        run_order_row_ids(run.rids.slice(rows.start as usize..rows.end as usize)?)?
                    }
                    None => Buffer::empty(),
                }
            }
            // A checked run skips the zones before the window by their
            // counts and reads the rest in growing runs until it fills.
            LazyRowIds::Checked(run) if run.ascending => run.window(offset, limit)?,
            #[cfg(feature = "file-io")]
            LazyRowIds::File(ids) => return ids.window(offset, limit).await,
            _ => return Ok(None),
        };
        Ok(Some(ids))
    }

    /// `min(rows, limit)` exactly, for a run checked against its graph: its
    /// zones counted only until `limit` matches are, unless its count is
    /// known ([`CheckedRun::count_capped`]). `None` for any other ids, whose
    /// capped count is their count ([`count`](Self::count)).
    pub(crate) fn count_capped(&self, limit: usize) -> Result<Option<usize>> {
        match self {
            LazyRowIds::Checked(run) => run.count_capped(limit).map(Some),
            _ => Ok(None),
        }
    }

    /// How many rows the ids cover, counted without I/O: what
    /// [`len_if_known`](Self::len_if_known) knows, and a run checked against
    /// its graph's matches, counted zone by zone and kept
    /// ([`CheckedRun::count`]). `None` for an unlocated file child scan's
    /// ids not read yet.
    pub(crate) fn count(&self) -> Result<Option<usize>> {
        match self {
            LazyRowIds::Checked(run) => run.count().map(Some),
            _ => Ok(self.len_if_known()),
        }
    }

    /// A narrowed in-memory served view's ids in the index's order (a
    /// window's, keep's, partition's or chained match's): what a read in
    /// the index's order gathers at, with no run decoded; read at its rows
    /// on the first call where a narrowing left them unread. `None` for any
    /// other source.
    pub(crate) fn index_order_ids(&self) -> Result<Option<Buffer<RowId>>> {
        Ok(match self {
            LazyRowIds::Unsorted { ids, .. } => Some(ids.clone()),
            LazyRowIds::Narrowed(run) => Some(run.run_order()?),
            _ => None,
        })
    }

    /// How many rows the ids cover, when known without reading or counting
    /// anything: an in-memory run knows its width up front (so a count on a
    /// served match never decodes), and so does a located file run, whether
    /// its ids come from the run itself or from the child scan it bounds; a
    /// run checked against its graph once its matches are counted or found
    /// ([`count`](Self::count) counts them), and an unlocated child scan
    /// once its ids are read.
    pub(crate) fn len_if_known(&self) -> Option<usize> {
        match self {
            LazyRowIds::Component(run) => Some(run.rids.len()),
            LazyRowIds::Checked(run) => run.known_len(),
            LazyRowIds::Narrowed(run) => Some(run.len),
            LazyRowIds::Unsorted { ids, .. } => Some(ids.len()),
            #[cfg(feature = "file-io")]
            LazyRowIds::File(ids) => ids.len_if_known(),
        }
    }

    /// How many rows finding the ids reads, known without reading or
    /// counting anything: a run checked against its graph reads its whole
    /// run, which its matches are a part of; any other ids read as many rows
    /// as they hold ([`len_if_known`](Self::len_if_known)). What a consumer
    /// that answers without the ids weighs itself against.
    pub(crate) fn width_if_known(&self) -> Option<usize> {
        match self {
            LazyRowIds::Checked(run) => Some(run.rids.len()),
            _ => self.len_if_known(),
        }
    }

    /// The ids, computed and cached on the first call; the synchronous form,
    /// for in-memory sources (a file child's ids take I/O, and every consumer
    /// of a file view's selection is async: see `materialized_async`, built
    /// with the `file-io` feature). A file child's ids
    /// that `materialized_async` has already read come from the cache, which
    /// is how the file match folds them; unread ones never reach here.
    pub(crate) fn materialized(&self) -> Result<Buffer<RowId>> {
        get_or_try_init(self.sorted_cell(), || {
            let ids = match self {
                // A run whose rids ascend is in base order as it decodes:
                // its one decode serves both orders, neither copied nor
                // sorted.
                LazyRowIds::Component(run) if run.ascending => {
                    let ids = run.run_order()?;
                    debug_assert!(ids.is_sorted(), "an ascending run's rids ascend");
                    ids
                }
                // A run already decoded in its component's order sorts a copy
                // of that, rather than decoding the rids again.
                LazyRowIds::Component(run) => match run.run_order.get() {
                    Some(run_order) => row_ids::sorted_copy(run_order)?,
                    None => sorted_row_ids(run.rids.clone())?,
                },
                // A checked run's matching ids are kept as they are where
                // they ascend.
                LazyRowIds::Checked(run) => {
                    let ids = run.run_order()?;
                    match run.ascending || ids.is_sorted() {
                        true => ids,
                        false => row_ids::sorted_copy(&ids)?,
                    }
                }
                LazyRowIds::Narrowed(run) => row_ids::sorted_copy(&run.run_order()?)?,
                LazyRowIds::Unsorted { ids, .. } => row_ids::sorted_copy(ids)?,
                #[cfg(feature = "file-io")]
                LazyRowIds::File(_) => {
                    unreachable!(
                        "an in-memory view only ever carries a component's pending ids, and \
                         the file match reads a file run's ids before it folds them"
                    )
                }
            };
            observe!(IdsSorted(ids.len()));
            Ok(ids)
        })
    }
}
