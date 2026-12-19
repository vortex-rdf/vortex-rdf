//! A pass of keeps over a file's splits: the pending filter evaluated split by
//! split, then each kept column read at the rows it left and tested, with no
//! store state.

use std::ops::{BitAnd, BitOr, Range};
use std::sync::Arc;

use futures::{FutureExt as _, StreamExt, future};
use vortex_array::{ArrayRef, ExecutionCtx, MaskFuture, VortexSessionExecute as _};
use vortex_expr::{BoundExpression, get_item, root};
use vortex_layout::LayoutReader;
use vortex_mask::Mask;

use crate::error::Result;
use crate::io::read::{available_parallelism, ramped_splits};
use crate::observe::observe;
#[cfg(test)]
use crate::store::persist::native_file::FileCounter;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::scan::file_exprs::{PushedFilter, QUAD_SCOPE};
use crate::store::scan::file_filter::{
    SplitTask, cut_into_pieces, filter_split_tasks, push_kept_ids, selection_split_ranges,
    split_slices, split_starts,
};
use crate::store::scan::file_scans::{ScanDriver, split_window};
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces};
use crate::store::schema::RowId;
use crate::store::view::selection::RowSelection;
use crate::zone_stats::zone_set::ZoneSet;

/// The rows of `selection` a test admits, chunk by chunk: given one column's
/// values at a split's surviving rows, the mask of those it admits (one bit
/// per value, in order).
pub(crate) type ChunkTest =
    Arc<dyn Fn(ArrayRef, &mut ExecutionCtx) -> Result<Mask> + Send + Sync + 'static>;

/// A column a file pass tests ([`kept_file_rows`]): its name, the test of
/// its values, and the zone checks of the codes the test admits over the
/// quad table's zones, `None` where none is asked.
pub(crate) struct KeptColumn {
    pub(crate) column: &'static str,
    pub(crate) test: ChunkTest,
    pub(crate) zones: Option<ZoneSet>,
}

/// The rows of `selection` (exact) that `filter` keeps, every one of them when
/// there is none, whose value in each column of `tests` passes its test, as
/// ascending row ids: the first `reach` of them, every one for `usize::MAX`.
/// One pass, split by split: each split evaluates the filter
/// ([`evaluate_filter_split`](super::file_filter::evaluate_filter_split): zone
/// pruning, then its conjuncts) over the rows the tests' zone checks leave
/// ([`left_by_zones`]), a split they leave none of not evaluated, then reads
/// each tested column in turn at the rows left so far and tests them, mapping
/// the result back onto the split by rank, so a column is read only where the
/// filter and the tests before it kept rows, and no id list of the filter's own
/// matches is built. A column with zone checks reads no row of a zone they
/// settle ([`kept_in_split`]). The tests run on the values, never as
/// expressions bound into the file's readers. The splits answer in file order,
/// their evaluations spawned onto the runtime's workers from two up, as
/// [`map_filter_splits`](super::file_filter::map_filter_splits) spawns its own,
/// [`split_window`] in flight. Without a reach every split is evaluated. With
/// one, the pass stops at the split that brings the kept rows to `reach`, as
/// the early-exit fold
/// [`fold_filter_splits_ordered`](super::file_filter::fold_filter_splits_ordered)
/// does, evaluated in [`growing_pieces`] where the first piece alone could hold
/// them ([`cut_into_pieces`]); it starts with as many in flight as the workers
/// run at once and doubles them after each split that leaves it short, up to
/// the whole pass's window ([`ramped_splits`]), so it reads little past the
/// split it stops at, and a pass its rows never fill runs as fast as the whole
/// pass. A reach of no row reads nothing.
pub(crate) async fn kept_file_rows(
    file: &NativeStoreFile,
    filter: Option<&PushedFilter>,
    selection: &RowSelection,
    tests: &[KeptColumn],
    reach: usize,
) -> Result<Vec<RowId>> {
    if reach == 0 {
        return Ok(Vec::new());
    }
    let bounded = reach != usize::MAX;
    let (mask_selection, ranges) = selection_split_ranges(file, selection)?;
    let ranges: Vec<Range<u64>> = if bounded && cut_into_pieces(reach) {
        growing_pieces(ranges, FIRST_PIECE_ROWS as u64)
            .map(|(_, piece)| piece)
            .collect()
    } else {
        ranges
    };
    let starts = split_starts(&mask_selection, ranges);
    let tasks = match filter {
        Some(filter) => filter_split_tasks(file, filter, left_by_zones(starts, tests))?,
        None => starts
            .into_iter()
            .map(|start| future::ready(Ok(start)).boxed())
            .collect(),
    };
    let reader = file.layout_reader()?;
    // Each tested column's projection, bound once for every split.
    let projections = tests
        .iter()
        .map(|kept| {
            let projection = file.bound_exprs().bind(
                QUAD_SCOPE,
                &get_item(kept.column, root()),
                reader.dtype(),
            )?;
            Ok((projection, Arc::clone(&kept.test), kept.zones.clone()))
        })
        .collect::<Result<Vec<_>>>()?;
    let projections = Arc::new(projections);
    let tasks: Vec<SplitTask> = tasks
        .into_iter()
        .map(|task| {
            let reader = Arc::clone(&reader);
            let projections = Arc::clone(&projections);
            async move {
                let (mut mask, range) = task.await?;
                let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
                for (projection, test, zones) in projections.iter() {
                    if mask.all_false() {
                        break;
                    }
                    let zones = zones.as_ref();
                    let reader = reader.as_ref();
                    mask = kept_in_split(reader, projection, test, zones, &range, mask, &mut ctx)
                        .await?;
                }
                Ok((mask, range))
            }
            .boxed()
        })
        .collect();
    #[cfg(test)]
    file.note(FileCounter::ColumnStreams, tests.len());
    let spawn = ScanDriver::for_filter_evaluation(tasks.len()) == ScanDriver::Spawned;
    let first = if bounded {
        available_parallelism().max(2)
    } else {
        split_window()
    };
    let mut results = ramped_splits(tasks, spawn, first, split_window());
    let mut ids = Vec::new();
    while let Some(result) = results.next().await {
        let (mask, range) = result?;
        if bounded {
            observe!(SplitConsumed(range.clone()));
        }
        push_kept_ids(&mut ids, &mask, &range);
        if ids.len() >= reach {
            break;
        }
    }
    ids.truncate(reach);
    Ok(ids)
}

/// `starts`, each a split's range beside the rows of it the pass reads,
/// without the rows of the zones a column of `tests` rules out, holding
/// none of the codes its test admits ([`ZoneSet::runs_left`]), and without
/// the ranges left with none: a filter evaluated over them then reads no row
/// a test would drop unread ([`kept_in_split`]).
fn left_by_zones(starts: Vec<(Mask, Range<u64>)>, tests: &[KeptColumn]) -> Vec<(Mask, Range<u64>)> {
    let sets: Vec<&ZoneSet> = tests
        .iter()
        .filter_map(|kept| kept.zones.as_ref())
        .collect();
    if sets.is_empty() {
        return starts;
    }
    starts
        .into_iter()
        .filter_map(|(mask, range)| {
            let Some(left) = ZoneSet::runs_left(sets.iter().copied(), range.clone()) else {
                return Some((mask, range));
            };
            if left.is_empty() {
                return None;
            }
            let left = Mask::from_slices(mask.len(), split_slices(&left, &range));
            let mask = mask.bitand(&left);
            (!mask.all_false()).then_some((mask, range))
        })
        .collect()
}

/// The rows of `mask`, over split `range`, whose value in the column
/// `projection` reads passes `test`. Where `zones` settles a zone of the
/// split, the rows in zones holding none of the admitted codes are dropped
/// and those in zones holding only admitted codes kept, both unread, and
/// the column is read and tested at the rest; else at every row of `mask`.
async fn kept_in_split(
    reader: &dyn LayoutReader,
    projection: &BoundExpression,
    test: &ChunkTest,
    zones: Option<&ZoneSet>,
    range: &Range<u64>,
    mask: Mask,
    ctx: &mut ExecutionCtx,
) -> Result<Mask> {
    let runs = zones.map(|zones| zones.class_runs(range.clone()));
    let (taken, rest) = match runs {
        Some(runs) if !runs.none.is_empty() || !runs.all.is_empty() => {
            let of = |runs: &[Range<u64>]| {
                (&mask).bitand(&Mask::from_slices(mask.len(), split_slices(runs, range)))
            };
            let (taken, rest) = (of(&runs.all), of(&runs.mixed));
            observe!(KeepZones {
                skipped: (mask.true_count() - taken.true_count() - rest.true_count()) as u64,
                taken: taken.true_count() as u64,
                tested: rest.true_count() as u64,
            });
            (Some(taken), rest)
        }
        _ => (None, mask),
    };
    let tested = match rest.all_false() {
        true => rest,
        false => {
            let values = reader
                .projection_evaluation(range, projection, MaskFuture::ready(rest.clone()))?
                .await?;
            rest.intersect_by_rank(&test(values, ctx)?)
        }
    };
    Ok(match taken {
        Some(taken) => tested.bitor(&taken),
        None => tested,
    })
}
