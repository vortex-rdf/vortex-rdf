//! A pass of keeps over a file's splits: the pending filter evaluated split by
//! split, then each kept column read at the rows it left and tested, with no
//! store state.

use std::ops::{BitAnd, BitOr, Range};
use std::sync::Arc;

use futures::{FutureExt as _, StreamExt};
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
    SplitFilter, SplitTask, cut_into_pieces, push_kept_ids, selection_split_ranges, split_slices,
    split_starts,
};
use crate::store::scan::file_scans::{ScanDriver, split_window};
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces};
use crate::store::schema::RowId;
use crate::store::view::selection::RowSelection;
use crate::zone_stats::zone_set::{ClassRuns, ZoneSet};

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
/// One pass, split by split: each split classes its zones by each tested
/// column's zone checks, then evaluates the filter
/// ([`SplitFilter::evaluate`]: zone pruning, then its conjuncts) over the
/// rows of the zones none of them rules out ([`without_runs`]), a split
/// they leave none of not evaluated, then reads each tested column in turn
/// at the rows left so far and tests them, mapping the result back onto the
/// split by rank, so a column is read only where the filter and the tests
/// before it kept rows, and no id list of the filter's own matches is
/// built. A column with zone checks reads no row of a zone they settle
/// ([`kept_in_split`]). A split's zones are classed only as the driver
/// takes the split, so a pass that stops early classes none past the
/// splits it took. The tests run on the values, never as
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
    let rows = starts.iter().map(|(start, _)| start.true_count()).sum();
    let filter = filter
        .map(|filter| SplitFilter::new(file, filter, rows))
        .transpose()?;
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
    #[cfg(test)]
    file.note(FileCounter::ColumnStreams, tests.len());
    let spawn = ScanDriver::for_filter_evaluation(starts.len()) == ScanDriver::Spawned;
    // A split's zones are classed by each tested column's zone checks as
    // the driver takes the split: with a filter, its rows in the zones they
    // rule out are cleared, and a split left with none is dropped unspawned.
    let tasks = starts.into_iter().filter_map(move |(start, range)| {
        let runs: Vec<Option<ClassRuns>> = projections
            .iter()
            .map(|(_, _, zones)| zones.as_ref().map(|zones| zones.class_runs(range.clone())))
            .collect();
        let start = match &filter {
            Some(_) => {
                let ruled_out = runs.iter().flatten().map(|runs| runs.none.as_slice());
                without_runs(start, ruled_out, &range)
            }
            None => start,
        };
        if start.all_false() {
            return None;
        }
        let filter = filter.clone();
        let reader = Arc::clone(&reader);
        let projections = Arc::clone(&projections);
        let task: SplitTask = async move {
            let mut mask = match filter {
                Some(filter) => filter.evaluate(&range, start).await?,
                None => start,
            };
            let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
            for ((projection, test, _), runs) in projections.iter().zip(&runs) {
                if mask.all_false() {
                    break;
                }
                let reader = reader.as_ref();
                let runs = runs.as_ref();
                mask =
                    kept_in_split(reader, projection, test, runs, &range, mask, &mut ctx).await?;
            }
            Ok((mask, range))
        }
        .boxed();
        Some(task)
    });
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

/// `mask`, over split `range` (one bit per row of it), without the rows of
/// any of the runs of `ruled_out`, each a list of ascending runs of the
/// table's rows inside the split: those of the zones a test's zone checks
/// rule out, holding none of the codes it admits, which a filter evaluated
/// over the rest reads none of.
fn without_runs<'a>(
    mask: Mask,
    ruled_out: impl IntoIterator<Item = &'a [Range<u64>]>,
    range: &Range<u64>,
) -> Mask {
    ruled_out
        .into_iter()
        .filter(|runs| !runs.is_empty())
        .fold(mask, |mask, runs| {
            let runs = Mask::from_slices(mask.len(), split_slices(runs, range));
            mask.bitand(&!&runs)
        })
}

/// The rows of `mask`, over split `range`, whose value in the column
/// `projection` reads passes `test`. Where `runs`, the split's zones as the
/// column's zone checks class them, settles a zone, the rows in zones
/// holding none of the admitted codes are dropped and those in zones
/// holding only admitted codes kept, both unread, and the column is read
/// and tested at the rest; else at every row of `mask`.
async fn kept_in_split(
    reader: &dyn LayoutReader,
    projection: &BoundExpression,
    test: &ChunkTest,
    runs: Option<&ClassRuns>,
    range: &Range<u64>,
    mask: Mask,
    ctx: &mut ExecutionCtx,
) -> Result<Mask> {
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
