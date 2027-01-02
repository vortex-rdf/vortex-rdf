//! A filter evaluated over a file split by split, and statistics-only pruning
//! envelopes: functions of a [`NativeStoreFile`] and a filter expression, with
//! no store state.

use std::borrow::Borrow;
use std::ops::{BitAnd, Range};
use std::sync::Arc;

use futures::future::{self, BoxFuture};
use futures::{FutureExt as _, StreamExt, TryStreamExt as _, stream};
use vortex_buffer::Buffer;
use vortex_expr::forms::conjuncts;
use vortex_expr::{BoundExpression, Expression};
use vortex_layout::LayoutReader;
use vortex_mask::{AllOr, Mask};
use vortex_scan::selection::Selection;

use crate::error::Result;
use crate::io::read::{available_parallelism, spawned_splits};
use crate::observe::observe;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::scan::file_exprs::{PushedFilter, QUAD_SCOPE};
use crate::store::scan::file_scans::{
    ScanDriver, SplitWork, collected_splits, split_window, strict_ids,
};
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces};
use crate::store::scan::read_plan::{TAKE_ROWS, ids_by_split};
use crate::store::schema::RowId;
use crate::store::view::selection::RowSelection;
pub(super) use split_filter::SplitFilter;
use split_filter::{split_count, split_mask};

mod split_filter;

/// Split a file view's [`RowSelection`] into the two knobs the per-split filter
/// loop understands: a [`Selection`] narrowing the mask (an id list, e.g. from a
/// secondary index) and the row-id `bounds` it iterates. A `Range` narrows the
/// bounds; an `Ids` list narrows the mask; `All` narrows neither.
fn split_bounds(selection: &RowSelection, row_count: u64) -> (Selection, Range<u64>) {
    match selection {
        RowSelection::All => (Selection::All, 0..row_count),
        RowSelection::Range(range) => (Selection::All, range.clone()),
        RowSelection::Ids(ids) => (Selection::IncludeByIndex(strict_ids(ids)), 0..row_count),
    }
}

/// Each of `ranges` (inside the selection's split ranges,
/// [`selection_split_ranges`]) beside its starting mask: the rows
/// `mask_selection` covers within it, split-relative (one bit per row of
/// the range).
pub(super) fn split_starts(
    mask_selection: &Selection,
    ranges: Vec<Range<u64>>,
) -> Vec<(Mask, Range<u64>)> {
    ranges
        .into_iter()
        .map(|range| (mask_selection.row_mask(&range).mask().clone(), range))
        .collect()
}

/// `filter`'s top-level ANDed conditions (the struct layout prunes one
/// single-field expression at a time), each bound against `reader`'s dtype
/// through the file's memo as the iterator reaches it. One bound identity per
/// shape, shared by every split task and every later call, keeps vortex's
/// identity-keyed reader caches hitting (see `BoundExprMemo`).
fn bound_conjuncts<'a>(
    file: &'a NativeStoreFile,
    reader: &'a dyn LayoutReader,
    filter: &'a Expression,
) -> impl Iterator<Item = Result<BoundExpression>> + 'a {
    conjuncts(filter).into_iter().map(move |conjunct| {
        Ok(file
            .bound_exprs()
            .bind(QUAD_SCOPE, &conjunct, reader.dtype())?)
    })
}

/// `mask` over `range` narrowed by each conjunct's statistics-only pruning
/// (zone maps and footer stats, no row data read), stopping once nothing
/// survives. Pruning only proves that rows cannot match, so a surviving row
/// may still fail the filter. A conjunct is taken from `conjuncts` only when
/// the loop reaches it, so an iterator that binds as it yields binds none
/// past the one that left nothing. The pruning phase of both a split's
/// evaluation ([`SplitFilter::evaluate`]) and [`row_range_from_pruning`].
async fn prune_mask<B: Borrow<BoundExpression>>(
    reader: &Arc<dyn LayoutReader>,
    conjuncts: impl IntoIterator<Item = Result<B>>,
    range: &Range<u64>,
    mut mask: Mask,
) -> Result<Mask> {
    let mut conjuncts = conjuncts.into_iter();
    while !mask.all_false() {
        let Some(conjunct) = conjuncts.next() else {
            break;
        };
        let pruned = reader
            .pruning_evaluation(range, conjunct?.borrow(), mask.clone())?
            .await?;
        mask = mask.bitand(&pruned);
    }
    Ok(mask)
}

/// `runs`, rows of the table inside split `range` and ascending, as slices
/// of the split's rows.
pub(super) fn split_slices(runs: &[Range<u64>], range: &Range<u64>) -> Vec<(usize, usize)> {
    runs.iter()
        .map(|run| {
            (
                (run.start - range.start) as usize,
                (run.end - range.start) as usize,
            )
        })
        .collect()
}

/// Whether a fold that stops at `want` matches evaluates its splits in
/// [`growing_pieces`]: only when the first piece alone could hold them, so
/// a fold whose cap the first piece cannot reach (a probing `LIMIT` past the
/// rows) evaluates whole splits.
pub(super) fn cut_into_pieces(want: usize) -> bool {
    want < FIRST_PIECE_ROWS
}

/// The tasks of `filter` over `starts`, each a range (inside one of the
/// selection's split ranges, [`selection_split_ranges`]) beside the rows of
/// it to evaluate ([`split_starts`]), in order: each runs `answer` over
/// those rows, a split's mask ([`split_mask`]) or its count
/// ([`split_count`]), and answers it with its range. The prelude of
/// [`count_matching_rows`] and [`fold_filter_splits_ordered`], which differ
/// in how they drive the tasks.
///
/// The ranges are owned before the task futures are built: an iterator
/// borrowing the memoized splits across the awaits trips rustc's
/// higher-ranked lifetime inference when a caller spawns the future.
fn filter_split_tasks<T, A, Fut>(
    filter: &Arc<SplitFilter>,
    starts: Vec<(Mask, Range<u64>)>,
    answer: A,
) -> Vec<SplitTask<T>>
where
    A: Fn(Arc<SplitFilter>, Range<u64>, Mask) -> Fut,
    Fut: Future<Output = Result<(T, Range<u64>)>> + Send + 'static,
{
    starts
        .into_iter()
        .map(|(start, range)| answer(Arc::clone(filter), range, start).boxed())
        .collect()
}

/// One split's filter evaluation, owning everything it reads: what it
/// answers of its rows (by default the surviving split-relative mask)
/// beside the split's range.
pub(crate) type SplitTask<T = Mask> = BoxFuture<'static, Result<(T, Range<u64>)>>;

/// The filter tasks of every split `selection` touches, in file order
/// ([`filter_split_tasks`]). Each evaluates only when polled.
pub(crate) fn split_filter_tasks(
    file: &NativeStoreFile,
    filter: &PushedFilter,
    selection: &RowSelection,
) -> Result<Vec<SplitTask>> {
    let filter = SplitFilter::new(file, filter, selection)?;
    let (mask_selection, ranges) = selection_split_ranges(file, selection)?;
    Ok(filter_split_tasks(
        &filter,
        split_starts(&mask_selection, ranges),
        split_mask,
    ))
}

/// The natural file splits `selection` touches, each clamped to its bounds,
/// in file order, beside the [`Selection`] that narrows each split's mask
/// ([`split_bounds`]). An id selection touches only the splits holding its
/// ids ([`ids_by_split`]).
pub(super) fn selection_split_ranges(
    file: &NativeStoreFile,
    selection: &RowSelection,
) -> Result<(Selection, Vec<Range<u64>>)> {
    let (mask_selection, bounds) = split_bounds(selection, file.row_count());
    let splits = file.splits()?;
    let clamped = |split: &Range<u64>| {
        let (start, end) = (split.start.max(bounds.start), split.end.min(bounds.end));
        (start < end).then_some(start..end)
    };
    let ranges = match selection {
        // Sparse ids span splits that hold none of them; such a split's mask
        // is empty, but building and evaluating it costs a task all the same.
        RowSelection::Ids(ids) => ids_by_split(ids, &splits)
            .map_while(|(split, _)| split)
            .filter_map(clamped)
            .collect(),
        _ => splits.iter().filter_map(clamped).collect(),
    };
    Ok((mask_selection, ranges))
}

/// `filter` evaluated in file order over split ranges, given beside the
/// [`Selection`] that narrows each one's mask (a selection's,
/// [`selection_split_ranges`], or a count's, [`SplitFilter::count_ranges`]):
/// what each split's `answer` gives (its surviving mask, [`split_mask`], or
/// its count, [`split_count`]) fed to `step` with the split's index among
/// the ranges, until it answers `false`: the early-exit twin of
/// [`count_matching_rows`]' loop, behind [`split_masks_until`],
/// [`first_matching_rows`], [`matches_past`] and
/// [`count_matching_rows_capped`].
///
/// A fold that may stop at `want` matches runs on the calling task over as
/// many splits as the lightest work does ([`SplitWork::Light`]), and spawned
/// over more, a few splits (the available parallelism, at least two) ahead
/// of the consumer, so the I/O overlaps; whatever is in flight past the exit
/// is dropped unread, a spawned evaluation aborted with its task. Where it
/// wants fewer matches than one piece holds ([`cut_into_pieces`]), it
/// evaluates the splits in [`growing_pieces`], so matches found in the first
/// rows do not wait for the rest of their split; `step` then gets each
/// piece, and the splits alone, not their pieces, count for where they run.
/// A fold that wants as many matches as there are rows to evaluate runs as
/// the loops that need every split do, by the `work` its `answer` has for
/// each ([`ScanDriver::for_splits`]), [`split_window`] in flight: it ends
/// before the last of them only where the matches found tell `step` enough
/// ([`matches_past`]).
async fn fold_filter_splits_ordered<T, A, AFut, F>(
    filter: &Arc<SplitFilter>,
    (mask_selection, ranges): (Selection, Vec<Range<u64>>),
    want: usize,
    (work, answer): (SplitWork, A),
    mut step: F,
) -> Result<()>
where
    T: Send + 'static,
    A: Fn(Arc<SplitFilter>, Range<u64>, Mask) -> AFut,
    AFut: Future<Output = Result<(T, Range<u64>)>> + Send + 'static,
    F: FnMut(T, &Range<u64>, usize) -> bool,
{
    let splits = ranges.len();
    let pieces: Vec<(usize, Range<u64>)> = if cut_into_pieces(want) {
        growing_pieces(ranges, FIRST_PIECE_ROWS as u64).collect()
    } else {
        ranges.into_iter().enumerate().collect()
    };
    let (split_of, ranges): (Vec<usize>, Vec<Range<u64>>) = pieces.into_iter().unzip();
    let starts = split_starts(&mask_selection, ranges);
    let rows: usize = starts.iter().map(|(start, _)| start.true_count()).sum();
    let (work, lookahead) = if want >= rows {
        (work, split_window())
    } else {
        (SplitWork::Light, available_parallelism().max(2))
    };
    let tasks = filter_split_tasks(filter, starts, answer);
    let mut results = match ScanDriver::for_splits(work, splits) {
        ScanDriver::Inline => stream::iter(tasks).buffered(lookahead).left_stream(),
        ScanDriver::Spawned => spawned_splits(tasks, lookahead).right_stream(),
    };
    let mut split_of = split_of.into_iter();
    while let Some(r) = results.next().await {
        let (answered, range) = r?;
        observe!(SplitConsumed(range.clone()));
        let split = split_of.next().expect("one split index per task");
        if !step(answered, &range, split) {
            break;
        }
    }
    Ok(())
}

/// A pending filter's evaluation over a selection: each evaluated split's
/// surviving mask (one bit per row of its range) beside the split's range,
/// clamped to the selection, in file order. Of an evaluation that stopped
/// early, the last split may hold only its first rows (see
/// [`split_masks_until`]).
pub(crate) struct SplitMasks(Vec<(Mask, Range<u64>)>);

impl SplitMasks {
    /// One split's evaluation: its mask beside its range.
    pub(crate) fn of_split(mask: Mask, range: Range<u64>) -> Self {
        Self(vec![(mask, range)])
    }

    /// Each evaluated split's mask beside its range, in file order.
    pub(crate) fn iter(&self) -> std::slice::Iter<'_, (Mask, Range<u64>)> {
        self.0.iter()
    }

    /// How many rows the masks keep.
    pub(crate) fn kept(&self) -> usize {
        self.0.iter().map(|(mask, _)| mask.true_count()).sum()
    }

    /// The first `want` row ids the masks keep, in file order, read off the
    /// masks' bits (no index list is built on a mask).
    pub(crate) fn first_ids(&self, want: usize) -> Vec<RowId> {
        let mut ids = Vec::with_capacity(self.kept().min(want));
        for (mask, range) in &self.0 {
            if ids.len() >= want {
                break;
            }
            push_kept_ids(&mut ids, mask, range);
        }
        ids.truncate(want);
        ids
    }

    /// Whether the masks take less memory than the ids of the rows they
    /// keep: a mask keeping some but not all of its range's rows holds a bit
    /// a row of that range, a mask keeping all or none of them holds
    /// nothing, and an id is 64 bits.
    pub(crate) fn smaller_than_ids(&self) -> bool {
        let bits: u64 = self
            .0
            .iter()
            .filter(|(mask, _)| mask.values().is_some())
            .map(|(_, range)| range.end - range.start)
            .sum();
        (self.kept() as u64).saturating_mul(64) >= bits
    }
}

/// The masks of `filter` over every split the selection touches, in file
/// order: the evaluation a window runs, run to the end.
pub(crate) async fn split_masks(
    file: &NativeStoreFile,
    filter: &PushedFilter,
    selection: &RowSelection,
) -> Result<SplitMasks> {
    split_masks_until(file, filter, selection, usize::MAX).await
}

/// [`split_masks`] in file order up to the first split that brings the
/// matches to `want`: every split when fewer match, none for no `want`. A
/// fold cut into pieces ([`growing_pieces`]) stops at the piece that
/// brings them; the pieces of one split are joined into its one mask, so a
/// split evaluated whole is one mask as without pieces.
pub(crate) async fn split_masks_until(
    file: &NativeStoreFile,
    filter: &PushedFilter,
    selection: &RowSelection,
    want: usize,
) -> Result<SplitMasks> {
    let mut masks: Vec<(Mask, Range<u64>)> = Vec::new();
    if want == 0 {
        return Ok(SplitMasks(masks));
    }
    let mut found = 0usize;
    let mut last_split = None;
    let answer = (filter.split_work(), split_mask);
    let filter = SplitFilter::new(file, filter, selection)?;
    let ranges = selection_split_ranges(file, selection)?;
    fold_filter_splits_ordered(&filter, ranges, want, answer, |mask, range, split| {
        found = found.saturating_add(mask.true_count());
        match masks.last_mut() {
            // The next piece of the split the last mask holds.
            Some((last, last_range)) if last_split == Some(split) => {
                let before = std::mem::replace(last, Mask::new_false(0));
                *last = [before, mask].into_iter().collect();
                last_range.end = range.end;
            }
            _ => masks.push((mask, range.clone())),
        }
        last_split = Some(split);
        found < want
    })
    .await?;
    Ok(SplitMasks(masks))
}

/// Append the row ids `mask` keeps over `range` to `ids`, ascending, read
/// off its bits.
pub(crate) fn push_kept_ids(ids: &mut Vec<RowId>, mask: &Mask, range: &Range<u64>) {
    match mask.bit_buffer() {
        AllOr::All => ids.extend(range.clone()),
        AllOr::None => {}
        AllOr::Some(bits) => {
            ids.reserve(mask.true_count());
            bits.for_each_set_index(|i| ids.push(range.start + i as u64));
        }
    }
}

/// The first `want` file rows matching `filter` inside the selection, in file
/// order (the rows a window `offset + limit` deep needs); the splits are
/// evaluated in order up to the first that completes the count.
pub(crate) async fn first_matching_rows(
    file: &NativeStoreFile,
    filter: &PushedFilter,
    selection: &RowSelection,
    want: usize,
) -> Result<Buffer<RowId>> {
    let mut ids: Vec<RowId> = Vec::new();
    if want == 0 {
        return Ok(Buffer::from(ids));
    }
    let answer = (filter.split_work(), split_mask);
    let filter = SplitFilter::new(file, filter, selection)?;
    let ranges = selection_split_ranges(file, selection)?;
    fold_filter_splits_ordered(&filter, ranges, want, answer, |mask, range, _| {
        push_kept_ids(&mut ids, &mask, range);
        ids.len() < want
    })
    .await?;
    ids.truncate(want);
    Ok(Buffer::from(ids))
}

/// How a read takes every match past an offset ([`matches_past`]).
pub(crate) enum MatchesPast {
    /// By their ids, ascending.
    Ids(Buffer<RowId>),
    /// By the filter, still to evaluate, from this row on: the first of them.
    From(RowId),
}

/// How a read takes every match of `filter` inside the selection past the
/// first `offset`. The splits are evaluated in file order, until `enough`
/// matches past the offset are found, more than one in [`TAKE_ROWS`] of the
/// rows from the first of them on: their read then goes on from there by the
/// filter, which hands rows out from the first split it evaluates, where a
/// scan at the matches' ids would wait for the last. So it evaluates fewer
/// than [`TAKE_ROWS`] rows again for each match found here, the cheap part of
/// reading it. Matches fewer or sparser are found to the last and read by
/// their ids.
pub(crate) async fn matches_past(
    file: &NativeStoreFile,
    filter: &PushedFilter,
    selection: &RowSelection,
    offset: usize,
    enough: usize,
) -> Result<MatchesPast> {
    let answer = (filter.split_work(), split_mask);
    let filter = SplitFilter::new(file, filter, selection)?;
    let ranges = selection_split_ranges(file, selection)?;
    let mut ids: Vec<RowId> = Vec::new();
    let mut before = offset;
    // The rows of the splits from the one holding the first id on.
    let mut rows = 0;
    let mut dense = false;
    fold_filter_splits_ordered(&filter, ranges, usize::MAX, answer, |mask, range, _| {
        let kept = mask.true_count();
        if ids.is_empty() && kept <= before {
            before -= kept;
            return true;
        }
        push_kept_ids(&mut ids, &mask, range);
        // The first such split may hold matches before the offset.
        ids.drain(..std::mem::take(&mut before));
        rows += range.end - range.start;
        dense = ids.len() >= enough && ids.len() as u64 * TAKE_ROWS > rows;
        !dense
    })
    .await?;
    Ok(match ids.first() {
        Some(&first) if dense => MatchesPast::From(first),
        _ => MatchesPast::Ids(Buffer::from(ids)),
    })
}

/// [`count_matching_rows`] stopping once `cap` matches are counted, for
/// `size_capped` and `exists`: `min(matches, cap)`.
pub(crate) async fn count_matching_rows_capped(
    file: &NativeStoreFile,
    filter: &PushedFilter,
    selection: &RowSelection,
    cap: usize,
) -> Result<usize> {
    let mut count = 0usize;
    if cap == 0 {
        return Ok(0);
    }
    let filter = SplitFilter::new(file, filter, selection)?;
    let ranges = filter.count_ranges(file, selection).await?;
    let answer = (SplitWork::Heavy, split_count);
    fold_filter_splits_ordered(&filter, ranges, cap, answer, |matched, _, _| {
        count += matched;
        count < cap
    })
    .await?;
    Ok(count.min(cap))
}

/// The rows matching `filter` inside the selection, counted split by split
/// ([`split_count`]) from the layout reader's pruning and filter evaluations:
/// only the filter's columns are read, no column is projected, and a zone
/// its size or record counts is not read, the splits cut at zone starts so
/// that none cuts a zone a record counts ([`SplitFilter::count_ranges`]).
/// From two splits up they are spawned onto the runtime's workers
/// ([`collected_splits`]), so the evaluations run on as many cores.
pub(crate) async fn count_matching_rows(
    file: &NativeStoreFile,
    filter: &PushedFilter,
    selection: &RowSelection,
) -> Result<usize> {
    let filter = SplitFilter::new(file, filter, selection)?;
    let (mask_selection, ranges) = filter.count_ranges(file, selection).await?;
    let starts = split_starts(&mask_selection, ranges);
    let tasks = filter_split_tasks(&filter, starts, split_count);
    collected_splits(SplitWork::Heavy, tasks)
        .try_fold(0, |count, (matched, _)| future::ready(Ok(count + matched)))
        .await
}

/// The zone-map envelope of `filter`: the contiguous row range outside which
/// the file's statistics prove no row can match. It is conservative: rows
/// inside it may still fail the filter, and interior non-matching stretches
/// stay (the scan's per-split pruning skips them from the same cached zone
/// masks). No sort order is assumed.
///
/// One `pruning_evaluation` per conjunct over the whole file, as the struct
/// layout prunes single-field expressions only: the zoned layout evaluates
/// its cached zone map vectorized, and footer stats short-circuit through the
/// `FileStatsLayoutReader` wrapper. `Some(0..0)` when nothing can match,
/// `None` when the stats exclude nothing.
pub(crate) async fn row_range_from_pruning(
    file: &NativeStoreFile,
    filter: &Expression,
) -> Result<Option<Range<u64>>> {
    let row_count = file.row_count();
    // A row count that doesn't fit in usize can't back a Mask; such a file
    // is answered as "no envelope known" and the match goes on.
    let Ok(len) = usize::try_from(row_count) else {
        return Ok(None);
    };
    if len == 0 {
        return Ok(Some(0..0));
    }
    // Statistics-only over an immutable file, so the envelope is a function
    // of the filter: memoized on the shared file handle, keyed by the
    // expression itself (structural `Eq`/`Hash`), so a hit allocates nothing.
    if let Some(envelope) = file.pruning_envelope(filter) {
        return Ok(envelope);
    }

    // Every row may match until the statistics prove otherwise. Each
    // conjunct is evaluated over the whole file in one call, and binds only
    // when the pruning reaches it.
    let reader = file.layout_reader()?;
    let bound = bound_conjuncts(file, reader.as_ref(), filter);
    let mask = prune_mask(&reader, bound, &(0..row_count), Mask::new_true(len)).await?;

    // The surviving mask's enclosing range, first to last set bit; interior
    // gaps stay.
    let envelope = match (mask.first(), mask.last()) {
        (Some(first), Some(last)) => {
            let range = first as u64..last as u64 + 1;
            // Nothing trimmed: no envelope to record.
            if range == (0..row_count) {
                None
            } else {
                Some(range)
            }
        }
        // No bit survived: the filter provably matches nothing in this file.
        _ => Some(0..0),
    };
    file.memoize_pruning_envelope(filter.clone(), envelope.clone());
    Ok(envelope)
}

#[cfg(test)]
mod tests;
