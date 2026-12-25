//! The base rows an index child's `rid` column names, as row ids: decoded
//! and sorted into the ascending, unique ids every index resolution answers
//! in ([`sorted_row_ids`], sorted by [`sort_unique_ids`]), decoded in the
//! column's own order ([`run_order_row_ids`]), or read run by run or row by
//! row through the column's probe ([`probed_row_ids`],
//! [`probed_row_ids_at`]). Each refuses an id past what a `usize` holds.

use std::ops::Range;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_buffer::{Buffer, BufferMut};

use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::probes::probe_buffer;
use crate::store::schema::{ROW_ID_PTYPE, RowId};

/// A row-id column decoded into the ascending, unique `Buffer<RowId>` every
/// index resolution answers in: the base rows its ids name ([`base_row`]).
///
/// The ids come in the index's own order, and `Selection::IncludeByIndex`
/// and the selection algebra need them ascending, so they are sorted; each
/// index row references one quad row, so they are unique. Ids past what a
/// `usize` holds are refused ([`check_addressable`]).
///
/// [`base_row`]: super::base_row
pub(crate) fn sorted_row_ids(row_id_column: ArrayRef) -> Result<Buffer<RowId>> {
    if row_id_column.is_empty() {
        return Ok(Buffer::empty());
    }
    // The freshly-executed buffer is normally uniquely owned, so the sort
    // runs in place with no copy.
    let mut ids = owned(decoded_row_ids(row_id_column)?);
    sort_unique_ids(ids.as_mut_slice());
    check_addressable(&ids)?;
    Ok(ids.freeze())
}

/// A row-id column decoded into the base rows its ids name ([`base_row`]),
/// in the column's own order: a component run's ids in the order its index
/// keeps them. Ids past what a `usize` holds are refused.
///
/// [`base_row`]: super::base_row
pub(crate) fn run_order_row_ids(row_id_column: ArrayRef) -> Result<Buffer<RowId>> {
    if row_id_column.is_empty() {
        return Ok(Buffer::empty());
    }
    let ids = decoded_row_ids(row_id_column)?;
    check_all_addressable(&ids)?;
    Ok(ids)
}

/// The rows `runs` (ascending, disjoint) of a row-id column read through
/// its probe into the base rows their ids name ([`base_row`]), in the
/// column's order: those rows alone, a run a read, where a decode takes the
/// column whole ([`run_order_row_ids`]). Ids past what a `usize` holds are
/// refused.
///
/// [`base_row`]: super::base_row
pub(crate) fn probed_row_ids(
    probe: &vortex_rdf_encoded_search::SortedProbe<'_>,
    runs: &[Range<u64>],
) -> Result<Buffer<RowId>> {
    let len = runs.iter().map(|run| (run.end - run.start) as usize).sum();
    observe!(RidsRead(len));
    let mut ids = probe_buffer(len);
    let mut at = 0;
    for run in runs {
        let rows = (run.end - run.start) as usize;
        probe.read_into(run.start as usize, &mut ids[at..at + rows]);
        at += rows;
    }
    probed_base_rows(ids)
}

/// The rows at `positions` (ascending) of a row-id column read through its
/// probe into the base rows their ids name, in order: [`probed_row_ids`]
/// for scattered rows, read in one batched pass.
pub(crate) fn probed_row_ids_at(
    probe: &vortex_rdf_encoded_search::SortedProbe<'_>,
    positions: &[u64],
) -> Result<Buffer<RowId>> {
    observe!(RidsRead(positions.len()));
    let indices: Vec<usize> = positions.iter().map(|&row| row as usize).collect();
    let mut ids = probe_buffer(positions.len());
    probe.read_at(&indices, &mut ids);
    probed_base_rows(ids)
}

/// Ids a probe read off a row-id column as the base rows they name
/// ([`base_row`]), refused past what a `usize` holds.
///
/// [`base_row`]: super::base_row
fn probed_base_rows(ids: Vec<RowId>) -> Result<Buffer<RowId>> {
    #[cfg(test)]
    let ids = {
        let mut ids = ids;
        for id in &mut ids {
            *id = super::base_row(*id);
        }
        ids
    };
    check_all_addressable(&ids)?;
    Ok(Buffer::from(ids))
}

/// `ids`, unique row ids in any order, sorted ascending into a buffer of
/// their own ([`sort_unique_ids`]).
pub(super) fn sorted_copy(ids: &[RowId]) -> Result<Buffer<RowId>> {
    let mut ids = BufferMut::copy_from(ids);
    sort_unique_ids(ids.as_mut_slice());
    check_addressable(&ids)?;
    Ok(ids.freeze())
}

/// `row_id_column` (non-empty) decoded into the base rows its ids name, in
/// the column's order.
fn decoded_row_ids(row_id_column: ArrayRef) -> Result<Buffer<RowId>> {
    use vortex_array::builtins::ArrayBuiltins;

    observe!(RidsDecoded(row_id_column.len()));
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    // A no-op cast for the u64 column every writer here produces.
    let ids = row_id_column
        .cast(DType::Primitive(ROW_ID_PTYPE, Nullability::NonNullable))?
        .execute::<PrimitiveArray>(&mut ctx)?
        .into_buffer::<RowId>();
    #[cfg(test)]
    let ids = {
        let mut ids = owned(ids);
        for id in ids.as_mut_slice() {
            *id = super::base_row(*id);
        }
        ids.freeze()
    };
    Ok(ids)
}

/// `ids` as a buffer this call owns: the buffer itself when nothing else
/// holds it (a fresh execution's output), else one copy.
fn owned(ids: Buffer<RowId>) -> BufferMut<RowId> {
    match ids.try_into_mut() {
        Ok(ids) => ids,
        Err(ids) => BufferMut::copy_from(ids.as_slice()),
    }
}

/// Refuses ids, in any order, past what a `usize` holds: nothing to check on
/// a 64-bit target.
fn check_all_addressable(ids: &[RowId]) -> Result<()> {
    #[cfg(target_pointer_width = "64")]
    {
        let _ = ids;
        Ok(())
    }
    #[cfg(not(target_pointer_width = "64"))]
    {
        match ids.iter().max() {
            Some(&max) => super::row_index(max).map(|_| ()),
            None => Ok(()),
        }
    }
}

/// How [`sort_unique_ids`] sorted its ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SortPath {
    /// Already ascending, left as they are.
    Ascending,
    /// Compared.
    Compared,
    /// Merged as the few ascending runs they come in.
    Merged,
    /// Set as bits of a bitmap over their span and read back in order.
    Bitmap,
}

/// Sort unique row ids ascending, in place: left as they are when already
/// ascending, set as bits of a bitmap over their span and read back in order
/// when the span is under [`BITMAP_BITS_PER_ID`] bits per id (a copy run,
/// whose ids scatter over a window of the base, or a listing's runs of its
/// codes laid end to end), merged when they spread wider in as few ascending
/// runs as [`merged_runs_max`] allows (a listing of a few codes), compared
/// otherwise. Returns which. A located reference run's ids, which the file
/// holds in row id order within one value, are taken as read
/// ([`read_located_rids`](super::rid_reads::read_located_rids)), and left as
/// they are where a listing of one value brings them here. Ids that repeat,
/// as only a corrupt index lists them, come back ascending too: the bitmap
/// sets one bit for an id however often it comes, and the slots its bits
/// leave repeat the greatest id.
pub(crate) fn sort_unique_ids(ids: &mut [RowId]) -> SortPath {
    observe!(RidsSorted(ids.len()));
    if ids.is_sorted() {
        return SortPath::Ascending;
    }
    let (min, max) = ids
        .iter()
        .fold((RowId::MAX, 0), |(lo, hi), &id| (lo.min(id), hi.max(id)));
    // The span less one, which no id range overflows.
    let reach = max - min;
    if !bitmap_sorts(reach, ids.len()) {
        if ascending_runs_within(ids, merged_runs_max(ids.len())) {
            // A stable sort merges the runs long enough to find (see
            // `merged_runs_max`), a linear pass a level, in scratch of up to
            // a word per id; an unstable one compares as if there were none.
            ids.sort();
            return SortPath::Merged;
        }
        ids.sort_unstable();
        return SortPath::Compared;
    }
    // Under a word per id, so the bitmap fits where the ids do.
    let mut words = vec![0u64; (reach / 64 + 1) as usize];
    for &id in ids.iter() {
        let bit = id - min;
        words[(bit / 64) as usize] |= 1 << (bit % 64);
    }
    let mut next = 0;
    for (w, &word) in (0u64..).zip(&words) {
        let mut word = word;
        while word != 0 {
            ids[next] = min + w * 64 + u64::from(word.trailing_zeros());
            next += 1;
            word &= word - 1;
        }
    }
    ids[next..].fill(max);
    SortPath::Bitmap
}

/// Bits of span per id under which [`sort_unique_ids`] sorts by a bitmap: at
/// 64, the bitmap takes under a word per id, written and read in two linear
/// passes, where a comparison sort's `n log n` steps cost more from a few
/// hundred ids up.
const BITMAP_BITS_PER_ID: u64 = 64;

/// Whether [`sort_unique_ids`] sorts `len` unique ids by a bitmap where the
/// greatest lies `reach` past the least: under [`BITMAP_BITS_PER_ID`] bits
/// of span an id.
pub(crate) fn bitmap_sorts(reach: u64, len: usize) -> bool {
    reach / BITMAP_BITS_PER_ID < len as u64
}

/// The most ascending runs in which [`sort_unique_ids`] merges `len` ids
/// spread too wide for its bitmap: two at any count, and up to four from
/// 2,048 ids. Rust's stable sort takes a run as it comes once it holds 64
/// ids (about the square root of `len` past 4,096) and sorts shorter
/// stretches as if unordered. Timed on ids 100 rows apart (Rust 1.97, one
/// core), two runs took 0.38 to 0.82 times the comparison sort's time from
/// 128 to 4,096 ids. Three or four runs of equal length took 0.57 to 0.85
/// times from 2,048 ids up, but up to 1.65 times below. More runs pay only
/// on more ids: five from about 5,500, sixteen from about 90,000.
fn merged_runs_max(len: usize) -> usize {
    if len >= 2_048 { 4 } else { 2 }
}

/// Whether `ids` come in at most `max` ascending runs: under `max` descents,
/// counted only until there are `max`.
fn ascending_runs_within(ids: &[RowId], max: usize) -> bool {
    ids.windows(2)
        .filter(|pair| pair[0] > pair[1])
        .take(max)
        .count()
        < max
}

/// Refuses ascending base rows `ids` whose last one a `usize` cannot hold
/// (on a 32-bit target, wasm, a row id past `u32::MAX`, which no base there
/// holds), so every later use of an id as a position is exact, never
/// narrowed onto another row.
pub(super) fn check_addressable(ids: &[RowId]) -> Result<()> {
    match ids.last() {
        Some(&last) => super::row_index(last).map(|_| ()),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::IntoArray;

    /// Every way the row ids may come: ascending (left as they are), dense
    /// (by a bitmap, also past `u32::MAX`), sparse in two ascending runs
    /// (merged, also out to `RowId::MAX`), sparse in three or four (merged
    /// from 2,048 ids, compared below), sparse in more (compared), and one
    /// or two ids, each sorted ascending.
    #[test]
    fn sort_unique_ids_takes_the_path_their_spread_allows() {
        let wide: RowId = 1 << 40;
        // `ids` ids 100 rows apart, dealt into `runs` ascending runs laid end
        // to end: a listing's codes.
        let interleaved = |runs: RowId, ids: RowId| -> Vec<RowId> {
            (0..runs)
                .flat_map(|run| (0..ids).filter(move |at| at % runs == run))
                .map(|at| at * 100)
                .collect()
        };
        let cases: [(Vec<RowId>, SortPath); 13] = [
            ((0..100).collect(), SortPath::Ascending),
            (vec![7], SortPath::Ascending),
            (vec![9, 2], SortPath::Bitmap),
            ((0..1_000).rev().map(|i| i * 3).collect(), SortPath::Bitmap),
            (
                (0..500).rev().map(|i| wide + i * 7).collect(),
                SortPath::Bitmap,
            ),
            (interleaved(2, 100), SortPath::Merged),
            (vec![1, RowId::MAX - 1, 5, RowId::MAX], SortPath::Merged),
            (interleaved(4, 2_048), SortPath::Merged),
            (interleaved(3, 2_047), SortPath::Compared),
            (interleaved(4, 200), SortPath::Compared),
            (interleaved(5, 2_560), SortPath::Compared),
            ((0..100).rev().map(|i| i * 65).collect(), SortPath::Compared),
            (vec![wide, 1, RowId::MAX - 1, 5], SortPath::Compared),
        ];
        for (ids, path) in cases {
            let mut want = ids.clone();
            want.sort_unstable();
            let mut got = ids.clone();
            assert_eq!(sort_unique_ids(&mut got), path, "{ids:?}");
            assert_eq!(got, want, "{ids:?}");
        }
    }

    #[test]
    fn repeated_ids_come_back_ascending() {
        // An id listed twice, as only a corrupt index lists one, leaves the
        // bitmap fewer bits than ids: the slots past its ids repeat the
        // greatest, so the ids still ascend.
        let cases: [Vec<RowId>; 3] = [
            vec![9, 2, 2],
            vec![5, 3, 3, 4, 7, 6],
            (0..64).rev().chain([10, 10]).collect(),
        ];
        for ids in cases {
            let mut got = ids.clone();
            assert_eq!(sort_unique_ids(&mut got), SortPath::Bitmap, "{ids:?}");
            let mut want = ids.clone();
            want.sort_unstable();
            want.dedup();
            let greatest = want[want.len() - 1];
            want.resize(ids.len(), greatest);
            assert_eq!(got, want, "{ids:?}");
        }
    }

    #[test]
    fn sorted_row_ids_sorts_whole_ids() {
        // A rid column comes back as ascending ids, past u32::MAX unchanged.
        let wide: RowId = 1 << 32;
        let column = PrimitiveArray::from_iter([wide + 5, 1, wide, 3]).into_array();
        let ids = sorted_row_ids(column).unwrap();
        assert_eq!(ids.as_slice(), &[1, 3, wide, wide + 5]);

        // An empty column short-circuits to an empty buffer.
        let empty = PrimitiveArray::from_iter(std::iter::empty::<RowId>()).into_array();
        assert!(sorted_row_ids(empty).unwrap().is_empty());
    }
}
