//! The index-agnostic *serving* path: reading a resolved view's quads out of
//! the answering index's own columns instead of gathering the primary
//! columns by scattered row id. An index builds a serve plan during
//! resolution and the store executes it without knowing which index produced
//! it. A permutation index (whole quads in another order,
//! `IndexType::SecondaryByCopy`) can serve; a back-reference index
//! (`(value, row id)` pairs, `IndexType::SecondaryByReference`) cannot.
//!
//! The plans are typed by backend, as only the acquisition of the matched
//! columns differs: [`InMemoryServePlan`] slices the matched run of an
//! in-memory component, and [`FileServePlan`] (in `file.rs`) scans the index
//! child, its located run by row range, else under a pushed-down
//! term-equality filter. Each backend's base (`MemoryBase`, `FileBase`)
//! carries only its own plan type, and both plans decode through
//! [`ServeDecode`], so tombstone handling is shared, and read as
//! [`RowsRead`] decides, so the choice between point reads and one Vortex
//! read is too.
//!
//! A plan reproduces exactly the view's rows: the run the resolution's row
//! ids name, or the part of it a window, keep, partition or chained match
//! narrowed it to, so an operation that cannot honor it (materialization in
//! base order) reads through the ids instead. A match keeps the plan only
//! while its resolution is the view's sole restriction; the narrowings of a
//! served view keep it, narrowed (see `MemoryBase`, `FileBase`). A plan is
//! what lets the resolution defer the ids (`LazyRowIds`): reads through the
//! plan never touch them.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::arrays::struct_::{StructArray, StructArrayExt};
use vortex_array::dtype::FieldNames;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_buffer::Buffer;
use vortex_mask::Mask;

use super::{COL_RID, LazyRowIds};
use crate::error::{Result, VortexRdfError};
use crate::session::VORTEX_SESSION;
use crate::store::SortOrder;
use crate::store::array::unsigned_value;
use crate::store::layouts::{ChunkDecode, ResolvedLayout};
use crate::store::schema::{PRIMARY_COLUMNS, QuadColumn, RowId, TermCode};
use crate::store::view::selection::point_sized;

#[cfg(feature = "file-io")]
mod file;
mod memory;

#[cfg(feature = "file-io")]
pub(crate) use file::{FileServePlan, PlanRead};
pub(crate) use memory::InMemoryServePlan;

/// The decode both serve plans share. A serving child holds the whole quad
/// under the primary column names ([`PRIMARY_COLUMNS`]) beside the primary
/// row id ([`COL_RID`]), through which the rows tombstoned since
/// construction are dropped.
#[derive(Clone)]
pub(crate) struct ServeDecode {
    /// The layout the projected source columns decode through (an index that
    /// stores whole terms decodes them as strings, or dictionary codes under
    /// the Dictionary layout).
    pub(super) decode_layout: ResolvedLayout,
    /// The order the plan's reads follow, which the copy that chose the run
    /// knows: `(p, o, s, g)` for an `index:posg` run whose terms leave the
    /// object unbound (`?p??`, `?p?g`); else base order, `(s, p, o, g)`, which
    /// every other served run's order reduces to (its bound columns lead the
    /// copy's sort).
    pub(super) order: SortOrder,
    /// The copy's sort keys, in key order: `(p, o, s, g)` for `index:posg`,
    /// `(o, s, p, g)` for `index:ospg`. With the codes a view's terms pin
    /// ([`ServedKeys`]), what tells a keep of the view which column its run
    /// is sorted by.
    pub(super) keys: [QuadColumn; 4],
}

impl ServeDecode {
    /// Whether the decode reads codes off the index (the Dictionary layout's
    /// copies hold codes; the string layouts', terms).
    pub(crate) fn decodes_codes(&self) -> bool {
        matches!(self.decode_layout, ResolvedLayout::Dictionary(_))
    }

    /// Decode the `(s, p, o, g)` rows out of a chunk of the plan's projected
    /// index columns, dropping rows tombstoned in `deleted` via the row-id
    /// column.
    pub(crate) fn decode_columns<T: ChunkDecode>(
        &self,
        chunk: &ArrayRef,
        deleted: Option<&Mask>,
    ) -> Vec<Result<T>> {
        match self.chunk_rows(chunk, deleted) {
            Ok(rows) => T::decode(&self.decode_layout, &rows),
            Err(e) => vec![Err(e)],
        }
    }

    /// [`decode_columns`](Self::decode_columns) through the layout's async
    /// decode, for a file-backed dictionary: each chunk's codes are resolved
    /// by reading the dictionary windows that hold them.
    #[cfg(feature = "file-io")]
    pub(crate) async fn decode_columns_async<T: ChunkDecode>(
        &self,
        chunk: &ArrayRef,
        deleted: Option<&Mask>,
    ) -> Vec<Result<T>> {
        match self.chunk_rows(chunk, deleted) {
            Ok(rows) => T::decode_async(&self.decode_layout, &rows).await,
            Err(e) => vec![Err(e)],
        }
    }

    /// The rows of the `(s, p, o, g)` code buffers read off the plan's run
    /// (its live rows), decoded through the Dictionary decode layout
    /// ([`decodes_codes`](Self::decodes_codes)) with no row struct built
    /// around them.
    pub(crate) fn decode_codes<T: ChunkDecode>(
        &self,
        codes: &[Buffer<TermCode>; 4],
    ) -> Vec<Result<T>> {
        T::decode_codes(&self.decode_layout, codes)
    }

    /// [`decode_codes`](Self::decode_codes) through the layout's async
    /// decode, for a file-backed dictionary.
    #[cfg(feature = "file-io")]
    pub(crate) async fn decode_codes_async<T: ChunkDecode>(
        &self,
        codes: &[Buffer<TermCode>; 4],
    ) -> Vec<Result<T>> {
        T::decode_codes_async(&self.decode_layout, codes).await
    }

    /// A chunk's live rows as four code columns, `(s, p, o, g)`: the
    /// code-payload counterpart of [`decode_columns`](Self::decode_columns)
    /// for a Dictionary decode layout, whose columns hold codes.
    pub(crate) fn chunk_code_columns(
        &self,
        chunk: &ArrayRef,
        deleted: Option<&Mask>,
    ) -> Result<[Buffer<TermCode>; 4]> {
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let rows = self
            .chunk_rows(chunk, deleted)?
            .execute::<StructArray>(&mut ctx)?;
        let [s, p, o, g] = PRIMARY_COLUMNS;
        let mut column = |name: &str| -> Result<Buffer<TermCode>> {
            Ok(
                crate::store::array::field_as::<PrimitiveArray>(&rows, name, &mut ctx)?
                    .into_buffer::<TermCode>(),
            )
        };
        Ok([column(s)?, column(p)?, column(o)?, column(g)?])
    }

    /// A chunk's live rows as a primary-named `(s, p, o, g)` struct: the
    /// chunk's quad columns without the row id, then any row whose primary
    /// row id is tombstoned dropped.
    pub(crate) fn chunk_rows(&self, chunk: &ArrayRef, deleted: Option<&Mask>) -> Result<ArrayRef> {
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let struct_arr = chunk.clone().execute::<StructArray>(&mut ctx)?;
        let col = |name: &'static str| {
            struct_arr
                .unmasked_field_by_name(name)
                .cloned()
                .map_err(VortexRdfError::Vortex)
        };
        let [s, p, o, g] = PRIMARY_COLUMNS;
        let len = struct_arr.len();
        let rows = StructArray::try_new(
            FieldNames::from(PRIMARY_COLUMNS),
            vec![col(s)?, col(p)?, col(o)?, col(g)?],
            len,
            Validity::NonNullable,
        )?
        .into_array();
        // A small run is point-read (`gather_by_point_reads` gates on
        // `SCATTERED_POINT_READ_MAX_ROWS`); a wider one decodes as sliced.
        let rows = match crate::store::scan::gather::gather_by_point_reads(
            &rows,
            &crate::store::view::selection::RowSelection::Range(0..len as u64),
            None,
            None,
        )? {
            Some(canonical) => canonical,
            None => rows,
        };

        let Some(deleted) = deleted else {
            return Ok(rows);
        };
        // Tombstones are defined over primary row ids; the rid column says which
        // primary row each served row mirrors.
        let rid_col = col(COL_RID)?.execute::<PrimitiveArray>(&mut ctx)?;
        let mut positions = Vec::with_capacity(len);
        for (position, &rid) in rid_col.as_slice::<RowId>().iter().enumerate() {
            if !deleted.value(super::row_index(super::base_row(rid))?) {
                positions.push(position);
            }
        }
        let live = Mask::from_indices(len, positions);
        if live.all_true() {
            return Ok(rows);
        }
        rows.filter(live).map_err(VortexRdfError::Vortex)
    }
}

/// A served view's sort keys: its copy's key order ([`ServeDecode::keys`])
/// beside the code each column holds over every row of the view where the
/// view's terms pin it. The view's run is the run of its pinned leading keys,
/// so its rows are sorted by the keys after them, in order
/// ([`free`](Self::free)): what lets a keep of the view search its run rather
/// than test each row.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ServedKeys {
    order: [QuadColumn; 4],
    /// Each column's pinned code, by its `(s, p, o, g)` position.
    pinned: [Option<TermCode>; 4],
}

impl ServedKeys {
    /// The keys of a view sorted by `order` whose rows hold the term
    /// equalities `terms`, each a column beside its native probe value: a
    /// code under the Dictionary layout, which pins its column; a term under
    /// the string layouts, which pins none.
    pub(crate) fn new(order: [QuadColumn; 4], terms: &[(&str, Scalar)]) -> Self {
        let mut pinned = [None; 4];
        for (column, value) in terms {
            if let Some((column, code)) = QuadColumn::from_name(column).zip(unsigned_value(value)) {
                pinned[column.index()] = Some(code);
            }
        }
        Self { order, pinned }
    }

    /// The code every row of the view holds in `column`, where the view's
    /// terms pin it.
    pub(crate) fn pinned(&self, column: QuadColumn) -> Option<TermCode> {
        self.pinned[column.index()]
    }

    /// The sort keys after the leading ones the view's terms pin, in key
    /// order: the view's rows lie in the run of the pinned keys, which the
    /// copy sorts by these. A pinned key after an unpinned one (a bound
    /// graph, the last key of both copies) is among them.
    pub(crate) fn free(&self) -> &[QuadColumn] {
        let pinned = self
            .order
            .iter()
            .take_while(|column| self.pinned(**column).is_some())
            .count();
        &self.order[pinned..]
    }

    /// What `column` is to the view's rows ([`KeyRole`]): pinned to one
    /// code, the first [`free`](Self::free) key their run is sorted by, or a
    /// free key behind it.
    pub(crate) fn role(&self, column: QuadColumn) -> KeyRole {
        if let Some(code) = self.pinned(column) {
            KeyRole::Pinned(code)
        } else if self.free().first() == Some(&column) {
            KeyRole::Sorted
        } else {
            KeyRole::Behind
        }
    }
}

/// What a column is to a served view's rows ([`ServedKeys::role`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyRole {
    /// The view's terms pin it: every row holds this code.
    Pinned(TermCode),
    /// The view's run is sorted by it: the first key its terms leave free.
    Sorted,
    /// A free key behind the one the run is sorted by, in no order over it.
    Behind,
}

/// Rows of a plan's run in the index's order: each one's position in the
/// serving component (in memory) or index child (on file) beside the base
/// row id it mirrors. As a narrowing keeps them (a keep's result, and the
/// windows and partitions cut from it, and an unlocated file run's scattered
/// rows as its first narrowing locates them) every row is live.
#[derive(Clone)]
pub(crate) struct ServedRows {
    pub(crate) positions: Buffer<u64>,
    pub(crate) rids: Buffer<RowId>,
}

impl ServedRows {
    /// How many rows these are.
    pub(crate) fn len(&self) -> usize {
        self.rids.len()
    }

    /// Each row's position beside its base row id, in order.
    pub(crate) fn positions_and_rids(&self) -> impl Iterator<Item = (u64, RowId)> + '_ {
        self.positions
            .iter()
            .copied()
            .zip(self.rids.iter().copied())
    }

    /// The rows `keep` keeps of `rows` (at most `capacity` offered), in
    /// order: `keep` takes each row offered, with whatever its caller zipped
    /// beside it, and returns the position and base row id of a row it keeps.
    /// Every narrowing that filters rows (a keep, a chained match, the
    /// tombstones of a range) builds its rows here, in one loop that inlines
    /// `keep`. Each kept row is pushed once to buffers reserved for every row
    /// offered: two allocations, which a doubling buffer would spend on its
    /// growth. Keeping fewer than a quarter of them gives the rest back (two
    /// more): the buffers live as long as the narrowed view and every window
    /// of it.
    pub(crate) fn collect<T>(
        rows: impl IntoIterator<Item = T>,
        capacity: usize,
        mut keep: impl FnMut(T) -> Option<(u64, RowId)>,
    ) -> Self {
        let (mut positions, mut rids) =
            (Vec::with_capacity(capacity), Vec::with_capacity(capacity));
        for row in rows {
            if let Some((position, rid)) = keep(row) {
                positions.push(position);
                rids.push(rid);
            }
        }
        if positions.len() < capacity / 4 {
            positions.shrink_to_fit();
            rids.shrink_to_fit();
        }
        Self {
            positions: Buffer::from(positions),
            rids: Buffer::from(rids),
        }
    }

    /// The live ones of `rows` (at most `capacity` offered, each a position
    /// beside the base row id it mirrors), in order: those the `deleted`
    /// tombstones leave ([`is_live`]), kept as [`collect`](Self::collect)
    /// keeps them. How a listing of an index's rows drops its tombstoned
    /// ones.
    #[inline]
    pub(crate) fn live(
        rows: impl IntoIterator<Item = (u64, RowId)>,
        capacity: usize,
        deleted: Option<&Mask>,
    ) -> Self {
        Self::collect(rows, capacity, |(position, rid)| {
            is_live(deleted, rid).then_some((position, rid))
        })
    }

    /// Rows `range` of these, sharing their buffers.
    pub(crate) fn slice(&self, range: Range<usize>) -> Self {
        Self {
            positions: self.positions.slice(range.clone()),
            rids: self.rids.slice(range),
        }
    }

    /// Those of these rows (positions ascending) whose position `others`
    /// (positions ascending) holds too, in order: a merge of the two.
    pub(crate) fn among(&self, others: &ServedRows) -> Self {
        let theirs = others.positions.as_slice();
        let mut from = 0;
        Self::collect(self.positions_and_rids(), self.len(), |(position, rid)| {
            from += theirs[from..].partition_point(|&p| p < position);
            (theirs.get(from) == Some(&position)).then_some((position, rid))
        })
    }

    /// Those of these rows (positions ascending) inside `runs` (ascending,
    /// disjoint), in order: two searches of the positions a run, and the
    /// buffers shared when a single run holds them.
    pub(crate) fn within_runs(&self, runs: &[Range<u64>]) -> Self {
        let positions = self.positions.as_slice();
        let mut pieces: Vec<Range<usize>> = Vec::with_capacity(runs.len());
        let mut from = 0;
        for run in runs {
            let start = from + positions[from..].partition_point(|&p| p < run.start);
            let end = start + positions[start..].partition_point(|&p| p < run.end);
            if start < end {
                pieces.push(start..end);
            }
            from = end;
        }
        match pieces.as_slice() {
            [] => self.slice(0..0),
            [piece] => self.slice(piece.clone()),
            _ => {
                let len = pieces.iter().map(Range::len).sum();
                let rows = pieces
                    .iter()
                    .flat_map(|piece| piece.clone())
                    .map(|i| (self.positions[i], self.rids[i]));
                Self::collect(rows, len, Some)
            }
        }
    }
}

/// The rows of its index a served view covers, in the index's order: what
/// both plans hold of a run, and what every narrowing of a served view cuts
/// or keeps. A match's plan covers its whole run; a narrowing's covers what
/// it cut or kept ([`InMemoryServePlan::is_narrowed`]).
#[derive(Clone)]
pub(crate) enum ServedSpan {
    /// Rows `range` of the index: a match's run, or the part of it a window
    /// or partition cut. Rows tombstoned since the index was built are among
    /// them, dropped as they are read, through their row ids.
    Range(Range<u64>),
    /// The rows a keep or a chained match kept, a window or partition of
    /// them, or an unlocated run's rows where they are not contiguous in the
    /// index: each one live.
    Kept(Arc<ServedRows>),
}

impl ServedSpan {
    /// How many rows the span covers, tombstoned ones in a range included.
    pub(crate) fn len(&self) -> usize {
        match self {
            ServedSpan::Range(range) => (range.end - range.start) as usize,
            ServedSpan::Kept(rows) => rows.len(),
        }
    }

    /// The rows of the index from the span's first to its last: the range,
    /// or the kept rows' extent (empty for none). Inside the run the view was
    /// matched on, so sorted as that run is.
    pub(crate) fn extent(&self) -> Range<u64> {
        match self {
            ServedSpan::Range(range) => range.clone(),
            ServedSpan::Kept(rows) => match (rows.positions.first(), rows.positions.last()) {
                (Some(&first), Some(&last)) => first..last + 1,
                _ => 0..0,
            },
        }
    }

    /// How a read takes rows `window` of the span (positions in it): kept
    /// rows point by point, a range's as the whole range is read
    /// ([`RowsRead`]).
    pub(crate) fn read(&self, window: Range<usize>) -> RowsRead {
        match self {
            ServedSpan::Range(range) => RowsRead::window(range, window),
            ServedSpan::Kept(rows) => RowsRead::Listed(rows.positions.slice(window)),
        }
    }

    /// The span's live rows inside `runs` (ascending runs of the index
    /// inside the span) where no row id need be read: kept rows' own, none
    /// as an empty range, and a range's one run as that range while nothing
    /// is tombstoned and a read takes it point by point
    /// ([`RowsRead::range`]). `None` for rows to list, each beside its base
    /// row id, the tombstoned ones left out: a tombstoned range's, several
    /// runs', or one run's past the point-read cap, which listed are read
    /// point by point whatever their count: on file that measured faster
    /// than the scan of the chunks the run crosses, and in memory, where the
    /// run would be sliced, they read as a file view's do.
    pub(crate) fn in_runs(&self, runs: &[Range<u64>], deleted: Option<&Mask>) -> Option<LiveRows> {
        match self {
            ServedSpan::Kept(kept) => Some(LiveRows::Kept(kept.within_runs(runs))),
            ServedSpan::Range(range) => match (runs, deleted) {
                ([], _) => Some(LiveRows::Range(range.start..range.start)),
                ([run], None) => match RowsRead::range(run.clone()) {
                    RowsRead::PointRange(run) => Some(LiveRows::Range(run)),
                    _ => None,
                },
                _ => None,
            },
        }
    }
}

/// How a read takes rows of a served view: the one decision both plans make
/// between point reads through the index's probes and one Vortex read, for
/// the view's span ([`ServedSpan::read`]), its live rows
/// ([`LiveRows::read`]), or a range of its index ([`RowsRead::range`]).
/// Listed rows (kept rows, or a tombstoned range's live ones) are read point
/// by point whatever their count, and so is a range within the point-read
/// cap ([`point_sized`]); a wider range is read by one Vortex read, a slice
/// of the component in memory and a scan of the child's range on file. A
/// window of a range is read as the whole range is, so every window of a
/// stream of it reads alike.
pub(crate) enum RowsRead {
    /// Listed rows, each live, at these positions of the index (ascending).
    Listed(Buffer<u64>),
    /// Rows of a range a point read takes, tombstoned ones among them.
    PointRange(Range<u64>),
    /// Rows of a range a Vortex read takes, tombstoned ones among them.
    VortexRange(Range<u64>),
}

impl RowsRead {
    /// How a read takes the rows `rows` of the index, a range.
    pub(crate) fn range(rows: Range<u64>) -> Self {
        let len = (rows.end - rows.start) as usize;
        Self::window(&rows, 0..len)
    }

    /// How a read takes rows `window` (positions in it) of the range
    /// `range`: as the whole range is read.
    fn window(range: &Range<u64>, window: Range<usize>) -> Self {
        let rows = range.start + window.start as u64..range.start + window.end as u64;
        if point_sized(range.end - range.start) {
            RowsRead::PointRange(rows)
        } else {
            RowsRead::VortexRange(rows)
        }
    }
}

/// Whether the base row `rid` survives the `deleted` tombstones.
#[inline]
pub(crate) fn is_live(deleted: Option<&Mask>, rid: RowId) -> bool {
    deleted.is_none_or(|d| !d.value(rid as usize))
}

/// A served view's live rows in its index's order, as its plan lists them
/// ([`InMemoryServePlan::live`], `FileServePlan::live`): what a narrowing of
/// the view cuts, and what an in-memory stream of it reads a window at a
/// time.
pub(crate) enum LiveRows {
    /// A range with nothing tombstoned: every row of it live, unlisted.
    Range(Range<u64>),
    /// A range's live rows under tombstones, listed.
    Spanned(ServedRows),
    /// Kept rows, each live.
    Kept(ServedRows),
}

impl LiveRows {
    /// How many rows.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            LiveRows::Range(range) => (range.end - range.start) as usize,
            LiveRows::Spanned(rows) | LiveRows::Kept(rows) => rows.len(),
        }
    }

    /// Rows `piece` (not empty) of these, in their order, sharing their
    /// buffers: what a window or partition of the view cuts.
    #[inline]
    pub(crate) fn slice(&self, piece: Range<usize>) -> Self {
        debug_assert!(!piece.is_empty());
        match self {
            LiveRows::Range(range) => {
                LiveRows::Range(range.start + piece.start as u64..range.start + piece.end as u64)
            }
            LiveRows::Spanned(rows) => LiveRows::Spanned(rows.slice(piece)),
            LiveRows::Kept(rows) => LiveRows::Kept(rows.slice(piece)),
        }
    }

    /// How a read takes rows `window` of these (positions in them): listed
    /// rows point by point, a range's as the whole range is read
    /// ([`RowsRead`]).
    pub(crate) fn read(&self, window: Range<usize>) -> RowsRead {
        match self {
            LiveRows::Range(range) => RowsRead::window(range, window),
            LiveRows::Spanned(rows) | LiveRows::Kept(rows) => {
                RowsRead::Listed(rows.positions.slice(window))
            }
        }
    }

    /// The span a plan narrowed to these rows (not none) covers, beside their
    /// ids in the index's order, each live: a range's ids are what
    /// `range_ids` gives (its plan's); a tombstoned range's listed rows span
    /// from the first to the last, the tombstoned rows inside dropped at read
    /// through their row ids; kept rows are the span.
    #[inline(always)]
    pub(crate) fn into_span(
        self,
        range_ids: impl FnOnce(Range<u64>) -> Result<LazyRowIds>,
    ) -> Result<(ServedSpan, LazyRowIds)> {
        Ok(match self {
            LiveRows::Range(range) => {
                let ids = range_ids(range.clone())?;
                (ServedSpan::Range(range), ids)
            }
            LiveRows::Spanned(rows) => {
                let (first, last) = (rows.positions[0], rows.positions[rows.len() - 1]);
                let span = ServedSpan::Range(first..last + 1);
                (span, LazyRowIds::from_unsorted_ids(rows.rids))
            }
            LiveRows::Kept(rows) => {
                let ids = LazyRowIds::from_unsorted_ids(rows.rids.clone());
                (ServedSpan::Kept(Arc::new(rows)), ids)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The capacity of a uniquely owned buffer.
    fn capacity<T>(buffer: Buffer<T>) -> usize {
        match buffer.try_into_mut() {
            Ok(owned) => owned.capacity(),
            Err(_) => panic!("a kept buffer is uniquely owned"),
        }
    }

    /// A keep that admits few of a view's rows holds buffers sized to the rows
    /// it kept, not to the view it reserved for: they live as long as the kept
    /// view and every window of it.
    #[test]
    fn sparse_keeps_hold_only_their_rows() {
        let rows = || (0..10_000u64).map(|position| (position, position as RowId));
        let sparse = ServedRows::collect(rows(), 10_000, |(position, rid)| {
            (position % 1_000 == 0).then_some((position, rid))
        });
        assert_eq!(sparse.len(), 10);
        assert!(capacity(sparse.positions) < 10_000 / 4, "positions");
        assert!(capacity(sparse.rids) < 10_000 / 4, "row ids");
        let dense = ServedRows::collect(rows(), 10_000, |(position, rid)| {
            (position % 2 == 0).then_some((position, rid))
        });
        assert_eq!(dense.len(), 5_000);
        assert_eq!(dense.positions.as_slice()[..3], [0, 2, 4]);
    }
}
