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
//! [`ServeDecode`] and read as [`RowsRead`] decides, so the choice between
//! point reads and one Vortex read is shared.
//!
//! A plan reproduces exactly the view's rows: the run the resolution's row
//! ids name, or the part of it a window, keep, partition or chained match
//! narrowed it to, so an operation that cannot honor it (materialization in
//! base order) reads through the ids instead. A match keeps the plan only
//! while its resolution is the view's sole restriction; the narrowings of a
//! served view keep it, narrowed, but a set of subjects a keep locates in
//! the base, which drops it (see `MemoryBase`, `FileBase`). A plan is
//! what lets the resolution defer the ids (`LazyRowIds`): reads through the
//! plan never touch them.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::arrays::struct_::StructArray;
#[cfg(test)]
use vortex_array::arrays::struct_::StructArrayExt as _;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_buffer::{Buffer, BufferMut};

use super::LazyRowIds;
use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::SortOrder;
use crate::store::array::unsigned_value;
use crate::store::layouts::{ChunkDecode, ResolvedLayout};
use crate::store::schema::{PRIMARY_COLUMNS, QuadColumn, RowId, TermCode};
use crate::store::view::selection::{point_sized, window_rows};

#[cfg(feature = "file-io")]
mod file;
mod memory;
mod pass;
mod zones;

#[cfg(feature = "file-io")]
pub(crate) use file::{FileServePlan, PlanRead};
pub(crate) use memory::InMemoryServePlan;

/// The decode both serve plans share. A serving child holds the whole quad
/// under the primary column names ([`PRIMARY_COLUMNS`]) beside the primary
/// row id ([`COL_RID`](super::COL_RID)), which names the base row each of
/// its rows mirrors. A serve read takes the four quad columns only: the row
/// id is read where a view needs its base row ids (a keep or partition that
/// lists its rows, a chained match).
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
    /// index columns.
    pub(crate) fn decode_columns<T: ChunkDecode>(&self, chunk: &ArrayRef) -> Vec<Result<T>> {
        match self.chunk_rows(chunk) {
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
    ) -> Vec<Result<T>> {
        match self.chunk_rows(chunk) {
            Ok(rows) => T::decode_async(&self.decode_layout, &rows).await,
            Err(e) => vec![Err(e)],
        }
    }

    /// The rows of the `(s, p, o, g)` code buffers read off the plan's run,
    /// decoded through the Dictionary decode layout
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

    /// A chunk's rows as four code columns, `(s, p, o, g)`: the code-payload
    /// counterpart of [`decode_columns`](Self::decode_columns) for a
    /// Dictionary decode layout, whose columns hold codes.
    pub(crate) fn chunk_code_columns(&self, chunk: &ArrayRef) -> Result<[Buffer<TermCode>; 4]> {
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let rows = self.chunk_rows(chunk)?.execute::<StructArray>(&mut ctx)?;
        let [s, p, o, g] = PRIMARY_COLUMNS;
        let mut column = |name: &str| -> Result<Buffer<TermCode>> {
            Ok(
                crate::store::array::field_as::<PrimitiveArray>(&rows, name, &mut ctx)?
                    .into_buffer::<TermCode>(),
            )
        };
        Ok([column(s)?, column(p)?, column(o)?, column(g)?])
    }

    /// A chunk's rows as the struct a serve read decodes. Every plan reads
    /// the four quad columns under the primary names ([`PRIMARY_COLUMNS`]),
    /// which each decode takes by name, so the chunk's struct is decoded as
    /// read.
    pub(crate) fn chunk_rows(&self, chunk: &ArrayRef) -> Result<ArrayRef> {
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let struct_arr = chunk.clone().execute::<StructArray>(&mut ctx)?;
        observe!(ServedColumnsRead(
            struct_arr
                .names()
                .iter()
                .map(|name| name.to_string())
                .collect()
        ));
        let len = struct_arr.len();
        let rows = struct_arr.into_array();
        // A small run is point-read (`gather_by_point_reads` gates on
        // `SCATTERED_POINT_READ_MAX_ROWS`); a wider one decodes as sliced.
        Ok(
            match crate::store::scan::gather::gather_by_point_reads(
                &rows,
                &crate::store::view::selection::RowSelection::Range(0..len as u64),
                None,
            )? {
                Some(canonical) => canonical,
                None => rows,
            },
        )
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

    /// Each column's pinned code, by its `(s, p, o, g)` position.
    pub(crate) fn pins(&self) -> [Option<TermCode>; 4] {
        self.pinned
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
/// row id it mirrors: a keep's result, the windows and partitions cut from
/// it, and an unlocated file run's scattered rows as its first narrowing
/// locates them.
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
    /// Every narrowing that filters rows (a keep, a chained match) builds its
    /// rows here, in one loop that inlines `keep`. Each kept row is pushed
    /// once to buffers reserved for every row offered: two allocations, which
    /// a doubling buffer would spend on its growth ([`kept_buffer`]).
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
        Self {
            positions: kept_buffer(positions, capacity),
            rids: kept_buffer(rids, capacity),
        }
    }

    /// Rows `range` of these, sharing their buffers.
    pub(crate) fn slice(&self, range: Range<usize>) -> Self {
        Self {
            positions: self.positions.slice(range.clone()),
            rids: self.rids.slice(range),
        }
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
/// it cut or kept ([`InMemoryServePlan::is_narrowed`]). A range and the runs
/// a search found hold their rows unlisted: their count is known, and their
/// row ids are read where something needs them; kept rows carry theirs.
#[derive(Clone)]
pub(crate) enum ServedSpan {
    /// Rows `range` of the index: a match's run, the part of it a window or
    /// partition cut, or the one run a keep's searches found within the
    /// point-read cap.
    Range(Range<u64>),
    /// The runs of the index a keep's searches found, several or one past
    /// the point-read cap, or a window or partition of them: read point by
    /// point at their rows, where a range that long would be sliced or
    /// scanned.
    Runs(Arc<SpanRuns>),
    /// The rows a keep or a chained match tested and kept, a window or
    /// partition of them, or an unlocated run's rows where they are not
    /// contiguous in the index.
    Kept(Arc<ServedRows>),
}

/// The rows of a [`ServedSpan`]: listed, each beside its base row id, or
/// runs of the index whose ids are not read.
pub(crate) enum SpanRows<'a> {
    /// Kept rows.
    Listed(&'a ServedRows),
    /// A range's one run, or the runs a search found: ascending, disjoint,
    /// none empty.
    Runs(&'a [Range<u64>]),
}

impl ServedSpan {
    /// The span of `runs` (ascending, disjoint runs of the index; adjacent
    /// ones merge, empty ones drop): a range for one within the point-read
    /// cap ([`point_sized`]), which a read takes in one pass, else the runs,
    /// read point by point at their rows. No run is the empty range.
    pub(crate) fn of_runs(runs: impl IntoIterator<Item = Range<u64>>) -> Self {
        let mut merged: Vec<Range<u64>> = Vec::new();
        for run in runs.into_iter().filter(|run| !run.is_empty()) {
            match merged.last_mut() {
                Some(last) if last.end == run.start => last.end = run.end,
                _ => merged.push(run),
            }
        }
        match merged.as_slice() {
            [] => ServedSpan::Range(0..0),
            [run] if point_sized(run.end - run.start) => ServedSpan::Range(run.clone()),
            _ => ServedSpan::Runs(Arc::new(SpanRuns::new(merged))),
        }
    }

    /// How many rows the span covers.
    pub(crate) fn len(&self) -> usize {
        match self {
            ServedSpan::Range(range) => (range.end - range.start) as usize,
            ServedSpan::Runs(runs) => runs.len,
            ServedSpan::Kept(rows) => rows.len(),
        }
    }

    /// The span's rows, listed or as runs ([`SpanRows`]).
    pub(crate) fn rows(&self) -> SpanRows<'_> {
        match self {
            ServedSpan::Range(range) => SpanRows::Runs(std::slice::from_ref(range)),
            ServedSpan::Runs(runs) => SpanRows::Runs(&runs.runs),
            ServedSpan::Kept(rows) => SpanRows::Listed(rows),
        }
    }

    /// The rows of the index from the span's first to its last: the range,
    /// or the runs' or kept rows' extent (empty for none). Inside the run
    /// the view was matched on, so sorted as that run is.
    pub(crate) fn extent(&self) -> Range<u64> {
        match self.rows() {
            SpanRows::Runs([]) => 0..0,
            SpanRows::Runs([first, .., last]) => first.start..last.end,
            SpanRows::Runs([run]) => run.clone(),
            SpanRows::Listed(rows) => match (rows.positions.first(), rows.positions.last()) {
                (Some(&first), Some(&last)) => first..last + 1,
                _ => 0..0,
            },
        }
    }

    /// How a read takes rows `window` of the span (positions in it): runs'
    /// and kept rows point by point, a range's as the whole range is read
    /// ([`RowsRead`]).
    pub(crate) fn read(&self, window: Range<usize>) -> RowsRead {
        match self {
            ServedSpan::Range(range) => RowsRead::window(range, window),
            ServedSpan::Runs(runs) => RowsRead::Listed(positions_of(&runs.cut(window))),
            ServedSpan::Kept(rows) => RowsRead::Listed(rows.positions.slice(window)),
        }
    }

    /// The span's rows inside `runs` (ascending runs of the index inside
    /// the span's extent), as a keep's searches found them: kept rows' own,
    /// else those runs, cut to the span's ([`of_runs`](Self::of_runs)). No
    /// row id is read.
    pub(crate) fn in_runs(&self, runs: &[Range<u64>]) -> ServedSpan {
        match self.rows() {
            SpanRows::Listed(kept) => ServedSpan::Kept(Arc::new(kept.within_runs(runs))),
            SpanRows::Runs(span) => ServedSpan::of_runs(runs_within(span, runs)),
        }
    }

    /// Rows `offset..offset + limit` of the span, in its order, sharing its
    /// buffers ([`slice`](Self::slice)): what a window of the view cuts.
    /// `None` when the window holds no row.
    #[inline]
    pub(crate) fn window(&self, offset: usize, limit: usize) -> Option<Self> {
        let rows = window_rows(offset, limit, self.len() as u64)?;
        Some(self.slice(rows.start as usize..rows.end as usize))
    }

    /// Rows `piece` (not empty) of the span, in its order, sharing its
    /// buffers: what a window or partition of the view cuts.
    #[inline]
    pub(crate) fn slice(&self, piece: Range<usize>) -> Self {
        debug_assert!(!piece.is_empty());
        match self {
            ServedSpan::Range(range) => {
                ServedSpan::Range(range.start + piece.start as u64..range.start + piece.end as u64)
            }
            ServedSpan::Runs(runs) => ServedSpan::of_runs(runs.cut(piece)),
            ServedSpan::Kept(rows) => ServedSpan::Kept(Arc::new(rows.slice(piece))),
        }
    }

    /// The span (not empty) beside its rows' ids in the index's order, for
    /// a plan narrowed to it: a range's or runs' ids are what `ids_of`
    /// gives for them (their plan's, read where something needs them); kept
    /// rows carry theirs.
    #[inline(always)]
    pub(crate) fn with_ids(
        self,
        ids_of: impl FnOnce(&[Range<u64>]) -> Result<LazyRowIds>,
    ) -> Result<(ServedSpan, LazyRowIds)> {
        let ids = match self.rows() {
            SpanRows::Runs(runs) => ids_of(runs)?,
            SpanRows::Listed(rows) => LazyRowIds::from_unsorted_ids(rows.rids.clone()),
        };
        Ok((self, ids))
    }
}

/// The runs of a [`ServedSpan::Runs`] (ascending, disjoint, none empty)
/// beside how many rows they hold.
pub(crate) struct SpanRuns {
    runs: Box<[Range<u64>]>,
    len: usize,
}

impl SpanRuns {
    fn new(runs: Vec<Range<u64>>) -> Self {
        let len = runs.iter().map(|run| (run.end - run.start) as usize).sum();
        Self {
            runs: runs.into_boxed_slice(),
            len,
        }
    }

    /// Rows `window` (positions in these rows) as runs of the index.
    fn cut(&self, window: Range<usize>) -> Vec<Range<u64>> {
        let mut cut = Vec::new();
        let mut at = 0;
        for run in &self.runs {
            let rows = (run.end - run.start) as usize;
            let (from, to) = (window.start.max(at), window.end.min(at + rows));
            if from < to {
                cut.push(run.start + (from - at) as u64..run.start + (to - at) as u64);
            }
            at += rows;
            if at >= window.end {
                break;
            }
        }
        cut
    }
}

/// What a narrowing kept of `offered` rows (their positions, or their base
/// row ids), pushed to `kept` (reserved for every row offered), as a buffer.
/// Keeping fewer than a quarter of them gives the rest back: the buffer lives
/// as long as the narrowed view and every window of it. Keeping none is the
/// empty buffer, which allocates nothing, where `Buffer::from` would
/// allocate a backing even for an empty list.
pub(crate) fn kept_buffer(mut kept: Vec<u64>, offered: usize) -> Buffer<u64> {
    if kept.is_empty() {
        return Buffer::empty();
    }
    if kept.len() < offered / 4 {
        kept.shrink_to_fit();
    }
    Buffer::from(kept)
}

/// The positions of the rows of `runs` (ascending, disjoint runs of an
/// index), in order.
pub(crate) fn positions_of(runs: &[Range<u64>]) -> Buffer<u64> {
    let len = runs.iter().map(|run| (run.end - run.start) as usize).sum();
    let mut positions = BufferMut::with_capacity(len);
    for run in runs {
        positions.extend(run.clone());
    }
    positions.freeze()
}

/// The rows of `span` (ascending, disjoint runs) inside `runs` (the same):
/// each run of one cut to the runs of the other it meets.
fn runs_within(span: &[Range<u64>], runs: &[Range<u64>]) -> Vec<Range<u64>> {
    let mut within = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < span.len() && j < runs.len() {
        let (start, end) = (
            span[i].start.max(runs[j].start),
            span[i].end.min(runs[j].end),
        );
        if start < end {
            within.push(start..end);
        }
        if span[i].end <= runs[j].end {
            i += 1;
        } else {
            j += 1;
        }
    }
    within
}

/// How a read takes rows of a served view: the one decision both plans make
/// between point reads through the index's probes and one Vortex read, for
/// the view's span ([`ServedSpan::read`]). Listed rows (kept rows, or the
/// runs a keep's searches found) are read point by point whatever their
/// count, and so is a range within the point-read cap ([`point_sized`]); a
/// wider range is read by one Vortex read, a slice of the component in
/// memory and a scan of the child's range on file. A window of a range is
/// read as the whole range is, so every window of a stream of it reads
/// alike.
pub(crate) enum RowsRead {
    /// Listed rows at these positions of the index (ascending).
    Listed(Buffer<u64>),
    /// Rows of a range a point read takes.
    PointRange(Range<u64>),
    /// Rows of a range a Vortex read takes.
    VortexRange(Range<u64>),
}

impl RowsRead {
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
