//! What a served view covers of its index: the view's span
//! ([`ServedSpan`]: a range, the runs a keep's searches found, or the rows a
//! narrowing kept, [`ServedRows`]), and the read each window of it takes
//! ([`ServedSpan::read`], and for a file view's codes
//! [`ServedSpan::points`]).

use std::ops::Range;
use std::sync::Arc;

use vortex_buffer::Buffer;

use super::read::{PointRead, RowsRead};
use crate::error::Result;
use crate::store::indexes::LazyRowIds;
use crate::store::scan::pieces::window_pieces;
use crate::store::schema::RowId;
use crate::store::view::selection::{point_sized, window_rows};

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
/// it cut or kept
/// ([`InMemoryServePlan::is_narrowed`](super::InMemoryServePlan::is_narrowed)).
/// A range and the runs a search found hold their rows unlisted: their count
/// is known, and their row ids are read where something needs them; kept
/// rows carry theirs.
#[derive(Clone)]
pub(crate) enum ServedSpan {
    /// Rows `range` of the index: a match's run, the part of it a window or
    /// partition cut, or the one run a keep's searches found within the
    /// point-read cap.
    Range(Range<u64>),
    /// The runs of the index a keep's searches found, several or one past
    /// the point-read cap, or a window or partition of them: read as runs
    /// through the probes ([`PointRead::Runs`]), a long one whole and short
    /// ones at their rows, where a range that long would be sliced or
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
    /// which a read takes as runs through the probes, each of at least
    /// [`WHOLE_RUN_MIN_ROWS`](vortex_rdf_encoded_search::WHOLE_RUN_MIN_ROWS)
    /// rows whole and the shorter ones between them at their rows
    /// ([`PointRead::Runs`]). No run is the empty range.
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
            ServedSpan::Runs(runs) => runs.len(),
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

    /// How a read takes rows `window` of the span (positions in it): runs
    /// cut to the window, as runs ([`PointRead::Runs`]), and kept rows at
    /// their positions, point by point; a range's as the whole range is
    /// read ([`RowsRead`]).
    pub(crate) fn read(&self, window: Range<usize>) -> RowsRead {
        RowsRead::Points(match self {
            ServedSpan::Range(range) => return RowsRead::window(range, window),
            ServedSpan::Runs(runs) => runs.read(window),
            ServedSpan::Kept(rows) => PointRead::At(rows.positions.slice(window)),
        })
    }

    /// The span's rows as a file view's code read takes them, however many:
    /// a range or runs as runs and kept rows at their positions, each
    /// column's codes read through its probes alone, where a Vortex read of
    /// a wide range would decode every column of it.
    #[cfg(feature = "file-io")]
    pub(crate) fn points(&self) -> PointRead {
        match self {
            ServedSpan::Range(range) => PointRead::Run(range.clone()),
            ServedSpan::Runs(runs) => PointRead::Runs(runs.runs.to_vec()),
            ServedSpan::Kept(rows) => PointRead::At(rows.positions.clone()),
        }
    }

    /// The reads ([`points`](Self::points)) a stream of `window`-row windows
    /// of a file view's codes takes the span in, in order: a span read ahead
    /// a piece at a time ([`pieces`](Self::pieces)), any other a window at a
    /// time, its runs cut in one walk over them ([`PointRead::batches`]).
    #[cfg(feature = "file-io")]
    pub(crate) fn point_batches(
        &self,
        window: usize,
        ahead: usize,
    ) -> Box<dyn Iterator<Item = PointRead> + Send> {
        match self {
            ServedSpan::Range(range) if self.reads_ahead() => {
                let from = range.start;
                Box::new(self.pieces(window, ahead).map(move |piece| {
                    PointRead::Run(from + piece.start as u64..from + piece.end as u64)
                }))
            }
            _ => self.points().batches(window),
        }
    }

    /// Whether a stream reads the span ahead of its windows: a range past
    /// the point-read cap, a read of which costs about the same for a window
    /// as for several. Kept rows, runs and a shorter range are read a window
    /// at a time.
    pub(crate) fn reads_ahead(&self) -> bool {
        matches!(self, ServedSpan::Range(range) if !point_sized(range.end - range.start))
    }

    /// The pieces a stream of `window`-row windows reads the span in, in
    /// order (positions in it), each read at once and cut into the windows it
    /// holds: a span read ahead ([`reads_ahead`](Self::reads_ahead)) in
    /// pieces of whole windows growing from one window to at most `ahead`
    /// rows ([`window_pieces`]), each decoded once for all its windows; any
    /// other a window a piece.
    pub(crate) fn pieces(
        &self,
        window: usize,
        ahead: usize,
    ) -> impl Iterator<Item = Range<usize>> + use<> {
        let most = if self.reads_ahead() { ahead } else { window };
        window_pieces(self.len(), window, most)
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
            ServedSpan::Runs(runs) => ServedSpan::of_runs(runs.cut(piece).map(|(_, run)| run)),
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
/// beside where each ends among the span's rows.
pub(crate) struct SpanRuns {
    runs: Box<[Range<u64>]>,
    /// How many rows each run and those before it hold.
    ends: Box<[usize]>,
}

impl SpanRuns {
    fn new(runs: Vec<Range<u64>>) -> Self {
        let mut end = 0;
        let ends = (runs.iter())
            .map(|run| {
                end += (run.end - run.start) as usize;
                end
            })
            .collect();
        Self {
            runs: runs.into_boxed_slice(),
            ends,
        }
    }

    /// How many rows the runs hold.
    fn len(&self) -> usize {
        self.ends.last().copied().unwrap_or(0)
    }

    /// How a read takes rows `window` (positions in these rows): the runs
    /// it touches, cut to it.
    fn read(&self, window: Range<usize>) -> PointRead {
        PointRead::Runs(self.cut(window).map(|(_, run)| run).collect())
    }

    /// Rows `window` (positions in these rows) as runs of the index, in
    /// order, each after the position of its first row: the runs the window
    /// touches, cut to it. The first is searched for, so a read of many runs
    /// a window at a time walks none of them twice.
    pub(super) fn cut(
        &self,
        window: Range<usize>,
    ) -> impl Iterator<Item = (usize, Range<u64>)> + '_ {
        let first = self.ends.partition_point(|&end| end <= window.start);
        let runs = self.runs[first..].iter().zip(&self.ends[first..]);
        runs.map_while(move |(run, &end)| {
            let start = end - (run.end - run.start) as usize;
            let (from, to) = (window.start.max(start), window.end.min(end));
            (from < to).then(|| {
                let at = |position: usize| run.start + (position - start) as u64;
                (from, at(from)..at(to))
            })
        })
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

    /// The point read a read of a span takes ([`ServedSpan::read`]).
    fn point_read(span: &ServedSpan, window: Range<usize>) -> PointRead {
        match span.read(window) {
            RowsRead::Points(read) => read,
            RowsRead::VortexRange(range) => panic!("{range:?} read by Vortex"),
        }
    }

    /// Every window of several runs holds the rows a walk over all of them
    /// counts to it, each run cut beside the position of its first row; a
    /// window of no rows holds no run.
    #[test]
    fn a_window_of_runs_is_cut_wherever_it_lies() {
        let runs = [3..5, 9..10, 20..27, 41..42, 60..64u64];
        let rows: Vec<u64> = runs.iter().flat_map(Clone::clone).collect();
        let span = SpanRuns::new(runs.to_vec());
        assert_eq!(span.len(), rows.len());
        for start in 0..=rows.len() {
            for end in start..=rows.len() {
                let cut: Vec<_> = span.cut(start..end).collect();
                let mut held = start;
                for (from, run) in &cut {
                    assert_eq!(*from, held, "{start}..{end}: {cut:?}");
                    assert!(!run.is_empty(), "{start}..{end}: {cut:?}");
                    held += (run.end - run.start) as usize;
                }
                let of_runs: Vec<u64> = cut.into_iter().flat_map(|(_, run)| run).collect();
                assert_eq!(of_runs, rows[start..end], "{start}..{end}");
            }
        }
    }

    /// A read of runs takes them as runs, cut to its window, whatever
    /// their lengths (the probes judge each); a read of a range within the
    /// point-read cap takes its window as one run; kept rows are read at
    /// their positions.
    #[test]
    #[allow(
        clippy::single_range_in_vec_init,
        reason = "a read's runs are a list of ranges, and a read inside one run holds just one"
    )]
    fn a_span_reads_runs_as_runs_and_kept_rows_at_their_positions() {
        let runs = ServedSpan::of_runs([300..500, 2_000..4_000, 4_100..4_200, 6_000..9_500]);
        let read = point_read(&runs, 100..2_500);
        let cut = [400..500, 2_000..4_000, 4_100..4_200, 6_000..6_200];
        assert_eq!(read.runs(), Some(&cut[..]));
        assert_eq!(read.len(), 2_400);
        let inside = point_read(&runs, 500..900);
        assert_eq!(inside.runs(), Some(&[2_300..2_700][..]), "inside a run");
        assert_eq!(point_read(&runs, 0..0).runs(), Some(&[][..]), "no rows");
        let short = ServedSpan::of_runs([3..5, 20..40, 41..42, 60..95]);
        assert_eq!(
            point_read(&short, 1..25).runs(),
            Some(&[4..5, 20..40, 41..42, 60..62][..]),
            "short runs"
        );

        let range = ServedSpan::Range(100..400);
        assert_eq!(point_read(&range, 10..20).runs(), Some(&[110..120][..]));

        let kept = ServedSpan::Kept(Arc::new(ServedRows {
            positions: Buffer::from(vec![1, 4, 9, 16]),
            rids: Buffer::from(vec![7, 6, 5, 4]),
        }));
        let read = point_read(&kept, 1..3);
        assert_eq!(read.runs(), None);
        assert_eq!(read.positions().as_slice(), [4, 9]);
    }
}
