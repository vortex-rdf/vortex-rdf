//! What a served view covers of its index and how a read takes it: the
//! view's span ([`ServedSpan`]: a range, the runs a keep's searches found,
//! or the rows a narrowing kept, [`ServedRows`]), the one choice both plans
//! make between point reads and one Vortex read ([`RowsRead`]), and the rows
//! a point read takes, runs whole and kept rows at their positions
//! ([`PointRead`]).

use std::ops::Range;
use std::sync::Arc;

use vortex_buffer::{Buffer, BufferMut};

use crate::error::Result;
#[cfg(feature = "file-io")]
use crate::observe::observe;
#[cfg(any(test, feature = "file-io"))]
use crate::store::array::batch_ranges;
use crate::store::indexes::LazyRowIds;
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
    /// the point-read cap, or a window or partition of them: read run by
    /// run, each whole through the probes ([`PointRead::Runs`]), where a
    /// range that long would be sliced or scanned, or, where they are short,
    /// at their positions ([`SpanRuns::read`]).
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
    /// read run by run. No run is the empty range.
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

    /// How a read takes rows `window` of the span (positions in it): runs
    /// cut to the window, each whole, or at their positions where they are
    /// short ([`SpanRuns::read`]), and kept rows at their positions, point
    /// by point; a range's as the whole range is read ([`RowsRead`]).
    pub(crate) fn read(&self, window: Range<usize>) -> RowsRead {
        RowsRead::Points(match self {
            ServedSpan::Range(range) => return RowsRead::window(range, window),
            ServedSpan::Runs(runs) => runs.read(window),
            ServedSpan::Kept(rows) => PointRead::At(rows.positions.slice(window)),
        })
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
            ServedSpan::Runs(runs) => ServedSpan::of_runs(runs.cut(piece).0),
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

/// The fewest rows the runs a read touches average, their whole lengths
/// counted, for it to take each whole ([`PointRead::of_runs`]). Shorter
/// runs are read at their positions ([`PointRead::At`]), where a probe
/// reads the rows of every run in one chunk in one batch, while a read of
/// each run whole costs a probe call a run. Measured over objects of 4 to
/// 4,000 subjects each, spread through their predicate: whole reads were
/// slower at 4 and 8 rows a run, about as fast at 16 and 32, and 1.3 to 3
/// times as fast from 64.
const WHOLE_RUN_MIN_ROWS: usize = 64;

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

    /// How a read takes rows `window` (positions in these rows): the runs
    /// it touches, cut to it, each whole or at their positions by the
    /// runs' whole lengths ([`PointRead::of_runs`]).
    fn read(&self, window: Range<usize>) -> PointRead {
        let (cut, touched) = self.cut(window);
        PointRead::of_runs(cut, touched)
    }

    /// Rows `window` (positions in these rows) as runs of the index, beside
    /// how many rows the runs it touches hold whole.
    fn cut(&self, window: Range<usize>) -> (Vec<Range<u64>>, usize) {
        let (mut cut, mut touched, mut at) = (Vec::new(), 0, 0);
        for run in &self.runs {
            let rows = (run.end - run.start) as usize;
            let (from, to) = (window.start.max(at), window.end.min(at + rows));
            if from < to {
                cut.push(run.start + (from - at) as u64..run.start + (to - at) as u64);
                touched += rows;
            }
            at += rows;
            if at >= window.end {
                break;
            }
        }
        (cut, touched)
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
/// the view's span ([`ServedSpan::read`]). Kept rows and the runs a keep's
/// searches found are read point by point whatever their count, and so is a
/// range within the point-read cap ([`point_sized`]) ([`PointRead`]); a
/// wider range is read by one Vortex read, a slice of the component in
/// memory and a scan of the child's range on file. A window of a range is
/// read as the whole range is, so every window of a stream of it reads
/// alike.
pub(crate) enum RowsRead {
    /// Rows a point read takes.
    Points(PointRead),
    /// Rows of a range a Vortex read takes.
    VortexRange(Range<u64>),
}

impl RowsRead {
    /// How a read takes rows `window` (positions in it) of the range
    /// `range`: as the whole range is read.
    fn window(range: &Range<u64>, window: Range<usize>) -> Self {
        let rows = range.start + window.start as u64..range.start + window.end as u64;
        if point_sized(range.end - range.start) {
            RowsRead::Points(PointRead::Run(rows))
        } else {
            RowsRead::VortexRange(rows)
        }
    }
}

/// The rows of the index a point read takes through its probes
/// ([`RowsRead::Points`]), in the index's order: runs of the index, each
/// read whole, where a probe reads a run's rows in one pass (a chunk
/// unpacked, a dictionary's values decoded, once for the run), or rows at
/// their positions: those a keep or a chained match tested and kept, which
/// are not contiguous, and those of runs too short to read one by one.
#[derive(Clone)]
pub(crate) enum PointRead {
    /// Rows at these positions of the index (ascending): kept rows, or
    /// the rows of short runs.
    At(Buffer<u64>),
    /// One run of the index: a range within the point-read cap, or a window
    /// of one.
    Run(Range<u64>),
    /// Runs of the index (ascending, disjoint, none empty): those a keep's
    /// searches found, or a window of them.
    Runs(Vec<Range<u64>>),
}

impl PointRead {
    /// A read of `runs` (ascending, disjoint, none empty), cut from runs
    /// that hold `touched` rows whole: each run whole where those average
    /// at least [`WHOLE_RUN_MIN_ROWS`] rows, or there is one, else their
    /// rows at their positions. A window straddling two long runs reads
    /// them whole however short it cuts them; one over short runs reads
    /// their rows at their positions however long the span's other runs.
    fn of_runs(runs: Vec<Range<u64>>, touched: usize) -> Self {
        if runs.len() > 1 && touched / WHOLE_RUN_MIN_ROWS < runs.len() {
            PointRead::At(positions_of(&runs))
        } else {
            PointRead::Runs(runs)
        }
    }

    /// How many rows these are.
    pub(crate) fn len(&self) -> usize {
        match self {
            PointRead::At(positions) => positions.len(),
            PointRead::Run(run) => (run.end - run.start) as usize,
            PointRead::Runs(runs) => runs.iter().map(|run| (run.end - run.start) as usize).sum(),
        }
    }

    /// The runs of the index these rows are, each read whole; `None` for
    /// kept rows.
    pub(crate) fn runs(&self) -> Option<&[Range<u64>]> {
        match self {
            PointRead::At(_) => None,
            PointRead::Run(run) => Some(std::slice::from_ref(run)),
            PointRead::Runs(runs) => Some(runs),
        }
    }

    /// The rows' positions in the index, in order: kept rows' own (shared),
    /// or a run's or runs' rows listed ([`positions_of`]).
    pub(crate) fn positions(&self) -> Buffer<u64> {
        match self {
            PointRead::At(positions) => positions.clone(),
            PointRead::Run(run) => positions_of(std::slice::from_ref(run)),
            PointRead::Runs(runs) => positions_of(runs),
        }
    }

    /// These rows in batches of `batch_rows` (not zero), in order, each of
    /// that many rows but the last ([`batch_ranges`]): kept rows' positions
    /// shared, a run cut where the batches end, and runs cut there in one
    /// walk over them, where cutting each batch from the runs would walk
    /// them again a batch, each batch of runs read whole or at their
    /// positions by the lengths of the runs it touches
    /// ([`PointRead::of_runs`]).
    #[cfg(any(test, feature = "file-io"))]
    pub(crate) fn batches(self, batch_rows: usize) -> Vec<PointRead> {
        assert!(batch_rows > 0, "batches of no rows");
        match self {
            PointRead::At(positions) => batch_ranges(positions.len(), batch_rows)
                .map(|batch| PointRead::At(positions.slice(batch)))
                .collect(),
            PointRead::Run(run) => batch_ranges((run.end - run.start) as usize, batch_rows)
                .map(|batch| {
                    PointRead::Run(run.start + batch.start as u64..run.start + batch.end as u64)
                })
                .collect(),
            PointRead::Runs(runs) => {
                let mut batches = Vec::new();
                let (mut batch, mut touched) = (Vec::new(), 0);
                let mut left = batch_rows as u64;
                for mut run in runs {
                    let rows = (run.end - run.start) as usize;
                    while !run.is_empty() {
                        let end = run.end.min(run.start + left);
                        batch.push(run.start..end);
                        touched += rows;
                        left -= end - run.start;
                        run.start = end;
                        if left == 0 {
                            let cut = std::mem::take(&mut batch);
                            batches.push(PointRead::of_runs(cut, std::mem::take(&mut touched)));
                            left = batch_rows as u64;
                        }
                    }
                }
                if !batch.is_empty() {
                    batches.push(PointRead::of_runs(batch, touched));
                }
                batches
            }
        }
    }

    /// Notes a read that takes these rows' runs whole
    /// (`ServedRunsRead`): kept rows, and no rows, note nothing.
    #[cfg(feature = "file-io")]
    #[inline]
    pub(crate) fn observe_runs(&self) {
        observe!(
            when self.len() > 0 && self.runs().is_some(),
            ServedRunsRead {
                runs: self.runs().map_or(0, <[Range<u64>]>::len),
                rows: self.len(),
            }
        );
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

    /// The point read a read of a span takes ([`ServedSpan::read`]).
    fn point_read(span: &ServedSpan, window: Range<usize>) -> PointRead {
        match span.read(window) {
            RowsRead::Points(read) => read,
            RowsRead::VortexRange(range) => panic!("{range:?} read by Vortex"),
        }
    }

    /// A read of runs takes them whole, cut to its window; a read of a
    /// range within the point-read cap takes its window as one run; kept
    /// rows are read at their positions.
    #[test]
    #[allow(
        clippy::single_range_in_vec_init,
        reason = "a read's runs are a list of ranges, and a read inside one run holds just one"
    )]
    fn a_span_reads_runs_whole_and_kept_rows_at_their_positions() {
        let runs = ServedSpan::of_runs([300..500, 2_000..4_000, 4_100..4_200, 6_000..9_500]);
        let read = point_read(&runs, 100..2_500);
        let cut = [400..500, 2_000..4_000, 4_100..4_200, 6_000..6_200];
        assert_eq!(read.runs(), Some(&cut[..]));
        assert_eq!(read.len(), 2_400);
        let inside = point_read(&runs, 500..900);
        assert_eq!(inside.runs(), Some(&[2_300..2_700][..]), "inside a run");
        assert_eq!(point_read(&runs, 0..0).runs(), Some(&[][..]), "no rows");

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

    /// Runs averaging fewer than [`WHOLE_RUN_MIN_ROWS`] rows are read at
    /// their positions, where the rows of several runs in one chunk are
    /// read in one batch; at that average they are read whole, however a
    /// window cuts them, and a window inside one run reads it whole however
    /// short.
    #[test]
    #[allow(
        clippy::single_range_in_vec_init,
        reason = "a read's runs are a list of ranges, and a window inside one run holds just one"
    )]
    fn short_runs_read_at_their_positions() {
        let short = ServedSpan::of_runs([3..5, 20..40, 41..42, 60..95]);
        let read = point_read(&short, 1..25);
        assert_eq!(read.runs(), None, "runs of 6 rows on average");
        let cut = positions_of(&[4..5, 20..40, 41..42, 60..62]);
        assert_eq!(read.positions().as_slice(), cut.as_slice());
        assert_eq!(
            point_read(&short, 5..9).runs(),
            Some(&[23..27][..]),
            "one run"
        );

        let rows = WHOLE_RUN_MIN_ROWS as u64;
        let long = ServedSpan::of_runs([0..rows, 2 * rows..3 * rows]);
        let both = 2 * WHOLE_RUN_MIN_ROWS;
        assert_eq!(
            point_read(&long, 0..both).runs(),
            Some(&[0..rows, 2 * rows..3 * rows][..]),
            "runs of the fewest rows read whole"
        );
        assert_eq!(
            point_read(&long, both / 2 - 2..both / 2 + 2).runs(),
            Some(&[rows - 2..rows, 2 * rows..2 * rows + 2][..]),
            "a window cutting them short"
        );
        let fewer = ServedSpan::of_runs([0..rows - 1, 2 * rows..3 * rows]);
        assert_eq!(point_read(&fewer, 0..both - 1).runs(), None, "a row fewer");
    }

    /// A span whose run of 100 times [`WHOLE_RUN_MIN_ROWS`] rows comes
    /// before 20 runs of 2 rows: its runs average past the fewest rows.
    fn mixed_runs() -> ServedSpan {
        let long = 100 * WHOLE_RUN_MIN_ROWS as u64;
        let short = (0..20).map(|i| 2 * long + 10 * i..2 * long + 10 * i + 2);
        ServedSpan::of_runs(std::iter::once(0..long).chain(short))
    }

    /// A window decides by the runs it touches, their whole lengths
    /// counted: over the short runs of a span whose runs average past
    /// [`WHOLE_RUN_MIN_ROWS`], it reads their rows at their positions.
    #[test]
    fn a_window_decides_by_the_runs_it_touches() {
        let (span, long) = (mixed_runs(), 100 * WHOLE_RUN_MIN_ROWS);
        let short = point_read(&span, long..long + 40);
        assert_eq!(short.runs(), None, "the short runs");
        assert_eq!(short.len(), 40);
        assert_eq!(
            point_read(&span, long - 1..long + 2).runs().map(<[_]>::len),
            Some(2),
            "a long run's end"
        );
        assert_eq!(
            point_read(&span, 0..long + 40).runs().map(<[_]>::len),
            Some(21),
            "every run"
        );
    }

    /// The batches of a read of runs decide by the runs each touches: those
    /// of a long run read it whole, those of short runs at their positions.
    #[test]
    fn batches_decide_by_the_runs_they_touch() {
        let (span, long) = (mixed_runs(), 100 * WHOLE_RUN_MIN_ROWS);
        // Batches of half the long run and the rows of 5 short runs.
        let batches = point_read(&span, 0..long + 40).batches((long + 10) / 2);
        let wholes: Vec<_> = batches
            .iter()
            .map(|batch| batch.runs().map(<[_]>::len))
            .collect();
        assert_eq!(
            wholes,
            [Some(1), Some(6), None],
            "a long run's batch, its end beside 5 short runs, then short runs"
        );
        let rows: Vec<u64> = batches
            .iter()
            .flat_map(|batch| batch.positions().to_vec())
            .collect();
        assert_eq!(
            rows,
            positions_of(point_read(&span, 0..long + 40).runs().unwrap()).to_vec()
        );
    }

    /// A point read in batches of any size holds its rows once, in order,
    /// every batch but the last as many as asked: kept rows' positions,
    /// and a run's and runs' rows cut where the batches end, no run empty.
    #[test]
    #[allow(
        clippy::single_range_in_vec_init,
        reason = "a batch's runs are a list of ranges, and the last batch across runs holds just one"
    )]
    fn point_reads_batch_their_rows_in_order() {
        let reads = [
            (
                "kept rows",
                PointRead::At(Buffer::from(vec![1, 4, 9, 16, 25, 36, 49])),
            ),
            ("a run", PointRead::Run(10..30)),
            ("runs", PointRead::Runs(vec![3..5, 20..40, 41..42, 60..95])),
            ("no rows", PointRead::Runs(Vec::new())),
        ];
        for (shape, read) in reads {
            let positions = read.positions().to_vec();
            assert_eq!(positions.len(), read.len(), "{shape}");
            for batch_rows in [1, 2, 3, 7, read.len().max(1), read.len() + 5] {
                let tag = format!("{shape} in batches of {batch_rows}");
                let batches = read.clone().batches(batch_rows);
                assert_eq!(batches.len(), read.len().div_ceil(batch_rows), "{tag}");
                let rows: Vec<u64> = (batches.iter())
                    .flat_map(|batch| batch.positions().to_vec())
                    .collect();
                assert_eq!(rows, positions, "{tag}");
                for (n, batch) in batches.iter().enumerate() {
                    let left = read.len() - n * batch_rows;
                    assert_eq!(batch.len(), left.min(batch_rows), "{tag}: batch {n}");
                    let runs = batch.runs().unwrap_or_default();
                    assert!(runs.iter().all(|run| !run.is_empty()), "{tag}: {runs:?}");
                }
            }
        }
        let long = WHOLE_RUN_MIN_ROWS as u64;
        let crossing =
            PointRead::Runs(vec![0..long, 2 * long..3 * long]).batches(long as usize + 1);
        assert_eq!(
            crossing[0].runs(),
            Some(&[0..long, 2 * long..2 * long + 1][..]),
            "a batch across runs"
        );
        assert_eq!(crossing[1].runs(), Some(&[2 * long + 1..3 * long][..]));
    }
}
