//! Run-end nodes ([`RunEndNode`]): a column stored as the end of each run
//! and the run's value, read and searched run by run. Every search for the
//! run holding a position goes through [`run_from`]; a batched read walks or
//! gallops through the runs between its rows instead
//! ([`RunEndNode::read_indices_into`]).

use crate::node::{FL_CHUNK, Node};
use crate::search::{EqSink, partition, search_ascending};
use std::ops::Range;
use std::sync::OnceLock;

/// Maximum runs per index to buffer when ends append directly. For sparser
/// reads, gallop to each requested run instead of reading all the ends.
const BUFFERED_RUNS_PER_INDEX: usize = 128;

/// Use a smaller budget when the buffer must be zeroed before filling it.
const ZEROED_RUNS_PER_INDEX: usize = 4;

/// The runs a batched read whose ends read into a zeroed tail buffers
/// whatever its index count: so few ends cost less to read at once than to
/// search.
const ZEROED_RUNS_MIN: usize = 64;

/// The most runs a batched read buffers: 512 KiB of `u64` ends.
const BUFFERED_RUNS_MAX: usize = 65_536;

/// The runs a window's walk reads one by one before it reads blocks of them
/// ([`RunEndNode::each_run_in`]): so few cost less than a block does.
const WALKED_RUNS: usize = 2;

/// The runs in the first block that a window's walk reads and in the largest
/// that it doubles them to ([`RunEndNode::each_run_from`]).
const FIRST_BLOCK: usize = 8;
const LARGEST_BLOCK: usize = 64;

/// How many of its largest blocks a window's walk must have left to go on by
/// the chunk ([`RunEndNode::each_run_by_chunk`]): for fewer runs, whole chunks
/// and the buffers for them cost more than they save.
const CHUNKED_BLOCKS: usize = 4;

/// The rows of a run that a bulk read writes at once
/// ([`RunEndNode::read_into`]): a write of a fixed size costs less than a fill
/// of any length, and a column of short runs holds little else.
const ROWS_AT_ONCE: usize = 8;

/// Whether a batched read of `indices` rows spanning `span_runs` runs walks
/// their ends, read at once, rather than gallop from each row's run to the
/// next ([`RunEndNode::read_indices_into`]): where the ends append as they
/// read (`unzeroed`), at most [`BUFFERED_RUNS_PER_INDEX`] runs a row; where
/// they read into a zeroed tail, at most [`ZEROED_RUNS_PER_INDEX`] a row
/// or [`ZEROED_RUNS_MIN`] in all; never more than [`BUFFERED_RUNS_MAX`].
fn walks_ends(span_runs: usize, indices: usize, unzeroed: bool) -> bool {
    let buffered = if unzeroed {
        indices
            .saturating_mul(BUFFERED_RUNS_PER_INDEX)
            .min(BUFFERED_RUNS_MAX)
    } else {
        indices
            .saturating_mul(ZEROED_RUNS_PER_INDEX)
            .clamp(ZEROED_RUNS_MIN, BUFFERED_RUNS_MAX)
    };
    span_runs <= buffered
}

/// `vortex.runend`: `ends` holds the end of each run, ascending and
/// exclusive, in the runs' own positions, and `values` each run's value.
/// The node reads the `len` positions from `offset`: a sliced RunEnd keeps
/// its full children.
pub(crate) struct RunEndNode<'a> {
    ends: Box<Node<'a>>,
    values: Box<Node<'a>>,
    offset: usize,
    len: usize,
    /// The runs the window overlaps, found when a search first needs them,
    /// then kept ([`Self::window_runs`]): a long-lived owned probe over a
    /// window of many runs searches its ends for them once.
    runs: OnceLock<(usize, usize)>,
}

impl<'a> RunEndNode<'a> {
    pub(crate) fn new(ends: Node<'a>, values: Node<'a>, offset: usize, len: usize) -> Self {
        Self {
            ends: Box::new(ends),
            values: Box::new(values),
            offset,
            len,
            runs: OnceLock::new(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// This node's positions `start..start + len`, which it holds, as a
    /// node of their own: the offset moves and the children stay, as a
    /// sliced RunEnd keeps its full children, and the window finds its own
    /// runs ([`Self::window_runs`]).
    pub(crate) fn window(self, start: usize, len: usize) -> Self {
        debug_assert!(start + len <= self.len, "a window the node holds");
        Self {
            offset: self.offset + start,
            len,
            runs: OnceLock::new(),
            ..self
        }
    }

    /// Exact value at `i`; requires `i < self.len()` but no sortedness.
    pub(crate) fn value_at(&self, i: usize) -> u64 {
        let run = run_from(&self.ends, 0, (i + self.offset) as u64);
        self.values.value_at(run)
    }

    /// The values at `start..start + out.len()`: the first run found once,
    /// the rest walked ([`Self::each_run_in`]). Each run is written
    /// [`ROWS_AT_ONCE`] rows at a time, past its own last one where the window
    /// has room: the runs after it overwrite the surplus, as they fill the
    /// window.
    pub(crate) fn read_into(&self, start: usize, out: &mut [u64]) {
        self.each_run_in(start, out.len(), |run, value| {
            let mut at = run.start;
            while at < run.end {
                match out[at..].first_chunk_mut::<ROWS_AT_ONCE>() {
                    Some(rows) => *rows = [value; ROWS_AT_ONCE],
                    None => return out[at..run.end].fill(value),
                }
                at += ROWS_AT_ONCE;
            }
        });
    }

    /// The values at `start..start + len`, appended to `out` a run at a
    /// time: the runs [`Self::read_into`] fills, in their order. A run of up to
    /// [`ROWS_AT_ONCE`] rows is appended as so many, where the window has room,
    /// and its surplus cut off.
    pub(crate) fn extend_into(&self, start: usize, len: usize, out: &mut Vec<u64>) {
        self.each_run_in(start, len, |run, value| {
            let end = out.len() + run.len();
            if run.len() <= ROWS_AT_ONCE && run.start + ROWS_AT_ONCE <= len {
                out.extend_from_slice(&[value; ROWS_AT_ONCE]);
                out.truncate(end);
            } else {
                out.resize(end, value);
            }
        });
    }

    /// The values at ascending `indices`, each shifted by `base_offset`, into
    /// `out`, as [`Node::read_indices_into`] reads them. The first and last
    /// indices' runs are found once; the runs between are walked through
    /// their ends, read into one buffer, when they are few for the indices
    /// read and the way the ends append ([`Self::walks`]), and galloped
    /// through otherwise.
    pub(crate) fn read_indices_into(&self, indices: &[usize], base_offset: usize, out: &mut [u64]) {
        let (Some(&first), Some(&last)) = (indices.first(), indices.last()) else {
            return;
        };
        let ends = &*self.ends;
        let shift = self.offset + base_offset;
        let (first_pos, last_pos) = ((shift + first) as u64, (shift + last) as u64);
        let first_run = run_from(ends, 0, first_pos);
        let first_end = ends.value_at(first_run);
        if last_pos < first_end {
            out.fill(self.values.value_at(first_run));
            return;
        }
        let last_run = run_from(ends, first_run + 1, last_pos);
        let span_runs = last_run - first_run + 1;
        if self.walks(span_runs, indices.len()) {
            self.read_walking(indices, shift, first_run, span_runs, out);
        } else {
            self.read_galloping(indices, shift, first_run, last_run, out);
        }
    }

    /// Whether a batched read of `indices` rows spanning `span_runs` of the
    /// node's runs walks their ends ([`walks_ends`]), by how its ends append
    /// ([`Node::extends_unzeroed`]).
    fn walks(&self, span_runs: usize, indices: usize) -> bool {
        walks_ends(span_runs, indices, self.ends.extends_unzeroed())
    }

    /// [`Self::read_indices_into`] by walking the ends of the `span_runs`
    /// runs from `first_run`, read into one buffer as they decode, never
    /// zeroed first: from each index's run the next index's is galloped to
    /// ([`gallop_past`]), each run an index reaches noted once, and the
    /// noted runs' values read in one batch, straight into `out` when every
    /// index has a run of its own.
    fn read_walking(
        &self,
        indices: &[usize],
        shift: usize,
        first_run: usize,
        span_runs: usize,
        out: &mut [u64],
    ) {
        let mut ends = Vec::with_capacity(span_runs);
        self.ends.extend_into(first_run, span_runs, &mut ends);
        let mut hit_runs: Vec<usize> = Vec::with_capacity(indices.len().min(span_runs));
        // Until the values replace it, each index's slot holds the place of
        // its run among the noted ones.
        let mut r = 0usize;
        for (o, &index) in out.iter_mut().zip(indices) {
            let pos = (shift + index) as u64;
            if ends[r] <= pos {
                r = gallop_past(&ends, r + 1, pos);
            }
            if hit_runs.last() != Some(&r) {
                hit_runs.push(r);
            }
            *o = (hit_runs.len() - 1) as u64;
        }
        if hit_runs.len() == out.len() {
            self.values.read_indices_into(&hit_runs, first_run, out);
        } else {
            let mut hit_values = vec![0u64; hit_runs.len()];
            self.values
                .read_indices_into(&hit_runs, first_run, &mut hit_values);
            for o in out.iter_mut() {
                *o = hit_values[*o as usize];
            }
        }
    }

    /// [`Self::read_indices_into`] by galloping from each index's run to the
    /// next index's, among the runs `first_run..=last_run`: an adjacent or
    /// nearby run costs a few probes, where a bisection would search every
    /// run left.
    fn read_galloping(
        &self,
        indices: &[usize],
        shift: usize,
        first_run: usize,
        last_run: usize,
        out: &mut [u64],
    ) {
        let (ends, values) = (&*self.ends, &*self.values);
        let mut run = first_run;
        let mut run_end = ends.value_at(run);
        let mut run_value = values.value_at(run);
        for (o, &index) in out.iter_mut().zip(indices) {
            let pos = (shift + index) as u64;
            if pos >= run_end {
                let mut lo = run + 1;
                let mut step = 1usize;
                let mut hi = (lo + step).min(last_run);
                while hi < last_run && ends.value_at(hi) <= pos {
                    lo = hi + 1;
                    step <<= 1;
                    hi = (lo + step).min(last_run);
                }
                run = lo + partition(hi + 1 - lo, |r| ends.value_at(lo + r) <= pos);
                run_end = ends.value_at(run);
                run_value = values.value_at(run);
            }
            *o = run_value;
        }
    }

    /// The values at `start..start + len` equal to `needle`, into `sink` as
    /// the offsets `base + k`, a run at a time.
    pub(crate) fn eq_into<S: EqSink>(
        &self,
        start: usize,
        len: usize,
        needle: u64,
        base: usize,
        sink: &mut S,
    ) {
        self.each_run_in(start, len, |run, value| {
            if value == needle {
                sink.run(base + run.start..base + run.end);
            }
        });
    }

    /// First index whose value is `>= needle`: one search of the window's
    /// run values; requires ascending order.
    pub(crate) fn lower_bound(&self, needle: u64) -> usize {
        self.lower_bound_by(needle, |value| value)
    }

    /// [`Self::lower_bound`] among the values `value_of` makes of the runs'
    /// stored values, as [`Self::bounds`] takes them: the first run holding
    /// a value `>= needle` by one search of the window's runs, the bound
    /// from `ends`. Requires the made values ascending, run by run.
    pub(crate) fn lower_bound_by(&self, needle: u64, value_of: impl Fn(u64) -> u64) -> usize {
        let values = &*self.values;
        let (first, span) = self.window_runs();
        let k = search_ascending(span, |k| value_of(values.value_at(first + k)), needle);
        self.run_start(first + k)
    }

    /// `(lower_bound, upper_bound)` of `needle` among the values
    /// `value_of` makes of the runs' stored values (the stored values
    /// themselves, or the dictionary values a run-end column of codes
    /// names): the needle's first run by one search of the window's runs,
    /// both bounds from `ends`.
    pub(crate) fn bounds(&self, needle: u64, value_of: impl Fn(u64) -> u64) -> (usize, usize) {
        let (first, span) = self.window_runs();
        let (lo, hi) = self.run_bounds(first, span, needle, value_of);
        (self.run_start(lo), self.run_start(hi))
    }

    /// [`Self::bounds`] among the positions `range`, which must not be empty
    /// and must ascend while the node's others need not: the runs the
    /// window reaches, found by two searches of the ends, are searched by
    /// their values, and the bounds clipped to the window, which its first
    /// and last runs may reach past. A bisection by position would search
    /// the ends again at every step.
    pub(crate) fn bounds_in(
        &self,
        range: Range<usize>,
        needle: u64,
        value_of: impl Fn(u64) -> u64,
    ) -> (usize, usize) {
        let ends = &*self.ends;
        let first = run_from(ends, 0, (self.offset + range.start) as u64);
        let last = run_from(ends, first, (self.offset + range.end - 1) as u64);
        // Ends that no run carries to the window's end (a corrupt file's)
        // leave the runs they lack out of the search.
        let span = (last + 1).min(ends.len()).saturating_sub(first);
        let (lo, hi) = self.run_bounds(first, span, needle, value_of);
        let clip = |run: usize| self.run_start(run).clamp(range.start, range.end);
        (clip(lo), clip(hi))
    }

    /// Among the `span` runs from `first`, whose values (as `value_of`
    /// makes them) ascend, the first run holding a value `>= needle` and the
    /// first holding one `> needle` (`first + span` where none does), by one
    /// search of their values.
    fn run_bounds(
        &self,
        first: usize,
        span: usize,
        needle: u64,
        value_of: impl Fn(u64) -> u64,
    ) -> (usize, usize) {
        let value = |k: usize| value_of(self.values.value_at(first + k));
        let k = search_ascending(span, value, needle);
        // Adjacent runs may repeat a value, so the run past the needle's is
        // searched for unless the next run already holds a larger value.
        let past = if k == span || value(k) != needle {
            k
        } else if k + 1 == span || value(k + 1) > needle {
            k + 1
        } else {
            k + 1 + partition(span - k - 1, |j| value(k + 1 + j) <= needle)
        };
        (first + k, first + past)
    }

    pub(crate) fn collect_kinds(&self, out: &mut Vec<crate::NodeKind>) {
        out.push(crate::NodeKind::RunEnd);
        self.ends.collect_kinds(out);
        self.values.collect_kinds(out);
    }

    /// Hands `each` the runs that the window `start..start + len` reaches, in
    /// order, each as its offsets in the window and its value: the first run
    /// found by one search, the rest walked, the first [`WALKED_RUNS`] one by
    /// one and those past them in blocks ([`Self::each_run_from`]). A run whose
    /// end does not pass the walk's position (ends out of order, which only a
    /// corrupt file holds) adds no rows, so no walk runs backwards, and ends
    /// that no run carries to the window's end fail it.
    ///
    /// # Panics
    /// Panics when the runs end before the window does.
    fn each_run_in(&self, start: usize, len: usize, mut each: impl FnMut(Range<usize>, u64)) {
        if len == 0 {
            return;
        }
        let first = (start + self.offset) as u64;
        let last = first + len as u64;
        let mut at = first;
        // Hands on the run that ends at `end` and returns the rows the window
        // has left past it. Run positions below `last` fit its `usize`.
        let mut reach = move |end: u64, value: u64| {
            let end = end.clamp(at, last);
            each((at - first) as usize..(end - first) as usize, value);
            at = end;
            (last - at) as usize
        };
        let run = run_from(&self.ends, 0, first);
        let mut left = len;
        for run in run..run + WALKED_RUNS {
            self.assert_run(run);
            left = reach(self.ends.value_at(run), self.values.value_at(run));
            if left == 0 {
                return;
            }
        }
        self.each_run_from(run + WALKED_RUNS, last, left, reach);
    }

    /// The rest of a walk ([`Self::each_run_in`]) from run `run` on, for a
    /// window that ends at position `last` and has `left` rows left: blocks of
    /// runs ([`Self::read_block`]) that double from [`FIRST_BLOCK`] runs to
    /// [`LARGEST_BLOCK`], so that a window of few runs reads few ends past its
    /// own. Once [`CHUNKED_BLOCKS`] of the largest are left, by the rows that
    /// the last one held, a walk of runs that a read unpacks by the chunk
    /// ([`Self::unpacks_chunks`]) goes on so ([`Self::each_run_by_chunk`]). Out
    /// of line, so a window of few runs stays small enough to inline into its
    /// callers.
    #[inline(never)]
    fn each_run_from(
        &self,
        run: usize,
        last: u64,
        left: usize,
        mut reach: impl FnMut(u64, u64) -> usize,
    ) {
        // Buffers of its own for the first block: clearing the larger ones
        // costs as much as reading a few runs.
        let (mut ends, mut values) = ([0; FIRST_BLOCK], [0; FIRST_BLOCK]);
        let (mut run, mut left) =
            self.read_block(run, last, left, &mut ends, &mut values, &mut reach);
        if left == 0 {
            return;
        }
        let (mut ends, mut values) = ([0; LARGEST_BLOCK], [0; LARGEST_BLOCK]);
        let (mut size, by_chunk) = (2 * FIRST_BLOCK, self.unpacks_chunks());
        while left > 0 {
            let (ends, values) = (&mut ends[..size], &mut values[..size]);
            let before = left;
            (run, left) = self.read_block(run, last, left, ends, values, &mut reach);
            let many_left = size == LARGEST_BLOCK && left / CHUNKED_BLOCKS >= before - left;
            if many_left && by_chunk {
                return self.each_run_by_chunk(run, last, left, reach);
            }
            size = (2 * size).min(LARGEST_BLOCK);
        }
    }

    /// Whether a read of many runs unpacks their ends or their values a whole
    /// FastLanes chunk at a time ([`Node::unpacks_chunks`]).
    fn unpacks_chunks(&self) -> bool {
        self.ends.unpacks_chunks() || self.values.unpacks_chunks()
    }

    /// The rest of a walk ([`Self::each_run_from`]) of many runs, as blocks
    /// that each end with a FastLanes chunk of them. Ends and values that start
    /// on a chunk, as stores hold them, then unpack each of their chunks once
    /// and whole, where smaller blocks unpack a few positions at a time or the
    /// same chunk over and over. Out of line, so the buffers are reserved only
    /// by the windows that fill them.
    #[inline(never)]
    fn each_run_by_chunk(
        &self,
        mut run: usize,
        last: u64,
        mut left: usize,
        mut reach: impl FnMut(u64, u64) -> usize,
    ) {
        let (mut ends, mut values) = ([0; FL_CHUNK], [0; FL_CHUNK]);
        while left > 0 {
            let size = FL_CHUNK - run % FL_CHUNK;
            let (ends, values) = (&mut ends[..size], &mut values[..size]);
            (run, left) = self.read_block(run, last, left, ends, values, &mut reach);
        }
    }

    /// Reads one block of a walk ([`Self::each_run_from`]): the ends of as many
    /// runs from `run` on as the buffers hold, but no more than the window has
    /// rows left, as a run holds a row at least, then the values of those that
    /// the window reaches. Hands these to `reach`, which returns the rows left
    /// past a run, and returns the run after them and the rows left. Always
    /// inlined: left to the compiler, a window of many runs costs up to 9%
    /// more.
    #[inline(always)]
    fn read_block(
        &self,
        run: usize,
        last: u64,
        mut left: usize,
        ends: &mut [u64],
        values: &mut [u64],
        reach: &mut impl FnMut(u64, u64) -> usize,
    ) -> (usize, usize) {
        self.assert_run(run);
        let size = ends.len().min(left).min(self.ends.len() - run);
        let ends = &mut ends[..size];
        self.ends.read_into(run, ends);
        // Up to the first run to end where the window does or past it.
        let runs = (ends.partition_point(|&end| end < last) + 1).min(size);
        let values = &mut values[..runs];
        self.values.read_into(run, values);
        for (&end, &value) in ends.iter().zip(&*values) {
            left = reach(end, value);
        }
        (run + runs, left)
    }

    /// Requires that the node holds run `run`, which a walk needs to go on:
    /// ends that stop short of the window's end (a corrupt file's) would
    /// leave it no run to read.
    fn assert_run(&self, run: usize) {
        assert!(
            run < self.ends.len(),
            "corrupt run ends: no run reaches the window's end"
        );
    }

    /// The runs overlapping the window `[offset, offset + len)`, as
    /// `(first_run, run_count)`: two searches of the ends, run when a search
    /// first needs them, then kept. Sortedness is asserted for the window
    /// only, so run searches must stay inside these runs: a sliced RunEnd
    /// keeps its full children, whose out-of-window values are in
    /// unspecified order.
    fn window_runs(&self) -> (usize, usize) {
        *self.runs.get_or_init(|| {
            if self.len == 0 {
                return (0, 0);
            }
            let ends = &*self.ends;
            let runs = ends.len();
            // An unsliced node: its last run ends at its length, so every
            // run lies in the window (the ends ascend).
            if self.offset == 0 && runs > 0 && ends.value_at(runs - 1) == self.len as u64 {
                return (0, runs);
            }
            let first = run_from(ends, 0, self.offset as u64);
            let last = run_from(ends, 0, (self.offset + self.len - 1) as u64);
            (first, (last + 1).min(runs) - first)
        })
    }

    /// First row of run `run` in the sliced coordinate space: runs before it
    /// end at `ends[run - 1] - offset`, clamped into `[0, len]` so a moved
    /// offset or a shortened length (a sliced RunEnd keeps its full ends
    /// child) stays in range.
    fn run_start(&self, run: usize) -> usize {
        if run == 0 {
            0
        } else {
            (self.ends.value_at(run - 1) as usize)
                .saturating_sub(self.offset)
                .min(self.len)
        }
    }
}

/// The run holding position `pos` of the runs' own positions, among the runs
/// from `from`: the first whose end passes it. It takes the ends rather than
/// the node: inlined into [`Node::value_at`], a search whose closure held the
/// node made the compiler keep that function's node in a stack slot, which
/// every read then paid for.
fn run_from(ends: &Node<'_>, from: usize, pos: u64) -> usize {
    from + partition(ends.len() - from, |r| ends.value_at(from + r) <= pos)
}

/// The first of `ends` from `from` on that passes `pos`, galloped to:
/// probes a step apart, the step doubling, then a bisection of the last
/// step. A walk's next row lies a few runs on, which this finds in a few
/// compares, where stepping compares every end between and a bisection of
/// all the ends left a dozen. The last of `ends` passes `pos`, as a walk's
/// span ends at the run holding its last row; corrupt ends that do not
/// find the run one past them, which reads no further than the buffer.
#[inline]
fn gallop_past(ends: &[u64], from: usize, pos: u64) -> usize {
    let (mut lo, mut probe, mut step) = (from, from, 1);
    while probe < ends.len() && ends[probe] <= pos {
        lo = probe + 1;
        probe = lo + step;
        step <<= 1;
    }
    lo + ends[lo..probe.min(ends.len())].partition_point(|&end| end <= pos)
}

#[cfg(test)]
mod tests;
