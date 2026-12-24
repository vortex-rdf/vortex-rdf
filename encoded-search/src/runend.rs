//! Run-end nodes ([`RunEndNode`]): a column stored as the end of each run
//! and the run's value, read and searched run by run. Every search for the
//! run holding a position goes through [`run_from`]; a batched read walks or
//! gallops through the runs between its rows instead
//! ([`RunEndNode::read_indices_into`]).

use crate::node::Node;
use crate::search::{EqSink, partition, search_ascending};
use std::ops::Range;
use std::sync::OnceLock;

/// A batched read whose ends append as they read
/// ([`Node::extends_unzeroed`]) buffers the ends of the runs its indices
/// span, and walks them, when they number at most this many per index
/// ([`RunEndNode::read_indices_into`]). Past that, reading every end costs
/// more than galloping to each index's run. A gallop's step reads one end
/// alone, a walk reads each end once, in bulk, and gallops through them:
/// over 3,278 runs of plain ends, a row every 8 runs cost 168,000
/// instructions galloped and 66,000 walked, and the two met at 128 runs a
/// row; over 60,000 runs of bit-packed ends with patches they met between
/// 256 and 512 (callgrind).
const BUFFERED_RUNS_PER_INDEX: usize = 128;

/// The runs per index a batched read buffers where its ends read into a
/// zeroed tail, each end written twice: the rule measured before ends
/// appended as they read, which no end kind of that sort was measured
/// against since.
const ZEROED_RUNS_PER_INDEX: usize = 4;

/// The runs a batched read whose ends read into a zeroed tail buffers
/// whatever its index count: so few ends cost less to read at once than to
/// search.
const ZEROED_RUNS_MIN: usize = 64;

/// The most runs a batched read buffers: 512 KiB of `u64` ends.
const BUFFERED_RUNS_MAX: usize = 65_536;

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
    /// the rest walked ([`Self::runs_in`]).
    pub(crate) fn read_into(&self, start: usize, out: &mut [u64]) {
        for (run, value) in self.runs_in(start, out.len()) {
            out[run].fill(value);
        }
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
        for (run, value) in self.runs_in(start, len) {
            if value == needle {
                sink.run(base + run.start..base + run.end);
            }
        }
    }

    /// First index whose value is `>= needle`: one search of the window's
    /// run values; requires ascending order.
    pub(crate) fn lower_bound(&self, needle: u64) -> usize {
        let values = &*self.values;
        let (first, span) = self.window_runs();
        let k = search_ascending(span, |k| values.value_at(first + k), needle);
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

    /// The runs that the window `start..start + len` reaches, in order, each
    /// as its offsets in the window and its value: the first run found once,
    /// the rest walked. A run whose end does not pass the window's position
    /// (ends out of order, which only a corrupt file holds) adds no rows, so
    /// no window runs backwards, and ends that no run carries to the window's
    /// end fail the walk.
    ///
    /// # Panics
    /// Panics when the runs end before the window does.
    fn runs_in(&self, start: usize, len: usize) -> impl Iterator<Item = (Range<usize>, u64)> + '_ {
        let (ends, values) = (&*self.ends, &*self.values);
        let (first, last) = (
            (start + self.offset) as u64,
            (start + self.offset + len) as u64,
        );
        let mut run = run_from(ends, 0, first);
        let mut at = first;
        std::iter::from_fn(move || {
            (at < last).then(|| {
                // Ends that stop short of the window's end (a corrupt file's)
                // would leave `at` short of `last` past the last run.
                assert!(
                    run < ends.len(),
                    "corrupt run ends: no run reaches the window's end"
                );
                let end = ends.value_at(run).clamp(at, last);
                // Run positions below `last` fit the window's `usize`.
                let window = (at - first) as usize..(end - first) as usize;
                let item = (window, values.value_at(run));
                at = end;
                run += 1;
                item
            })
        })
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
mod tests {
    use super::*;
    use crate::words::Words;

    fn run_end<'a>(ends: Node<'a>, values: Node<'a>, offset: usize, len: usize) -> Node<'a> {
        Node::RunEnd(RunEndNode::new(ends, values, offset, len))
    }

    /// A batched read walks the ends of the runs its rows span up to 128
    /// runs a row and at most 65,536 runs, and gallops past that: a gallop
    /// costs a search's steps a row, each a read of one end, where a walk
    /// reads each end once, in bulk.
    #[test]
    fn a_batched_read_walks_up_to_128_runs_a_row() {
        assert!(walks_ends(128 * 410, 410, true), "128 runs a row");
        assert!(!walks_ends(128 * 410 + 1, 410, true), "past 128 runs a row");
        assert!(walks_ends(128, 1, true), "a single row's 128 runs");
        assert!(!walks_ends(129, 1, true), "a single row past 128 runs");
        assert!(walks_ends(65_536, 2_000, true), "the most runs walked");
        assert!(
            !walks_ends(65_537, 2_000, true),
            "past the most runs walked"
        );
    }

    /// Ends that append only through a zeroed tail
    /// ([`Node::extends_unzeroed`]) keep the rule measured before the walk
    /// appended its ends unzeroed: up to 4 runs a row, 64 runs whatever the
    /// rows, and at most 65,536 runs.
    #[test]
    fn ends_read_through_a_zeroed_tail_walk_up_to_4_runs_a_row() {
        assert!(walks_ends(4 * 410, 410, false), "4 runs a row");
        assert!(!walks_ends(4 * 410 + 1, 410, false), "past 4 runs a row");
        assert!(walks_ends(64, 1, false), "a single row's 64 runs");
        assert!(!walks_ends(65, 1, false), "a single row past 64 runs");
        assert!(walks_ends(65_536, 20_000, false), "the most runs walked");
        assert!(
            !walks_ends(65_537, 20_000, false),
            "past the most runs walked"
        );
    }

    /// A node walks its ends by how they append: plain ends up to 128 runs
    /// a row, ends behind a dictionary, which append through a zeroed tail,
    /// up to 4.
    #[test]
    fn a_node_walks_its_ends_by_how_they_append() {
        // 1,000 runs of three rows, their ends stored plain and behind a
        // dictionary of themselves.
        let ends: Vec<u64> = (1..=1_000).map(|run| 3 * run).collect();
        let codes: Vec<u16> = (0..1_000).collect();
        let values: Vec<u64> = (0..1_000).collect();
        let plain = RunEndNode::new(
            Node::Primitive(Words::U64(&ends)),
            Node::Primitive(Words::U64(&values)),
            0,
            3_000,
        );
        let behind_dict = RunEndNode::new(
            Node::Dict(crate::dict::DictNode::new(
                Node::Primitive(Words::U16(&codes)),
                Node::Primitive(Words::U64(&ends)),
            )),
            Node::Primitive(Words::U64(&values)),
            0,
            3_000,
        );
        assert!(plain.walks(100 * 4, 4), "plain ends, 100 runs a row");
        assert!(
            !behind_dict.walks(100 * 4, 4),
            "dictionary ends, 100 runs a row"
        );
        assert!(
            behind_dict.walks(4 * 20, 20),
            "dictionary ends, 4 runs a row"
        );
    }

    /// A gallop through a walk's buffered ends finds the first end from a
    /// run on that passes a position, as a step-by-step walk finds it: the
    /// run itself, the next one, one a few doublings away and the last.
    #[test]
    fn a_gallop_finds_the_first_end_past_a_position() {
        let ends = [3u64, 7, 10, 12, 20, 21, 22, 40, 41, 90];
        for from in 0..ends.len() {
            // A walk gallops from the run after one whose end the position
            // reaches, so no earlier end passes it; the last end passes
            // every position.
            let earliest = from.checked_sub(1).map_or(0, |run| ends[run]);
            for pos in earliest..ends[ends.len() - 1] {
                let want = from + ends[from..].iter().take_while(|&&end| end <= pos).count();
                assert_eq!(
                    gallop_past(&ends, from, pos),
                    want,
                    "from {from}, pos {pos}"
                );
            }
        }
    }

    /// Run ends that do not ascend (only a corrupt or crafted file holds
    /// them; Vortex checks their order in debug builds only) never wrap a
    /// count or a read: a run whose end does not pass the window's position
    /// adds no rows.
    /// Run ends that never reach the window's end, under nodes that read
    /// past their length without a bounds check (constant ends and values,
    /// only a corrupt file holds them), fail the walk instead of looping
    /// on the same position forever.
    #[test]
    #[should_panic(expected = "corrupt run ends")]
    fn run_ends_short_of_the_window_panic_rather_than_hang() {
        let n = run_end(
            Node::Constant { value: 3, len: 2 },
            Node::Constant { value: 1, len: 2 },
            5,
            5,
        );
        let mut c = crate::search::Count(0);
        n.eq_into(0, 5, 1, 0, &mut c);
    }

    #[test]
    fn run_ends_out_of_order_count_no_more_than_their_rows() {
        let (ends, values) = ([9u64, 9, 9, 2, 30], [1u64; 5]);
        let n = run_end(
            Node::Primitive(Words::U64(&ends)),
            Node::Primitive(Words::U64(&values)),
            5,
            10,
        );
        let mut c = crate::search::Count(0);
        n.eq_into(0, 10, 1, 0, &mut c);
        assert_eq!(c.0, 10);
        let mut out = [0u64; 10];
        n.read_into(0, &mut out);
        assert_eq!(out, [1; 10]);
    }

    #[test]
    fn runend_offset_clamp() {
        // ends [4, 8, 10] over values [2, 5, 9]; sliced view offset=2 len=6
        // logical rows: positions 2..8 -> [2, 2, 5, 5, 5, 5]
        let ends = Node::Primitive(Words::U64(&[4, 8, 10]));
        let values = Node::Primitive(Words::U64(&[2, 5, 9]));
        let n = run_end(ends, values, 2, 6);
        assert_eq!((n.lower_bound(2), n.upper_bound(2)), (0, 2));
        assert_eq!((n.lower_bound(5), n.upper_bound(5)), (2, 6));
        assert_eq!((n.lower_bound(9), n.upper_bound(9)), (6, 6));
        assert_eq!(n.value_at(0), 2);
        assert_eq!(n.value_at(2), 5);
        assert_eq!(n.value_at(5), 5);
    }

    #[test]
    fn runend_bounds_search_once_and_cross_repeated_values() {
        // ends [2, 3, 6, 7, 9, 12] over values [1, 4, 4, 4, 7, 9]: adjacent
        // runs repeat 4, which a RunEnd may hold although a writer merges
        // them. Logical rows: [1, 1, 4, 4, 4, 4, 4, 7, 7, 9, 9, 9].
        let ends = [2u64, 3, 6, 7, 9, 12];
        let values = [1u64, 4, 4, 4, 7, 9];
        let rows: Vec<u64> = values
            .iter()
            .zip(ends.iter())
            .scan(0u64, |start, (&v, &end)| {
                let run = (*start..end).map(move |_| v);
                *start = end;
                Some(run)
            })
            .flatten()
            .collect();
        // Unsliced, then three windows (one a single run, one ending mid-run).
        for (offset, len) in [(0usize, 12usize), (2, 6), (3, 4), (8, 1), (5, 0)] {
            let n = run_end(
                Node::Primitive(Words::U64(&ends)),
                Node::Primitive(Words::U64(&values)),
                offset,
                len,
            );
            let window = &rows[offset..offset + len];
            for needle in (0..=10).chain([u64::MAX]) {
                let want = (
                    window.partition_point(|&v| v < needle),
                    window.partition_point(|&v| v <= needle),
                );
                assert_eq!(
                    n.bounds(needle),
                    want,
                    "offset {offset} len {len} needle {needle}"
                );
                assert_eq!(
                    (n.lower_bound(needle), n.upper_bound(needle)),
                    want,
                    "offset {offset} len {len} needle {needle}"
                );
            }
        }
    }

    /// A window finds the runs it overlaps when a search first needs them,
    /// then keeps them: a long-lived probe's later searches read the ends
    /// of the needle's own runs only, and a window taken of a searched node
    /// answers for its own rows.
    #[test]
    fn a_window_finds_its_runs_once() {
        use crate::bitpacked::{packed_16, unpacked_by};
        // 2,048 runs of three rows, each valued by its run's number: value
        // `v` holds rows `3v..3v + 3`.
        let runs = 2_048u32;
        let ends: Vec<u32> = (1..=runs).map(|run| 3 * run).collect();
        let values: Vec<u64> = (0..u64::from(runs)).collect();
        let mut words = Vec::new();
        let column = run_end(
            Node::BitPacked(packed_16(&ends, &mut words)),
            Node::Primitive(Words::U64(&values)),
            0,
            3 * runs as usize,
        );
        // Rows 1,000..4,000: value `v` holds window rows `3v - 1,000` on.
        let node = Node::window(column, 1_000, 3_000).expect("a window of the runs");
        let first = unpacked_by(|| assert_eq!(node.bounds(500), (500, 503)));
        for (needle, want) in [(500, (500, 503)), (334, (2, 5)), (1_332, (2_996, 2_999))] {
            let later = unpacked_by(|| assert_eq!(node.bounds(needle), want));
            // The ends of the needle's first run and of the run past it.
            assert_eq!(later, 2, "needle {needle}");
            assert!(first > later, "the first search finds the window's runs");
        }
        assert_eq!(unpacked_by(|| assert_eq!(node.lower_bound(700), 1_100)), 1);
        assert_eq!(unpacked_by(|| assert_eq!(node.upper_bound(700), 1_103)), 1);
        let nested = Node::window(node, 600, 900).expect("a window of the window");
        assert_eq!(nested.bounds(700), (500, 503));
        assert_eq!((nested.lower_bound(0), nested.upper_bound(2_048)), (0, 900));
    }

    /// A bounded search of a run-end column finds the runs its window reaches
    /// with two searches of the ends, then searches their values: a bisection
    /// by position searches the ends again at each of its steps. The bounds
    /// are clipped to the window where the needle's run, or the window's
    /// first or last run, reaches past it.
    #[test]
    fn a_bounded_search_finds_the_runs_of_its_window_once() {
        use crate::bitpacked::{packed_16, unpacked_by};
        // 2,048 runs of three rows, each valued by its run's number: value
        // `v` holds rows `3v..3v + 3`.
        let runs = 2_048u32;
        let ends: Vec<u32> = (1..=runs).map(|run| 3 * run).collect();
        let values: Vec<u64> = (0..u64::from(runs)).collect();
        let mut words = Vec::new();
        let probe = crate::SortedProbe {
            root: run_end(
                Node::BitPacked(packed_16(&ends, &mut words)),
                Node::Primitive(Words::U64(&values)),
                0,
                3 * runs as usize,
            ),
        };
        // A search of the ends reads at most 12 of them (2,048 runs), and
        // each bound one more.
        let most = 2 * 12 + 2;
        for (window, needle, want) in [
            (1_000..4_000, 500, (1_500, 1_503)),
            (1_000..4_000, 333, (1_000, 1_002)),
            (1_000..4_000, 1_333, (3_999, 4_000)),
            (1_000..4_000, 0, (1_000, 1_000)),
            (1_000..4_000, 2_000, (4_000, 4_000)),
            (6_000..6_001, 2_000, (6_000, 6_001)),
            (0..6_144, 2_047, (6_141, 6_144)),
            (5..5, 1, (5, 5)),
        ] {
            let reads = unpacked_by(|| {
                assert_eq!(
                    probe.bounds_in(window.clone(), needle),
                    want,
                    "window {window:?}, needle {needle}"
                );
            });
            assert!(
                reads <= most,
                "window {window:?}, needle {needle}: {reads} reads of the ends"
            );
        }
    }

    /// Reads that walk the buffered ends ([`walks_ends`]) find each row's
    /// run whether rows share runs, sit in adjacent runs, skip dozens or
    /// come in clumps far apart, each value the row's own, at an offset and
    /// shifted by a base offset.
    #[test]
    fn walked_reads_find_each_rows_run() {
        // 3,000 runs of three rows, each valued by its run's number, their
        // ends stored as plain words and as the sequence they are.
        let runs = 3_000u64;
        let ends: Vec<u64> = (1..=runs).map(|run| 3 * run).collect();
        let values: Vec<u64> = (0..runs).collect();
        let sequence = Node::Sequence {
            base: 3,
            multiplier: 3,
            len: runs as usize,
        };
        for ends in [Node::Primitive(Words::U64(&ends)), sequence] {
            let node = run_end(
                ends,
                Node::Primitive(Words::U64(&values)),
                2,
                3 * runs as usize - 2,
            );
            let last = node.len() - 1;
            let lists: [(&str, Vec<usize>); 4] = [
                ("every row", (0..=last).collect()),
                ("every 3rd row", (0..=last).step_by(3).collect()),
                ("every 100th row", (0..=last).step_by(100).collect()),
                ("clumps", vec![5, 6, 7, 300, 301, 302, 303, 1_200, 1_500]),
            ];
            for (shape, indices) in &lists {
                for base_offset in [0, 1] {
                    let indices: Vec<usize> = indices
                        .iter()
                        .copied()
                        .filter(|&index| index + base_offset <= last)
                        .collect();
                    // Row `i`, shifted by the base offset, sits at stored
                    // position `i + 2`, three rows a run: run `(i + 2) / 3`.
                    let run = |index: usize| (index + base_offset).div_ceil(3);
                    let span = run(indices[indices.len() - 1]) - run(indices[0]) + 1;
                    let Node::RunEnd(runs) = &node else {
                        unreachable!("a run-end node")
                    };
                    assert!(runs.walks(span, indices.len()), "{shape} walks");
                    let mut out = vec![0u64; indices.len()];
                    node.read_indices_into(&indices, base_offset, &mut out);
                    let want: Vec<u64> = indices
                        .iter()
                        .map(|&index| node.value_at(base_offset + index))
                        .collect();
                    assert_eq!(out, want, "{shape}, base offset {base_offset}");
                }
            }
        }
    }

    /// Reads sparse over a run-end column's runs take the galloping search
    /// from the previous row's run rather than the walk over every end
    /// between the first row and the last: a list spanning more runs than
    /// [`BUFFERED_RUNS_PER_INDEX`] per row read, or more than
    /// [`BUFFERED_RUNS_MAX`] runs ([`walks_ends`]). Each
    /// value is the row's own, for adjacent rows, repeated ones, jumps across
    /// thousands of runs and the column's last row, at an offset and shifted
    /// by a base offset.
    #[test]
    fn sparse_run_end_reads_find_each_rows_run() {
        // 100,000 runs of three rows, each valued by its run's number.
        let runs = 100_000u64;
        let ends: Vec<u64> = (1..=runs).map(|run| 3 * run).collect();
        let values: Vec<u64> = (0..runs).collect();
        let node = run_end(
            Node::Primitive(Words::U64(&ends)),
            Node::Primitive(Words::U64(&values)),
            2,
            3 * runs as usize - 2,
        );
        let last = node.len() - 1;
        let lists: [(&str, Vec<usize>); 3] = [
            // About 300 rows over every run: some 333 runs a row.
            ("every 997th row", (0..=last).step_by(997).collect()),
            // Ten rows over every run, the first ones in adjacent runs.
            (
                "a few rows",
                vec![0, 1, 2, 3, 3, 3, 4, 10_000, 10_001, last - 4, last],
            ),
            // 30,000 rows, under four runs a row, over 70,000 runs.
            ("every 7th row", (0..210_000).step_by(7).collect()),
        ];
        for (shape, indices) in &lists {
            for base_offset in [0, 1] {
                let indices: Vec<usize> = indices
                    .iter()
                    .copied()
                    .filter(|&index| index + base_offset <= last)
                    .collect();
                // Row `i`, shifted by the base offset, sits at stored
                // position `i + 2`, three rows a run: run `(i + 2) / 3`.
                let run = |index: usize| (index + base_offset).div_ceil(3);
                let span = run(indices[indices.len() - 1]) - run(indices[0]) + 1;
                let Node::RunEnd(runs) = &node else {
                    unreachable!("a run-end node")
                };
                assert!(!runs.walks(span, indices.len()), "{shape} gallops");
                let mut out = vec![0u64; indices.len()];
                node.read_indices_into(&indices, base_offset, &mut out);
                let want: Vec<u64> = indices
                    .iter()
                    .map(|&index| node.value_at(base_offset + index))
                    .collect();
                assert_eq!(out, want, "{shape}, base offset {base_offset}");
            }
        }
    }
}
