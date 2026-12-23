//! Searches bounded to a window of positions ([`Node::bounds_in`]), which
//! must ascend while the column's other positions need not, as a column
//! sorted per run of a leading key is searched one run at a time. A node
//! that can find the window's own runs or chunks searches those, a
//! dictionary's through its values; any other bisects the window by
//! position.

use crate::node::{Chunk, Node};
use crate::search::{partition, search_ascending_capped};
use std::ops::Range;

impl Node<'_> {
    /// [`Self::bounds`] among the positions `range`, which must ascend while
    /// the others need not; requires `range.end <= self.len()`. A run-end
    /// node, and a dictionary over run-end codes, searches the runs the
    /// window reaches by their values
    /// ([`RunEndNode::bounds_in`](crate::runend::RunEndNode::bounds_in)), a
    /// chunked node the chunks holding the bounds ([`chunked_bounds_in`]),
    /// and a dictionary over chunked codes those chunks through its values
    /// ([`chunked_codes_bounds_in`]).
    pub(crate) fn bounds_in(&self, range: Range<usize>, needle: u64) -> (usize, usize) {
        if range.is_empty() {
            return (range.start, range.start);
        }
        match self {
            Node::RunEnd(runs) => runs.bounds_in(range, needle, |value| value),
            Node::Dict(d) => match (d.runs(), d.chunked_codes()) {
                (Some((runs, value_of)), _) => runs.bounds_in(range, needle, value_of),
                (None, Some((chunks, value_of))) => {
                    chunked_codes_bounds_in(chunks, range, needle, value_of)
                }
                (None, None) => self.bisect_in(range, needle),
            },
            Node::Chunked { chunks, .. } => chunked_bounds_in(chunks, range, needle),
            _ => self.bisect_in(range, needle),
        }
    }

    /// [`Self::bounds_in`] by bisecting the window's positions, reading its
    /// values only: the lower bound's probes cap the needle's rows, and the
    /// upper bound is searched below that cap. [`bisect`]'s search, written
    /// out: through it, each probe reads its node through one more pointer.
    fn bisect_in(&self, range: Range<usize>, needle: u64) -> (usize, usize) {
        let value = |i: usize| self.value_at(range.start + i);
        let (lo, past) = search_ascending_capped(range.len(), value, needle);
        let hi = lo + partition(past - lo, |i| value(lo + i) <= needle);
        (range.start + lo, range.start + hi)
    }
}

/// The bounds of `needle` among the positions `range`, whose values
/// (`value_at`) ascend, by bisecting them: the lower bound's probes cap the
/// needle's rows, and the upper bound is searched below that cap
/// ([`Node::bisect_in`] over values read through a dictionary).
fn bisect(range: Range<usize>, needle: u64, value_at: impl Fn(usize) -> u64) -> (usize, usize) {
    let value = |i: usize| value_at(range.start + i);
    let (lo, past) = search_ascending_capped(range.len(), value, needle);
    let hi = lo + partition(past - lo, |i| value(lo + i) <= needle);
    (range.start + lo, range.start + hi)
}

/// [`Node::bounds_in`] of a [`Node::Chunked`] over the non-empty `range`, by
/// [`chunks_bounds_in`]: each chunk searched by its own bounded search.
fn chunked_bounds_in(chunks: &[Chunk<'_>], range: Range<usize>, needle: u64) -> (usize, usize) {
    chunks_bounds_in(chunks, range, needle, Chunk::last, |node, window| {
        node.bounds_in(window, needle)
    })
}

/// [`Node::bounds_in`] of a dictionary whose codes are the chunks `chunks`
/// over the non-empty `range`, by [`chunks_bounds_in`] with each value read
/// through the dictionary (`value_of`): a chunk of runs searched by its
/// runs' values ([`RunEndNode::bounds_in`](crate::runend::RunEndNode)), any
/// other chunk bisected. A bisection of the window's composed values would
/// search through the chunks' codes at each of its steps.
fn chunked_codes_bounds_in(
    chunks: &[Chunk<'_>],
    range: Range<usize>,
    needle: u64,
    value_of: impl Fn(u64) -> u64,
) -> (usize, usize) {
    let last = |chunk: &Chunk<'_>| value_of(chunk.last());
    chunks_bounds_in(chunks, range, needle, last, |node, window| match node {
        Node::RunEnd(runs) => runs.bounds_in(window, needle, &value_of),
        node => bisect(window, needle, |i| value_of(node.value_at(i))),
    })
}

/// The bounds of `needle` among the non-empty `range` of a column held as
/// `chunks`: each bound searched (`search`, given a chunk's node and the
/// window's positions in it) in the one chunk holding it, found by the last
/// values (`last`) of the chunks the window reaches. Each of those chunks
/// but the last runs on to its end inside the window, so its last value is
/// the window's.
fn chunks_bounds_in<'a>(
    chunks: &[Chunk<'a>],
    range: Range<usize>,
    needle: u64,
    last: impl Fn(&Chunk<'a>) -> u64,
    search: impl Fn(&Node<'a>, Range<usize>) -> (usize, usize),
) -> (usize, usize) {
    let first = partition(chunks.len(), |c| chunks[c].start <= range.start) - 1;
    let end = partition(chunks.len(), |c| chunks[c].start < range.end) - 1;
    let within = |c: usize| {
        let chunk = &chunks[c];
        let from = range.start.saturating_sub(chunk.start);
        let to = (range.end - chunk.start).min(chunk.node.len());
        let (lo, hi) = search(&chunk.node, from..to);
        (chunk.start + lo, chunk.start + hi)
    };
    let low = first + partition(end - first, |k| last(&chunks[first + k]) < needle);
    let high = low + partition(end - low, |k| last(&chunks[low + k]) <= needle);
    let (lo, hi) = within(low);
    if high == low {
        (lo, hi)
    } else {
        (lo, within(high).1)
    }
}

#[cfg(test)]
mod tests {
    use crate::bitpacked::{packed_16, unpacked_by};
    use crate::node::{Chunk, Node};
    use crate::runend::RunEndNode;
    use crate::words::Words;

    /// A bounded search of a chunked column searches only the chunks that
    /// hold its bounds, found by their last values, where a bisection of
    /// the window would read through the chunks' run ends at each step.
    #[test]
    fn a_bounded_search_of_chunks_searches_the_chunks_holding_its_bounds() {
        // Three chunks of 1,024 runs of three rows: the column's run `r`,
        // in chunk `r / 1,024`, holds the value `r` in rows `3r..3r + 3`.
        let ends: Vec<u32> = (1..=1_024).map(|run| 3 * run).collect();
        let values: Vec<Vec<u64>> = (0..3u64)
            .map(|chunk| (1_024 * chunk..1_024 * (chunk + 1)).collect())
            .collect();
        let mut words = [Vec::new(), Vec::new(), Vec::new()];
        let chunks = words
            .iter_mut()
            .zip(&values)
            .enumerate()
            .map(|(chunk, (words, values))| {
                let runs = RunEndNode::new(
                    Node::BitPacked(packed_16(&ends, words)),
                    Node::Primitive(Words::U64(values)),
                    0,
                    3_072,
                );
                Chunk::new(3_072 * chunk, Node::RunEnd(runs))
            })
            .collect();
        let probe = crate::SortedProbe {
            root: Node::Chunked { chunks, len: 9_216 },
        };
        // Each chunk's last value is read once, then kept.
        probe.bounds_in(0..9_216, u64::MAX);
        // A search of a chunk's ends reads at most 11 of them (1,024 runs),
        // and each bound one more: two chunks searched at most.
        let most = 2 * (2 * 11 + 2);
        for (window, needle, want) in [
            (2_000..8_000, 500, (2_000, 2_000)),
            (2_000..8_000, 666, (2_000, 2_001)),
            (2_000..8_000, 1_000, (3_000, 3_003)),
            (2_000..8_000, 1_023, (3_069, 3_072)),
            (2_000..8_000, 1_024, (3_072, 3_075)),
            (2_000..8_000, 2_500, (7_500, 7_503)),
            (2_000..8_000, 2_700, (8_000, 8_000)),
            (3_070..3_074, 1_023, (3_070, 3_072)),
            (3_070..3_074, 1_024, (3_072, 3_074)),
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

    /// A value whose rows run on across chunks takes its lower bound from
    /// the first chunk holding it and its upper bound from the last.
    #[test]
    fn a_bounded_search_spans_the_chunks_a_value_repeats_across() {
        let probe = crate::SortedProbe {
            root: Node::Chunked {
                chunks: vec![
                    Chunk::new(0, Node::Primitive(Words::U32(&[1, 2, 2]))),
                    Chunk::new(3, Node::Primitive(Words::U32(&[2, 2, 2]))),
                    Chunk::new(6, Node::Primitive(Words::U32(&[2, 3, 3]))),
                ],
                len: 9,
            },
        };
        for (window, needle, want) in [
            (0..9, 2, (1, 7)),
            (2..8, 2, (2, 7)),
            (2..6, 2, (2, 6)),
            (0..9, 3, (7, 9)),
            (4..9, 1, (4, 4)),
            (0..9, 4, (9, 9)),
            (5..5, 2, (5, 5)),
        ] {
            assert_eq!(
                probe.bounds_in(window.clone(), needle),
                want,
                "window {window:?}, needle {needle}"
            );
        }
    }

    /// A dictionary whose codes are chunks of runs, as a column read into
    /// memory from a file of several chunks holds them, is searched as its
    /// chunks are: the chunks holding its bounds found by their last values
    /// read through the dictionary, each searched run by run, whole or
    /// within a window. A bisection of the composed values would search a
    /// chunk's run ends again at each of its steps.
    #[test]
    fn a_dictionary_over_chunks_of_runs_searches_the_chunks_holding_its_bounds() {
        use crate::dict::DictNode;
        // Three chunks of 1,024 runs of three rows: the column's run `r`, in
        // chunk `r / 1,024`, holds `10 * r` in rows `3r..3r + 3`, through a
        // dictionary that holds its values out of order: run `r` takes the
        // code `7r mod 3,072`, and code `c` names `10 * (439c mod 3,072)`
        // (439 is 7's inverse mod 3,072).
        let runs = 3_072u64;
        let ends: Vec<u32> = (1..=1_024).map(|run| 3 * run).collect();
        let codes: Vec<Vec<u64>> = (0..3u64)
            .map(|chunk| {
                (1_024 * chunk..1_024 * (chunk + 1))
                    .map(|run| 7 * run % runs)
                    .collect()
            })
            .collect();
        let dictionary: Vec<u64> = (0..runs).map(|code| 10 * (439 * code % runs)).collect();
        let mut words = [Vec::new(), Vec::new(), Vec::new()];
        let chunks = words
            .iter_mut()
            .zip(&codes)
            .enumerate()
            .map(|(chunk, (words, codes))| {
                let runs = RunEndNode::new(
                    Node::BitPacked(packed_16(&ends, words)),
                    Node::Primitive(Words::U64(codes)),
                    0,
                    3_072,
                );
                Chunk::new(3_072 * chunk, Node::RunEnd(runs))
            })
            .collect();
        let probe = crate::SortedProbe {
            root: Node::Dict(DictNode::new(
                Node::Chunked { chunks, len: 9_216 },
                Node::Primitive(Words::U64(&dictionary)),
            )),
        };
        // Each chunk's last code is read once, then kept.
        probe.bounds_in(0..9_216, u64::MAX);
        // A search of a chunk's ends reads at most 11 of them (1,024 runs),
        // and each bound one more: two chunks searched at most.
        let most = 2 * (2 * 11 + 2);
        let whole = 0..9_216;
        for (window, needle, want) in [
            (whole.clone(), 0, (0, 3)),
            (whole.clone(), 5_000, (1_500, 1_503)),
            (whole.clone(), 5_001, (1_503, 1_503)),
            (whole.clone(), 10_230, (3_069, 3_072)),
            (whole.clone(), 10_240, (3_072, 3_075)),
            (whole.clone(), 30_710, (9_213, 9_216)),
            (whole.clone(), 40_000, (9_216, 9_216)),
            (2_000..8_000, 6_660, (2_000, 2_001)),
            (2_000..8_000, 6_670, (2_001, 2_004)),
            (2_000..8_000, 26_660, (7_998, 8_000)),
            (2_000..8_000, 5_000, (2_000, 2_000)),
            (2_000..8_000, 30_000, (8_000, 8_000)),
            (3_070..3_074, 10_230, (3_070, 3_072)),
            (3_070..3_074, 10_240, (3_072, 3_074)),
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
            if window == whole {
                let reads = unpacked_by(|| assert_eq!(probe.bounds(needle), want, "{needle}"));
                assert!(reads <= most, "needle {needle}: {reads} reads of the ends");
            }
        }
    }

    /// A dictionary whose codes are chunks of other kinds bisects the chunks
    /// holding its bounds through the dictionary, and a value whose rows run
    /// on across chunks takes its lower bound from the first chunk holding it
    /// and its upper bound from the last.
    #[test]
    fn a_dictionary_over_chunks_spans_the_chunks_a_value_repeats_across() {
        use crate::dict::DictNode;
        // Codes 2, 0, 0 | 0, 0, 0 | 0, 1, 1 over the values [2, 3, 1]: the
        // rows hold 1, 2, 2 | 2, 2, 2 | 2, 3, 3.
        let probe = crate::SortedProbe {
            root: Node::Dict(DictNode::new(
                Node::Chunked {
                    chunks: vec![
                        Chunk::new(0, Node::Primitive(Words::U8(&[2, 0, 0]))),
                        Chunk::new(3, Node::Primitive(Words::U8(&[0, 0, 0]))),
                        Chunk::new(6, Node::Primitive(Words::U8(&[0, 1, 1]))),
                    ],
                    len: 9,
                },
                Node::Primitive(Words::U32(&[2, 3, 1])),
            )),
        };
        for (window, needle, want) in [
            (0..9, 2, (1, 7)),
            (2..8, 2, (2, 7)),
            (2..6, 2, (2, 6)),
            (0..9, 3, (7, 9)),
            (0..9, 1, (0, 1)),
            (4..9, 1, (4, 4)),
            (0..9, 4, (9, 9)),
            (5..5, 2, (5, 5)),
        ] {
            assert_eq!(
                probe.bounds_in(window.clone(), needle),
                want,
                "window {window:?}, needle {needle}"
            );
            if window == (0..9) {
                assert_eq!(probe.bounds(needle), want, "{needle}");
            }
        }
    }
}
