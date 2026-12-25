//! [`Node`]'s searches, each run on the node's own encoding where it
//! allows: of the values equal to a needle ([`Node::eq_into`]) and of a
//! needle's bounds in ascending values ([`Node::lower_bound`],
//! [`Node::upper_bound`], [`Node::bounds`]).

use super::{Chunk, FL_CHUNK, Node, chunk_windows};
use crate::search::{EqSink, partition, search_ascending, search_ascending_capped};

impl Node<'_> {
    /// The values at `start..start + len` equal to `needle`, into `sink` as
    /// the offsets `base + k` of the values at `start + k`, ascending: found
    /// on the encoding where it allows (a constant at once, a sequence by
    /// arithmetic, run ends by their runs, a frame of reference against the
    /// shifted needle, a dictionary's codes against the needle's code,
    /// unpatched bit-packed values a 1024-value chunk at a time, words as
    /// they are), and read otherwise ([`Self::eq_into_read`]). Requires
    /// `start + len <= self.len()` but no sortedness.
    pub(crate) fn eq_into<S: EqSink>(
        &self,
        start: usize,
        len: usize,
        needle: u64,
        base: usize,
        sink: &mut S,
    ) {
        if len == 0 {
            return;
        }
        match self {
            Node::Primitive(w) => w.eq_into(start, len, needle, base, sink),
            Node::Constant { value, .. } => {
                if *value == needle {
                    sink.run(base..base + len);
                }
            }
            Node::Sequence {
                base: first,
                multiplier,
                ..
            } => {
                if let Some(step) = needle.checked_sub(*first)
                    && step % multiplier == 0
                    && let Ok(at) = usize::try_from(step / multiplier)
                    && (start..start + len).contains(&at)
                {
                    let at = base + at - start;
                    sink.run(at..at + 1);
                }
            }
            Node::RunEnd(r) => r.eq_into(start, len, needle, base, sink),
            Node::FoR { reference, child } => {
                if let Some(shifted) = needle.checked_sub(*reference) {
                    child.eq_into(start, len, shifted, base, sink);
                }
            }
            Node::Slice {
                child, start: at, ..
            } => child.eq_into(at + start, len, needle, base, sink),
            Node::Chunked { chunks, .. } => {
                for (node, from, take, done) in chunk_windows(chunks, start, len) {
                    node.eq_into(from, take, needle, base + done, sink);
                }
            }
            Node::Dict(d) => {
                if !d.eq_by_code(start, len, needle, base, sink) {
                    self.eq_into_read(start, len, needle, base, sink);
                }
            }
            Node::BitPacked(p) if p.patches().is_none() => {
                p.eq_into(start, len, needle, base, sink)
            }
            _ => self.eq_into_read(start, len, needle, base, sink),
        }
    }

    /// [`Self::eq_into`] by reading the window a 1024-value block at a time.
    /// Out of line, so the block is reserved only by the searches that read.
    #[inline(never)]
    fn eq_into_read<S: EqSink>(
        &self,
        start: usize,
        len: usize,
        needle: u64,
        base: usize,
        sink: &mut S,
    ) {
        let mut block = [0u64; FL_CHUNK];
        let (mut at, end) = (start, start + len);
        while at < end {
            let n = (end - at).min(FL_CHUNK);
            self.read_into(at, &mut block[..n]);
            sink.matching(base + at - start, &block[..n], needle);
            at += n;
        }
    }

    /// First index whose value is `>= needle`, the length when every value is
    /// below it; requires ascending order.
    pub(crate) fn lower_bound(&self, needle: u64) -> usize {
        match self {
            Node::Primitive(w) => w.lower_bound(needle),
            Node::Constant { value, len } => {
                if *value < needle {
                    *len
                } else {
                    0
                }
            }
            Node::Sequence {
                base,
                multiplier,
                len,
            } => {
                if needle <= *base {
                    0
                } else {
                    clamp_to_len((needle - *base).div_ceil(*multiplier), *len)
                }
            }
            Node::RunEnd(r) => r.lower_bound(needle),
            Node::FoR { reference, child } => {
                // Every stored value is `reference + encoded >= reference`.
                if needle <= *reference {
                    0
                } else {
                    child.lower_bound(needle - *reference)
                }
            }
            Node::BitPacked(p) => search_ascending(p.len(), |i| p.value_at(i), needle),
            // Sortedness is asserted for the window only, so the search reads
            // through the window, never the child's own order.
            Node::Slice { child, start, len } => {
                partition(*len, |i| child.value_at(*start + i) < needle)
            }
            Node::Chunked { chunks, len } => {
                // First chunk whose last value reaches the needle holds the
                // boundary.
                let c = partition(chunks.len(), |c| chunks[c].last() < needle);
                if c == chunks.len() {
                    *len
                } else {
                    chunks[c].start + chunks[c].node.lower_bound(needle)
                }
            }
            Node::Dict(d) => d.lower_bound(needle),
            // A bisection touches O(log blocks) blocks, each decoded once.
            Node::Delta(d) => partition(d.len(), |i| d.value_at(i) < needle),
            Node::ChunkedFoR { .. } | Node::Sparse { .. } | Node::Rle { .. } => {
                partition(self.len(), |i| self.value_at(i) < needle)
            }
        }
    }

    /// First index whose value is `> needle`: values are integers, so it is
    /// the lower bound of `needle + 1`, and the length when `needle` is
    /// `u64::MAX`. Requires ascending order.
    pub(crate) fn upper_bound(&self, needle: u64) -> usize {
        needle
            .checked_add(1)
            .map_or(self.len(), |next| self.lower_bound(next))
    }

    /// `(lower_bound, upper_bound)` of `needle`; requires ascending order. A
    /// RunEnd node finds the needle's run once and reads both ends of it from
    /// `ends`, where the two bounds would each search the runs again, and a
    /// dictionary over run-end codes does the same with each run's value read
    /// through the dictionary; one over chunked codes searches the chunks
    /// holding the bounds, as [`Self::bounds_in`] does. A chunked node finds
    /// the chunks holding its bounds by their last values, and searches one
    /// holding both by its own bounds ([`chunked_bounds`]). A
    /// frame of reference takes its child's bounds of the needle less the
    /// reference, and a bit-packed node searches once: the lower bound's
    /// probes cap the needle's rows at the first value they read above it,
    /// and the upper bound is searched below that cap only.
    #[inline]
    pub(crate) fn bounds(&self, needle: u64) -> (usize, usize) {
        match self {
            Node::RunEnd(r) => r.bounds(needle, |value| value),
            // Every stored value is `reference + encoded`, so none lies below
            // the reference.
            Node::FoR { reference, child } => match needle.checked_sub(*reference) {
                Some(encoded) => child.bounds(encoded),
                None => (0, 0),
            },
            Node::BitPacked(p) => {
                let (lo, past) = search_ascending_capped(p.len(), |i| p.value_at(i), needle);
                (
                    lo,
                    lo + partition(past - lo, |i| p.value_at(lo + i) <= needle),
                )
            }
            Node::Dict(d) => match d.runs() {
                Some((runs, value_of)) => runs.bounds(needle, value_of),
                None if d.chunked_codes().is_some() => self.bounds_in(0..self.len(), needle),
                None => (self.lower_bound(needle), self.upper_bound(needle)),
            },
            Node::Chunked { chunks, len } => chunked_bounds(chunks, *len, needle),
            _ => (self.lower_bound(needle), self.upper_bound(needle)),
        }
    }
}

/// [`Node::bounds`] of a [`Node::Chunked`] of `len` positions, the chunks
/// holding them found by the chunks' last values: the lower bound's is the
/// first whose last value reaches the needle, the upper bound's the first
/// whose last value passes it, or the last chunk. One chunk holding both is
/// searched once, by its own bounds; a value whose rows run on into later
/// chunks is searched as the bounds taken apart search it, its lower bound
/// in its first chunk and its upper bound in its last. A needle past the
/// last chunk's last value searches none.
fn chunked_bounds(chunks: &[Chunk<'_>], len: usize, needle: u64) -> (usize, usize) {
    let low = partition(chunks.len(), |c| chunks[c].last() < needle);
    let Some(first) = chunks.get(low) else {
        return (len, len);
    };
    let rest = chunks.len() - 1 - low;
    let high = low + partition(rest, |k| chunks[low + k].last() <= needle);
    if high == low {
        let (lo, hi) = first.node.bounds(needle);
        (first.start + lo, first.start + hi)
    } else {
        let last = &chunks[high];
        (
            first.start + first.node.lower_bound(needle),
            last.start + last.node.upper_bound(needle),
        )
    }
}

/// Position `q` among `len` positions, clamped to `len`. A quotient the index
/// type cannot hold lies past every position: on a 32-bit target a `u64`
/// quotient above `u32::MAX` clamps rather than wrapping to its low bits.
/// Generic over the index type so a 64-bit host can test the narrow case.
pub(super) fn clamp_to_len<I: TryFrom<u64> + Ord + Copy>(q: u64, len: I) -> I {
    I::try_from(q).map_or(len, |n| n.min(len))
}
