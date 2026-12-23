//! The resolved probe tree. A [`Node`] mirrors one encoded array node,
//! borrowing its buffers; every operation is a slice read, integer
//! arithmetic or a bit-packed extraction (of one word, or of a 1024-value
//! chunk onto the stack), with no `ExecutionCtx` and no decode. The
//! exception is [`DeltaNode`], whose values are running sums: it decodes a
//! 1024-value block the first time one of its values is read, and keeps it.
//!
//! Past those kept blocks, searches and single-value reads allocate nothing.
//! Batched reads allocate in three cases only: a run-end or a chunked
//! column read at scattered indices buffers the runs or the indices it
//! looks up, and a dictionary read whose codes it does not walk in order
//! decodes the range of compressed values they span into one buffer, or
//! groups its rows by the chunk of values their codes fall in
//! ([`crate::dict`]).
//!
//! The leaves' word buffers are in [`crate::words`] and the searches the
//! nodes run in [`crate::search`]. Four encodings have a module of their
//! own: bit-packed values in [`crate::bitpacked`], running sums in
//! [`crate::delta`], runs in [`crate::runend`] and dictionaries in
//! [`crate::dict`].

use crate::bitpacked::PackedNode;
use crate::delta::DeltaNode;
use crate::dict::DictNode;
use crate::runend::RunEndNode;
use crate::search::{EqSink, partition, search_ascending, search_ascending_capped};
use crate::words::Words;

/// Values per FastLanes chunk: the stride of a chunked FoR's references and
/// of a run-length array's value offsets.
pub(crate) const FL_CHUNK: usize = vortex_fastlanes::FL_CHUNK_SIZE;

/// One resolved chunk of a [`Node::Chunked`] tree, never empty, with its
/// logical start row. Its last value is read when a bounds search first
/// probes the chunk, then kept, so resolution stays downcast-only and a
/// long-lived owned probe pays the read once.
pub(crate) struct Chunk<'a> {
    pub(crate) start: usize,
    pub(crate) node: Node<'a>,
    last: std::sync::OnceLock<u64>,
}

impl<'a> Chunk<'a> {
    pub(crate) fn new(start: usize, node: Node<'a>) -> Self {
        Self {
            start,
            node,
            last: std::sync::OnceLock::new(),
        }
    }

    /// The chunk's last value, read once.
    pub(crate) fn last(&self) -> u64 {
        *self
            .last
            .get_or_init(|| self.node.value_at(self.node.len() - 1))
    }
}

#[cfg(test)]
thread_local! {
    /// The searches of patch indices this thread's reads made: what the
    /// patch range check saves, for its tests.
    static PATCH_SEARCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Counts a search of patch indices in tests; nothing otherwise.
#[inline(always)]
fn patch_searched() {
    #[cfg(test)]
    PATCH_SEARCHES.with(|searches| searches.set(searches.get() + 1));
}

/// The searches of patch indices this thread's reads made while `f` ran.
#[cfg(test)]
pub(crate) fn patch_searches_by(f: impl FnOnce()) -> usize {
    let before = PATCH_SEARCHES.with(std::cell::Cell::get);
    f();
    PATCH_SEARCHES.with(std::cell::Cell::get) - before
}

/// Exception values of a bit-packed array, resolved as probe nodes: `indices`
/// holds strictly increasing patched positions (searchable), `values` the
/// replacement values (point access only, so its sort order never matters).
///
/// A read searches `indices` only for positions between the first and last
/// patched ones, read once at resolution: no patch lies outside them, which
/// a compare finds, as Vortex's own patch take checks before it searches.
/// Vortex 0.97 bit-packs run ends whole, and a full leaf's last end, its row
/// count, is one bit wider than the others: the only patch, which every run
/// search would otherwise search for at each probe of the ends.
pub(crate) struct PatchProbe<'a> {
    pub(crate) indices: Box<Node<'a>>,
    pub(crate) values: Box<Node<'a>>,
    pub(crate) offset: usize,
    /// The first and last patched positions as stored, `(u64::MAX, 0)` when
    /// none is: a range no position falls in.
    first: u64,
    last: u64,
}

impl<'a> PatchProbe<'a> {
    /// The probe of the replacement `values` at the strictly increasing
    /// stored positions `indices`, logical index `i` stored at `i + offset`.
    pub(crate) fn new(indices: Node<'a>, values: Node<'a>, offset: usize) -> Self {
        let (first, last) = match indices.len() {
            0 => (u64::MAX, 0),
            len => (indices.value_at(0), indices.value_at(len - 1)),
        };
        Self {
            indices: Box::new(indices),
            values: Box::new(values),
            offset,
            first,
            last,
        }
    }
}

impl PatchProbe<'_> {
    /// Replacement value for logical index `i`, if that position is patched.
    #[inline]
    pub(crate) fn lookup(&self, i: usize) -> Option<u64> {
        let key = (i + self.offset) as u64;
        if key < self.first || key > self.last {
            return None;
        }
        self.search(key)
    }

    /// Replacement value at stored position `key`, searched for: out of
    /// line, so a read the range check answers stays small.
    #[inline(never)]
    fn search(&self, key: u64) -> Option<u64> {
        patch_searched();
        let at = self.indices.lower_bound(key);
        (at < self.indices.len() && self.indices.value_at(at) == key)
            .then(|| self.values.value_at(at))
    }

    /// Write the replacement value of every patched position among the
    /// logical indices `start..start + out.len()` into its place in `out`:
    /// the first patch in range found by one search, the rest walked.
    pub(crate) fn overwrite(&self, start: usize, out: &mut [u64]) {
        let first = (start + self.offset) as u64;
        let end = first + out.len() as u64;
        if end <= self.first || first > self.last {
            return;
        }
        patch_searched();
        let mut at = self.indices.lower_bound(first);
        while at < self.indices.len() {
            let key = self.indices.value_at(at);
            if key >= end {
                break;
            }
            out[(key - first) as usize] = self.values.value_at(at);
            at += 1;
        }
    }

    /// Write the replacement value of every patched position among ascending
    /// logical `indices` (each shifted by `base_offset`) into its slot in
    /// `out`: one search for the first patch in range, then a sorted merge.
    pub(crate) fn overwrite_indices(&self, indices: &[usize], base_offset: usize, out: &mut [u64]) {
        if indices.is_empty() {
            return;
        }
        let shift = base_offset + self.offset;
        let first = (shift + indices[0]) as u64;
        let last = (shift + *indices.last().expect("non-empty")) as u64;
        if last < self.first || first > self.last {
            return;
        }
        patch_searched();
        let mut at = self.indices.lower_bound(first);
        let mut j = 0;
        let plen = self.indices.len();
        while at < plen && j < indices.len() {
            let pkey = self.indices.value_at(at);
            if pkey > last {
                break;
            }
            let target = (shift + indices[j]) as u64;
            if pkey < target {
                at += 1;
            } else if pkey > target {
                j += 1;
            } else {
                let val = self.values.value_at(at);
                while j < indices.len() && (shift + indices[j]) as u64 == pkey {
                    out[j] = val;
                    j += 1;
                }
                at += 1;
            }
        }
    }
}

/// One node of the resolved probe tree, a variant per supported encoding.
/// Children are resolved with their parent
/// ([`crate::SortedProbe::resolve`]), so every operation below is
/// infallible.
pub(crate) enum Node<'a> {
    Primitive(Words<'a>),
    Constant {
        value: u64,
        len: usize,
    },
    /// `value_at(i) = base + i * multiplier`, `multiplier > 0` (a zero
    /// multiplier resolves to `Constant`).
    Sequence {
        base: u64,
        multiplier: u64,
        len: usize,
    },
    /// `vortex.runend`: a value per run (see [`RunEndNode`]).
    RunEnd(RunEndNode<'a>),
    FoR {
        reference: u64,
        child: Box<Node<'a>>,
    },
    /// Frame of reference with one reference per 1024-value FastLanes chunk
    /// (`fastlanes.for.v2`): `value_at(i) = child.value_at(i) +
    /// references.value_at((offset + i) / 1024)`, wrapping. A needle maps to
    /// a different encoded value in every chunk, so searches probe the
    /// composed values.
    ChunkedFoR {
        references: Box<Node<'a>>,
        offset: usize,
        child: Box<Node<'a>>,
    },
    BitPacked(PackedNode<'a>),
    Slice {
        child: Box<Node<'a>>,
        start: usize,
        len: usize,
    },
    Chunked {
        chunks: Vec<Chunk<'a>>,
        len: usize,
    },
    /// `vortex.dict`: codes into a list of values (see [`DictNode`]).
    Dict(DictNode<'a>),
    /// FastLanes delta encoding, decoded one 1024-value block at a time on
    /// first touch (see [`DeltaNode`]).
    Delta(DeltaNode<'a>),
    /// `vortex.sparse`: `fill` everywhere except the patched positions.
    Sparse {
        fill: u64,
        patches: PatchProbe<'a>,
        len: usize,
    },
    /// FastLanes run-length (`fastlanes.rle`): each 1024-value chunk keeps
    /// its run values in `values`, from `value_offsets.value_at(chunk) -
    /// base`, and one index per position into them, so `value_at(i) =
    /// values.value_at(value_offsets.value_at(c) - base +
    /// indices.value_at(offset + i))` with `c = (offset + i) / 1024`.
    Rle {
        values: Box<Node<'a>>,
        indices: Box<Node<'a>>,
        value_offsets: Box<Node<'a>>,
        base: u64,
        offset: usize,
        len: usize,
    },
}

impl<'a> Node<'a> {
    /// The window `start..start + len` of `child`, `None` when the child
    /// does not hold it (a slice Vortex would refuse). A run-end child reads
    /// the window as its own, its offset moved and its children kept
    /// ([`RunEndNode::window`]), so a search of the window searches the runs
    /// it reaches; any other child keeps a [`Node::Slice`], which reads
    /// through the window by position.
    pub(crate) fn window(child: Node<'a>, start: usize, len: usize) -> Option<Node<'a>> {
        if start.checked_add(len)? > child.len() {
            return None;
        }
        Some(match child {
            Node::RunEnd(runs) => Node::RunEnd(runs.window(start, len)),
            child => Node::Slice {
                child: Box::new(child),
                start,
                len,
            },
        })
    }
}

impl Node<'_> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Node::Primitive(w) => w.len(),
            Node::Constant { len, .. }
            | Node::Sequence { len, .. }
            | Node::Slice { len, .. }
            | Node::Chunked { len, .. }
            | Node::Sparse { len, .. }
            | Node::Rle { len, .. } => *len,
            Node::RunEnd(r) => r.len(),
            Node::FoR { child, .. } | Node::ChunkedFoR { child, .. } => child.len(),
            Node::BitPacked(p) => p.len(),
            Node::Dict(d) => d.len(),
            Node::Delta(d) => d.len(),
        }
    }

    /// Exact logical value at `i`; requires `i < self.len()` but no sortedness.
    pub(crate) fn value_at(&self, i: usize) -> u64 {
        match self {
            Node::Primitive(w) => w.get(i),
            Node::Constant { value, .. } => *value,
            Node::Sequence {
                base, multiplier, ..
            } => (u128::from(*base) + i as u128 * u128::from(*multiplier)) as u64,
            Node::RunEnd(r) => r.value_at(i),
            Node::FoR { reference, child } => reference.saturating_add(child.value_at(i)),
            Node::ChunkedFoR {
                references,
                offset,
                child,
            } => chunked_for_value_at(references, *offset, child, i),
            Node::BitPacked(p) => p.value_at(i),
            Node::Slice { child, start, .. } => child.value_at(start + i),
            Node::Chunked { chunks, .. } => {
                let c = partition(chunks.len(), |c| chunks[c].start <= i) - 1;
                chunks[c].node.value_at(i - chunks[c].start)
            }
            Node::Dict(d) => d.value_at(i),
            Node::Delta(d) => d.value_at(i),
            Node::Sparse { fill, patches, .. } => patches.lookup(i).unwrap_or(*fill),
            // Offsets and indices point inside `values` (a construction
            // invariant, as for a dictionary's codes).
            Node::Rle {
                values,
                indices,
                value_offsets,
                base,
                offset,
                ..
            } => {
                let pos = offset + i;
                let first = value_offsets.value_at(pos / FL_CHUNK) - base;
                values.value_at((first + indices.value_at(pos)) as usize)
            }
        }
    }

    /// The exact values at `start..start + out.len()`, into `out`: what
    /// [`Self::value_at`] reads at each, with the work the indices share done
    /// once. A run-end node finds the first run once and walks the runs, a
    /// bit-packed node searches its patches once, a delta node copies from
    /// its decoded blocks, a sequence computes its values in one loop, a
    /// chunked node finds each chunk once, and the nodes over a child (frame
    /// of reference, slice, dictionary codes) read the child's range whole.
    /// Requires `start + out.len() <= self.len()` but no sortedness.
    pub(crate) fn read_into(&self, start: usize, out: &mut [u64]) {
        if out.is_empty() {
            return;
        }
        match self {
            Node::Primitive(w) => w.read_into(start, out),
            Node::Constant { value, .. } => out.fill(*value),
            Node::RunEnd(r) => r.read_into(start, out),
            Node::FoR { reference, child } => {
                child.read_into(start, out);
                for o in out.iter_mut() {
                    *o = reference.saturating_add(*o);
                }
            }
            Node::ChunkedFoR {
                references,
                offset,
                child,
            } => {
                child.read_into(start, out);
                for (k, o) in out.iter_mut().enumerate() {
                    *o = o.wrapping_add(references.value_at((offset + start + k) / FL_CHUNK));
                }
            }
            Node::BitPacked(p) => p.read_into(start, out),
            Node::Slice {
                child, start: at, ..
            } => child.read_into(at + start, out),
            Node::Chunked { chunks, .. } => {
                for (node, from, take, done) in chunk_windows(chunks, start, out.len()) {
                    node.read_into(from, &mut out[done..done + take]);
                }
            }
            Node::Dict(d) => d.read_into(start, out),
            Node::Delta(d) => d.read_into(start, out),
            Node::Sparse { fill, patches, .. } => {
                out.fill(*fill);
                patches.overwrite(start, out);
            }
            // `value_at`'s sum, taken mod 2^64 as its truncation takes it.
            Node::Sequence {
                base, multiplier, ..
            } => {
                for (i, o) in (start as u64..).zip(out.iter_mut()) {
                    *o = base.wrapping_add(i.wrapping_mul(*multiplier));
                }
            }
            Node::Rle { .. } => {
                for (k, o) in out.iter_mut().enumerate() {
                    *o = self.value_at(start + k);
                }
            }
        }
    }

    /// The exact values at ascending logical `indices` (each shifted by
    /// `base_offset`), into `out`: batches FastLanes bit-packed chunks,
    /// dictionary codes/values, frame-of-reference additions, run-end walks,
    /// and sorted patch merges instead of running `value_at` per index.
    pub(crate) fn read_indices_into(&self, indices: &[usize], base_offset: usize, out: &mut [u64]) {
        debug_assert_eq!(indices.len(), out.len());
        if indices.is_empty() {
            return;
        }
        match self {
            Node::Primitive(w) => {
                for (o, &idx) in out.iter_mut().zip(indices) {
                    *o = w.get(base_offset + idx);
                }
            }
            Node::Constant { value, .. } => out.fill(*value),
            Node::Sequence {
                base, multiplier, ..
            } => {
                let base = u128::from(*base);
                let mult = u128::from(*multiplier);
                for (o, &idx) in out.iter_mut().zip(indices) {
                    *o = (base + (base_offset + idx) as u128 * mult) as u64;
                }
            }
            Node::RunEnd(r) => r.read_indices_into(indices, base_offset, out),
            Node::FoR { reference, child } => {
                child.read_indices_into(indices, base_offset, out);
                for o in out.iter_mut() {
                    *o = reference.saturating_add(*o);
                }
            }
            Node::ChunkedFoR {
                references,
                offset,
                child,
            } => {
                child.read_indices_into(indices, base_offset, out);
                let shift = offset + base_offset;
                let mut i = 0;
                while i < indices.len() {
                    let c = (shift + indices[i]) / FL_CHUNK;
                    let chunk_end = (c + 1) * FL_CHUNK;
                    let mut end = i + 1;
                    while end < indices.len() && shift + indices[end] < chunk_end {
                        end += 1;
                    }
                    let reference = references.value_at(c);
                    for o in &mut out[i..end] {
                        *o = o.wrapping_add(reference);
                    }
                    i = end;
                }
            }
            Node::BitPacked(p) => p.read_indices_into(indices, base_offset, out),
            Node::Slice { child, start, .. } => {
                child.read_indices_into(indices, base_offset + *start, out);
            }
            Node::Chunked { chunks, .. } => {
                let mut i = 0;
                let mut c = partition(chunks.len(), |c| {
                    chunks[c].start <= base_offset + indices[0]
                }) - 1;
                let mut local = Vec::new();
                while i < indices.len() {
                    let pos = base_offset + indices[i];
                    while c + 1 < chunks.len() && chunks[c + 1].start <= pos {
                        c += 1;
                    }
                    let chunk_start = chunks[c].start;
                    let chunk_end = chunk_start + chunks[c].node.len();
                    let mut end = i + 1;
                    while end < indices.len() && base_offset + indices[end] < chunk_end {
                        end += 1;
                    }
                    if base_offset >= chunk_start {
                        chunks[c].node.read_indices_into(
                            &indices[i..end],
                            base_offset - chunk_start,
                            &mut out[i..end],
                        );
                    } else {
                        local.clear();
                        local.extend(
                            indices[i..end]
                                .iter()
                                .map(|&idx| base_offset + idx - chunk_start),
                        );
                        chunks[c]
                            .node
                            .read_indices_into(&local, 0, &mut out[i..end]);
                    }
                    i = end;
                }
            }
            Node::Dict(d) => d.read_indices_into(indices, base_offset, out),
            Node::Sparse { fill, patches, .. } => {
                out.fill(*fill);
                patches.overwrite_indices(indices, base_offset, out);
            }
            Node::Delta(_) | Node::Rle { .. } => {
                for (o, &idx) in out.iter_mut().zip(indices) {
                    *o = self.value_at(base_offset + idx);
                }
            }
        }
    }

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
    /// through the dictionary, where a bisection of its positions would
    /// search the codes' ends at every step; one over chunked codes searches
    /// the chunks holding the bounds, as [`Self::bounds_in`] does. A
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
            _ => (self.lower_bound(needle), self.upper_bound(needle)),
        }
    }

    pub(crate) fn collect_kinds(&self, out: &mut Vec<crate::NodeKind>) {
        use crate::NodeKind as K;
        match self {
            Node::Primitive(_) => out.push(K::Primitive),
            Node::Constant { .. } => out.push(K::Constant),
            Node::Sequence { .. } => out.push(K::Sequence),
            Node::RunEnd(r) => r.collect_kinds(out),
            Node::FoR { child, .. } => {
                out.push(K::FoR);
                child.collect_kinds(out);
            }
            Node::ChunkedFoR {
                references, child, ..
            } => {
                out.push(K::FoR);
                child.collect_kinds(out);
                references.collect_kinds(out);
            }
            Node::Sparse { patches, .. } => {
                out.push(K::Sparse);
                patches.indices.collect_kinds(out);
                patches.values.collect_kinds(out);
            }
            Node::Rle {
                values,
                indices,
                value_offsets,
                ..
            } => {
                out.push(K::Rle);
                values.collect_kinds(out);
                indices.collect_kinds(out);
                value_offsets.collect_kinds(out);
            }
            Node::BitPacked(p) => {
                out.push(K::BitPacked);
                if let Some(patches) = p.patches() {
                    out.push(K::Patches);
                    patches.indices.collect_kinds(out);
                    patches.values.collect_kinds(out);
                }
            }
            Node::Slice { child, .. } => {
                out.push(K::Slice);
                child.collect_kinds(out);
            }
            Node::Chunked { chunks, .. } => {
                out.push(K::Chunked);
                for c in chunks {
                    c.node.collect_kinds(out);
                }
            }
            Node::Dict(d) => d.collect_kinds(out),
            Node::Delta(d) => d.collect_kinds(out),
        }
    }
}

/// [`Node::value_at`] of a [`Node::ChunkedFoR`]: the child's value plus the
/// reference of its FastLanes chunk. Out of line on purpose: written in
/// `value_at`'s match, the sum of two recursive reads lets the compiler turn
/// the recursion into a loop carrying an accumulator, which every node visit
/// then pays for (a stack slot zeroed on entry, a load and an add on return).
#[inline(never)]
fn chunked_for_value_at(references: &Node<'_>, offset: usize, child: &Node<'_>, i: usize) -> u64 {
    child
        .value_at(i)
        .wrapping_add(references.value_at((offset + i) / FL_CHUNK))
}

/// The chunks of a [`Node::Chunked`] that the window `start..start + len`
/// reaches, in order, each as `(node, from, take, done)`: the window's
/// `take` values from the chunk's `from`, after the `done` values before
/// them. Requires `0 < len` and `start + len <= ` the chunks' length.
fn chunk_windows<'n, 'a>(
    chunks: &'n [Chunk<'a>],
    start: usize,
    len: usize,
) -> impl Iterator<Item = (&'n Node<'a>, usize, usize, usize)> {
    let first = partition(chunks.len(), |c| chunks[c].start <= start) - 1;
    let mut done = 0;
    chunks[first..].iter().map_while(move |chunk| {
        (done < len).then(|| {
            let from = start + done - chunk.start;
            let take = (chunk.node.len() - from).min(len - done);
            let window = (&chunk.node, from, take, done);
            done += take;
            window
        })
    })
}

/// Position `q` among `len` positions, clamped to `len`. A quotient the index
/// type cannot hold lies past every position: on a 32-bit target a `u64`
/// quotient above `u32::MAX` clamps rather than wrapping to its low bits.
/// Generic over the index type so a 64-bit host can test the narrow case.
fn clamp_to_len<I: TryFrom<u64> + Ord + Copy>(q: u64, len: I) -> I {
    I::try_from(q).map_or(len, |n| n.min(len))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seq(base: u64, multiplier: u64, len: usize) -> Node<'static> {
        Node::Sequence {
            base,
            multiplier,
            len,
        }
    }

    #[test]
    fn sequence_bounds_closed_form() {
        // 5, 8, 11, 14
        let n = seq(5, 3, 4);
        for (needle, lo, hi) in [
            (0, 0, 0),
            (4, 0, 0),
            (5, 0, 1),
            (6, 1, 1),
            (8, 1, 2),
            (13, 3, 3),
            (14, 3, 4),
            (15, 4, 4),
            (u64::MAX, 4, 4),
        ] {
            assert_eq!(n.lower_bound(needle), lo, "lower({needle})");
            assert_eq!(n.upper_bound(needle), hi, "upper({needle})");
        }
        assert_eq!(n.value_at(2), 11);
    }

    #[test]
    fn quotients_past_the_index_width_clamp_to_len() {
        // u32 stands in for a 32-bit target's usize: a quotient past
        // u32::MAX is past every position, never its low bits.
        let len = 10u32;
        for q in [1u64 << 32, (1 << 32) + 3, (1 << 33) + 9, u64::MAX] {
            assert_eq!(clamp_to_len(q, len), len, "q = {q}");
        }
        assert_eq!(clamp_to_len(3, len), 3);
        assert_eq!(clamp_to_len(u64::from(u32::MAX), len), len);
        // The native width.
        assert_eq!(clamp_to_len(u64::MAX, 7usize), 7);
        assert_eq!(clamp_to_len(4, 7usize), 4);
    }

    /// A patch probe searches its indices only for a position between its
    /// first and last patched ones: no patch sits outside them, which a
    /// compare finds. A full leaf's run ends, as Vortex 0.97 writes them,
    /// carry their last end as the only patch, so every run search reads
    /// positions outside the range.
    #[test]
    fn patch_searches_happen_only_between_the_first_and_last_patched_positions() {
        // Stored positions 5 and 9 under offset 2: logical 3 and 7.
        let probe = PatchProbe::new(
            Node::Primitive(Words::U32(&[5, 9])),
            Node::Primitive(Words::U32(&[50, 90])),
            2,
        );
        for i in [0, 1, 2, 8, 9, 100] {
            let searches = patch_searches_by(|| assert_eq!(probe.lookup(i), None, "lookup({i})"));
            assert_eq!(searches, 0, "lookup({i})");
        }
        assert_eq!(probe.lookup(3), Some(50));
        assert_eq!(probe.lookup(7), Some(90));
        let searches = patch_searches_by(|| assert_eq!(probe.lookup(5), None));
        assert_eq!(searches, 1, "an unpatched position inside the range");

        // Bulk writes: a window wholly before the range (stored 2..5, ending
        // where the first patch sits) or after it (stored 10..14) searches
        // nothing; a window across it writes both patches.
        let mut before = [0u64; 3];
        assert_eq!(patch_searches_by(|| probe.overwrite(0, &mut before)), 0);
        assert_eq!(before, [0; 3]);
        let mut after = [0u64; 4];
        assert_eq!(patch_searches_by(|| probe.overwrite(8, &mut after)), 0);
        assert_eq!(after, [0; 4]);
        let mut across = [0u64; 8];
        probe.overwrite(1, &mut across);
        assert_eq!(across, [0, 0, 50, 0, 0, 0, 90, 0]);

        let mut out = [0u64; 2];
        assert_eq!(
            patch_searches_by(|| probe.overwrite_indices(&[0, 1], 0, &mut out)),
            0
        );
        assert_eq!(
            patch_searches_by(|| probe.overwrite_indices(&[8, 20], 0, &mut out)),
            0
        );
        assert_eq!(out, [0; 2]);
        let mut out = [0u64; 3];
        probe.overwrite_indices(&[3, 4, 7], 0, &mut out);
        assert_eq!(out, [50, 0, 90]);

        // No patches: no position is patched, none searched.
        let empty = PatchProbe::new(
            Node::Primitive(Words::U32(&[])),
            Node::Primitive(Words::U32(&[])),
            0,
        );
        assert_eq!(patch_searches_by(|| assert_eq!(empty.lookup(0), None)), 0);
    }

    #[test]
    fn sequence_value_at_wide_domain() {
        let n = seq(u64::MAX - 10, 2, 6);
        assert_eq!(n.value_at(5), u64::MAX);
    }

    #[test]
    fn constant_bounds() {
        let n = Node::Constant { value: 7, len: 3 };
        assert_eq!((n.lower_bound(6), n.upper_bound(6)), (0, 0));
        assert_eq!((n.lower_bound(7), n.upper_bound(7)), (0, 3));
        assert_eq!((n.lower_bound(8), n.upper_bound(8)), (3, 3));
    }

    #[test]
    fn for_underflow_guard() {
        // reference 100 over [0, 0, 2] -> logical [100, 100, 102]
        let child = Node::Primitive(Words::U64(&[0, 0, 2]));
        let n = Node::FoR {
            reference: 100,
            child: Box::new(child),
        };
        assert_eq!((n.lower_bound(50), n.upper_bound(50)), (0, 0));
        assert_eq!((n.lower_bound(100), n.upper_bound(100)), (0, 2));
        assert_eq!((n.lower_bound(101), n.upper_bound(101)), (2, 2));
        assert_eq!((n.lower_bound(102), n.upper_bound(102)), (2, 3));
        assert_eq!(n.value_at(2), 102);
    }

    #[test]
    fn slice_clamp_rebase() {
        // child [1, 3, 3, 5, 7], window [1, 4) -> [3, 3, 5]
        let child = Node::Primitive(Words::U32(&[1, 3, 3, 5, 7]));
        let n = Node::Slice {
            child: Box::new(child),
            start: 1,
            len: 3,
        };
        assert_eq!((n.lower_bound(0), n.upper_bound(0)), (0, 0));
        assert_eq!((n.lower_bound(3), n.upper_bound(3)), (0, 2));
        assert_eq!((n.lower_bound(5), n.upper_bound(5)), (2, 3));
        assert_eq!((n.lower_bound(9), n.upper_bound(9)), (3, 3));
        assert_eq!(n.value_at(2), 5);
    }

    /// A window reads its child's rows from its start, as its own: a
    /// run-end child takes it as its offset, any other child keeps a slice
    /// over it, and a window past the child's rows resolves to nothing.
    #[test]
    fn windows_fold_into_run_ends_and_decline_past_the_child() {
        let runs = || {
            // ends [4, 8, 10] over values [2, 5, 9]: [2, 2, 2, 2, 5, 5, 5, 5, 9, 9]
            Node::RunEnd(RunEndNode::new(
                Node::Primitive(Words::U64(&[4, 8, 10])),
                Node::Primitive(Words::U64(&[2, 5, 9])),
                0,
                10,
            ))
        };
        let window = Node::window(runs(), 3, 6).expect("a window inside the runs");
        assert!(matches!(window, Node::RunEnd(_)));
        assert_eq!(window.len(), 6);
        let values: Vec<u64> = (0..6).map(|i| window.value_at(i)).collect();
        assert_eq!(values, [2, 5, 5, 5, 5, 9]);
        assert_eq!(window.bounds(5), (1, 5));
        let nested = Node::window(window, 1, 4).expect("a window inside the window");
        assert_eq!(nested.bounds(5), (0, 4));
        assert_eq!(nested.value_at(3), 5);

        let words = || Node::Primitive(Words::U32(&[1, 3, 5]));
        assert!(matches!(
            Node::window(words(), 1, 2),
            Some(Node::Slice {
                start: 1,
                len: 2,
                ..
            })
        ));
        for (start, len) in [(9, 2), (11, 0), (usize::MAX, 2)] {
            assert!(Node::window(runs(), start, len).is_none(), "{start}+{len}");
        }
        for (start, len) in [(2, 2), (4, 0), (usize::MAX, 2)] {
            assert!(Node::window(words(), start, len).is_none(), "{start}+{len}");
        }
    }

    #[test]
    fn chunked_boundary_selection() {
        // chunks [1, 2, 2] and [2, 2, 3]: an equal run spans the boundary
        let a = Node::Primitive(Words::U32(&[1, 2, 2]));
        let b = Node::Primitive(Words::U32(&[2, 2, 3]));
        let n = Node::Chunked {
            chunks: vec![Chunk::new(0, a), Chunk::new(3, b)],
            len: 6,
        };
        assert_eq!((n.lower_bound(2), n.upper_bound(2)), (1, 5));
        assert_eq!((n.lower_bound(1), n.upper_bound(1)), (0, 1));
        assert_eq!((n.lower_bound(3), n.upper_bound(3)), (5, 6));
        assert_eq!((n.lower_bound(4), n.upper_bound(4)), (6, 6));
        assert_eq!(n.value_at(4), 2);
        assert_eq!(n.value_at(5), 3);
    }

    #[test]
    fn words_needle_above_width_max() {
        let n = Node::Primitive(Words::U8(&[1, 2, 3]));
        assert_eq!(n.lower_bound(300), 3);
        assert_eq!(n.upper_bound(300), 3);
    }

    #[test]
    fn read_indices_matches_value_at_across_node_kinds() {
        let check = |node: &Node<'_>, indices: &[usize]| {
            let mut out = vec![0u64; indices.len()];
            node.read_indices_into(indices, 0, &mut out);
            let want: Vec<u64> = indices.iter().map(|&i| node.value_at(i)).collect();
            assert_eq!(out, want);
        };

        // RunEnd with offset
        let re = Node::RunEnd(RunEndNode::new(
            Node::Primitive(Words::U32(&[3, 7, 10])),
            Node::Primitive(Words::U32(&[10, 20, 30])),
            1,
            9,
        ));
        check(&re, &[0, 1, 2, 5, 5, 6, 8]);

        // Sparse with patches
        let sp = Node::Sparse {
            fill: 99,
            patches: PatchProbe::new(
                Node::Primitive(Words::U32(&[2, 5, 8])),
                Node::Primitive(Words::U32(&[11, 22, 33])),
                0,
            ),
            len: 10,
        };
        check(&sp, &[0, 2, 2, 4, 5, 7, 8, 9]);

        // FoR(Dict) + Slice + Chunked
        let dict = Node::FoR {
            reference: 100,
            child: Box::new(Node::Dict(DictNode::new(
                Node::Primitive(Words::U8(&[0, 2, 1, 2, 0, 1, 2, 0])),
                Node::FoR {
                    reference: 5,
                    child: Box::new(Node::Primitive(Words::U32(&[10, 20, 30]))),
                },
            ))),
        };
        check(&dict, &[0, 1, 3, 3, 6, 7]);
        let sliced = Node::Slice {
            child: Box::new(dict),
            start: 2,
            len: 6,
        };
        check(&sliced, &[0, 2, 4, 5]);
        let chunked = Node::Chunked {
            chunks: vec![
                Chunk::new(0, Node::Primitive(Words::U32(&[1, 2, 3, 4]))),
                Chunk::new(4, Node::Primitive(Words::U32(&[50, 60, 70]))),
            ],
            len: 7,
        };
        check(&chunked, &[0, 3, 4, 6]);
    }
}
