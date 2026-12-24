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
use crate::search::{EqSink, gallop, partition, search_ascending, search_ascending_capped};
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
/// Vortex 0.99 bit-packs run ends whole, and a full leaf's last end, its row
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
    /// `out`: one search for the first patch in range, then a sorted merge
    /// that reads each patched position in range once, the indices before
    /// it passed over by compares alone.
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
        let position = |j: usize| (shift + indices[j]) as u64;
        let mut j = 0;
        for at in self.indices.lower_bound(first)..self.indices.len() {
            let patched = self.indices.value_at(at);
            if patched > last {
                break;
            }
            // No index passes `last`, the last one's position, so the
            // indices before the patch end at the last index at most.
            while position(j) < patched {
                j += 1;
            }
            if position(j) == patched {
                let value = self.values.value_at(at);
                while j < indices.len() && position(j) == patched {
                    out[j] = value;
                    j += 1;
                }
                if j == indices.len() {
                    break;
                }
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

    /// The values at `start..start + len`, appended to `out`, each written
    /// once: [`Self::read_into`] writes over a buffer its caller filled
    /// first, and zeroing thousands of values costs about what reading them
    /// does. Plain words, constants, sequences, frames of reference,
    /// windows and bit-packed values append as they read; any other kind
    /// reads into a zeroed tail.
    pub(crate) fn extend_into(&self, start: usize, len: usize, out: &mut Vec<u64>) {
        out.reserve(len);
        match self {
            Node::Primitive(w) => w.extend_into(start, len, out),
            Node::Constant { value, .. } => out.resize(out.len() + len, *value),
            Node::Sequence {
                base, multiplier, ..
            } => {
                // A running sum, not a product a value: about half the
                // instructions.
                let mut value = base.wrapping_add((start as u64).wrapping_mul(*multiplier));
                out.extend((0..len).map(|_| {
                    let at = value;
                    value = value.wrapping_add(*multiplier);
                    at
                }));
            }
            Node::FoR { reference, child } => {
                let at = out.len();
                child.extend_into(start, len, out);
                for o in &mut out[at..] {
                    *o = reference.saturating_add(*o);
                }
            }
            Node::BitPacked(p) => p.extend_into(start, len, out),
            Node::Slice {
                child, start: at, ..
            } => child.extend_into(at + start, len, out),
            _ => {
                let at = out.len();
                out.resize(at + len, 0);
                self.read_into(start, &mut out[at..]);
            }
        }
    }

    /// Whether [`Self::extend_into`] appends this node's values as it reads
    /// them, none zeroed first: plain words, constants, sequences and
    /// bit-packed values, and frames of reference and windows over one of
    /// those. A batched run-end read walks more of its ends where they
    /// append so ([`RunEndNode::read_indices_into`]).
    pub(crate) fn extends_unzeroed(&self) -> bool {
        match self {
            Node::Primitive(_)
            | Node::Constant { .. }
            | Node::Sequence { .. }
            | Node::BitPacked(_) => true,
            Node::FoR { child, .. } | Node::Slice { child, .. } => child.extends_unzeroed(),
            _ => false,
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
                    // Ascending, this chunk's indices end at the first past
                    // it, found by a walk and then a gallop.
                    let end =
                        i + 1 + gallop(&indices[i + 1..], |&index| base_offset + index < chunk_end);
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
mod tests;
