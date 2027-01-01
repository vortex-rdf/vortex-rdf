//! The resolved probe tree. A [`Node`] mirrors one encoded array node,
//! borrowing its buffers; every operation is a slice read, integer
//! arithmetic or a bit-packed extraction (of one word, or of a 1024-value
//! chunk onto the stack), with no `ExecutionCtx` and no decode. The
//! exception is [`DeltaNode`], whose values are running sums: it decodes a
//! 1024-value block the first time one of its values is read, and keeps it.
//!
//! Past those kept blocks, single-value reads and the searches of a sorted
//! column allocate nothing. Batched reads, an equality search's among them,
//! allocate in three cases only: a run-end or a chunked column read at
//! scattered indices buffers the runs or the indices it looks up, and a
//! dictionary read whose codes it does not walk in order decodes the range of
//! compressed values they span into one buffer, or groups its rows by the
//! chunk of values their codes fall in ([`crate::dict`]).
//!
//! The leaves' word buffers are in [`crate::words`] and the searches the
//! nodes run in [`crate::search`]. Four encodings have a module of their
//! own: bit-packed values in [`crate::bitpacked`], running sums in
//! [`crate::delta`], runs in [`crate::runend`] and dictionaries in
//! [`crate::dict`].
//!
//! This module holds the tree, its constructors, its reads and the kinds
//! of its nodes ([`Node::collect_kinds`]). Its child
//! [`node::search`](search) holds a node's own searches, of the values
//! equal to a needle and of a needle's bounds, built on those of
//! [`crate::search`] (the searches bounded to a window of positions are in
//! [`crate::bounded`]), and its child [`node::patch`](patch) the patched
//! values of a bit-packed or sparse array.

use crate::bitpacked::PackedNode;
use crate::delta::DeltaNode;
use crate::dict::DictNode;
use crate::runend::RunEndNode;
use crate::search::{gallop, partition};
use crate::words::Words;

mod patch;
mod search;

pub(crate) use patch::PatchProbe;
#[cfg(test)]
pub(crate) use patch::patch_searches_by;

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
            // A writer leaves offsets and indices inside `values`, but a load
            // does not check it: one past them reads a wrong value or panics,
            // never past their buffers, as a dictionary's codes do.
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
                add_reference(*reference, out);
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

    /// The values at `start..start + len`, appended to `out`:
    /// [`Self::read_into`] writes over a buffer its caller filled first, and
    /// zeroing thousands of values costs about what reading them does. Plain
    /// words, constants, sequences, bit-packed values and run ends append as
    /// they read, and frames of reference, windows, dictionaries (by their
    /// codes) and chunks as what they hold does; any other kind (a frame of
    /// reference a chunk, deltas, sparse or run-length values) reads into a
    /// zeroed tail.
    pub(crate) fn extend_into(&self, start: usize, len: usize, out: &mut Vec<u64>) {
        if len == 0 {
            return;
        }
        out.reserve(len);
        match self {
            Node::Primitive(w) => w.extend_into(start, len, out),
            Node::Constant { value, .. } => out.resize(out.len() + len, *value),
            Node::Sequence {
                base, multiplier, ..
            } => {
                // Compute the starting value once, then advance by addition.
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
                add_reference(*reference, &mut out[at..]);
            }
            Node::BitPacked(p) => p.extend_into(start, len, out),
            Node::Slice {
                child, start: at, ..
            } => child.extend_into(at + start, len, out),
            Node::RunEnd(r) => r.extend_into(start, len, out),
            Node::Dict(d) => d.extend_into(start, len, out),
            Node::Chunked { chunks, .. } => {
                for (node, from, take, _) in chunk_windows(chunks, start, len) {
                    node.extend_into(from, take, out);
                }
            }
            _ => {
                let at = out.len();
                out.resize(at + len, 0);
                self.read_into(start, &mut out[at..]);
            }
        }
    }

    /// Whether [`Self::extend_into`] appends this node's values as it reads
    /// them, none zeroed first: plain words, constants, sequences,
    /// bit-packed values and run ends; frames of reference, windows and
    /// dictionaries over codes that append so. A batched run-end read walks
    /// more of its ends where they append so
    /// ([`RunEndNode::read_indices_into`]). Chunks answer no without asking
    /// each chunk, keeping this check independent of the chunk count.
    pub(crate) fn extends_unzeroed(&self) -> bool {
        match self {
            Node::Primitive(_)
            | Node::Constant { .. }
            | Node::Sequence { .. }
            | Node::BitPacked(_)
            | Node::RunEnd(_) => true,
            Node::FoR { child, .. } | Node::Slice { child, .. } => child.extends_unzeroed(),
            Node::Dict(d) => d.extends_unzeroed(),
            _ => false,
        }
    }

    /// Whether a read of many values in a row unpacks them a whole FastLanes
    /// chunk at a time: bit-packed values, and the frames of reference, windows
    /// and dictionary codes over them. A long walk of runs reads them by the
    /// chunk where they do ([`RunEndNode::read_into`]).
    pub(crate) fn unpacks_chunks(&self) -> bool {
        match self {
            Node::BitPacked(_) => true,
            Node::FoR { child, .. }
            | Node::ChunkedFoR { child, .. }
            | Node::Slice { child, .. } => child.unpacks_chunks(),
            Node::Dict(d) => d.unpacks_chunks(),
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
                add_reference(*reference, out);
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

/// Adds a frame's `reference` to the `values` read from its child, each sum
/// stopping at the widest value as [`Node::value_at`]'s does. Only a corrupt
/// file holds values that pass it, and sums that each check for them cost
/// several times plain ones, so all the values are checked first: none of them
/// exceeds the bits that any of them sets.
pub(crate) fn add_reference(reference: u64, values: &mut [u64]) {
    let bits = values.iter().fold(0, |bits, value| bits | value);
    if reference.checked_add(bits).is_some() {
        for value in values {
            *value = value.wrapping_add(reference);
        }
    } else {
        for value in values {
            *value = reference.saturating_add(*value);
        }
    }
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

#[cfg(test)]
mod tests;
