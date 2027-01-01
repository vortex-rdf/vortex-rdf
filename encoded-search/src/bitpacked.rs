//! Bit-packed nodes: FastLanes words of `bit_width` bits per value, with
//! exception values (patches) written over them. A point read unpacks one
//! value; a bulk read, count or find takes each part of a 1024-value chunk it
//! touches one value at a time, at its positions, or as the whole chunk, by
//! one read rule ([`unpack_tier`]). Every unchecked unpack takes its chunk's
//! words from one bounds check ([`PackedNode::chunk_words`]), at a width
//! [`PackedNode::new`] checked.

use crate::node::{FL_CHUNK, PatchProbe};
use crate::search::EqSink;
use crate::words::Words;
use std::ops::Range;

#[cfg(test)]
thread_local! {
    /// The values this thread's unpacks unpacked: what the read rule costs,
    /// for its tests.
    static UNPACKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many unpacks took them.
    static UNPACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Notes one unpack of `values` values ([`UNPACKED`], [`UNPACKS`]) in tests;
/// nothing otherwise.
#[inline(always)]
fn unpacked(values: usize) {
    #[cfg(test)]
    {
        UNPACKED.with(|unpacked| unpacked.set(unpacked.get() + values));
        UNPACKS.with(|unpacks| unpacks.set(unpacks.get() + 1));
    }
    #[cfg(not(test))]
    let _ = values;
}

/// The values this thread's unpacks unpacked while `f` ran.
#[cfg(test)]
pub(crate) fn unpacked_by(f: impl FnOnce()) -> usize {
    let before = UNPACKED.with(std::cell::Cell::get);
    f();
    UNPACKED.with(std::cell::Cell::get) - before
}

/// This thread's unpacks while `f` ran, whatever each of them took.
#[cfg(test)]
pub(crate) fn unpacks_by(f: impl FnOnce()) -> usize {
    let before = UNPACKS.with(std::cell::Cell::get);
    f();
    UNPACKS.with(std::cell::Cell::get) - before
}

/// `values` as a node bit-packed at 16 bits into `words`, for tests that
/// count what a search reads ([`unpacked_by`]): `words` is cleared, then
/// holds each 1,024-value chunk, the last padded with zeros.
#[cfg(test)]
pub(crate) fn packed_16<'a>(values: &[u32], words: &'a mut Vec<u32>) -> PackedNode<'a> {
    use fastlanes::BitPacking;
    let mut padded = values.to_vec();
    padded.resize(values.len().next_multiple_of(FL_CHUNK), 0);
    words.clear();
    words.resize(padded.len() / FL_CHUNK * 512, 0);
    let chunks = padded.as_chunks::<1_024>().0;
    for (chunk, out) in chunks.iter().zip(words.as_chunks_mut::<512>().0) {
        u32::pack::<16, 512>(chunk, out);
    }
    PackedNode::new(Words::U32(words), 16, 0, values.len(), None).expect("16-bit words")
}

/// Bit-packed words plus the packing parameters needed for point extraction.
/// Every field is fixed at [`PackedNode::new`], which checks the width the
/// unchecked unpacks below rely on; each takes its chunk's words from
/// [`PackedNode::chunk_words`], which checks their bounds.
pub(crate) struct PackedNode<'a> {
    packed: Words<'a>,
    bit_width: usize,
    offset: usize,
    len: usize,
    patches: Option<PatchProbe<'a>>,
}

impl<'a> PackedNode<'a> {
    /// The node of `len` values from physical position `offset` of `packed`,
    /// `bit_width` bits each, with `patches` written over them; `None` unless
    /// the width fits the words and `packed` holds every FastLanes chunk the
    /// values reach, `128 * bit_width / word bytes` words apiece.
    pub(crate) fn new(
        packed: Words<'a>,
        bit_width: usize,
        offset: usize,
        len: usize,
        patches: Option<PatchProbe<'a>>,
    ) -> Option<Self> {
        let bytes = packed.word_bytes();
        if bit_width > 8 * bytes {
            return None;
        }
        let chunks = offset.checked_add(len)?.div_ceil(FL_CHUNK);
        let words = chunks.checked_mul(128 * bit_width / bytes)?;
        (words <= packed.len()).then_some(Self {
            packed,
            bit_width,
            offset,
            len,
            patches,
        })
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// The exception values written over the packed ones, if any.
    #[inline]
    pub(crate) fn patches(&self) -> Option<&PatchProbe<'a>> {
        self.patches.as_ref()
    }
}

impl PackedNode<'_> {
    /// Patch-aware logical value at `i`. The sorted invariant of the parent
    /// column holds only for patched values, so bounds search must go through
    /// this accessor, never the raw packed words. Always inlined: every
    /// probe of a search reads through it, and a copy left out of line costs
    /// a search a call per probe.
    #[inline(always)]
    pub(crate) fn value_at(&self, i: usize) -> u64 {
        if let Some(p) = &self.patches
            && let Some(v) = p.lookup(i)
        {
            return v;
        }
        if self.bit_width == 0 {
            return 0;
        }
        let index = i + self.offset;
        match &self.packed {
            Words::U8(s) => self.unpack(s, index).into(),
            Words::U16(s) => self.unpack(s, index).into(),
            Words::U32(s) => self.unpack(s, index).into(),
            Words::U64(s) => self.unpack(s, index),
        }
    }

    /// The patch-aware values at logical `start..start + out.len()`, a chunk
    /// part at a time by the read rule ([`unpack_tier`]), widened; the
    /// patches in range are then written over them
    /// ([`PatchProbe::overwrite`]), where [`Self::value_at`] searches the
    /// patches once per value.
    #[inline]
    pub(crate) fn read_into(&self, start: usize, out: &mut [u64]) {
        #[inline]
        fn read<T>(node: &PackedNode<'_>, packed: &[T], start: usize, out: &mut [u64])
        where
            T: vortex_array::dtype::NativePType + fastlanes::BitPacking + Into<u64> + Default,
        {
            let first = node.offset + start;
            // A read the rule takes one by one in all goes straight into place.
            if unpack_tier::<T>(out.len()) == Tier::OneByOne {
                for (o, i) in out.iter_mut().zip(first..) {
                    *o = node.unpack(packed, i).into();
                }
                return;
            }
            node.read_parts(packed, first, out.len(), |at, values| {
                for (o, &v) in out[at..at + values.len()].iter_mut().zip(values) {
                    *o = v.into();
                }
            });
        }
        if self.bit_width == 0 {
            out.fill(0);
        } else {
            match &self.packed {
                Words::U8(s) => read(self, s, start, out),
                Words::U16(s) => read(self, s, start, out),
                Words::U32(s) => read(self, s, start, out),
                Words::U64(s) => read(self, s, start, out),
            }
        }
        if let Some(patches) = &self.patches {
            patches.overwrite(start, out);
        }
    }

    /// [`Self::read_into`] of the values at `start..start + len`, appended to
    /// `out` a chunk part at a time rather than written over a buffer its
    /// caller zeroed; the patches in range are then written over them.
    #[inline]
    pub(crate) fn extend_into(&self, start: usize, len: usize, out: &mut Vec<u64>) {
        #[inline]
        fn extend<T>(
            node: &PackedNode<'_>,
            packed: &[T],
            start: usize,
            len: usize,
            out: &mut Vec<u64>,
        ) where
            T: vortex_array::dtype::NativePType + fastlanes::BitPacking + Into<u64> + Default,
        {
            let first = node.offset + start;
            if unpack_tier::<T>(len) == Tier::OneByOne {
                out.extend((first..first + len).map(|i| node.unpack(packed, i).into()));
                return;
            }
            // The parts come in order, each starting where the last ended.
            let base = out.len();
            node.read_parts(packed, first, len, |at, values| {
                debug_assert_eq!(base + at, out.len(), "parts in order");
                out.extend(values.iter().map(|&v| v.into()));
            });
        }
        let at = out.len();
        if self.bit_width == 0 {
            out.resize(at + len, 0);
        } else {
            match &self.packed {
                Words::U8(s) => extend(self, s, start, len, out),
                Words::U16(s) => extend(self, s, start, len, out),
                Words::U32(s) => extend(self, s, start, len, out),
                Words::U64(s) => extend(self, s, start, len, out),
            }
        }
        if let Some(patches) = &self.patches {
            patches.overwrite(start, &mut out[at..]);
        }
    }

    /// The patch-aware values at ascending logical `indices` (each shifted by
    /// `base_offset`), grouped by 1024-value FastLanes chunk and unpacked by
    /// the same three-tier read rule ([`unpack_tier`]): one-by-one for a few
    /// hits in a chunk, batch `unchecked_unpack_indices` up to the crossover,
    /// and a single SIMD whole-chunk unpack above it. Patches are merged in
    /// one sorted walk.
    #[inline]
    pub(crate) fn read_indices_into(&self, indices: &[usize], base_offset: usize, out: &mut [u64]) {
        debug_assert_eq!(indices.len(), out.len());
        if indices.is_empty() {
            return;
        }
        if self.bit_width == 0 {
            out.fill(0);
        } else {
            match &self.packed {
                Words::U8(s) => self.read_chunked_indices(s, indices, base_offset, out),
                Words::U16(s) => self.read_chunked_indices(s, indices, base_offset, out),
                Words::U32(s) => self.read_chunked_indices(s, indices, base_offset, out),
                Words::U64(s) => self.read_chunked_indices(s, indices, base_offset, out),
            }
        }
        if let Some(patches) = &self.patches {
            patches.overwrite_indices(indices, base_offset, out);
        }
    }

    #[inline(never)]
    fn read_chunked_indices<T>(
        &self,
        packed: &[T],
        indices: &[usize],
        base_offset: usize,
        out: &mut [u64],
    ) where
        T: vortex_array::dtype::NativePType + fastlanes::BitPacking + Into<u64> + Default,
    {
        let shift = self.offset + base_offset;
        let mut chunk: Option<[T; FL_CHUNK]> = None;
        let mut i = 0;
        while i < indices.len() {
            let c = (shift + indices[i]) / FL_CHUNK;
            let chunk_end = (c + 1) * FL_CHUNK;
            let mut end = i + 1;
            while end < indices.len() && shift + indices[end] < chunk_end {
                end += 1;
            }
            let n = end - i;
            let chunk_start = c * FL_CHUNK;
            match unpack_tier::<T>(n) {
                Tier::OneByOne => {
                    for (o, &idx) in out[i..end].iter_mut().zip(&indices[i..end]) {
                        *o = self.unpack(packed, shift + idx).into();
                    }
                }
                Tier::Positions => {
                    let mut pos = [0usize; PART_MAX];
                    for (slot, &idx) in pos[..n].iter_mut().zip(&indices[i..end]) {
                        *slot = shift + idx - chunk_start;
                    }
                    self.unpack_positions_at(packed, c, &pos[..n], |values| {
                        for (o, &v) in out[i..end].iter_mut().zip(values) {
                            *o = v.into();
                        }
                    });
                }
                Tier::Chunk => {
                    let buf = chunk.get_or_insert_with(|| [T::default(); FL_CHUNK]);
                    self.unpack_chunk(packed, c, buf);
                    for (o, &idx) in out[i..end].iter_mut().zip(&indices[i..end]) {
                        *o = buf[shift + idx - chunk_start].into();
                    }
                }
            }
            i = end;
        }
    }

    /// The values at `start..start + len` equal to `needle`, into `sink` as
    /// the offsets `base + k` of the values at `start + k`: each chunk part
    /// unpacked as a read takes it ([`unpack_tier`]) and compared in the
    /// stored words. Requires no patches.
    pub(crate) fn eq_into<S: EqSink>(
        &self,
        start: usize,
        len: usize,
        needle: u64,
        base: usize,
        sink: &mut S,
    ) {
        fn find<T, S: EqSink>(
            node: &PackedNode<'_>,
            packed: &[T],
            (start, len, needle, base): (usize, usize, u64, usize),
            sink: &mut S,
        ) where
            T: vortex_array::dtype::NativePType + fastlanes::BitPacking + TryFrom<u64> + Default,
        {
            // A needle wider than the words matches none of them.
            let Ok(needle) = T::try_from(needle) else {
                return;
            };
            node.read_parts(packed, node.offset + start, len, |at, values| {
                sink.matching(base + at, values, needle);
            });
        }
        debug_assert!(self.patches.is_none(), "a patched node searches by reading");
        if self.bit_width == 0 {
            if needle == 0 {
                sink.run(base..base + len);
            }
            return;
        }
        let window = (start, len, needle, base);
        match &self.packed {
            Words::U8(s) => find(self, s, window, sink),
            Words::U16(s) => find(self, s, window, sink),
            Words::U32(s) => find(self, s, window, sink),
            Words::U64(s) => find(self, s, window, sink),
        }
    }

    /// Hands `f` the values at physical positions `first..first + n`, a
    /// chunk part at a time, each with its offset in the window, unpacked as
    /// the read rule takes it ([`unpack_tier`]). A read the rule takes one by
    /// one in all is read so across its chunks, in one part. Out of line, so
    /// a short read's path stays small enough to inline into its callers.
    #[inline(never)]
    fn read_parts<T>(&self, packed: &[T], first: usize, n: usize, mut f: impl FnMut(usize, &[T]))
    where
        T: vortex_array::dtype::NativePType + fastlanes::BitPacking + Default,
    {
        match unpack_tier::<T>(n) {
            Tier::OneByOne => {
                let mut values = [T::default(); UNPACK_ONE_BY_ONE];
                for (v, i) in values.iter_mut().zip(first..first + n) {
                    *v = self.unpack(packed, i);
                }
                f(0, &values[..n]);
            }
            Tier::Positions => {
                for (c, part) in chunk_parts(first, first + n) {
                    let at = c * FL_CHUNK + part.start - first;
                    self.read_short_part(packed, c, part, |values| f(at, values));
                }
            }
            Tier::Chunk => self.read_long_parts(packed, first, n, f),
        }
    }

    /// [`Self::read_parts`] of more values than the crossover: the only reads
    /// whose parts may take a whole chunk. Out of line, so the chunk's buffer
    /// is reserved only by the reads that may fill it.
    #[inline(never)]
    fn read_long_parts<T>(
        &self,
        packed: &[T],
        first: usize,
        n: usize,
        mut f: impl FnMut(usize, &[T]),
    ) where
        T: vortex_array::dtype::NativePType + fastlanes::BitPacking + Default,
    {
        // Filled when a part first takes its whole chunk.
        let mut chunk: Option<[T; FL_CHUNK]> = None;
        for (c, part) in chunk_parts(first, first + n) {
            let at = c * FL_CHUNK + part.start - first;
            if unpack_tier::<T>(part.len()) == Tier::Chunk {
                let chunk = chunk.get_or_insert_with(|| [T::default(); FL_CHUNK]);
                self.unpack_chunk(packed, c, chunk);
                f(at, &chunk[part]);
            } else {
                self.read_short_part(packed, c, part, |values| f(at, values));
            }
        }
    }

    /// The values at positions `part` of FastLanes chunk `c`, at most the
    /// crossover of them, handed to `f`: one by one or at their positions,
    /// by the read rule. Keep this dispatch out of the caller's hot loop.
    #[inline(never)]
    fn read_short_part<T>(&self, packed: &[T], c: usize, part: Range<usize>, f: impl FnOnce(&[T]))
    where
        T: vortex_array::dtype::NativePType + fastlanes::BitPacking + Default,
    {
        match unpack_tier::<T>(part.len()) {
            Tier::OneByOne => {
                let mut values = [T::default(); UNPACK_ONE_BY_ONE];
                for (v, i) in values.iter_mut().zip(part.clone()) {
                    *v = self.unpack(packed, c * FL_CHUNK + i);
                }
                f(&values[..part.len()]);
            }
            Tier::Positions => self.unpack_positions(packed, c, part, f),
            Tier::Chunk => unreachable!("a short part takes at most the crossover"),
        }
    }

    /// Unpack FastLanes chunk `c` of `packed` whole into `chunk`.
    fn unpack_chunk<T>(&self, packed: &[T], c: usize, chunk: &mut [T; FL_CHUNK])
    where
        T: vortex_array::dtype::NativePType + fastlanes::BitPacking,
    {
        unpacked(FL_CHUNK);
        let words = self.chunk_words(packed, c);
        // SAFETY: `words` is exactly one chunk's words, `chunk` holds 1024
        // values, and `bit_width` fits `T`, as `new` checked.
        unsafe { T::unchecked_unpack(self.bit_width, words, chunk) }
    }

    /// The values at arbitrary intra-chunk `positions` (each `< 1024`, at most
    /// [`PART_MAX`] of them) of FastLanes chunk `c`, handed to `f`.
    fn unpack_positions_at<T>(
        &self,
        packed: &[T],
        c: usize,
        positions: &[usize],
        f: impl FnOnce(&[T]),
    ) where
        T: vortex_array::dtype::NativePType + fastlanes::BitPacking,
    {
        use std::mem::MaybeUninit;
        let n = positions.len();
        assert!(n <= PART_MAX, "a part of at most PART_MAX values");
        unpacked(n);
        let mut values = [const { MaybeUninit::<T>::uninit() }; PART_MAX];
        let words = self.chunk_words(packed, c);
        // SAFETY: as in `unpack_chunk`, the input is exactly one chunk's
        // words, the one length fastlanes needs here; a position of 1024 or
        // more, or an output of another length, panics there.
        unsafe { T::unchecked_unpack_indices(self.bit_width, words, positions, &mut values[..n]) }
        // SAFETY: the unpack wrote each of the first `n` slots, and a
        // `MaybeUninit<T>` is laid out as a `T`.
        f(unsafe { std::slice::from_raw_parts(values.as_ptr().cast::<T>(), n) });
    }

    /// The values at positions `part` of FastLanes chunk `c`, at most
    /// [`PART_MAX`] of them, handed to `f`: fastlanes' batch unpack, which
    /// dispatches on the bit width once for the part, where [`Self::unpack`]
    /// dispatches once per value.
    fn unpack_positions<T>(&self, packed: &[T], c: usize, part: Range<usize>, f: impl FnOnce(&[T]))
    where
        T: vortex_array::dtype::NativePType + fastlanes::BitPacking,
    {
        self.unpack_positions_at(packed, c, &POSITIONS[part], f);
    }

    /// The packed value at physical `index` of `packed`.
    fn unpack<T>(&self, packed: &[T], index: usize) -> T
    where
        T: vortex_array::dtype::NativePType + fastlanes::BitPacking,
    {
        unpacked(1);
        let words = self.chunk_words(packed, index / FL_CHUNK);
        // SAFETY: as in `unpack_chunk`, the input is exactly one chunk's
        // words and `bit_width` fits `T`; the position is below 1024.
        unsafe { T::unchecked_unpack_single(self.bit_width, words, index % FL_CHUNK) }
    }

    /// The words of FastLanes chunk `c` of `packed`, as many as fastlanes'
    /// unchecked unpacks take: a chunk of 1024 values packs into
    /// `bit_width` bits apiece. Every unpack takes its words here, so none
    /// reads past `packed` whatever position it is given: [`Self::new`]
    /// checked that the words hold every chunk the node's values reach, but
    /// a position a file gives, such as a dictionary code, can lie past
    /// them. Panics where chunk `c` lies past the words.
    #[inline(always)]
    fn chunk_words<'w, T>(&self, packed: &'w [T], c: usize) -> &'w [T] {
        let words = 128 * self.bit_width / std::mem::size_of::<T>();
        // The chunk's start cannot overflow (`c` is a position over 1024, and
        // a chunk packs into at most 1024 words). Its end overflows only at
        // the last chunk a position names, at full width, where it wraps
        // below the start, which `get` refuses as well.
        let start = c * words;
        match packed.get(start..start.wrapping_add(words)) {
            Some(chunk) => chunk,
            None => read_past_the_words(start, packed.len(), words),
        }
    }
}

/// The panic of a read of the FastLanes chunk at word `start` of `len`
/// bit-packed words, `words` of them a chunk (never zero here: a zero-width
/// chunk is empty, always in the words). Cold and out of line, so a read
/// pays only the bounds check's two compares.
#[cold]
#[inline(never)]
fn read_past_the_words(start: usize, len: usize, words: usize) -> ! {
    panic!(
        "bit-packed read past its words: chunk {}, where they hold {}",
        start / words,
        len / words
    )
}

/// The FastLanes chunks that physical positions `first..last` touch: each
/// chunk's index and the part of its 1024 positions in range.
fn chunk_parts(first: usize, last: usize) -> impl Iterator<Item = (usize, std::ops::Range<usize>)> {
    (first / FL_CHUNK..last.div_ceil(FL_CHUNK)).map(move |c| {
        let at = c * FL_CHUNK;
        (c, first.max(at) - at..last.min(at + FL_CHUNK) - at)
    })
}

/// Above this many positions, unpack the whole chunk. Wider words make
/// whole-chunk unpacking more expensive, so the threshold rises with width.
const fn unpack_crossover<T>() -> usize {
    match std::mem::size_of::<T>() {
        1 => 16,
        2 => 32,
        4 => 96,
        _ => 128,
    }
}

/// Skip batch setup for this many values or fewer in a chunk. Dictionary
/// reads use the same threshold when resolving codes.
pub(crate) const UNPACK_ONE_BY_ONE: usize = 6;

/// The largest [`unpack_crossover`]: the most positions a bulk read unpacks
/// from one chunk, whatever its word width. A dictionary reads the values
/// at up to this many of its codes in one chunk ([`crate::dict`]).
pub(crate) const PART_MAX: usize = unpack_crossover::<u64>();

/// How a bulk read, count or find takes the values it wants from one
/// FastLanes chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tier {
    /// One value at a time ([`PackedNode::unpack`]).
    OneByOne,
    /// At their positions, in one batch ([`PackedNode::unpack_positions`]).
    Positions,
    /// The whole chunk ([`PackedNode::unpack_chunk`]).
    Chunk,
}

/// The read rule: the [`Tier`] that takes `values` values from one chunk of
/// `T` words. One by one up to [`UNPACK_ONE_BY_ONE`], at their positions up
/// to the crossover ([`unpack_crossover`]), and the whole chunk past it.
const fn unpack_tier<T>(values: usize) -> Tier {
    if values <= UNPACK_ONE_BY_ONE {
        Tier::OneByOne
    } else if values <= unpack_crossover::<T>() {
        Tier::Positions
    } else {
        Tier::Chunk
    }
}

/// Every position of a FastLanes chunk, in order: a part's positions are a
/// slice of it, for fastlanes' unpack at positions.
static POSITIONS: [usize; FL_CHUNK] = {
    let mut positions = [0; FL_CHUNK];
    let mut i = 0;
    while i < FL_CHUNK {
        positions[i] = i;
        i += 1;
    }
    positions
};

const _: () = assert!(
    unpack_crossover::<u8>() <= PART_MAX
        && unpack_crossover::<u16>() <= PART_MAX
        && unpack_crossover::<u32>() <= PART_MAX
);

#[cfg(test)]
mod tests;
