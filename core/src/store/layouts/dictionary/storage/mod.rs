//! A resident [`TermDictionary`](super::term_dict::TermDictionary)'s terms:
//! how they are held ([`ResidentChunks`]) and read (single-term reads and
//! cursors), built (FSST-compressed in windows) or adopted from a written
//! term column ([`build`](mod@build)), and written as the `dictionary` child
//! with its windows' bounds beside it ([`write`](mod@write)).

use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::OnceLock;

use vortex_array::arrays::primitive::PrimitiveArrayExt as _;
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::PType;
use vortex_array::match_each_integer_ptype;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_fsst::{FSST, FSSTArray, FSSTArraySlotsExt as _};

use vortex_buffer::Buffer;

use crate::error::{Result, VortexRdfError};
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::array::{StrColReader, trusted_str};

use super::window_search::{SearchSamples, WindowBounds};

mod build;
mod write;

pub(crate) use build::check_in_memory_terms;

/// The `dictionary` child's term column: non-nullable utf8, row i the term
/// with code i, in the dictionary's order. Wire contract, owned here per the
/// rule in [`crate::store::schema`].
pub(crate) const COL_DICT_TERM: &str = "_dict_term";

/// Terms per FSST window of a built dictionary
/// ([`TermDictionary::compress`](super::term_dict::TermDictionary::compress)):
/// the granularity of the child's leaves, of a file-backed read and of a
/// chunk-by-chunk lift. Small enough that one leaf is a bounded slice of the
/// column, large enough to amortize the symbol table every window carries.
pub(crate) const DICT_CHUNK_ROWS: usize = 64 * 1024;

/// A dictionary's sorted terms in memory: one or more chunks (a built
/// dictionary's FSST windows, or a written child's chunks as read back), the
/// start table mapping a global term index to (chunk, local index), and each
/// chunk's first and last term, by which a lookup finds its chunk before it
/// reads a term ([`WindowBounds`]). Always at least one chunk; an empty
/// column is one empty chunk, and only then is a chunk empty. A chunk that
/// arrives FSST stays FSST; any other encoding a writer chose is
/// canonicalized to plaintext.
pub(super) struct ResidentChunks {
    chunks: Vec<TermChunk>,
    /// Where each chunk starts, by which a global index finds its chunk.
    starts: ChunkStarts,
    /// Each chunk's first and last term, decoded when the column is put
    /// together (two reads a chunk); none for an empty column.
    bounds: Vec<ChunkBounds>,
}

/// A chunk's first and last term, decoded.
struct ChunkBounds {
    first: Box<[u8]>,
    last: Box<[u8]>,
}

/// One chunk of a term column, in the encoding it is held in.
pub(super) enum TermChunk {
    /// Plaintext terms; a read borrows the array's bytes.
    Canonical(VarBinViewArray),
    /// FSST-compressed terms; every read decodes one term.
    Fsst(FsstTerms),
}

impl TermChunk {
    /// Adopt a wire chunk: FSST stays FSST, any other encoding is
    /// canonicalized to plaintext.
    pub(super) fn from_wire(chunk: ArrayRef, ctx: &mut vortex_array::ExecutionCtx) -> Result<Self> {
        match chunk.try_downcast::<FSST>() {
            Ok(fsst) => Ok(TermChunk::Fsst(FsstTerms::new(fsst)?)),
            Err(other) => Ok(TermChunk::Canonical(other.execute::<VarBinViewArray>(ctx)?)),
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            TermChunk::Canonical(a) => a.len(),
            TermChunk::Fsst(f) => f.len(),
        }
    }

    /// Term `local`'s bytes: borrowed from a canonical chunk, or decoded into
    /// `scratch` from an FSST one. Unlike a [`cursor`](Self::cursor), the
    /// scratch is the caller's, so one scratch serves every chunk it reads.
    pub(super) fn bytes_into<'a>(&'a self, local: usize, scratch: &'a mut Vec<u8>) -> &'a [u8] {
        match self {
            TermChunk::Canonical(a) => StrColReader::new(a).bytes_at(local),
            TermChunk::Fsst(f) => f.decode_into(local, scratch),
        }
    }

    /// The chunk as an array, in its stored encoding.
    fn array(&self) -> ArrayRef {
        match self {
            TermChunk::Canonical(a) => a.clone().into_array(),
            TermChunk::Fsst(f) => f.array.clone().into_array(),
        }
    }

    /// What a window cache charges for this chunk: the heap it takes. An FSST
    /// chunk is charged the most its search samples may take
    /// ([`SearchSamples::reserve`]), whether or not a search has made them,
    /// and its code offsets where they are a converted copy (4 bytes per
    /// term, plus 4), but not what it only references: its code bytes, and
    /// the offsets it views in the leaf's buffer. A canonical chunk is
    /// charged its array's `nbytes()`, which counts buffers sliced from a map
    /// too.
    #[cfg(feature = "file-io")]
    pub(super) fn heap_bytes(&self) -> usize {
        match self {
            TermChunk::Canonical(a) => usize::try_from(a.nbytes()).unwrap_or(usize::MAX),
            TermChunk::Fsst(f) => f.offsets_heap_bytes() + SearchSamples::reserve(f.len()),
        }
    }

    /// The chunk's search samples, once a search has made them.
    #[cfg(test)]
    pub(super) fn search_samples(&self) -> Option<&SearchSamples> {
        match self {
            TermChunk::Canonical(_) => None,
            TermChunk::Fsst(f) => f.samples.get(),
        }
    }

    /// A cursor over this chunk's terms. An FSST cursor's scratch starts
    /// empty and grows to the terms it decodes, so a read allocates only for
    /// the chunks it touches.
    pub(super) fn cursor(&self) -> ChunkCursor<'_> {
        self.cursor_with(Vec::new())
    }

    /// [`cursor`](Self::cursor) decoding into `scratch`, which a read across
    /// chunks carries from one chunk's cursor to the next
    /// ([`ChunkCursor::take_scratch`]), so it grows to the longest term read
    /// rather than once per chunk. A canonical cursor holds it unused.
    pub(super) fn cursor_with(&self, scratch: Vec<u8>) -> ChunkCursor<'_> {
        match self {
            TermChunk::Canonical(a) => ChunkCursor::Canonical {
                terms: StrColReader::new(a),
                scratch,
            },
            TermChunk::Fsst(f) => ChunkCursor::Fsst { terms: f, scratch },
        }
    }
}

/// Where each chunk of a term column starts, by which a global index finds
/// the chunk holding it: by one shift when the chunks are windows of a
/// power of two of terms (a built dictionary's, resident or as written),
/// else by a binary search of the starts.
pub(super) struct ChunkStarts {
    /// `starts[c]` = global index of chunk c's first term, ascending from 0,
    /// and one entry more, the column's length, where the last chunk ends.
    starts: Vec<usize>,
    /// `Some(s)` when chunk `c` holds the indices from `c << s` up to
    /// `(c + 1) << s`, the last chunk cut at the column's length: windows of
    /// a power of two of terms, or a lone chunk.
    shift: Option<u32>,
}

impl ChunkStarts {
    /// The starts of chunks of `lens` terms each, in column order.
    pub(super) fn new(lens: impl IntoIterator<Item = usize>) -> Self {
        let mut at = 0usize;
        let mut starts = vec![0];
        starts.extend(lens.into_iter().map(|n| {
            at += n;
            at
        }));
        let window = uniform_window(&starts);
        let shift = window.and_then(|w| match starts.len() {
            // One chunk: every index shifts to it past its length's bits.
            2 => Some(w.get().next_power_of_two().trailing_zeros()),
            _ => w.is_power_of_two().then(|| w.trailing_zeros()),
        });
        Self { starts, shift }
    }

    /// The column's length.
    pub(super) fn len(&self) -> usize {
        *self.starts.last().expect("the starts end with the length")
    }

    /// The chunk holding global index `i`, below the column's length, and
    /// `i` local to that chunk.
    #[inline]
    pub(super) fn chunk_of(&self, i: usize) -> (usize, usize) {
        match self.shift {
            Some(s) => (i >> s, i & ((1 << s) - 1)),
            None => {
                // The length after the last start is above every index,
                // and an empty chunk starts where the next one does.
                let chunk = self.starts.partition_point(|&s| s <= i) - 1;
                (chunk, i - self.starts[chunk])
            }
        }
    }

    /// Chunk `c`'s global indices.
    #[inline]
    pub(super) fn span(&self, c: usize) -> Range<usize> {
        self.starts[c]..self.starts[c + 1]
    }
}

/// The length every chunk of `starts` but the last holds, and the last at
/// most; a lone chunk is its own window, and chunks of uneven length or
/// none have none.
fn uniform_window(starts: &[usize]) -> Option<NonZeroUsize> {
    let mut lens = starts.windows(2).map(|w| w[1] - w[0]);
    let last = lens.next_back()?;
    let window = lens.next().unwrap_or(last);
    let uniform = last <= window && lens.all(|n| n == window);
    uniform.then(|| NonZeroUsize::new(window)).flatten()
}

impl ResidentChunks {
    /// The column `chunks` concatenate to; at least one chunk, and an empty
    /// one only alone. Each chunk's first and last term are decoded from it.
    fn new(chunks: Vec<TermChunk>) -> Self {
        debug_assert!(!chunks.is_empty(), "a term column holds at least one chunk");
        let starts = ChunkStarts::new(chunks.iter().map(TermChunk::len));
        let bounds = if starts.len() == 0 {
            Vec::new()
        } else {
            debug_assert!(chunks.iter().all(|chunk| chunk.len() > 0), "an empty chunk");
            let mut scratch = Vec::new();
            chunks
                .iter()
                .map(|chunk| ChunkBounds {
                    first: Box::from(chunk.bytes_into(0, &mut scratch)),
                    last: Box::from(chunk.bytes_into(chunk.len() - 1, &mut scratch)),
                })
                .collect()
        };
        Self {
            chunks,
            starts,
            bounds,
        }
    }

    /// The column `chunks` concatenate to, none of them empty, each one's
    /// first and last term given in `bounds` by the builder that cut it.
    fn with_bounds(chunks: Vec<TermChunk>, bounds: Vec<(Box<str>, Box<str>)>) -> Self {
        debug_assert!(chunks.iter().all(|chunk| chunk.len() > 0), "an empty chunk");
        debug_assert_eq!(
            chunks.len(),
            bounds.len(),
            "a first and a last term a chunk"
        );
        Self {
            starts: ChunkStarts::new(chunks.iter().map(TermChunk::len)),
            chunks,
            bounds: bounds
                .into_iter()
                .map(|(first, last)| ChunkBounds {
                    first: first.into_boxed_bytes(),
                    last: last.into_boxed_bytes(),
                })
                .collect(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.starts.len()
    }

    /// Chunk `w`.
    #[inline]
    pub(super) fn chunk(&self, w: usize) -> &TermChunk {
        &self.chunks[w]
    }

    /// The chunk holding global index `i`, and `i` local to it.
    #[inline]
    fn chunk_at(&self, i: usize) -> (&TermChunk, usize) {
        let (chunk, local) = self.starts.chunk_of(i);
        (&self.chunks[chunk], local)
    }

    /// Term `i`'s bytes: borrowed from a canonical chunk, or decoded into
    /// `scratch` from an FSST one. A single-term read passes one scratch
    /// through all its probes, as a cursor carries one from chunk to chunk.
    pub(super) fn bytes_into<'a>(&'a self, i: usize, scratch: &'a mut Vec<u8>) -> &'a [u8] {
        observe!(ScratchRead);
        let (chunk, local) = self.chunk_at(i);
        chunk.bytes_into(local, scratch)
    }

    /// A cursor over the terms, with one scratch for every chunk it reads.
    pub(super) fn cursor(&self) -> DictCursor<'_> {
        DictCursor {
            store: self,
            scratch: Vec::new(),
        }
    }
}

impl WindowBounds for ResidentChunks {
    fn window_count(&self) -> usize {
        self.bounds.len()
    }

    fn bounds(&self, w: usize) -> (&[u8], &[u8]) {
        let ChunkBounds { first, last } = &self.bounds[w];
        (first, last)
    }

    fn extent(&self, w: usize) -> (usize, usize) {
        let span = self.starts.span(w);
        (span.start, span.len())
    }

    fn window_of(&self, rank: usize) -> usize {
        self.starts.chunk_of(rank).0
    }
}

/// Bytes one FSST code expands to at most.
const FSST_SYMBOL_LEN: usize = 8;

/// Output headroom that keeps `decompress_into` on its 8-symbols-at-a-time
/// path, which runs only while `8 * FSST_SYMBOL_LEN` bytes of room are left:
/// a buffer sized exactly to a term's expanded codes falls back to the
/// byte-at-a-time loop.
const FSST_DECODE_HEADROOM: usize = 8 * FSST_SYMBOL_LEN;

/// The code FSST puts before a byte it writes as it is, where no symbol of
/// the table matches.
const FSST_ESCAPE: u8 = 255;

/// How many codes a long term's start is ([`FsstTerms::decode_start_into`]):
/// some 40 bytes of a usual text, which tell most texts apart.
const START_CODES: usize = 16;

/// The room a decode first allocates a scratch with: a term of up to 120 FSST
/// codes, so the probes of a search over usual terms never grow it.
const SCRATCH_SEED_BYTES: usize = 1024;

/// FSST-compressed sorted terms, with the code offsets unpacked for per-row
/// reads.
pub(super) struct FsstTerms {
    /// Kept whole, so the dictionary serializes without recompressing.
    array: FSSTArray,
    /// Code offsets as `u32`, so a per-row read is a slice index: 32-bit
    /// offsets (`u32` or `i32`) are viewed in place, any other width is
    /// converted into a copy.
    offsets: Buffer<u32>,
    /// The chunk's search samples, made on its first search.
    samples: OnceLock<SearchSamples>,
}

/// `array`'s code offsets as `u32`s, so a term's codes are a slice index:
/// 32-bit offsets (`u32` or `i32`) are viewed in place, any other width is
/// converted into a copy, and one a `u32` cannot hold (past 4 GiB of codes,
/// or negative) is a `Deserialization` error naming it. 32-bit ones are
/// viewed as written: store files are trusted, and a negative `i32` offset,
/// which no writer produces, panics its term's read at the slice's bounds
/// check.
pub(crate) fn fsst_code_offsets(array: &FSSTArray) -> Result<Buffer<u32>> {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let offsets = array
        .codes_offsets()
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let refused = |offset: &dyn std::fmt::Display| {
        VortexRdfError::Deserialization(format!(
            "an FSST term chunk's code offset {offset} does not fit a u32"
        ))
    };
    // A foreign writer may store the offsets in any integer width. The macro
    // covers every width, so the conversion cannot fail in its narrower arms
    // and is the identity in its `u32` arm (never reached).
    #[allow(clippy::unnecessary_fallible_conversions, clippy::useless_conversion)]
    let offsets: Buffer<u32> = match offsets.ptype() {
        PType::U32 => offsets.to_buffer::<u32>(),
        PType::I32 => offsets.reinterpret_cast(PType::U32).to_buffer::<u32>(),
        ptype => match_each_integer_ptype!(ptype, |O| {
            offsets
                .as_slice::<O>()
                .iter()
                .map(|&o| u32::try_from(o).map_err(|_| refused(&o)))
                .collect::<Result<_>>()?
        }),
    };
    Ok(offsets)
}

/// The room a scratch needs to decode a term of `codes` FSST codes: each
/// expanded at [`FSST_SYMBOL_LEN`] bytes, plus [`FSST_DECODE_HEADROOM`].
fn decoded_room(codes: usize) -> usize {
    codes * FSST_SYMBOL_LEN + FSST_DECODE_HEADROOM
}

/// `codes`, one term's FSST codes under `table`'s symbol table, decoded into
/// `scratch`, whose bytes it returns. The scratch is first grown to the
/// codes' [`decoded_room`], and to at least [`SCRATCH_SEED_BYTES`].
pub(crate) fn fsst_decode_into<'a>(
    table: &FSSTArray,
    codes: &[u8],
    scratch: &'a mut Vec<u8>,
) -> &'a [u8] {
    scratch.clear();
    scratch.reserve(decoded_room(codes.len()).max(SCRATCH_SEED_BYTES));
    let n = table
        .decompressor()
        .decompress_into(codes, scratch.spare_capacity_mut());
    // SAFETY: `decompress_into` initialized the first `n` bytes.
    unsafe {
        scratch.set_len(n);
    }
    &scratch[..n]
}

impl FsstTerms {
    /// The chunk `array`, its code offsets unpacked ([`fsst_code_offsets`]).
    fn new(array: FSSTArray) -> Result<Self> {
        Ok(Self {
            offsets: fsst_code_offsets(&array)?,
            array,
            samples: OnceLock::new(),
        })
    }

    fn len(&self) -> usize {
        self.array.len()
    }

    /// The heap the code offsets take: none where they view the stored
    /// array's buffer, as plain 32-bit ones do ([`fsst_code_offsets`]).
    #[cfg(feature = "file-io")]
    fn offsets_heap_bytes(&self) -> usize {
        use vortex_array::arrays::Primitive;
        let viewed = (self.array.codes_offsets().as_opt::<Primitive>())
            .is_some_and(|stored| stored.ptype().byte_width() == size_of::<u32>());
        if viewed {
            0
        } else {
            size_of_val(self.offsets.as_slice())
        }
    }

    /// The chunk's search samples, made on its first search; `None` when it
    /// is too short to have any.
    fn samples(&self) -> Option<&SearchSamples> {
        (SearchSamples::count(self.len()) > 0)
            .then(|| self.samples.get_or_init(|| SearchSamples::new(self.len())))
    }

    /// Term `i`'s codes.
    #[inline]
    fn codes(&self, i: usize) -> &[u8] {
        let (start, end) = (self.offsets[i] as usize, self.offsets[i + 1] as usize);
        &self.array.codes_bytes()[start..end]
    }

    /// Term `i` decoded into `scratch`, whose bytes it returns.
    fn decode_into<'a>(&self, i: usize, scratch: &'a mut Vec<u8>) -> &'a [u8] {
        observe!(TermDecompressed);
        self.decode_codes(self.codes(i), scratch)
    }

    /// The bytes term `i` starts with, those its first [`START_CODES`] codes
    /// decode to, decoded into `scratch`; `None` for a term of fewer than
    /// twice as many codes, which is as well decoded whole.
    fn decode_start_into<'a>(&self, i: usize, scratch: &'a mut Vec<u8>) -> Option<&'a [u8]> {
        let codes = self.codes(i);
        if codes.len() < 2 * START_CODES {
            return None;
        }
        observe!(TermStartDecompressed);
        // An escape is not cut from the byte after it, which is never one
        // itself: no byte of UTF-8 is 255.
        let escaped = codes[START_CODES - 1] == FSST_ESCAPE;
        let end = START_CODES - usize::from(escaped);
        Some(self.decode_codes(&codes[..end], scratch))
    }

    /// `codes`, some of one term's, decoded into `scratch`, whose bytes it
    /// returns ([`fsst_decode_into`]).
    #[inline]
    fn decode_codes<'a>(&self, codes: &[u8], scratch: &'a mut Vec<u8>) -> &'a [u8] {
        observe!(
            when scratch.capacity() < decoded_room(codes.len()),
            ScratchGrown {
                fresh: scratch.capacity() == 0
            }
        );
        fsst_decode_into(&self.array, codes, scratch)
    }
}

/// A cursor over a dictionary's terms. A read borrows from the cursor, not
/// the dictionary, because an FSST read decodes into the cursor's scratch:
/// the borrow ends at the next read, so holding several terms at once (a
/// quad's four roles) takes one cursor each.
pub(super) struct DictCursor<'a> {
    store: &'a ResidentChunks,
    /// What an FSST read decodes into, whichever chunk it falls in: a cursor
    /// allocates one buffer, grown to the longest term it reads.
    scratch: Vec<u8>,
}

/// A cursor over one [`TermChunk`], with the scratch an FSST read decodes
/// into (a canonical read borrows the chunk's bytes, and its cursor only
/// carries the scratch on).
pub(super) enum ChunkCursor<'a> {
    Canonical {
        terms: StrColReader<'a>,
        scratch: Vec<u8>,
    },
    Fsst {
        terms: &'a FsstTerms,
        scratch: Vec<u8>,
    },
}

impl<'a> ChunkCursor<'a> {
    /// The chunk's search samples ([`SearchSamples`]), made on its first
    /// search: none for a plaintext chunk, whose reads decompress nothing, or
    /// one too short to have any.
    pub(super) fn samples(&self) -> Option<&'a SearchSamples> {
        match self {
            ChunkCursor::Canonical { .. } => None,
            ChunkCursor::Fsst { terms, .. } => {
                let terms: &'a FsstTerms = terms;
                terms.samples()
            }
        }
    }

    /// Term `local` as a `&str`, borrowed like [`bytes_at`](Self::bytes_at)
    /// and read unchecked ([`trusted_str`]): the chunk must be a Utf8 column
    /// of a store this crate wrote or the caller trusts.
    #[cfg(feature = "file-io")]
    #[inline]
    pub(super) fn str_at(&mut self, local: usize) -> &str {
        trusted_str(self.bytes_at(local))
    }

    /// Term `local`'s bytes, borrowed from the cursor until the next read.
    #[inline]
    pub(super) fn bytes_at(&mut self, local: usize) -> &[u8] {
        match self {
            ChunkCursor::Canonical { terms, .. } => terms.bytes_at(local),
            ChunkCursor::Fsst { terms, scratch } => terms.decode_into(local, scratch),
        }
    }

    /// The bytes term `local` starts with, borrowed likewise, where they
    /// take less to read than the term: `None` for one of few codes
    /// ([`FsstTerms::decode_start_into`]) and for a plaintext one.
    #[inline]
    pub(super) fn start_at(&mut self, local: usize) -> Option<&[u8]> {
        match self {
            ChunkCursor::Canonical { .. } => None,
            ChunkCursor::Fsst { terms, scratch } => terms.decode_start_into(local, scratch),
        }
    }

    /// The cursor's scratch, taken for the next chunk's cursor
    /// ([`TermChunk::cursor_with`]); this one is left an empty one.
    pub(super) fn take_scratch(&mut self) -> Vec<u8> {
        match self {
            ChunkCursor::Canonical { scratch, .. } | ChunkCursor::Fsst { scratch, .. } => {
                std::mem::take(scratch)
            }
        }
    }
}

impl DictCursor<'_> {
    /// Term `i`'s bytes, borrowed from the cursor until the next read. Each
    /// read finds its chunk afresh ([`ChunkStarts::chunk_of`]), by a shift
    /// on a built dictionary: a scan whose terms move between chunks takes
    /// no branch on whether they did.
    #[inline]
    pub(super) fn bytes_at(&mut self, i: usize) -> &[u8] {
        let (chunk, local) = self.store.chunk_at(i);
        chunk.bytes_into(local, &mut self.scratch)
    }

    /// Term `i` as a `&str`, borrowed like [`bytes_at`](Self::bytes_at) and
    /// read unchecked ([`trusted_str`]): the terms must come from a store this
    /// crate wrote or the caller trusts.
    #[inline]
    pub(super) fn str_at(&mut self, i: usize) -> &str {
        trusted_str(self.bytes_at(i))
    }
}

#[cfg(test)]
use super::term_dict::TermDictionary;

#[cfg(test)]
impl TermDictionary {
    /// The held term chunks as arrays, each in its stored encoding.
    pub(crate) fn term_chunks(&self) -> Vec<ArrayRef> {
        self.terms.chunks.iter().map(TermChunk::array).collect()
    }
}

#[cfg(test)]
impl TermChunk {
    /// The address of an FSST chunk's code offsets, for tests that pin
    /// whether they view the leaf's own buffer.
    #[cfg(test)]
    pub(super) fn offsets_addr(&self) -> Option<usize> {
        match self {
            TermChunk::Canonical(_) => None,
            TermChunk::Fsst(f) => Some(f.offsets.as_ptr() as usize),
        }
    }
}

#[cfg(test)]
mod tests;
