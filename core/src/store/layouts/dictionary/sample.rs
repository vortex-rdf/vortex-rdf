//! The FSST training sample of a dictionary's terms (#224). The symbol
//! table a dictionary is compressed with must not depend on how a build
//! split its terms into batches, so it is trained on a sample any split
//! draws identically: the distinct terms of least [`stable_hash`], up to
//! [`SAMPLE_TERMS`] terms and [`SAMPLE_BYTES`] bytes. A dictionary within
//! both limits is its own sample, trained on in byte order as the whole
//! column always was, so its bytes do not change.

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::collections::BTreeSet;

use vortex_array::arrays::VarBinViewArray;
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::memory::BufferAllocatorRef;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_error::VortexResult;
use vortex_fsst::{FSSTArray, fsst_compress, fsst_train_compressor};

use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;

/// Terms a sample holds at most.
pub(crate) const SAMPLE_TERMS: usize = 65_536;

/// Term bytes a sample holds at most.
pub(crate) const SAMPLE_BYTES: usize = 16 << 20;

/// What drawing a sample holds at most beside the terms it borrows: its
/// least keys, one more than [`SAMPLE_TERMS`], in a buffer cut back
/// whenever it fills twice over ([`least`]). The build's budget counts it,
/// and wasm32 has no budget.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) const DRAWN_KEYS_BYTES: usize =
    2 * (SAMPLE_TERMS + 1) * std::mem::size_of::<Key<&'static str>>();

/// A 64-bit hash of `bytes` that never changes across builds, platforms or
/// versions: the bytes taken eight at a time as little-endian words, the
/// last zero-padded, each xored in and multiplied by an odd constant, then
/// the length xored in and splitmix64's finalizer to spread the products'
/// weak low bits. A word at a time, every term of a build is hashed at an
/// eighth of the dependent multiplies a byte at a time takes. A test pins
/// its values: a change re-draws every large dictionary's sample, and with
/// it the dictionary's bytes.
pub(crate) fn stable_hash(bytes: &[u8]) -> u64 {
    const MULTIPLIER: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let (words, rest) = bytes.as_chunks::<8>();
    for &word in words {
        hash = (hash ^ u64::from_le_bytes(word)).wrapping_mul(MULTIPLIER);
    }
    if !rest.is_empty() {
        let mut last = [0; 8];
        last[..rest.len()].copy_from_slice(rest);
        hash = (hash ^ u64::from_le_bytes(last)).wrapping_mul(MULTIPLIER);
    }
    hash ^= bytes.len() as u64;
    hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

/// A sample's limits, `(terms, bytes)`: [`SAMPLE_TERMS`] and
/// [`SAMPLE_BYTES`], or the tests' `SampleSize` hook's.
fn limits() -> (usize, usize) {
    #[cfg(test)]
    if let Some(limits) = crate::store::test_hooks::sample_size() {
        return limits;
    }
    (SAMPLE_TERMS, SAMPLE_BYTES)
}

/// A term's place in a sample's order: its [`stable_hash`], then its
/// bytes, borrowed while a sample is drawn and owned in a [`TermSample`].
type Key<T = Box<str>> = (u64, T);

/// The least keys of `terms`' candidates, the terms no longer than the
/// byte limit, below `below` when given, ascending: one more than the term
/// limit, so the key past the prefix is at hand whichever limit ends it.
/// They are kept in a buffer cut back to them whenever it fills twice over,
/// every key past the greatest kept passed over: in sequence, where a heap
/// of them took a scattered sift a key.
fn least<'a>(
    terms: impl IntoIterator<Item = &'a str>,
    below: Option<Key<&str>>,
) -> Vec<Key<&'a str>> {
    observe!(SampleDrawn);
    let (max_terms, max_bytes) = limits();
    let keep = max_terms.saturating_add(1);
    let terms = terms.into_iter();
    let mut least = Vec::with_capacity(terms.size_hint().0.min(keep.saturating_mul(2)));
    // No key at or past it is among the least `keep`.
    let mut bound = below;
    for term in terms.filter(|t| t.len() <= max_bytes) {
        let key = (stable_hash(term.as_bytes()), term);
        if bound.is_some_and(|bound| key >= bound) {
            continue;
        }
        least.push(key);
        if least.len() == keep.saturating_mul(2) {
            bound = Some(cut(&mut least, keep));
        }
    }
    if least.len() > keep {
        cut(&mut least, keep);
    }
    least.sort_unstable();
    least
}

/// `keys` cut back to their least `keep`, and the greatest of those.
fn cut<'a>(keys: &mut Vec<Key<&'a str>>, keep: usize) -> Key<&'a str> {
    let (_, greatest, _) = keys.select_nth_unstable(keep - 1);
    let greatest = *greatest;
    keys.truncate(keep);
    greatest
}

/// The longest prefix of `ordered`, ascending keys, within a sample's
/// limits, and the key right past it when they leave one out.
fn take_prefix<T: AsRef<str>>(
    ordered: impl Iterator<Item = Key<T>>,
) -> (Vec<Key<T>>, Option<Key<T>>) {
    let (max_terms, max_bytes) = limits();
    let mut picked = Vec::new();
    let mut bytes = 0;
    for key in ordered {
        let len = key.1.as_ref().len();
        if picked.len() == max_terms || bytes + len > max_bytes {
            return (picked, Some(key));
        }
        bytes += len;
        picked.push(key);
    }
    (picked, None)
}

/// The training sample of a set of distinct terms: of the terms no longer
/// than the byte limit, ordered by [`Key`], the longest prefix within both
/// limits. The terms past the byte limit could never be sampled, so they are
/// no candidates and end nothing. A set's batches folded in one by one
/// ([`absorb`](Self::absorb)) leave the sample of the set: the out-of-core
/// build folds in each batch as it closes. A build that trains while it
/// holds its terms draws their sample borrowed ([`TermCompressor::train`]),
/// so wasm32, which builds in memory, has no use for one.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) struct TermSample {
    picked: BTreeSet<Key>,
    /// The bytes of the terms picked.
    bytes: usize,
    /// The candidate right past the prefix, when the limits left one out:
    /// what keeps a later batch from adding a term the whole set's sample
    /// would not reach.
    past: Option<Key>,
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
impl TermSample {
    /// The sample of no terms.
    pub(crate) fn new() -> Self {
        Self {
            picked: BTreeSet::new(),
            bytes: 0,
            past: None,
        }
    }

    /// Fold in `terms`, distinct terms disjoint from or overlapping those
    /// sampled so far: the sample becomes that of every term folded in.
    ///
    /// No key at or past `past` can join: that term is a candidate of the
    /// union, so the union's prefix ends at it or before. Below it, the
    /// batch's least keys are drawn borrowed ([`least`]) and added in
    /// ascending order, a term boxed as it joins; while the picked terms
    /// break a limit, the greatest is dropped and becomes `past`, the first
    /// key the union's prefix leaves out. So a batch costs its least keys,
    /// borrowed, and at most one term past the limits beside the sample.
    pub(crate) fn absorb<'a>(&mut self, terms: impl IntoIterator<Item = &'a str>) {
        let (max_terms, max_bytes) = limits();
        let below = self.past.as_ref().map(|(hash, term)| (*hash, &**term));
        for (hash, term) in least(terms, below) {
            if (self.past.as_ref()).is_some_and(|(at, past)| (hash, term) >= (*at, &**past)) {
                break;
            }
            if self.picked.insert((hash, Box::from(term))) {
                self.bytes += term.len();
                while self.picked.len() > max_terms || self.bytes > max_bytes {
                    let dropped = self.picked.pop_last().expect("a sample past a limit");
                    self.bytes -= dropped.1.len();
                    self.past = Some(dropped);
                }
            }
        }
    }

    /// The sample of `terms`, which are distinct.
    #[cfg(test)]
    fn of<'a>(terms: impl IntoIterator<Item = &'a str>) -> Self {
        let mut sample = Self::new();
        sample.absorb(terms);
        sample
    }

    /// The sampled terms in byte order, the order they are trained in.
    pub(crate) fn byte_ordered(&self) -> Vec<&str> {
        let mut terms: Vec<&str> = self.picked.iter().map(|(_, t)| &**t).collect();
        terms.sort_unstable();
        terms
    }

    /// An FSST compressor trained on the sample in byte order.
    pub(crate) fn train(&self) -> Result<TermCompressor> {
        TermCompressor::train_in_order(self.byte_ordered())
    }
}

/// A trained FSST compressor, held behind the one call a dictionary makes
/// of it: vortex-fsst does not export the compressor's type, and naming it
/// would take a dependency on the `fsst-rs` crate it wraps.
pub(crate) struct TermCompressor {
    compress: Box<CompressFn>,
}

/// What [`TermCompressor`] holds: `fsst_compress` closed over a trained
/// compressor.
type CompressFn = dyn Fn(&ArrayRef, &mut ExecutionCtx) -> VortexResult<FSSTArray> + Send + Sync;

impl TermCompressor {
    /// A compressor trained on the sample of `terms`, which are distinct:
    /// the one a [`TermSample`] that absorbed them trains, drawn without
    /// copying a term out, for a build that trains while it holds its terms.
    /// Terms whose candidates fit both limits are their own sample: they are
    /// counted first, and then trained on in byte order with none hashed.
    pub(crate) fn train<'a, I>(terms: I) -> Result<Self>
    where
        I: IntoIterator<Item = &'a str>,
        I::IntoIter: Clone,
    {
        let (max_terms, max_bytes) = limits();
        let terms = terms.into_iter();
        let candidates = terms.clone().filter(|t| t.len() <= max_bytes);
        let mut held = (0, 0);
        let fits = candidates.clone().all(|term| {
            held = (held.0 + 1, held.1 + term.len());
            held.0 <= max_terms && held.1 <= max_bytes
        });
        if fits {
            let mut all: Vec<&str> = candidates.collect();
            all.sort_unstable();
            return Self::train_in_order(all);
        }
        let (picked, _) = take_prefix(least(terms, None).into_iter());
        let mut picked: Vec<&str> = picked.into_iter().map(|(_, term)| term).collect();
        picked.sort_unstable();
        Self::train_in_order(picked)
    }

    /// A compressor trained on `terms` in the order given: a sample's, in
    /// byte order.
    fn train_in_order(terms: Vec<&str>) -> Result<Self> {
        let sample = VarBinViewArray::from_iter_str(terms).into_array();
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let compressor = fsst_train_compressor(&sample, &mut ctx)?;
        Ok(Self {
            compress: Box::new(move |array, ctx| fsst_compress(array, &compressor, ctx)),
        })
    }

    /// `array`, a `VarBinView` string column, FSST-compressed with this
    /// compressor's symbol table.
    pub(crate) fn compress(&self, array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<FSSTArray> {
        Ok((self.compress)(array, ctx)?)
    }

    /// The terms `column` gathered, FSST-compressed into one array: a
    /// dictionary window, or a block of a build's block store.
    pub(crate) fn compress_column(&self, column: TermColumn) -> Result<FSSTArray> {
        let mut builder = column.0;
        let terms = builder.finish_into_varbinview().into_array();
        self.compress(&terms, &mut VORTEX_SESSION.create_execution_ctx())
    }
}

/// Terms gathered for a [`TermCompressor`] to compress together, a
/// dictionary window or a block of a build's block store: each is copied
/// once, as it arrives, into the string column the compressor reads, so a
/// filling window is held once.
pub(crate) struct TermColumn(VarBinViewBuilder);

impl TermColumn {
    pub(crate) fn new() -> Self {
        Self(VarBinViewBuilder::with_capacity_in(
            DType::Utf8(Nullability::NonNullable),
            0,
            BufferAllocatorRef::statically_allocated(),
        ))
    }

    /// Append `term`.
    pub(crate) fn push(&mut self, term: &str) {
        self.0.append_value(term);
    }

    /// The terms gathered.
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests;
