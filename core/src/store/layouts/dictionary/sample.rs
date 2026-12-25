//! The FSST training sample of an out-of-core string-layout build's terms
//! (#224): the one symbol table its block store
//! ([`BlockStore`](crate::store::builders::batches::BlockStore)) is
//! compressed with must not depend on how the build split its terms into
//! batches, so it is trained on a sample any split draws identically: the
//! distinct terms of least [`stable_hash`], up to [`SAMPLE_TERMS`] terms and
//! [`SAMPLE_BYTES`] bytes. A dictionary trains no sample: each of its
//! windows is compressed with a table trained on that window's terms
//! ([`WindowBuilder`](super::windows::WindowBuilder)).

use std::collections::BTreeSet;

use vortex_array::arrays::VarBinViewArray;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_error::VortexResult;
use vortex_fsst::{FSSTArray, fsst_compress, fsst_train_compressor};

use super::windows::TermColumn;
use crate::error::Result;
use crate::session::VORTEX_SESSION;

/// Terms a sample holds at most.
pub(crate) const SAMPLE_TERMS: usize = 65_536;

/// Term bytes a sample holds at most.
pub(crate) const SAMPLE_BYTES: usize = 16 << 20;

/// What drawing a sample holds at most beside the terms it borrows: its
/// least keys, one more than [`SAMPLE_TERMS`], in a buffer cut back
/// whenever it fills twice over ([`least`]). The build's budget counts it.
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

/// The training sample of a set of distinct terms: of the terms no longer
/// than the byte limit, ordered by [`Key`], the longest prefix within both
/// limits. The terms past the byte limit could never be sampled, so they are
/// no candidates and end nothing. A set's batches folded in one by one
/// ([`absorb`](Self::absorb)) leave the sample of the set: the out-of-core
/// build folds in each batch as it closes.
pub(crate) struct TermSample {
    picked: BTreeSet<Key>,
    /// The bytes of the terms picked.
    bytes: usize,
    /// The candidate right past the prefix, when the limits left one out:
    /// what keeps a later batch from adding a term the whole set's sample
    /// would not reach.
    past: Option<Key>,
}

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

/// A trained FSST compressor, held behind the one call a block store makes
/// of it: vortex-fsst does not export the compressor's type, and naming it
/// would take a dependency on the `fsst-rs` crate it wraps.
pub(crate) struct TermCompressor {
    compress: Box<CompressFn>,
}

/// What [`TermCompressor`] holds: `fsst_compress` closed over a trained
/// compressor.
type CompressFn = dyn Fn(&ArrayRef, &mut ExecutionCtx) -> VortexResult<FSSTArray> + Send + Sync;

impl TermCompressor {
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

    /// The terms `column` gathered, FSST-compressed into one array: a block
    /// of a build's block store.
    pub(crate) fn compress_column(&self, column: TermColumn) -> Result<FSSTArray> {
        self.compress(
            &column.into_array(),
            &mut VORTEX_SESSION.create_execution_ctx(),
        )
    }
}

#[cfg(test)]
mod tests;
