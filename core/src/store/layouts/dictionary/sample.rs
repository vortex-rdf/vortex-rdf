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
    let mut words = bytes.chunks_exact(8);
    for word in &mut words {
        let word = u64::from_le_bytes(word.try_into().expect("eight bytes"));
        hash = (hash ^ word).wrapping_mul(MULTIPLIER);
    }
    let rest = words.remainder();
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
mod tests {
    use vortex_array::arrays::VarBinViewArray;
    use vortex_array::{IntoArray, VortexSessionExecute};

    use super::*;
    use crate::observe::{Event, Recorder};
    use crate::session::VORTEX_SESSION;
    use crate::store::array::serialized_bytes;
    use crate::store::test_hooks::SampleSize;
    use crate::tests::heap::peak_growth;

    /// The values a word at a time gives, the last word zero-padded and the
    /// length folded in: a word and the same word with a zero byte after it
    /// hash apart.
    #[test]
    fn the_stable_hash_is_pinned() {
        assert_eq!(stable_hash(b""), 0xf52a_15e9_a9b5_e89b);
        assert_eq!(stable_hash(b"a"), 0x80c4_b095_2edd_6a61);
        assert_eq!(
            stable_hash(b"<http://example.org/a>"),
            0xf35a_669f_297d_66cc
        );
        assert_eq!(stable_hash("\"café\"@fr".as_bytes()), 0x4c7a_9284_1055_70a1);
        assert_eq!(stable_hash(b"abcdefgh"), 0x40b0_35bb_383d_2323);
        assert_eq!(stable_hash(b"abcdefgh\0"), 0xbae1_b7bd_d66d_92ca);
    }

    /// `terms` in a sample's order: by hash, then by bytes.
    fn by_hash<'a>(terms: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
        let mut terms: Vec<&str> = terms.into_iter().collect();
        terms.sort_unstable_by_key(|t| (stable_hash(t.as_bytes()), *t));
        terms
    }

    fn byte_order(mut terms: Vec<&str>) -> Vec<&str> {
        terms.sort_unstable();
        terms
    }

    fn iris(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("<http://x/{i}>")).collect()
    }

    #[test]
    fn a_sample_holds_the_terms_of_least_hash() {
        let _size = SampleSize::set((3, usize::MAX));
        let terms = iris(40);
        let want = byte_order(by_hash(terms.iter().map(String::as_str))[..3].to_vec());
        let sample = TermSample::of(terms.iter().map(String::as_str));
        assert_eq!(sample.byte_ordered(), want);
        assert_eq!(sample.byte_ordered().len(), 3);
    }

    /// A sample drawn through its buffer, cut back many times over, is the
    /// one every key sorted gives: the same terms, and the same key past
    /// them, whichever limit ends it.
    #[test]
    fn a_sample_drawn_through_cuts_is_the_one_every_key_sorted_gives() {
        let terms = iris(200);
        let sorted = by_hash(terms.iter().map(String::as_str));
        for limits in [
            (1, usize::MAX),
            (3, usize::MAX),
            (7, 300),
            (50, usize::MAX),
            (199, 1 << 20),
        ] {
            let _size = SampleSize::set(limits);
            let drawn = TermSample::of(terms.iter().map(String::as_str));
            let (every, past) = take_prefix(sorted.iter().map(|t| (stable_hash(t.as_bytes()), *t)));
            let picked: Vec<Key<&str>> = (drawn.picked.iter())
                .map(|(hash, term)| (*hash, &**term))
                .collect();
            assert_eq!(picked, every, "{limits:?}");
            let drawn_past = drawn.past.as_ref().map(|(hash, term)| (*hash, &**term));
            assert_eq!(drawn_past, past, "{limits:?}");
        }
    }

    #[test]
    fn a_sample_stops_before_the_term_past_its_byte_cap() {
        let terms = iris(40);
        let order = by_hash(terms.iter().map(String::as_str));
        // Room for the two least, not for the third (12 bytes at least).
        let _size = SampleSize::set((100, order[0].len() + order[1].len() + 1));
        let sample = TermSample::of(terms.iter().map(String::as_str));
        assert_eq!(sample.byte_ordered(), byte_order(order[..2].to_vec()));
    }

    /// Three terms in hash order: the short term of least hash `a`, the
    /// first long term `u` past it, and a short term `v` past `u`. Under a
    /// byte cap of `a` and `u` less one byte, `u` ends the sample, and `v`,
    /// which would fit, stays out: a sample is a prefix.
    fn short_long_short() -> (String, String, String) {
        let shorts: Vec<String> = (0..500).map(|i| format!("s{i}")).collect();
        let longs: Vec<String> = (0..500).map(|i| format!("{i:>100}")).collect();
        let key = |t: &String| (stable_hash(t.as_bytes()), t.clone());
        let a = shorts.iter().min_by_key(|t| key(t)).unwrap();
        let u = longs
            .iter()
            .filter(|t| key(t) > key(a))
            .min_by_key(|t| key(t))
            .unwrap();
        let v = shorts
            .iter()
            .filter(|t| key(t) > key(u))
            .min_by_key(|t| key(t))
            .unwrap();
        (a.clone(), u.clone(), v.clone())
    }

    #[test]
    fn a_sample_takes_no_term_past_the_first_that_breaks_its_cap() {
        let (a, u, v) = short_long_short();
        let _size = SampleSize::set((100, a.len() + u.len() - 1));
        let sample = TermSample::of([a.as_str(), u.as_str(), v.as_str()]);
        assert_eq!(sample.byte_ordered(), [a.as_str()]);
    }

    /// `u` breaks the cap in its own batch, so the batch leaves it out of
    /// the sample, and `v`, in a later batch, would fit: the sample must
    /// still stop at `u`, as the sample of all three does.
    #[test]
    fn a_term_past_the_byte_cap_in_its_own_batch_still_ends_a_folded_sample() {
        let (a, u, v) = short_long_short();
        let _size = SampleSize::set((100, a.len() + u.len() - 1));
        let mut folded = TermSample::of([a.as_str(), u.as_str()]);
        folded.absorb([v.as_str()]);
        assert_eq!(folded.byte_ordered(), [a.as_str()]);
    }

    /// A term longer than the byte cap could never be sampled, so it is no
    /// candidate: it does not end the sample of the terms around it.
    #[test]
    fn a_term_longer_than_the_byte_cap_is_no_candidate() {
        let terms = iris(40);
        // A 1,000-byte term ahead of all of them in hash order.
        let least = terms
            .iter()
            .map(|t| stable_hash(t.as_bytes()))
            .min()
            .unwrap();
        let huge = (0..)
            .map(|i| format!("{i:h>1000}"))
            .find(|t| stable_hash(t.as_bytes()) < least)
            .unwrap();
        let _size = SampleSize::set((10, 999));
        let with_huge = TermSample::of(terms.iter().map(String::as_str).chain([huge.as_str()]));
        let without = TermSample::of(terms.iter().map(String::as_str));
        assert_eq!(with_huge.byte_ordered(), without.byte_ordered());
        assert_eq!(with_huge.byte_ordered().len(), 10);
    }

    /// 300 terms of 1 to 40 bytes, split into three overlapping batches
    /// (every seventh term in all three).
    fn uneven_batches() -> (Vec<String>, [Vec<String>; 3]) {
        let terms: Vec<String> = (0..300usize)
            .map(|i| format!("{i:0>width$}", width = 1 + i * 7 % 40))
            .collect();
        let mut batches: [Vec<String>; 3] = Default::default();
        for (i, t) in terms.iter().enumerate() {
            for (b, batch) in batches.iter_mut().enumerate() {
                if i % 7 == 0 || i % 3 == b {
                    batch.push(t.clone());
                }
            }
        }
        (terms, batches)
    }

    fn sample_of(terms: &[String]) -> TermSample {
        TermSample::of(terms.iter().map(String::as_str))
    }

    /// Batches folded in, in any order, leave the sample of their union:
    /// the same terms, and the same key past them.
    #[test]
    fn batches_folded_in_any_order_leave_the_sample_of_the_union() {
        let (terms, [b0, b1, b2]) = uneven_batches();
        for limits in [
            (5, usize::MAX),
            (50, usize::MAX),
            (50, 400),
            (7, 60),
            (1_000, usize::MAX),
            (1_000, 300),
            (1_000, 40),
        ] {
            let _size = SampleSize::set(limits);
            let whole = sample_of(&terms);
            for order in [[&b0, &b1, &b2], [&b1, &b0, &b2], [&b2, &b1, &b0]] {
                let mut folded = TermSample::new();
                for batch in order {
                    folded.absorb(batch.iter().map(String::as_str));
                }
                assert_eq!(folded.byte_ordered(), whole.byte_ordered(), "{limits:?}");
                assert_eq!(folded.past, whole.past, "{limits:?}");
            }
        }
    }

    /// A batch folded into a full sample is drawn borrowed, below the
    /// sample's own `past`: the heap grows by the batch's least keys and a
    /// term, never by a second sample of boxed terms.
    #[test]
    fn absorbing_a_batch_holds_no_second_sample() {
        let _size = SampleSize::set((1_000, usize::MAX));
        let long = |batch: usize| -> Vec<String> {
            (0..4_000)
                .map(|i| format!("{batch}/{i}/{}", "x".repeat(2_000)))
                .collect()
        };
        let (first, second) = (long(0), long(1));
        let mut sample = TermSample::new();
        sample.absorb(first.iter().map(String::as_str));
        let held: usize = sample.byte_ordered().iter().map(|t| t.len()).sum();
        assert!(held > 2_000_000, "{held}");
        let ((), growth) = peak_growth(|| sample.absorb(second.iter().map(String::as_str)));
        assert!(
            growth < held / 10,
            "grew {growth} B beside a {held}-byte sample"
        );
    }

    #[test]
    fn a_small_dictionary_is_its_own_sample_in_byte_order() {
        let terms = iris(1_000);
        let sample = sample_of(&terms);
        assert_eq!(
            sample.byte_ordered(),
            byte_order(terms.iter().map(String::as_str).collect())
        );
    }

    /// Distinct terms of words and numbers in byte order, as a build hands
    /// them over: varied enough that a sample of other terms, or of the same
    /// terms in another order, trains another symbol table.
    fn worded(n: usize) -> Vec<String> {
        const WORDS: [&str; 8] = [
            "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
        ];
        let mut terms: Vec<String> = (0..n)
            .map(|i| match i % 3 {
                0 => format!(
                    "<http://example.org/{}/{}>",
                    WORDS[i % 8],
                    i * 7_919 % 10_007
                ),
                1 => format!("\"{} {} {i}\"@en", WORDS[i * 5 % 8], WORDS[i * 3 % 8]),
                _ => format!("\"{}\"^^<http://www.w3.org/2001/XMLSchema#integer>", i * 31),
            })
            .collect();
        terms.sort_unstable();
        terms
    }

    /// Trained on borrowed terms, a compressor is the one their sample,
    /// copied out, trains: the same terms in the same order, whichever limit
    /// ends the sample, or none.
    #[test]
    fn training_on_borrowed_terms_trains_the_sampled_compressor() {
        let terms = worded(400);
        let probe = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str)).into_array();
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        for limits in [
            (1, usize::MAX),
            (40, usize::MAX),
            (40, 600),
            (1_000, 2_000),
            (1_000, usize::MAX),
        ] {
            let _size = SampleSize::set(limits);
            let borrowed = TermCompressor::train(terms.iter().map(String::as_str)).unwrap();
            let copied = sample_of(&terms).train().unwrap();
            assert_eq!(
                serialized_bytes(&borrowed.compress(&probe, &mut ctx).unwrap().into_array()),
                serialized_bytes(&copied.compress(&probe, &mut ctx).unwrap().into_array()),
                "{limits:?}"
            );
        }
    }

    /// A set within both limits is its own sample, so training takes all of
    /// it in byte order, however it is handed over, without drawing a
    /// sample by hash; past a limit it draws one.
    #[test]
    fn a_set_within_the_limits_trains_without_drawing_a_sample() {
        let terms = worded(400);
        let probe = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str)).into_array();
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let mut rec = Recorder::start();
        let sorted = TermCompressor::train(terms.iter().map(String::as_str)).unwrap();
        let reversed = TermCompressor::train(terms.iter().rev().map(String::as_str)).unwrap();
        assert_eq!(rec.take_count(&Event::SampleDrawn), 0);
        assert_eq!(
            serialized_bytes(&sorted.compress(&probe, &mut ctx).unwrap().into_array()),
            serialized_bytes(&reversed.compress(&probe, &mut ctx).unwrap().into_array()),
        );
        let _size = SampleSize::set((399, usize::MAX));
        TermCompressor::train(terms.iter().map(String::as_str)).unwrap();
        assert_eq!(rec.take_count(&Event::SampleDrawn), 1);
    }

    #[test]
    fn training_on_split_batches_equals_training_on_the_whole() {
        let _size = SampleSize::set((40, usize::MAX));
        let terms: Vec<String> = (0..500)
            .map(|i| format!("<http://example.org/item/{i}>"))
            .collect();
        let mut merged = TermSample::new();
        for part in terms.chunks(125) {
            merged.absorb(part.iter().map(String::as_str));
        }
        let whole = sample_of(&terms);
        let probe = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str)).into_array();
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let from_merged = merged.train().unwrap().compress(&probe, &mut ctx).unwrap();
        let from_whole = whole.train().unwrap().compress(&probe, &mut ctx).unwrap();
        assert_eq!(
            serialized_bytes(&from_merged.into_array()),
            serialized_bytes(&from_whole.into_array())
        );
    }
}
