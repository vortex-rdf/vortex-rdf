//! The searches over a virtual index range that every probe node runs:
//! bisection, and the interpolating search over ascending values; and what
//! an equality search gathers ([`EqSink`]): a count, the offsets or their
//! bits.

use std::ops::Range;

use vortex_buffer::{collect_bool_word, collect_bool_words_multiversioned};

use crate::dict::{CodeOf, DictNode};
use crate::node::{FL_CHUNK, Node};

/// Split points [`search_ascending`] may place by interpolation.
const INTERPOLATION_STEPS: usize = 4;

/// Windows up to this many values [`search_ascending`] splits at their middle:
/// a split by value saves little on so few.
const INTERPOLATION_MIN: usize = 16;

/// The first index of `0..n` whose value is `>= needle`, over values
/// ascending in that range: what `partition(n, |i| value(i) < needle)`
/// returns, with fewer reads where the values are spread evenly. It bisects
/// until a probe has landed on each side of the needle, then, while the
/// window is wider than [`INTERPOLATION_MIN`] and the two values bracketing it
/// span at least a quarter of its width, splits it where an even spread
/// between them puts the needle, for up to [`INTERPOLATION_STEPS`] splits, and
/// bisects the rest. Every split lies inside the window, so the answer is the
/// bisection's; the bracketing values are ones the probes read anyway, so long
/// plateaus and small windows cost what bisection does.
///
/// Inline the search so the optimizer can specialize it for the probe.
#[inline]
pub(crate) fn search_ascending(n: usize, value: impl Fn(usize) -> u64, needle: u64) -> usize {
    ascending(n, value, needle).0
}

/// [`search_ascending`], with the first position its probes found holding a
/// value `> needle` (`n` when none did): the end of the needle's rows lies
/// between the answer and it, so the rows are bounded with no further read.
pub(crate) fn search_ascending_capped(
    n: usize,
    value: impl Fn(usize) -> u64,
    needle: u64,
) -> (usize, usize) {
    ascending(n, value, needle)
}

/// The search [`search_ascending_capped`] answers, built where its caller
/// is (`#[inline]`, see [`search_ascending`]).
#[inline]
fn ascending(n: usize, value: impl Fn(usize) -> u64, needle: u64) -> (usize, usize) {
    // The answer is in [lo, hi]. Bisect until a probe has landed on each side
    // of the needle: below = value(lo - 1) < needle <= value(hi) = at.
    let (mut lo, mut hi, mut past) = (0usize, n, n);
    let mut probe = |i: usize| {
        let v = value(i);
        if v > needle && i < past {
            past = i;
        }
        v
    };
    let (mut below, mut at) = (None, None);
    while lo < hi && (below.is_none() || at.is_none()) {
        let mid = lo + (hi - lo) / 2;
        let v = probe(mid);
        if v < needle {
            (lo, below) = (mid + 1, Some(v));
        } else {
            (hi, at) = (mid, Some(v));
        }
    }
    // Interpolate between them while the window is wide and its values are
    // spread; bisect what is left.
    if let (Some(mut b), Some(mut a)) = (below, at) {
        for _ in 0..INTERPOLATION_STEPS {
            let width = hi - lo;
            if width <= INTERPOLATION_MIN || a - b < width as u64 / 4 {
                break;
            }
            // Between positions lo - 1 and hi, which hold b and a.
            let ahead = u128::from(needle - b) * (width as u128 + 1) / u128::from(a - b);
            let split = (lo - 1 + ahead as usize).clamp(lo, hi - 1);
            let v = probe(split);
            if v < needle {
                (lo, b) = (split + 1, v);
            } else {
                (hi, a) = (split, v);
            }
        }
    }
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if probe(mid) < needle {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    (lo, past)
}

/// `partition_point` over a virtual index range, probing through a closure.
pub(crate) fn partition(n: usize, mut below: impl FnMut(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (0usize, n);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if below(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// How many of a slice's first items [`gallop`] walks before it gallops:
/// a walk's probe costs least, so a read whose chunks hold a few dozen of
/// its indices finds each chunk's end at a walk's cost.
const WALK: usize = 64;

/// The [`slice::partition_point`] of `items`, found from their start: a walk
/// over the first [`WALK`], then a gallop (`WALK`, `WALK + 2`, `WALK + 6`, …)
/// to an item that isn't below and a bisection of the stretch before it, so
/// an answer `k` past the walk costs about `2·log2(k)` probes however many
/// the items.
#[inline]
pub(crate) fn gallop<T>(items: &[T], mut below: impl FnMut(&T) -> bool) -> usize {
    let walk = items.len().min(WALK);
    if let Some(k) = items[..walk].iter().position(|item| !below(item)) {
        return k;
    }
    // Every item before `lo` is below; the next probe is `step` past it.
    let (mut lo, mut step) = (walk, 1);
    while lo + step <= items.len() && below(&items[lo + step - 1]) {
        lo += step;
        step <<= 1;
    }
    let hi = (lo + step - 1).min(items.len());
    lo + items[lo..hi].partition_point(below)
}

/// What an equality search gathers from its window, handed the matching
/// offsets in ascending order: a count of them ([`Count`]), the offsets
/// themselves ([`Offsets`]) or a bit for each ([`Bits`]).
pub(crate) trait EqSink {
    /// Every offset in `offsets` matches.
    fn run(&mut self, offsets: Range<usize>);

    /// Offset `at + k` matches where `values[k] == needle`.
    fn matching<T: Copy + PartialEq>(&mut self, at: usize, values: &[T], needle: T);

    /// The code to search a window's codes for, where its `rows` rows are
    /// stored through `dict` and its values hold `needle`; `None` to read the
    /// window instead, as where the values to look through outnumber its
    /// rows.
    fn code_in(&mut self, dict: &DictNode<'_>, needle: u64, rows: usize) -> Option<CodeOf> {
        (dict.values_len() <= rows).then(|| dict.code_of(needle))
    }
}

/// Counts the matching offsets.
pub(crate) struct Count(pub(crate) usize);

impl EqSink for Count {
    fn run(&mut self, offsets: Range<usize>) {
        self.0 += offsets.len();
    }

    fn matching<T: Copy + PartialEq>(&mut self, _: usize, values: &[T], needle: T) {
        self.0 += if size_of::<T>() < size_of::<u64>() {
            // A byte tally avoids widening each comparison to `usize`.
            // Limit each block to 255 values so even all matches fit in a byte.
            values
                .chunks(usize::from(u8::MAX))
                .map(|block| {
                    let tally = block
                        .iter()
                        .fold(0u8, |tally, &v| tally + u8::from(v == needle));
                    usize::from(tally)
                })
                .sum::<usize>()
        } else {
            values.iter().filter(|&&v| v == needle).count()
        };
    }
}

/// Appends the matching offsets.
pub(crate) struct Offsets<'v>(pub(crate) &'v mut Vec<usize>);

impl EqSink for Offsets<'_> {
    fn run(&mut self, offsets: Range<usize>) {
        self.0.extend(offsets);
    }

    fn matching<T: Copy + PartialEq>(&mut self, at: usize, values: &[T], needle: T) {
        each_hits(at, values, needle, |at, mut hits| {
            while hits != 0 {
                self.0.push(at + hits.trailing_zeros() as usize);
                hits &= hits - 1;
            }
        });
    }
}

/// The most values of a dictionary, for each row of a window, that an
/// [`EqSearch`] looks through for its needle's code rather than read the
/// window through the dictionary: a window of 1,024 rows looks through any
/// dictionary a Vortex writer makes, of 65,535 values at most.
pub(crate) const CODE_SEARCH_VALUES: usize = 64;

/// Sets a bit for each matching offset, bit `k % 64` of word `k / 64` for
/// offset `k`, and leaves the others.
struct Bits<'v> {
    words: &'v mut [u64],
    /// The needle's code in each dictionary looked through so far, kept for
    /// the windows after, by the dictionary's address.
    codes: &'v mut Vec<(usize, CodeOf)>,
}

impl Bits<'_> {
    /// Sets the bit of offset `at + k` for each bit `k` of `hits`.
    fn set(&mut self, at: usize, hits: u64) {
        let (word, bit) = (at / 64, at % 64);
        self.words[word] |= hits << bit;
        if bit != 0 && hits >> (64 - bit) != 0 {
            self.words[word + 1] |= hits >> (64 - bit);
        }
    }
}

impl EqSink for Bits<'_> {
    fn run(&mut self, offsets: Range<usize>) {
        for at in offsets.clone().step_by(64) {
            let n = (offsets.end - at).min(64);
            self.set(at, u64::MAX >> (64 - n));
        }
    }

    fn matching<T: Copy + PartialEq>(&mut self, at: usize, values: &[T], needle: T) {
        each_hits(at, values, needle, |at, hits| self.set(at, hits));
    }

    fn code_in(&mut self, dict: &DictNode<'_>, needle: u64, rows: usize) -> Option<CodeOf> {
        let at = std::ptr::from_ref(dict).addr();
        // From the last one kept: most windows lie where the one before did.
        if let Some((_, code)) = self.codes.iter().rev().find(|(dict, _)| *dict == at) {
            return Some(*code);
        }
        if dict.values_len() > CODE_SEARCH_VALUES.saturating_mul(rows) {
            return None;
        }
        let code = dict.code_of(needle);
        self.codes.push((at, code));
        Some(code)
    }
}

/// A search for the values of a column that equal one needle, in window after
/// window ([`SortedProbe::eq_search`](crate::SortedProbe::eq_search)), in
/// any order. It finds them as
/// [`SortedProbe::eq_offsets`](crate::SortedProbe::eq_offsets) does, but
/// looks for the needle among a dictionary's values once and keeps its code:
/// every later window searches the codes alone, where `eq_offsets` looks
/// again, or reads a window of fewer rows than the dictionary has values.
pub struct EqSearch<'p> {
    root: &'p Node<'p>,
    needle: u64,
    /// As [`Bits::codes`] keeps them.
    codes: Vec<(usize, CodeOf)>,
}

impl<'p> EqSearch<'p> {
    pub(crate) fn new(root: &'p Node<'p>, needle: u64) -> Self {
        let codes = Vec::new();
        Self {
            root,
            needle,
            codes,
        }
    }

    /// Sets a bit of `out` for each of the `len` values from `start` that
    /// equals the needle, bit `k % 64` of word `k / 64` for the value at
    /// `start + k`, and leaves the other bits as they are: the matches in a
    /// form that several columns' searches combine a word at a time.
    ///
    /// # Panics
    /// Panics if the column holds fewer than `start + len` values, or `out`
    /// fewer than `len` bits.
    pub fn set_bits(&mut self, start: usize, len: usize, out: &mut [u64]) {
        assert!(
            (start.checked_add(len)).is_some_and(|end| end <= self.root.len()),
            "{len} values from {start} out of bounds"
        );
        assert!(
            len.div_ceil(64) <= out.len(),
            "{len} bits need more than {} words",
            out.len()
        );
        let codes = &mut self.codes;
        let mut bits = Bits { words: out, codes };
        self.root.eq_into(start, len, self.needle, 0, &mut bits);
    }
}

/// Compares `values` to `needle`, 64 at a time, and hands `take` each 64 that
/// hold a match: the offset of their first value, where `at` is the offset of
/// `values`' first, and a word with bit `k` set where the value `k` places on
/// matches.
///
/// The compare branches on no value, as a processor can't foresee which ones
/// match. It takes a whole chunk as an array: with its length known, the
/// compiler checks no index and compares many values at once.
fn each_hits<T: Copy + PartialEq>(
    at: usize,
    values: &[T],
    needle: T,
    mut take: impl FnMut(usize, u64),
) {
    let (chunks, rest) = values.as_chunks::<FL_CHUNK>();
    for (at, chunk) in (at..).step_by(FL_CHUNK).zip(chunks) {
        let mut words = [0; FL_CHUNK / 64];
        collect_bool_words_multiversioned(&mut words, FL_CHUNK, |k| chunk[k] == needle);
        for (at, hits) in (at..).step_by(64).zip(words) {
            if hits != 0 {
                take(at, hits);
            }
        }
    }
    let at = at + values.len() - rest.len();
    for (at, values) in (at..).step_by(64).zip(rest.chunks(64)) {
        let hits = collect_bool_word(values.len(), |k| values[k] == needle);
        if hits != 0 {
            take(at, hits);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `gallop` counts the items `partition_point` does: an answer `k` under
    /// [`WALK`] in the `k + 1` probes of a walk, and one past it in about
    /// `WALK + 2·log2(k)` however long the slice, so a chunk's few indices
    /// cost what a walk does and its many a few dozen.
    #[test]
    fn gallops_to_the_partition_point() {
        let answers = [
            0usize, 1, 2, 7, 15, 16, 17, 31, 32, 33, 62, 63, 64, 65, 66, 70, 80, 127, 128, 129,
            500, 999, 999_999, 1_000_000,
        ];
        for n in [
            0usize, 1, 2, 3, 15, 16, 17, 33, 63, 64, 65, 66, 129, 1_000, 1_000_000,
        ] {
            let items: Vec<usize> = (0..n).collect();
            for k in answers.into_iter().filter(|&k| k <= n) {
                let mut probes = 0;
                let got = gallop(&items, |&i| {
                    probes += 1;
                    i < k
                });
                assert_eq!(got, items.partition_point(|&i| i < k), "n {n} answer {k}");
                let most = match k.checked_sub(WALK) {
                    None => (k + 1).min(n),
                    Some(past) => {
                        WALK + 2 * (usize::BITS - (past + 1).leading_zeros()) as usize + 1
                    }
                };
                assert!(
                    probes <= most,
                    "n {n} answer {k}: {probes} probes, {most} at most"
                );
            }
        }
    }

    /// The offsets whose bits `bits` sets, ascending.
    fn set_in(bits: &[u64]) -> Vec<usize> {
        (0..64 * bits.len())
            .filter(|k| bits[k / 64] >> (k % 64) & 1 == 1)
            .collect()
    }

    /// The matches among `values`, which hold `hit` at the offsets `hits` and
    /// `miss` at every other one, are `hits`: counted, listed after what the
    /// list held, and set beside the bits that were.
    fn finds<T: Copy + PartialEq>(len: usize, hits: &[usize], hit: T, miss: T) {
        let mut values = vec![miss; len];
        for &k in hits {
            values[k] = hit;
        }
        let tag = format!("{} bytes, {len} values, {hits:?}", size_of::<T>());
        let want: Vec<usize> = [1].into_iter().chain(hits.iter().map(|k| 5 + k)).collect();
        let mut count = Count(1);
        count.matching(5, &values, hit);
        assert_eq!(count.0, want.len(), "counted: {tag}");
        let mut offsets = vec![1];
        Offsets(&mut offsets).matching(5, &values, hit);
        assert!(offsets == want, "listed: {tag}");
        let mut bits = vec![0; (5 + len).div_ceil(64)];
        bits[0] = 1 << 1;
        let codes = &mut Vec::new();
        let words = &mut bits;
        Bits { words, codes }.matching(5, &values, hit);
        assert!(set_in(&bits) == want, "set: {tag}");
    }

    /// An equality search finds its matches wherever they lie among the
    /// values: none, one at each edge of the blocks it looks through, a whole
    /// block of them, and ones closer together and farther apart, in words of
    /// every width.
    #[test]
    fn equality_searches_find_matches_in_every_block() {
        let block = 1024;
        for len in [
            1,
            7,
            block - 1,
            block,
            block + 1,
            3 * block,
            3 * block + 700,
        ] {
            let edges = (0..len).filter(|k| [0, 1, block - 1].contains(&(k % block)));
            let mut cases: Vec<Vec<usize>> = edges.chain([len - 1]).map(|k| vec![k]).collect();
            cases.push(Vec::new());
            cases.push((0..len).collect());
            cases.push((block.min(len)..(2 * block).min(len)).collect());
            cases.extend([2, 5, 16, 17, 97].map(|apart| (0..len).step_by(apart).collect()));
            for hits in &cases {
                finds::<u8>(len, hits, 7, 200);
                finds::<u16>(len, hits, 7, 263);
                finds::<u32>(len, hits, 7, 65_543);
                finds::<u64>(len, hits, 7, (1 << 32) + 7);
            }
        }
    }

    /// A run of matches sets the bits of its offsets beside those that were,
    /// from any bit of a word to any other, in its word or over several.
    #[test]
    fn runs_of_matches_set_their_bits() {
        for start in [1, 2, 63, 64, 65, 127] {
            for len in [0, 1, 2, 62, 63, 64, 65, 128, 129, 192] {
                let mut bits = [1, 0, 0, 0, 0];
                let (words, codes) = (&mut bits, &mut Vec::new());
                Bits { words, codes }.run(start..start + len);
                let want: Vec<usize> = [0].into_iter().chain(start..start + len).collect();
                assert_eq!(set_in(&bits), want, "{start}..+{len}");
            }
        }
    }

    /// A column of 65 values, each 7, that no read of which checks where it
    /// ends.
    const SEVENS: crate::SortedProbe<'static> = crate::SortedProbe {
        root: Node::Constant { value: 7, len: 65 },
    };

    /// An equality search whose window reaches past the column panics, as a
    /// count, ...
    #[test]
    #[should_panic(expected = "2 values from 64 out of bounds")]
    fn a_count_past_the_column_panics() {
        SEVENS.count_eq(64, 2, 7);
    }

    /// ... as a list of offsets ...
    #[test]
    #[should_panic(expected = "2 values from 64 out of bounds")]
    fn offsets_past_the_column_panic() {
        SEVENS.eq_offsets(64, 2, 7, &mut Vec::new());
    }

    /// ... and as bits, which panic too where they need more words than they
    /// are given.
    #[test]
    #[should_panic(expected = "2 values from 64 out of bounds")]
    fn bits_past_the_column_panic() {
        SEVENS.eq_search(7).set_bits(64, 2, &mut [0]);
    }

    /// See [`bits_past_the_column_panic`].
    #[test]
    #[should_panic(expected = "65 bits need more than 1 words")]
    fn bits_past_their_words_panic() {
        SEVENS.eq_search(7).set_bits(0, 65, &mut [0]);
    }

    /// `search_ascending` returns what bisection does, and its cap bounds the
    /// needle's rows, whatever the spread:
    /// even, skewed (a few huge gaps), plateaus of repeated values, values
    /// near `u64::MAX`, and lengths around the bisect-outright threshold; for
    /// needles at, between and past every value.
    #[test]
    fn ascending_searches_match_bisection() {
        let mut series: Vec<Vec<u64>> = vec![
            (0..10_000).map(|i| 7 + 3 * i).collect(),
            (0..5_000u64).map(|i| i * i * i).collect(),
            (0..4_000u64).map(|i| (i / 250) * 1_000_000).collect(),
            (0..3_000u64).map(|i| u64::MAX - 3_000 + i).collect(),
            (0..2_000u64)
                .map(|i| if i < 1_990 { i } else { 1 << 60 })
                .collect(),
        ];
        for n in [0usize, 1, 2, 15, 16, 17, 18, 40] {
            series.push((0..n as u64).map(|i| 100 + 2 * i).collect());
        }
        for values in &series {
            let mut needles = vec![0, 1, u64::MAX];
            for &v in values.iter().step_by((values.len() / 300).max(1)) {
                needles.extend([v.saturating_sub(1), v, v.saturating_add(1)]);
            }
            for needle in needles {
                let want = partition(values.len(), |i| values[i] < needle);
                let len = values.len();
                assert_eq!(
                    search_ascending(len, |i| values[i], needle),
                    want,
                    "len {len} needle {needle}"
                );
                let (at, past) = search_ascending_capped(len, |i| values[i], needle);
                assert_eq!(at, want, "capped: len {len} needle {needle}");
                let end = partition(len, |i| values[i] <= needle);
                assert!(
                    end <= past && (past == len || values[past] > needle),
                    "len {len} needle {needle}: cap {past}, rows end {end}"
                );
            }
        }
    }
}
