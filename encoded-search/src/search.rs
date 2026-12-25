//! The searches over a virtual index range that every probe node runs:
//! bisection, and the interpolating search over ascending values; and what
//! an equality search gathers ([`EqSink`]): a count, or the offsets.

use std::ops::Range;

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
/// `#[inline]`, the search ([`ascending`]) with it: each caller's codegen
/// unit builds its own copy for the probe's closure, which the optimizer
/// inlines as it judges. Built once in whichever unit the crate that
/// searches groups its generic instances into, the copy can lie in another
/// unit than its caller's, where a search of a run-end column's runs calls
/// it out of line: about 350 instructions more a call.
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
/// offsets in ascending order: a count of them ([`Count`]) or the offsets
/// themselves ([`Offsets`]).
pub(crate) trait EqSink {
    /// Every offset in `offsets` matches.
    fn run(&mut self, offsets: Range<usize>);

    /// Offset `at + k` matches where `values[k] == needle`.
    fn matching<T: Copy + PartialEq>(&mut self, at: usize, values: &[T], needle: T);
}

/// Counts the matching offsets.
pub(crate) struct Count(pub(crate) usize);

impl EqSink for Count {
    fn run(&mut self, offsets: Range<usize>) {
        self.0 += offsets.len();
    }

    fn matching<T: Copy + PartialEq>(&mut self, _: usize, values: &[T], needle: T) {
        self.0 += if size_of::<T>() < size_of::<u64>() {
            // Narrow words are tallied in a byte, 255 at a time, so whole
            // vectors of them compare and add as they are: a `usize` tally
            // widens each comparison to 64 bits first, which made counts of
            // byte codes a third slower than a scalar loop (the probe bench's
            // `count_eq_probe/graphs_alternating_2m`). A byte tally of 64-bit
            // words costs more than it saves, so those count as they compare.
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
        self.0.extend(
            values
                .iter()
                .enumerate()
                .filter(|&(_, &v)| v == needle)
                .map(|(k, _)| at + k),
        );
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
