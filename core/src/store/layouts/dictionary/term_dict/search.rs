//! The searches both dictionary forms make: the bisections and gallops over
//! sorted positions ([`lower_bound_by`], [`gallop_lower_bound_by`],
//! [`find_by`]), a spelling prefix's code range ([`prefix_successor`],
//! [`prefix_range_from`]), and the spelling a failed exact lookup retries
//! with ([`tolerant_fallback`]).

use std::cmp::Ordering;
use std::ops::Range;

use crate::common::terms::canonical_spelling;
use crate::error::Result;
use crate::store::schema::TermCode;

/// The smallest byte string above every string starting with `prefix`: the
/// prefix with its trailing `0xFF` bytes dropped and its last remaining byte
/// incremented. `None` when no string is above them all (an empty or
/// all-`0xFF` prefix).
pub(in super::super) fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.len();
    while end > 0 && prefix[end - 1] == 0xFF {
        end -= 1;
    }
    if end == 0 {
        return None;
    }
    let mut successor = prefix[..end].to_vec();
    successor[end - 1] += 1;
    Some(successor)
}

/// A prefix's code range from `lo`, the prefix's lower bound, and `hi`, its
/// successor's (`None` when it has none: every code from `lo` up to `end`
/// then has the prefix). Never below `lo`.
pub(in super::super) fn prefix_range_from(
    lo: TermCode,
    hi: Option<TermCode>,
    end: TermCode,
) -> Range<TermCode> {
    lo..hi.unwrap_or(end).max(lo)
}

/// The spelling a failed exact lookup of `term` retries with: its
/// [`canonical_spelling`], or `None` when that is `term` itself. Malformed
/// input is an error.
pub(in super::super) fn tolerant_fallback(term: &str) -> Result<Option<String>> {
    let canonical = canonical_spelling(term)?;
    Ok((canonical != term).then_some(canonical))
}

/// The first position of `range` where `is_below` fails, `is_below` holding
/// on a prefix of the range and failing on the rest; `range.end` when it
/// holds throughout. One probe per bisection step.
#[inline]
pub(in super::super) fn lower_bound_by(
    range: Range<usize>,
    mut is_below: impl FnMut(usize) -> bool,
) -> usize {
    let (mut lo, mut hi) = (range.start, range.end);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if is_below(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Whether the lower bound of the next of `left` sorted needles, among the
/// `len` positions past where the one before landed, is found in fewer
/// probes galloped out from there ([`gallop_lower_bound_by`]) than by a
/// bisection of `bisected` positions ([`lower_bound_by`]). Spread over the
/// positions, the needles put the next about `len / left` in; a bound `d`
/// positions in costs about `2 log2(d)` probes galloped, and a bisection
/// `log2(bisected)`, so it gallops while `(len / left)²` is below
/// `bisected`. Bisecting what is left (`bisected` = `len`), it gallops while
/// the needles left are more than the square root of the positions, so
/// neither way is ever much worse than one search of them per needle.
pub(in super::super) fn gallops(left: usize, len: usize, bisected: usize) -> bool {
    let (left, len, bisected) = (left as u128, len as u128, bisected as u128);
    len * len < left * left * bisected
}

/// [`lower_bound_by`] for a bound expected near `range.start`: the probes
/// step out from there, doubling each time, until one fails, then bisect the
/// last step, so a bound `d` positions in costs about `2 log2(d)` probes
/// however long the range.
pub(in super::super) fn gallop_lower_bound_by(
    range: Range<usize>,
    mut is_below: impl FnMut(usize) -> bool,
) -> usize {
    // Every position from `range.start` up to `lo` is below.
    let (mut lo, end) = (range.start, range.end);
    let mut step = 1;
    while lo < end {
        let probe = lo.saturating_add(step - 1).min(end - 1);
        if !is_below(probe) {
            return lower_bound_by(lo..probe, is_below);
        }
        lo = probe + 1;
        step = step.saturating_mul(2);
    }
    end
}

/// The position of `range` where `cmp` is `Equal`, `cmp` being `Less` before
/// it and `Greater` after it; `None` when no position is. A bisection that
/// returns on the first hit.
#[inline]
pub(in super::super) fn find_by(
    range: Range<usize>,
    mut cmp: impl FnMut(usize) -> Ordering,
) -> Option<usize> {
    let (mut lo, mut hi) = (range.start, range.end);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match cmp(mid) {
            Ordering::Less => lo = mid + 1,
            Ordering::Equal => return Some(mid),
            Ordering::Greater => hi = mid,
        }
    }
    None
}
