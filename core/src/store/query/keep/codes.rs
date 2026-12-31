//! What a keep admits ([`Keep`]): a set of term codes, a half-open range of
//! them, or several such ranges ([`CodeRanges`]). A row loop tests codes
//! against the keep compiled for it ([`KeepTest`]): a range compare, a
//! bitmap over a set's span, a binary search of a set too sparse for one, or
//! a binary search of several ranges' bounds, each kind with its own loop. A
//! set of consecutive codes is searched, priced and tested as the range it
//! fills ([`Keep::as_searched`]).

use std::borrow::Cow;
use std::fmt;
use std::ops::Range;

use vortex_buffer::Buffer;

#[cfg(feature = "file-io")]
use crate::store::scan::file_keeps::ChunkTest;
use crate::store::schema::{RowId, TermCode};

/// Which term codes a [`keep`](crate::VortexRdfStore::keep) admits in a column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Keep {
    /// Any of these codes; ascending and unique, as [`Keep::set`] builds
    /// them. A set built directly out of order, or naming a code twice, is
    /// read as the set `Keep::set` builds of its codes.
    Set(Buffer<TermCode>),
    /// Any code in the half-open range `lo..hi`. Codes rank the dictionary's
    /// terms by type and then by value, so a term kind, an IRI namespace
    /// (see `DictReader::prefix_range`) and the literals of one type section
    /// (see `DictReader::sections`: a language tag's, or a datatype's, those
    /// of `xsd:date` and of `xsd:dateTime` in two each by whether they have
    /// a timezone) are each one such range.
    Range(TermCode, TermCode),
    /// Any code in one of several such ranges, as [`Keep::ranges`] builds
    /// them: what a term predicate passes (see `DictReader::filter_ranges`),
    /// a comparison of numbers reaching one range in each numeric datatype's
    /// literals.
    Ranges(CodeRanges),
}

/// Several half-open ranges of term codes, as [`Keep::ranges`] builds them:
/// two or more, ascending, each holding a code, and apart, a code that none
/// holds between any two.
#[derive(Clone, PartialEq, Eq)]
pub struct CodeRanges {
    /// Each range's first code and then its end, range after range:
    /// ascending, no two alike.
    bounds: Buffer<TermCode>,
}

impl CodeRanges {
    /// The ranges, ascending.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = Range<TermCode>> + '_ {
        ranges_of(&self.bounds)
    }

    /// Whether `code` lies in one of the ranges.
    pub fn admits(&self, code: TermCode) -> bool {
        in_ranges(&self.bounds)(code)
    }

    /// Each range's first code and then its end, range after range, as a
    /// zone check and a row loop's test take them.
    pub(in crate::store::query) fn bounds(&self) -> &Buffer<TermCode> {
        &self.bounds
    }

    /// The first range's first code and the last one's end: the codes
    /// between them hold every code the ranges admit.
    pub(in crate::store::query) fn span(&self) -> Range<TermCode> {
        self.bounds[0]..self.bounds[self.bounds.len() - 1]
    }
}

impl fmt::Debug for CodeRanges {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

impl Keep {
    /// The keep admitting exactly `codes` (any order, repeats folded).
    pub fn set(codes: impl IntoIterator<Item = TermCode>) -> Self {
        let mut codes: Vec<TermCode> = codes.into_iter().collect();
        codes.sort_unstable();
        codes.dedup();
        Keep::Set(Buffer::from(codes))
    }

    /// The keep admitting every code in `range`.
    pub fn range(range: Range<TermCode>) -> Self {
        Keep::Range(range.start, range.end.max(range.start))
    }

    /// The keep admitting every code of `ranges`, given in any order: those
    /// that overlap or abut are one range, and one of no code is dropped.
    /// One range is kept as [`Keep::Range`]. Ranges of one or two codes each
    /// are kept as the set of their codes, which a search finds a code at a
    /// time where a range takes two searches. Any others are
    /// [`Keep::Ranges`].
    pub fn ranges(ranges: impl IntoIterator<Item = Range<TermCode>>) -> Self {
        let mut ranges: Vec<Range<TermCode>> = ranges
            .into_iter()
            .filter(|range| range.start < range.end)
            .collect();
        ranges.sort_unstable_by_key(|range| range.start);
        let mut bounds: Vec<TermCode> = Vec::with_capacity(2 * ranges.len());
        for range in ranges {
            match bounds.last_mut() {
                Some(end) if range.start <= *end => *end = range.end.max(*end),
                _ => bounds.extend([range.start, range.end]),
            }
        }
        let ranges = || ranges_of(&bounds);
        match bounds[..] {
            [] => Keep::Range(0, 0),
            [lo, hi] => Keep::Range(lo, hi),
            _ if ranges().all(|range| range.end - range.start <= 2) => {
                Keep::Set(ranges().flatten().collect())
            }
            _ => Keep::Ranges(CodeRanges {
                bounds: Buffer::from(bounds),
            }),
        }
    }

    /// Whether the keep admits no code at all.
    pub fn is_empty(&self) -> bool {
        match self {
            Keep::Set(codes) => codes.is_empty(),
            Keep::Range(lo, hi) => hi <= lo,
            Keep::Ranges(_) => false,
        }
    }

    /// Whether `code` is admitted. A set is binary searched as it is, so
    /// build it with [`Keep::set`]: unlike a store query, this lookup does
    /// not sort codes given out of order.
    pub fn admits(&self, code: TermCode) -> bool {
        match self {
            Keep::Set(codes) => codes.as_slice().binary_search(&code).is_ok(),
            Keep::Range(lo, hi) => (*lo..*hi).contains(&code),
            Keep::Ranges(ranges) => ranges.admits(code),
        }
    }

    /// Whether this keep's codes are ascending and unique, as [`Keep::set`]
    /// builds a set's; a range's always are, and several ranges'.
    pub(in crate::store::query) fn is_ascending(&self) -> bool {
        match self {
            Keep::Set(codes) => codes.is_sorted_by(|a, b| a < b),
            Keep::Range(..) | Keep::Ranges(_) => true,
        }
    }

    /// This keep with its codes ascending and unique, as every read takes a
    /// set's: itself where they are already ([`is_ascending`]), else the set
    /// built directly out of order, or naming a code twice, sorted with its
    /// repeats folded, as [`Keep::set`] builds it. The keep entry points
    /// take their keeps so ([`keep`](crate::VortexRdfStore::keep) and
    /// [`in_column_order`](super::in_column_order)).
    ///
    /// [`is_ascending`]: Self::is_ascending
    pub(in crate::store::query) fn ascending(&self) -> Cow<'_, Keep> {
        match self {
            Keep::Set(codes) if !self.is_ascending() => Cow::Owned(Keep::from(codes.clone())),
            _ => Cow::Borrowed(self),
        }
    }

    /// The keep as its searches, prices and tests take it: a set of two or
    /// more consecutive codes as the range it fills, searched at its two ends
    /// and tested by a compare; any other keep as it is. A set of one code
    /// stays a set, one search where a range takes two; a set built as
    /// `Keep::Set` directly that is out of order or repeats a code stays one
    /// too, and so does a set ending at the last code, whose range would end
    /// past it.
    pub(in crate::store::query) fn as_searched(&self) -> Cow<'_, Keep> {
        if let Keep::Set(set) = self
            && let codes @ [first, .., last] = set.as_slice()
            && codes
                .windows(2)
                .all(|pair| pair[0].checked_add(1) == Some(pair[1]))
            && let Some(end) = last.checked_add(1)
        {
            return Cow::Owned(Keep::Range(*first, end));
        }
        Cow::Borrowed(self)
    }

    /// The one code this keep admits, where it admits exactly one: a set of
    /// that code alone, however often it names it, or the range of it alone.
    pub(in crate::store::query) fn one_code(&self) -> Option<TermCode> {
        match self {
            Keep::Set(set) => {
                let (&first, rest) = set.as_slice().split_first()?;
                rest.iter().all(|&code| code == first).then_some(first)
            }
            Keep::Range(lo, hi) => (lo.checked_add(1) == Some(*hi)).then_some(*lo),
            Keep::Ranges(_) => None,
        }
    }

    /// The code searches a rule prices the keep at, searched in a column
    /// that sorts it ([`as_searched`](Self::as_searched) first): a set's one
    /// a code, and several ranges' two a range, its first code's and its
    /// end's. `None` for one range, whose two searches every rule takes as
    /// paid.
    pub(in crate::store::query) fn searched_codes(&self) -> Option<usize> {
        match self {
            Keep::Set(codes) => Some(codes.len()),
            Keep::Range(..) => None,
            Keep::Ranges(ranges) => Some(ranges.bounds.len()),
        }
    }

    /// The keep compiled for a row loop over at most `rows` rows: a range,
    /// or a set of consecutive codes ([`as_searched`](Self::as_searched)),
    /// as a compare; any other set as a bitmap over its span or a binary
    /// search ([`bitmap_span_cap`]); several ranges as a binary search of
    /// their bounds.
    pub(in crate::store::query) fn test(&self, rows: usize) -> KeepTest {
        match &*self.as_searched() {
            Keep::Range(lo, hi) => KeepTest::Range(*lo, *hi),
            Keep::Ranges(ranges) => KeepTest::Ranges(ranges.bounds().clone()),
            Keep::Set(set) => {
                let codes = set.as_slice();
                let (Some(&lo), Some(&hi)) = (codes.first(), codes.last()) else {
                    return KeepTest::Range(0, 0);
                };
                // A bitmap, a bit per code of the span, while the span is
                // within 8 bits per member or within the rows' cap
                // ([`bitmap_span_cap`]), whichever is wider. A span wider
                // than a `usize` (on a 32-bit target) takes the sorted test,
                // not a wrapped bitmap.
                let widest = codes.len().saturating_mul(8).max(bitmap_span_cap(rows));
                let span = usize::try_from(hi - lo).ok().filter(|&span| span < widest);
                match span {
                    Some(span) => {
                        let mut bits = vec![0u64; (span + 1).div_ceil(64)];
                        for &code in codes {
                            // At most `span`, so it fits a `usize`.
                            let bit = (code - lo) as usize;
                            bits[bit / 64] |= 1u64 << (bit % 64);
                        }
                        KeepTest::Bitmap { lo, hi, bits }
                    }
                    None => KeepTest::Sorted(set.clone()),
                }
            }
        }
    }

    /// The keep as a test of chunks of term codes ([`ChunkTest`]) holding at
    /// most `rows` rows between them: a range, or a set of consecutive codes
    /// ([`as_searched`](Self::as_searched)), by Vortex's `between` kernel
    /// over the chunk as it is encoded, any other set, and several ranges,
    /// over the decoded codes, each tested as [`test`](Self::test) does.
    #[cfg(feature = "file-io")]
    pub(super) fn chunk_test(&self, rows: usize) -> ChunkTest {
        use std::sync::Arc;

        use vortex_array::arrays::{BoolArray, PrimitiveArray};
        use vortex_buffer::BitBuffer;
        use vortex_expr::{ArrayExprExt as _, lit, root};
        use vortex_functions::between::{BetweenOptions, StrictComparison};
        use vortex_functions::expr::between;
        use vortex_mask::Mask;

        match &*self.as_searched() {
            Keep::Range(lo, hi) => {
                let expr = if hi <= lo {
                    lit(false)
                } else {
                    let inclusive = BetweenOptions {
                        lower_strict: StrictComparison::NonStrict,
                        upper_strict: StrictComparison::NonStrict,
                    };
                    between(root(), lit(*lo), lit(*hi - 1), inclusive)
                };
                Arc::new(move |chunk, ctx| {
                    let admitted = chunk.apply(&expr)?.execute::<BoolArray>(ctx)?;
                    Ok(Mask::from_buffer(admitted.into_bit_buffer()))
                })
            }
            Keep::Set(_) | Keep::Ranges(_) => {
                let test = self.test(rows);
                Arc::new(move |chunk, ctx| {
                    let codes = chunk.execute::<PrimitiveArray>(ctx)?;
                    let codes = codes.as_slice::<TermCode>();
                    Ok(Mask::from_buffer(BitBuffer::collect_bool(
                        codes.len(),
                        |i| test.admits(codes[i]),
                    )))
                })
            }
        }
    }
}

impl From<Buffer<TermCode>> for Keep {
    /// The keep admitting exactly `codes`: a buffer that is already ascending
    /// and unique becomes the set as it stands, shared rather than copied;
    /// any other is sorted with its repeats folded ([`ascending_unique`]).
    fn from(codes: Buffer<TermCode>) -> Self {
        Keep::Set(ascending_unique(codes))
    }
}

/// `codes` ascending and unique, as [`Keep::set`] leaves a set's codes: the
/// buffer as it stands, shared rather than copied, where it already is;
/// else its codes sorted with repeats folded.
pub(super) fn ascending_unique(codes: Buffer<TermCode>) -> Buffer<TermCode> {
    if codes.windows(2).all(|pair| pair[0] < pair[1]) {
        return codes;
    }
    let mut codes = codes.as_slice().to_vec();
    codes.sort_unstable();
    codes.dedup();
    Buffer::from(codes)
}

/// The widest code span a set's test takes as a bitmap whatever the set's
/// size: 2^23 codes, a bitmap of 1 MiB. A wider span takes one only while it
/// is within 8 bits per member, so a few codes spread over a large
/// dictionary are binary-searched rather than given a bitmap the size of the
/// dictionary.
const BITMAP_SPAN_FLOOR: usize = 1 << 23;

/// The codes of span a set's bitmap may cover per row it tests, past 8 bits
/// per member: 256 bits, 32 bytes, so zeroing the bitmap costs a row less
/// than one step of the binary search it replaces.
const BITMAP_SPAN_PER_ROW: usize = 256;

/// The widest span a set of any size takes as a bitmap when it tests `rows`
/// rows: [`BITMAP_SPAN_PER_ROW`] codes per row, up to [`BITMAP_SPAN_FLOOR`].
/// A few rows keep a sparse set's binary search rather than pay for a bitmap
/// many times their size.
fn bitmap_span_cap(rows: usize) -> usize {
    rows.saturating_mul(BITMAP_SPAN_PER_ROW)
        .min(BITMAP_SPAN_FLOOR)
}

/// A [`Keep`] as a per-row test: a range compare, a bitmap over a set's span
/// (see [`bitmap_span_cap`]), a binary search of a set too sparse for one,
/// or a binary search of several ranges' bounds ([`CodeRanges`]).
pub(in crate::store::query) enum KeepTest {
    Range(TermCode, TermCode),
    Bitmap {
        lo: TermCode,
        hi: TermCode,
        bits: Vec<u64>,
    },
    Sorted(Buffer<TermCode>),
    Ranges(Buffer<TermCode>),
}

impl KeepTest {
    /// Whether the keep admits `code`. A range, and a bitmap's span, bound
    /// the code with one unsigned compare of its offset from `lo` (a code
    /// below `lo` wraps past any span), not one compare a side: where codes
    /// fall either side of a narrow span in no order, as a subject's do in
    /// a run sorted by object, the branch on each side is taken at random.
    #[inline]
    pub(in crate::store::query) fn admits(&self, code: TermCode) -> bool {
        match self {
            KeepTest::Range(lo, hi) => in_range(*lo, *hi)(code),
            KeepTest::Bitmap { lo, hi, bits } => in_bitmap(*lo, *hi, bits)(code),
            KeepTest::Sorted(codes) => in_set(codes)(code),
            KeepTest::Ranges(bounds) => in_ranges(bounds)(code),
        }
    }

    /// Narrows `items` in place to those whose code (`code_of` an item's
    /// index and the item) the keep admits, in order. The test's kind is
    /// matched once, not at every item, so each kind's loop holds its
    /// bounds rather than reading the test again at every item.
    pub(in crate::store::query) fn retain<T: Copy>(
        &self,
        items: &mut Vec<T>,
        code_of: impl Fn(usize, T) -> TermCode,
    ) {
        match self {
            KeepTest::Range(lo, hi) => retain_admitted(items, code_of, in_range(*lo, *hi)),
            KeepTest::Bitmap { lo, hi, bits } => {
                retain_admitted(items, code_of, in_bitmap(*lo, *hi, bits))
            }
            KeepTest::Sorted(codes) => retain_admitted(items, code_of, in_set(codes)),
            KeepTest::Ranges(bounds) => retain_admitted(items, code_of, in_ranges(bounds)),
        }
    }

    /// Pushes onto `kept` the row of each `(row, code)` of `items` whose
    /// code the keep admits, in order. The test's kind is matched once, as
    /// [`retain`](Self::retain) matches it, so each kind's loop holds its
    /// bounds rather than reading the test again at every row.
    #[inline]
    pub(in crate::store::query) fn admit_into(
        &self,
        kept: &mut Vec<RowId>,
        items: impl Iterator<Item = (RowId, TermCode)>,
    ) {
        match self {
            KeepTest::Range(lo, hi) => push_admitted(kept, items, in_range(*lo, *hi)),
            KeepTest::Bitmap { lo, hi, bits } => {
                push_admitted(kept, items, in_bitmap(*lo, *hi, bits))
            }
            KeepTest::Sorted(codes) => push_admitted(kept, items, in_set(codes)),
            KeepTest::Ranges(bounds) => push_admitted(kept, items, in_ranges(bounds)),
        }
    }
}

/// A range's test ([`KeepTest::admits`]).
#[inline]
fn in_range(lo: TermCode, hi: TermCode) -> impl Fn(TermCode) -> bool {
    let width = hi.saturating_sub(lo);
    move |code| code.wrapping_sub(lo) < width
}

/// A bitmap's test over the span `lo..=hi` ([`KeepTest::admits`]).
#[inline]
fn in_bitmap(lo: TermCode, hi: TermCode, bits: &[u64]) -> impl Fn(TermCode) -> bool + '_ {
    let width = hi - lo;
    move |code| {
        let offset = code.wrapping_sub(lo);
        if offset > width {
            return false;
        }
        // `offset <= hi - lo`, a span the bitmap was sized for.
        let bit = offset as usize;
        bits[bit / 64] & (1u64 << (bit % 64)) != 0
    }
}

/// A sorted set's test, a binary search ([`KeepTest::admits`]).
#[inline]
fn in_set(codes: &Buffer<TermCode>) -> impl Fn(TermCode) -> bool + '_ {
    let codes = codes.as_slice();
    move |code| codes.binary_search(&code).is_ok()
}

/// Several ranges' test, by their bounds, each range's first code and then
/// its end, ascending ([`KeepTest::admits`]): a code past either end of
/// them all fails on one unsigned compare, as a range's does; any other
/// lies in a range where the bounds at or below it are odd in number, by a
/// binary search.
#[inline]
fn in_ranges(bounds: &[TermCode]) -> impl Fn(TermCode) -> bool + '_ {
    let lo = bounds.first().copied().unwrap_or(0);
    let width = bounds.last().copied().unwrap_or(0).saturating_sub(lo);
    move |code| {
        code.wrapping_sub(lo) < width && bounds.partition_point(|&bound| bound <= code) % 2 == 1
    }
}

/// The ranges `bounds` holds, each one's first code and then its end, in
/// their order.
fn ranges_of(bounds: &[TermCode]) -> impl ExactSizeIterator<Item = Range<TermCode>> + '_ {
    // The bounds come two a range, so none is left over.
    let (ranges, _) = bounds.as_chunks::<2>();
    ranges.iter().map(|&[lo, hi]| lo..hi)
}

/// [`KeepTest::retain`] by one kind's test, `admits`: a plain loop over the
/// items, which a filtering iterator's collect is not always compiled to.
#[inline]
fn retain_admitted<T: Copy>(
    items: &mut Vec<T>,
    code_of: impl Fn(usize, T) -> TermCode,
    admits: impl Fn(TermCode) -> bool,
) {
    let mut kept = 0;
    for at in 0..items.len() {
        let item = items[at];
        if admits(code_of(at, item)) {
            items[kept] = item;
            kept += 1;
        }
    }
    items.truncate(kept);
}

/// [`KeepTest::admit_into`] by one kind's test, `admits`: a plain loop over
/// the items, which a filtering iterator's extend is not always compiled
/// to.
#[inline]
fn push_admitted(
    kept: &mut Vec<RowId>,
    items: impl Iterator<Item = (RowId, TermCode)>,
    admits: impl Fn(TermCode) -> bool,
) {
    for (row, code) in items {
        if admits(code) {
            kept.push(row);
        }
    }
}

#[cfg(test)]
mod tests;
