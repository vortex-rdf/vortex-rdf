//! A term lookup over a sorted term column cut into windows, alike for a
//! resident dictionary (its chunks) and a file-backed one (its leaves): the
//! window is found by the windows' first and last terms, held decoded
//! ([`WindowBounds`]), and only that window's inner terms are read, through a
//! cursor that decompresses each term it compares. In an FSST window the
//! search first narrows to the run between two of the window's search
//! samples ([`SearchSamples`]): every 512th term, held decoded once a search
//! has decompressed it, within a small, fixed room per window.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;

use super::storage::ChunkCursor;
use super::term_dict::{find_by, gallop_lower_bound_by, gallops, lower_bound_by};

/// A sorted term column cut into windows whose first and last terms are held
/// decoded: what a lookup reads before any term.
pub(super) trait WindowBounds {
    /// How many windows: none for an empty column.
    fn window_count(&self) -> usize;

    /// Window `w`'s first and last term.
    fn bounds(&self, w: usize) -> (&[u8], &[u8]);

    /// The rank of window `w`'s first term, and its count of terms (never 0).
    fn extent(&self, w: usize) -> (usize, usize);

    /// The window holding `needle`'s lower bound: the first whose last term
    /// is not below it; `None` when every term is below it.
    fn locate(&self, needle: &[u8]) -> Option<usize> {
        let count = self.window_count();
        let w = lower_bound_by(0..count, |w| self.bounds(w).1 < needle);
        (w < count).then_some(w)
    }
}

/// What the windows' bounds tell of a lookup.
pub(super) enum Bounded<T> {
    /// The lookup's answer, read off the bounds.
    Answered(T),
    /// The answer lies among window `w`'s inner terms: past its first term,
    /// and, for an exact lookup, before its last.
    Inside(usize),
}

/// The rank of the term spelled `needle`, as far as the windows' bounds tell
/// it: a window's first or last term answers itself, and a needle below the
/// first term of the window it would be in (between two windows, or below
/// them all) or past every term is absent.
pub(super) fn find_by_bounds(windows: &impl WindowBounds, needle: &[u8]) -> Bounded<Option<usize>> {
    let Some(w) = windows.locate(needle) else {
        return Bounded::Answered(None);
    };
    let (first, last) = windows.bounds(w);
    let (start, rows) = windows.extent(w);
    match needle.cmp(first) {
        Ordering::Less => Bounded::Answered(None),
        Ordering::Equal => Bounded::Answered(Some(start)),
        Ordering::Greater if needle == last => Bounded::Answered(Some(start + rows - 1)),
        Ordering::Greater => Bounded::Inside(w),
    }
}

/// The rank of the first of the column's `len` terms not below `needle`, as
/// far as the windows' bounds tell it: the first rank of the window it is in
/// when the needle is not above that window's first term, and `len` past
/// every term.
pub(super) fn lower_bound_by_bounds(
    windows: &impl WindowBounds,
    needle: &[u8],
    len: usize,
) -> Bounded<usize> {
    let Some(w) = windows.locate(needle) else {
        return Bounded::Answered(len);
    };
    if needle <= windows.bounds(w).0 {
        return Bounded::Answered(windows.extent(w).0);
    }
    Bounded::Inside(w)
}

/// The exact lookups of a batch as far as the windows' bounds tell them: the
/// batch's positions `order`, sorted by their spellings `needle(at)`, each
/// answered off the bounds handed to `found(at, rank)`, and the rest grouped
/// by window, in window order: each window beside its positions, in the
/// needles' byte order.
pub(super) fn group_by_window<'n>(
    windows: &impl WindowBounds,
    order: &[usize],
    needle: impl Fn(usize) -> &'n [u8],
    mut found: impl FnMut(usize, usize),
) -> Vec<(usize, Vec<usize>)> {
    let mut inside: Vec<(usize, Vec<usize>)> = Vec::new();
    for &at in order {
        match find_by_bounds(windows, needle(at)) {
            Bounded::Answered(Some(rank)) => found(at, rank),
            Bounded::Answered(None) => {}
            Bounded::Inside(w) => match inside.last_mut() {
                Some((last, ats)) if *last == w => ats.push(at),
                _ => inside.push((w, vec![at])),
            },
        }
    }
    inside
}

/// Rows from one search sample of a window to the next. A lookup bisects a
/// window's samples, then the one run of at most `SAMPLE_STRIDE - 1` inner
/// terms between two of them: with the samples held, nine decompressions at
/// most, where a bisection of a 65,536-term window's inner terms takes
/// sixteen. A cold lookup decompresses the samples it compares, and no more
/// terms than that bisection.
pub(super) const SAMPLE_STRIDE: usize = 512;

/// The bytes a window's samples may hold, per sample: a held sample is
/// charged its term's bytes and [`SAMPLE_OVERHEAD`], and one that would take
/// the window's samples past their room is compared but not held.
const SAMPLE_ROOM: usize = 128;

/// What a held sample is charged beyond its term's bytes: its allocation's
/// header and rounding.
const SAMPLE_OVERHEAD: usize = 16;

/// An FSST window's search samples: its inner terms at every
/// [`SAMPLE_STRIDE`]-th row, each held decoded once a search has
/// decompressed it, until the samples' room ([`SAMPLE_ROOM`] bytes a sample)
/// is spent. A window of 65,536 terms has 127, which take at most about
/// 19 KiB ([`reserve`](Self::reserve)) beside its 256 KiB of code offsets,
/// and terms of usual length all fit. Searches from several threads share
/// them: each sample is held, and charged, once.
pub(super) struct SearchSamples {
    slots: Box<[OnceLock<Box<[u8]>>]>,
    /// The bytes the slots may still take.
    room: AtomicUsize,
}

impl SearchSamples {
    /// How many samples a window of `rows` terms has: its inner rows
    /// `SAMPLE_STRIDE`, `2 * SAMPLE_STRIDE`, and so on.
    pub(super) fn count(rows: usize) -> usize {
        rows.saturating_sub(2) / SAMPLE_STRIDE
    }

    /// The most the samples of a window of `rows` terms take: their slots
    /// and their room. A window cache charges it with the window.
    #[cfg(any(test, feature = "file-io"))]
    pub(super) fn reserve(rows: usize) -> usize {
        Self::count(rows) * (size_of::<OnceLock<Box<[u8]>>>() + SAMPLE_ROOM)
    }

    /// No samples held yet, for a window of `rows` terms.
    pub(super) fn new(rows: usize) -> Self {
        let count = Self::count(rows);
        Self {
            slots: (0..count).map(|_| OnceLock::new()).collect(),
            room: AtomicUsize::new(count * SAMPLE_ROOM),
        }
    }

    fn len(&self) -> usize {
        self.slots.len()
    }

    /// Sample `s` compared with `needle`: held, or decompressed through
    /// `cursor` and then held while the room lasts.
    fn cmp(&self, s: usize, cursor: &mut ChunkCursor<'_>, needle: &[u8]) -> Ordering {
        if let Some(term) = self.slots[s].get() {
            return (**term).cmp(needle);
        }
        let term = cursor.bytes_at(sample_row(s));
        let cost = term.len() + SAMPLE_OVERHEAD;
        if self
            .room
            .fetch_update(Relaxed, Relaxed, |room| room.checked_sub(cost))
            .is_ok()
            && self.slots[s].set(Box::from(term)).is_err()
        {
            // Another search held it first.
            self.room.fetch_add(cost, Relaxed);
        }
        term.cmp(needle)
    }

    /// How many samples are held, and the room they take.
    #[cfg(test)]
    pub(super) fn held(&self) -> (usize, usize) {
        let held = self
            .slots
            .iter()
            .filter(|slot| slot.get().is_some())
            .count();
        (
            held,
            self.slots.len() * SAMPLE_ROOM - self.room.load(Relaxed),
        )
    }
}

/// The row of sample `s`.
#[inline]
fn sample_row(s: usize) -> usize {
    (s + 1) * SAMPLE_STRIDE
}

/// The first sample whose row is not below `row`.
#[inline]
fn first_sample_from(row: usize) -> usize {
    row.div_ceil(SAMPLE_STRIDE).saturating_sub(1)
}

/// Where a needle lies among a window's rows, as far as its samples tell.
enum Run {
    /// The sample at this row is spelled as the needle.
    At(usize),
    /// The rows between the samples about the needle (or the ends of the
    /// rows searched): the needle is above every row before them and below
    /// the row they end at, unless that is the end of the rows searched.
    Between(Range<usize>),
}

/// The run of `rows` (a window's rows, up to its last inner one at most)
/// that a needle lies in: the samples among them bisected, each compared
/// held or decompressed through `cursor` ([`SearchSamples::cmp`]), until one
/// is spelled as the needle or none is left between two.
fn run_of(
    cursor: &mut ChunkCursor<'_>,
    samples: &SearchSamples,
    rows: Range<usize>,
    needle: &[u8],
) -> Run {
    let (mut lo, mut hi) = (rows.start, rows.end);
    let mut s_lo = first_sample_from(rows.start).min(samples.len());
    let mut s_hi = first_sample_from(rows.end).min(samples.len());
    while s_lo < s_hi {
        let s = s_lo + (s_hi - s_lo) / 2;
        match samples.cmp(s, cursor, needle) {
            Ordering::Less => {
                s_lo = s + 1;
                lo = sample_row(s) + 1;
            }
            Ordering::Equal => return Run::At(sample_row(s)),
            Ordering::Greater => {
                s_hi = s;
                hi = sample_row(s);
            }
        }
    }
    Run::Between(lo..hi)
}

/// The row of `needle` among the inner terms (rows `1..rows - 1`) of a
/// window of `rows` terms read through `cursor`, where its bounds left it
/// ([`Bounded::Inside`]); `None` when no inner term is spelled so. An FSST
/// window bisects its samples first, then the run between two.
pub(super) fn find_inside(
    cursor: &mut ChunkCursor<'_>,
    rows: usize,
    needle: &[u8],
) -> Option<usize> {
    let inner = 1..rows - 1;
    let run = match cursor.samples() {
        Some(samples) => match run_of(cursor, samples, inner, needle) {
            Run::At(row) => return Some(row),
            Run::Between(run) => run,
        },
        None => inner,
    };
    find_by(run, |local| cursor.bytes_at(local).cmp(needle))
}

/// The row of the first term not below `needle` in a window of `rows` terms
/// read through `cursor`, whose first term is below the needle and last term
/// is not: past the first row, the last at most. An FSST window bisects its
/// samples first, then the run between two.
pub(super) fn lower_bound_inside(
    cursor: &mut ChunkCursor<'_>,
    rows: usize,
    needle: &[u8],
) -> usize {
    let inner = 1..rows - 1;
    let run = match cursor.samples() {
        Some(samples) => match run_of(cursor, samples, inner, needle) {
            Run::At(row) => return row,
            Run::Between(run) => run,
        },
        None => inner,
    };
    lower_bound_by(run, |local| cursor.bytes_at(local) < needle)
}

/// [`find_inside`] for a window's needles in byte order (the batch positions
/// `ats`, spelled `needle(at)`), each searched only past where the one
/// before landed: galloped out from there while the needles are close
/// ([`gallops`]), else searched as a lookup one at a time, an FSST window
/// first bisecting its samples past that row. `found(at, row)` for each one
/// found; a probe spelled as the needle finds it, with no second read.
pub(super) fn find_many_inside<'n>(
    cursor: &mut ChunkCursor<'_>,
    rows: usize,
    ats: &[usize],
    needle: impl Fn(usize) -> &'n [u8],
    mut found: impl FnMut(usize, usize),
) {
    let inside = rows - 1;
    let samples = cursor.samples();
    let mut from = 1;
    for (searched, &at) in ats.iter().enumerate() {
        let needle = needle(at);
        let left = ats.len() - searched;
        // A bisection searches a run between two samples, or else what is
        // left of the window.
        let bisected = match samples {
            Some(_) => SAMPLE_STRIDE,
            None => inside - from,
        };
        let gallop = gallops(left, inside - from, bisected);
        let run = match samples {
            Some(samples) if !gallop => match run_of(cursor, samples, from..inside, needle) {
                Run::At(row) => {
                    found(at, row);
                    from = row;
                    continue;
                }
                Run::Between(run) => run,
            },
            _ => from..inside,
        };
        let mut hit = None;
        let is_below = |local: usize| match cursor.bytes_at(local).cmp(needle) {
            Ordering::Less => true,
            Ordering::Equal => {
                hit = Some(local);
                false
            }
            Ordering::Greater => false,
        };
        let local = if gallop {
            gallop_lower_bound_by(run, is_below)
        } else {
            lower_bound_by(run, is_below)
        };
        // The bound is a probed row unless it is the run's end: a sample,
        // greater than the needle, or the window's last row, which bounds
        // answered before the search.
        if hit == Some(local) {
            found(at, local);
        }
        from = local;
    }
}

#[cfg(test)]
mod tests {
    use super::super::term_dict::TermDictionary;
    use super::*;
    use crate::store::schema::TermCode;
    use vortex_array::arrays::VarBinViewArray;

    /// `terms` (sorted, unique) as one FSST window.
    fn one_window(terms: &[String]) -> TermDictionary {
        let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
        TermDictionary::compress_windowed(plain, usize::MAX).unwrap()
    }

    /// A window's samples take no more than their room: in a window of
    /// 2,048 terms, three samples share 384 bytes, so of terms of about 200
    /// bytes one is held, and the others are decompressed whenever a search
    /// compares them, while every lookup still answers. Usual terms all fit.
    #[test]
    fn a_window_holds_only_the_samples_its_room_allows() {
        let long: Vec<String> = (0..2048)
            .map(|i| format!("<http://example.org/{}/{i:05}>", "x".repeat(170)))
            .collect();
        let short: Vec<String> = (0..2048)
            .map(|i| format!("<http://example.org/term/{i:05}>"))
            .collect();
        assert_eq!(SearchSamples::count(2048), 3);
        let room = 3 * SAMPLE_ROOM;
        for (terms, held) in [(&long, 1), (&short, 3)] {
            let dict = one_window(terms);
            for (i, term) in terms.iter().enumerate() {
                assert_eq!(dict.encode_exact(term), Some(i as TermCode));
                assert_eq!(dict.lower_bound(term.as_bytes()), i as TermCode);
            }
            let samples = dict.terms.chunk(0).search_samples().expect("searched");
            let (count, bytes) = samples.held();
            assert_eq!(count, held, "terms of {} bytes", terms[0].len());
            assert_eq!(bytes, held * (terms[0].len() + SAMPLE_OVERHEAD));
            assert!(bytes <= room, "{bytes} held in {room}");
        }
    }

    /// Lookups from several threads at once share one window's samples: every
    /// lookup answers, and each sample is held, and charged, once.
    #[test]
    fn samples_fill_alike_from_many_threads() {
        let terms: Vec<String> = (0..8192)
            .map(|i| format!("<http://example.org/term/{i:05}>"))
            .collect();
        let dict = one_window(&terms);
        std::thread::scope(|scope| {
            for first in 0..4 {
                let (dict, terms) = (&dict, &terms);
                scope.spawn(move || {
                    for i in (first..terms.len()).step_by(3) {
                        assert_eq!(dict.encode_exact(&terms[i]), Some(i as TermCode));
                    }
                });
            }
        });
        let samples = dict.terms.chunk(0).search_samples().expect("searched");
        let count = SearchSamples::count(8192);
        assert_eq!(
            samples.held(),
            (count, count * (terms[0].len() + SAMPLE_OVERHEAD))
        );
    }
}
