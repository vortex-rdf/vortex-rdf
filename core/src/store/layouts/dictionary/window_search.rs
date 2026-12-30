//! A term lookup over a term column cut into windows, alike for a resident
//! dictionary (its chunks) and a file-backed one (its leaves). The column's
//! terms are in the dictionary's order ([`order`](super::order)), so a
//! lookup searches one run of ranks, the part of its term's section, where
//! the terms ascend against its needle. The window is found by the windows'
//! first and last terms, held decoded ([`WindowBounds`]), and only that
//! window's terms inside the run are read, through a cursor that
//! decompresses each term it compares. In an FSST window the search first
//! narrows to the run between two of the window's search samples
//! ([`SearchSamples`]): every 512th term, held decoded once a search has
//! decompressed it, within a small, fixed room per window.
//!
//! A needle is given as a comparison: a term of the column against it,
//! `Less` for a term below the needle. A comparison that is never `Equal`
//! finds a lower bound.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;

use super::storage::ChunkCursor;
use super::term_dict::{gallop_lower_bound_by, gallops, lower_bound_by, search_by};

/// A term column cut into windows whose first and last terms are held
/// decoded: what a lookup reads before any term.
pub(super) trait WindowBounds {
    /// How many windows: none for an empty column.
    fn window_count(&self) -> usize;

    /// Window `w`'s first and last term.
    fn bounds(&self, w: usize) -> (&[u8], &[u8]);

    /// The rank of window `w`'s first term, and its count of terms (never 0).
    fn extent(&self, w: usize) -> (usize, usize);

    /// The window holding the term at `rank`, below the column's length.
    fn window_of(&self, rank: usize) -> usize;
}

/// What the windows' bounds tell of a search.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Bounded {
    /// The answer, read off the bounds: the rank of the term the needle is
    /// (`Ok`), or of the first term of the run not below it (`Err`), the
    /// run's end when every term of it is below.
    Answered(Result<usize, usize>),
    /// The answer lies among `rows` of window `w`: its terms inside the run
    /// searched, less those the bounds compared.
    Inside { w: usize, rows: Range<usize> },
}

/// A search of `ranks`, a run of the column's terms that ascend against
/// `cmp`, as far as the windows' bounds tell it. The windows whose last
/// term is in the run are bisected by it, so the search lands in one
/// window; that window's first and last term answer themselves, and a
/// needle below its first term, or past the run, is absent.
pub(super) fn search_bounds(
    windows: &impl WindowBounds,
    ranks: Range<usize>,
    cmp: impl Fn(&[u8]) -> Ordering,
) -> Bounded {
    if ranks.is_empty() {
        return Bounded::Answered(Err(ranks.start));
    }
    let first = windows.window_of(ranks.start);
    let last = windows.window_of(ranks.end - 1);
    // The windows whose last term is in the run: every one before the
    // run's last, and that one too when the run ends where it does.
    let ends_in_run = |w: usize| {
        let (start, rows) = windows.extent(w);
        start + rows <= ranks.end
    };
    let closed = if ends_in_run(last) { last + 1 } else { last };
    let w = lower_bound_by(first..closed, |w| {
        cmp(windows.bounds(w).1) == Ordering::Less
    });
    if w > last {
        return Bounded::Answered(Err(ranks.end));
    }
    let (start, rows) = windows.extent(w);
    let (first_term, last_term) = windows.bounds(w);
    let mut inside = ranks.start.max(start) - start..ranks.end.min(start + rows) - start;
    if w < closed {
        // Its last term is not below the needle.
        if cmp(last_term) == Ordering::Equal {
            return Bounded::Answered(Ok(start + rows - 1));
        }
        inside.end -= 1;
    }
    if start >= ranks.start {
        match cmp(first_term) {
            Ordering::Less => inside.start += 1,
            Ordering::Equal => return Bounded::Answered(Ok(start)),
            Ordering::Greater => return Bounded::Answered(Err(start)),
        }
    }
    if inside.is_empty() {
        return Bounded::Answered(Err(start + inside.end));
    }
    Bounded::Inside { w, rows: inside }
}

/// A window beside the lookups its rows must answer: each one's position in
/// its batch and the rows it is searched in.
pub(super) type WindowLookups = (usize, Vec<(usize, Range<usize>)>);

/// The exact lookups of a batch as far as the windows' bounds tell them:
/// the batch's positions `order`, in the order of their needles, each
/// searched in its own run `ranks(at)` against `cmp(at, term)`. Each one
/// the bounds find is handed to `found(at, rank)`, and the rest are grouped
/// by window, in window order: each window beside its positions and the
/// rows each is searched in, in the needles' order.
pub(super) fn group_by_window(
    windows: &impl WindowBounds,
    order: &[usize],
    ranks: impl Fn(usize) -> Range<usize>,
    cmp: impl Fn(usize, &[u8]) -> Ordering,
    mut found: impl FnMut(usize, usize),
) -> Vec<WindowLookups> {
    let mut inside: Vec<WindowLookups> = Vec::new();
    for &at in order {
        match search_bounds(windows, ranks(at), |term| cmp(at, term)) {
            Bounded::Answered(Ok(rank)) => found(at, rank),
            Bounded::Answered(Err(_)) => {}
            Bounded::Inside { w, rows } => match inside.last_mut() {
                Some((last, ats)) if *last == w => ats.push((at, rows)),
                _ => inside.push((w, vec![(at, rows)])),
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
    #[cfg(feature = "file-io")]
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

    /// Sample `s` against the needle of `cmp`: held, or decompressed
    /// through `cursor` and then held while the room lasts.
    fn cmp(
        &self,
        s: usize,
        cursor: &mut ChunkCursor<'_>,
        cmp: &impl Fn(&[u8]) -> Ordering,
    ) -> Ordering {
        if let Some(term) = self.slots[s].get() {
            return cmp(term);
        }
        let term = cursor.bytes_at(sample_row(s));
        let cost = term.len() + SAMPLE_OVERHEAD;
        if self
            .room
            .try_update(Relaxed, Relaxed, |room| room.checked_sub(cost))
            .is_ok()
            && self.slots[s].set(Box::from(term)).is_err()
        {
            // Another search held it first.
            self.room.fetch_add(cost, Relaxed);
        }
        cmp(term)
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
    /// The sample at this row is the needle.
    At(usize),
    /// The rows between the samples about the needle (or the ends of the
    /// rows searched): the needle is above every row before them and below
    /// the row they end at, unless that is the end of the rows searched.
    Between(Range<usize>),
}

/// The run of `rows` (some of a window's rows, which ascend against `cmp`)
/// that a needle lies in: the samples among them bisected, each compared
/// held or decompressed through `cursor` ([`SearchSamples::cmp`]), until one
/// is the needle or none is left between two.
fn run_of(
    cursor: &mut ChunkCursor<'_>,
    samples: &SearchSamples,
    rows: Range<usize>,
    cmp: &impl Fn(&[u8]) -> Ordering,
) -> Run {
    let (mut lo, mut hi) = (rows.start, rows.end);
    let mut s_lo = first_sample_from(rows.start).min(samples.len());
    let mut s_hi = first_sample_from(rows.end).min(samples.len());
    while s_lo < s_hi {
        let s = s_lo + (s_hi - s_lo) / 2;
        match samples.cmp(s, cursor, cmp) {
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

/// A search of `rows`, the rows of a window read through `cursor` that its
/// bounds left ([`Bounded::Inside`]), which ascend against `cmp`: the row of
/// the term the needle is (`Ok`), or of the first of them not below it
/// (`Err`), their end when all are below. An FSST window bisects its
/// samples first, then the run between two.
pub(super) fn search_inside(
    cursor: &mut ChunkCursor<'_>,
    rows: Range<usize>,
    cmp: impl Fn(&[u8]) -> Ordering,
) -> Result<usize, usize> {
    let run = match cursor.samples() {
        Some(samples) => match run_of(cursor, samples, rows, &cmp) {
            Run::At(row) => return Ok(row),
            Run::Between(run) => run,
        },
        None => rows,
    };
    search_by(run, |local| cmp(cursor.bytes_at(local)))
}

/// [`search_inside`] for the exact lookups a window's bounds left, in the
/// order of their needles: each of `ats` a batch position beside the rows
/// it is searched in, compared by `cmp(at, term)`. Each is searched only
/// past where the one before landed: galloped out from there while the
/// needles are close ([`gallops`]), else searched as a lookup one at a
/// time, an FSST window first bisecting its samples past that row.
/// `found(at, row)` for each one found; a probe that is the needle finds
/// it, with no second read.
pub(super) fn find_many_inside(
    cursor: &mut ChunkCursor<'_>,
    ats: &[(usize, Range<usize>)],
    cmp: impl Fn(usize, &[u8]) -> Ordering,
    mut found: impl FnMut(usize, usize),
) {
    let samples = cursor.samples();
    let mut from = 0;
    for (searched, (at, rows)) in ats.iter().enumerate() {
        let at = *at;
        // A needle is not below the one before it, so neither is its row.
        let rows = from.max(rows.start)..rows.end;
        if rows.is_empty() {
            continue;
        }
        let cmp = |term: &[u8]| cmp(at, term);
        let left = ats.len() - searched;
        // A bisection searches a run between two samples, or else what is
        // left of the rows.
        let bisected = match samples {
            Some(_) => SAMPLE_STRIDE,
            None => rows.len(),
        };
        let gallop = gallops(left, rows.len(), bisected);
        let run = match samples {
            Some(samples) if !gallop => match run_of(cursor, samples, rows, &cmp) {
                Run::At(row) => {
                    found(at, row);
                    from = row;
                    continue;
                }
                Run::Between(run) => run,
            },
            _ => rows,
        };
        let mut hit = None;
        let is_below = |local: usize| match cmp(cursor.bytes_at(local)) {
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
        // above the needle, or the end of the rows searched.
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
                assert_eq!(dict.lower_bound(term), i as TermCode);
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
