//! A term lookup over a term column cut into windows, alike for a resident
//! dictionary (its chunks) and a file-backed one (its leaves). The column's
//! terms are in the dictionary's order ([`order`](super::order)), so a
//! lookup searches one run of ranks, the part of its term's section, where
//! the terms ascend against its needle. The window is found by the windows'
//! first and last terms, held decoded ([`WindowBounds`]), and only that
//! window's terms inside the run are read, through a cursor that
//! decompresses each term it compares, or for a text only the bytes a long
//! term starts with, where they tell ([`Sought::cmp_row`]). In an FSST
//! window the search first narrows to the run between two of the window's
//! search samples ([`SearchSamples`]): every 512th term, held decoded once
//! a search has decompressed it whole, within a small, fixed room per
//! window.
//!
//! A needle is given as a comparison ([`Sought`]): a term of the column
//! against it, `Less` for a term below the needle. A comparison that is
//! never `Equal` finds a lower bound.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;

use super::order::key::{PartOrder, TextOrder};
use super::storage::ChunkCursor;
use super::term_dict::{NeedleOrder, gallops, lower_bound_by, lower_bound_from, search_by};

/// A search's needle: what the terms searched are compared with. Any
/// comparison of a term is one, and so is the order of a key's part of its
/// section ([`PartOrder`]), which a search compiles in line: a batch's
/// searches make most of a lookup's comparisons. A text's order
/// ([`TextOrder`]) is one that reads a long term by its start.
pub(super) trait Sought {
    /// `term` against the needle: `Less` for a term below it.
    fn cmp_term(&self, term: &[u8]) -> Ordering;

    /// The term at `row` of `cursor`'s window against the needle by the
    /// bytes it starts with, the rest of it not decompressed; `None` where
    /// they do not tell, and from a needle that reads terms whole.
    #[inline(always)]
    fn cmp_row_start(&self, _cursor: &mut ChunkCursor<'_>, _row: usize) -> Option<Ordering> {
        None
    }

    /// The term at `row` of `cursor`'s window against the needle, by its
    /// start or else whole.
    #[inline(always)]
    fn cmp_row(&self, cursor: &mut ChunkCursor<'_>, row: usize) -> Ordering {
        match self.cmp_row_start(cursor, row) {
            Some(order) => order,
            None => self.cmp_term(cursor.bytes_at(row)),
        }
    }
}

impl<F: Fn(&[u8]) -> Ordering> Sought for F {
    #[inline]
    fn cmp_term(&self, term: &[u8]) -> Ordering {
        self(term)
    }
}

impl Sought for PartOrder<'_> {
    #[inline(always)]
    fn cmp_term(&self, term: &[u8]) -> Ordering {
        self.cmp(term)
    }
}

impl Sought for TextOrder<'_> {
    #[inline]
    fn cmp_term(&self, term: &[u8]) -> Ordering {
        self.cmp(term)
    }

    #[inline]
    fn cmp_row_start(&self, cursor: &mut ChunkCursor<'_>, row: usize) -> Option<Ordering> {
        self.cmp_start(cursor.start_at(row)?)
    }
}

/// For the terms held decoded: a search of a window takes the order inside.
impl Sought for NeedleOrder<'_> {
    #[inline(always)]
    fn cmp_term(&self, term: &[u8]) -> Ordering {
        match self {
            NeedleOrder::Text(text) => text.cmp(term),
            NeedleOrder::Part(part) => part.cmp(term),
        }
    }
}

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
/// `needle`, as far as the windows' bounds tell it. The windows whose last
/// term is in the run are bisected by it, so the search lands in one
/// window; that window's first and last term answer themselves, and a
/// needle below its first term, or past the run, is absent. A lookup has
/// it in line, as it has [`search_inside`].
#[inline]
pub(super) fn search_bounds(
    windows: &impl WindowBounds,
    ranks: Range<usize>,
    needle: impl Sought,
) -> Bounded {
    let cmp = |term: &[u8]| needle.cmp_term(term);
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
/// searched in its own run `ranks(at)` for `needle(at)`. Each one the
/// bounds find is handed to `found(at, rank)`, and the rest are grouped by
/// window, in window order: each window beside its positions and the rows
/// each is searched in, in the needles' order.
///
/// The needles of one run stand together and ascend, and each one's run is
/// read once. Past a needle the bounds leave inside a window, those of its
/// run are not below it, so they are inside the window too, among the same
/// rows, as far as they are below its last term: a gallop over them finds
/// how many ([`lower_bound_from`]), and where the run ends inside the
/// window it is all of them, with no term compared.
pub(super) fn group_by_window<N: Sought>(
    windows: &impl WindowBounds,
    order: &[usize],
    ranks: impl Fn(usize) -> Range<usize>,
    needle: impl Fn(usize) -> N,
    mut found: impl FnMut(usize, usize),
) -> Vec<WindowLookups> {
    let mut inside: Vec<WindowLookups> = Vec::new();
    // The needles from `next` up to `same` are searched in `run`; the run
    // of the one at `same`, which ended it, is `ahead` once read.
    let (mut next, mut same) = (0, 0);
    let (mut run, mut ahead) = (0..0, None);
    while next < order.len() {
        if next == same {
            run = ahead.take().unwrap_or_else(|| ranks(order[next]));
            same = next + 1;
            while same < order.len() {
                let after = ranks(order[same]);
                if after != run {
                    ahead = Some(after);
                    break;
                }
                same += 1;
            }
            if run.is_empty() {
                // No term to be any of them.
                next = same;
                continue;
            }
        }
        let at = order[next];
        next += 1;
        match search_bounds(windows, run.clone(), needle(at)) {
            Bounded::Answered(Ok(rank)) => found(at, rank),
            Bounded::Answered(Err(_)) => {}
            Bounded::Inside { w, rows } => {
                let after = &order[next..same];
                let (start, count) = windows.extent(w);
                let also = if start + count <= run.end {
                    let last = windows.bounds(w).1;
                    lower_bound_from(0..after.len(), true, |i| {
                        needle(after[i]).cmp_term(last) == Ordering::Greater
                    })
                } else {
                    after.len()
                };
                if inside.last().is_none_or(|(last, _)| *last != w) {
                    inside.push((w, Vec::with_capacity(1 + also)));
                }
                if let Some((_, ats)) = inside.last_mut() {
                    ats.push((at, rows.clone()));
                    ats.extend(after[..also].iter().map(|&at| (at, rows.clone())));
                }
                next += also;
            }
        }
    }
    inside
}

/// Rows from one search sample of a window to the next. A lookup bisects a
/// window's samples, then the one run of at most `SAMPLE_STRIDE - 1` inner
/// terms between two of them: seven steps and nine in a window of 65,536
/// terms, as many as a bisection of its inner terms. A step decompresses
/// the term it compares, but for a sample that is held, so with the samples
/// held a lookup decompresses nine terms at most. A lookup of a text
/// decompresses the start of each long term instead, at a sample too, which
/// is then not held, and the whole term only where the start does not tell.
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
/// decompressed it whole, until the samples' room ([`SAMPLE_ROOM`] bytes a
/// sample) is spent. A window of 65,536 terms has 127, which take at most about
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

    /// Sample `s` against `needle`: held, or read through `cursor`, by its
    /// start where that tells, else decompressed whole and then held while
    /// the room lasts.
    #[inline(always)]
    fn cmp(&self, s: usize, cursor: &mut ChunkCursor<'_>, needle: &impl Sought) -> Ordering {
        if let Some(term) = self.slots[s].get() {
            return needle.cmp_term(term);
        }
        let row = sample_row(s);
        if let Some(order) = needle.cmp_row_start(cursor, row) {
            return order;
        }
        let term = cursor.bytes_at(row);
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
        needle.cmp_term(term)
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

/// The run of `rows` (some of a window's rows, which ascend against
/// `needle`) that the needle lies in: the samples among them bisected, each
/// compared held or decompressed through `cursor` ([`SearchSamples::cmp`]),
/// until one is the needle or none is left between two. Each search has it
/// and that comparison in line, where calls would cost every lookup a
/// percent or more.
#[inline(always)]
fn run_of(
    cursor: &mut ChunkCursor<'_>,
    samples: &SearchSamples,
    rows: Range<usize>,
    needle: &impl Sought,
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

/// A search of `rows`, the rows of a window read through `cursor` that its
/// bounds left ([`Bounded::Inside`]), which ascend against `needle`: the
/// row of the term the needle is (`Ok`), or of the first of them not below
/// it (`Err`), their end when all are below. An FSST window bisects its
/// samples first, then the run between two.
#[inline]
pub(super) fn search_inside(
    cursor: &mut ChunkCursor<'_>,
    rows: Range<usize>,
    needle: impl Sought,
) -> Result<usize, usize> {
    let run = match cursor.samples() {
        Some(samples) => match run_of(cursor, samples, rows, &needle) {
            Run::At(row) => return Ok(row),
            Run::Between(run) => run,
        },
        None => rows,
    };
    search_by(run, |local| needle.cmp_row(cursor, local))
}

/// [`search_inside`] for the exact lookups a window's bounds left, in the
/// order of their needles: each of `ats` a batch position beside the rows
/// it is searched in, for `needle(at)`, read once for its probes. Each is
/// searched only past where the one before landed ([`search_next`]).
/// `found(at, row)` for each one found.
pub(super) fn find_many_inside<'n>(
    cursor: &mut ChunkCursor<'_>,
    ats: &[(usize, Range<usize>)],
    needle: impl Fn(usize) -> NeedleOrder<'n>,
    mut found: impl FnMut(usize, usize),
) {
    let mut from = 0;
    for (searched, (at, rows)) in ats.iter().enumerate() {
        // A needle is not below the one before it, so neither is its row.
        let rows = from.max(rows.start)..rows.end;
        if rows.is_empty() {
            continue;
        }
        let left = ats.len() - searched;
        let landed = match needle(*at) {
            NeedleOrder::Text(text) => search_next(cursor, rows, left, text),
            NeedleOrder::Part(part) => search_next(cursor, rows, left, part),
        };
        let (Ok(row) | Err(row)) = landed;
        if landed.is_ok() {
            found(*at, row);
        }
        from = row;
    }
}

/// [`search_inside`] for the first of `left` needles in order, `rows` those
/// past where the one before it landed: galloped out from there while the
/// needles are close ([`gallops`]), else searched as a lookup one at a time,
/// an FSST window first bisecting its samples among them. A probe that is
/// the needle finds it, with no second read.
fn search_next(
    cursor: &mut ChunkCursor<'_>,
    rows: Range<usize>,
    left: usize,
    needle: impl Sought,
) -> Result<usize, usize> {
    let samples = cursor.samples();
    // A bisection searches a run between two samples, or else what is left
    // of the rows.
    let bisected = match samples {
        Some(_) => SAMPLE_STRIDE,
        None => rows.len(),
    };
    let gallop = gallops(left, rows.len(), bisected);
    let run = match samples {
        Some(samples) if !gallop => match run_of(cursor, samples, rows, &needle) {
            Run::At(row) => return Ok(row),
            Run::Between(run) => run,
        },
        _ => rows,
    };
    let mut hit = None;
    let local = lower_bound_from(run, gallop, |local| match needle.cmp_row(cursor, local) {
        Ordering::Less => true,
        Ordering::Equal => {
            hit = Some(local);
            false
        }
        Ordering::Greater => false,
    });
    // The bound is a probed row unless it is the run's end: a sample, above
    // the needle, or the end of the rows searched.
    if hit == Some(local) {
        Ok(local)
    } else {
        Err(local)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::super::term_dict::TermDictionary;
    use super::*;
    use crate::store::schema::TermCode;
    use vortex_array::arrays::VarBinViewArray;

    /// `terms` (sorted, unique) as one FSST window.
    fn one_window(terms: &[String]) -> TermDictionary {
        windowed(terms, usize::MAX)
    }

    /// `terms` (sorted, unique) in windows of `window` terms.
    fn windowed(terms: &[String], window: usize) -> TermDictionary {
        let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
        TermDictionary::compress_windowed(plain, window).unwrap()
    }

    /// IRIs of one width, which their bytes order as the dictionary does.
    fn numbered(count: usize) -> Vec<String> {
        (0..count)
            .map(|i| format!("<http://example.org/term/{i:03}>"))
            .collect()
    }

    /// What the bounds of `dict`'s windows make of `needles`, ascending and
    /// each searched in `ranks`: the positions they find beside their
    /// ranks, the windows' lookups, and how many terms were compared.
    fn grouped(
        dict: &TermDictionary,
        ranks: Range<usize>,
        needles: &[&str],
    ) -> (Vec<(usize, usize)>, Vec<WindowLookups>, usize) {
        let order: Vec<usize> = (0..needles.len()).collect();
        let compared = Cell::new(0);
        let (compared, needles) = (&compared, needles);
        let needle = |at: usize| {
            move |term: &[u8]| {
                compared.set(compared.get() + 1);
                term.cmp(needles[at].as_bytes())
            }
        };
        let mut found = Vec::new();
        let inside = group_by_window(
            &dict.terms,
            &order,
            |_| ranks.clone(),
            needle,
            |at, rank| found.push((at, rank)),
        );
        (found, inside, compared.get())
    }

    /// The bounds place a batch as they place its lookups one at a time,
    /// whatever run is searched: needles on the windows' first and last
    /// terms, between their terms, below and past the run, and repeated.
    #[test]
    fn the_bounds_place_a_batch_as_its_lookups_one_at_a_time() {
        let terms = numbered(64);
        let dict = windowed(&terms, 16);
        // Every term, twice, a spelling below each, one below them all and
        // one past them.
        let mut needles: Vec<String> = terms
            .iter()
            .flat_map(|term| [term.clone(), term.clone(), term.replace('>', "!>")])
            .collect();
        needles.extend(["<".to_owned(), "<z>".to_owned()]);
        needles.sort();
        let needles: Vec<&str> = needles.iter().map(String::as_str).collect();
        for ranks in [0..64, 0..40, 5..64, 16..32, 17..31, 15..17, 20..21, 30..30] {
            let mut found = Vec::new();
            let mut inside: Vec<WindowLookups> = Vec::new();
            for (at, needle) in needles.iter().enumerate() {
                let cmp = |term: &[u8]| term.cmp(needle.as_bytes());
                match search_bounds(&dict.terms, ranks.clone(), cmp) {
                    Bounded::Answered(Ok(rank)) => found.push((at, rank)),
                    Bounded::Answered(Err(_)) => {}
                    Bounded::Inside { w, rows } => match inside.last_mut() {
                        Some((last, ats)) if *last == w => ats.push((at, rows)),
                        _ => inside.push((w, vec![(at, rows)])),
                    },
                }
            }
            let (batch_found, batch_inside, _) = grouped(&dict, ranks.clone(), &needles);
            assert_eq!(batch_found, found, "{ranks:?}");
            assert_eq!(batch_inside, inside, "{ranks:?}");
            assert_eq!(found.is_empty() && inside.is_empty(), ranks.is_empty());
        }
    }

    /// Past a needle the bounds leave inside a window, the needles searched
    /// in the same run are not below it, so those below the window's last
    /// term are inside it too: a gallop over them finds how many, and no
    /// term is compared where the run ends inside the window.
    #[test]
    fn the_needles_after_one_inside_a_window_gallop_to_its_last_term() {
        let terms = numbered(64);
        let dict = windowed(&terms, 16);
        let needles = |ranks: Range<usize>| -> Vec<&str> {
            terms[ranks].iter().map(String::as_str).collect()
        };
        let lookups = |w: usize, count: usize, rows: Range<usize>| -> Vec<WindowLookups> {
            vec![(w, (0..count).map(|at| (at, rows.clone())).collect())]
        };
        // The run goes on past window 1, whose last term bounds the
        // needles: 13 after the first, in four steps out.
        let (_, inside, one) = grouped(&dict, 0..64, &needles(17..18));
        assert_eq!(inside, lookups(1, 1, 1..15));
        let (found, inside, all) = grouped(&dict, 0..64, &needles(17..31));
        assert!(found.is_empty());
        assert_eq!(inside, lookups(1, 14, 1..15));
        assert_eq!(all, one + 4);
        // The run ends inside window 2: nothing bounds a needle above the
        // first.
        let (_, inside, one) = grouped(&dict, 0..40, &needles(33..34));
        assert_eq!(inside, lookups(2, 1, 1..8));
        let (found, inside, all) = grouped(&dict, 0..40, &needles(33..40));
        assert!(found.is_empty());
        assert_eq!(inside, lookups(2, 7, 1..8));
        assert_eq!(all, one);
        // Needles of a run no term is in compare nothing.
        let (found, inside, none) = grouped(&dict, 30..30, &needles(0..64));
        assert!(found.is_empty() && inside.is_empty());
        assert_eq!(none, 0);
    }

    /// Each needle's run is read once, though the needles of one run are
    /// placed together.
    #[test]
    fn a_batch_reads_each_needles_run_once() {
        let terms = numbered(64);
        let dict = windowed(&terms, 16);
        let order: Vec<usize> = (0..48).collect();
        let read = Cell::new(0);
        // Three runs, of the needles 0..20, 20..21 and 21..48.
        let ranks = |at: usize| {
            read.set(read.get() + 1);
            match at {
                0..20 => 0..20,
                20 => 20..21,
                _ => 21..64,
            }
        };
        let terms = &terms;
        let needle = |at: usize| move |term: &[u8]| term.cmp(terms[at].as_bytes());
        let mut found = Vec::new();
        let inside = group_by_window(&dict.terms, &order, ranks, needle, |at, rank| {
            found.push((at, rank));
        });
        assert_eq!(read.get(), order.len());
        let placed: usize = inside.iter().map(|(_, ats)| ats.len()).sum();
        assert_eq!(placed + found.len(), order.len());
    }

    /// A long text is found by the starts of the texts it is compared with,
    /// also where all of them open with an escape: a lookup, alone or in a
    /// batch, decompresses no term whole but the one it finds, and holds no
    /// sample. Texts that start alike for longer than that are told apart
    /// whole, and the terms of another kind are read whole however long.
    #[test]
    fn a_long_text_is_found_by_the_starts_of_others() {
        use crate::observe::{Event, Recorder};

        let mut rec = Recorder::start();
        let mut read = || {
            let starts = rec.count(&Event::TermStartDecompressed);
            (rec.take_count(&Event::TermDecompressed), starts)
        };
        let words = "a text of some hundred bytes, as a review has, ".repeat(12);
        let found: Vec<Option<TermCode>> = (0..2048).map(Some).collect();
        // Two of the three samples, then the 511 terms between two.
        let most = 2 + 9;
        for opening in ["", "\\\"", "\\u00e9"] {
            let texts: Vec<String> = (0..2048)
                .map(|i| format!("\"{opening}{i:04} {words}\"@en"))
                .collect();
            let dict = one_window(&texts);
            for (i, text) in texts.iter().enumerate() {
                assert_eq!(dict.encode_exact(text), Some(i as TermCode));
                let (whole, starts) = read();
                assert!(whole <= 1 && starts <= most, "{i}: {whole}, {starts}");
                let past = format!("\"{opening}{i:04} b\"@en");
                assert_eq!(dict.lower_bound(&past), i as TermCode + 1);
                let (whole, starts) = read();
                assert!(whole == 0 && starts <= most, "past {i}: {whole}, {starts}");
            }
            let batch: Vec<&str> = texts.iter().map(String::as_str).collect();
            assert_eq!(dict.encode_many(&batch).unwrap(), found);
            let (whole, starts) = read();
            // The window's bounds find its first and its last.
            assert_eq!(whole, texts.len() - 2);
            assert!(starts <= 3 * texts.len(), "{starts} starts");
            let samples = dict.terms.chunk(0).search_samples().expect("searched");
            assert_eq!(samples.held(), (0, 0), "{opening:?}");
        }

        let alike: Vec<String> = (0..2048).map(|i| format!("\"{words}{i:04}\"@en")).collect();
        let dict = one_window(&alike);
        let batch: Vec<&str> = alike.iter().map(String::as_str).collect();
        assert_eq!(dict.encode_many(&batch).unwrap(), found);
        read();
        for (i, text) in alike.iter().enumerate() {
            assert_eq!(dict.encode_exact(text), Some(i as TermCode));
        }
        let (whole, starts) = read();
        assert!(whole > alike.len() && whole == starts, "{whole}, {starts}");

        let iris: Vec<String> = (0..2048)
            .map(|i| format!("<http://example.org/{i:04}/{}>", words.replace(' ', "/")))
            .collect();
        let dict = one_window(&iris);
        for (i, iri) in iris.iter().enumerate() {
            assert_eq!(dict.encode_exact(iri), Some(i as TermCode));
        }
        let (whole, starts) = read();
        assert!(whole > iris.len() && starts == 0, "{whole}, {starts}");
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
