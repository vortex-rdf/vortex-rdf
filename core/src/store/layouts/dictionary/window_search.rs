//! A term lookup over a sorted term column cut into windows, alike for a
//! resident dictionary (its chunks) and a file-backed one (its leaves): the
//! window is found by the windows' first and last terms, held decoded
//! ([`WindowBounds`]), and only that window's inner terms are read, through a
//! cursor that decompresses each term it compares.

use std::cmp::Ordering;

use super::storage::ChunkCursor;
use super::term_dict::{find_by, lower_bound_by, next_lower_bound_by};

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

/// The row of `needle` among the inner terms (rows `1..rows - 1`) of a
/// window of `rows` terms read through `cursor`, where its bounds left it
/// ([`Bounded::Inside`]); `None` when no inner term is spelled so.
pub(super) fn find_inside(
    cursor: &mut ChunkCursor<'_>,
    rows: usize,
    needle: &[u8],
) -> Option<usize> {
    find_by(1..rows - 1, |local| cursor.bytes_at(local).cmp(needle))
}

/// The row of the first term not below `needle` in a window of `rows` terms
/// read through `cursor`, whose first term is below the needle and last term
/// is not: past the first row, the last at most.
pub(super) fn lower_bound_inside(
    cursor: &mut ChunkCursor<'_>,
    rows: usize,
    needle: &[u8],
) -> usize {
    lower_bound_by(1..rows - 1, |local| cursor.bytes_at(local) < needle)
}

/// [`find_inside`] for a window's needles in byte order (the batch positions
/// `ats`, spelled `needle(at)`), each searched only past where the one before
/// landed ([`next_lower_bound_by`]): `found(at, row)` for each one found.
pub(super) fn find_many_inside<'n>(
    cursor: &mut ChunkCursor<'_>,
    rows: usize,
    ats: &[usize],
    needle: impl Fn(usize) -> &'n [u8],
    mut found: impl FnMut(usize, usize),
) {
    let inside = rows - 1;
    let mut from = 1;
    for (searched, &at) in ats.iter().enumerate() {
        let needle = needle(at);
        let local = next_lower_bound_by(from..inside, ats.len() - searched, |local| {
            cursor.bytes_at(local) < needle
        });
        if local < inside && cursor.bytes_at(local) == needle {
            found(at, local);
        }
        from = local;
    }
}
