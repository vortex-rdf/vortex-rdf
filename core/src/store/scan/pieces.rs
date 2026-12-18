//! The pieces a fold that may stop at its first matches cuts its rows into:
//! one zone's rows first ([`FIRST_PIECE_ROWS`]), then each piece
//! [`PIECE_GROWTH`] times the one before. Matches in the first rows end the
//! fold after a piece of about their size, and a fold that runs to the end
//! takes a handful of pieces. A file filter's early-exit fold evaluates its
//! splits in them (`file_filter`), and a residual compare left pending
//! compares its selection in them (`view::pending`), or in runs of its zones
//! that grow alike in the rows they read ([`growing_runs`]).

use std::ops::Range;

use crate::zone_stats::zone_map::ZONE_ROWS;

/// The rows of the first piece: a zone's.
pub(crate) const FIRST_PIECE_ROWS: usize = ZONE_ROWS;

/// How many times the rows of the piece before each later piece holds.
const PIECE_GROWTH: u64 = 4;

/// The rows of a walk's first two pieces: the first piece's, and
/// [`PIECE_GROWTH`] times as many.
pub(crate) const FIRST_TWO_PIECES_ROWS: usize = FIRST_PIECE_ROWS * (1 + PIECE_GROWTH as usize);

/// `ranges` (ascending, disjoint) cut into pieces, the first of `first`
/// rows and each later one [`PIECE_GROWTH`] times the one before, the growth
/// carried from range to range and no piece crossing a range's end: so the
/// pieces soon reach whole ranges. Each piece comes beside the index of the
/// range it was cut from, in order.
pub(crate) fn growing_pieces(
    ranges: impl IntoIterator<Item = Range<u64>>,
    first: u64,
) -> impl Iterator<Item = (usize, Range<u64>)> {
    let mut ranges = ranges.into_iter().enumerate();
    let mut current: Option<(usize, Range<u64>)> = None;
    // A piece of no rows would never end its range.
    let mut size = first.max(1);
    std::iter::from_fn(move || {
        loop {
            if let Some((index, rest)) = &mut current
                && rest.start < rest.end
            {
                let end = rest.start.saturating_add(size).min(rest.end);
                let piece = rest.start..end;
                rest.start = end;
                size = size.saturating_mul(PIECE_GROWTH);
                return Some((*index, piece));
            }
            current = Some(ranges.next()?);
        }
    })
}

/// `parts` (adjacent and ascending, each beside the rows a read of it reads)
/// joined into runs that grow in what they read: the first reads at most
/// `first` rows and each later one at most [`PIECE_GROWTH`] times as many as
/// the one before may, each run taking the next part that reads a row and
/// then every such part after it that fits. A run spans the parts between
/// its first and its last, those that read no row included, and no run
/// holds the parts before or after them, so a read walks past them once;
/// and a run's first part that reads fewer rows than a whole part (a partial
/// zone) is a run alone when the next would not fit, so a read it fills
/// stops there.
pub(crate) fn growing_runs(
    parts: impl IntoIterator<Item = (Range<u64>, u64)>,
    first: u64,
) -> impl Iterator<Item = Range<u64>> {
    let mut parts = parts.into_iter().filter(|&(_, reads)| reads > 0).peekable();
    let mut size = first;
    std::iter::from_fn(move || {
        let (mut run, mut read) = parts.next()?;
        while let Some((rows, reads)) = parts.next_if(|&(_, reads)| read + reads <= size) {
            run.end = rows.end;
            read += reads;
        }
        size = size.saturating_mul(PIECE_GROWTH);
        Some(run)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs grow fourfold in the rows they may read, from the first run's:
    /// one run of a part's rows, then four parts, then the rest. Parts that
    /// read no row lie in a run only between two that read, so two of them
    /// before the first part that reads leave the first run that part
    /// alone; parts reading less than a run's size join while they fit in
    /// it; and a first part reading fewer rows than the next is a run alone
    /// when both would not fit.
    #[test]
    fn runs_grow_fourfold_in_the_rows_they_read() {
        let runs = |parts: &[(Range<u64>, u64)]| {
            growing_runs(parts.iter().cloned(), 10).collect::<Vec<_>>()
        };
        assert_eq!(runs(&[]), []);
        let even: Vec<_> = (0..10).map(|i| (i * 10..i * 10 + 10, 10)).collect();
        assert_eq!(runs(&even), [0..10, 10..50, 50..100]);
        let late = [
            (0..10, 0),
            (10..20, 0),
            (20..30, 10),
            (30..40, 10),
            (40..50, 0),
            (50..60, 10),
        ];
        assert_eq!(runs(&late), [20..30, 30..60]);
        assert_eq!(runs(&[(0..5, 5), (5..10, 5), (10..15, 5)]), [0..10, 10..15]);
        let partial = [(0..3, 3), (3..13, 10), (13..23, 10)];
        assert_eq!(runs(&partial), [0..3, 3..23]);
    }

    /// The pieces start at the first piece's rows and grow fourfold, none
    /// crossing a range's end, the growth carried from range to range, so
    /// ranges past it stay whole, each piece beside the index of its range;
    /// an empty range gives none.
    #[test]
    #[allow(
        clippy::single_range_in_vec_init,
        reason = "the pieces are cut from a list of ranges, and some cases hold just one"
    )]
    fn pieces_grow_fourfold_from_the_first() {
        let z = FIRST_PIECE_ROWS as u64;
        let pieces =
            |ranges: &[Range<u64>]| growing_pieces(ranges.iter().cloned(), z).collect::<Vec<_>>();
        assert_eq!(pieces(&[]), []);
        assert_eq!(pieces(&[0..100]), [(0, 0..100)]);
        assert_eq!(
            pieces(&[0..262_144, 262_144..524_288]),
            [
                (0, 0..z),
                (0, z..5 * z),
                (0, 5 * z..21 * z),
                (0, 21 * z..262_144),
                (1, 262_144..524_288)
            ]
        );
        // A selection's clamped ranges, the first shorter than a zone, the
        // second empty.
        assert_eq!(
            pieces(&[10..20, 50..50, 100..100_000, 200_000..300_000]),
            [
                (0, 10..20),
                (2, 100..100 + 4 * z),
                (2, 100 + 4 * z..100_000),
                (3, 200_000..300_000)
            ]
        );
        // A first piece of every row is the one piece.
        assert_eq!(
            growing_pieces([0..100], 100).collect::<Vec<_>>(),
            [(0, 0..100)]
        );
    }
}
