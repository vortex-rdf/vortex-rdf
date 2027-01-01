//! The pieces a fold that may stop at its first matches cuts its rows into:
//! one zone's rows first ([`FIRST_PIECE_ROWS`]), then each piece
//! [`PIECE_GROWTH`] times the one before. Matches in the first rows end the
//! fold after a piece of about their size, and a fold that runs to the end
//! takes a handful of pieces. A file filter's early-exit fold evaluates its
//! splits in them (`file_filter`), a residual compare left pending compares
//! its selection in them (`view::pending`), or in runs of its zones that grow
//! alike in the rows they read ([`growing_runs`]), and a window of an
//! unlocated served file run's first rows reads the run in them
//! (`serve::file`). A stream that may stop at its first windows reads a
//! served run, in memory or its codes on file, in pieces that grow alike,
//! each a whole number of its windows and at most a chunk's rows, and so
//! does the keep pass of a window or a capped count over a served view, up
//! to the most rows it reads at once ([`window_pieces`]).

use std::ops::Range;

use crate::zone_stats::zone_map::ZONE_ROWS;

/// The rows of the first piece: a zone's.
pub(crate) const FIRST_PIECE_ROWS: usize = ZONE_ROWS;

/// How many times the rows of the piece before each later piece holds.
const PIECE_GROWTH: u64 = 4;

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

/// Rows `0..len` cut into pieces of whole `window`-row windows, in order: the
/// first piece one window and each later one [`PIECE_GROWTH`] times the one
/// before, up to the most whole windows `cap` holds (one window when it holds
/// none), the last piece cut at `len`. The windows a stream cuts from them are
/// those it would cut from the rows: a stream stopped after its first windows
/// has read about as many rows as it handed out, and one read to the end
/// holds one piece at a time, at most `cap` rows or one window.
pub(crate) fn window_pieces(
    len: usize,
    window: usize,
    cap: usize,
) -> impl Iterator<Item = Range<usize>> {
    // A window of no rows would never end the rows.
    let window = window.max(1);
    let most = (cap / window).max(1) * window;
    let (mut start, mut size) = (0, window);
    std::iter::from_fn(move || {
        (start < len).then(|| {
            let piece = start..start.saturating_add(size).min(len);
            start = piece.end;
            size = size.saturating_mul(PIECE_GROWTH as usize).min(most);
            piece
        })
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

    /// A stream's pieces start at one window and grow fourfold in whole
    /// windows, up to the whole windows the cap holds, the last cut at the
    /// rows' end: a cap of a window or less reads a window a piece, and no
    /// rows give none.
    #[test]
    fn window_pieces_grow_fourfold_to_the_cap() {
        let pieces = |len, window, cap| window_pieces(len, window, cap).collect::<Vec<_>>();
        assert!(pieces(0, 64, 1_024).is_empty());
        assert_eq!(pieces(100, 64, 1_024), [0..64, 64..100]);
        assert_eq!(
            pieces(3_000, 64, 1_024),
            [0..64, 64..320, 320..1_344, 1_344..2_368, 2_368..3_000]
        );
        // A cap of ten and a half windows holds ten.
        assert_eq!(
            pieces(2_000, 100, 1_050),
            [0..100, 100..500, 500..1_500, 1_500..2_000]
        );
        for cap in [50, 100] {
            assert_eq!(pieces(250, 100, cap), [0..100, 100..200, 200..250]);
        }
    }
}
