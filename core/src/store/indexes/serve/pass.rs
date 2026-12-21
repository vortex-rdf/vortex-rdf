//! What a keep's pass over a served view's rows keeps, on either backend:
//! the rows it has kept so far and how many it tested ([`PassRows`]), and
//! the growing pieces it reads a span's rows in ([`span_pieces`]). The file
//! pass tests codes read off its index child's columns
//! ([`FileServePlan::kept_rows_reaching`]), the in-memory pass codes read
//! through its component's probes
//! ([`InMemoryServePlan::rows_admitted_reaching`]); both keep their rows
//! here.
//!
//! [`FileServePlan::kept_rows_reaching`]: super::FileServePlan::kept_rows_reaching
//! [`InMemoryServePlan::rows_admitted_reaching`]: super::InMemoryServePlan::rows_admitted_reaching

use std::ops::Range;

use super::{ServedRows, kept_buffer};
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces};
use crate::store::schema::RowId;

/// The rows a keep's pass over a view's rows has kept, in the index's
/// order, beside how many rows it tested. A pass stops once `reach` rows
/// are kept ([`reached`](Self::reached)); rows pushed past them are dropped
/// when it finishes ([`into_rows`](Self::into_rows),
/// [`into_parts`](Self::into_parts)).
pub(super) struct PassRows {
    /// How many kept rows the pass stops at.
    reach: usize,
    /// How many kept rows the buffers are reserved for: a pass that may
    /// keep every row it is offered reserves them all, and gives them back
    /// where it keeps fewer than a quarter of them ([`kept_buffer`]).
    capacity: usize,
    /// The kept rows' positions in the index, in order.
    pub(super) positions: Vec<u64>,
    /// The kept rows' base row ids, where the pass carries them.
    pub(super) rids: Vec<RowId>,
    /// How many rows were tested.
    pub(super) tested: usize,
}

impl PassRows {
    /// A pass that stops once `reach` rows are kept, its buffers reserved
    /// for `capacity` kept rows.
    pub(super) fn new(reach: usize, capacity: usize) -> Self {
        Self {
            reach,
            capacity,
            positions: Vec::with_capacity(capacity),
            rids: Vec::with_capacity(capacity),
            tested: 0,
        }
    }

    /// How many more rows the pass keeps before it reaches.
    pub(super) fn left(&self) -> usize {
        self.reach.saturating_sub(self.positions.len())
    }

    /// Whether `reach` rows are kept.
    pub(super) fn reached(&self) -> bool {
        self.positions.len() >= self.reach
    }

    /// The first `reach` rows kept, each beside its base row id, beside how
    /// many rows were tested: in buffers of the rows kept where they are
    /// fewer than a quarter of those reserved for ([`kept_buffer`]).
    pub(super) fn into_rows(self) -> (ServedRows, usize) {
        let capacity = self.capacity;
        let (positions, rids, tested) = self.into_parts();
        let rows = ServedRows {
            positions: kept_buffer(positions, capacity),
            rids: kept_buffer(rids, capacity),
        };
        (rows, tested)
    }

    /// The first `reach` rows kept: their positions, their base row ids
    /// where the pass carried them, and how many rows were tested.
    pub(super) fn into_parts(mut self) -> (Vec<u64>, Vec<RowId>, usize) {
        self.positions.truncate(self.reach);
        self.rids.truncate(self.reach);
        (self.positions, self.rids, self.tested)
    }
}

/// Rows `0..len` of a span in pieces that grow from a zone's rows
/// ([`growing_pieces`]): a pass that stops at a read's reach reads about as
/// many of them as it keeps.
pub(super) fn span_pieces(len: usize) -> impl Iterator<Item = Range<usize>> {
    let whole = std::iter::once(0..len as u64);
    growing_pieces(whole, FIRST_PIECE_ROWS as u64)
        .map(|(_, piece)| piece.start as usize..piece.end as usize)
}

#[cfg(test)]
mod tests {
    use vortex_buffer::Buffer;

    use super::*;

    /// The capacity of a uniquely owned buffer.
    fn capacity<T>(buffer: Buffer<T>) -> usize {
        match buffer.try_into_mut() {
            Ok(owned) => owned.capacity(),
            Err(_) => panic!("a kept buffer is uniquely owned"),
        }
    }

    /// A pass that reaches its reach says so, keeps no row past it, and
    /// counts every row it tested.
    #[test]
    fn a_pass_keeps_rows_until_its_reach() {
        let mut pass = PassRows::new(3, 0);
        assert_eq!((pass.left(), pass.reached()), (3, false));
        for k in 0..5u64 {
            pass.positions.push(10 + k);
            pass.rids.push(100 + k);
        }
        pass.tested += 5;
        assert_eq!((pass.left(), pass.reached()), (0, true));
        let (rows, tested) = pass.into_rows();
        assert_eq!(rows.positions.as_slice(), [10, 11, 12]);
        assert_eq!(rows.rids.as_slice(), [100, 101, 102]);
        assert_eq!(tested, 5);
    }

    /// A pass with no reach keeps every row it is given, row ids only
    /// where it carries them.
    #[test]
    fn a_pass_with_no_reach_keeps_every_row() {
        let mut pass = PassRows::new(usize::MAX, 0);
        pass.positions.extend([4, 9]);
        pass.tested += 7;
        assert!(!pass.reached());
        assert_eq!(pass.into_parts(), (vec![4, 9], vec![], 7));
    }

    /// A pass that may keep every row it is offered reserves both buffers
    /// for all of them, so keeping them reallocates neither.
    #[test]
    fn a_full_pass_reserves_every_row_it_is_offered() {
        let pass = PassRows::new(usize::MAX, 10_000);
        assert!(pass.positions.capacity() >= 10_000, "positions");
        assert!(pass.rids.capacity() >= 10_000, "row ids");
    }

    /// A pass reserved for every row offered that keeps few of them holds
    /// buffers sized to the rows it kept.
    #[test]
    fn a_full_pass_gives_back_what_it_reserved() {
        let mut pass = PassRows::new(usize::MAX, 10_000);
        pass.positions.extend([1, 2, 3]);
        pass.rids.extend([1, 2, 3]);
        let (rows, _) = pass.into_rows();
        assert!(capacity(rows.positions) < 10_000 / 4, "positions");
        assert!(capacity(rows.rids) < 10_000 / 4, "row ids");
    }

    /// A span's rows come in pieces that grow from a zone's rows, the last
    /// cut at the span's end.
    #[test]
    #[allow(
        clippy::single_range_in_vec_init,
        reason = "a span's pieces are a list of ranges, and a short span's holds just one"
    )]
    fn a_span_reads_in_growing_pieces() {
        let pieces = |len| span_pieces(len).collect::<Vec<_>>();
        assert_eq!(pieces(100_000), [0..8_192, 8_192..40_960, 40_960..100_000]);
        assert_eq!(pieces(5), [0..5]);
        assert!(pieces(0).is_empty());
    }
}
