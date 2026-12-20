//! A served file view's keep passes: the rows of the view whose codes in
//! the index child's columns a keep admits, the columns read at the view's
//! rows, every row ([`FileServePlan::kept_rows`]) or in growing pieces until
//! a window or capped count has the rows it reaches
//! ([`FileServePlan::kept_rows_reaching`]).

use vortex_buffer::Buffer;

use super::{FileServePlan, run_span};
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::base_row;
use crate::store::indexes::serve::ServedRows;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::read::chunks::extract_codes;
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces};
use crate::store::schema::{RowId, TermCode};

impl FileServePlan {
    /// The view's rows whose `column` code `admits`, in the child's order:
    /// what a keep of the view keeps, the column read at the view's rows
    /// ([`span_columns`](Self::span_columns)). An unlocated run is located
    /// first ([`located_span`](Self::located_span)); the view covers a row.
    pub(crate) async fn kept_rows(
        &self,
        file: &NativeStoreFile,
        column: &'static str,
        admits: impl Fn(TermCode) -> bool,
    ) -> Result<ServedRows> {
        let span = self.located_span().await?;
        let (rows, read) = self.span_columns(file, &span, &[column]).await?;
        let codes = extract_codes(read, &[column])?.remove(0);
        let tested = rows.positions_and_rids().zip(codes.iter());
        Ok(ServedRows::collect(tested, rows.len(), |(row, &code)| {
            admits(code).then_some(row)
        }))
    }

    /// The first `reach` of the view's rows whose code in every one of
    /// `columns` is admitted (`admits` takes the column's index among them
    /// and the code), in the child's order, beside how many rows were
    /// tested: what a window or capped count of a view keeps wait on keeps.
    /// The rows of the view's span ([`located_span`](Self::located_span))
    /// are read in pieces that grow from a zone's rows ([`growing_pieces`]),
    /// their columns read as [`span_columns`](Self::span_columns) reads
    /// them, stopping at the piece that brings `reach`. An unlocated run's
    /// rows are found as the pass reaches them
    /// ([`unlocated_rows_reaching`](Self::unlocated_rows_reaching)).
    pub(crate) async fn kept_rows_reaching(
        &self,
        file: &NativeStoreFile,
        columns: &[&'static str],
        admits: impl Fn(usize, TermCode) -> bool,
        reach: usize,
    ) -> Result<(ServedRows, usize)> {
        if self.span().is_none() && self.cells.located.get().is_none() {
            return self
                .unlocated_rows_reaching(file, columns, admits, reach)
                .await;
        }
        let span = self.located_span().await?;
        let mut pass = ReachingRows::new(admits, reach);
        for (_, piece) in growing_pieces(
            std::iter::once(0..span.len() as u64),
            FIRST_PIECE_ROWS as u64,
        ) {
            let piece = span.slice(piece.start as usize..piece.end as usize);
            let (rows, read) = self.span_columns(file, &piece, columns).await?;
            let codes = extract_codes(read, columns)?;
            pass.take(rows.len(), &codes, |k| (rows.positions[k], rows.rids[k]));
            if pass.reached() {
                break;
            }
        }
        Ok(pass.kept())
    }

    /// [`kept_rows_reaching`](Self::kept_rows_reaching) of an unlocated
    /// run: its rows found as [`first_rows`](Self::first_rows) finds them,
    /// in growing pieces of its bound, each piece's rows tested as found
    /// (`columns` read at them, [`columns_at`](Self::columns_at)), stopping
    /// at the piece that brings `reach`. Pieces that reach the bound's end
    /// have located the run: it is kept as
    /// [`located_span`](Self::located_span) keeps it.
    async fn unlocated_rows_reaching(
        &self,
        file: &NativeStoreFile,
        columns: &[&'static str],
        admits: impl Fn(usize, TermCode) -> bool,
        reach: usize,
    ) -> Result<(ServedRows, usize)> {
        let bound = self.run_bound();
        let (mut run_positions, mut run_rids) = (Vec::new(), Vec::new());
        let mut pass = ReachingRows::new(admits, reach);
        for (_, piece) in growing_pieces([bound.clone()], FIRST_PIECE_ROWS as u64) {
            observe!(ServedRunPiece(piece.clone()));
            let (found, found_rids) = self.run_rows_in(piece.clone()).await?;
            if !found.is_empty() {
                let codes = extract_codes(self.columns_at(file, columns, &found).await?, columns)?;
                pass.take(found.len(), &codes, |k| (found[k], base_row(found_rids[k])));
            }
            run_positions.extend_from_slice(&found);
            run_rids.extend_from_slice(&found_rids);
            if piece.end == bound.end {
                observe!(ServedRunLocated);
                self.cells
                    .located
                    .get_or_init(|| run_span(&run_positions, &run_rids));
                break;
            }
            if pass.reached() {
                break;
            }
        }
        Ok(pass.kept())
    }
}

/// A keep pass over a file plan's rows that stops once `reach` are kept
/// ([`kept_rows_reaching`](FileServePlan::kept_rows_reaching)): the rows
/// it kept so far, in the child's order, and how many it tested.
struct ReachingRows<A> {
    /// Whether a code is admitted: the column's index among the keeps', the
    /// code.
    admits: A,
    /// How many kept rows the pass stops at.
    reach: usize,
    /// A piece's rows kept, as indices among its rows, in order.
    kept: Vec<usize>,
    /// The kept rows' positions in the child, in order.
    positions: Vec<u64>,
    /// The kept rows' base row ids.
    rids: Vec<RowId>,
    /// How many rows were tested.
    tested: usize,
}

impl<A: Fn(usize, TermCode) -> bool> ReachingRows<A> {
    /// A pass keeping the rows whose codes are admitted, which stops once
    /// `reach` are kept.
    fn new(admits: A, reach: usize) -> Self {
        Self {
            admits,
            reach,
            kept: Vec::new(),
            positions: Vec::new(),
            rids: Vec::new(),
            tested: 0,
        }
    }

    /// Tests a piece of `len` rows, keeping those whose code in every one
    /// of `codes` (the keeps' columns read at the rows, in the keeps' order)
    /// is admitted, each beside its position and base row id (`row` of its
    /// index among the piece's rows). The first column is tested at every
    /// row in one loop, each later one at the rows still kept.
    fn take(
        &mut self,
        len: usize,
        codes: &[Buffer<TermCode>],
        row: impl Fn(usize) -> (u64, RowId),
    ) {
        self.tested += len;
        self.kept.clear();
        match codes.split_first() {
            None => self.kept.extend(0..len),
            Some((first, rest)) => {
                for (k, &code) in first.iter().enumerate() {
                    if (self.admits)(0, code) {
                        self.kept.push(k);
                    }
                }
                for (i, column) in rest.iter().enumerate() {
                    self.kept.retain(|&k| (self.admits)(i + 1, column[k]));
                }
            }
        }
        for &k in &self.kept {
            let (position, rid) = row(k);
            self.positions.push(position);
            self.rids.push(rid);
        }
    }

    /// Whether `reach` rows are kept.
    fn reached(&self) -> bool {
        self.positions.len() >= self.reach
    }

    /// The first `reach` rows kept, beside how many rows were tested.
    fn kept(mut self) -> (ServedRows, usize) {
        self.positions.truncate(self.reach);
        self.rids.truncate(self.reach);
        let rows = ServedRows {
            positions: Buffer::from(self.positions),
            rids: Buffer::from(self.rids),
        };
        (rows, self.tested)
    }
}
