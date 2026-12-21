//! A served file view's keep passes: the rows of the view whose codes in
//! the index child's columns a keep admits, the columns read at the view's
//! rows, every row ([`FileServePlan::kept_rows`]) or in growing pieces until
//! a window or capped count has the rows it reaches
//! ([`FileServePlan::kept_rows_reaching`]). Given the keeps' zone checks
//! against the child's zone maps, a pass cuts the rows by the zones they
//! lie in ([`ServedSpan::zone_parts`]): it reads no row of a zone holding
//! none of the kept codes, keeps a zone holding only kept codes untested,
//! and tests the rest ([`FileServePlan::pass_parts`]).

use std::ops::Range;

use vortex_buffer::Buffer;

use super::FileServePlan;
use super::run::run_span;
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::base_row;
use crate::store::indexes::serve::pass::{PassRows, span_pieces};
use crate::store::indexes::serve::zones::{PartPass, Parts, ZoneTally, read_runs};
use crate::store::indexes::serve::{ServedRows, ServedSpan, SpanRows};
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::read::chunks::extract_codes;
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces};
use crate::store::schema::{RowId, TermCode};
use crate::zone_stats::zone_set::ZoneSet;

impl FileServePlan {
    /// The view's rows whose `column` code `admits`, in the child's order:
    /// what a keep of the view keeps. The rows are cut by `zones`, the
    /// keep's zone checks ([`ServedSpan::zone_parts`]), and passed as
    /// [`pass_parts`](Self::pass_parts) passes them, the column read at the
    /// rows tested. An unlocated run is located first
    /// ([`located_span`](Self::located_span)); the view covers a row.
    pub(crate) async fn kept_rows(
        &self,
        file: &NativeStoreFile,
        column: &'static str,
        zones: Option<&ZoneSet>,
        admits: impl Fn(TermCode) -> bool,
    ) -> Result<ServedRows> {
        let span = self.located_span().await?;
        let parts = span.zone_parts(0..span.len(), zones);
        // `admits` is moved in: borrowed, the pass would reach it through
        // a reference read again at every row it tests.
        let mut pass = ReachingRows::new(move |_, code| admits(code), usize::MAX, span.len());
        let mut tally = ZoneTally::default();
        let counted = zones.map(|_| &mut tally);
        (self.pass_parts(file, &span, &parts, &[column], &mut pass, counted)).await?;
        tally.observe();
        Ok(pass.kept().0)
    }

    /// The first `reach` of the view's rows whose code in every one of
    /// `columns` is admitted (`admits` takes the column's index among them
    /// and the code), in the child's order, beside how many rows were
    /// tested: what a window or capped count of a view keeps wait on keeps.
    /// The rows of the view's span ([`located_span`](Self::located_span))
    /// are read in pieces that grow from a zone's rows ([`span_pieces`]),
    /// stopping at the piece that brings `reach`. The first piece is tested
    /// whole, so a read whose rows it holds reads no zone map; past it the
    /// keeps' zone checks (`zones`, awaited then) cut each piece
    /// ([`ServedSpan::zone_parts`]), passed as
    /// [`pass_parts`](Self::pass_parts) passes them. An unlocated run's rows
    /// are found as the pass reaches them, every one tested
    /// ([`unlocated_rows_reaching`](Self::unlocated_rows_reaching)).
    pub(crate) async fn kept_rows_reaching(
        &self,
        file: &NativeStoreFile,
        columns: &[&'static str],
        zones: impl Future<Output = Result<Option<ZoneSet>>>,
        admits: impl Fn(usize, TermCode) -> bool,
        reach: usize,
    ) -> Result<(ServedRows, usize)> {
        if self.span().is_none() && self.cells.located.get().is_none() {
            return self
                .unlocated_rows_reaching(file, columns, admits, reach)
                .await;
        }
        let span = self.located_span().await?;
        let mut pass = ReachingRows::new(admits, reach, 0);
        let mut pieces = span_pieces(span.len()).peekable();
        if let Some(first) = pieces.next() {
            let parts = span.zone_parts(first, None);
            (self.pass_parts(file, &span, &parts, columns, &mut pass, None)).await?;
        }
        if pass.reached() || pieces.peek().is_none() {
            return Ok(pass.kept());
        }
        let zones = zones.await?;
        let mut tally = ZoneTally::default();
        for piece in pieces {
            let parts = span.zone_parts(piece, zones.as_ref());
            let counted = zones.as_ref().map(|_| &mut tally);
            (self.pass_parts(file, &span, &parts, columns, &mut pass, counted)).await?;
            if pass.reached() {
                break;
            }
        }
        tally.observe();
        Ok(pass.kept())
    }

    /// Passes `parts` of `span`'s rows (in order, as
    /// [`ServedSpan::zone_parts`] cuts them) into `pass` until it reaches: a
    /// skipped part read nowhere, and each run of the parts between skipped
    /// ones read at once ([`read_runs`]) as
    /// [`rows_and_codes`](Self::rows_and_codes) reads it, `columns` read for
    /// a run holding a tested part alone; then a taken part's rows kept
    /// untested, a tested part's tested. Each part handled is counted in
    /// `tally`, as far as the pass went.
    async fn pass_parts<A: Fn(usize, TermCode) -> bool>(
        &self,
        file: &NativeStoreFile,
        span: &ServedSpan,
        parts: &Parts,
        columns: &[&'static str],
        pass: &mut ReachingRows<A>,
        mut tally: Option<&mut ZoneTally>,
    ) -> Result<()> {
        for run in read_runs(parts) {
            let (first, last) = (&run[0], &run[run.len() - 1]);
            if first.0 == PartPass::Skip {
                if let Some(tally) = tally.as_deref_mut() {
                    tally.add(PartPass::Skip, first.1.len());
                }
                continue;
            }
            let rows = first.1.start..last.1.end;
            let tests = run.iter().any(|(pass, _)| *pass == PartPass::Test);
            let read = span.slice(rows.clone());
            let columns = if tests { columns } else { &[] };
            let (kept, codes) = self.rows_and_codes(file, &read, columns).await?;
            let row = |k: usize| (kept.positions[k], kept.rids[k]);
            for (part_pass, part) in run {
                let at = part.start - rows.start..part.end - rows.start;
                let handled = match part_pass {
                    PartPass::Take => pass.take_untested(at, row),
                    _ => {
                        pass.take(at.clone(), &codes, row);
                        at.len()
                    }
                };
                if let Some(tally) = tally.as_deref_mut() {
                    tally.add(*part_pass, handled);
                }
                if pass.reached() {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// The rows of `span` beside the codes of `columns` at them, in
    /// `columns`' order ([`span_columns`](Self::span_columns)); kept rows
    /// read nothing for no column, carrying their positions and row ids.
    async fn rows_and_codes(
        &self,
        file: &NativeStoreFile,
        span: &ServedSpan,
        columns: &[&'static str],
    ) -> Result<(ServedRows, Vec<Buffer<TermCode>>)> {
        if let (SpanRows::Listed(kept), []) = (span.rows(), columns) {
            return Ok((kept.clone(), Vec::new()));
        }
        let (rows, read) = self.span_columns(file, span, columns).await?;
        Ok((rows, extract_codes(read, columns)?))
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
        let mut run = Vec::new();
        let mut pass = ReachingRows::new(admits, reach, 0);
        for (_, piece) in growing_pieces([bound.clone()], FIRST_PIECE_ROWS as u64) {
            observe!(ServedRunPiece(piece.clone()));
            let (found, found_rids) = self.run_rows_in(piece.clone()).await?;
            if !found.is_empty() {
                let codes = extract_codes(self.columns_at(file, columns, &found).await?, columns)?;
                pass.take(0..found.len(), &codes, |k| {
                    (found[k], base_row(found_rids[k]))
                });
            }
            run.push((found, found_rids));
            if piece.end == bound.end {
                observe!(ServedRunLocated);
                self.cells
                    .located
                    .get_or_init(|| run_span(&run, usize::MAX));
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
/// ([`kept_rows_reaching`](FileServePlan::kept_rows_reaching), and with no
/// reach [`kept_rows`](FileServePlan::kept_rows)): codes read off the
/// child's columns tested here, the rows kept so far and how many were
/// tested held in a [`PassRows`].
struct ReachingRows<A> {
    /// Whether a code is admitted: the column's index among the keeps', the
    /// code.
    admits: A,
    /// A read's rows every keep's column tested so far admits, as indices
    /// among its rows, in order.
    admitted: Vec<usize>,
    /// The rows kept so far, in the child's order, each beside its base row
    /// id, and how many rows were tested.
    kept: PassRows,
}

impl<A: Fn(usize, TermCode) -> bool> ReachingRows<A> {
    /// A pass keeping the rows whose codes are admitted, which stops once
    /// `reach` are kept, its buffers reserved for `capacity` kept rows.
    fn new(admits: A, reach: usize, capacity: usize) -> Self {
        Self {
            admits,
            admitted: Vec::new(),
            kept: PassRows::new(reach, capacity),
        }
    }

    /// Tests the rows `rows` of a read (indices among its rows), keeping
    /// those whose code in every one of `codes` (the keeps' columns read at
    /// the read's rows, in the keeps' order) is admitted, each beside its
    /// position and base row id (`row` of its index among the read's rows).
    /// One column is tested row by row as the rows are kept; the first of
    /// several at every row in one loop, each later one at the rows still
    /// kept. With no column every row is kept.
    fn take(
        &mut self,
        rows: Range<usize>,
        codes: &[Buffer<TermCode>],
        row: impl Fn(usize) -> (u64, RowId),
    ) {
        self.kept.tested += rows.len();
        let Some((first, rest)) = codes.split_first() else {
            rows.for_each(|k| self.push(row(k)));
            return;
        };
        if rest.is_empty() {
            for (k, &code) in rows.clone().zip(&first[rows]) {
                if (self.admits)(0, code) {
                    self.push(row(k));
                }
            }
            return;
        }
        self.admitted.clear();
        for (k, &code) in rows.clone().zip(&first[rows]) {
            if (self.admits)(0, code) {
                self.admitted.push(k);
            }
        }
        for (i, column) in rest.iter().enumerate() {
            self.admitted.retain(|&k| (self.admits)(i + 1, column[k]));
        }
        let admitted = std::mem::take(&mut self.admitted);
        for &k in &admitted {
            self.push(row(k));
        }
        self.admitted = admitted;
    }

    /// Keeps the rows `rows` of a read (indices among its rows) untested,
    /// every one passing, as many as the pass still reaches, each beside
    /// its position and base row id (`row` of its index among the read's
    /// rows); how many it kept.
    fn take_untested(&mut self, rows: Range<usize>, row: impl Fn(usize) -> (u64, RowId)) -> usize {
        let taken = rows.len().min(self.kept.left());
        (rows.start..rows.start + taken).for_each(|k| self.push(row(k)));
        taken
    }

    /// Keeps the row at `position` of base row id `rid`.
    fn push(&mut self, (position, rid): (u64, RowId)) {
        self.kept.positions.push(position);
        self.kept.rids.push(rid);
    }

    /// Whether `reach` rows are kept.
    fn reached(&self) -> bool {
        self.kept.reached()
    }

    /// The first `reach` rows kept, beside how many rows were tested.
    fn kept(self) -> (ServedRows, usize) {
        self.kept.into_rows()
    }
}
