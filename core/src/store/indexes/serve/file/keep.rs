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
use crate::store::indexes::serve::{PointRead, ServedRows, ServedSpan, SpanRows};
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::read::chunks::extract_codes;
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces};
use crate::store::schema::{RowId, TermCode};
use crate::zone_stats::zone_set::ZoneSet;

impl FileServePlan {
    /// The view's rows whose `column` code a keep admits, in the child's
    /// order: what a keep of the view keeps, `retain` narrowing a read's
    /// rows (indices among them, in order) to those whose codes, the
    /// column's at the read's rows, it admits. The rows are cut by `zones`,
    /// the keep's zone checks ([`ServedSpan::zone_parts`]), and passed as
    /// [`pass_parts`](Self::pass_parts) passes them, the column read at the
    /// rows tested. An unlocated run is located first
    /// ([`located_span`](Self::located_span)); the view covers a row.
    pub(crate) async fn kept_rows(
        &self,
        file: &NativeStoreFile,
        column: &'static str,
        zones: Option<&ZoneSet>,
        retain: impl Fn(&mut Vec<usize>, &[TermCode]),
    ) -> Result<ServedRows> {
        let span = self.located_span().await?;
        let parts = span.zone_parts(0..span.len(), zones);
        let retain = move |_: usize, kept: &mut Vec<usize>, codes: &[TermCode]| retain(kept, codes);
        let mut pass = ReachingRows::new(retain, usize::MAX, span.len());
        let mut tally = ZoneTally::default();
        let counted = zones.map(|_| &mut tally);
        (self.pass_parts(file, &span, &parts, &[column], &mut pass, counted)).await?;
        tally.observe();
        Ok(pass.kept().0)
    }

    /// The first `reach` of the view's rows whose code in every one of
    /// `columns` is admitted (`retain` narrows a read's rows, indices among
    /// them in order, to those whose codes in the column it is given the
    /// index of among `columns` are, given that column's codes at the
    /// read's rows), in the child's order, beside how many rows were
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
        retain: impl Fn(usize, &mut Vec<usize>, &[TermCode]),
        reach: usize,
    ) -> Result<(ServedRows, usize)> {
        if self.span().is_none() && self.cells.located.get().is_none() {
            return self
                .unlocated_rows_reaching(file, columns, retain, reach)
                .await;
        }
        let span = self.located_span().await?;
        let mut pass = ReachingRows::new(retain, reach, 0);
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
    async fn pass_parts<R: Fn(usize, &mut Vec<usize>, &[TermCode])>(
        &self,
        file: &NativeStoreFile,
        span: &ServedSpan,
        parts: &Parts,
        columns: &[&'static str],
        pass: &mut ReachingRows<R>,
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
        retain: impl Fn(usize, &mut Vec<usize>, &[TermCode]),
        reach: usize,
    ) -> Result<(ServedRows, usize)> {
        let bound = self.run_bound();
        let mut run = Vec::new();
        let mut pass = ReachingRows::new(retain, reach, 0);
        for (_, piece) in growing_pieces([bound.clone()], FIRST_PIECE_ROWS as u64) {
            observe!(ServedRunPiece(piece.clone()));
            let (found, found_rids) = self.run_rows_in(piece.clone()).await?;
            if !found.is_empty() {
                let rows = PointRead::At(found.clone());
                let codes = extract_codes(self.columns_at(file, columns, &rows).await?, columns)?;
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

/// How many of a read's rows a pass tests at a time ([`ReachingRows::take`]):
/// the list of a piece's rows still kept then stays a few kilobytes, reused
/// from read to read, where a list as long as a read of a large view would
/// be allocated, and paged in, anew at every read.
const TESTED_PIECE_ROWS: usize = 1024;

/// A keep pass over a file plan's rows that stops once `reach` are kept
/// ([`kept_rows_reaching`](FileServePlan::kept_rows_reaching), and with no
/// reach [`kept_rows`](FileServePlan::kept_rows)): codes read off the
/// child's columns tested here, the rows kept so far and how many were
/// tested held in a [`PassRows`].
struct ReachingRows<R> {
    /// Narrows a read's rows (indices among them, in order) to those whose
    /// codes in a keep's column are admitted: the column's index among the
    /// keeps', the rows, the column's codes at the read's rows.
    retain: R,
    /// A piece of a read's rows every keep's column tested so far admits,
    /// as indices among the read's rows, in order.
    admitted: Vec<usize>,
    /// The rows kept so far, in the child's order, each beside its base row
    /// id, and how many rows were tested.
    kept: PassRows,
}

impl<R: Fn(usize, &mut Vec<usize>, &[TermCode])> ReachingRows<R> {
    /// A pass keeping the rows whose codes are admitted, which stops once
    /// `reach` are kept, its buffers reserved for `capacity` kept rows.
    fn new(retain: R, reach: usize, capacity: usize) -> Self {
        Self {
            retain,
            admitted: Vec::new(),
            kept: PassRows::new(reach, capacity),
        }
    }

    /// Tests the rows `rows` of a read (indices among its rows), keeping
    /// those whose code in every one of `codes` (the keeps' columns read at
    /// the read's rows, in the keeps' order) is admitted, each beside its
    /// position and base row id (`row` of its index among the read's rows):
    /// a piece of [`TESTED_PIECE_ROWS`] rows at a time, narrowed by each
    /// column in turn, a later one tested at the rows still kept. With no
    /// column every row is kept.
    fn take(
        &mut self,
        rows: Range<usize>,
        codes: &[Buffer<TermCode>],
        row: impl Fn(usize) -> (u64, RowId),
    ) {
        self.kept.tested += rows.len();
        let mut admitted = std::mem::take(&mut self.admitted);
        for start in rows.clone().step_by(TESTED_PIECE_ROWS) {
            admitted.clear();
            admitted.extend(start..rows.end.min(start + TESTED_PIECE_ROWS));
            for (i, column) in codes.iter().enumerate() {
                (self.retain)(i, &mut admitted, column);
            }
            for &k in &admitted {
                self.push(row(k));
            }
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

#[cfg(test)]
mod tests {
    use vortex_buffer::Buffer;

    use super::{ReachingRows, TESTED_PIECE_ROWS};
    use crate::store::schema::TermCode;

    /// A read's rows are tested a piece at a time: the rows kept are those
    /// every column admits, in order across the pieces' bounds, and the
    /// list of a piece's rows still kept holds no more than a piece's,
    /// however long the read. A list as long as the read would be a fresh
    /// allocation at every read, paged in anew.
    #[test]
    fn a_read_is_tested_a_piece_at_a_time() {
        let len = 3 * TESTED_PIECE_ROWS + 5;
        let codes: Buffer<TermCode> = (0..len as TermCode).collect();
        // The first column drops the rows of multiples of five, the second
        // those of multiples of seven; the rows at the pieces' bounds that
        // neither drops are kept (1031, 2054, 3076).
        let retain = |i: usize, kept: &mut Vec<usize>, codes: &[TermCode]| {
            let step = [5, 7][i];
            kept.retain(|&k| !codes[k].is_multiple_of(step));
        };
        let mut pass = ReachingRows::new(retain, usize::MAX, 0);
        let row = |k: usize| (k as u64, 1_000 + k as u64);
        pass.take(7..len, &[codes.clone(), codes], row);
        let held = pass.admitted.capacity();
        assert!(held <= TESTED_PIECE_ROWS, "a list of {held} rows");
        let (rows, tested) = pass.kept();
        let kept: Vec<u64> = (7..len as u64)
            .filter(|k| !k.is_multiple_of(5) && !k.is_multiple_of(7))
            .collect();
        let rids: Vec<u64> = kept.iter().map(|k| 1_000 + k).collect();
        assert_eq!(tested, len - 7);
        assert_eq!(rows.positions.as_slice(), kept);
        assert_eq!(rows.rids.as_slice(), rids);
    }
}
