//! A served file view's keep passes: the rows of the view whose codes in
//! the index child's columns a keep admits, the columns read at the view's
//! rows a bounded piece at a time ([`PASS_READ_ROWS`]), every row
//! ([`FileServePlan::kept_rows`]) or until a window or capped count has the
//! rows it reaches ([`FileServePlan::kept_rows_reaching`]). Given the keeps'
//! zone checks against the child's zone maps, a pass cuts the rows by the
//! zones they lie in ([`ServedSpan::zone_parts`]): it reads no row of a zone
//! holding none of the kept codes, keeps a zone holding only kept codes
//! untested, and tests the rest ([`FileServePlan::pass_pieces`]). The rows
//! of an unlocated run are found first, by reads the bound does not hold
//! for ([`run_rows_in`](FileServePlan::run_rows_in)).

use std::ops::Range;
use std::sync::Arc;

use vortex_buffer::Buffer;

use super::run::run_span;
use super::{FileServePlan, rows_beside};
use crate::error::Result;
use crate::observe::observe;
use crate::store::array::batch_ranges;
use crate::store::indexes::serve::pass::PassRows;
use crate::store::indexes::serve::zones::{PartPass, ZoneTally, read_runs};
use crate::store::indexes::serve::{PointRead, ServedRows, ServedSpan, SpanRows};
use crate::store::indexes::{COL_RID, base_rows};
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::read::chunks::extract_codes;
use crate::store::scan::column_reads::Yields;
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces, window_pieces};
use crate::store::schema::TermCode;
use crate::zone_stats::zone_set::ZoneSet;

/// The most of a view's rows a pass reads at once: a column's codes and the
/// row ids at so many take 256 KiB each, which stay in a core's cache while
/// they are tested, in memory the next piece reuses. A wide run read whole
/// would take fresh memory for all of them, paged in at every pass.
const PASS_READ_ROWS: usize = 4 * FIRST_PIECE_ROWS;

/// The most rows a pass reads at once: [`PASS_READ_ROWS`], or what a test
/// forced on this thread.
fn pass_read_rows() -> usize {
    #[cfg(test)]
    if let Some(rows) = crate::store::test_hooks::forced_pass_read_rows() {
        return rows;
    }
    PASS_READ_ROWS
}

impl FileServePlan {
    /// The view's rows whose `column` code a keep admits, in the child's
    /// order: what a keep of the view keeps, `retain` narrowing a read's
    /// rows (indices among them, in order) to those whose codes, the
    /// column's at the read's rows, it admits. The rows are passed in pieces
    /// of [`PASS_READ_ROWS`], cut by `zones`, the keep's zone checks
    /// ([`pass_pieces`](Self::pass_pieces)). An unlocated run is located
    /// first, in one read of its bound
    /// ([`located_span`](Self::located_span)); the view covers a row.
    pub(crate) async fn kept_rows(
        &self,
        file: &NativeStoreFile,
        column: &'static str,
        zones: Option<&ZoneSet>,
        retain: impl Fn(&mut Vec<usize>, &[TermCode]),
    ) -> Result<ServedRows> {
        let span = self.located_span().await?;
        let retain = move |_: usize, kept: &mut Vec<usize>, codes: &[TermCode]| retain(kept, codes);
        let mut pass = ReachingRows::new(retain, usize::MAX, span.len());
        let pieces = batch_ranges(span.len(), pass_read_rows());
        (self.pass_pieces(file, &span, pieces, zones, &[column], &mut pass)).await?;
        Ok(pass.kept().0)
    }

    /// The first `reach` of the view's rows whose code in every one of
    /// `columns` is admitted (`retain` narrows a read's rows, indices among
    /// them in order, to those whose codes in the column it is given the
    /// index of among `columns` are, given that column's codes at the
    /// read's rows), in the child's order, beside how many rows were
    /// tested: what a window or capped count of a view keeps wait on keeps.
    /// The rows of the view's span ([`located_span`](Self::located_span))
    /// are passed in pieces that grow from a zone's rows to
    /// [`PASS_READ_ROWS`] ([`window_pieces`]), stopping at the piece that
    /// brings `reach`. The first piece is tested whole, so a read whose rows
    /// it holds reads no zone map; the keeps' zone checks (`zones`, awaited
    /// once the first piece falls short) cut the others
    /// ([`pass_pieces`](Self::pass_pieces)). An unlocated run's rows are
    /// found as the pass reaches them, each tested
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
        let most = pass_read_rows();
        let mut pieces = window_pieces(span.len(), FIRST_PIECE_ROWS.min(most), most).peekable();
        let first = pieces.next();
        (self.pass_pieces(file, &span, first, None, columns, &mut pass)).await?;
        if !pass.reached() && pieces.peek().is_some() {
            let zones = zones.await?;
            (self.pass_pieces(file, &span, pieces, zones.as_ref(), columns, &mut pass)).await?;
        }
        Ok(pass.kept())
    }

    /// Passes rows `pieces` of `span` into `pass`, in order, until it
    /// reaches. Each piece is cut by `zones` ([`ServedSpan::zone_parts`]): a
    /// skipped part is read nowhere, and each run of the parts between
    /// skipped ones at once ([`read_runs`]), `columns` beside the rows only
    /// where the run holds a tested part
    /// ([`rows_and_codes`](Self::rows_and_codes)); then a taken part's rows
    /// are kept untested and a tested part's tested. The pass yields to the
    /// runtime between its reads ([`Yields`]), and what the zones had it do
    /// with the rows is observed once the pieces end ([`ZoneTally`]).
    async fn pass_pieces<R: Fn(usize, &mut Vec<usize>, &[TermCode])>(
        &self,
        file: &NativeStoreFile,
        span: &ServedSpan,
        pieces: impl IntoIterator<Item = Range<usize>>,
        zones: Option<&ZoneSet>,
        columns: &[&'static str],
        pass: &mut ReachingRows<R>,
    ) -> Result<()> {
        let mut tally = ZoneTally::default();
        'pieces: for piece in pieces {
            for run in read_runs(&span.zone_parts(piece, zones)) {
                let (first, last) = (&run[0], &run[run.len() - 1]);
                if first.0 == PartPass::Skip {
                    tally.add(PartPass::Skip, first.1.len());
                    continue;
                }
                pass.yields.pace().await;
                let rows = first.1.start..last.1.end;
                let tests = run.iter().any(|(pass, _)| *pass == PartPass::Test);
                let columns = if tests { columns } else { &[] };
                let (read, codes) =
                    (self.rows_and_codes(file, &span.slice(rows.clone()), columns)).await?;
                pass.yields.count(rows.len() as u64);
                for (part_pass, part) in run {
                    let at = part.start - rows.start..part.end - rows.start;
                    let handled = match part_pass {
                        PartPass::Take => pass.take_untested(at, &read),
                        _ => pass.take(at, &codes, &read),
                    };
                    tally.add(*part_pass, handled);
                    if pass.reached() {
                        break 'pieces;
                    }
                }
            }
        }
        if zones.is_some() {
            tally.observe();
        }
        Ok(())
    }

    /// The rows of `span` beside the codes of `columns` at them, in
    /// `columns`' order, as the child's probes read them, runs of any
    /// length too ([`child_codes`](Self::child_codes)): a range's or runs'
    /// row ids are read beside the codes, and kept rows carry theirs, read
    /// nowhere for no column.
    async fn rows_and_codes(
        &self,
        file: &NativeStoreFile,
        span: &ServedSpan,
        columns: &[&'static str],
    ) -> Result<(ServedRows, Vec<Buffer<TermCode>>)> {
        let rows = span.points();
        if let SpanRows::Listed(kept) = span.rows() {
            let codes = match columns {
                [] => Vec::new(),
                _ => self.child_codes(file, columns, &rows).await?,
            };
            return Ok((kept.clone(), codes));
        }
        let with_rids = [columns, &[COL_RID]].concat();
        let mut codes = self.child_codes(file, &with_rids, &rows).await?;
        let rids = codes.remove(columns.len());
        Ok((rows_beside(rows.positions(), rids), codes))
    }

    /// The codes of the child's `columns` at the child rows `rows` (not
    /// none), one buffer a column in that order: through the child's probes
    /// ([`probed_codes`](Self::probed_codes)), else off a scan of the rows
    /// ([`scanned_columns`](Self::scanned_columns)).
    async fn child_codes(
        &self,
        file: &NativeStoreFile,
        columns: &[&'static str],
        rows: &PointRead,
    ) -> Result<Vec<Buffer<TermCode>>> {
        match self.probed_codes(file, columns, rows).await? {
            Some(codes) => Ok(codes),
            None => extract_codes(self.scanned_columns(columns, rows).await?, columns),
        }
    }

    /// [`kept_rows_reaching`](Self::kept_rows_reaching) of an unlocated
    /// run: its rows found as [`first_rows`](Self::first_rows) finds them,
    /// in growing pieces of its bound, and each piece's rows passed in
    /// pieces of [`PASS_READ_ROWS`] before the next is searched
    /// ([`pass_pieces`](Self::pass_pieces)), stopping at the one that brings
    /// `reach`. A search that reaches the bound's end has located the run:
    /// it is kept as [`located_span`](Self::located_span) keeps it.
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
            pass.yields.pace().await;
            observe!(ServedRunPiece(piece.clone()));
            let (found, rids) = self.run_rows_in(piece.clone()).await?;
            pass.yields.count(piece.end - piece.start);
            let rows = ServedSpan::Kept(Arc::new(ServedRows {
                positions: found.clone(),
                rids: base_rows(rids.clone()),
            }));
            let pieces = batch_ranges(rows.len(), pass_read_rows());
            (self.pass_pieces(file, &rows, pieces, None, columns, &mut pass)).await?;
            run.push((found, rids));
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
/// from read to read.
const TESTED_PIECE_ROWS: usize = 1024;

/// A keep pass over a file plan's rows that stops once `reach` are kept
/// ([`kept_rows_reaching`](FileServePlan::kept_rows_reaching), and with no
/// reach [`kept_rows`](FileServePlan::kept_rows)): codes read off the
/// child's columns tested here, the rows kept so far and how many were
/// tested held in a [`PassRows`], beside the rows read since the pass last
/// yielded.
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
    /// The rows the pass's reads read since it last yielded to the runtime.
    yields: Yields,
}

impl<R: Fn(usize, &mut Vec<usize>, &[TermCode])> ReachingRows<R> {
    /// A pass keeping the rows whose codes are admitted, which stops once
    /// `reach` are kept, its buffers reserved for `capacity` kept rows.
    fn new(retain: R, reach: usize, capacity: usize) -> Self {
        Self {
            retain,
            admitted: Vec::new(),
            kept: PassRows::new(reach, capacity),
            yields: Yields::new(),
        }
    }

    /// Tests the rows `rows` of `read` (indices among its rows), keeping
    /// those whose code in every one of `codes` (the keeps' columns read at
    /// its rows, in the keeps' order) is admitted: a piece of
    /// [`TESTED_PIECE_ROWS`] rows at a time, narrowed by each column in
    /// turn, a later one tested at the rows still kept. With no column every
    /// row is kept. How many rows it tested.
    fn take(&mut self, rows: Range<usize>, codes: &[Buffer<TermCode>], read: &ServedRows) -> usize {
        self.kept.tested += rows.len();
        let mut admitted = std::mem::take(&mut self.admitted);
        for start in rows.clone().step_by(TESTED_PIECE_ROWS) {
            admitted.clear();
            admitted.extend(start..rows.end.min(start + TESTED_PIECE_ROWS));
            for (i, column) in codes.iter().enumerate() {
                (self.retain)(i, &mut admitted, column);
            }
            (self.kept.positions).extend(admitted.iter().map(|&k| read.positions[k]));
            (self.kept.rids).extend(admitted.iter().map(|&k| read.rids[k]));
        }
        self.admitted = admitted;
        rows.len()
    }

    /// Keeps the rows `rows` of `read` (indices among its rows) untested,
    /// every one passing, as many as the pass still reaches; how many it
    /// kept.
    fn take_untested(&mut self, rows: Range<usize>, read: &ServedRows) -> usize {
        let taken = rows.len().min(self.kept.left());
        let rows = rows.start..rows.start + taken;
        (self.kept.positions).extend_from_slice(&read.positions[rows.clone()]);
        (self.kept.rids).extend_from_slice(&read.rids[rows]);
        taken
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
    use crate::store::indexes::serve::ServedRows;
    use crate::store::schema::TermCode;

    /// A read's rows are tested a piece at a time: the rows kept are those
    /// every column admits, in order across the pieces' bounds, and the
    /// list of a piece's rows still kept holds no more than a piece's,
    /// however long the read.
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
        let read = ServedRows {
            positions: (0..len as u64).collect(),
            rids: (1_000..1_000 + len as u64).collect(),
        };
        assert_eq!(pass.take(7..len, &[codes.clone(), codes], &read), len - 7);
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
