//! One column of a located run, read for an aggregate over a probe's rows:
//! its bounds, from the run's two ends where nothing is left to check and
//! its table sorts the column, and its value counts, from the boundaries
//! between its codes where such a run holds many rows a code
//! ([`ROWS_PER_SEARCHED_CODE`]); else the column's codes for the caller to
//! pass over.

use std::ops::Range;

use vortex_buffer::Buffer;

use super::column::Column;
use super::keep::{EveryRow, RunKept};
use super::plan::sorted_slot;
use super::run::{GAP_BLOCK, LocatedRun, RunTable};
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
#[cfg(feature = "file-io")]
use crate::store::scan::column_reads::yield_rows;
use crate::store::schema::TermCode;
use crate::{CodeChunkStream, Probe, QuadColumn};

/// Rows of a chunk of the one column an aggregate passes over
/// ([`pass_rows`]).
const PASS_ROWS: usize = GAP_BLOCK as usize;

/// [`PASS_ROWS`], but never more than the rows a read of a file decodes
/// between its yields to the runtime, so a pass that yields between its
/// chunks yields between those blocks.
pub(in crate::store::query) fn pass_rows() -> usize {
    #[cfg(feature = "file-io")]
    if let Ok(block) = usize::try_from(yield_rows()) {
        return PASS_ROWS.min(block);
    }
    PASS_ROWS
}

/// What a located run gives of one column of its probe's rows: the answer,
/// or the column's codes left to pass over.
pub(in crate::store::query) enum LocatedColumn<T> {
    Answer(T),
    Codes(CodeChunkStream),
}

impl VortexRdfStore {
    /// The run answering `probe` ([`probe_run`](Self::probe_run)), its keeps
    /// applied, for an aggregate of `column`, which the probe's pattern
    /// leaves free, beside what reads the column at the run's ends: `None`
    /// there where the column does not ascend along the run
    /// ([`LocatedRun::ends_in`]) or a keep is left to test. `None` for both:
    /// no located run answers the probe, or it declines a keep.
    async fn aggregated_run(
        &self,
        probe: &Probe,
        column: QuadColumn,
    ) -> Result<Option<(LocatedRun, Option<RunEnds>)>> {
        let Some(mut run) = self.probe_run(probe).await? else {
            return Ok(None);
        };
        if !probe.keeps.is_empty()
            && run.keep(self, probe, EveryRow::Tested).await? == RunKept::Declined
        {
            return Ok(None);
        }
        observe!(ProbeLocated);
        let ends = match run.keeps.is_empty() {
            true => run.ends_in(column, self.quads.subject_sorted()),
            false => None,
        };
        Ok(Some((run, ends)))
    }

    /// [`probe_code_bounds`](Self::probe_code_bounds) of a probe a located
    /// run answers ([`aggregated_run`](Self::aggregated_run)) and a column
    /// its pattern leaves free; `None`: no located run answers the probe. A
    /// run that ascends in the column, with no keep left to test, asks the
    /// base's statistics, as they may settle a check every row passes; left
    /// with nothing to check, it has the bounds at the two ends of the
    /// probe's window of it. Any other run hands out the column's codes, as
    /// [`located_chunks`](Self::located_chunks) does, its statistics asked
    /// only as their walk needs them.
    pub(in crate::store::query) async fn located_code_bounds(
        &self,
        probe: &Probe,
        column: QuadColumn,
    ) -> Result<Option<LocatedColumn<Option<(TermCode, TermCode)>>>> {
        let Some((mut run, ends)) = self.aggregated_run(probe, column).await? else {
            return Ok(None);
        };
        if let Some(ends) = ends {
            run.ask_statistics().await?;
            if run.exact() {
                let window = run.exact_window(probe.offset, probe.limit);
                return Ok(Some(LocatedColumn::Answer(ends.bounds(window).await?)));
            }
        }
        let codes = run.chunks(vec![column], pass_rows(), probe.offset, probe.limit);
        Ok(Some(LocatedColumn::Codes(codes)))
    }

    /// [`probe_value_counts`](Self::probe_value_counts) of a probe and a
    /// column as [`located_code_bounds`](Self::located_code_bounds) takes
    /// them: from the boundaries of a sorted table's run that ascends in the
    /// column, where they cost less than a pass
    /// ([`counts_at_boundaries`](Self::counts_at_boundaries)). Any other run,
    /// a reference run among them, hands out the column's codes.
    pub(in crate::store::query) async fn located_value_counts(
        &self,
        probe: &Probe,
        column: QuadColumn,
    ) -> Result<Option<LocatedColumn<(Buffer<TermCode>, Buffer<u64>)>>> {
        let Some((mut run, ends)) = self.aggregated_run(probe, column).await? else {
            return Ok(None);
        };
        if let Some(ends) = ends.filter(|ends| ends.rid.is_none())
            && let Some(counts) = self
                .counts_at_boundaries(&mut run, &ends, probe, column)
                .await?
        {
            return Ok(Some(LocatedColumn::Answer(counts)));
        }
        let codes = run.chunks(vec![column], pass_rows(), probe.offset, probe.limit);
        Ok(Some(LocatedColumn::Codes(codes)))
    }

    /// The value counts of `column` over `probe`'s window of `run`, a sorted
    /// table's that ascends in it, read through `ends`: a search for the end
    /// of each code's rows ([`RunEnds::counts`]). `None` leaves them to a
    /// pass: the window holds too few rows for one code's search, the run's
    /// statistics unasked and its ends unread; the statistics leave the run a
    /// check; the rows are too few for the codes they may hold
    /// ([`searches_pay`]); or a search declines. The codes are at most the
    /// window's rows, the codes from its first to its last, and the subjects
    /// or objects the store counts for the pattern's predicate, where it
    /// does.
    async fn counts_at_boundaries(
        &self,
        run: &mut LocatedRun,
        ends: &RunEnds,
        probe: &Probe,
        column: QuadColumn,
    ) -> Result<Option<(Buffer<TermCode>, Buffer<u64>)>> {
        // Of a run with a check left, the most rows its window can hold.
        let window = run.exact_window(probe.offset, probe.limit);
        if !searches_pay(window.end - window.start, 1) {
            return Ok(None);
        }
        run.ask_statistics().await?;
        if !run.exact() {
            return Ok(None);
        }
        // Cut again: the statistics may have emptied the run.
        let window = run.exact_window(probe.offset, probe.limit);
        let Some((least, greatest)) = ends.bounds(window.clone()).await? else {
            return Ok(None);
        };
        let rows = window.end - window.start;
        let held = run.codes[QuadColumn::P.index()]
            .and_then(|predicate| self.predicate_stats.as_ref()?.get(predicate))
            .and_then(|counts| match column {
                QuadColumn::S => Some(counts.subjects),
                QuadColumn::O => Some(counts.objects),
                QuadColumn::P | QuadColumn::G => None,
            });
        let spanned = greatest.saturating_sub(least).saturating_add(1);
        let distinct = rows.min(spanned).min(held.unwrap_or(u64::MAX));
        if !searches_pay(rows, distinct) {
            return Ok(None);
        }
        ends.counts(window, least).await
    }
}

/// Whether searching a sorted run of `rows` rows for the end of the rows of
/// each of its `distinct` codes costs less than a pass over it: at
/// [`ROWS_PER_SEARCHED_CODE`] rows a code or more.
fn searches_pay(rows: u64, distinct: u64) -> bool {
    rows >= rows_per_searched_code().saturating_mul(distinct)
}

/// The rows a code from which a sorted run is searched for its codes:
/// [`ROWS_PER_SEARCHED_CODE`], or what a test forced on this thread.
fn rows_per_searched_code() -> u64 {
    #[cfg(test)]
    if let Some(rows) = crate::store::test_hooks::forced_rows_per_searched_code() {
        return rows;
    }
    ROWS_PER_SEARCHED_CODE
}

/// How many rows a pass reads and compares, a chunk at a time, for about
/// what one code costs at the boundaries: a search for the end of its rows
/// and a read of the code there. A searched code costs about 0.65 µs, on file
/// or in memory, and a row of the pass about 0.9 ns, so the two meet near
/// this many rows a code (between 420 and 840 over runs of 5,000 to 370,000
/// rows).
const ROWS_PER_SEARCHED_CODE: u64 = 750;

impl LocatedRun {
    /// What reads the codes of `column`, which the pattern leaves free, at
    /// the run's ends, where they ascend along its positions: a sorted
    /// table's in the key after the run's bound prefix ([`sorted_slot`]); a
    /// reference run's, whose positions list ascending quad-table rows, in
    /// the subject over a base sorted by subject (`subject_sorted`). `None`
    /// for any other column of either, and for a listed run, whose positions
    /// are in its list of rows.
    fn ends_in(&self, column: QuadColumn, subject_sorted: bool) -> Option<RunEnds> {
        let (ascends, rid) = match &self.table {
            RunTable::Sorted { table, .. } => {
                let sorted = sorted_slot(*table, &self.codes);
                (sorted == Some(column.index()), None)
            }
            RunTable::Reference { rid, .. } => {
                (subject_sorted && column == QuadColumn::S, Some(rid))
            }
            RunTable::Listed { .. } => (false, None),
        };
        let codes = &self.table.columns()[column.index()];
        ascends.then(|| RunEnds {
            rid: rid.cloned(),
            codes: codes.clone(),
        })
    }
}

/// A column that ascends along a run's positions, read at a window's two
/// ends ([`LocatedRun::ends_in`]).
struct RunEnds {
    /// A reference run's row ids, at its positions; `None` for a sorted
    /// table's run, whose positions are the rows.
    rid: Option<Column>,
    /// The column's codes, at the rows.
    codes: Column,
}

impl RunEnds {
    /// The codes at the first and the last position of `window`, positions of
    /// the run's table that all match: the column's bounds there. `None` for
    /// an empty window, which reads nothing; a window of one row reads it
    /// once.
    async fn bounds(&self, window: Range<u64>) -> Result<Option<(TermCode, TermCode)>> {
        if window.is_empty() {
            return Ok(None);
        }
        let (first, last) = (window.start, window.end - 1);
        observe!(RunEndsRead { first, last });
        let both = [first, last];
        let ends = if first == last { &both[..1] } else { &both[..] };
        let codes = match &self.rid {
            Some(rid) => self.codes.take(&rid.take(ends).await?).await?,
            None => self.codes.take(ends).await?,
        };
        Ok(codes.first().copied().zip(codes.last().copied()))
    }

    /// The distinct codes at `window`, positions of a sorted table's run that
    /// all match, whose first code is `first`, beside the rows of each: from
    /// each code's first position, the end of its rows by a search of the
    /// rest of the window, where the next code is read. `None` where a search
    /// declines, or finds no row of the code it was given. On file it yields
    /// to the runtime between codes, each counted as the rows of a pass it
    /// costs as much as ([`rows_per_searched_code`]).
    async fn counts(
        &self,
        window: Range<u64>,
        first: TermCode,
    ) -> Result<Option<(Buffer<TermCode>, Buffer<u64>)>> {
        let (mut codes, mut counts) = (Vec::new(), Vec::new());
        let (mut start, mut code) = (window.start, first);
        #[cfg(feature = "file-io")]
        let mut yields = self.codes.yields();
        loop {
            let end = match self.codes.end_in(start..window.end, code).await? {
                Some(end) if end > start => end,
                _ => return Ok(None),
            };
            codes.push(code);
            counts.push(end - start);
            if end >= window.end {
                break;
            }
            #[cfg(feature = "file-io")]
            if let Some(yields) = &mut yields {
                yields.count(rows_per_searched_code());
                yields.pace().await;
            }
            let Some(&next) = self.codes.take(&[end]).await?.first() else {
                return Ok(None);
            };
            (start, code) = (end, next);
        }
        observe!(RunCodesSearched(codes.len() as u64));
        Ok(Some((codes.into(), counts.into())))
    }
}
