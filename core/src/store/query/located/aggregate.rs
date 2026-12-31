//! One column of a located run, read for an aggregate over a probe's rows:
//! its bounds, from the run's two ends where nothing is left to check and
//! its table sorts the column, else the column's codes for the caller to pass
//! over.

use std::ops::Range;

use super::keep::{EveryRow, RunKept};
use super::plan::sorted_slot;
use super::run::{GAP_BLOCK, LocatedRun, RunTable};
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::schema::TermCode;
use crate::{CodeChunkStream, Probe, QuadColumn};

/// Rows of a chunk of the one column an aggregate passes over.
pub(in crate::store::query) const PASS_ROWS: usize = GAP_BLOCK as usize;

/// What a located run gives of one column of its probe's rows: the answer,
/// or the column's codes left to pass over.
pub(in crate::store::query) enum LocatedColumn<T> {
    Answer(T),
    Codes(CodeChunkStream),
}

impl VortexRdfStore {
    /// [`probe_code_bounds`](Self::probe_code_bounds) of a probe a located
    /// run answers ([`probe_run`](Self::probe_run)) and a column its pattern
    /// leaves free; `None`: no located run answers the probe. With no keep
    /// left to test, the base's statistics are asked first, as they may
    /// settle a check every row passes, and a run then left with nothing to
    /// check has the bounds at the two ends of the probe's window of it,
    /// where it ascends in the column ([`LocatedRun::ascends_in`]). Any other
    /// run hands out the column's codes, as
    /// [`located_chunks`](Self::located_chunks) does.
    pub(in crate::store::query) async fn located_code_bounds(
        &self,
        probe: &Probe,
        column: QuadColumn,
    ) -> Result<Option<LocatedColumn<Option<(TermCode, TermCode)>>>> {
        let Some(mut run) = self.probe_run(probe).await? else {
            return Ok(None);
        };
        if !probe.keeps.is_empty()
            && run.keep(self, probe, EveryRow::Tested).await? == RunKept::Declined
        {
            return Ok(None);
        }
        observe!(ProbeLocated);
        if run.keeps.is_empty() {
            run.ask_statistics().await?;
        }
        if run.exact() && run.ascends_in(column, self.quads.subject_sorted()) {
            let window = windowed(run.positions(), probe.offset, probe.limit);
            let bounds = run.end_codes(window, column).await?;
            return Ok(Some(LocatedColumn::Answer(bounds)));
        }
        let codes = run.chunks(vec![column], PASS_ROWS, probe.offset, probe.limit);
        Ok(Some(LocatedColumn::Codes(codes)))
    }
}

impl LocatedRun {
    /// Whether the codes of `column`, which the pattern leaves free, ascend
    /// along the run's positions: a sorted table's in the key after the
    /// run's bound prefix ([`sorted_slot`]); a reference run's, whose
    /// positions list ascending quad-table rows, in the subject over a base
    /// sorted by subject (`subject_sorted`), and in no other column. A
    /// listed run's rows are taken to ascend in none.
    fn ascends_in(&self, column: QuadColumn, subject_sorted: bool) -> bool {
        match &self.table {
            RunTable::Sorted { table, .. } => {
                sorted_slot(*table, &self.codes) == Some(column.index())
            }
            RunTable::Reference { .. } => subject_sorted && column == QuadColumn::S,
            RunTable::Listed { .. } => false,
        }
    }

    /// The codes of `column` at the first and the last position of `window`
    /// (positions of the run's table), every one a match of a run that
    /// ascends in the column ([`ascends_in`](Self::ascends_in)): its bounds
    /// there. `None` for an empty window, which reads nothing; a window of
    /// one row reads it once.
    async fn end_codes(
        &self,
        window: Range<u64>,
        column: QuadColumn,
    ) -> Result<Option<(TermCode, TermCode)>> {
        if window.is_empty() {
            return Ok(None);
        }
        let (first, last) = (window.start, window.end - 1);
        observe!(RunEndsRead { first, last });
        let both = [first, last];
        let ends = if first == last { &both[..1] } else { &both[..] };
        let read = &self.table.columns()[column.index()];
        let codes = match &self.table {
            RunTable::Reference { rid, .. } => read.take(&rid.take(ends).await?).await?,
            RunTable::Sorted { .. } | RunTable::Listed { .. } => read.take(ends).await?,
        };
        Ok(codes.first().copied().zip(codes.last().copied()))
    }
}

/// The positions of `run` in the window `offset..offset + limit` (`None`: to
/// the last) of its rows, every one a match: empty where the window holds
/// none.
fn windowed(run: Range<u64>, offset: usize, limit: Option<usize>) -> Range<u64> {
    let start = run.start.saturating_add(offset as u64).min(run.end);
    let end = limit.map_or(run.end, |limit| {
        start.saturating_add(limit as u64).min(run.end)
    });
    start..end
}
