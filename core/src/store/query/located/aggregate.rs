//! One column of a located run, read for an aggregate over a probe's rows:
//! its bounds, from the run's two ends where nothing is left to check and
//! its table sorts the column, else the column's codes for the caller to pass
//! over.

use std::ops::Range;

use super::column::Column;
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
    /// leaves free; `None`: no located run answers the probe. A run that
    /// ascends in the column ([`LocatedRun::ends_in`]), with no keep left to
    /// test, asks the base's statistics, as they may settle a check every row
    /// passes; left with nothing to check, it has the bounds at the two ends
    /// of the probe's window of it. Any other run hands out the column's
    /// codes, as [`located_chunks`](Self::located_chunks) does, its
    /// statistics asked only as their walk needs them.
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
        if run.keeps.is_empty()
            && let Some(ends) = run.ends_in(column, self.quads.subject_sorted())
        {
            run.ask_statistics().await?;
            if run.exact() {
                let window = run.exact_window(probe.offset, probe.limit);
                return Ok(Some(LocatedColumn::Answer(ends.bounds(window).await?)));
            }
        }
        let codes = run.chunks(vec![column], PASS_ROWS, probe.offset, probe.limit);
        Ok(Some(LocatedColumn::Codes(codes)))
    }
}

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
}
