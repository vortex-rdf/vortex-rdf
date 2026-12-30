//! A located run's searches for a keep on a free slot ([`Search`]): on the
//! slot a sorted run sorts, the run narrowed to the keep's span by binary
//! search (a set's, and several ranges', then tested on it), and a reference
//! run over a base sorted by subject cut to a subject range's rows
//! ([`cut`](LocatedRun::cut)). [`subject_rows`] finds the quad table's rows
//! of a subject range, for that cut and for the parent's move of a run to its
//! base ([`moved_to_base`](LocatedRun::moved_to_base)).

use std::ops::Range;

use super::super::RunMove;
use super::super::column::Column;
use super::super::plan::{Tables, sorted_run, sorted_slot};
use super::super::run::{LocatedRun, RunTable};
use super::super::statistics::admit;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::query::keep::Keep;
use crate::store::query::planner::{Question, decide};
use crate::store::schema::{QuadColumn, TermCode};

/// How a search of the run applies a keep on a free slot
/// ([`searched`](LocatedRun::searched)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Search {
    /// The run narrowed to exactly the rows the keep admits: a range's, a
    /// set of one code's, or a set of consecutive codes' (the range it
    /// fills, [`Keep::as_searched`]), on the slot it sorts; a subject
    /// range's, on a reference run cut to them.
    Applied,
    /// The run narrowed to a set's span, the set left to test on it; its end
    /// codes hold `end_rows` rows at the fewer.
    Spanned { end_rows: u64 },
    /// The run narrowed to the span of several ranges, from the first one's
    /// first code to the last one's end, the ranges left to test on it.
    Narrowed,
    /// The run as it was, the keep left to test on it: one the run does not
    /// search, or whose search a chunk declined.
    Unsearched,
}

impl LocatedRun {
    /// How searching the run applies `keep` on `slot` ([`Search`]): on the
    /// slot a sorted run sorts, the run is narrowed to the keep's span, from
    /// the first row holding its first code to the last holding its last
    /// ([`span`](Self::span)), which holds exactly the rows a range, a set of
    /// one code, or a set of consecutive codes ([`Keep::as_searched`])
    /// admits, and any other set, and several ranges, are left to test on it;
    /// a reference run over a base sorted by subject is cut to a subject
    /// range's rows ([`cut`](Self::cut)), which applies it whole. Any other
    /// keep, or one whose search a chunk declines, is left to test on the run
    /// as it is.
    pub(super) async fn searched(
        &mut self,
        store: &VortexRdfStore,
        slot: usize,
        keep: &Keep,
    ) -> Result<Search> {
        if matches!(self.table, RunTable::Reference { .. }) {
            return Ok(match self.cut(store, slot, keep).await? {
                true => Search::Applied,
                false => Search::Unsearched,
            });
        }
        let Some((span, end_rows)) = self.span(slot, keep).await? else {
            return Ok(Search::Unsearched);
        };
        observe!(LocatedKeepSearched);
        self.narrow(span);
        Ok(match &*keep.as_searched() {
            Keep::Set(codes) if codes.len() != 1 => Search::Spanned { end_rows },
            Keep::Set(..) | Keep::Range(..) => Search::Applied,
            Keep::Ranges(..) => Search::Narrowed,
        })
    }

    /// The run's positions from the first holding `keep`'s first code to the
    /// last holding its last, found by binary search in `slot`'s column,
    /// where the run is a sorted table's and `slot` the key after its bound
    /// prefix ([`sorted_slot`]): a range's `lo..hi`, a set's first code to
    /// its last, several ranges' first code to the last one's end; with the
    /// fewer rows either end code holds. `None` where the run does not sort
    /// `slot`, or a chunk declines a search.
    async fn span(&self, slot: usize, keep: &Keep) -> Result<Option<(Range<u64>, u64)>> {
        let RunTable::Sorted { columns, table } = &self.table else {
            return Ok(None);
        };
        if sorted_slot(*table, &self.codes) != Some(slot) {
            return Ok(None);
        }
        let run = self.positions();
        // A range's span ends where `hi`'s rows start, as several ranges'
        // does at the last one's end, a set's past its last code's rows.
        let (codes, past_last) = match keep {
            Keep::Range(lo, hi) => ([*lo, *hi], false),
            Keep::Ranges(ranges) => {
                let codes = ranges.span();
                ([codes.start, codes.end], false)
            }
            Keep::Set(codes) => match (codes.first(), codes.last()) {
                (Some(&first), Some(&last)) => ([first, last], true),
                _ => return Ok(Some((run.start..run.start, 0))),
            },
        };
        let Some([from, to]) = columns[slot].bounds_of(run, codes).await? else {
            return Ok(None);
        };
        let end_rows = from
            .end
            .saturating_sub(from.start)
            .min(to.end.saturating_sub(to.start));
        let span = from.start..if past_last { to.end } else { to.start };
        Ok(Some((span, end_rows)))
    }

    /// Whether the run, a reference run, is cut to the quad table's rows of
    /// `keep` on `slot`, a subject range over a base sorted by subject,
    /// which applies it whole: the rows, one run of the base found by two
    /// searches ([`subject_rows`]), and the run's positions listing them,
    /// found by two more in its row ids, which ascend. The run keeps the
    /// rows as its span, which a set or range listed from its other
    /// reference index is cut to as well ([`RunTable::Reference`]), each
    /// cut's within the last's. `false` for any other keep, or one whose
    /// search a chunk declines.
    async fn cut(&mut self, store: &VortexRdfStore, slot: usize, keep: &Keep) -> Result<bool> {
        let subject = QuadColumn::S.index();
        let (
            RunTable::Reference {
                rid, quads, span, ..
            },
            &Keep::Range(lo, hi),
        ) = (&self.table, keep)
        else {
            return Ok(false);
        };
        if slot != subject || !store.quads.subject_sorted() {
            return Ok(false);
        }
        let Some(rows) = subject_rows(&quads[subject], [lo, hi]).await? else {
            return Ok(false);
        };
        let ids = rid.bounds_of(self.positions(), [rows.start, rows.end]);
        let Some([from, to]) = ids.await? else {
            return Ok(false);
        };
        let rows = match span {
            Some(span) => shared(span, &rows),
            None => rows,
        };
        observe!(LocatedKeepSearched);
        self.narrow(from.start..to.start);
        if let RunTable::Reference { span, .. } = &mut self.table {
            *span = Some(rows);
        }
        Ok(true)
    }
}

/// The rows `a` and `b` share: none, at the later start, where they share
/// none.
fn shared(a: &Range<u64>, b: &Range<u64>) -> Range<u64> {
    let start = a.start.max(b.start);
    start..a.end.min(b.end).max(start)
}

/// The quad table's run of the rows of the subject range `range` in
/// `tables`' base, where a run of `run_rows` rows moves to them
/// ([`moving_rows`]): checked there against every bound slot of `codes`
/// and admitted as a planned run is ([`moved_run_at`]), its rows in base
/// order. Decided by the store and the range alone, so a run whose rows are
/// known asks it unlocated
/// ([`run_move_now`](VortexRdfStore::run_move_now)). `None` where the run
/// stays: a chunk declines a search, the move costs more, or the moved run
/// is not admitted.
pub(in crate::store::query::located) async fn moved_run(
    codes: [Option<TermCode>; 4],
    range: [TermCode; 2],
    run_rows: u64,
    tables: &Tables<'_>,
) -> Result<Option<LocatedRun>> {
    let Some(rows) = moving_rows(range, run_rows, tables).await? else {
        return Ok(None);
    };
    moved_run_at(codes, rows, tables).await
}

/// The quad table's run of `rows`, found for a move ([`moving_rows`]),
/// checked against every bound slot of `codes` ([`sorted_run`]) and
/// admitted as a planned run is ([`admit`]): `None` where it is not.
pub(in crate::store::query::located) async fn moved_run_at(
    codes: [Option<TermCode>; 4],
    rows: Range<u64>,
    tables: &Tables<'_>,
) -> Result<Option<LocatedRun>> {
    let Some(quads) = tables.sorted(0) else {
        return Ok(None);
    };
    // The quad table's run, led by no bound slot.
    admit(sorted_run(codes, 0, 0, quads, rows), tables).await
}

/// The quad table's rows of the subject range `range` in `tables`' base,
/// sorted by subject, found by two searches ([`subject_rows`]), where
/// checking a run's bound slots at those rows costs less than testing the
/// range at the run's `run_rows` rows ([`Question::RunToBase`]). `None`
/// where the run stays: the base has no quad table to search, a chunk
/// declines a search, or the move costs more.
async fn moving_rows(
    range: [TermCode; 2],
    run_rows: u64,
    tables: &Tables<'_>,
) -> Result<Option<Range<u64>>> {
    let Some(quads) = tables.sorted(0) else {
        return Ok(None);
    };
    let Some(rows) = subject_rows(&quads[QuadColumn::S.index()], range).await? else {
        return Ok(None);
    };
    Ok(moving(rows, run_rows))
}

/// [`moving_rows`] told now, where the base's subject column searches for
/// the range's rows read nothing (in memory, or a file's chunks they need
/// already fetched): the run stays, or moves to the rows found
/// ([`RunMove::To`]), searched and asked of the planner once, as
/// [`moving_rows`] does. [`RunMove::Unsearched`] where a search needs a
/// chunk not fetched yet.
pub(in crate::store::query::located) fn moving_now(
    range: [TermCode; 2],
    run_rows: u64,
    tables: &Tables<'_>,
) -> RunMove {
    let Some(quads) = tables.sorted(0) else {
        return RunMove::Stays;
    };
    let subjects = &quads[QuadColumn::S.index()];
    let mut bounds = [0; 2];
    for (bound, code) in bounds.iter_mut().zip(range) {
        match subjects.lower_bound_now(code) {
            Some(Some(row)) => *bound = row,
            // A chunk declines the search: the run stays.
            Some(None) => return RunMove::Stays,
            None => return RunMove::Unsearched { range, run_rows },
        }
    }
    match moving(bounds[0]..bounds[1], run_rows) {
        Some(rows) => RunMove::To(rows),
        None => RunMove::Stays,
    }
}

/// `rows`, the quad table's of a subject range, where a run of `run_rows`
/// rows moves to them ([`Question::RunToBase`]); `None` where it stays.
fn moving(rows: Range<u64>, run_rows: u64) -> Option<Range<u64>> {
    let base_rows = rows.end - rows.start;
    decide(Question::RunToBase {
        base_rows,
        rows: run_rows,
    })
    .is_lookup()
    .then_some(rows)
}

/// The quad table's rows whose subjects range over `lo..hi`, one run of a
/// base sorted by subject, found by binary search in its subject column
/// `subjects`: from the first row holding `lo` or a later code to the first
/// holding `hi` or a later one. `None` where a chunk declines a search.
pub(super) async fn subject_rows(
    subjects: &Column,
    [lo, hi]: [TermCode; 2],
) -> Result<Option<Range<u64>>> {
    let Some(from) = subjects.lower_bound(lo).await? else {
        return Ok(None);
    };
    let Some(to) = subjects.lower_bound(hi).await? else {
        return Ok(None);
    };
    Ok(Some(from..to))
}
