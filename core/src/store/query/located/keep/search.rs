//! A located run's searches for a keep on a free slot ([`Search`]): on the
//! slot a sorted run sorts, the run narrowed to the keep's span by binary
//! search, and a reference run over a base sorted by subject cut to a
//! subject range's rows ([`cut`](LocatedRun::cut)). [`subject_rows`] finds
//! the quad table's rows of a subject range, for that cut and for the
//! parent's move of a run to its base
//! ([`moved_to_base`](LocatedRun::moved_to_base)).

use std::ops::Range;

use super::super::column::Column;
use super::super::plan::sorted_slot;
use super::super::run::{LocatedRun, RunTable};
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::query::keep::Keep;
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
    /// The run as it was, the keep left to test on it: one the run does not
    /// search, or whose search a chunk declined.
    Unsearched,
}

impl LocatedRun {
    /// How searching the run applies `keep` on `slot` ([`Search`]): on the
    /// slot a sorted run sorts, the run is narrowed to the keep's span, from
    /// the first row holding its first code to the last holding its last
    /// ([`span`](Self::span)), which holds exactly the rows a range, a set
    /// of one code, or a set of consecutive codes ([`Keep::as_searched`])
    /// admits, and any other set is left to test on it; a reference run over
    /// a base sorted by subject is cut to a subject range's rows
    /// ([`cut`](Self::cut)), which applies it whole. Any other keep, or one
    /// whose search a chunk declines, is left to test on the run as it is.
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
        })
    }

    /// The run's positions from the first holding `keep`'s first code to the
    /// last holding its last, found by binary search in `slot`'s column,
    /// where the run is a sorted table's and `slot` the key after its bound
    /// prefix ([`sorted_slot`]): a range's `lo..hi`, a set's first code to
    /// its last; with the fewer rows either end code holds. `None` where the
    /// run does not sort `slot`, or a chunk declines a search.
    async fn span(&self, slot: usize, keep: &Keep) -> Result<Option<(Range<u64>, u64)>> {
        let RunTable::Sorted { columns, table } = &self.table else {
            return Ok(None);
        };
        if sorted_slot(*table, &self.codes) != Some(slot) {
            return Ok(None);
        }
        let run = self.positions();
        // A range's span ends where `hi`'s rows start, a set's past its last
        // code's rows.
        let (codes, past_last) = match keep {
            Keep::Range(lo, hi) => ([*lo, *hi], false),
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
