//! A served view's [`keep`](VortexRdfStore::keep): the rows it keeps, found
//! by the cheapest access path the view's sort keys and the keep's column
//! leave ([`ServedKeys`]), so the rows tested are those that can pass rather
//! than every row the view covers. The kept view stays served, in the
//! index's order, but for a subject set located in the base (3).
//!
//! 1. A column the view's terms pin holds one code over the view: the keep
//!    keeps the view as it is, or nothing.
//! 2. The column the view's run is sorted by (the first sort key after the
//!    pinned ones: the object of `?p??`, the subject of `?po?` and `??o?`)
//!    is searched: each kept code's rows are a run of the view's run, found
//!    by binary search ([`Served::searched`]).
//! 3. A subject, which `index:posg` sorts behind the object (`?p??`, and
//!    `?p?g`, whose graph is pinned past the object), is located in the base,
//!    which is sorted by subject, for a set kept of the view's whole run:
//!    each kept subject's rows found by binary search and narrowed to the
//!    view's pinned prefix the same way ([`Served::located_subjects`]). A
//!    column pinned past that prefix is read at those rows, which hold the
//!    subjects' rows in every graph, so a graph-bound view is located only
//!    while those reads cost less than the pass. The kept view is a view on
//!    the base, read in base order, since finding those rows in the index
//!    would cost a search a row. A narrowed view (a window, partition, keep
//!    or chained match) passes (4), since the rows it covers are a part of
//!    the run the base does not know.
//! 4. Any other keep, and a set too large for its lookups to cost less than
//!    the pass ([`cheaper_than_pass`]), tests every row the view covers
//!    ([`Served::admitted`]).
//!
//! The rules that weigh a lookup against the pass are with every other
//! keep's, in `query/keep/cost.rs`.

use std::ops::Range;

use vortex_buffer::Buffer;

use super::Served;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::{KeyRole, LiveRows, ServedKeys, ServedSpan, is_live};
use crate::store::query::keep::Keep;
use crate::store::query::keep::cost::{
    CHECKED_ROW_ROWS, LOCATED_CODE_ROWS, SEARCHED_CODE_ROWS, cheaper_than_pass,
};
use crate::store::schema::{QuadColumn, TermCode};
use crate::store::view::selection::{RowSelection, ViewSelection};

impl VortexRdfStore {
    /// [`keep`](Self::keep) of a served view: its rows whose `column` code
    /// the keep admits, by the first access path that answers (see the
    /// module docs): the pinned code, a search of the view's run, a location
    /// of the kept subjects in the base, else a pass testing every row the
    /// view covers. Each keeps the view served, its rows in the index's
    /// order on the plan, row ids unsorted, but the location, which keeps
    /// them as a view on the base, in base order. None kept is the empty
    /// view. `None` for a view no plan serves, or an in-memory one whose
    /// column neither the base's code cache nor the component's probes
    /// read.
    pub(in crate::store::query) async fn served_keep(
        &self,
        column: QuadColumn,
        keep: &Keep,
    ) -> Result<Option<Self>> {
        let Some(served) = Served::of(&self.quads) else {
            return Ok(None);
        };
        let keys = served.keys();
        let sorted = match keys.role(column) {
            KeyRole::Pinned(code) => {
                observe!(ServedKeepPinned);
                return Ok(Some(if keep.admits(code) {
                    self.clone()
                } else {
                    self.empty_view()
                }));
            }
            KeyRole::Sorted => true,
            KeyRole::Behind => false,
        };
        let span = served.span().await?;
        if span.len() == 0 {
            return Ok(Some(self.empty_view()));
        }
        if sorted {
            if let Some(kept) = served.searched(column, keep, &span).await? {
                observe!(ServedKeepSearched(kept.len()));
                return self.served_kept(&served, kept).map(Some);
            }
        } else if let (QuadColumn::S, Keep::Set(codes)) = (column, keep)
            && !served.is_narrowed()
            && cheaper_than_pass(codes.len(), LOCATED_CODE_ROWS, span.len())
            && let Some(rows) = served
                .located_subjects(keys, codes.as_slice(), span.len())
                .await?
        {
            if rows.is_empty() {
                return Ok(Some(self.empty_view()));
            }
            // Every located row passes the view's terms, so a file's filter
            // is resolved, its pinned codes kept for the reads by id.
            let selection = ViewSelection::Exact(RowSelection::from_ids(Buffer::from(rows)));
            let quads = self.quads.with_selection(selection).with_filter_resolved();
            return Ok(Some(self.derived(quads, self.tail.clone())));
        }
        let test = keep.test(span.len());
        let Some(kept) = served.admitted(column, |code| test.admits(code)).await? else {
            return Ok(None);
        };
        observe!(ServedKeepPass(span.len()));
        self.served_kept(&served, LiveRows::Kept(kept)).map(Some)
    }
}

impl Served<'_> {
    /// The view's live rows whose `column` code the keep admits, `column`
    /// being the one its run is sorted by ([`KeyRole::Sorted`]): the runs of
    /// the rows the view covers (`span`) that hold the kept codes, found by
    /// binary search through the index's probes
    /// ([`SortedColumn::runs`](crate::store::query::keep::SortedColumn::runs)),
    /// then the view's live rows inside them ([`Served::rows_in_runs`]).
    /// `None` declines to the pass: a set whose searches would not cost less
    /// than testing the view's rows ([`cheaper_than_pass`]), or a column
    /// without probes.
    async fn searched(
        &self,
        column: QuadColumn,
        keep: &Keep,
        span: &ServedSpan,
    ) -> Result<Option<LiveRows>> {
        if let Keep::Set(codes) = keep
            && !cheaper_than_pass(codes.len(), SEARCHED_CODE_ROWS, span.len())
        {
            return Ok(None);
        }
        let Some(index) = self.index_column(column) else {
            return Ok(None);
        };
        let Some(runs) = index.runs(span.extent(), keep).await? else {
            return Ok(None);
        };
        self.rows_in_runs(span, &runs).await.map(Some)
    }

    /// The view's live base rows whose subject is one of `codes` (ascending
    /// and unique), ascending, located in the base, which is sorted by
    /// subject: the base rows of each subject the view's pinned prefix
    /// leaves ([`subject_runs`](Self::subject_runs)), the live ones holding
    /// the codes the view pins past that prefix (a bound graph), read off
    /// the base at them. Every row returned holds the view's pinned codes;
    /// the index is not read. `None` declines to the pass: a base not sorted
    /// by subject, a column without probes, or, where the view pins a column
    /// past the prefix, runs whose rows would cost more to read than testing
    /// the view's `span_rows` ([`CHECKED_ROW_ROWS`] a row), since they hold
    /// the subjects' rows in every graph, not the view's alone.
    async fn located_subjects(
        &self,
        keys: ServedKeys,
        codes: &[TermCode],
        span_rows: usize,
    ) -> Result<Option<Vec<u64>>> {
        let Some(runs) = self.subject_runs(keys, codes).await? else {
            return Ok(None);
        };
        // The base rows the subjects' runs hold, tombstoned or not.
        let located: usize = runs.iter().map(|run| (run.end - run.start) as usize).sum();
        let (columns, pinned): (Vec<QuadColumn>, Vec<TermCode>) =
            [QuadColumn::P, QuadColumn::O, QuadColumn::G]
                .into_iter()
                .skip_while(|&column| keys.pinned(column).is_some())
                .filter_map(|column| keys.pinned(column).map(|code| (column, code)))
                .unzip();
        // A column pinned past the prefix is read at every row the runs
        // hold, whether the view holds it or not.
        if !columns.is_empty() && !cheaper_than_pass(located, CHECKED_ROW_ROWS, span_rows) {
            return Ok(None);
        }
        let deleted = self.deleted();
        let mut rows: Vec<u64> = runs
            .iter()
            .flat_map(Range::clone)
            .filter(|&row| is_live(deleted, row))
            .collect();
        if !columns.is_empty() && !rows.is_empty() {
            let Some(values) = self.base_codes_at(&columns, &rows).await? else {
                return Ok(None);
            };
            rows = rows
                .iter()
                .enumerate()
                .filter(|&(i, _)| pinned.iter().zip(&values).all(|(&code, at)| at[i] == code))
                .map(|(_, &row)| row)
                .collect();
        }
        observe!(ServedKeepLocated(located));
        Ok(Some(rows))
    }

    /// The base rows of each subject of `codes` (ascending and unique) in a
    /// base sorted by subject, narrowed by the codes the view pins behind the
    /// subject in base order (a prefix of the predicate, object and graph:
    /// the predicate of `?p??`), as one run per subject that holds rows,
    /// ascending: each code's run found by binary search through the base's
    /// probes, then each pinned column's inside the run before it. `None`
    /// declines: a base not sorted by subject, or a column without probes.
    async fn subject_runs(
        &self,
        keys: ServedKeys,
        codes: &[TermCode],
    ) -> Result<Option<Vec<Range<u64>>>> {
        if !self.base_sorted_by_subject() {
            return Ok(None);
        }
        let Some(subjects) = self.base_column(QuadColumn::S) else {
            return Ok(None);
        };
        let Some(behind) = [QuadColumn::P, QuadColumn::O, QuadColumn::G]
            .into_iter()
            .map_while(|column| keys.pinned(column).map(|code| (column, code)))
            .map(|(column, code)| Some((self.base_column(column)?, code)))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let mut runs = Vec::new();
        for &code in codes {
            let Some(mut run) = subjects.bounds(code).await? else {
                return Ok(None);
            };
            for (column, code) in &behind {
                if run.is_empty() {
                    break;
                }
                let Some(narrowed) = column.bounds_in(run.clone(), *code).await? else {
                    return Ok(None);
                };
                run = narrowed;
            }
            if !run.is_empty() {
                runs.push(run);
            }
        }
        Ok(Some(runs))
    }
}
