//! A served view's [`keep`](VortexRdfStore::keep): the rows it keeps, found
//! by the cheapest access path the view's sort keys and the keep's column
//! leave ([`ServedKeys`](crate::store::indexes::ServedKeys)), so the rows
//! tested are those that can pass rather than every row the view covers.
//! The kept view stays served, in the index's order, but for a subject set
//! located in the base (3).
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
//!    view's pinned prefix the same way (`query/keep/subjects.rs`). A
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

use std::sync::Arc;

use super::Served;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::{KeyRole, ServedSpan};
use crate::store::query::keep::Keep;
use crate::store::query::keep::cost::{LOCATED_CODE_ROWS, SEARCHED_CODE_ROWS, cheaper_than_pass};
use crate::store::schema::QuadColumn;

impl VortexRdfStore {
    /// [`keep`](Self::keep) of a served view: its rows whose `column` code
    /// the keep admits, by the first access path that answers (see the
    /// module docs): the pinned code, a search of the view's run, a location
    /// of the kept subjects in the base, else a pass testing every row the
    /// view covers. Each keeps the view served, its rows in the index's
    /// order on the plan, row ids unsorted, but the location, which keeps
    /// them as a view on the base, in base order. None kept is the empty
    /// view. `None` for a view no plan serves, or an in-memory one whose
    /// column no probe of its component reads: an in-memory pass reads the
    /// column through it.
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
            && let Some(rows) = self
                .quads
                .backend
                .located_subjects(&keys.pins(), codes.as_slice(), span.len())
                .await?
        {
            return Ok(Some(self.located_view(rows)));
        }
        let test = keep.test(span.len());
        let Some(kept) = served.admitted(column, |code| test.admits(code)).await? else {
            return Ok(None);
        };
        observe!(ServedKeepPass(span.len()));
        self.served_kept(&served, ServedSpan::Kept(Arc::new(kept)))
            .map(Some)
    }
}

impl Served<'_> {
    /// The view's rows whose `column` code the keep admits, `column`
    /// being the one its run is sorted by ([`KeyRole::Sorted`]): the runs of
    /// the rows the view covers (`span`) that hold the kept codes, found by
    /// binary search through the index's probes
    /// ([`SortedColumn::runs`](crate::store::query::keep::SortedColumn::runs)),
    /// then the view's rows inside them, no row id read
    /// ([`ServedSpan::in_runs`]).
    /// `None` declines to the pass: a set whose searches would not cost less
    /// than testing the view's rows ([`cheaper_than_pass`]), or a column
    /// without probes.
    async fn searched(
        &self,
        column: QuadColumn,
        keep: &Keep,
        span: &ServedSpan,
    ) -> Result<Option<ServedSpan>> {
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
        Ok(Some(span.in_runs(&runs)))
    }
}
