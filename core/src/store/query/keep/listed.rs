//! An unserved view's set or range keep on `p` or `o` that its own lookups
//! leave to a pass (in memory a binary search of a sorted run, on file point
//! reads at a small selection), listed from that slot's own index instead:
//! each kept code's run cut to the view's first to last row, or a range's one
//! slice where its codes cost more, the runs merged by row id
//! ([`view_listing`](VortexRdfStore::view_listing)) and intersected with the
//! view's rows, wherever the codes and the rows they list cost less than the
//! pass
//! ([`Question::ViewListing`](crate::store::query::planner::Question::ViewListing)).
//! A by-reference view's keep waits for the pattern's located run instead
//! (`query/keep/mod.rs`).

use vortex_buffer::Buffer;

use super::Keep;
use crate::error::Result;
use crate::store::VortexRdfStore;
use crate::store::schema::QuadColumn;
use crate::store::view::selection::RowSelection;

impl VortexRdfStore {
    /// `rows` (of a base of `base_len` rows) narrowed to those whose
    /// `column` holds a code `keep` admits, a set or range on `p` or `o`: the
    /// rows listed from that slot's own index within the first to the last
    /// of `rows` ([`view_listing`](Self::view_listing)), weighed against a
    /// pass over `rows`, intersected with them. `None` for the pass: any
    /// other keep, a by-reference view, or a listing that declines.
    pub(super) async fn listed_keep(
        &self,
        column: QuadColumn,
        keep: &Keep,
        rows: &RowSelection,
        base_len: usize,
    ) -> Result<Option<RowSelection>> {
        if !matches!(column, QuadColumn::P | QuadColumn::O) {
            return Ok(None);
        }
        if self.run_pattern().is_some() {
            return Ok(None);
        }
        let selected = rows.len(base_len);
        if selected == 0 {
            return Ok(Some(RowSelection::empty()));
        }
        // Every row lies in the span of a whole base: no run is cut to it.
        let span = match rows {
            RowSelection::All => None,
            rows => rows.as_rows(base_len).span(),
        };
        let pins = [None; 4];
        let Some(listing) = self.view_listing(column, keep, &pins, span, selected, false) else {
            return Ok(None);
        };
        // Boxed: its searches and reads would otherwise enlarge every keep's
        // future, one the planner passes up too.
        let Some(listed) = Box::pin(listing.rows()).await? else {
            return Ok(None);
        };
        Ok(Some(rows.clone().intersect_ids(Buffer::from(listed))))
    }
}
