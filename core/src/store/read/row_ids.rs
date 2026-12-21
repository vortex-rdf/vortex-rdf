//! A view's base row ids, in the order its reads yield its rows: what a
//! caller that keeps row-level state outside the store (a table format's
//! deletion vectors, say) needs to tie each quad it reads back to its base
//! row. The store itself keeps no such state and never renumbers a row.

use oxrdf::{GraphName, NamedNode, NamedOrBlankNode, Quad, Term};
use vortex_buffer::Buffer;

use crate::error::Result;
use crate::store::VortexRdfStore;
use crate::store::schema::RowId;

impl VortexRdfStore {
    /// The base row id of every row this view covers, in the order
    /// [`quads`](Self::quads), [`quads_vec`](Self::quads_vec),
    /// [`shared_quads_vec`](Self::shared_quads_vec) and
    /// [`row_chunks`](Self::row_chunks) yield its rows: `row_ids()[i]` is
    /// the base row of `quads_vec()[i]`. A served view's ids come in its
    /// index's order, any other view's ascending. A whole store's are
    /// `0..size`, and a base row id never changes for as long as the store
    /// lives: it is the row's position in the file the store was built into.
    ///
    /// No term is decoded. A view an index serves reads its rows' ids off
    /// the index (its `rid` column, on file, when the view holds none
    /// itself); a view with a pending file filter evaluates it, as a read
    /// would; waiting keeps run first.
    pub async fn row_ids(&self) -> Result<Vec<RowId>> {
        if self.has_pending_keeps() {
            return Box::pin(self.resolved().await?.row_ids()).await;
        }
        if let Some(ids) = self.served_row_ids().await? {
            return Ok(ids.to_vec());
        }
        // Any other view reads its rows in base order: its exact selection,
        // under a file filter the rows of it that pass.
        let selection = self.quads.materialized_selection().await?;
        let rows = self.base_window(&selection, 0, usize::MAX).await?;
        Ok(rows.filter_rows(self.quads.base_len(), |_| true))
    }

    /// Every quad matching the pattern (`None` = free) with its base row
    /// id: [`match_pattern`](Self::match_pattern) followed by
    /// [`quads_with_row_ids`](Self::quads_with_row_ids). A quad's id is its
    /// row's position in the file the store was built into, so a caller
    /// keeping row-level state outside the store (a deletion vector, say)
    /// can tell which matched quads that state covers.
    pub async fn match_pattern_with_row_ids(
        &self,
        subject: Option<&NamedOrBlankNode>,
        predicate: Option<&NamedNode>,
        object: Option<&Term>,
        graph: Option<&GraphName>,
    ) -> Result<Vec<(RowId, Quad)>> {
        self.match_pattern(subject, predicate, object, graph)
            .await?
            .quads_with_row_ids()
            .await
    }

    /// Every quad this view covers paired with its base row id, in
    /// [`quads_vec`](Self::quads_vec)' order: [`row_ids`](Self::row_ids)
    /// zipped with `quads_vec`, which yield their rows in the same order. A
    /// view with waiting keeps runs them once, before both reads.
    pub async fn quads_with_row_ids(&self) -> Result<Vec<(RowId, Quad)>> {
        if self.has_pending_keeps() {
            return Box::pin(self.resolved().await?.quads_with_row_ids()).await;
        }
        let (ids, quads) = futures::try_join!(self.row_ids(), self.quads_vec())?;
        debug_assert_eq!(ids.len(), quads.len(), "one row id a quad");
        Ok(ids.into_iter().zip(quads).collect())
    }

    /// The base row ids of a served view's rows in its index's order, as its
    /// reads take them (`read/served.rs`): in memory the ids a narrowing of
    /// the view holds, else the plan's; on file the plan's rows beside their
    /// ids. `None` for a view no plan serves.
    async fn served_row_ids(&self) -> Result<Option<Buffer<RowId>>> {
        if let Some(memory) = self.quads.in_memory()
            && let Some(plan) = &memory.serve
        {
            let ids = match self.quads.selection.index_order_ids()? {
                Some(ids) => ids,
                None => plan.span_rids()?,
            };
            return Ok(Some(ids));
        }
        #[cfg(feature = "file-io")]
        if let Some(base) = self.quads.file()
            && let Some(plan) = &base.serve
        {
            return Ok(Some(plan.served_rows(&base.file).await?.rids));
        }
        Ok(None)
    }
}
