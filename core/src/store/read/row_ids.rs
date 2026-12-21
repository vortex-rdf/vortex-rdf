//! Functionalities to query the base .vortex file for quads with their associated
//! row id.  
//! The returned row ids are the exact row ids as they appear in the .vortex file even 
//! if the callee is a view built on top of the .vortex file. 
use oxrdf::{GraphName, NamedNode, NamedOrBlankNode, Quad, Term};
use vortex_buffer::Buffer;

use crate::error::Result;
use crate::store::VortexRdfStore;
use crate::store::schema::RowId;

impl VortexRdfStore {
    /// The base row id of every row this view covers, in the order that they
    /// are yielded: `row_ids()[i]` is the base row of `quads_vec()[i]`.
    /// A served view's ids come in its index's order, any other view's
    /// ascending.
    /// A base row id never changes for as long as the store lives: it is the
    /// row's position in the file the store was built into.
    /// 
    /// No term is decoded. A view an index serves reads its rows' ids off
    /// the index (its `rid` column, on file, when the view holds none
    /// itself).
    pub async fn row_ids(&self) -> Result<Vec<RowId>> {
        // Needs to resolve the pending pushed-down filters first 
        // before returning the row_ids of the quads in the current view.   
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

    /// Every quad matching the pattern with its base row id. 
    /// A quad's id is its row's position in the file the store was built into,
    /// so a caller keeping row-level state outside the store (a deletion
    /// vector, say) can tell which matched quads that state covers.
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

    /// Every quad this view covers paired with its base row id (i.e., a quad's
    /// row position in the .vortex file), in [`quads_vec`](Self::quads_vec)'
    /// order: [`row_ids`](Self::row_ids) zipped with `quads_vec`, which yield
    /// their rows in the same order. 
    /// A view with waiting keeps runs them once, before both reads.
    pub async fn quads_with_row_ids(&self) -> Result<Vec<(RowId, Quad)>> {
        if self.has_pending_keeps() {
            return Box::pin(self.resolved().await?.quads_with_row_ids()).await;
        }
        let (ids, quads) = futures::try_join!(self.row_ids(), self.quads_vec())?;
        debug_assert_eq!(ids.len(), quads.len(), "one row id a quad");
        Ok(ids.into_iter().zip(quads).collect())
    }

    /// The base row ids of a served view's quads according to its index's order, as its
    /// reads take them (`read/served.rs`). 
    /// 
    /// Example: a served view over index:posg might yield [42, 7, 1003]. Each
    /// value is the quad's base row. The list is just not ascending, because it
    /// follows (p, o, s, g) order. That order matches quads_vec(), so
    /// row_ids()[i] still names the base row of quads_vec()[i]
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
