//! Partitions: a view cut into views over disjoint, contiguous pieces of
//! its rows that read, in turn, the view, for a consumer that reads them in
//! parallel. A served view is cut in its index's order ([`served`](super::served));
//! any other in base row order.

use std::num::NonZeroUsize;

use crate::error::Result;
use crate::store::VortexRdfStore;
use crate::store::view::selection::ViewSelection;

impl VortexRdfStore {
    /// This view cut into at most `n` views over disjoint, contiguous pieces
    /// of its rows, in the view's order, so reading the partitions in turn
    /// reads the view. A view a by-copy index serves (a match, or a window,
    /// keep or chained match of one, but a set of subjects a keep locates in
    /// the base) is cut in its index's order into served windows of about
    /// equally many rows, as [`window`](Self::window) cuts one (on file an
    /// unlocated run is read once by row index first): every partition keeps
    /// the view's [`sort_order`](crate::store::ViewStatistics::sort_order).
    /// Any other view is cut in base row order: each keeps the view's
    /// pushed-down filter and applies it to its own rows, its pieces about
    /// equal before filtering, not after, and over a sorted base every
    /// partition keeps the `Spog` sort order. Keeps waiting on the view
    /// ([`keep`](Self::keep)) run over every row before it is cut, once for
    /// the view and its clones. For `n` = 1 the one partition is the view
    /// itself, its serve plan, pending selection and waiting keeps included;
    /// a view selecting no base row is its own one partition.
    pub async fn partitions(&self, n: NonZeroUsize) -> Result<Vec<Self>> {
        if n == NonZeroUsize::MIN {
            return Ok(vec![self.clone()]);
        }
        if self.has_pending_keeps() {
            return Box::pin(self.resolved().await?.partitions(n)).await;
        }
        let n = n.get();
        if let Some(parts) = self.served_partitions_in_memory(n)? {
            return Ok(parts);
        }
        #[cfg(feature = "file-io")]
        if let Some(parts) = self.served_partitions_file(n).await? {
            return Ok(parts);
        }
        let pieces = self
            .quads
            .materialized_selection()
            .await?
            .split(n, self.quads.base_len());
        if pieces.is_empty() {
            return Ok(vec![self.clone()]);
        }
        Ok(pieces
            .into_iter()
            .map(|piece| self.derived(self.quads.with_selection(ViewSelection::Exact(piece))))
            .collect())
    }
}
