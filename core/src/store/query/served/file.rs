//! A view a file plan serves: its [`Served`] ([`Served::file`]), beside its
//! span once its run is located, and its window
//! ([`served_window_file`](VortexRdfStore::served_window_file)) and
//! partitions
//! ([`served_partitions_file`](VortexRdfStore::served_partitions_file)),
//! which await the plan's reads.

use super::{Backend, Served};
use crate::error::Result;
use crate::store::indexes::{FileServePlan, ServedSpan};
use crate::store::{FileBase, QuadsSource, VortexRdfStore};

impl<'a> Served<'a> {
    /// [`of`](Self::of) a file view, beside its base and plan.
    pub(super) fn file(quads: &'a QuadsSource) -> Option<(Self, &'a FileBase, &'a FileServePlan)> {
        let base = quads.file()?;
        let plan = base.serve.as_ref()?;
        let backend = Backend::File { base, plan };
        Some((Served { quads, backend }, base, plan))
    }

    /// A file served view beside its span, its run located.
    async fn file_span(quads: &'a QuadsSource) -> Result<Option<(Self, ServedSpan)>> {
        let Some((served, _, plan)) = Self::file(quads) else {
            return Ok(None);
        };
        let span = plan.located_span().await?;
        Ok(Some((served, span)))
    }
}

impl VortexRdfStore {
    /// The window of a view a file plan serves, itself served: rows
    /// `offset..offset + limit` of the view in its index's order, an
    /// unlocated run's first rows read in pieces up to them and any other
    /// window cut from the run, located first
    /// ([`window_span`](FileServePlan::window_span)), built as
    /// [`served_window_of`](Self::served_window_of) builds it. `None` for a
    /// view no file plan serves.
    pub(in crate::store) async fn served_window_file(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<Self>> {
        let Some((served, _, plan)) = Served::file(&self.quads) else {
            return Ok(None);
        };
        let rows = plan.window_span(offset, limit).await?;
        self.served_window_of(&served, rows).map(Some)
    }

    /// A view a file plan serves cut into served windows, as
    /// [`served_partitions_of`](Self::served_partitions_of) cuts it, an
    /// unlocated run located first. `None` for a view no file plan serves,
    /// or with no row.
    pub(in crate::store) async fn served_partitions_file(
        &self,
        n: usize,
    ) -> Result<Option<Vec<Self>>> {
        let Some((served, span)) = Served::file_span(&self.quads).await? else {
            return Ok(None);
        };
        self.served_partitions_of(&served, &span, n)
    }
}
