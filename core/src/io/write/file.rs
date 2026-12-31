//! The file writers, behind the `file-io` feature: quads through the
//! out-of-core global sort, into a writer ([`quads_stream_to_vortex_writer`])
//! or into a file at a path ([`quads_stream_to_vortex_file`], through
//! [`write_sorted_store`]).

use futures::Stream;
use vortex_io::VortexWrite;

use super::built_stream_to_vortex_writer;
use crate::debug;
use crate::error::Result;
use crate::io::pending::PendingStore;
use crate::store::builders::{BuildSizes, sorted_stream::build_chunk_stream};
use crate::store::{Indexes, LayoutStrategy, RawQuad};

/// Sort and deduplicate `quads`, and write them to `writer` as a native store
/// file with the given `layout` and `indexes`.
///
/// To write to a path, prefer [`quads_stream_to_vortex_file`], which replaces
/// the file only once the store is complete.
///
/// All input is read before anything is written: the quads are sorted in runs
/// spilled to disk, then merged into chunks that are written as they are
/// produced. The runs go in a temporary directory under
/// `VORTEX_RDF_SPILL_DIR` (default: the OS temp dir), removed when the write
/// ends.
///
/// `VORTEX_RDF_BUILD_MEMORY` sets the build's memory budget (default: 1 GiB).
/// An invalid or too small value is an
/// [`InvalidInput`](crate::error::VortexRdfError::InvalidInput) error.
///
/// Terms are compared by their spelling, so the quads must be in canonical
/// form (see [`RawQuad`]).
pub async fn quads_stream_to_vortex_writer<S, W>(
    quads: S,
    writer: W,
    layout: LayoutStrategy,
    indexes: Indexes,
) -> Result<()>
where
    S: Stream<Item = Result<RawQuad>> + Unpin + Send + 'static,
    W: VortexWrite + Unpin + Send,
{
    let start = debug::timer();

    let built = build_chunk_stream(
        Box::new(quads),
        layout,
        indexes,
        BuildSizes::from_env()?,
        None,
    )
    .await?;
    built_stream_to_vortex_writer(built, writer).await?;

    log::debug!(
        "[write::quads_stream_to_vortex_writer] Streaming write took {:?}",
        debug::elapsed(start)
    );
    Ok(())
}

/// Sort and deduplicate `quads`, and write them to a native store file at
/// `path`. The same build as [`quads_stream_to_vortex_writer`], with the same
/// memory budget.
///
/// The store is written to a temporary file beside `path` and renamed into
/// place once complete. If the write fails, or this future is dropped before it
/// completes, an existing file is left untouched and a new one is not created.
pub async fn quads_stream_to_vortex_file<S>(
    quads: S,
    path: &std::path::Path,
    layout: LayoutStrategy,
    indexes: Indexes,
) -> Result<()>
where
    S: Stream<Item = Result<RawQuad>> + Unpin + Send + 'static,
{
    let start = debug::timer();

    // The path is checked and the temp file created before any input is read.
    // The build spills beside the temp file, and an input that fails leaves
    // nothing behind: the run directory and the empty temp file go too.
    let pending = PendingStore::create(path).await?;
    write_sorted_store(pending, Box::new(quads), layout, indexes).await?;

    log::debug!(
        "[write::quads_stream_to_vortex_file] Streaming write took {:?}",
        debug::elapsed(start)
    );
    Ok(())
}

/// Build `quads` through the out-of-core global sort and write the store
/// into `pending`, renamed into place once complete: the one path of a sorted
/// build into a file, which [`quads_stream_to_vortex_file`] takes. The sort
/// spills its runs at the pending store's
/// [`spill_site`](PendingStore::spill_site), beside the file it replaces
/// (`VORTEX_RDF_SPILL_DIR` outranks that). The caller creates `pending` before
/// it reads any input, so a path that cannot take a store is refused first.
pub(crate) async fn write_sorted_store(
    pending: PendingStore,
    quads: Box<dyn Stream<Item = Result<RawQuad>> + Unpin + Send + 'static>,
    layout: LayoutStrategy,
    indexes: Indexes,
) -> Result<()> {
    let built = build_chunk_stream(
        quads,
        layout,
        indexes,
        BuildSizes::from_env()?,
        pending.spill_site(),
    )
    .await?;
    pending
        .write(|writer| built_stream_to_vortex_writer(built, writer))
        .await
}
