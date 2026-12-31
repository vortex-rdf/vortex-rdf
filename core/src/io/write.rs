//! The write side of the native store container: the driver that writes a
//! [`BuiltStream`] (a builder's, or a store's parts) through
//! [`write_store`](crate::io::container::write_store), carrying the quad
//! table's sortedness provenance (`quads_sorted`) onto the root metadata a
//! reader trusts; and, behind `file-io` ([`file`](mod@file)), the
//! `quads_stream_to_*` entry points and
//! [`write_sorted_store`](file::write_sorted_store), the sorted build into a
//! file, through [`PendingStore`](crate::io::pending::PendingStore), the one
//! way a store reaches a path on disk.

use crate::error::{Result, VortexRdfError, write_error};

use crate::io::container::gate::{ROOT_CHUNKS_AHEAD, gate};
use crate::io::container::{self, child_strategy};
use crate::store::builders::BuiltStream;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_io::VortexWrite;

#[cfg(feature = "file-io")]
pub(super) mod file;

/// Drive a built chunk stream into `writer`: the primary chunks as the
/// transparent root child, each component, the dictionary and its windows'
/// bounds as auxiliary children. Every store write ends here (`to_bytes` with a store's parts as
/// one chunk, the two file writers with a builder's stream).
/// The memory bound is `RdfStoreWriteStrategy::write_stream`'s. A build's
/// stream carries its write concurrency: every column pipeline compresses
/// that many chunks at once, and the root chunks wait at a
/// [`gate`] of [`ROOT_CHUNKS_AHEAD`] for the quad table to take them; a
/// store's parts carry none, and write as Vortex does by default.
pub(crate) async fn built_stream_to_vortex_writer<W>(
    built: BuiltStream,
    mut writer: W,
) -> Result<()>
where
    W: VortexWrite + Unpin + Send,
{
    // Declared first, so dropped after all that reads the runs, however the
    // write ends.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    let _runs = built.runs;
    let concurrency = built.write_concurrency;
    let mut components = (built.components.into_iter())
        .map(|child| child.into_write(concurrency))
        .collect::<Result<Vec<_>>>()?;
    if let Some(dict) = &built.dict {
        components.push(dict.to_write()?);
        components.push(dict.to_bounds_write()?);
    }
    if let Some(counts) = &built.predicate_counts {
        components.push(counts.to_write(concurrency)?);
    }

    let quad_strategy = child_strategy(&built.dtype, concurrency);
    let (chunks, quad_strategy) = match concurrency {
        Some(_) => {
            let (chunks, releases) = gate(built.chunks, ROOT_CHUNKS_AHEAD);
            (chunks, releases.releasing(quad_strategy))
        }
        None => (built.chunks, quad_strategy),
    };
    container::write_store(
        &crate::session::VORTEX_SESSION,
        &mut writer,
        ArrayStreamAdapter::new(built.dtype, chunks),
        quad_strategy,
        built.quads_sorted,
        components,
    )
    .await
    .map_err(write_error)?;

    // A shutdown failure is writer I/O, not an encoding problem.
    writer.shutdown().await.map_err(VortexRdfError::Io)
}
