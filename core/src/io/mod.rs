//! The native container codec: the `vortex-rdf.store.v2` grammar
//! (`container`), the write driver (`write`), the read side's scan drivers
//! and open errors (`read`), and, behind `file-io`, a store file's atomic
//! replacement at a path (`pending`) and its opening, mapped or read
//! (`file`). Its public items are the two file writers, behind `file-io`.
//! The zone maps a store writes and reads back live in `crate::zone_stats`.

pub(crate) mod container;
#[cfg(feature = "file-io")]
pub(crate) mod file;
#[cfg(feature = "file-io")]
pub(crate) mod pending;
pub(crate) mod read;
pub(crate) mod write;

#[cfg(feature = "file-io")]
pub use write::file::{quads_stream_to_vortex_file, quads_stream_to_vortex_writer};
