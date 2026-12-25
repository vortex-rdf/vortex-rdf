//! Executing a view against a backend: a selection plus residual constraints
//! turned into the rows that match. In memory, `typed_eq` holds the typed
//! residual-equality paths (slice compares over canonical code columns,
//! encoded-search point reads otherwise, view compares for strings),
//! `residual` the residual compare that tries them before its mask scan,
//! `spread` the morsels a wide compare of either shares out over the cores,
//! and `gather` the gather of a selection's rows. On file, `file_exprs` builds
//! the pushed-down filters, `file_scans` drives row scans and maps a
//! [`RowSelection`] onto vortex's scan knobs, `file_filter` evaluates a
//! filter split by split and computes statistics-only pruning envelopes,
//! `file_zones` holds the zone steps of a filter of code equalities (the
//! zones a split takes unread, the zone-aligned ranges a count evaluates),
//! `file_keeps` passes keeps over a selection's splits, evaluating a
//! pending filter in each,
//! `subject_runs` locates runs of the sorted subject column, `read_plan`
//! chooses how an exact selection's rows are read, and `file_reads` reads
//! them by id through the file's cached chunk probes, and `column_reads` one
//! chunked column's codes at positions. A fold that may stop at its first
//! matches, on either side, cuts its rows into the growing pieces of
//! `pieces`. The point-read paths on both sides decline above a selection
//! width to the vectorized pipeline. The row-set algebra itself is in
//! [`selection`](super::view::selection). The in-memory keep pass cuts a
//! code column's selected rows into the pieces of `column_pieces`, and
//! `gather` reads an id list's codes a piece at a time through its
//! `listed_codes`.
//!
//! [`RowSelection`]: super::view::selection::RowSelection

pub(crate) mod column_pieces;
#[cfg(feature = "file-io")]
pub(crate) mod column_reads;
#[cfg(feature = "file-io")]
pub(crate) mod file_exprs;
#[cfg(feature = "file-io")]
pub(crate) mod file_filter;
#[cfg(feature = "file-io")]
pub(crate) mod file_keeps;
#[cfg(feature = "file-io")]
pub(crate) mod file_reads;
#[cfg(feature = "file-io")]
pub(crate) mod file_scans;
#[cfg(feature = "file-io")]
pub(crate) mod file_zones;
pub(crate) mod gather;
pub(crate) mod pieces;
#[cfg(feature = "file-io")]
pub(crate) mod read_plan;
pub(crate) mod residual;
pub(crate) mod spread;
#[cfg(feature = "file-io")]
pub(crate) mod subject_runs;
pub(crate) mod typed_eq;
