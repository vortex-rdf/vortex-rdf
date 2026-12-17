//! A sorted code column searched by binary search, whichever backend holds
//! it ([`SortedColumn`]): the one search every keep that locates its rows
//! takes, over the base's columns or a serving index's, in memory or on
//! file.

use std::ops::Range;
#[cfg(feature = "file-io")]
use std::sync::Arc;

#[cfg(feature = "file-io")]
use vortex_rdf_encoded_search::ColumnChunks;
use vortex_rdf_encoded_search::SortedProbe;

use super::Keep;
use crate::error::Result;
#[cfg(feature = "file-io")]
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::schema::TermCode;

/// A code column, sorted over the rows a search of it reads, through its
/// cached probes: an in-memory array's, or a file column's chunk probes,
/// which fetch only the leaves a search crosses (and keep them on the file).
pub(in crate::store::query) enum SortedColumn<'a> {
    Memory(&'a SortedProbe<'a>),
    #[cfg(feature = "file-io")]
    File {
        chunks: Arc<ColumnChunks>,
        file: &'a NativeStoreFile,
    },
}

impl SortedColumn<'_> {
    /// The rows whose code is `code`, the whole column sorted: empty, at the
    /// insertion point, for a code it lacks. `None` declines: a chunk the
    /// search crosses has no probe.
    pub(in crate::store::query) async fn bounds(
        &self,
        code: TermCode,
    ) -> Result<Option<Range<u64>>> {
        match self {
            Self::Memory(probe) => Ok(Some(rows(probe.bounds(code)))),
            #[cfg(feature = "file-io")]
            Self::File { chunks, file } => Ok(chunks
                .bounds(code, &file.segment_source(), file.session())
                .await?),
        }
    }

    /// The rows of `within`, which the column sorts, whose code is `code`,
    /// as [`bounds`](Self::bounds) finds them in the whole column.
    pub(in crate::store::query) async fn bounds_in(
        &self,
        within: Range<u64>,
        code: TermCode,
    ) -> Result<Option<Range<u64>>> {
        match self {
            Self::Memory(probe) => {
                let within = within.start as usize..within.end as usize;
                Ok(Some(rows(probe.bounds_in(within, code))))
            }
            #[cfg(feature = "file-io")]
            Self::File { chunks, file } => Ok(chunks
                .bounds_in(within, code, &file.segment_source(), file.session())
                .await?),
        }
    }

    /// The rows of `window`, which the column sorts, whose code `keep`
    /// admits, as ascending disjoint runs: a range's from the lower bound of
    /// its first code to that of its end, a set's one search per code, each
    /// after the run of the code before it (none for a code `window` lacks),
    /// runs that abut joined, so a selection they narrow stays a range where
    /// it can. `None` declines as [`bounds_in`](Self::bounds_in) does.
    pub(in crate::store::query) async fn runs(
        &self,
        window: Range<u64>,
        keep: &Keep,
    ) -> Result<Option<Vec<Range<u64>>>> {
        let mut runs = Vec::new();
        match keep {
            Keep::Range(lo, hi) => {
                let Some(from) = self.bounds_in(window.clone(), *lo).await? else {
                    return Ok(None);
                };
                let Some(to) = self.bounds_in(from.start..window.end, *hi).await? else {
                    return Ok(None);
                };
                if from.start < to.start {
                    runs.push(from.start..to.start);
                }
            }
            Keep::Set(codes) => {
                let mut from = window.start;
                for &code in codes.as_slice() {
                    if from >= window.end {
                        break;
                    }
                    let Some(rows) = self.bounds_in(from..window.end, code).await? else {
                        return Ok(None);
                    };
                    from = rows.end;
                    match runs.last_mut() {
                        _ if rows.is_empty() => {}
                        Some(last) if last.end == rows.start => last.end = rows.end,
                        _ => runs.push(rows),
                    }
                }
            }
        }
        Ok(Some(runs))
    }
}

/// A probe's `(lo, hi)` bounds as a row range.
fn rows((lo, hi): (usize, usize)) -> Range<u64> {
    lo as u64..hi as u64
}
