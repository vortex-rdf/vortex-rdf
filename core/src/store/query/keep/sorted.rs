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
use crate::observe::observe;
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
    /// admits, as ascending disjoint runs: a range's, and a set of
    /// consecutive codes' ([`Keep::as_searched`]), from the lower bound of
    /// its first code to that of its end; any other set's one search per
    /// code, and several ranges' two per range, each after the run before it
    /// (none for a code or a range `window` lacks), until the runs hold
    /// `reach` rows (`usize::MAX`: every code's and range's), so they are the
    /// first rows it admits, runs that abut joined, so a selection they
    /// narrow stays a range where it can. A window that is the whole column,
    /// sorted throughout, is searched by its encoding
    /// ([`bounds`](Self::bounds)), whatever its length; a narrower one by a
    /// bounded search, which reads the column at each of its steps
    /// ([`bounds_in`](Self::bounds_in)). `None` declines as either does.
    pub(in crate::store::query) async fn runs(
        &self,
        window: Range<u64>,
        keep: &Keep,
        reach: usize,
    ) -> Result<Option<Vec<Range<u64>>>> {
        let whole = window == (0..self.len());
        observe!(when whole, WholeColumnSearched);
        let mut runs = Vec::new();
        let (mut from, mut held) = (window.start, 0);
        match &*keep.as_searched() {
            Keep::Range(lo, hi) => {
                let Some(rows) = self.range(whole, window, *lo..*hi).await? else {
                    return Ok(None);
                };
                append(&mut runs, rows);
            }
            Keep::Ranges(ranges) => {
                for codes in ranges.iter() {
                    if from >= window.end || held >= reach {
                        break;
                    }
                    let Some(rows) = self.range(whole, from..window.end, codes).await? else {
                        return Ok(None);
                    };
                    from = rows.end;
                    held += (rows.end - rows.start) as usize;
                    append(&mut runs, rows);
                }
            }
            Keep::Set(codes) => {
                for &code in codes.as_slice() {
                    if from >= window.end || held >= reach {
                        break;
                    }
                    let Some(rows) = self.search(whole, from..window.end, code).await? else {
                        return Ok(None);
                    };
                    from = rows.end;
                    held += (rows.end - rows.start) as usize;
                    append(&mut runs, rows);
                }
            }
        }
        Ok(Some(runs))
    }

    /// The rows of `within` whose code is in `codes`, from the lower bound
    /// of its first code to that of its end: two searches
    /// ([`search`](Self::search)), the second over the rows from the first's.
    async fn range(
        &self,
        whole: bool,
        within: Range<u64>,
        codes: Range<TermCode>,
    ) -> Result<Option<Range<u64>>> {
        let Some(first) = self.search(whole, within.clone(), codes.start).await? else {
            return Ok(None);
        };
        let Some(end) = self
            .search(whole, first.start..within.end, codes.end)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(first.start..end.start))
    }

    /// The rows of `within` whose code is `code`, `within` part of a window
    /// of the column that `whole` says is all of it: found in the whole
    /// column by its encoding, then clipped to `within`, or by a bounded
    /// search of `within` alone.
    async fn search(
        &self,
        whole: bool,
        within: Range<u64>,
        code: TermCode,
    ) -> Result<Option<Range<u64>>> {
        if !whole {
            return self.bounds_in(within, code).await;
        }
        let clip = |row: u64| row.clamp(within.start, within.end);
        Ok(self
            .bounds(code)
            .await?
            .map(|rows| clip(rows.start)..clip(rows.end)))
    }

    /// How many rows the column holds.
    fn len(&self) -> u64 {
        match self {
            Self::Memory(probe) => probe.len() as u64,
            #[cfg(feature = "file-io")]
            Self::File { chunks, .. } => chunks.row_count(),
        }
    }
}

/// Adds `rows`, found past every run of `runs`, to them: joined to the last
/// one where they abut, and nothing for no row.
fn append(runs: &mut Vec<Range<u64>>, rows: Range<u64>) {
    match runs.last_mut() {
        _ if rows.is_empty() => {}
        Some(last) if last.end == rows.start => last.end = rows.end,
        _ => runs.push(rows),
    }
}

/// A probe's `(lo, hi)` bounds as a row range.
fn rows((lo, hi): (usize, usize)) -> Range<u64> {
    lo as u64..hi as u64
}
