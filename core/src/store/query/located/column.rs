//! A column a located run searches and reads, on file or in memory
//! ([`Column`]): a file column's chunk probes, which fetch the leaves a read
//! reaches through the file's segments, or an in-memory column's resolved
//! probe, which reads its encoding in place. The run's planning and reads
//! ask the same questions of either.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::VortexSessionExecute as _;
use vortex_array::arrays::PrimitiveArray;
use vortex_buffer::Buffer;
#[cfg(feature = "file-io")]
use vortex_layout::segments::SegmentSource;
#[cfg(feature = "file-io")]
use vortex_rdf_encoded_search::ColumnChunks;
use vortex_rdf_encoded_search::OwnedSortedProbe;
#[cfg(feature = "file-io")]
use vortex_session::VortexSession;

use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
#[cfg(feature = "file-io")]
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::probes::probe_buffer;
#[cfg(feature = "file-io")]
use crate::store::scan::column_reads::{
    PastPointCap, Yields, leaves_holding, listed_in, read_codes, take_codes,
};
use crate::store::schema::TermCode;
use crate::store::view::selection::point_sized;

/// A table's `(s, p, o, g)` columns.
pub(super) type Columns = [Column; 4];

/// Estimated cost of reading one more quad-table leaf, in row-id searches.
#[cfg(feature = "file-io")]
const SEARCHES_PER_LEAF: usize = 16;

/// A code column of a table a located run reads, searched where the table
/// sorts it. It holds no store, so a run's stream reads it after the store
/// handle that found the run is gone. It is one pointer: a listing and the
/// rows it lists hold several columns and move with every future that reads
/// them, so a wider handle would cost each of those its copies.
#[derive(Clone)]
pub(super) struct Column(Arc<Probes>);

/// Where a [`Column`] reads.
enum Probes {
    /// A file column's chunk probes, with the segments and the session its
    /// reads fetch and decode leaves through.
    #[cfg(feature = "file-io")]
    File {
        chunks: Arc<ColumnChunks>,
        source: Arc<dyn SegmentSource>,
        session: VortexSession,
    },
    /// An in-memory column's probe, resolved once per base and shared.
    Memory(Arc<OwnedSortedProbe>),
}

#[cfg(test)]
impl Column {
    /// How many handles hold the column.
    pub(super) fn handles(&self) -> usize {
        Arc::strong_count(&self.0)
    }
}

impl Column {
    /// `file`'s column whose chunk probes are `chunks`.
    #[cfg(feature = "file-io")]
    pub(super) fn of_file(chunks: Arc<ColumnChunks>, file: &NativeStoreFile) -> Self {
        Column(Arc::new(Probes::File {
            chunks,
            source: file.segment_source(),
            session: file.session().clone(),
        }))
    }

    /// The in-memory column whose probe is `probe`.
    pub(super) fn in_memory(probe: Arc<OwnedSortedProbe>) -> Self {
        Column(Arc::new(Probes::Memory(probe)))
    }

    /// The runs of `rows`, which the column sorts, one a code there, found
    /// now in memory: each from its first row in `rows`, the code read
    /// there, to the end of that code's rows in `rows`, a search each.
    /// `None` on file, where each search may fetch leaves.
    pub(super) fn runs_now(&self, rows: Range<u64>) -> Option<Vec<Range<u64>>> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File { .. } => None,
            Probes::Memory(probe) => {
                let probe = probe.probe();
                let mut runs = Vec::new();
                let mut start = rows.start;
                while start < rows.end {
                    let code = probe.value_at(start as usize);
                    let end = (probe.upper_bound(code) as u64).min(rows.end);
                    runs.push(start..end);
                    start = end;
                }
                Some(runs)
            }
        }
    }

    /// The rows holding `code`, the whole column sorted: empty, at the
    /// insertion point, for a code it lacks. `None` declines: a file chunk
    /// the search crosses has no probe.
    pub(super) async fn bounds(&self, code: TermCode) -> Result<Option<Range<u64>>> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File {
                chunks,
                source,
                session,
            } => Ok(chunks.bounds(code, source, session).await?),
            Probes::Memory(probe) => Ok(Some(rows(probe.probe().bounds(code)))),
        }
    }

    /// The first row holding `code` or a later one, the whole column sorted:
    /// the column's length where every row holds an earlier one. `None`
    /// declines: a file chunk the search crosses has no probe.
    pub(super) async fn lower_bound(&self, code: TermCode) -> Result<Option<u64>> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File {
                chunks,
                source,
                session,
            } => Ok(chunks.lower_bound(code, source, session).await?),
            Probes::Memory(probe) => Ok(Some(probe.probe().lower_bound(code) as u64)),
        }
    }

    /// [`lower_bound`](Self::lower_bound) found now, its search reading
    /// nothing: in memory, or through a file's chunks already fetched.
    /// `None` where the search needs a chunk not fetched yet, else its
    /// answer.
    pub(super) fn lower_bound_now(&self, code: TermCode) -> Option<Option<u64>> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File { chunks, .. } => chunks.lower_bound_now(code),
            Probes::Memory(probe) => Some(Some(probe.probe().lower_bound(code) as u64)),
        }
    }

    /// The rows of `within`, which the column sorts, holding `code`, as
    /// [`bounds`](Self::bounds) finds them in the whole column.
    pub(super) async fn bounds_in(
        &self,
        within: Range<u64>,
        code: TermCode,
    ) -> Result<Option<Range<u64>>> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File {
                chunks,
                source,
                session,
            } => Ok(chunks.bounds_in(within, code, source, session).await?),
            Probes::Memory(probe) => {
                let within = within.start as usize..within.end as usize;
                Ok(Some(rows(probe.probe().bounds_in(within, code))))
            }
        }
    }

    /// The rows of `within`, which the column sorts, holding `first`, and
    /// those holding `last` from the first's start, as
    /// [`bounds_in`](Self::bounds_in) finds each: a keep's span
    /// (`located/keep/search.rs`). Searched here rather than through
    /// `bounds_in`, which locates every probe's run: a second caller would
    /// have that search called out of line on every probe.
    pub(super) async fn bounds_of(
        &self,
        within: Range<u64>,
        [first, last]: [TermCode; 2],
    ) -> Result<Option<[Range<u64>; 2]>> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File {
                chunks,
                source,
                session,
            } => {
                let Some(from) = chunks
                    .bounds_in(within.clone(), first, source, session)
                    .await?
                else {
                    return Ok(None);
                };
                let to = chunks
                    .bounds_in(from.start..within.end, last, source, session)
                    .await?;
                Ok(to.map(|to| [from, to]))
            }
            Probes::Memory(probe) => {
                let probe = probe.probe();
                let from = rows(probe.bounds_in(within.start as usize..within.end as usize, first));
                let to = rows(probe.bounds_in(from.start as usize..within.end as usize, last));
                Ok(Some([from, to]))
            }
        }
    }

    /// The row past those of `within`, which the column sorts, holding
    /// `code`: `within`'s end where no later code follows. Searched here for
    /// the reason [`bounds_of`](Self::bounds_of) is. `None` declines: a file
    /// chunk the search crosses has no probe.
    pub(super) async fn end_in(&self, within: Range<u64>, code: TermCode) -> Result<Option<u64>> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File {
                chunks,
                source,
                session,
            } => {
                let found = chunks.bounds_in(within, code, source, session).await?;
                Ok(found.map(|rows| rows.end))
            }
            Probes::Memory(probe) => {
                let within = within.start as usize..within.end as usize;
                Ok(Some(rows(probe.probe().bounds_in(within, code)).end))
            }
        }
    }

    /// The pacing of a loop of searches of the column on file, where none of
    /// them waits; `None` in memory, where no read yields to the runtime.
    #[cfg(feature = "file-io")]
    pub(super) fn yields(&self) -> Option<Yields> {
        matches!(&*self.0, Probes::File { .. }).then(Yields::new)
    }

    /// The codes at `rows`: on file a run of any length, read through the
    /// probes of the leaves it spans ([`read_codes`]); in memory a short run
    /// ([`point_sized`]) read through the column's probe, and any other
    /// sliced from the column and decoded, Vortex's own read, which costs
    /// about what the probe's does on a long block.
    pub(super) async fn read(&self, rows: Range<u64>) -> Result<Buffer<TermCode>> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File {
                chunks,
                source,
                session,
            } => read_codes(chunks, rows, source, session).await,
            Probes::Memory(probe) => {
                // A count's window, or a run past the end, reads nothing.
                if rows.is_empty() {
                    return Ok(Buffer::empty());
                }
                let (start, end) = (rows.start as usize, rows.end as usize);
                if point_sized(rows.end - rows.start) {
                    let mut codes = Vec::with_capacity(end - start);
                    probe.probe().extend_into(start, end - start, &mut codes);
                    return Ok(Buffer::from(codes));
                }
                observe!(LocatedVortexRead(rows.end - rows.start));
                let mut ctx = VORTEX_SESSION.create_execution_ctx();
                let slice = probe.array().slice(start..end)?;
                Ok(slice
                    .execute::<PrimitiveArray>(&mut ctx)?
                    .into_buffer::<TermCode>())
            }
        }
    }

    /// The codes at `rows` (ascending): on file leaf by leaf through the
    /// leaves' probes, or taken at once past the point-read cap
    /// ([`take_codes`]); in memory through the column's probe at any count,
    /// each chunk of the column unpacked once for the rows inside it, as an
    /// in-memory serve reads its kept rows.
    pub(super) async fn take(&self, rows: &[u64]) -> Result<Buffer<TermCode>> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File {
                chunks,
                source,
                session,
            } => take_codes(chunks, rows, PastPointCap::Taken, source, session).await,
            Probes::Memory(probe) => {
                let at: Vec<usize> = rows.iter().map(|&row| row as usize).collect();
                let mut codes = probe_buffer(at.len());
                probe.probe().read_at(&at, &mut codes);
                Ok(Buffer::from(codes))
            }
        }
    }

    /// The codes at `rows` (ascending) as [`take`](Self::take) reads them,
    /// but on file through the leaves' probes past the point-read cap too,
    /// each leaf's rows in one read ([`PastPointCap::InPoints`]): a stream's
    /// chunk, whose rows a take would read in one decode of every chunk of
    /// the column they touch.
    pub(super) async fn take_in_points(&self, rows: &[u64]) -> Result<Buffer<TermCode>> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File {
                chunks,
                source,
                session,
            } => take_codes(chunks, rows, PastPointCap::InPoints, source, session).await,
            Probes::Memory(_) => self.take(rows).await,
        }
    }

    /// How many of the values at `rows` equal `code`, counted on the
    /// encoding where it allows ([`ColumnChunks::count_eq`],
    /// [`SortedProbe::count_eq`]).
    ///
    /// [`SortedProbe::count_eq`]: vortex_rdf_encoded_search::SortedProbe::count_eq
    pub(super) async fn count_eq(&self, rows: Range<u64>, code: TermCode) -> Result<u64> {
        match &*self.0 {
            #[cfg(feature = "file-io")]
            Probes::File {
                chunks,
                source,
                session,
            } => Ok(chunks.count_eq(rows, code, source, session).await?),
            Probes::Memory(probe) => {
                let (start, len) = (rows.start as usize, (rows.end - rows.start) as usize);
                Ok(probe.probe().count_eq(start, len, code) as u64)
            }
        }
    }

    /// Of `rows` (ascending, not empty), those that the column's values at
    /// `run` (ascending) list too, where searching for them costs less than
    /// reading `checked`, the column they would be checked on, at the rows:
    /// on file, a search a row against a fetch and a probe for each leaf of
    /// `checked` the rows reach ([`leaves_holding`], [`SEARCHES_PER_LEAF`]),
    /// so rows spread one or two to a leaf (a large file) are searched for
    /// leaf by leaf ([`listed_in`]) and rows bunched in few leaves read.
    /// `None` declines: reading costs less, a leaf declines its probe, or
    /// the columns are in memory, where a read at the rows reaches no leaf.
    pub(super) async fn listed_in(
        &self,
        rows: &[u64],
        run: Range<u64>,
        checked: &Column,
    ) -> Result<Option<Vec<u64>>> {
        match (&*self.0, &*checked.0) {
            #[cfg(feature = "file-io")]
            (
                Probes::File {
                    chunks,
                    source,
                    session,
                },
                Probes::File { chunks: read, .. },
            ) if rows.len() < SEARCHES_PER_LEAF * leaves_holding(read, rows) => {
                listed_in(rows, chunks, run, source, session).await
            }
            // The rows are read: in memory a read at them reaches no leaf.
            _ => {
                let _ = (rows, run);
                Ok(None)
            }
        }
    }
}

/// A probe's `(lo, hi)` bounds as a row range.
fn rows((lo, hi): (usize, usize)) -> Range<u64> {
    lo as u64..hi as u64
}
