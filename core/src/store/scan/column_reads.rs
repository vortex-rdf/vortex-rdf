//! One chunked column's codes at positions, read through its leaves' probes
//! ([`ColumnChunks`]) wherever they answer: a range of positions, whole
//! ([`read_codes`]) or a piece at a time ([`read_code_pieces`]), ascending
//! positions ([`take_codes`]), the leaves those span ([`leaves_holding`]),
//! and which of a set of ids a sorted run of the column lists
//! ([`listed_in`]); and the pacing of a read made of many, over a stream of
//! chunks ([`paced`]), a loop of searches or the pieces of a keep's pass
//! ([`Yields`]). They know nothing of patterns: a located run reads its
//! tables' columns through them, and a served view its index's. A mapped
//! file's segments never keep a read waiting, so the read of a long run
//! yields to the runtime every [`YIELD_ROWS`] rows it decodes.

use std::ops::Range;
use std::sync::Arc;

use futures::stream::BoxStream;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::{ArrayRef, VortexSessionExecute as _};
use vortex_buffer::Buffer;
use vortex_layout::segments::SegmentSource;
use vortex_rdf_encoded_search::ColumnChunks;
use vortex_session::VortexSession;

use crate::CodeChunkStream;
use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::probes::probe_buffer;
use crate::store::schema::TermCode;
use crate::store::view::selection::point_sized;

/// The segments a file's reads fetch.
type Source = Arc<dyn SegmentSource>;

/// Of `rows` (ascending, not empty), those that `rid`'s values at `run`
/// (ascending) list too: the run walked one leaf at a time, each leaf's
/// probe found once for all the rows that fall in it, and the leaves holding
/// no row skipped by a search for the next row's bound: the rows of a short
/// run sit far apart in a long one, and walking to them read every leaf
/// between. `None` when a leaf declines its probe.
pub(crate) async fn listed_in(
    rows: &[u64],
    rid: &ColumnChunks,
    run: Range<u64>,
    source: &Source,
    session: &VortexSession,
) -> Result<Option<Vec<u64>>> {
    let mut kept = Vec::with_capacity(rows.len());
    let mut pending = rows;
    let Some(mut from) = seek(rid, run.clone(), rows[0], source, session).await? else {
        return Ok(None);
    };
    while from < run.end && !pending.is_empty() {
        let to = rid.leaf_end(from).min(run.end);
        let Some(leaf) = rid.leaf_rows(from..to, source, session).await? else {
            return Ok(None);
        };
        while let Some((&row, rest)) = pending.split_first() {
            let hit = leaf.bounds(row);
            if hit.start == to {
                break;
            }
            if !hit.is_empty() {
                kept.push(row);
            }
            pending = rest;
        }
        let Some(&next) = pending.first() else {
            break;
        };
        let Some(at) = seek(rid, to..run.end, next, source, session).await? else {
            return Ok(None);
        };
        from = at;
    }
    Ok(Some(kept))
}

/// Rows of one column a run's read decodes between its yields to the
/// runtime, at most, or the rows one leaf's take decodes when more, and the
/// rows a [`paced`] stream hands on between its own: a read of a mapped
/// file's segments never waits, so without them a long run's read would hold
/// its worker throughout and a cancel raced with it (the bindings'
/// `blocking::pull`) could land only once it ended. A yield costs well under
/// a microsecond; decoding this many rows, tens of microseconds.
const YIELD_ROWS: u64 = 65_536;

/// The rows a located read decodes before it yields: [`YIELD_ROWS`], or what
/// a test forced on this thread.
pub(crate) fn yield_rows() -> u64 {
    #[cfg(test)]
    if let Some(rows) = crate::store::test_hooks::forced_yield_rows() {
        return rows;
    }
    YIELD_ROWS
}

/// The rows a located read decoded since it last yielded to the runtime, or
/// what another read of a file did, counted as the rows it costs as much as.
pub(crate) struct Yields {
    every: u64,
    decoded: u64,
}

impl Yields {
    pub(crate) fn new() -> Self {
        Self {
            every: yield_rows(),
            decoded: 0,
        }
    }

    /// Counts `rows` more rows decoded.
    pub(crate) fn count(&mut self, rows: u64) {
        self.decoded = self.decoded.saturating_add(rows);
    }

    /// Before more rows are decoded: one yield to the runtime once the
    /// rows decoded since the last reach [`YIELD_ROWS`], none at the end of
    /// a read, which returns to its caller instead.
    pub(crate) async fn pace(&mut self) {
        if self.decoded >= self.every {
            self.decoded = 0;
            tokio::task::yield_now().await;
        }
    }
}

/// `chunks`, which read a file on the task that polls them, each of the rows
/// `rows_of` counts in it, for a reader that may take them all: a chunk is
/// handed on after one yield to the runtime where the rows handed on since
/// the last reach [`YIELD_ROWS`], so none follows the last chunk. The read of
/// each chunk counts its own rows from none, if any, so without this a pass
/// over chunks of a block or less may never yield.
pub(crate) fn paced<T: Send + 'static>(
    chunks: BoxStream<'static, Result<T>>,
    rows_of: impl Fn(&T) -> usize + Send + 'static,
) -> BoxStream<'static, Result<T>> {
    stream::try_unfold(
        (chunks, Yields::new(), rows_of),
        |(mut chunks, mut yields, rows_of)| async move {
            let Some(chunk) = chunks.try_next().await? else {
                return Ok(None);
            };
            yields.pace().await;
            yields.count(rows_of(&chunk) as u64);
            Ok(Some((chunk, (chunks, yields, rows_of))))
        },
    )
    .boxed()
}

/// [`paced`] over chunks of code columns, a buffer a column.
pub(crate) fn paced_codes(chunks: CodeChunkStream) -> CodeChunkStream {
    paced(chunks, |columns| columns.first().map_or(0, Buffer::len))
}

/// The codes of `column` at `rows`, a run of any length: each leaf it spans
/// read in place through that leaf's probe, found once, at most
/// [`YIELD_ROWS`] rows between yields, appended to one list as the probes
/// read them ([`LeafRows::extend_into`]), the list never allocated zeroed;
/// the rows of a leaf whose encoding declines its probe sliced out of it and
/// decoded ([`ColumnChunks::leaf_slice`]). A take of a run's positions costs
/// more at every length: Vortex's decodes each chunk it touches into
/// scratch, then gathers from there.
///
/// [`LeafRows::extend_into`]: vortex_rdf_encoded_search::LeafRows::extend_into
pub(crate) async fn read_codes(
    column: &ColumnChunks,
    rows: Range<u64>,
    source: &Source,
    session: &VortexSession,
) -> Result<Buffer<TermCode>> {
    // A count's window, or a run past the end, reads nothing.
    let mut codes = Vec::with_capacity((rows.end - rows.start) as usize);
    let mut yields = Yields::new();
    let mut from = rows.start;
    while from < rows.end {
        let leaf_end = column.leaf_end(from).min(rows.end);
        match column.leaf_rows(from..leaf_end, source, session).await? {
            Some(leaf) => {
                while from < leaf_end {
                    yields.pace().await;
                    let to = leaf_end.min(from + yields.every);
                    leaf.extend_into(from, (to - from) as usize, &mut codes);
                    yields.count(to - from);
                    from = to;
                }
            }
            None => {
                yields.pace().await;
                observe!(LocatedVortexRead(leaf_end - from));
                let slice = column.leaf_slice(from..leaf_end, source, session).await?;
                codes.extend_from_slice(&decoded_codes(slice)?);
                yields.count(leaf_end - from);
                from = leaf_end;
            }
        }
    }
    debug_assert_eq!(codes.len() as u64, rows.end - rows.start, "a code a row");
    Ok(Buffer::from(codes))
}

/// Rows of the codes [`read_code_pieces`] hands on at a time, at most: few
/// enough that the buffer the pieces share stays in cache.
const CODE_PIECE_ROWS: u64 = 8192;

/// The codes of `column` at `rows`, a run of any length, handed to `piece`
/// in order, each piece beside its first row: read as [`read_codes`] reads
/// them, yields included, but at most [`CODE_PIECE_ROWS`] at a time into one
/// small buffer the pieces share, and the rows of a leaf whose encoding
/// declines its probe handed on at once, as they are decoded. For a reader
/// that keeps a part of a long run's codes, or none: the whole run's buffer
/// would be allocated and filled only to be dropped.
pub(crate) async fn read_code_pieces(
    column: &ColumnChunks,
    rows: Range<u64>,
    source: &Source,
    session: &VortexSession,
    mut piece: impl FnMut(u64, &[TermCode]),
) -> Result<()> {
    let mut codes = Vec::new();
    let mut yields = Yields::new();
    let mut from = rows.start;
    while from < rows.end {
        let leaf_end = column.leaf_end(from).min(rows.end);
        match column.leaf_rows(from..leaf_end, source, session).await? {
            Some(leaf) => {
                while from < leaf_end {
                    yields.pace().await;
                    let to = leaf_end.min(from + CODE_PIECE_ROWS.min(yields.every));
                    codes.clear();
                    leaf.extend_into(from, (to - from) as usize, &mut codes);
                    piece(from, &codes);
                    yields.count(to - from);
                    from = to;
                }
            }
            None => {
                yields.pace().await;
                observe!(LocatedVortexRead(leaf_end - from));
                let slice = column.leaf_slice(from..leaf_end, source, session).await?;
                piece(from, &decoded_codes(slice)?);
                yields.count(leaf_end - from);
                from = leaf_end;
            }
        }
    }
    Ok(())
}

/// How [`take_codes`] reads more rows than one point read takes
/// ([`point_sized`]).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PastPointCap {
    /// Taken from their leaves at once, a take's fixed cost then being the
    /// smaller.
    Taken,
    /// Through the leaves' probes still, each leaf's rows in one read, so
    /// that no read pays a take's fixed cost, a decode of every chunk its
    /// rows touch: a stream's chunk (`LocatedRun::columns_of`).
    InPoints,
}

/// The codes of `column` at `rows` (ascending): read leaf by leaf through
/// the leaves' probes for up to [`LOCATED_POINT_READ_MAX_ROWS`] rows, each leaf
/// found once for the rows inside it and read into their span of one buffer
/// ([`probe_buffer`]), a leaf whose encoding declines its probe taken
/// instead; more rows as `past_cap` says.
///
/// [`LOCATED_POINT_READ_MAX_ROWS`]: crate::store::view::selection::LOCATED_POINT_READ_MAX_ROWS
pub(crate) async fn take_codes(
    column: &ColumnChunks,
    rows: &[u64],
    past_cap: PastPointCap,
    source: &Source,
    session: &VortexSession,
) -> Result<Buffer<TermCode>> {
    if past_cap == PastPointCap::Taken && !point_sized(rows.len() as u64) {
        observe!(LocatedIdsTaken(rows.len() as u64));
        return taken_codes(column, rows, source, session).await;
    }
    let mut codes = probe_buffer(rows.len());
    let mut from = 0;
    while let Some(&first) = rows.get(from) {
        let to = from + rows[from..].partition_point(|&row| row < column.leaf_end(first));
        let leaf_rows = &rows[from..to];
        match column
            .leaf_rows(first..rows[to - 1] + 1, source, session)
            .await?
        {
            Some(leaf) => leaf.values_at(leaf_rows, &mut codes[from..to]),
            None => {
                let taken = taken_codes(column, leaf_rows, source, session).await?;
                codes[from..to].copy_from_slice(&taken);
            }
        }
        from = to;
    }
    Ok(Buffer::from(codes))
}

/// The codes of `column` at `rows` (ascending), by one take of the leaves
/// holding them, whatever their encoding.
async fn taken_codes(
    column: &ColumnChunks,
    rows: &[u64],
    source: &Source,
    session: &VortexSession,
) -> Result<Buffer<TermCode>> {
    decoded_codes(column.take(rows, source, session).await?)
}

/// The codes `values` holds in any encoding, a take's or a slice's.
fn decoded_codes(values: ArrayRef) -> Result<Buffer<TermCode>> {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let prim = values.execute::<PrimitiveArray>(&mut ctx)?;
    Ok(prim.into_buffer::<TermCode>())
}

/// The first row of `run`, a window of `column`'s ascending values, whose
/// value is not below `value` (`run.end` when none is); `None` when a chunk
/// declines its probe.
async fn seek(
    column: &ColumnChunks,
    run: Range<u64>,
    value: u64,
    source: &Source,
    session: &VortexSession,
) -> Result<Option<u64>> {
    Ok(column
        .bounds_in(run, value, source, session)
        .await?
        .map(|hit| hit.start))
}

/// How many of `column`'s leaves hold `rows` (ascending), from the layout.
pub(crate) fn leaves_holding(column: &ColumnChunks, rows: &[u64]) -> usize {
    let mut leaves = 0;
    let mut rest = rows;
    while let Some(&first) = rest.first() {
        let end = column.leaf_end(first);
        rest = &rest[rest.partition_point(|&row| row < end)..];
        leaves += 1;
    }
    leaves
}
