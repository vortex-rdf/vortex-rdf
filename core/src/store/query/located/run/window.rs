//! A located run's windows: the window of its matches, counted or not
//! ([`window`](LocatedRun::window)), and the stream of a window's chunks
//! ([`chunks`](LocatedRun::chunks)). A walk of the run reads it in blocks,
//! the first sized to what the window reaches
//! ([`first_block`](LocatedRun::first_block)) and each after it larger
//! ([`next_block`]), and [`Window`] is the one place a window is clamped to
//! rows.

use std::ops::Range;

use vortex_buffer::Buffer;

use super::{LocatedRun, Rows, RunTable};
use crate::CodeChunkStream;
use crate::error::Result;
use crate::store::indexes::bitmap_sorts;
use crate::store::query::located::LocatedCodes;
use crate::store::query::located::listed::ListedRows;
use crate::store::query::located::statistics::Statistics;
use crate::store::read::window_cursor::WindowCursor;
use crate::store::schema::{QuadColumn, TermCode};

impl Rows {
    /// The rows of these that `window` keeps, these being the next in its
    /// order ([`Window::cut`]): a run narrowed, or ids cut in place, so ids
    /// the window keeps whole are neither copied nor moved.
    fn windowed(self, window: &mut Window) -> Rows {
        let kept = window.cut(self.len());
        match self {
            Rows::Run(run) => Rows::Run(run.start + kept.start..run.start + kept.end),
            Rows::Ids(mut ids) => {
                ids.truncate(kept.end as usize);
                ids.drain(..kept.start as usize);
                Rows::Ids(ids)
            }
        }
    }
}

impl LocatedRun {
    /// The window `offset..offset + limit` (`None`: to the last) of the
    /// run's matches, beside their number: with no slot checked the run's
    /// length, and only the window's rows read; otherwise the whole run is
    /// counted, zone by zone where the statistics decide it and a block at a
    /// time where they do not, and only the rows in the window are held.
    pub(in crate::store::query::located) async fn window(
        &mut self,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<LocatedCodes> {
        self.ask_statistics().await?;
        let (total, rows) = self.window_of_matches(offset, limit, true).await?;
        let columns = self.columns(&rows).await?;
        Ok(LocatedCodes { total, columns })
    }

    /// The `(s, p, o, g)` code columns of [`window`](Self::window)'s rows,
    /// without its count ([`window_ids`](Self::window_ids)).
    pub(in crate::store::query::located) async fn window_rows(
        &mut self,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<[Buffer<TermCode>; 4]> {
        let rows = self.window_ids(offset, limit).await?;
        self.columns(&rows).await
    }

    /// How many of the run's matches the window `offset..offset + limit`
    /// holds (`None`: to the last): with a limit its rows, found as
    /// [`window_rows`](Self::window_rows) finds them and none read; without
    /// one the whole run's count, as [`window`](Self::window) counts it, less
    /// the offset.
    pub(in crate::store::query::located) async fn count(
        &mut self,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<u64> {
        if limit.is_some() {
            return Ok(self.window_ids(offset, limit).await?.len());
        }
        self.ask_statistics().await?;
        let (total, _) = self.window_of_matches(0, Some(0), true).await?;
        Ok(total.saturating_sub(offset as u64))
    }

    /// The rows of [`window`](Self::window), without its count: the run
    /// checked from its start only as far as the window's last row. A first
    /// window, of at most [`FIRST_GAP_BLOCK`] rows from the run's first
    /// match, is walked before the base's statistics are asked, which on
    /// file cost more than a first block (70 against 15 µs): a window the
    /// run's first rows fill reads them row by row and asks nothing (a gap
    /// run weighing a set of subjects again asked them for its checks
    /// before: `located/keep/decline.rs`), and
    /// one they leave short asks them once its walk has read
    /// [`FIRST_GAP_BLOCK`] rows ([`window_of_matches`](Self::window_of_matches)).
    /// A window taking no row reads none and asks nothing.
    pub(in crate::store::query::located) async fn window_ids(
        &mut self,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Rows> {
        if limit == Some(0) {
            return Ok(Rows::Ids(Vec::new()));
        }
        let first = offset == 0 && limit.is_some_and(|limit| limit as u64 <= FIRST_GAP_BLOCK);
        if !first {
            self.ask_statistics().await?;
        }
        let (_, rows) = self.window_of_matches(offset, limit, false).await?;
        Ok(rows)
    }

    /// The rows of the window `offset..offset + limit` of the run's matches,
    /// beside the number of matches the reads counted: all of them, with no
    /// slot checked or with `whole`; otherwise those up to the window's last
    /// row, where the checks stop. A run whose every check and keep the
    /// statistics' zones class ([`zoned`](Self::zoned)) goes zone by zone
    /// ([`zoned_window`](Self::zoned_window)), skipping the zones before the
    /// window by their counts, unread where the zones' classes, records or
    /// the column's encoding count them; any other checked or kept run is
    /// read a block at a time, from its first block
    /// ([`first_block`](Self::first_block)) each next one four times as many
    /// rows up to [`FIRST_GAP_BLOCK`], then twice as many up to [`GAP_BLOCK`]
    /// ([`next_block`]), its checks still decided zone by zone where the
    /// statistics class them: a window near the run's start reads little of
    /// it, and one whose test has cost more than its set's listing reads the
    /// rest of the run listed ([`relisted`](Self::relisted)). A walk that
    /// starts before the statistics are asked, a first window's
    /// ([`window_ids`](Self::window_ids)), asks them once it has read
    /// [`FIRST_GAP_BLOCK`] rows, then starts over where they cut the run
    /// from its positions, goes on zone by zone from the rows it has read
    /// where they class it, and goes on a block at a time otherwise. A walk
    /// keeping no row, a count's, takes the codes' runs a listing left as
    /// they come unmerged where nothing is left to check, reading none of
    /// them, or where they are long enough to walk a run at a time, no block
    /// past a run's end ([`counts_unmerged`](Self::counts_unmerged),
    /// [`walk_end`](Self::walk_end)): in place where the listing left them
    /// in the index holding [`WALKED_IN_PLACE_RUN_ROWS`] rows or more on
    /// average, else off one list of their rows, which walks as one block
    /// where they come in row-id order. A count over runs too short to walk,
    /// and any walk keeping rows, merges them first.
    pub(in crate::store::query::located) async fn window_of_matches(
        &mut self,
        offset: usize,
        limit: Option<usize>,
        whole: bool,
    ) -> Result<(u64, Rows)> {
        if !self.counts_unmerged(limit).await? {
            self.merge_listed().await?;
        }
        if let Some(zones) = self.zoned() {
            let cursor = WindowCursor::new(offset, limit);
            return self.zoned_window(zones, cursor, 0, whole).await;
        }
        if self.exact() {
            let len = self.len();
            let w = Window::new(offset, limit).cut(len);
            let rows = match w.is_empty() {
                // A count's window, or one past the end, reads nothing.
                true => Rows::Ids(Vec::new()),
                false => self.block(w).await?,
            };
            return Ok((len, rows));
        }
        let mut cursor = WindowCursor::new(offset, limit);
        // A walk that reads every row reaches every match.
        let reach = match (whole, limit) {
            (false, Some(limit)) => offset.saturating_add(limit),
            _ => usize::MAX,
        };
        let (mut at, mut block) = (0, self.first_block(reach));
        while at < self.len() {
            if !whole && cursor.is_full() {
                break;
            }
            if at >= FIRST_GAP_BLOCK && matches!(self.statistics, Statistics::Unasked(_)) {
                self.ask_statistics().await?;
                // Where they now cut the run from its positions, its window
                // is cut there; where they class it, the walk goes on zone by
                // zone from the rows it has read, which it does not read again.
                if self.exact() {
                    return Box::pin(self.window_of_matches(offset, limit, whole)).await;
                }
                if let Some(zones) = self.zoned() {
                    return self.zoned_window(zones, cursor, at, whole).await;
                }
                continue;
            }
            if self.relisting.is_some() && self.relisted(at).await? {
                at = 0;
                continue;
            }
            let next = at.saturating_add(block).min(self.walk_end(at));
            let kept = self.block(at..next).await?.into_ids();
            cursor.take(&kept);
            at = next;
            block = next_block(block);
        }
        let (window, total) = cursor.finish(at >= self.len());
        Ok((total.at_least() as u64, Rows::Ids(window)))
    }

    /// The end of the block a walk of the run's matches from its row `at`
    /// may read to: where the listing left its codes' runs as they come
    /// ([`RunTable::Listed`]), with where each ends ([`ListedRows::ends`]),
    /// the end of the run holding that row, each run's rows ascending;
    /// otherwise the run's.
    fn walk_end(&self, at: u64) -> u64 {
        let RunTable::Listed { rows, .. } = &self.table else {
            return self.len();
        };
        let Some(ends) = rows.ends() else {
            return self.len();
        };
        let from = self.positions.start + at;
        let end = ends[ends.partition_point(|&end| end <= from)];
        end.min(self.positions.end) - self.positions.start
    }

    /// Whether a walk for `limit` takes the codes' runs a listing left as
    /// they come ([`RunTable::Listed`]) unmerged: a count's (`limit` 0),
    /// which keeps no row, where nothing is left to check, so it reads none
    /// of them, or where they are long enough to walk a run at a time
    /// ([`runs_worth_walking`](Self::runs_worth_walking)).
    async fn counts_unmerged(&mut self, limit: Option<usize>) -> Result<bool> {
        if limit != Some(0) {
            return Ok(false);
        }
        if self.exact() {
            return Ok(true);
        }
        self.runs_worth_walking().await
    }

    /// Whether the codes' runs a listing left as they come
    /// ([`RunTable::Listed`]) are long enough for a count that checks rows
    /// to walk them a run at a time, a block each, rather than merge them:
    /// left in the index, [`WALKED_IN_PLACE_RUN_ROWS`] rows or more on
    /// average, walked there whatever their order; read,
    /// [`WALKED_BITMAP_RUN_ROWS`] rows or more, or [`WALKED_RUN_ROWS`] where
    /// their rows lie too far apart for their merge to set them as a
    /// bitmap's bits ([`bitmap_sorts`]), which costs less a row than
    /// comparing them. Shorter runs left in the index are read into one
    /// list first ([`ListedRows::read`]), which tells whether they come in
    /// row-id order, so walk as one, and how far apart their rows lie. False
    /// where it left none so.
    async fn runs_worth_walking(&mut self) -> Result<bool> {
        let RunTable::Listed { rows, .. } = &mut self.table else {
            return Ok(false);
        };
        let len = rows.len();
        if let ListedRows::InPlace { ends, .. } = rows {
            if WALKED_IN_PLACE_RUN_ROWS * ends.len() as u64 <= len {
                return Ok(true);
            }
            rows.read().await?;
        }
        let ListedRows::Read {
            ids,
            ends: Some(ends),
        } = &*rows
        else {
            return Ok(false);
        };
        let runs = ends.len() as u64;
        if WALKED_BITMAP_RUN_ROWS * runs <= len {
            return Ok(true);
        }
        // Each run ascends: its first row is its least, its last its
        // greatest.
        let (mut start, mut least, mut greatest) = (0, u64::MAX, 0);
        for &end in ends.iter() {
            least = least.min(ids[start]);
            greatest = greatest.max(ids[end as usize - 1]);
            start = end as usize;
        }
        let close = bitmap_sorts(greatest.saturating_sub(least), ids.len());
        Ok(!close && WALKED_RUN_ROWS * runs <= len)
    }

    /// The run's listed rows merged into row-id order where the listing
    /// left its codes' runs as they come ([`RunTable::Listed`]), read into
    /// one list first where it left them in the index
    /// ([`ListedRows::merge`]): once, before any read that keeps rows (a
    /// window's or a stream's) and before a count's that checks runs too
    /// short to walk ([`runs_worth_walking`](Self::runs_worth_walking)).
    async fn merge_listed(&mut self) -> Result<()> {
        match &mut self.table {
            RunTable::Listed { rows, .. } => rows.merge().await,
            _ => Ok(()),
        }
    }

    /// Rows of the first block a walk of the run's matches reads
    /// ([`window_of_matches`](Self::window_of_matches)) for a window
    /// reaching `reach` of them (`usize::MAX`: every one, as a read of every
    /// row does): where the run checks a slot by row id, each row a read of
    /// the quad table at its id, the rows the window reaches rounded up to a
    /// power of two, between [`FIRST_PIECE`] and [`FIRST_GAP_BLOCK`], so a
    /// window the run's first rows fill reads few of them; where its checks
    /// are positional, each block read as one span of a column,
    /// [`FIRST_GAP_BLOCK`] whatever the window.
    pub(in crate::store::query::located) fn first_block(&self, reach: usize) -> u64 {
        match self.checks_by_id() {
            true => (reach as u64)
                .min(FIRST_GAP_BLOCK)
                .next_power_of_two()
                .max(FIRST_PIECE),
            false => FIRST_GAP_BLOCK,
        }
    }

    /// The window `offset..offset + limit` (`None`: to the last) of the
    /// run's matches as chunks of their code columns `wanted`, in that
    /// order: a block of `batch_rows` rows of the run (not 0: the caller
    /// checks) read per chunk, a block keeping no row of the window yielding
    /// none, so a chunk holds at most `batch_rows` rows. A checked run is
    /// read once from its first row to the window's last, the rest listed
    /// where its test costs more ([`relisted`](Self::relisted)); a run with
    /// no check, whose every position matches, from the block holding the
    /// window's first row. The stream holds the run, its position in it and
    /// the columns wanted.
    pub(in crate::store::query::located) fn chunks(
        self,
        wanted: Vec<QuadColumn>,
        batch_rows: usize,
        offset: usize,
        limit: Option<usize>,
    ) -> CodeChunkStream {
        use futures::StreamExt as _;

        let batch = batch_rows as u64;
        futures::stream::try_unfold(
            (self, 0u64, Window::new(offset, limit), wanted),
            move |(mut run, mut at, mut window, wanted)| async move {
                // A full window, as one taking no row is from the start,
                // reads no more of the run and asks nothing.
                if window.is_full() {
                    return Ok(None);
                }
                run.merge_listed().await?;
                run.ask_statistics().await?;
                // With no check or keep left every position matches, so
                // the blocks before the window are passed over by their
                // length, unread. A checked or kept block's matches are
                // known only by reading it, so such a run is read from
                // its start, the rest of it listed once its test costs
                // more than its set's listing.
                if run.exact() {
                    at += window.pass_blocks(run.len() - at, batch);
                }
                while at < run.len() && !window.is_full() {
                    if run.relisting.is_some() && run.relisted(at).await? {
                        at = 0;
                        continue;
                    }
                    let next = at.saturating_add(batch).min(run.len());
                    let rows = run.block(at..next).await?.windowed(&mut window);
                    at = next;
                    if rows.is_empty() {
                        continue;
                    }
                    let columns = run.columns_of(&rows, &wanted).await?;
                    return Ok(Some((columns, (run, at, window, wanted))));
                }
                Ok(None)
            },
        )
        .boxed()
    }
}

/// Rows of a checked run a window reads in its first block: at most, for a
/// window with a limit over a run checked by row id
/// ([`first_block`](LocatedRun::first_block)). A first window's walk reads
/// as many before it asks the base's statistics
/// ([`window_ids`](LocatedRun::window_ids)).
const FIRST_GAP_BLOCK: u64 = 1 << 12;

/// Rows a window with a limit over a run checked by row id reads in its
/// first block at least ([`first_block`](LocatedRun::first_block)).
const FIRST_PIECE: u64 = 1 << 6;

/// Rows of a checked run a window reads per block at most.
pub(in crate::store::query::located) const GAP_BLOCK: u64 = 1 << 16;

/// Rows a listing's codes' runs hold on average at least for a count that
/// checks rows to walk them a run at a time, unmerged
/// ([`runs_worth_walking`](LocatedRun::runs_worth_walking)): each run costs
/// the walk a block, about what comparing 60 of its rows in their merge
/// costs (on file 0.2 µs a block against 3.5 ns a row), so shorter runs are
/// merged first.
const WALKED_RUN_ROWS: u64 = 64;

/// [`WALKED_RUN_ROWS`] where the runs' rows lie close enough for their
/// merge to set them as a bitmap's bits ([`bitmap_sorts`]), cheaper a row
/// than comparing them: on file, 64 runs of 64 such rows took 1.09 times
/// as long to walk as to merge and read, and 32 of 128 rows 0.84 times.
const WALKED_BITMAP_RUN_ROWS: u64 = 128;

/// Rows a listing's codes' runs left in the index
/// ([`ListedRows::InPlace`]) hold on average at least for a count that
/// checks rows to walk them there, a run at a time, whatever their order
/// ([`runs_worth_walking`](LocatedRun::runs_worth_walking)); shorter ones
/// are read into one list first, which tells whether they come in row-id
/// order, so walk as one block. Runs in row-id order of 256 rows took 1.15
/// times as long to walk a run at a time in memory as to read and walk as
/// one, with glibc's allocator tuned as the Python bindings tune it; of
/// 512 rows, 0.96 times; of 1,024, 0.83 times. On default glibc, and on
/// file from 256 rows, the walk in place was faster.
const WALKED_IN_PLACE_RUN_ROWS: u64 = 512;

// Runs walked in place are long enough to walk however close their rows
// lie, and runs of close rows walk from no fewer rows than others.
const _: () = assert!(
    WALKED_IN_PLACE_RUN_ROWS >= WALKED_BITMAP_RUN_ROWS && WALKED_BITMAP_RUN_ROWS >= WALKED_RUN_ROWS
);

/// Rows of the block a window reads after one of `block` rows: four times
/// as many up to [`FIRST_GAP_BLOCK`], then twice as many up to
/// [`GAP_BLOCK`].
fn next_block(block: u64) -> u64 {
    match block < FIRST_GAP_BLOCK {
        true => (block * 4).min(FIRST_GAP_BLOCK),
        false => (block * 2).min(GAP_BLOCK),
    }
}

/// A window of a located run's matches, as a read meets them in order:
/// `skip` of them passed over, then at most `take` kept (`None`: every one
/// after), both counted down as the read goes. It is the one place a window
/// is clamped to rows ([`cut`](Self::cut)): a whole run's matches at once,
/// or a stream's blocks of them in turn.
#[derive(Clone, Copy)]
struct Window {
    skip: u64,
    take: Option<u64>,
}

impl Window {
    /// The window `offset..offset + limit` (`None`: to the last).
    fn new(offset: usize, limit: Option<usize>) -> Self {
        Self {
            skip: offset as u64,
            take: limit.map(|limit| limit as u64),
        }
    }

    /// Whether the window keeps no more rows: its limit is used up.
    fn is_full(&self) -> bool {
        self.take == Some(0)
    }

    /// The positions among the next `len` matches that the window keeps,
    /// clamped to them; the window is then counted down by what they used
    /// of it, for the matches after them.
    fn cut(&mut self, len: u64) -> Range<u64> {
        let from = self.skip.min(len);
        let to = self
            .take
            .map_or(len, |take| from.saturating_add(take).min(len));
        self.skip -= from;
        if let Some(take) = &mut self.take {
            *take -= to - from;
        }
        from..to
    }

    /// Of the next `len` rows, all matches, read a block of `batch` at a
    /// time, the rows of the blocks that end before the window, which the
    /// read passes over unread: the window is counted down by them, and the
    /// read goes on from the block holding the window's first row, so its
    /// blocks, and the chunks they yield, fall where they would have.
    fn pass_blocks(&mut self, len: u64, batch: u64) -> u64 {
        let passed = match self.skip < len {
            true => self.skip - self.skip % batch,
            // The window starts past the rows: every block ends before it.
            false => len,
        };
        self.skip -= passed;
        passed
    }
}
