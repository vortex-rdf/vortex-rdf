//! A located run's windows: the window of its matches, counted or not
//! ([`window`](LocatedRun::window)), and the stream of a window's chunks
//! ([`chunks`](LocatedRun::chunks)), both one walk of the run's matches
//! ([`Walk`]). The walk reads the run zone by zone where the statistics
//! class it, and otherwise in blocks, the first sized to what the window
//! reaches ([`first_block`](LocatedRun::first_block)) and each after it
//! larger ([`next_block`]). [`Window`] is the one place a window is clamped
//! to rows.

use std::ops::Range;

use vortex_buffer::Buffer;

use super::{LocatedRun, Rows, RowsRef, RunTable};
use crate::CodeChunkStream;
use crate::error::Result;
use crate::store::indexes::bitmap_sorts;
use crate::store::query::located::LocatedCodes;
use crate::store::query::located::listed::ListedRows;
use crate::store::query::located::statistics::Statistics;
use crate::store::query::located::zoned::ZoneMatches;
use crate::store::schema::{QuadColumn, TermCode};
use crate::zone_stats::zone_set::ZonePart;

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
                if kept.start > 0 {
                    ids.drain(..kept.start as usize);
                }
                Rows::Ids(ids)
            }
        }
    }

    /// These rows, then `rows`, the next in the run's order: `rows` taken
    /// whole where these are none, a run that `rows` go on with widened,
    /// and otherwise both listed as ids.
    fn append(&mut self, rows: Rows) {
        if rows.is_empty() {
            return;
        }
        if self.is_empty() {
            *self = rows;
            return;
        }
        if let (Rows::Run(run), Rows::Run(next)) = (&mut *self, &rows)
            && run.end == next.start
        {
            run.end = next.end;
            return;
        }
        let mut ids = std::mem::replace(self, Rows::Ids(Vec::new())).into_ids();
        match rows {
            Rows::Run(run) => ids.extend(run),
            Rows::Ids(more) => ids.extend_from_slice(&more),
        }
        *self = Rows::Ids(ids);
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
        // The walk of a window taking no row: each block's matches counted,
        // none held.
        let mut walk = Walk::new(0, Some(0), true, false);
        while self.walk_block(&mut walk).await?.is_some() && !walk.ended() {}
        Ok(walk.total().saturating_sub(offset as u64))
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
    /// [`FIRST_GAP_BLOCK`] rows ([`Walk`]).
    /// A window taking no row reads none and asks nothing.
    pub(in crate::store::query::located) async fn window_ids(
        &mut self,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Rows> {
        let (_, rows) = self.window_of_matches(offset, limit, false).await?;
        Ok(rows)
    }

    /// The rows of the window `offset..offset + limit` of the run's matches,
    /// beside the number of matches the walk counted: all of them, with no
    /// slot checked or with `whole`; otherwise those up to the window's last
    /// row, where the checks stop. The run is walked to its end
    /// ([`Walk`]), the rows each block keeps taken in order.
    pub(in crate::store::query::located) async fn window_of_matches(
        &mut self,
        offset: usize,
        limit: Option<usize>,
        whole: bool,
    ) -> Result<(u64, Rows)> {
        let mut walk = Walk::new(offset, limit, whole, false);
        let mut rows = Rows::Ids(Vec::new());
        while let Some(block) = self.walk_block(&mut walk).await? {
            rows.append(block);
            if walk.ended() {
                break;
            }
        }
        Ok((walk.total(), rows))
    }

    /// The positions, in the run's table, of the rows the window
    /// `offset..offset + limit` (`None`: to the last) keeps of a run whose
    /// every position matches ([`exact`](Self::exact)); of a run with a check
    /// left, as many as the window can keep at most. None of them is read, and
    /// the range is empty where the window keeps none.
    pub(in crate::store::query::located) fn exact_window(
        &self,
        offset: usize,
        limit: Option<usize>,
    ) -> Range<u64> {
        let start = self.positions.start;
        let kept = Window::new(offset, limit).cut(self.len());
        start + kept.start..start + kept.end
    }

    /// The rows of the next block of `walk`'s matches that its window keeps,
    /// in the run's order (none, where it keeps none of the block's), or
    /// `None` once the walk has met every match it needs; a block that reads
    /// to the run's end, or its last zone, ends the walk with it
    /// ([`Walk::ended`]), so a caller that checks need not ask again. Its
    /// first block sees to the statistics and the listed rows first: the
    /// base's statistics asked, but by a first window's walk
    /// ([`Walk::asks_late`]), and the codes' runs a listing left as they
    /// come merged, but for a count that takes them unmerged
    /// ([`counts_unmerged`](Self::counts_unmerged)). A run whose every check
    /// and keep the statistics' zones class ([`zoned`](Self::zoned)) is then
    /// walked zone by zone, the zones before the window skipped by their
    /// counts, unread where the zones' classes, records or the column's
    /// encoding count them, and a whole walk's count finished by the counts
    /// of the zones past the window ([`zone_count`](Self::zone_count)). A
    /// run with nothing left to test is cut to the window's rows: read at
    /// once by a whole read, a stream's a block at a time, each cut at the
    /// window's last row. Any other run is read a block at a time from its
    /// first block ([`first_block`](Self::first_block)), each next one four
    /// times as many rows up to [`FIRST_GAP_BLOCK`], then twice as many up to
    /// [`GAP_BLOCK`] ([`next_block`]), its checks still decided zone by zone
    /// where the statistics class them: a window near the run's start reads
    /// little of it, and one whose test has cost more than its set's listing
    /// reads the rest of the run listed ([`relisted`](Self::relisted)). A
    /// walk that starts before the statistics are asked asks them once it
    /// has read [`FIRST_GAP_BLOCK`] rows, then goes on from the rows it has
    /// read: the window cut from the positions past them where they leave
    /// nothing to test (they settle a check or keep only on its whole
    /// column's bounds, so every row read matched, or the run is empty),
    /// zone by zone where they class the run, and a block at a time
    /// otherwise. A count's walk, keeping no row, takes the codes' runs a
    /// listing left unmerged where nothing is left to check, reading none of
    /// them, or where they are long enough to walk a run at a time, no block
    /// past a run's end ([`walk_end`](Self::walk_end)): in place where the
    /// listing left them in the index holding [`WALKED_IN_PLACE_RUN_ROWS`]
    /// rows or more on average, a range's slice split into them first in
    /// memory, else off one list of their rows, which walks
    /// as one block where they come in row-id order. A count over runs too
    /// short to walk, and any walk keeping rows, merges them first.
    pub(in crate::store::query::located) async fn walk_block(
        &mut self,
        walk: &mut Walk,
    ) -> Result<Option<Rows>> {
        loop {
            // Taken out, so the stage's state is moved, not borrowed, while
            // the run is read; an error leaves the walk ended.
            match std::mem::replace(&mut walk.stage, Stage::Ended) {
                Stage::Ended => return Ok(None),
                Stage::Start => {
                    // A window taking no row reads none and asks nothing.
                    if !walk.whole && walk.window.is_full() {
                        return Ok(None);
                    }
                    if !walk.asks_late {
                        self.ask_statistics().await?;
                    }
                    if !(walk.window.is_full() && self.counts_unmerged().await?) {
                        self.merge_listed().await?;
                    }
                    walk.stage = self.turn(walk, 0);
                }
                Stage::Exact { at, block } => {
                    let len = self.len();
                    let at = at + walk.window.pass(len.saturating_sub(at));
                    if at >= len || walk.window.is_full() {
                        // Every position matches: those not met are counted
                        // unread.
                        walk.window.seen += len.saturating_sub(at);
                        return Ok(None);
                    }
                    let end = match walk.streamed {
                        true => at.saturating_add(block).min(len),
                        false => len,
                    };
                    let kept = walk.window.cut(end - at);
                    walk.stage = match end >= len {
                        true => Stage::Ended,
                        false => Stage::Exact {
                            at: end,
                            block: next_block(block),
                        },
                    };
                    walk.read += kept.end - kept.start;
                    return self.block(at + kept.start..at + kept.end).await.map(Some);
                }
                Stage::Blocks { at, block } => {
                    if at >= self.len() || (!walk.whole && walk.window.is_full()) {
                        return Ok(None);
                    }
                    if at >= FIRST_GAP_BLOCK && matches!(self.statistics, Statistics::Unasked(_)) {
                        self.ask_statistics().await?;
                        // Where they leave nothing to test, the window is cut
                        // from the positions past the rows read; where they
                        // class the run, the walk goes on zone by zone from
                        // there, the rows read not read again.
                        walk.stage = match self.exact() || self.zoned().is_some() {
                            true => self.turn(walk, at),
                            false => Stage::Blocks { at, block },
                        };
                        continue;
                    }
                    if self.relisting.is_some() && self.relisted(at).await? {
                        walk.stage = Stage::Blocks { at: 0, block };
                        continue;
                    }
                    let next = at.saturating_add(block).min(self.walk_end(at));
                    walk.read += next - at;
                    let rows = self.block(at..next).await?.windowed(&mut walk.window);
                    walk.stage = match next >= self.len() {
                        true => Stage::Ended,
                        false => Stage::Blocks {
                            at: next,
                            block: next_block(block),
                        },
                    };
                    return Ok(Some(rows));
                }
                Stage::Zoned { parts, mut next } => {
                    let zones = self
                        .zoned()
                        .expect("a zoned walk's run stays decided by its zones");
                    let start = self.positions().start;
                    while next < parts.len() && !walk.window.is_full() {
                        let part = &parts[next];
                        next += 1;
                        // Until the zone holding the window's first match,
                        // each zone is skipped by its count, unread where the
                        // zones count it; a zone read has its matches taken
                        // where the window starts in it.
                        if walk.window.before_window()
                            && let ZoneMatches::Counted(n) = self.zone_matches(zones, part).await?
                            && walk.window.skips(n)
                        {
                            continue;
                        }
                        let rows = part.rows.start - start..part.rows.end - start;
                        walk.read += rows.end - rows.start;
                        let kept = self.block(rows).await?.windowed(&mut walk.window);
                        walk.stage = match next >= parts.len() {
                            true => Stage::Ended,
                            false => Stage::Zoned { parts, next },
                        };
                        return Ok(Some(kept));
                    }
                    if walk.whole {
                        for part in &parts[next..] {
                            walk.window.seen += self.zone_count(zones, part).await?;
                        }
                    }
                    return Ok(None);
                }
            }
        }
    }

    /// The stage a walk at the run's position `at` goes on in: zone by zone
    /// from there where the statistics decide the run's every check and keep
    /// ([`zoned`](Self::zoned)), the window cut from the positions where
    /// nothing is left to test, and otherwise a block at a time from there,
    /// the first block sized to what the window reaches.
    fn turn(&self, walk: &Walk, at: u64) -> Stage {
        let block = self.first_block(walk.reach);
        if let Some(zones) = self.zoned() {
            let run = self.positions();
            let parts = zones.parts(run.start + at..run.end).collect();
            return Stage::Zoned { parts, next: 0 };
        }
        match self.exact() {
            true => Stage::Exact { at, block },
            false => Stage::Blocks { at, block },
        }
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

    /// Whether a count's walk, which keeps no row, takes the codes' runs a
    /// listing left as they come ([`RunTable::Listed`]) unmerged: where
    /// nothing is left to check, so it reads none of them, or where they are
    /// long enough to walk a run at a time
    /// ([`runs_worth_walking`](Self::runs_worth_walking)).
    async fn counts_unmerged(&mut self) -> Result<bool> {
        if self.exact() {
            return Ok(true);
        }
        self.runs_worth_walking().await
    }

    /// Whether the codes' runs a listing left as they come
    /// ([`RunTable::Listed`]) are long enough for a count that checks rows
    /// to walk them a run at a time, a block each, rather than merge them:
    /// left in the index, [`WALKED_IN_PLACE_RUN_ROWS`] rows or more on
    /// average, walked there whatever their order, a range's slice in
    /// memory split into its codes' runs first where its codes hold that
    /// many ([`ListedRows::split`]); read,
    /// [`WALKED_BITMAP_RUN_ROWS`] rows or more, or [`WALKED_RUN_ROWS`] where
    /// their rows lie too far apart for their merge to set them as a
    /// bitmap's bits ([`bitmap_sorts`]), which costs less a row than
    /// comparing them. Shorter runs left in the index are read into one
    /// list first ([`ListedRows::read`]), which tells whether they come in
    /// row-id order, so walk as one, and how far apart their rows lie. A
    /// slice on file, or whose codes hold fewer rows, is merged as any
    /// other read merges it. On file, its runs, each spread over the base,
    /// would each read the leaves of the columns their rows are checked
    /// on, which the merged rows read once: that pays over a few runs but
    /// not over many, 10 objects' runs of 4,000 rows each, every other one
    /// under another predicate than the probe's in zones holding both,
    /// counted in 0.46 ms split against 0.75 ms merged, and 100 objects'
    /// in 4.7 ms against 3.6 ms. False where it left none so.
    async fn runs_worth_walking(&mut self) -> Result<bool> {
        let RunTable::Listed { rows, .. } = &mut self.table else {
            return Ok(false);
        };
        let len = rows.len();
        rows.split(WALKED_IN_PLACE_RUN_ROWS);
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
    /// ([`walk_block`](Self::walk_block)) for a window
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
    /// order, each of `batch_rows` rows (not 0: the caller checks) but the
    /// last, and but one a pull hands out short, holding fewer: a pull that
    /// has read `batch_rows` rows of the run, and [`FIRST_GAP_BLOCK`] at
    /// least, hands out the rows it holds, so a stream of a run whose
    /// matches are sparse hands out its first rows without reading the run
    /// to its end. The run is walked as a whole read of the window walks it
    /// ([`walk_block`](Self::walk_block)), but for a run with nothing left
    /// to test, whose window is read a block at a time rather than at once:
    /// a block read only once the rows held run short of a chunk, a chunk's
    /// columns read as it is handed out, at its rows where they are held,
    /// its ids through the leaves' probes however many
    /// ([`columns_of`](Self::columns_of)).
    /// A stream dropped after its first chunk has read only the blocks that
    /// chunk needed. The stream holds the run, its walk, the rows kept and
    /// not yet handed out, and the columns wanted.
    pub(in crate::store::query::located) fn chunks(
        self,
        wanted: Vec<QuadColumn>,
        batch_rows: usize,
        offset: usize,
        limit: Option<usize>,
    ) -> CodeChunkStream {
        use futures::StreamExt as _;

        let batch = batch_rows as u64;
        let short_after = batch.max(FIRST_GAP_BLOCK);
        let walk = Walk::new(offset, limit, false, true);
        futures::stream::try_unfold(
            (self, walk, Held::new(), wanted),
            move |(mut run, mut walk, mut held, wanted)| async move {
                let from = walk.read;
                while held.len() < batch && (held.len() == 0 || walk.read - from < short_after) {
                    match run.walk_block(&mut walk).await? {
                        Some(rows) => held.push(rows),
                        None => break,
                    }
                }
                if held.len() == 0 {
                    return Ok(None);
                }
                let rows = held.take(batch);
                let columns = run.columns_of(rows, &wanted).await?;
                Ok(Some((columns, (run, walk, held, wanted))))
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
/// file from 256 rows, the walk in place was faster. A range's slice left
/// in the index ([`ListedRows::Slice`]) is split into its codes' runs, to
/// walk them so, in memory where its codes hold as many rows on average.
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

/// A window of a located run's matches, as a walk meets them in order:
/// `skip` of them passed over, then at most `take` kept (`None`: every one
/// after), both counted down as the walk goes, and the matches met so far
/// (`seen`). It is the one place a window is clamped to rows
/// ([`cut`](Self::cut)).
#[derive(Clone, Copy)]
struct Window {
    skip: u64,
    take: Option<u64>,
    /// Matches met so far: passed over, skipped, kept or counted past the
    /// window.
    seen: u64,
    /// Whether a match has been kept.
    kept: bool,
}

impl Window {
    /// The window `offset..offset + limit` (`None`: to the last).
    fn new(offset: usize, limit: Option<usize>) -> Self {
        Self {
            skip: offset as u64,
            take: limit.map(|limit| limit as u64),
            seen: 0,
            kept: false,
        }
    }

    /// Whether the window keeps no more rows: its limit is used up.
    fn is_full(&self) -> bool {
        self.take == Some(0)
    }

    /// The positions among the next `len` matches that the window keeps,
    /// clamped to them; the window is then counted down by what they used
    /// of it, for the matches after them, and the `len` counted as met.
    fn cut(&mut self, len: u64) -> Range<u64> {
        let from = self.skip.min(len);
        let to = self
            .take
            .map_or(len, |take| from.saturating_add(take).min(len));
        self.skip -= from;
        if let Some(take) = &mut self.take {
            *take -= to - from;
        }
        self.seen += len;
        self.kept |= from < to;
        from..to
    }

    /// Whether a part of `count` matches ends before the window's first
    /// match, so the walk skips it unread, its matches counted as met; a
    /// part of no matches ends there too while that match is still to come
    /// ([`before_window`](Self::before_window)). False for any other part,
    /// whose matches are read instead.
    fn skips(&mut self, count: u64) -> bool {
        if count > self.skip {
            return false;
        }
        self.skip -= count;
        self.seen += count;
        true
    }

    /// Whether the window's first match is still to come: none kept so far,
    /// so a part may yet be skipped by its count (one of no matches, once
    /// the offset's matches are all passed).
    fn before_window(&self) -> bool {
        !self.kept
    }

    /// Of the next `len` matches, every one a position of the run, those
    /// before the window's first, which the walk passes over unread: the
    /// window is counted down by them, and they are counted as met.
    fn pass(&mut self, len: u64) -> u64 {
        let passed = self.skip.min(len);
        self.skip -= passed;
        self.seen += passed;
        passed
    }
}

/// A walk of a located run's matches in a window, a block of them at a
/// time ([`walk_block`](LocatedRun::walk_block)): the one walk of a whole
/// read, which takes it to the window's last row or, counting, to the run's
/// last match ([`window_of_matches`](LocatedRun::window_of_matches)), and of
/// a stream, which takes a block whenever the rows it holds run short
/// ([`chunks`](LocatedRun::chunks)).
pub(in crate::store::query::located) struct Walk {
    window: Window,
    /// The rows the window reaches (`usize::MAX`: every one), which the
    /// first block is sized to ([`first_block`](LocatedRun::first_block)).
    reach: usize,
    /// Whether the walk counts every match, past the window's last row.
    whole: bool,
    /// Whether the walk asks the base's statistics only once it has read
    /// [`FIRST_GAP_BLOCK`] rows: a first window's, of at most as many rows
    /// from the run's first match, not counting.
    asks_late: bool,
    /// Whether a run with nothing left to test is read a block at a time, as
    /// a stream reads it, its window's rows otherwise read at once.
    streamed: bool,
    /// The rows of the run the walk has read.
    read: u64,
    stage: Stage,
}

/// Where a [`Walk`] stands.
enum Stage {
    /// Nothing read: the statistics and the listed rows still to see to.
    Start,
    /// Every position a match: the window's rows read from the run's
    /// position `at`, the next `block` of them where a stream reads them.
    Exact { at: u64, block: u64 },
    /// A block at a time from the run's position `at`, the next `block`
    /// rows.
    Blocks { at: u64, block: u64 },
    /// Zone by zone: `parts`, the run's rows from where the walk turned to
    /// its zones, cut at them, `next` the next to read.
    Zoned { parts: Vec<ZonePart>, next: usize },
    /// Every match the walk needs met.
    Ended,
}

impl Walk {
    /// The walk of the window `offset..offset + limit` (`None`: to the
    /// last), counting every match where `whole`, a stream's where
    /// `streamed`.
    pub(in crate::store::query::located) fn new(
        offset: usize,
        limit: Option<usize>,
        whole: bool,
        streamed: bool,
    ) -> Self {
        // A walk that reads every row reaches every match.
        let reach = match (whole, limit) {
            (false, Some(limit)) => offset.saturating_add(limit),
            _ => usize::MAX,
        };
        let first = offset == 0 && limit.is_some_and(|limit| limit as u64 <= FIRST_GAP_BLOCK);
        Self {
            window: Window::new(offset, limit),
            reach,
            whole,
            asks_late: first && !whole,
            streamed,
            read: 0,
            stage: Stage::Start,
        }
    }

    /// The matches the walk counted: all of them where it counts every one
    /// or nothing is left to test, otherwise those up to the window's last
    /// row.
    fn total(&self) -> u64 {
        self.window.seen
    }

    /// Whether the walk has met every match it needs: the next block asked
    /// of it is none ([`walk_block`](LocatedRun::walk_block)).
    fn ended(&self) -> bool {
        matches!(self.stage, Stage::Ended)
    }
}

/// The rows a stream's walk kept and has not handed out yet: `rows`, the
/// first `from` of them handed out.
struct Held {
    rows: Rows,
    from: u64,
}

impl Held {
    fn new() -> Self {
        Self {
            rows: Rows::Ids(Vec::new()),
            from: 0,
        }
    }

    /// The rows held and not handed out.
    fn len(&self) -> u64 {
        self.rows.len() - self.from
    }

    /// `rows`, the walk's next, held after those held, the rows handed out
    /// dropped first.
    fn push(&mut self, rows: Rows) {
        if self.from > 0 {
            match &mut self.rows {
                Rows::Run(run) => run.start += self.from,
                Rows::Ids(ids) => drop(ids.drain(..self.from as usize)),
            }
            self.from = 0;
        }
        self.rows.append(rows);
    }

    /// The next `n` rows held (all of them, where fewer), handed out: read
    /// where they are held, so no id is copied, and dropped at the next
    /// [`push`](Self::push).
    fn take(&mut self, n: u64) -> RowsRef<'_> {
        let (at, n) = (self.from, n.min(self.len()));
        self.from += n;
        match &self.rows {
            Rows::Run(run) => RowsRef::Run(run.start + at..run.start + at + n),
            Rows::Ids(ids) => RowsRef::Ids(&ids[at as usize..(at + n) as usize]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Window;

    /// A window counts every match its walk meets, passed over, skipped or
    /// kept, and keeps those from its offset up to its limit.
    #[test]
    fn a_window_counts_the_matches_it_meets() {
        let mut window = Window::new(3, Some(4));
        assert_eq!(window.cut(2), 2..2);
        assert_eq!(window.seen, 2);
        assert!(window.skips(1));
        assert!(window.before_window());
        assert_eq!(window.cut(5), 0..4);
        assert!(!window.before_window());
        assert!(window.is_full());
        assert_eq!(window.seen, 8);
    }

    /// A part is skipped by its count only while its matches all lie before
    /// the window's first, a part of none while that match is still to
    /// come.
    #[test]
    fn a_part_is_skipped_only_before_the_window() {
        let mut window = Window::new(2, None);
        assert!(!window.skips(3));
        assert!(window.skips(2));
        assert!(window.skips(0));
        assert_eq!(window.seen, 2);
        assert_eq!(window.cut(1), 0..1);
        assert!(!window.before_window());
    }

    /// Positions that all match are passed over up to the window's first,
    /// unread, and counted.
    #[test]
    fn a_window_passes_the_matches_before_it() {
        let mut window = Window::new(5, Some(2));
        assert_eq!(window.pass(3), 3);
        assert_eq!(window.pass(10), 2);
        assert_eq!(window.cut(10), 0..2);
        assert_eq!(window.seen, 15);
        assert!(window.is_full());
    }
}
