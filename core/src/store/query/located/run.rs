//! Reading a located run: its rows a block at a time, each block checked
//! as it is read (zone by zone where the statistics class them), its
//! windows, counts and streams.

use super::LocatedCodes;
use super::column::{Column, Columns};
use super::keep::RunKeep;
use super::listed::Relisting;
use super::statistics::Statistics;
use crate::CodeChunkStream;
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::StoreTable;
use crate::store::schema::{QuadColumn, TermCode};
use std::ops::Range;
use vortex_buffer::Buffer;

use crate::counters::{self, note};
use crate::store::read::window_cursor::WindowCursor;
use crate::zone_stats::zone_set::{ZoneClass, ZonePart, ZoneSet};

/// The run answering a pattern, as [`located_run`](VortexRdfStore::located_run)
/// finds it: its positions in a table ([`RunTable`]) and the checks a
/// position passes to match ([`Check`]). It holds handles to its tables'
/// columns ([`Column`]: a file's chunk probes, or an in-memory base's
/// probes) and nothing on the store, so a window or a stream of it reads
/// only what it needs, and a stream of it outlives the store handle that
/// found it.
pub(super) struct LocatedRun {
    /// The pattern's bound codes, `(s, p, o, g)`: a bound slot's column of
    /// the run's rows is its code repeated.
    pub(super) codes: [Option<TermCode>; 4],
    /// The run's positions in its table.
    positions: Range<u64>,
    pub(super) table: RunTable,
    /// The checks a position passes to match, in order: those reading a
    /// column of the run's own table first, then those by row id.
    pub(super) checks: Vec<Check>,
    /// The probe's keeps left to test on the rows its checks keep
    /// ([`kept`](Self::kept)), each named by its bit beside the checks'
    /// ([`RunKeep::mask`]). A run counts the rows it reads where its
    /// positions' zones leave a keep unclassed
    /// ([`window_of_matches`](Self::window_of_matches)).
    pub(super) keeps: Vec<RunKeep>,
    /// A set among the keeps left to test that a window may still list
    /// ([`relisted`](Self::relisted)), passed up for the rows the window
    /// was estimated to reach.
    pub(super) relisting: Option<Box<Relisting>>,
    /// What the run knows of its base's statistics: to ask, until a read
    /// needs them ([`ask_statistics`](Self::ask_statistics)); once asked,
    /// the zones of its positional checks and keeps over its table, and of
    /// its other keeps over the table they are read from, where zone maps
    /// class them ([`run_zones`], [`keep_zones`]); or nothing left to
    /// class, and every row checked and tested.
    ///
    /// [`keep_zones`]: super::statistics::keep_zones
    pub(super) statistics: Statistics,
}

/// The table a [`LocatedRun`]'s positions are in.
pub(super) enum RunTable {
    /// A sorted table: the positions are its rows, which its `(s, p, o, g)`
    /// columns read, ascending in the key after the run's bound prefix
    /// ([`sorted_slot`](super::plan::sorted_slot)).
    Sorted { columns: Columns, table: StoreTable },
    /// A reference child: `rid` lists, ascending, the quad-table row at each
    /// position, which the quad table's `(s, p, o, g)` columns (`quads`,
    /// whether or not it is sorted) read.
    Reference {
        rid: Column,
        quads: Columns,
        table: StoreTable,
    },
    /// The quad-table rows a set keep's codes list in a reference index
    /// (`located/listed.rs`): `ids` lists them, ascending, one a position,
    /// and the quad table's columns (`quads`) read them, as a reference
    /// run's are read at its `rid`s.
    Listed { ids: Buffer<u64>, quads: Columns },
}

impl RunTable {
    /// The columns the run's rows are read from: the sorted table's at its
    /// positions, the quad table's at a reference run's row ids.
    pub(super) fn columns(&self) -> &Columns {
        match self {
            RunTable::Sorted { columns, .. } => columns,
            RunTable::Reference { quads, .. } | RunTable::Listed { quads, .. } => quads,
        }
    }

    /// The table the positions are in, whose zone maps class them; `None`
    /// for a listed run, whose positions are in its list of row ids, which
    /// no zone map classes.
    pub(super) fn store_table(&self) -> Option<StoreTable> {
        match self {
            RunTable::Sorted { table, .. } | RunTable::Reference { table, .. } => Some(*table),
            RunTable::Listed { .. } => None,
        }
    }
}

/// A check of a [`LocatedRun`]'s rows: the slot's code against its column.
pub(super) struct Check {
    pub(super) slot: usize,
    pub(super) code: TermCode,
    pub(super) kind: CheckKind,
}

/// Where a [`Check`] reads its slot.
pub(super) enum CheckKind {
    /// A column of the run's own table at its positions (a sorted table's
    /// column, or a reference child's own `g`): the run's zones decide it.
    Positional { column: Column },
    /// The quad table's column at the row ids the positions list; `other`,
    /// the other reference index's run of the code, lists those rows where
    /// searching it costs less.
    ById { other: Option<OtherReference> },
}

impl Check {
    /// Whether the check reads a column of the run's own table.
    pub(super) fn is_positional(&self) -> bool {
        matches!(self.kind, CheckKind::Positional { .. })
    }
}

/// The other reference index's run of a by-id [`Check`]'s code, which lists
/// the rows holding it, in ascending order.
pub(super) struct OtherReference {
    pub(super) rid: Column,
    pub(super) run: Range<u64>,
}

/// A block's rows of the table a [`LocatedRun`] reads: a contiguous run of
/// it, or the ascending rows a reference or listed run and the checks kept.
pub(super) enum Rows {
    Run(Range<u64>),
    Ids(Vec<u64>),
}

impl Rows {
    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(super) fn len(&self) -> u64 {
        match self {
            Rows::Run(run) => run.end - run.start,
            Rows::Ids(ids) => ids.len() as u64,
        }
    }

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

    /// The rows as ascending ids, a run's listed out.
    pub(super) fn into_ids(self) -> Vec<u64> {
        match self {
            Rows::Run(run) => run.collect(),
            Rows::Ids(ids) => ids,
        }
    }
}

impl LocatedRun {
    /// The run at `positions` of `table`, its rows passing `checks`; no
    /// statistics asked yet.
    pub(super) fn new(
        codes: [Option<TermCode>; 4],
        positions: Range<u64>,
        table: RunTable,
        checks: Vec<Check>,
    ) -> Self {
        Self {
            codes,
            positions,
            table,
            checks,
            keeps: Vec::new(),
            relisting: None,
            statistics: Statistics::Settled,
        }
    }

    /// Whether every position of the run matches: no check, and no keep
    /// left to test, so its length is its count and a window of it is cut
    /// from its positions unread.
    pub(super) fn exact(&self) -> bool {
        self.checks.is_empty() && self.keeps.is_empty()
    }

    /// The run's positions in its table.
    pub(super) fn positions(&self) -> Range<u64> {
        self.positions.clone()
    }

    /// The run, emptied: no row of it matches.
    pub(super) fn clear_rows(&mut self) {
        self.positions = self.positions.start..self.positions.start;
    }

    /// The run, emptied, with nothing left to check, test or list: the
    /// statistics leave no row of it.
    pub(super) fn clear(&mut self) {
        self.clear_rows();
        self.checks.clear();
        self.keeps.clear();
        self.relisting = None;
    }

    /// The run narrowed to `positions`, within its own: the rows a keep's
    /// search leaves it (`located/keep.rs`).
    pub(super) fn narrow(&mut self, positions: Range<u64>) {
        debug_assert!(
            self.positions.start <= positions.start
                && positions.start <= positions.end
                && positions.end <= self.positions.end,
            "{positions:?} within {:?}",
            self.positions
        );
        self.positions = positions;
    }

    /// The run's rows, before their checks.
    pub(super) fn len(&self) -> u64 {
        self.positions.end - self.positions.start
    }

    /// The bits (`1 << slot`) of the run's positional checks.
    fn positional_bits(&self) -> u32 {
        self.checks
            .iter()
            .filter(|check| check.is_positional())
            .fold(0, |bits, check| bits | 1 << check.slot)
    }

    /// The rows at positions `at` of the run (not empty, within its
    /// [`len`](Self::len)) that match, in the run's order: those its checks,
    /// and the keeps its positions' zones class, keep (with neither, a
    /// sorted run's own positions, unread; otherwise
    /// [`passing_checks`](Self::passing_checks)) that its other keeps left
    /// to test admit ([`kept`](Self::kept)).
    pub(super) async fn block(&self, at: Range<u64>) -> Result<Rows> {
        observe!(LocatedBlock(at.end - at.start));
        let span = self.positions.start + at.start..self.positions.start + at.end;
        let zoned = self.zones().map_or(0, ZoneSet::bits);
        let rows = match (&self.table, self.checks.is_empty() && zoned == 0) {
            (RunTable::Sorted { .. }, true) => Rows::Run(span),
            _ => Rows::Ids(self.passing_checks(span).await?),
        };
        if self.keeps.is_empty() {
            return Ok(rows);
        }
        self.kept(rows, zoned).await
    }

    /// The row ids at positions `span` of the run's table that the checks
    /// keep, in the run's order: the positional checks, and a sorted run's
    /// keeps, zone by zone where zones class them (none keeps nothing, all
    /// keeps every row unread, a mixed zone checks the slots and tests the
    /// keeps it leaves unsettled, each run of zones of one class at once),
    /// then the checks by row id.
    async fn passing_checks(&self, span: Range<u64>) -> Result<Vec<u64>> {
        let mut rows = match self.zones() {
            None => self.checked_rows(span, self.positional_bits()).await?,
            Some(zones) => {
                let mut rows = Vec::new();
                for (class, part) in classed(zones, span) {
                    match class {
                        ZoneClass::None => note(counters::ZONE_NONE, part.end - part.start),
                        ZoneClass::All => {
                            note(counters::ZONE_ALL, part.end - part.start);
                            match &self.table {
                                RunTable::Sorted { .. } => rows.extend(part),
                                RunTable::Reference { rid, .. } => {
                                    rows.extend(rid.read(part).await?.iter())
                                }
                                RunTable::Listed { ids, .. } => {
                                    rows.extend(listed_at(ids, part).iter())
                                }
                            }
                        }
                        ZoneClass::Mixed { unsettled } => {
                            rows.extend(self.checked_rows(part, unsettled).await?);
                        }
                    }
                }
                rows
            }
        };
        for check in &self.checks {
            if rows.is_empty() {
                break;
            }
            if let CheckKind::ById { other } = &check.kind {
                rows = self.by_id(check, other.as_ref(), rows).await?;
            }
        }
        Ok(rows)
    }

    /// The rows at the positions of `span` (contiguous) that pass every
    /// positional check and keep in `bits` (a check's `1 << slot`, a keep's
    /// [`mask`](RunKeep::mask)): the checks' rows
    /// ([`positions_checked`](Self::positions_checked)) that the keeps
    /// admit ([`tested`](Self::tested)).
    async fn checked_rows(&self, span: Range<u64>, bits: u32) -> Result<Vec<u64>> {
        let rows = self.positions_checked(span, bits).await?;
        let keeps = self.keeps.iter().filter(|keep| keep.mask() & bits != 0);
        Ok(self.tested(rows, keeps).await?.into_ids())
    }

    /// The rows at the positions of `span` (contiguous) that pass every
    /// positional check in `bits` (`1 << slot`), in check order: the first
    /// read over the span, still contiguous, each other one at the
    /// positions the checks before it kept. A sorted run's rows are those
    /// positions, the span itself where no check is read; a reference
    /// run's, the row ids `rid` lists there, read over the span beside its
    /// check (its child's own `g`, the one column it holds) and picked in
    /// the same pass; a listed run's, its ids there.
    async fn positions_checked(&self, span: Range<u64>, bits: u32) -> Result<Rows> {
        let checks: Vec<(&Check, &Column)> = self
            .checks
            .iter()
            .filter_map(|check| match &check.kind {
                CheckKind::Positional { column } if bits & 1 << check.slot != 0 => {
                    Some((check, column))
                }
                _ => None,
            })
            .collect();
        let ids = match &self.table {
            RunTable::Sorted { .. } => None,
            RunTable::Reference { rid, .. } => Some(rid.read(span.clone()).await?),
            RunTable::Listed { ids, .. } => Some(listed_at(ids, span.clone())),
        };
        let Some(&(first, column)) = checks.first() else {
            return Ok(match ids {
                Some(ids) => Rows::Ids(ids.to_vec()),
                None => Rows::Run(span),
            });
        };
        if ids.is_some() {
            observe!(ReferenceGraphRead(span.end - span.start));
        }
        observe!(CheckRead(span.end - span.start));
        note(counters::CHECK_READ, span.end - span.start);
        let values = column.read(span.clone()).await?;
        let start = span.start;
        if let (Some(ids), [_]) = (&ids, checks.as_slice()) {
            return Ok(Rows::Ids(
                ids.iter()
                    .zip(values.iter())
                    .filter(|&(_, &value)| value == first.code)
                    .map(|(&id, _)| id)
                    .collect(),
            ));
        }
        let mut kept: Vec<u64> = span
            .zip(values.iter())
            .filter(|&(_, &value)| value == first.code)
            .map(|(position, _)| position)
            .collect();
        for &(check, column) in &checks[1..] {
            if kept.is_empty() {
                break;
            }
            kept = self.holding(column, check, kept).await?;
        }
        Ok(Rows::Ids(match ids {
            None => kept,
            Some(ids) => kept
                .iter()
                .map(|&position| ids[(position - start) as usize])
                .collect(),
        }))
    }

    /// Of a reference run's row ids `rows` (ascending), those holding
    /// `check`'s code. Where `other`, the other reference's run of the code,
    /// is located, the rows it lists too, where searching it costs less than
    /// reading the quad table's column at the rows ([`Column::listed_in`]):
    /// both lists ascend, so each row is searched in what is left of the
    /// other's `rid`s, which sit together in one index. Rows the search
    /// declines are read.
    async fn by_id(
        &self,
        check: &Check,
        other: Option<&OtherReference>,
        rows: Vec<u64>,
    ) -> Result<Vec<u64>> {
        let column = &self.table.columns()[check.slot];
        if let Some(other) = other
            && let Some(listed) = other
                .rid
                .listed_in(&rows, other.run.clone(), column)
                .await?
        {
            return Ok(listed);
        }
        self.holding(column, check, rows).await
    }

    /// The matches of the run's positions `part` (a zone's, one of
    /// `zones`'), as far as they are counted unread ([`ZoneMatches`]): none
    /// for a zone of class none, its rows for one of class all, and for a
    /// mixed zone with one check or keep unsettled there its recorded rows
    /// of the codes when the part is the whole zone
    /// ([`ZoneSet::recorded_in`]), else, for a positional check, its rows
    /// counted on the check's column's encoding ([`Column::count_eq`]); any
    /// other mixed zone's matches are known by reading its rows.
    async fn zone_matches(
        &self,
        zones: &ZoneSet,
        part: &ZonePart,
    ) -> Result<ZoneMatches> {
        let rows = part.rows.clone();
        let unsettled = match zones.class(part.zone) {
            ZoneClass::None => {
                note(counters::ZONE_NONE, rows.end - rows.start);
                return Ok(ZoneMatches::Counted(0));
            }
            ZoneClass::All => {
                note(counters::ZONE_ALL, rows.end - rows.start);
                return Ok(ZoneMatches::Counted(rows.end - rows.start));
            }
            ZoneClass::Mixed { unsettled } => unsettled,
        };
        if unsettled.count_ones() != 1 {
            return Ok(ZoneMatches::Unsettled(unsettled));
        }
        let bit = unsettled.trailing_zeros();
        if let Some(matches) = zones.recorded_in(bit, part) {
            observe!(ZoneRecorded(rows.end - rows.start));
            note(counters::ZONE_RECORDED, rows.end - rows.start);
            return Ok(ZoneMatches::Counted(matches));
        }
        let Some((check, column)) = self.positional(bit as usize) else {
            return Ok(ZoneMatches::Unsettled(unsettled));
        };
        observe!(ZoneCounted(rows.end - rows.start));
        note(counters::ZONE_COUNTED, rows.end - rows.start);
        Ok(ZoneMatches::Counted(
            column.count_eq(rows, check.code).await?,
        ))
    }

    /// The matches of the run's positions `part` (a zone's, one of
    /// `zones`'), counted: unread where the zones count them
    /// ([`zone_matches`](Self::zone_matches)), else read for the checks
    /// and keeps the zone leaves unsettled.
    async fn zone_count(&self, zones: &ZoneSet, part: &ZonePart) -> Result<u64> {
        Ok(match self.zone_matches(zones, part).await? {
            ZoneMatches::Counted(matches) => matches,
            ZoneMatches::Unsettled(bits) => {
                self.checked_rows(part.rows.clone(), bits).await?.len() as u64
            }
        })
    }

    /// The positional check of `slot`, with its column.
    fn positional(&self, slot: usize) -> Option<(&Check, &Column)> {
        self.checks.iter().find_map(|check| match &check.kind {
            CheckKind::Positional { column } if check.slot == slot => Some((check, column)),
            _ => None,
        })
    }

    /// The zones that decide the run's every check and keep, where the
    /// statistics class them all: the run's matches are counted zone by
    /// zone ([`zoned_window`](Self::zoned_window)), a keep the zones leave
    /// out narrowing them only as its rows are read.
    fn zoned(&self) -> Option<&ZoneSet> {
        let zones = self.zones()?;
        let bits = zones.bits();
        self.keeps
            .iter()
            .all(|keep| keep.mask() & bits != 0)
            .then_some(zones)
    }

    /// [`window_of_matches`](Self::window_of_matches) of a run decided by
    /// zones: the zone holding the window's first match found by the zones'
    /// counts ([`zone_matches`](Self::zone_matches)), the window read from
    /// there a zone at a time, and the count, when `whole`, finished by the
    /// counts of the zones past it ([`zone_count`](Self::zone_count)).
    pub(super) async fn zoned_window(
        &self,
        zones: &ZoneSet,
        offset: usize,
        limit: Option<usize>,
        whole: bool,
    ) -> Result<(u64, Rows)> {
        let run = &self.positions();
        let parts: Vec<ZonePart> = zones.parts(run.clone()).collect();
        let mut cursor = WindowCursor::new(offset, limit);
        // Until the zone holding the window's first match, each zone is
        // skipped by its count: unread where the zones count it, else read
        // once, its matches taken where the window starts in it.
        let mut before = true;
        let mut at = 0;
        while at < parts.len() && !cursor.is_full() {
            let part = &parts[at];
            at += 1;
            if before
                && let ZoneMatches::Counted(n) = self.zone_matches(zones, part).await?
                && cursor.skips(n as usize)
            {
                continue;
            }
            let rows = &part.rows;
            let kept = self
                .block(rows.start - run.start..rows.end - run.start)
                .await?
                .into_ids();
            if before && cursor.skips(kept.len()) {
                continue;
            }
            before = false;
            cursor.take(&kept);
        }
        let (window, counted) = cursor.finish(at == parts.len());
        let mut total = counted.at_least() as u64;
        if whole {
            for part in &parts[at..] {
                total += self.zone_count(zones, part).await?;
            }
        }
        Ok((total, Rows::Ids(window)))
    }

    /// Of `rows` (ascending), those holding `check`'s code in `column`, read
    /// at them (counted as `check_read`).
    async fn holding(&self, column: &Column, check: &Check, rows: Vec<u64>) -> Result<Vec<u64>> {
        observe!(CheckTaken {
            slot: check.slot,
            rows: rows.len() as u64
        });
        note(counters::CHECK_READ, rows.len() as u64);
        let values = column.take(&rows).await?;
        Ok(rows
            .into_iter()
            .zip(values.iter())
            .filter(|&(_, &value)| value == check.code)
            .map(|(row, _)| row)
            .collect())
    }

    /// The `(s, p, o, g)` code columns of a block's `rows`
    /// ([`column`](Self::column)).
    pub(super) async fn columns(&self, rows: &Rows) -> Result<[Buffer<TermCode>; 4]> {
        let mut out: [Buffer<TermCode>; 4] = Default::default();
        for (slot, column) in out.iter_mut().enumerate() {
            *column = self.column(slot, rows).await?;
        }
        Ok(out)
    }

    /// The code columns `wanted` of a block's `rows`, in that order
    /// ([`column`](Self::column)): no other column is read.
    async fn columns_of(
        &self,
        rows: &Rows,
        wanted: &[QuadColumn],
    ) -> Result<Vec<Buffer<TermCode>>> {
        let mut out = Vec::with_capacity(wanted.len());
        for column in wanted {
            out.push(self.column(column.index(), rows).await?);
        }
        Ok(out)
    }

    /// Slot `slot`'s codes at a block's `rows`: a bound slot's code repeated,
    /// a free one's read from its column ([`Column::read`], [`Column::take`]).
    pub(super) async fn column(&self, slot: usize, rows: &Rows) -> Result<Buffer<TermCode>> {
        let read = &self.table.columns()[slot];
        Ok(match (self.codes[slot], rows) {
            (Some(code), _) => vortex_buffer::BufferMut::full(code, rows.len() as usize).freeze(),
            (None, Rows::Run(run)) => read.read(run.clone()).await?,
            (None, Rows::Ids(ids)) => read.take(ids).await?,
        })
    }

    /// The window `offset..offset + limit` (`None`: to the last) of the
    /// run's matches, beside their number: with no slot checked the run's
    /// length, and only the window's rows read; otherwise the whole run is
    /// counted, zone by zone where the statistics decide it and a block at a
    /// time where they do not, and only the rows in the window are held.
    pub(super) async fn window(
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
    pub(super) async fn window_rows(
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
    pub(super) async fn count(&mut self, offset: usize, limit: Option<usize>) -> Result<u64> {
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
    /// run's first rows fill reads them row by row and asks nothing, and
    /// one they leave short asks them once its walk has read
    /// [`FIRST_GAP_BLOCK`] rows ([`window_of_matches`](Self::window_of_matches)).
    /// A window taking no row reads none and asks nothing.
    async fn window_ids(&mut self, offset: usize, limit: Option<usize>) -> Result<Rows> {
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
    /// row, where the checks stop. A run the statistics decide, with no keep
    /// left to test, goes zone by zone ([`zoned_window`](Self::zoned_window)),
    /// skipping the zones before the window by their counts, from their
    /// classes and recorded values, unread; any other checked or kept run is
    /// read a block at a time, from its first block
    /// ([`first_block`](Self::first_block)) each next one four times as many
    /// rows up to [`FIRST_GAP_BLOCK`], then twice as many up to [`GAP_BLOCK`]
    /// ([`next_block`]), its checks still decided zone by zone where the
    /// statistics class them: a window near the run's start reads little of
    /// it, and one whose test has cost more than its set's listing reads the
    /// rest of the run listed ([`relisted`](Self::relisted)). A walk that
    /// starts before the statistics are asked, a first window's
    /// ([`window_ids`](Self::window_ids)), asks them once it has read
    /// [`FIRST_GAP_BLOCK`] rows, then starts over where they decide the run
    /// (its window cut from its positions, or found zone by zone) and goes
    /// on otherwise.
    pub(super) async fn window_of_matches(
        &mut self,
        offset: usize,
        limit: Option<usize>,
        whole: bool,
    ) -> Result<(u64, Rows)> {
        if let Some(zones) = self.zoned() {
            return self.zoned_window(zones, offset, limit, whole).await;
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
                // Where they now decide the run, the window is found from
                // its start without reading the rows before it.
                if self.exact() || self.zoned().is_some() {
                    return Box::pin(self.window_of_matches(offset, limit, whole)).await;
                }
                continue;
            }
            if self.relisting.is_some() && self.relisted(at).await? {
                at = 0;
                continue;
            }
            let next = at.saturating_add(block).min(self.len());
            let kept = self.block(at..next).await?.into_ids();
            cursor.take(&kept);
            at = next;
            block = next_block(block);
        }
        let (window, total) = cursor.finish(at >= self.len());
        Ok((total.at_least() as u64, Rows::Ids(window)))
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
    pub(super) fn first_block(&self, reach: usize) -> u64 {
        let by_id = self
            .checks
            .iter()
            .any(|check| matches!(check.kind, CheckKind::ById { .. }));
        match by_id {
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
    pub(super) fn chunks(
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

/// A listed run's rows at its positions `at`, shared with its list.
fn listed_at(ids: &Buffer<u64>, at: Range<u64>) -> Buffer<u64> {
    ids.slice(at.start as usize..at.end as usize)
}

/// What a run's zones tell of the matches at a zone's positions, unread
/// ([`zone_matches`](LocatedRun::zone_matches)).
enum ZoneMatches {
    /// So many, by the zone's class, a record or a column's encoding.
    Counted(u64),
    /// Known by reading the rows for the checks and keeps these bits name.
    Unsettled(u32),
}

/// The parts of `span` ([`ZoneSet::parts`]) with their zones' classes, a
/// part joined to the one before it where both are of one class, unsettled
/// checks and keeps included, so each such run of zones is read at once.
fn classed(zones: &ZoneSet, span: Range<u64>) -> Vec<(ZoneClass, Range<u64>)> {
    let mut classed: Vec<(ZoneClass, Range<u64>)> = Vec::new();
    for ZonePart { zone, rows } in zones.parts(span) {
        let class = zones.class(zone);
        match classed.last_mut() {
            Some((last, joined)) if *last == class && joined.end == rows.start => {
                joined.end = rows.end
            }
            _ => classed.push((class, rows)),
        }
    }
    classed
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
pub(super) const GAP_BLOCK: u64 = 1 << 16;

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
