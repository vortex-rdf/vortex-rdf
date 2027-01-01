//! Reading a located run: its rows a block at a time, each block checked
//! as it is read (zone by zone where the statistics class them). Its
//! windows, counts and streams are in [`window`].

use super::column::{Column, Columns};
use super::keep::{RowTest, RunKeep};
use super::listed::{ListedRows, Relisting};
use super::plan::{LocatedTables, REFERENCES};
use super::statistics::Statistics;
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::StoreTable;
use crate::store::probes::filled;
use crate::store::schema::{GRAPH_SLOT, QuadColumn, TermCode};
use std::borrow::Cow;
use std::ops::Range;
use std::sync::Arc;
use vortex_buffer::Buffer;

use crate::counters::{self, note};
use crate::zone_stats::zone_set::{ZoneClass, ZoneSet};

mod window;

pub(super) use window::GAP_BLOCK;

/// The run answering a pattern, as [`located_run`](VortexRdfStore::located_run)
/// finds it: its positions in a table ([`RunTable`]) and the checks a
/// position passes to match ([`Check`]). It names its tables and reads their
/// columns ([`Column`]: a file's chunk probes, or an in-memory base's
/// probes) where their base keeps them, so a window or a stream of it reads
/// only what it needs.
pub(super) struct LocatedRun<'a> {
    /// The base's tables, those the run reads resolved when it was located
    /// ([`Tables::run`](super::plan::Tables::run)). Borrowed from the store
    /// that located it, so a lookup of a few rows counts no handle: threads
    /// that read one store at once would pass the count from core to core,
    /// which takes them longer than the lookup. A stream's run holds a
    /// handle of its own ([`into_owned`](Self::into_owned)).
    pub(super) tables: Cow<'a, Arc<LocatedTables>>,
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
    /// A set or range left to test that a window may still list
    /// ([`relisted`](Self::relisted)), passed up for the rows the window
    /// was estimated to reach.
    pub(super) relisting: Option<Box<Relisting>>,
    /// What the run knows of its base's statistics: to ask, until a read
    /// needs them ([`ask_statistics`](Self::ask_statistics)); once asked,
    /// the zones of its positional checks and keeps over its table, and of
    /// its graph checked by row id and its other keeps over the table they
    /// are read from, where zone maps class them ([`run_zones`],
    /// [`row_zones`]); or nothing left to class, and every row checked and
    /// tested.
    ///
    /// [`row_zones`]: super::statistics::row_zones
    pub(super) statistics: Statistics,
}

/// The table a [`LocatedRun`]'s positions are in.
#[derive(Clone)]
pub(super) enum RunTable {
    /// A sorted table: the positions are its rows, which its `(s, p, o, g)`
    /// columns read, ascending in the key after the run's bound prefix
    /// ([`sorted_slot`](super::plan::sorted_slot)); a view's run, which binds
    /// nothing and searches nothing, reads the quad table's rows, sorted or
    /// not (`located/view.rs`).
    Sorted { table: StoreTable },
    /// A reference child, by its [`REFERENCES`] index: its `rid` lists,
    /// ascending, the quad-table row at each position, which the quad
    /// table's `(s, p, o, g)` columns (whether or not it is sorted) read.
    /// `span` is the quad table's rows a subject range cut the run to, where
    /// one did, which hold the ids left: a set or range listed from the
    /// run's other reference index is cut to them too
    /// (`located/listed.rs`), as that index's rows of a code outside them,
    /// though they hold the run's own code, are none of the run's.
    Reference {
        index: usize,
        span: Option<Range<u64>>,
    },
    /// The quad-table rows a set or range keep lists in that slot's own index
    /// (`located/listed.rs`): `rows` lists them, one a position, and the quad
    /// table's columns read them, as a reference run's are read at its
    /// `rid`s. They ascend, but where [`ListedRows`] keeps where each
    /// run of the keep's codes that the checks in place leave rows of ends
    /// among them, or leaves a range's slice holding those runs unread:
    /// those runs, each ascending, then come as the index lists
    /// them, for a count to take unmerged, unread where nothing is left to
    /// check, else walked a run at a time where they are long enough
    /// ([`counts_unmerged`](LocatedRun::counts_unmerged)), and where the
    /// listing checked none of their rows in place, read in place from the
    /// index, a range's slice split into them first in memory. A count over
    /// shorter runs, and any other read, lists and merges them first
    /// ([`merge_listed`](LocatedRun::merge_listed)).
    Listed { rows: ListedRows },
}

impl RunTable {
    /// The table the run's rows are read in: a sorted table, at its
    /// positions, or the quad table, at a reference or listed run's row ids.
    pub(super) fn rows_table(&self) -> StoreTable {
        match self {
            RunTable::Sorted { table } => *table,
            RunTable::Reference { .. } | RunTable::Listed { .. } => StoreTable::Quads,
        }
    }

    /// The table the positions are in, whose zone maps class them; `None`
    /// for a listed run, whose positions are in its list of row ids, which
    /// no zone map classes.
    pub(super) fn store_table(&self) -> Option<StoreTable> {
        match self {
            RunTable::Sorted { table } => Some(*table),
            RunTable::Reference { index, .. } => Some(REFERENCES[*index].0),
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
    Positional,
    /// The quad table's column at the row ids the positions list; `other`,
    /// the other reference index's run of the code, lists those rows where
    /// searching it costs less.
    ById { other: Option<OtherReference> },
}

impl Check {
    /// Whether the check reads a column of the run's own table.
    pub(super) fn is_positional(&self) -> bool {
        matches!(self.kind, CheckKind::Positional)
    }

    /// Whether zones may decide the check: one reading a column of the
    /// run's own table, by its positions' zones, or the graph's by row id,
    /// by the quad table's zones at the rows ([`row_zones`]), where a store's
    /// graphs gather as its subjects' quads share one. Another slot's codes
    /// by row id span most of a zone of the quad table, which sorts by
    /// subject, so its zones leave the check to its rows.
    ///
    /// [`row_zones`]: super::statistics::row_zones
    pub(super) fn zoned(&self) -> bool {
        self.is_positional() || self.slot == GRAPH_SLOT
    }
}

/// The run of a by-id [`Check`]'s code in the other reference index
/// (`index`, in [`REFERENCES`]), whose `rid` lists the rows holding it, in
/// ascending order.
pub(super) struct OtherReference {
    pub(super) index: usize,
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

    /// The rows as ascending ids, a run's listed out.
    pub(super) fn into_ids(self) -> Vec<u64> {
        match self {
            Rows::Run(run) => run.collect(),
            Rows::Ids(ids) => ids,
        }
    }
}

/// A chunk's rows, borrowed where they are held ([`Rows`]): a stream's
/// chunk, read without copying the ids out
/// ([`columns_of`](LocatedRun::columns_of)).
pub(super) enum RowsRef<'a> {
    Run(Range<u64>),
    Ids(&'a [u64]),
}

impl RowsRef<'_> {
    pub(super) fn len(&self) -> u64 {
        match self {
            RowsRef::Run(run) => run.end - run.start,
            RowsRef::Ids(ids) => ids.len() as u64,
        }
    }
}

impl<'a> LocatedRun<'a> {
    /// The run at `positions` of `table`, one of `tables` whose columns it
    /// reads are resolved, its rows passing `checks`; no statistics asked
    /// yet.
    pub(super) fn new(
        tables: Cow<'a, Arc<LocatedTables>>,
        codes: [Option<TermCode>; 4],
        positions: Range<u64>,
        table: RunTable,
        checks: Vec<Check>,
    ) -> Self {
        Self {
            tables,
            codes,
            positions,
            table,
            checks,
            keeps: Vec::new(),
            relisting: None,
            statistics: Statistics::Settled,
        }
    }

    /// The run with a handle of its own to its base's tables, for a stream,
    /// which may outlive the store that located it.
    pub(super) fn into_owned(self) -> LocatedRun<'static> {
        LocatedRun {
            tables: Cow::Owned(self.tables.into_owned()),
            codes: self.codes,
            positions: self.positions,
            table: self.table,
            checks: self.checks,
            keeps: self.keeps,
            relisting: self.relisting,
            statistics: self.statistics,
        }
    }

    /// The `(s, p, o, g)` columns the run's rows are read from
    /// ([`RunTable::rows_table`]).
    pub(super) fn row_columns(&self) -> &Columns {
        self.tables.columns(self.table.rows_table())
    }

    /// The column a positional check of `slot` reads at the run's positions:
    /// a reference child's own `g`, the one code column it holds, or the
    /// sorted table's.
    fn checked_column(&self, slot: usize) -> &Column {
        match self.table {
            RunTable::Reference { index, .. } => self.tables.reference_graph(index),
            RunTable::Sorted { .. } => &self.row_columns()[slot],
            RunTable::Listed { .. } => unreachable!("a listed run's checks are by row id"),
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
    /// search leaves it (`located/keep/search.rs`).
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
    /// [`len`](Self::len)) that match, in the run's order: those its
    /// positional checks, and the keeps its positions' zones class, keep
    /// (with neither, a sorted run's own positions, unread; otherwise
    /// [`passing_checks`](Self::passing_checks)) that its checks by row id
    /// and other keeps left to test pass ([`kept`](Self::kept)).
    pub(super) async fn block(&self, at: Range<u64>) -> Result<Rows> {
        observe!(LocatedBlock(at.end - at.start));
        let span = self.positions.start + at.start..self.positions.start + at.end;
        let zoned = self.zones().map_or(0, ZoneSet::bits);
        let rows = match (&self.table, self.checks.is_empty() && zoned == 0) {
            (RunTable::Sorted { .. }, true) => Rows::Run(span),
            _ => Rows::Ids(self.passing_checks(span).await?),
        };
        self.kept(rows, zoned).await
    }

    /// The row ids at positions `span` of the run's table that its
    /// positional checks keep, in the run's order, and a sorted run's keeps
    /// its positions' zones class: zone by zone where zones class them (none
    /// keeps nothing, all keeps every row unread, a mixed zone checks the
    /// slots and tests the keeps it leaves unsettled, each run of zones of
    /// one class at once).
    async fn passing_checks(&self, span: Range<u64>) -> Result<Vec<u64>> {
        Ok(match self.zones() {
            None => self.checked_rows(span, self.positional_bits()).await?,
            Some(zones) => {
                let mut rows = Vec::new();
                for (class, part) in zones.runs_in_order(span) {
                    match class {
                        ZoneClass::None => note(counters::ZONE_NONE, part.end - part.start),
                        ZoneClass::All => {
                            note(counters::ZONE_ALL, part.end - part.start);
                            match &self.table {
                                RunTable::Sorted { .. } => rows.extend(part),
                                RunTable::Reference { index, .. } => {
                                    rows.extend(self.tables.rid(*index).read(part).await?.iter())
                                }
                                RunTable::Listed { rows: listed } => {
                                    rows.extend(listed.at(part).await?.iter())
                                }
                            }
                        }
                        ZoneClass::Mixed { unsettled } => {
                            let checked = self.checked_rows(part, unsettled).await?;
                            // The first rows found are kept as they are,
                            // not copied.
                            if rows.is_empty() {
                                rows = checked;
                            } else {
                                rows.extend(checked);
                            }
                        }
                    }
                }
                rows
            }
        })
    }

    /// The rows at the positions of `span` (contiguous) that pass every
    /// positional check and keep in `bits` (a check's `1 << slot`, a keep's
    /// [`mask`](RunKeep::mask)): the checks' rows
    /// ([`positions_checked`](Self::positions_checked)) that the keeps
    /// admit ([`tested`](Self::tested)).
    pub(super) async fn checked_rows(&self, span: Range<u64>, bits: u32) -> Result<Vec<u64>> {
        let rows = self.positions_checked(span, bits).await?;
        let keeps: Vec<RowTest> = self
            .keeps
            .iter()
            .filter(|keep| keep.mask() & bits != 0)
            .map(RowTest::Keep)
            .collect();
        Ok(self.tested(rows, &keeps).await?.into_ids())
    }

    /// The rows at the positions of `span` (contiguous) that pass every
    /// positional check in `bits` (`1 << slot`), in check order: the first
    /// read over the span, still contiguous, each other one at the
    /// positions the checks before it kept. A sorted run's rows are those
    /// positions, the span itself where no check is read; a reference
    /// run's, the row ids `rid` lists there, read over the span beside its
    /// check (its child's own `g`, the one column it holds) and picked in
    /// the same pass; a listed run's, its rows there ([`ListedRows::at`]).
    async fn positions_checked(&self, span: Range<u64>, bits: u32) -> Result<Rows> {
        let checks: Vec<(&Check, &Column)> = self
            .checks
            .iter()
            .filter(|check| check.is_positional() && bits & 1 << check.slot != 0)
            .map(|check| (check, self.checked_column(check.slot)))
            .collect();
        let ids = match &self.table {
            RunTable::Sorted { .. } => None,
            RunTable::Reference { index, .. } => {
                Some(self.tables.rid(*index).read(span.clone()).await?)
            }
            RunTable::Listed { rows } => Some(rows.at(span.clone()).await?),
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
            return Ok(Rows::Ids(rows_holding(
                first.code,
                &values,
                ids.iter().copied(),
            )));
        }
        let mut kept = rows_holding(first.code, &values, span);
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

    /// Of a reference or listed run's row ids `rows` (ascending, not
    /// empty), those holding `check`'s code, a check by row id: those
    /// `other` lists ([`listed_by`](Self::listed_by)), else those the quad
    /// table's column holds it at, read at them
    /// ([`holding`](Self::holding)).
    pub(super) async fn by_id(
        &self,
        check: &Check,
        other: Option<&OtherReference>,
        rows: Vec<u64>,
    ) -> Result<Vec<u64>> {
        if let Some(listed) = self.listed_by(check, other, &rows).await? {
            return Ok(listed);
        }
        self.holding(&self.row_columns()[check.slot], check, rows)
            .await
    }

    /// Of a reference or listed run's row ids `rows` (ascending, not
    /// empty), those `other`, the other reference's run of `check`'s code,
    /// lists too, where it is located and searching it costs less than
    /// reading the quad table's column at the rows ([`Column::listed_in`]):
    /// both lists ascend, so each row is searched in what is left of the
    /// other's `rid`s, which sit together in one index. `None`, for the
    /// rows to be read: no such run, or the search declines.
    pub(super) async fn listed_by(
        &self,
        check: &Check,
        other: Option<&OtherReference>,
        rows: &[u64],
    ) -> Result<Option<Vec<u64>>> {
        let Some(other) = other else {
            return Ok(None);
        };
        let column = &self.row_columns()[check.slot];
        let rid = self.tables.rid(other.index);
        rid.listed_in(rows, other.run.clone(), column).await
    }

    /// The positional check of `slot`, with its column.
    pub(super) fn positional(&self, slot: usize) -> Option<(&Check, &Column)> {
        let mut checks = self.checks.iter();
        let check = checks.find(|check| check.is_positional() && check.slot == slot)?;
        Some((check, self.checked_column(slot)))
    }

    /// Of `rows` (ascending), those holding `check`'s code in `column`, read
    /// at them ([`checked_at`]).
    async fn holding(
        &self,
        column: &Column,
        check: &Check,
        mut rows: Vec<u64>,
    ) -> Result<Vec<u64>> {
        let values = checked_at(column, check, &rows).await?;
        // Narrowed in place: a collect of the rows that hold it would grow
        // its list as it filled.
        let mut values = values.iter();
        rows.retain(|_| values.next() == Some(&check.code));
        Ok(rows)
    }

    /// The `(s, p, o, g)` code columns of a block's `rows`, each read as
    /// [`column`](Self::column) reads a chunk's but ids past the point-read
    /// cap, taken at once ([`Column::take`]).
    pub(super) async fn columns(&self, rows: &Rows) -> Result<[Buffer<TermCode>; 4]> {
        let mut out: [Buffer<TermCode>; 4] = Default::default();
        let columns = self.row_columns();
        for (slot, column) in out.iter_mut().enumerate() {
            let read = &columns[slot];
            *column = match (self.codes[slot], rows) {
                (Some(code), _) => repeated(code, rows),
                (None, Rows::Run(run)) => read.read(run.clone()).await?,
                (None, Rows::Ids(ids)) => read.take(ids).await?,
            };
        }
        Ok(out)
    }

    /// The code columns `wanted` of a chunk's `rows`, in that order
    /// ([`column`](Self::column)): no other column is read.
    pub(super) async fn columns_of(
        &self,
        rows: RowsRef<'_>,
        wanted: &[QuadColumn],
    ) -> Result<Vec<Buffer<TermCode>>> {
        let mut out = Vec::with_capacity(wanted.len());
        for column in wanted {
            out.push(self.column(column.index(), &rows).await?);
        }
        Ok(out)
    }

    /// Slot `slot`'s codes at a chunk's `rows`: a bound slot's code repeated,
    /// a free one's read from its column ([`Column::read`]), its ids through
    /// the leaves' probes however many ([`Column::take_in_points`]), where a
    /// whole read takes more than a point read's worth at once.
    async fn column(&self, slot: usize, rows: &RowsRef<'_>) -> Result<Buffer<TermCode>> {
        let read = &self.row_columns()[slot];
        Ok(match (self.codes[slot], rows) {
            (Some(code), _) => Buffer::from(filled(code, rows.len() as usize)),
            (None, RowsRef::Run(run)) => read.read(run.clone()).await?,
            (None, RowsRef::Ids(ids)) => read.take_in_points(ids).await?,
        })
    }

    /// Whether the run checks a bound slot at the quad table's rows
    /// ([`CheckKind::ById`]), each row a read of that table at its id.
    pub(super) fn checks_by_id(&self) -> bool {
        self.checks
            .iter()
            .any(|check| matches!(check.kind, CheckKind::ById { .. }))
    }
}

/// A bound slot's code at each of a block's `rows`.
fn repeated(code: TermCode, rows: &Rows) -> Buffer<TermCode> {
    Buffer::from(filled(code, rows.len() as usize))
}

/// Of a span's `rows`, those whose value in `values`, one a row, is `code`.
fn rows_holding(
    code: TermCode,
    values: &Buffer<TermCode>,
    rows: impl Iterator<Item = u64>,
) -> Vec<u64> {
    // A short span's list is never grown: collected, it would be as it
    // fills, by `realloc`, which glibc serves under a lock.
    let mut held = Vec::with_capacity(values.len().min(SPAN_ROOM));
    let holding = rows.zip(values.iter()).filter(|&(_, &value)| value == code);
    held.extend(holding.map(|(row, _)| row));
    held
}

/// Rows of a span that [`rows_holding`] makes room for at once at most:
/// 32 KiB of ids, where a whole block's would be half a mebibyte.
const SPAN_ROOM: usize = 1 << 12;

/// `column`'s values at `rows` (ascending), read for `check` (counted as
/// `check_read`).
pub(super) async fn checked_at(
    column: &Column,
    #[cfg_attr(not(test), allow(unused_variables))] check: &Check,
    rows: &[u64],
) -> Result<Buffer<TermCode>> {
    observe!(CheckTaken {
        slot: check.slot,
        rows: rows.len() as u64
    });
    note(counters::CHECK_READ, rows.len() as u64);
    column.take(rows).await
}
