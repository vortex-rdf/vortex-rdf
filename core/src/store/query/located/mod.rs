//! Point lookups by term code from a located run: a pattern of codes whose
//! bound positions are a prefix of the quad table's `(s, p, o, g)` order, of
//! `index:posg`'s `(p, o, s, g)` or of `index:ospg`'s `(o, s, p, g)` is one
//! contiguous run of that table, found by binary search of its chunk probes
//! and read by the unbound columns only. A bound `p` or `o` is also a run of
//! a reference index, `index:ref-p` or `index:ref-o`, whose `rid`s are the
//! quad-table rows to read. A nested-loop join's per-binding probe is the
//! caller: it holds codes, and its result is a few rows.
//!
//! A [`Probe`] is answered from a located run when one answers its pattern
//! ([`count_probe`](VortexRdfStore::count_probe),
//! [`probe_codes`](VortexRdfStore::probe_codes),
//! [`probe_code_chunks`](VortexRdfStore::probe_code_chunks),
//! [`probe_code_bounds`](VortexRdfStore::probe_code_bounds),
//! [`probe_value_counts`](VortexRdfStore::probe_value_counts), and
//! [`find_probe`](VortexRdfStore::find_probe), which reads its rows in a
//! second call) and applies its keeps: by a bound slot's code, by a search of
//! the slot the run sorts, by the rows a set or range lists in its slot's own
//! index, or by a test of the run's rows, at most
//! [`GAP_ROWS`](statistics::GAP_ROWS) of them. Its terms are looked up as
//! codes first, one dictionary search each, on a store whose rows are all in
//! its term dictionary; any other probe is answered through the general match
//! of its codes. A located run's rows that the other bound slots are checked
//! at, and its keeps tested at, are checked as they are read, and nothing is
//! kept on the store between calls: a window checks its run again, where a
//! stream holds its position in the run and reads each row once. A
//! by-reference view's waiting keeps are read from the same run, that of the
//! pattern its pending ids are the matches of
//! ([`located_pattern_rows`](VortexRdfStore::located_pattern_rows)).
//!
//! The run itself lives in ten modules: [`plan`] chooses the run that answers
//! a pattern, [`found`] holds it until its caller reads it, [`keep`] applies a
//! probe's keeps to it, [`listed`] reads a set or range keep of it from its
//! slot's own index, [`run`] reads it, [`zoned`] by the zones its statistics
//! class, [`column`] searches and reads its tables' columns, a file's or an
//! in-memory base's alike, [`statistics`] asks the base's whole-column bounds
//! and zone maps which of its rows its checks and keeps leave, [`view`] reads
//! a view's rows as one, where they are one run of base rows that no filter
//! waits on, and [`aggregate`] reads one column of a run for an aggregate over
//! it, at the run's two ends or its boundaries where its table sorts the
//! column. Only their file variants need the `file-io` feature: without it
//! (wasm) an in-memory store locates runs as a native one does.

use std::borrow::Cow;
use std::ops::Range;
use std::sync::Arc;

use vortex_buffer::Buffer;

use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::StoreTable;
use crate::store::schema::TermCode;
use crate::{CodeChunkStream, Keep, Probe, QuadColumn};
pub use found::FoundProbe;
use keep::{EveryRow, RunKept};
use run::{LocatedRun, RunTable};

/// Whether [`VortexRdfStore::locate_codes`] answers at all, and a probe
/// reads a located run: `VORTEX_RDF_LOCATE=0` (an ablation switch, read
/// once) makes them decline every pattern, so callers take the general
/// match. Unset is on.
pub fn locate_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("VORTEX_RDF_LOCATE").as_deref() != Ok("0"))
}

/// Whether a read of every row of a reference run, of a pattern binding
/// the slots `bound`, would test each of `keeps` at the run's rows, and so
/// pass over the run's ids
/// ([`located_pattern_rows`](VortexRdfStore::located_pattern_rows)): no
/// keep on a bound slot, which its code decides, nor a set or range on `p`
/// or `o`, which the run may list from that slot's own index
/// ([`LocatedRun::keep`]), nor, over a base sorted by subject
/// (`subject_sorted`), a subject range, which the run is cut to, the one
/// keep a reference run searches. Decided before the pattern's codes or
/// its run are looked up.
pub(in crate::store::query) fn every_row_tested(
    bound: [bool; 4],
    keeps: &[(QuadColumn, &Keep)],
    subject_sorted: bool,
) -> bool {
    !keeps.is_empty()
        && keeps.iter().all(|(column, keep)| {
            let slot = column.index();
            let listed = plan::REFERENCES.iter().any(|&(_, key)| key == slot);
            let cut = subject_sorted && *column == QuadColumn::S && matches!(keep, Keep::Range(..));
            !bound[slot] && !keep.is_empty() && !listed && !cut
        })
}

/// What a keep tells, before reading, of whether a run moves to the quad
/// table's rows of a subject range
/// ([`run_move_now`](VortexRdfStore::run_move_now)).
pub(in crate::store::query) enum RunMove {
    /// The run stays.
    Stays,
    /// The run moves to these rows of the quad table, where they are
    /// admitted ([`moved_run_at`](keep::moved_run_at)).
    To(Range<u64>),
    /// The base's subject column is a file's, whose searches for the rows
    /// of `range` may read: they tell.
    Unsearched { range: [TermCode; 2], run_rows: u64 },
    /// The located run may not be the run asked of, nor answer unread: the
    /// caller asks it.
    Unlocated,
}

/// What the located run of a pattern answers for a read of keeps
/// ([`located_pattern_rows`](VortexRdfStore::located_pattern_rows)).
#[derive(Debug, PartialEq, Eq)]
pub(in crate::store::query) enum PatternRows {
    /// The base rows the keeps leave, ascending, as far as the read reaches.
    Kept(Vec<u64>),
    /// This read is the caller's to pass: one of every row that would test
    /// at every row of the run, which a window may still walk.
    Passed,
    /// Every read is the caller's to pass, whatever it reaches: no reference
    /// run answers the pattern, or its run declines the keeps for the
    /// general match, decided by the store and the keeps alone.
    Declined,
}

/// A by-reference run cut to the rows of the subject ranges kept of it, with
/// nothing left to check or test at its rows
/// ([`located_pattern_cut`](VortexRdfStore::located_pattern_cut)): its
/// length is the count of those rows, and a read of them starts from it, the
/// pattern's run neither located nor cut again ([`rows`](Self::rows)).
pub(in crate::store::query) struct CutRun {
    /// The base's tables, which a read of the rows reads.
    tables: Arc<LocatedTables>,
    codes: [Option<TermCode>; 4],
    positions: Range<u64>,
    table: RunTable,
}

impl CutRun {
    /// The cut `run` left, its keeps all applied.
    fn of(run: LocatedRun<'_>) -> Self {
        Self {
            codes: run.codes,
            positions: run.positions(),
            table: run.table,
            tables: run.tables.into_owned(),
        }
    }

    /// The number of rows the cut holds, none of them read.
    pub(in crate::store::query) fn len(&self) -> usize {
        (self.positions.end - self.positions.start) as usize
    }

    /// The base rows, ascending, of the cut's first `reach` rows
    /// (`usize::MAX`: every one), walked as a read of the located run walks
    /// it once its keeps are applied
    /// ([`located_pattern_rows`](VortexRdfStore::located_pattern_rows)): the
    /// ids it returns, and no other, read.
    pub(in crate::store::query) async fn rows(&self, reach: usize) -> Result<Vec<u64>> {
        let limit = (reach != usize::MAX).then_some(reach);
        let (tables, table) = (Cow::Borrowed(&self.tables), self.table.clone());
        let positions = self.positions.clone();
        let mut run = LocatedRun::new(tables, self.codes, positions, table, Vec::new());
        Ok(run.window_ids(0, limit).await?.into_ids())
    }
}

/// The probe of `pattern` with every keep of `keeps`, in order, and the
/// window of its first `limit` matches (`None`: every one), as a view's read
/// of a pattern's located run applies them
/// ([`located_pattern_rows`](VortexRdfStore::located_pattern_rows)).
fn pattern_probe(
    pattern: CodePattern,
    keeps: &[(QuadColumn, &Keep)],
    limit: Option<usize>,
) -> Probe {
    let mut probe = Probe::from(pattern).window(0, limit);
    for (column, keep) in keeps {
        probe = probe.keep(*column, (*keep).clone());
    }
    probe
}

/// Whether a read of every row of `run`, its keeps applied, is the caller's
/// pass over its ids: a reference run no subject range cut that checks a
/// bound slot by row id
/// ([`located_pattern_rows`](VortexRdfStore::located_pattern_rows)).
fn passes_whole(run: &LocatedRun<'_>) -> bool {
    matches!(run.table, RunTable::Reference { span: None, .. }) && run.checks_by_id()
}

/// A quad pattern of term codes, as [`locate_codes`](VortexRdfStore::locate_codes)
/// takes it and a [`Probe`] of codes is made from; `None` is free.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CodePattern {
    pub subject: Option<TermCode>,
    pub predicate: Option<TermCode>,
    pub object: Option<TermCode>,
    pub graph: Option<TermCode>,
}

impl CodePattern {
    /// The pattern with these slots bound.
    pub fn new(
        subject: Option<TermCode>,
        predicate: Option<TermCode>,
        object: Option<TermCode>,
        graph: Option<TermCode>,
    ) -> Self {
        Self {
            subject,
            predicate,
            object,
            graph,
        }
    }

    /// The code each slot is bound to, `(s, p, o, g)`.
    pub(in crate::store::query) fn slots(&self) -> [Option<TermCode>; 4] {
        [self.subject, self.predicate, self.object, self.graph]
    }
}

/// The answer of [`locate_codes`](VortexRdfStore::locate_codes): how many
/// quads match, and the window's rows as the `(s, p, o, g)` code columns, in
/// the order of the table that located them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocatedCodes {
    /// Quads matching the pattern, before the window.
    pub total: u64,
    /// The window's `(s, p, o, g)` codes, one buffer per column.
    pub columns: [Buffer<TermCode>; 4],
}

impl VortexRdfStore {
    /// Whether a located run can answer any probe of this view: locating is
    /// on ([`locate_enabled`]), every row is in the term dictionary
    /// ([`is_code_view`](Self::is_code_view)), and the view selects every row
    /// (a narrowed or pending selection is the general match's to read).
    /// Whether one answers a given pattern is then
    /// [`located_run`](Self::located_run)'s to say.
    pub(in crate::store::query) fn can_locate(&self) -> bool {
        locate_enabled() && self.is_code_view() && self.quads.selection.is_all()
    }

    /// The located run of `probe`'s pattern: a probe binding codes alone
    /// (the reads look its terms up first, [`coded`](Self::coded)) whose
    /// pattern a run answers ([`locate_codes`](Self::locate_codes) says when
    /// one does); `None` for any other probe.
    ///
    /// Its reader narrows it by the probe's keeps in place
    /// ([`LocatedRun::keep`]), and leaves the probe to the general match
    /// where the run declines one. Narrowed here instead, the run would be
    /// copied on its way to its reader on every probe, keeps or none, rather
    /// than built where its reader keeps it.
    async fn probe_run(&self, probe: &Probe) -> Result<Option<LocatedRun<'_>>> {
        match probe.code_pattern() {
            Some(pattern) => self.located_run(pattern).await,
            None => Ok(None),
        }
    }

    /// [`count_probe`](Self::count_probe) of a probe a located run answers
    /// ([`probe_run`](Self::probe_run)), `None` for any other: with a limit,
    /// the window's rows, the run checked no further than its last; without
    /// one, the whole run's count less the offset.
    pub(in crate::store::query) async fn located_count(
        &self,
        probe: &Probe,
    ) -> Result<Option<usize>> {
        let Some(mut run) = self.probe_run(probe).await? else {
            return Ok(None);
        };
        if !probe.keeps.is_empty()
            && run.keep(self, probe, EveryRow::Tested).await? == RunKept::Declined
        {
            return Ok(None);
        }
        observe!(ProbeLocated);
        Ok(Some(run.count(probe.offset, probe.limit).await? as usize))
    }

    /// [`probe_codes`](Self::probe_codes) of a probe a located run answers
    /// ([`probe_run`](Self::probe_run)), `None` for any other: the window's
    /// rows in the run's order, the run checked from its start only as far
    /// as the window's last row. A first window that the run's first 4,096
    /// rows fill is read from them before any statistics are asked, but
    /// those a gap run asks to weigh a set of subjects again
    /// (`located/keep/decline.rs`).
    pub(in crate::store::query) async fn located_codes(
        &self,
        probe: &Probe,
    ) -> Result<Option<[Buffer<TermCode>; 4]>> {
        let Some(mut run) = self.probe_run(probe).await? else {
            return Ok(None);
        };
        if !probe.keeps.is_empty()
            && run.keep(self, probe, EveryRow::Tested).await? == RunKept::Declined
        {
            return Ok(None);
        }
        observe!(ProbeLocated);
        run.window_rows(probe.offset, probe.limit).await.map(Some)
    }

    /// [`probe_code_chunks`](Self::probe_code_chunks) of a probe a located
    /// run answers ([`probe_run`](Self::probe_run)), `None` for any other:
    /// the run walked as [`window_rows`](LocatedRun::window_rows) walks it
    /// for the probe's window, whatever `batch_rows` is, each row read at
    /// most once and none past the window's last, and the rows the walk
    /// keeps handed out in chunks of `batch_rows` rows but the last, or
    /// short where a pull has read as many rows of the run, and 4,096 at
    /// least, without filling one ([`LocatedRun::chunks`]). The run is
    /// located now and read as the stream is pulled; the stream holds its
    /// walk of the run, the rows kept and not yet handed out, and handles to
    /// what it reads: the base's tables ([`LocatedTables`]), the base's
    /// statistics while they are still to ask, and the columns of a keep's
    /// listing.
    pub(in crate::store::query) async fn located_chunks(
        &self,
        probe: &Probe,
        columns: &[QuadColumn],
        batch_rows: usize,
    ) -> Result<Option<CodeChunkStream>> {
        let Some(mut run) = self.probe_run(probe).await? else {
            return Ok(None);
        };
        if !probe.keeps.is_empty()
            && run.keep(self, probe, EveryRow::Tested).await? == RunKept::Declined
        {
            return Ok(None);
        }
        observe!(ProbeLocated);
        Ok(Some(run.chunks(
            columns.to_vec(),
            batch_rows,
            probe.offset,
            probe.limit,
        )))
    }

    /// The base rows, ascending, of the first `reach` matches (`usize::MAX`:
    /// every one) of `pattern` that every keep of `keeps` admits, read from
    /// the pattern's located run where a reference index holds it, whose
    /// rows are the quad table's, or where a copy index's run moves to the
    /// quad table's rows of a subject range among `keeps`: the keeps applied
    /// as a probe's are ([`LocatedRun::keep`]), the run walked from its start
    /// only as far as its `reach`th kept row ([`PatternRows::Kept`]), a
    /// reach of no row reading none. Otherwise the caller
    /// passes over the rows the pattern matches: for any read where no
    /// reference run answers the pattern or the run declines its keeps for
    /// the general match ([`PatternRows::Declined`]), for this one where a
    /// read of every row would test a keep, or a bound slot by row id, at
    /// every row of a run no set or range listed nor subject range cut
    /// ([`PatternRows::Passed`]).
    pub(in crate::store::query) async fn located_pattern_rows(
        &self,
        pattern: CodePattern,
        keeps: &[(QuadColumn, &Keep)],
        reach: usize,
    ) -> Result<PatternRows> {
        let Some(mut run) = self.located_run(pattern).await? else {
            return Ok(PatternRows::Declined);
        };
        if !self.reads_base_rows(&run, keeps) {
            return Ok(PatternRows::Declined);
        }
        let limit = (reach != usize::MAX).then_some(reach);
        let probe = pattern_probe(pattern, keeps, limit);
        // A read of every row takes the run only where it lists a set or
        // range, is cut to a subject range's rows, or tests nothing at its
        // rows by row id, neither a keep nor a bound slot, on either
        // backend. A cut run's test reads the range's rows alone, where the
        // pass reads every id of the run, or a served view's pass tests
        // every row of the view. The run leaves one with a keep to test
        // before it sets up the test; one uncut, checking a bound slot by row
        // id, is left here.
        match run.keep(self, &probe, EveryRow::Passed).await? {
            RunKept::Declined => return Ok(PatternRows::Declined),
            RunKept::Passed => return Ok(PatternRows::Passed),
            RunKept::Kept => {}
        }
        if limit.is_none() && passes_whole(&run) {
            return Ok(PatternRows::Passed);
        }
        let rows = run.window_ids(0, limit).await?.into_ids();
        Ok(PatternRows::Kept(rows))
    }

    /// The number of matches of `pattern` that every keep of `keeps`
    /// admits, counted on the run a read of every one of them takes
    /// ([`located_pattern_rows`](Self::located_pattern_rows)) as a probe's
    /// count counts its run ([`LocatedRun::count`]): zone by zone where the
    /// zones decide its checks and keeps, a block at a time where they do
    /// not, none of its rows' ids kept. `None` where that read is the
    /// caller's pass, or no run answers.
    pub(in crate::store::query) async fn located_pattern_count(
        &self,
        pattern: CodePattern,
        keeps: &[(QuadColumn, &Keep)],
    ) -> Result<Option<u64>> {
        let Some(mut run) = self.located_run(pattern).await? else {
            return Ok(None);
        };
        if !self.reads_base_rows(&run, keeps) {
            return Ok(None);
        }
        let probe = pattern_probe(pattern, keeps, None);
        let kept = run.keep(self, &probe, EveryRow::Passed).await?;
        if kept != RunKept::Kept || passes_whole(&run) {
            return Ok(None);
        }
        Ok(Some(run.count(0, None).await?))
    }

    /// Whether `run`, the located run of a pattern before `keeps`, may answer
    /// a view's read of the base rows they leave
    /// ([`located_pattern_rows`](Self::located_pattern_rows)): a reference
    /// run, whose rows are the quad table's, or a sorted table's run that
    /// may move to the quad table's rows of a subject range among `keeps`. A
    /// sorted table's positions are its own rows, in its own order: its run
    /// answers only where it moves to rows of the base, in base order, and
    /// declines once it does not.
    fn reads_base_rows(&self, run: &LocatedRun<'_>, keeps: &[(QuadColumn, &Keep)]) -> bool {
        matches!(run.table, RunTable::Reference { .. })
            || run.may_move_to_base(self)
                && keeps.iter().any(|(column, keep)| {
                    *column == QuadColumn::S && matches!(keep, Keep::Range(..))
                })
    }

    /// The matches of `pattern` in the base rows of every subject range of
    /// `cuts`, over a base sorted by subject, where the pattern's located
    /// run is a run of its reference index that checks nothing at its rows:
    /// the run cut by the ranges to the positions listing their rows, as a
    /// read cuts it ([`located_pattern_rows`](Self::located_pattern_rows)),
    /// no row id of it read. `None` for the caller's read of the rows: no
    /// run answers, or it is another run, checks a bound slot at its rows or
    /// declines the cut.
    pub(in crate::store::query) async fn located_pattern_cut(
        &self,
        pattern: CodePattern,
        cuts: &[(QuadColumn, &Keep)],
    ) -> Result<Option<CutRun>> {
        let Some(mut run) = self.located_run(pattern).await? else {
            return Ok(None);
        };
        // Exact before any keep: the run checks nothing at its rows.
        if !matches!(run.table, RunTable::Reference { .. }) || !run.exact() {
            return Ok(None);
        }
        let mut probe = Probe::from(pattern);
        for (column, keep) in cuts {
            probe = probe.keep(*column, (*keep).clone());
        }
        let kept = run.keep(self, &probe, EveryRow::Passed).await?;
        Ok((kept == RunKept::Kept && run.exact()).then(|| CutRun::of(run)))
    }

    /// What a keep tells unread of whether the run of `pattern` (`?p??` or
    /// `?p?g`) in `index:posg`, the copy that sorts the subject behind its
    /// key, of `run_rows` rows, moves to the quad table's rows of the
    /// subject range `keep`, as its located run's keep would move it
    /// ([`moved_run`](keep::moved_run)): asked of the run's row count, the
    /// run itself not located, as a served view's run, whose rows its plan
    /// located, is asked at its keep
    /// ([`served_range_move`](Self::served_range_move)). Decided by the
    /// store and the range alone, as each read's located run decides it,
    /// the rest told by [`run_moves_to_base`](Self::run_moves_to_base).
    /// [`RunMove::Stays`] where no run is located ([`locate_enabled`]), for
    /// another keep, a run too short to move to any rows of the quad table,
    /// a base not sorted by subject, or one whose subject column, in memory,
    /// holds too many rows of the range ([`keep::moving_now`]).
    /// [`RunMove::Unlocated`] where the located run may not be that run,
    /// nor answer unread, for the caller to ask it: the base reads
    /// `index:posg` through no probe, or the run checks `?p?g`'s graph row
    /// by row past [`gap_rows`](statistics::gap_rows), answering only where
    /// its zones decide the check.
    pub(in crate::store::query) fn run_move_now(
        &self,
        pattern: CodePattern,
        keep: &Keep,
        run_rows: u64,
    ) -> RunMove {
        let Keep::Range(lo, hi) = keep else {
            return RunMove::Stays;
        };
        if !locate_enabled()
            || !self.quads.subject_sorted()
            || !crate::store::query::planner::moves_to_some_base(run_rows)
        {
            return RunMove::Stays;
        }
        let tables = plan::Tables::base(self);
        let codes = pattern.slots();
        let probed = plan::sorted_table(StoreTable::Posg).and_then(|posg| tables.sorted(posg));
        let checked = codes[QuadColumn::G.index()].is_some() && run_rows > statistics::gap_rows();
        if probed.is_none() || checked {
            return RunMove::Unlocated;
        }
        keep::moving_now([*lo, *hi], run_rows, &tables)
    }

    /// Whether the run of `pattern` moves to the quad table's rows of a
    /// subject range, as [`run_move_now`](Self::run_move_now) left it
    /// `told`: the rows found are admitted, or the file's subject column
    /// searched for them first, as the located run's keep finds and admits
    /// them ([`moved_run`](keep::moved_run)). `None` where the caller asks
    /// the located run ([`RunMove::Unlocated`]).
    pub(in crate::store::query) async fn run_moves_to_base(
        &self,
        pattern: CodePattern,
        told: RunMove,
    ) -> Result<Option<bool>> {
        let tables = plan::Tables::base(self);
        let codes = pattern.slots();
        let moved = match told {
            RunMove::Stays => return Ok(Some(false)),
            RunMove::Unlocated => return Ok(None),
            RunMove::To(rows) => keep::moved_run_at(codes, rows, &tables).await?,
            RunMove::Unsearched { range, run_rows } => {
                keep::moved_run(codes, range, run_rows, &tables).await?
            }
        };
        Ok(Some(moved.is_some()))
    }

    /// The quads matching `pattern`, a run located by binary search, windowed
    /// to `limit` rows (`None`: every row) after `offset`; `Ok(None)` when no
    /// located run answers it, for the caller to [`match_pattern`] or
    /// [`run_probe`] instead, as a [`Probe`] of codes does.
    ///
    /// A run answers on a whole Dictionary-layout store, file-backed or in
    /// memory (no narrowing), the same run on either, so a store answers
    /// alike however it was opened, in any build. The bound slots are
    /// searched as a prefix of a sorted table's key order: the quad table's
    /// `(s, p, o, g)` (a `quads_sorted` store), `index:posg`'s `(p, o, s, g)`
    /// or `index:ospg`'s `(o, s, p, g)`, and rows come in that table's order.
    /// Bound slots past a free one (`s ? ? g`, `? p ? g`) are checked on the
    /// run of the longest bound prefix: by the quad table's whole-column
    /// bounds (a file's footer, an in-memory base's zone maps) for the whole
    /// table, then zone by zone where the checked columns have zone maps (in
    /// memory, every code column of the quad table and of an index), and row
    /// by row otherwise, up to [`GAP_ROWS`]. A bound `p` or `o` has a run in its
    /// reference index too (`index:ref-p`, `index:ref-o`), which answers in
    /// the prefix run's place when it is strictly shorter (a hub subject's
    /// many quads give way to its rare object's few, `s ? o`), or alone when
    /// no prefix run does: its rows are read from the quad table, a bound
    /// graph checked on the child's own `g` where it holds one, zone by zone
    /// at any length, else at the quad table's rows, which the quad table's
    /// zones of `g` class too, and the other slots at the quad table's rows;
    /// a run checking any slot at the quad table's rows answers up to
    /// [`GAP_ROWS`].
    ///
    /// A code past the dictionary, or in a position no quad holds, matches
    /// nothing. Whether a run answers depends on the store and `pattern`
    /// alone, so every window of one pattern comes from the same table, in
    /// the same order. The count is of the whole run, zone by zone where the
    /// statistics decide it and a block at a time otherwise; only the
    /// window's rows are kept, and nothing between calls.
    /// `VORTEX_RDF_LOCATE=0` ([`locate_enabled`]) declines every pattern.
    ///
    /// [`GAP_ROWS`]: statistics::GAP_ROWS
    /// [`match_pattern`]: VortexRdfStore::match_pattern
    /// [`run_probe`]: VortexRdfStore::run_probe
    pub async fn locate_codes(
        &self,
        pattern: CodePattern,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Option<LocatedCodes>> {
        if self.has_pending_keeps() {
            let resolved = self.resolved().await?;
            return Box::pin(resolved.locate_codes(pattern, offset, limit)).await;
        }
        match self.located_run(pattern).await? {
            Some(mut run) => run.window(offset, limit).await.map(Some),
            None => Ok(None),
        }
    }
}

mod aggregate;
mod column;
mod found;
mod keep;
mod listed;
mod plan;
mod run;
mod statistics;
mod view;
mod zoned;

pub(in crate::store::query) use aggregate::{LocatedColumn, pass_rows};
pub(crate) use plan::LocatedTables;

#[cfg(test)]
mod tests {
    use super::plan::Tables;
    use super::{PatternRows, every_row_tested, locate_enabled};
    use crate::store::VortexRdfStore;
    use crate::store::indexes::{ALL_INDEX_TYPES, IndexType};
    use crate::store::query::keep::Keep;
    use crate::store::schema::QuadColumn;
    use crate::tests::{built_store, modular_quads};
    use crate::{CodePattern, LayoutStrategy, Probe};
    use futures::TryStreamExt as _;

    /// A located run borrows its base's tables, whatever table it is in and
    /// whatever it checks: it counts no handle to them or to a column, as
    /// threads reading one store at once would pass the count from core to
    /// core. A stream, which may outlive the store handle, holds one.
    /// Catches a run that keeps a handle of its own.
    #[tokio::test]
    async fn a_located_run_borrows_its_tables() {
        if !locate_enabled() {
            return;
        }
        let quads = modular_quads(300, 5, 7);
        for indexes in [
            vec![],
            vec![IndexType::SecondaryByCopy],
            vec![IndexType::SecondaryByReference],
            ALL_INDEX_TYPES.to_vec(),
        ] {
            let layout = LayoutStrategy::Dictionary;
            let memory = built_store(quads.clone(), layout, indexes.clone()).await;
            let indexed = !indexes.is_empty();
            borrows_its_tables(memory, indexed, &format!("in memory, {indexes:?}")).await;
            #[cfg(feature = "file-io")]
            {
                let file = crate::tests::write_store_file(quads.clone(), layout, indexes.clone());
                let (_dir, path) = file.await;
                let file = VortexRdfStore::from_file(&path).await.unwrap();
                borrows_its_tables(file, indexed, &format!("on file, {indexes:?}")).await;
            }
        }
    }

    /// Checks that no run `store` locates for the codes of one of its rows
    /// counts a handle, and that a stream of one counts one, through which it
    /// still reads once the store is dropped. `indexed`: the store has an
    /// index.
    async fn borrows_its_tables(store: VortexRdfStore, indexed: bool, tag: &str) {
        let held = || {
            let handles = Tables::of(&store).unwrap().handles();
            handles.iter().map(|handles| handles - 1).sum::<usize>()
        };
        let row = Probe::from(CodePattern::default()).window(137, Some(1));
        let row = store.probe_codes(&row).await.unwrap().map(|codes| codes[0]);
        let mut located = 0;
        for bound in 1..16 {
            let slot = |i: usize| (bound & 1 << i != 0).then_some(row[i]);
            let pattern = CodePattern::new(slot(0), slot(1), slot(2), slot(3));
            if let Some(run) = store.located_run(pattern).await.unwrap() {
                assert_eq!(held(), 0, "{tag}, {pattern:?}");
                drop(run);
                located += 1;
            }
        }
        // A bound subject leads the quad table of every store, and an index
        // leads with the predicate or the object: all but the graph alone.
        let all = if indexed { 14 } else { 8 };
        assert_eq!(located, all, "{tag}: patterns located");

        let subject = Probe::from(CodePattern::new(Some(row[0]), None, None, None));
        let open = || store.probe_code_chunks(&subject, &QuadColumn::ALL, 1);
        let stream = open().await.unwrap();
        assert_eq!(held(), 1, "{tag}: a stream's");
        drop(stream);
        assert_eq!(held(), 0, "{tag}: a dropped stream's");

        let rows = store.count_probe(&subject).await.unwrap();
        let stream = open().await.unwrap();
        drop(store);
        let chunks: Vec<_> = stream.try_collect().await.unwrap();
        let read: usize = chunks.iter().map(|chunk| chunk[0].len()).sum();
        assert_eq!(read, rows, "{tag}: a stream that outlives its store");
    }

    /// A read of every row takes a reference run only where it tests
    /// nothing at the run's rows by row id: `(? p1 "object 1" ?)` by
    /// reference, whose run checks its other bound slot at the quad
    /// table's rows, kept to `p1` by its code, is left to the caller's
    /// pass, while a window of its first 64 rows walks the run. 20,000
    /// quads, `p1`'s 4,000 rows and the object's 2,858, 572 rows of both.
    /// Catches the whole-read rule leaving the run's checks by row id out.
    #[tokio::test]
    async fn a_whole_read_checking_a_slot_by_row_id_is_left_to_the_pass() {
        if !locate_enabled() {
            return;
        }
        let quads = modular_quads(20_000, 5, 7);
        let indexes = vec![IndexType::SecondaryByReference];
        let store = built_store(quads, LayoutStrategy::Dictionary, indexes).await;
        let dict = store.dict_reader().unwrap();
        let p1 = dict.encode("<http://example.org/p1>").await.unwrap();
        let o1 = dict.encode("\"object 1\"").await.unwrap();
        let pattern = CodePattern::new(None, p1, o1, None);
        let keep = Keep::set([p1.unwrap()]);
        let keeps = [(QuadColumn::P, &keep)];
        let every = store.located_pattern_rows(pattern, &keeps, usize::MAX);
        let every = every.await.unwrap();
        assert_eq!(every, PatternRows::Passed, "the whole read is passed");
        let window = store.located_pattern_rows(pattern, &keeps, 64).await;
        let PatternRows::Kept(rows) = window.unwrap() else {
            panic!("the window walks the run");
        };
        assert_eq!(rows.len(), 64, "the window's rows");
    }

    /// The rule a view's whole read declines by before its run is located
    /// agrees with the run: where it holds, the run's whole read is passed
    /// too, and it fails for a keep the run lists or decides by its code.
    /// `(? p1 ? ?)` by reference over 20,000 quads in the default graph and
    /// one in a named graph, so that the bounds settle no keep of the
    /// default graph, `p1`'s 4,000 rows, kept to a range or a set on each
    /// slot. Catches a rule passing a read the run would answer, as after
    /// the run learns to list another keep.
    #[tokio::test]
    async fn a_whole_read_declined_early_is_one_its_run_passes() {
        if !locate_enabled() {
            return;
        }
        let mut quads = modular_quads(20_000, 5, 7);
        quads.push(oxrdf::Quad::new(
            oxrdf::NamedNode::new("http://example.org/s99999").unwrap(),
            oxrdf::NamedNode::new("http://example.org/p0").unwrap(),
            oxrdf::Literal::new_simple_literal("object 0"),
            oxrdf::NamedNode::new("http://example.org/g1").unwrap(),
        ));
        let indexes = vec![IndexType::SecondaryByReference];
        let store = built_store(quads, LayoutStrategy::Dictionary, indexes).await;
        let dict = store.dict_reader().unwrap();
        let p1 = dict.encode("<http://example.org/p1>").await.unwrap();
        let o1 = dict.encode("\"object 1\"").await.unwrap().unwrap();
        let s7 = dict
            .encode("<http://example.org/s07>")
            .await
            .unwrap()
            .unwrap();
        let pattern = CodePattern::new(None, p1, None, None);
        let bound = [false, true, false, false];
        let cases = [
            (QuadColumn::O, Keep::range(o1..o1 + 1), false),
            (QuadColumn::S, Keep::set([s7]), true),
            (QuadColumn::G, Keep::range(0..1), true),
            (QuadColumn::O, Keep::set([o1]), false),
            (QuadColumn::P, Keep::set(p1), false),
        ];
        for (column, keep, tested) in &cases {
            let keeps = [(*column, keep)];
            assert_eq!(every_row_tested(bound, &keeps, true), *tested, "{column:?}");
            let every = store.located_pattern_rows(pattern, &keeps, usize::MAX);
            let every = every.await.unwrap();
            if *tested {
                assert_ne!(
                    std::mem::discriminant(&every),
                    std::mem::discriminant(&PatternRows::Kept(Vec::new())),
                    "{column:?}: the run passes too"
                );
            }
        }
        // A keep the run tests beside one it lists: not every keep tested.
        let (tested, listed) = ((QuadColumn::G, &cases[2].1), (QuadColumn::O, &cases[3].1));
        assert!(
            !every_row_tested(bound, &[tested, listed], true),
            "a tested range, a listed set"
        );
        assert!(!every_row_tested(bound, &[], true), "no keep");
        // A subject range over a base sorted by subject is cut, not tested,
        // whatever else is kept; over one that is not, it is tested.
        let range = Keep::range(s7..s7 + 1);
        let cut = (QuadColumn::S, &range);
        assert!(
            !every_row_tested(bound, &[cut], true),
            "a cut subject range"
        );
        assert!(
            !every_row_tested(bound, &[cut, tested], true),
            "a cut subject range, a tested one"
        );
        assert!(
            every_row_tested(bound, &[cut], false),
            "a subject range over a base not sorted by subject"
        );
    }
}
