//! Probes: a pattern of terms or term codes ([`Slot`]), each with its own
//! keeps and window, counted, matched to a view, or read as the bindings read
//! them (code columns, or rows decoded to terms, whole or in chunks), or one
//! column's bounds or value counts read; batches of them answered in input
//! order, a file-backed store overlapping the probes' I/O. A probe is answered
//! from a located run when one answers its pattern (`query::located`), its
//! terms looked up as codes first on a store whose rows are all in its term
//! dictionary, and its keeps applied to the run where the run can apply them.
//! [`Probe`] is defined in [`probe`].
//!
//! [`Slot`]: crate::store::schema::Slot

use std::num::NonZero;
use std::sync::LazyLock;

use futures::future::Either;
use futures::stream::{self, BoxStream};
use futures::{StreamExt as _, TryStreamExt as _};
use vortex_buffer::Buffer;

use crate::error::Result;
use crate::store::indexes::IndexType;
use crate::store::layouts::{Prepared, TermRef};
use crate::store::query::keep::in_column_order;
use crate::store::query::located::{LocatedColumn, pass_rows};
use crate::store::read::chunks::check_batch;
use crate::store::read::ending_at_error;
use crate::store::schema::{QuadColumn, Slot, TermCode};
use crate::{CodeChunkStream, CodePattern, DictReader, Keep, SharedQuad, ViewStatistics};

use crate::store::Backend;
use crate::store::IdsNeed;
use crate::store::VortexRdfStore;

mod column_pass;
mod probe;

pub use probe::Probe;

/// A probe's rows as the bindings read them: a store whose rows are all in
/// its term dictionary (a Dictionary layout,
/// [`dict_reader`](VortexRdfStore::dict_reader)) hands out their codes
/// beside that dictionary, any other its rows decoded to terms.
#[derive(Clone)]
pub enum QuadRows {
    /// The rows' code columns, beside the dictionary that spells them: the
    /// four of `(s, p, o, g)` read whole
    /// ([`probe_rows`](VortexRdfStore::probe_rows)), the columns asked for,
    /// in that order, read in chunks
    /// ([`probe_row_chunks`](VortexRdfStore::probe_row_chunks)).
    Codes {
        columns: Vec<Buffer<TermCode>>,
        dict: DictReader,
    },
    /// The rows decoded to terms, every position.
    Terms(Vec<SharedQuad>),
}

impl std::fmt::Debug for QuadRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QuadRows::Codes { columns, .. } => f.debug_tuple("Codes").field(columns).finish(),
            QuadRows::Terms(quads) => f.debug_tuple("Terms").field(quads).finish(),
        }
    }
}

impl QuadRows {
    /// The rows held: the code columns' length (none without a column),
    /// or the quads'.
    pub fn len(&self) -> usize {
        match self {
            QuadRows::Codes { columns, .. } => columns.first().map_or(0, Buffer::len),
            QuadRows::Terms(quads) => quads.len(),
        }
    }

    /// Whether no row is held.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A probe's rows in chunks ([`probe_row_chunks`](VortexRdfStore::probe_row_chunks)).
/// It ends at its first error, and answers `None` when polled after its end.
pub type QuadRowsStream = BoxStream<'static, Result<QuadRows>>;

/// The probes a batch keeps in flight when its caller names no number:
/// twice the machine's parallelism, and at least 64, so a file-backed batch
/// keeps enough reads in flight to overlap them on a small machine too.
/// [`count_many`](VortexRdfStore::count_many) counts through a window of
/// this many, and the bindings' batch calls take it as their default
/// `lookahead`.
pub fn default_lookahead() -> usize {
    static DEFAULT: LazyLock<usize> = LazyLock::new(|| {
        std::thread::available_parallelism()
            .map_or(1, NonZero::get)
            .saturating_mul(2)
            .max(64)
    });
    *DEFAULT
}

impl VortexRdfStore {
    /// [`count_probe`](Self::count_probe) of each probe, in input order,
    /// through an ordered window of at most
    /// [`default_lookahead`] probes counted at a time on the calling task: a
    /// file-backed store overlaps their reads, while in memory each count is
    /// CPU work that runs in turn. The first probe in input order that fails
    /// ends the batch with its error, and no probe past the window runs.
    // Not an `async fn`: holding the window's closure over `&Probe` across an
    // await, its future would not be provably `Send`.
    pub fn count_many<'a>(
        &'a self,
        probes: &'a [Probe],
    ) -> impl Future<Output = Result<Vec<usize>>> + Send + 'a {
        stream::iter(probes)
            .map(|probe| self.count_probe(probe))
            .buffered(default_lookahead())
            .try_collect()
    }

    /// The row count of one probe's match, its window included. A probe, its
    /// terms looked up as codes where a run can answer
    /// ([`coded`](Self::coded)), counts the located run answering its
    /// pattern when one does and can apply its keeps: with a limit, the
    /// window's rows, the run checked no further than its last; without
    /// one, the whole run less the offset. Any other is counted through the
    /// general match ([`matched_count`](Self::matched_count)).
    pub async fn count_probe(&self, probe: &Probe) -> Result<usize> {
        if self.has_pending_keeps() {
            return Box::pin(self.resolved().await?.count_probe(probe)).await;
        }
        // Asked first: a probe taken as given builds no lookup future.
        let coded = match self.coded_as_given(probe) {
            Some(given) => Some(given),
            None => self.coded(probe).await?,
        };
        let Some(coded) = coded else {
            return Ok(0);
        };
        let probe: &Probe = &coded;
        match self.located_count(probe).await? {
            Some(count) => Ok(count),
            None => self.matched_count(probe).await,
        }
    }

    /// Count the general match up to the end of the window, then subtract
    /// the offset. A zero limit needs no matches, regardless of the offset.
    pub(crate) async fn matched_count(&self, probe: &Probe) -> Result<usize> {
        let reach = probe.reach();
        let need = IdsNeed::CountOrWindow { reach };
        let view = self.run_pattern_and_keeps(probe, need, true).await?;
        let count = match probe.limit {
            Some(_) => view.size_capped(reach).await?,
            None => view.size().await?,
        };
        Ok(count.saturating_sub(probe.offset))
    }

    /// The [`view_statistics`](Self::view_statistics) of one probe's view,
    /// built as a caller chains it: its pattern matched as
    /// [`match_pattern`](Self::match_pattern) matches one, then its keeps
    /// applied by [`keep_many`](Self::keep_many) and its window by
    /// [`window`](Self::window). A keep a lookup answers runs, and one only
    /// a pass over the rows answers waits, the rows before it bounding the
    /// count; a window runs waiting keeps and a pending filter only as far
    /// as it reaches, and counts the rows it keeps. The bindings' statistics
    /// of a probe.
    pub async fn probe_statistics(&self, probe: &Probe) -> Result<ViewStatistics> {
        let unnarrowed = Probe {
            subject: probe.subject.clone(),
            predicate: probe.predicate.clone(),
            object: probe.object.clone(),
            graph: probe.graph.clone(),
            ..Probe::default()
        };
        let kept = self
            .run_probe(&unnarrowed)
            .await?
            .keep_many(&probe.keeps)
            .await?;
        let view = match (probe.offset, probe.limit) {
            (0, None) => kept,
            (offset, limit) => kept.window(offset, limit.unwrap_or(usize::MAX)).await?,
        };
        Ok(view.view_statistics())
    }

    /// One probe's view: its pattern, keeps and window, through the general
    /// match (a view is what a caller chains on and reads its own way; the
    /// reads below answer a probe from a located run instead, where one
    /// answers). A keep on `p`, `o` or `g` of a run whose ids the match
    /// left unread waits, as [`keep`](Self::keep) leaves it, for the view's
    /// read to run it on the pattern's located run, which lists a set or
    /// range there and walks only to a window's last row.
    pub async fn run_probe(&self, probe: &Probe) -> Result<Self> {
        self.matched_probe(probe, false).await
    }

    /// [`run_probe`](Self::run_probe), or, `unlocated`, the general match a
    /// read falls back to once its probe's located run gave no answer (the
    /// run declined the probe, or no located run applies): its keeps are
    /// then kept as that match keeps them, none left waiting for the view's
    /// read to ask a run, and the rows past an offset are left to that read
    /// ([`matched_window`](Self::matched_window)).
    async fn matched_probe(&self, probe: &Probe, unlocated: bool) -> Result<Self> {
        if self.has_pending_keeps() {
            let resolved = self.resolved().await?;
            return Box::pin(resolved.matched_probe(probe, unlocated)).await;
        }
        // A windowed match is only windowed, which reaches only the rows the
        // window takes; an unwindowed one is read row by row.
        let windowed = probe.offset != 0 || probe.limit.is_some();
        let need = if windowed {
            IdsNeed::CountOrWindow {
                reach: probe.reach(),
            }
        } else {
            IdsNeed::Rows
        };
        let view = self.run_pattern_and_keeps(probe, need, unlocated).await?;
        if !windowed {
            return Ok(view);
        }
        // One await over the matched view: held over two, it would take its
        // room beside the match's future above, in every probe's read.
        let window = view.matched_window(probe, unlocated).await?;
        // A window that cannot cut a row is the matched view itself.
        Ok(window.unwrap_or(view))
    }

    /// The window of `probe`, whose match this view is, its keeps applied;
    /// `None` when it cannot cut a row. `unlocated`, every row past an offset
    /// is cut for a read that takes them all, by their ids or by the filter
    /// ([`rows_past`](Self::rows_past)).
    async fn matched_window(
        &self,
        probe: &Probe,
        #[cfg_attr(not(feature = "file-io"), allow(unused_variables))] unlocated: bool,
    ) -> Result<Option<Self>> {
        #[cfg(feature = "file-io")]
        if unlocated
            && probe.limit.is_none()
            && let Some(rest) = self.rows_past(probe.offset).await?
        {
            return Ok(Some(rest));
        }
        let limit = probe.limit.unwrap_or(usize::MAX);
        self.window_cutting(probe.offset, limit).await
    }

    /// The `(s, p, o, g)` code columns of one probe's rows: a located run's
    /// window, in its table's order, for a probe whose pattern, its terms
    /// looked up as codes ([`coded`](Self::coded)), a run answers, its keeps
    /// applied to the run (the run checked from its start only as far as
    /// the window's last row); otherwise [`code_columns_gathered`](Self::code_columns_gathered)
    /// of its view, in the view's order. Which of the two answers, and the
    /// view's order, depend on the store and the probe alone, so every window
    /// of one probe comes in the same order. An
    /// [`InvalidOperation`](crate::VortexRdfError::InvalidOperation) on a
    /// store whose rows are not all in its term dictionary.
    pub async fn probe_codes(&self, probe: &Probe) -> Result<[Buffer<TermCode>; 4]> {
        self.ensure_code_view("probe_codes")?;
        if self.has_pending_keeps() {
            return Box::pin(self.resolved().await?.probe_codes(probe)).await;
        }
        // Asked first: a probe taken as given builds no lookup future.
        let coded = match self.coded_as_given(probe) {
            Some(given) => Some(given),
            None => self.coded(probe).await?,
        };
        let Some(coded) = coded else {
            return Ok(std::array::from_fn(|_| Buffer::empty()));
        };
        let probe: &Probe = &coded;
        if let Some(columns) = self.located_codes(probe).await? {
            return Ok(columns);
        }
        let view = self.matched_probe(probe, true).await?;
        view.code_columns_gathered().await
    }

    /// [`probe_codes`](Self::probe_codes)' rows, in its order, as a stream of
    /// chunks of at most `batch_rows` rows, each the code columns `columns`
    /// in that order: a located run walked as `probe_codes` walks it,
    /// whatever `batch_rows` is, each row read at most once and none past
    /// the window's last, its rows handed out in chunks of `batch_rows` rows
    /// but the last, and but one handed out short where its pull has read
    /// as many rows of the run, and 4,096 at least, without filling it, so a
    /// run whose matches are sparse streams its first rows without being
    /// read to its end; any other probe's view's
    /// [`code_chunks`](Self::code_chunks), and no chunk for a term the
    /// dictionary lacks. The probe is matched now and its rows read as the
    /// stream is pulled; a read error is the stream's last item. Errors:
    /// `batch_rows == 0` or no columns (invalid input, checked first), and as
    /// [`probe_codes`](Self::probe_codes).
    pub async fn probe_code_chunks(
        &self,
        probe: &Probe,
        columns: &[QuadColumn],
        batch_rows: usize,
    ) -> Result<CodeChunkStream> {
        check_batch(batch_rows)?;
        check_columns(columns)?;
        self.ensure_code_view("probe_code_chunks")?;
        if self.has_pending_keeps() {
            let resolved = self.resolved().await?;
            return Box::pin(resolved.probe_code_chunks(probe, columns, batch_rows)).await;
        }
        // Asked first: a probe taken as given builds no lookup future.
        let coded = match self.coded_as_given(probe) {
            Some(given) => Some(given),
            None => self.coded(probe).await?,
        };
        let Some(coded) = coded else {
            return Ok(stream::empty().boxed());
        };
        let probe: &Probe = &coded;
        if let Some(chunks) = self.located_chunks(probe, columns, batch_rows).await? {
            return Ok(ending_at_error(chunks));
        }
        self.matched_probe(probe, true)
            .await?
            .code_chunks(columns, batch_rows)
    }

    /// The least and the greatest code of `column` over one probe's rows, its
    /// keeps and window applied: those of
    /// [`probe_codes`](Self::probe_codes)' column, `None` where it has no
    /// row. Codes rank the terms by type, then by value, so within the valued
    /// codes of one of the dictionary's sections they are the least and the
    /// greatest value. A window of no row answers `None` at once, nothing
    /// looked up. A column the pattern binds, to a term or a code, holds one
    /// code alone, so the probe is only counted, as far as its first row; a
    /// located run with nothing left to check that ascends in the column is
    /// read at the window's two ends; any other probe's rows are passed over,
    /// that column alone, a chunk at a time, a pass on file yielding to the
    /// runtime between blocks of 65,536 matching rows. A probe's terms are
    /// looked up as codes first where a located run can read the view; on any
    /// other view (one narrowed to some rows) the match takes them as they
    /// are, and a bound column's code is looked up on its own. An
    /// [`InvalidOperation`](crate::VortexRdfError::InvalidOperation) on a
    /// store whose rows are not all in its term dictionary.
    pub async fn probe_code_bounds(
        &self,
        probe: &Probe,
        column: QuadColumn,
    ) -> Result<Option<(TermCode, TermCode)>> {
        self.ensure_code_view("probe_code_bounds")?;
        if probe.limit == Some(0) {
            return Ok(None);
        }
        if self.has_pending_keeps() {
            let resolved = self.resolved().await?;
            return Box::pin(resolved.probe_code_bounds(probe, column)).await;
        }
        // Asked first: a probe taken as given builds no lookup future.
        let coded = match self.coded_as_given(probe) {
            Some(given) => Some(given),
            None => self.coded(probe).await?,
        };
        let Some(coded) = coded else {
            return Ok(None);
        };
        let probe: &Probe = &coded;
        if let Some(slot) = probe.bound_slot(column) {
            let Some(code) = self.slot_code(slot).await? else {
                return Ok(None);
            };
            let first = probe.clone().window(probe.offset, Some(1));
            let held = self.count_probe(&first).await? > 0;
            return Ok(held.then_some((code, code)));
        }
        let codes = match self.located_code_bounds(probe, column).await? {
            Some(LocatedColumn::Answer(bounds)) => return Ok(bounds),
            Some(LocatedColumn::Codes(codes)) => codes,
            None => (self.matched_probe(probe, true).await?).code_chunks(&[column], pass_rows())?,
        };
        column_pass::bounds(self.paced(codes)).await
    }

    /// The distinct codes of `column` over one probe's rows, its keeps and
    /// window applied, ascending, beside the number of rows holding each:
    /// the [`value_counts`](crate::columns::value_counts) of
    /// [`probe_codes`](Self::probe_codes)' column, sorted by code; two empty
    /// columns where it has no row. The counts are of rows, so a sum over the
    /// column is each code's value times its count. A window of no row is
    /// answered at once, nothing looked up. A column the pattern binds, to a
    /// term or a code, holds one code alone, so the probe is only counted; a
    /// sorted run with nothing left to check that ascends in the column and
    /// holds many rows a code is read at its boundaries, a search a code; any
    /// other probe's rows are passed over, that column alone, a chunk at a
    /// time, in memory that follows the distinct codes. On file both yield to
    /// the runtime between blocks of 65,536 matching rows, or of the codes
    /// whose searches cost as much. A probe's terms are looked up as
    /// [`probe_code_bounds`](Self::probe_code_bounds) looks them up. An
    /// [`InvalidOperation`](crate::VortexRdfError::InvalidOperation) on a
    /// store whose rows are not all in its term dictionary.
    pub async fn probe_value_counts(
        &self,
        probe: &Probe,
        column: QuadColumn,
    ) -> Result<(Buffer<TermCode>, Buffer<u64>)> {
        self.ensure_code_view("probe_value_counts")?;
        if probe.limit == Some(0) {
            return Ok((Buffer::empty(), Buffer::empty()));
        }
        if self.has_pending_keeps() {
            let resolved = self.resolved().await?;
            return Box::pin(resolved.probe_value_counts(probe, column)).await;
        }
        // Asked first: a probe taken as given builds no lookup future.
        let coded = match self.coded_as_given(probe) {
            Some(given) => Some(given),
            None => self.coded(probe).await?,
        };
        let Some(coded) = coded else {
            return Ok((Buffer::empty(), Buffer::empty()));
        };
        let probe: &Probe = &coded;
        if let Some(slot) = probe.bound_slot(column) {
            let Some(code) = self.slot_code(slot).await? else {
                return Ok((Buffer::empty(), Buffer::empty()));
            };
            return Ok(match self.count_probe(probe).await? {
                0 => (Buffer::empty(), Buffer::empty()),
                rows => (Buffer::from(vec![code]), Buffer::from(vec![rows as u64])),
            });
        }
        let codes = match self.located_value_counts(probe, column).await? {
            Some(LocatedColumn::Answer(counts)) => return Ok(counts),
            Some(LocatedColumn::Codes(codes)) => codes,
            None => (self.matched_probe(probe, true).await?).code_chunks(&[column], pass_rows())?,
        };
        column_pass::value_counts(self.paced(codes)).await
    }

    /// `chunks` of this store's codes for a pass over them all: on file they
    /// yield to the runtime between blocks of rows
    /// ([`paced_codes`](crate::store::scan::column_reads::paced_codes)); in
    /// memory they are as they come, and a read of them never suspends.
    fn paced(&self, chunks: CodeChunkStream) -> CodeChunkStream {
        match &self.quads.backend {
            Backend::InMemory(_) => chunks,
            #[cfg(feature = "file-io")]
            Backend::File(_) => crate::store::scan::column_reads::paced_codes(chunks),
        }
    }

    /// One probe's rows, read whole: on a store whose rows are all in its
    /// term dictionary their four code columns
    /// ([`probe_codes`](Self::probe_codes)) beside that dictionary, on any
    /// other its view's rows decoded
    /// ([`shared_quads_vec`](Self::shared_quads_vec)).
    pub async fn probe_rows(&self, probe: &Probe) -> Result<QuadRows> {
        if self.has_pending_keeps() {
            return Box::pin(self.resolved().await?.probe_rows(probe)).await;
        }
        if let Some(dict) = self.dict_reader() {
            let columns = self.probe_codes(probe).await?.into();
            return Ok(QuadRows::Codes { columns, dict });
        }
        let view = self.matched_probe(probe, true).await?;
        Ok(QuadRows::Terms(view.shared_quads_vec().await?))
    }

    /// [`probe_rows`](Self::probe_rows)' rows, in its order, as a stream of
    /// chunks of at most `batch_rows` rows: on a store whose rows are all in
    /// its term dictionary each chunk's code columns `columns`, in that order
    /// ([`probe_code_chunks`](Self::probe_code_chunks)), beside that
    /// dictionary; on any other each chunk's rows decoded, every position (a
    /// string layout's [`row_chunks`](Self::row_chunks), each decoded by
    /// [`decode_row_chunk`](Self::decode_row_chunk)). The probe is matched
    /// now and its rows read as the stream is pulled; a read error is the
    /// stream's last item. Errors: `batch_rows == 0` or no columns (invalid
    /// input, checked first).
    pub async fn probe_row_chunks(
        &self,
        probe: &Probe,
        columns: &[QuadColumn],
        batch_rows: usize,
    ) -> Result<QuadRowsStream> {
        check_batch(batch_rows)?;
        check_columns(columns)?;
        if self.has_pending_keeps() {
            let resolved = self.resolved().await?;
            return Box::pin(resolved.probe_row_chunks(probe, columns, batch_rows)).await;
        }
        if let Some(dict) = self.dict_reader() {
            let chunks = self.probe_code_chunks(probe, columns, batch_rows).await?;
            return Ok(chunks
                .map(move |chunk| {
                    let dict = dict.clone();
                    chunk.map(|columns| QuadRows::Codes { columns, dict })
                })
                .boxed());
        }
        let view = self.matched_probe(probe, true).await?;
        let chunks = view.row_chunks(batch_rows)?;
        // The view decodes its own chunks, so the stream holds it; a chunk
        // that fails to decode ends the stream as a failed read does.
        Ok(ending_at_error(
            chunks
                .map(move |chunk| view.decode_row_chunk(&chunk?).map(QuadRows::Terms))
                .boxed(),
        ))
    }

    /// `probe` as the reads above answer it. On a view a located run can
    /// answer ([`can_locate`](Self::can_locate)), a probe that binds a term
    /// has every term looked up as its code by the general match's own
    /// prelude
    /// ([`prepare_pattern`](crate::store::layouts::ResolvedLayout::prepare_pattern)),
    /// its window kept and its keeps kept or, where one admits one code
    /// alone, bound ([`keep_bindings`](Self::keep_bindings)), so the located
    /// run of its pattern can answer it, and the general match, where none
    /// does, takes the codes without looking the terms up again; `None` when
    /// the dictionary lacks a term, so no row matches. Any other probe comes
    /// back as [`coded_as_given`](Self::coded_as_given) takes it: one of
    /// codes alone, its keeps of one code bound, or one on a view no run
    /// reads, whose match looks its terms up itself. On a pending view, so,
    /// a probe that binds the view's role to the same term is one match of
    /// both patterns, as the pending pattern spells it.
    pub(in crate::store::query) async fn coded<'p>(
        &self,
        probe: &'p Probe,
    ) -> Result<Option<Coded<'p>>> {
        if let Some(given) = self.coded_as_given(probe) {
            return Ok(Some(given));
        }
        let pattern = probe.pattern();
        let Prepared::Codes(codes) = self.layout.prepare_pattern(pattern).await? else {
            return Ok(None);
        };
        let mut slots: [Option<TermCode>; 4] = [None; 4];
        for term in pattern.bound_roles() {
            // `None` is a term the dictionary lacks, which the prelude
            // answers as `Prepared::Empty` already.
            let Some(code) = codes.probe_code(term)? else {
                return Ok(None);
            };
            slots[term.role().index()] = Some(code);
        }
        let [subject, predicate, object, graph] = slots;
        let pattern = CodePattern::new(subject, predicate, object, graph);
        let coded = Probe::from(pattern).window(probe.offset, probe.limit);
        // `probe` leaves free the slots its codes leave free, so its keeps
        // bind as theirs would.
        let coded = match self.keep_bindings(probe) {
            Some(bindings) => bound(&coded, &probe.keeps, bindings),
            None => Probe {
                keeps: probe.keeps.clone(),
                ..coded
            },
        };
        Ok(Some(Coded::Codes(Box::new(coded))))
    }

    /// The code every row of a match holds in the column `slot` binds: the
    /// slot's own code, or its term's, looked up by the match's own prelude
    /// ([`prepare_pattern`](crate::store::layouts::ResolvedLayout::prepare_pattern)
    /// of the pattern of that slot alone); `None` for a term the dictionary
    /// lacks. The probe itself keeps its terms: a view that still holds a
    /// pattern's pending matches answers a probe binding the same term as one
    /// match of both patterns
    /// ([`OwnedQuadPattern::and`](crate::store::layouts::OwnedQuadPattern::and)),
    /// and a code in the term's place would not join, so counting it would
    /// read the view's rows.
    async fn slot_code(&self, slot: TermRef<'_>) -> Result<Option<TermCode>> {
        if let Some(code) = slot.code() {
            return Ok(Some(code));
        }
        let prepared = self.layout.prepare_pattern(slot.into()).await?;
        let Prepared::Codes(codes) = prepared else {
            return Ok(None);
        };
        codes.probe_code(slot)
    }

    /// Skip the dictionary lookup future for code-only probes and views
    /// without a located read. Bind eligible single-code keeps directly.
    #[inline]
    pub(in crate::store::query) fn coded_as_given<'p>(
        &self,
        probe: &'p Probe,
    ) -> Option<Coded<'p>> {
        if probe.code_pattern().is_none() {
            return (!self.can_locate()).then_some(Coded::Given(probe));
        }
        // Asked only with keeps, so a probe with none calls nothing here.
        if !probe.keeps.is_empty()
            && let Some(bound) = self.keeps_bound(probe)
        {
            return Some(Coded::Codes(bound));
        }
        Some(Coded::Given(probe))
    }

    /// `probe` with its keeps of one code bound
    /// ([`keep_bindings`](Self::keep_bindings)), boxed, or `None` where none
    /// binds. Never inlined, so that [`coded_as_given`](Self::coded_as_given)
    /// stays small enough to inline.
    #[inline(never)]
    fn keeps_bound(&self, probe: &Probe) -> Option<Box<Probe>> {
        let bindings = self.keep_bindings(probe)?;
        Some(Box::new(bound(probe, &probe.keeps, bindings)))
    }

    /// Where `probe`'s keeps of one code bind, on a view of every row a
    /// located run may read ([`can_locate`](Self::can_locate)): for each free
    /// subject, predicate and object, the first keep on its column that
    /// admits one code alone ([`Keep::one_code`](crate::Keep::one_code)), as
    /// its index among the keeps, and that code. Bound to the code, that keep
    /// dropped and any other on the column left to check it, the probe reads
    /// as the probe binding the code reads, by its located run where one
    /// answers it and else by the general match: the rows its keeps keep. So
    /// only where it reads them in their order too: a store's by-copy index
    /// orders a run by its copy, `(p, o, s, g)` or `(o, s, p, g)`, which
    /// orders it as the base does only over a base sorted by subject, and a
    /// predicate's only with the subject or the object bound too, so a
    /// predicate there stays a keep while both are free. A graph's keep stays
    /// one: no run leads with the graph. `None` where nothing binds.
    #[inline]
    fn keep_bindings(&self, probe: &Probe) -> Option<KeepBindings> {
        if !self.can_locate() {
            return None;
        }
        #[cfg(test)]
        if crate::store::test_hooks::forced_keeps_bound() == Some(false) {
            return None;
        }
        let by_copy = self.indexes().contains(&IndexType::SecondaryByCopy);
        if by_copy && !self.quads.subject_sorted() {
            return None;
        }
        let free = [
            probe.subject.is_none(),
            probe.predicate.is_none(),
            probe.object.is_none(),
        ];
        let mut bindings: KeepBindings = [None; 3];
        for (at, (column, keep)) in probe.keeps.iter().enumerate() {
            if *column == QuadColumn::G {
                continue;
            }
            let slot = column.index();
            if free[slot] && bindings[slot].is_none() {
                bindings[slot] = keep.one_code().map(|code| (at, code));
            }
        }
        let stays_free = |slot: usize| free[slot] && bindings[slot].is_none();
        if by_copy && stays_free(0) && stays_free(2) {
            bindings[1] = None;
        }
        (bindings != [None; 3]).then_some(bindings)
    }

    /// One probe's view before its window: the pattern and the keeps,
    /// `unlocated` as [`matched_probe`](Self::matched_probe) takes it. A
    /// code slot needs a store whose rows are all in its term dictionary,
    /// which is checked before anything is matched.
    async fn run_pattern_and_keeps(
        &self,
        probe: &Probe,
        need: IdsNeed,
        unlocated: bool,
    ) -> Result<Self> {
        let pattern = probe.pattern();
        if pattern.binds_codes() {
            self.ensure_code_view("a code slot")?;
        }
        // The rows of the kept match the read takes: a window's or a capped
        // count's reach, else every row.
        let reach = match need {
            IdsNeed::CountOrWindow { reach } => reach,
            IdsNeed::Rows | IdsNeed::Kept => usize::MAX,
        };
        // The match resolves its whole selection for the keeps, whatever the
        // window takes of what they keep, and names its pattern as a match
        // read row by row does, so the path that answers it never depends on
        // the read: the keeps' pass stops at the reach instead.
        let need = match need {
            IdsNeed::CountOrWindow { .. } if !probe.keeps.is_empty() => IdsNeed::Kept,
            need => need,
        };
        let matched = self.match_slots(pattern, need).await?;
        if probe.keeps.is_empty() {
            return Ok(matched);
        }
        // A run whose ids the match left unread, its pattern named, and its
        // located run not yet asked: its keeps are kept as `keep` keeps
        // them, one on `p`, `o` or `g` waiting for the view's read to run it
        // on that run, which stops at the window's last row.
        //
        // Every read that falls back to this match holds its future, so the
        // waiting keeps' future, a kilobyte larger than `keep_reaching`'s,
        // is boxed, and the two are awaited at one point: a borrowed view
        // held across two awaits is laid out beside the match's future, not
        // in its place.
        let keeps = in_column_order(&probe.keeps);
        let kept = if !unlocated && matched.run_pattern().is_some() {
            Either::Left(Box::pin(matched.keep_many(&keeps)))
        } else {
            Either::Right(matched.keep_reaching(&keeps, reach))
        };
        kept.await
    }
}

/// A probe as [`coded`](VortexRdfStore::coded) hands it to the reads: the
/// one given, or a new one of codes. The new one is boxed because a read's
/// future holds this across its awaits: a whole probe there would enlarge
/// every read's future, a probe of codes' too, which never builds one.
pub(in crate::store::query) enum Coded<'p> {
    Given(&'p Probe),
    Codes(Box<Probe>),
}

impl std::ops::Deref for Coded<'_> {
    type Target = Probe;

    fn deref(&self) -> &Probe {
        match self {
            Coded::Given(probe) => probe,
            Coded::Codes(probe) => probe,
        }
    }
}

/// For each of the subject, predicate and object, the keep binding it, by
/// its index among a probe's keeps, and its code
/// ([`keep_bindings`](VortexRdfStore::keep_bindings)).
type KeepBindings = [Option<(usize, TermCode)>; 3];

/// `probe`'s pattern and window, each slot `bindings` binds bound to its
/// code, with those of `keeps` that bind no slot.
#[inline]
fn bound(probe: &Probe, keeps: &[(QuadColumn, Keep)], bindings: KeepBindings) -> Probe {
    fn bind<T: Clone>(
        slot: &Option<Slot<T>>,
        binding: Option<(usize, TermCode)>,
    ) -> Option<Slot<T>> {
        slot.clone().or(binding.map(|(_, code)| Slot::Code(code)))
    }
    let binds = |at: usize| bindings.iter().flatten().any(|&(keep, _)| keep == at);
    Probe {
        subject: bind(&probe.subject, bindings[0]),
        predicate: bind(&probe.predicate, bindings[1]),
        object: bind(&probe.object, bindings[2]),
        graph: probe.graph.clone(),
        keeps: (keeps.iter().enumerate())
            .filter(|&(at, _)| !binds(at))
            .map(|(_, keep)| keep.clone())
            .collect(),
        offset: probe.offset,
        limit: probe.limit,
    }
}

/// `InvalidInput` for a read of no column.
fn check_columns(columns: &[QuadColumn]) -> Result<()> {
    if columns.is_empty() {
        return Err(crate::VortexRdfError::InvalidInput(
            "a probe's read needs at least one column".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
