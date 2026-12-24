//! Probes: a pattern of terms or term codes ([`Slot`]), each with its own
//! keeps and window, counted, matched to a view, or read as the bindings
//! read them (code columns, or rows decoded to terms, whole or in chunks);
//! batches of them answered in input order, a file-backed store overlapping
//! the probes' I/O. A probe is answered from a located run when one answers
//! its pattern (`query::located`), its terms looked up as codes first on a
//! store whose rows are all in its term dictionary, and its keeps applied to
//! the run where the run can apply them.

use std::num::NonZero;
use std::sync::LazyLock;

use futures::future::Either;
use futures::stream::{self, BoxStream};
use futures::{StreamExt as _, TryStreamExt as _};
use oxrdf::{GraphName, NamedNode, NamedOrBlankNode, Term};
use vortex_buffer::Buffer;

use crate::common::terms::{self, Trust, at};
use crate::error::Result;
use crate::store::layouts::{Prepared, QuadPattern};
use crate::store::query::keep::{Keep, in_column_order};
use crate::store::read::chunks::check_batch;
use crate::store::read::ending_at_error;
use crate::store::schema::{QuadColumn, Slot, TermCode};
use crate::{CodeChunkStream, CodePattern, DictReader, SharedQuad, ViewStatistics};

use crate::store::IdsNeed;
use crate::store::VortexRdfStore;

/// One probe: a pattern (`None` = free, as for
/// [`match_pattern`](VortexRdfStore::match_pattern)), each bound position a
/// term or its code in the store's dictionary ([`Slot`]), with the
/// narrowing to apply to its match: keeps per column, then a window. Two
/// probes are equal when built alike: the same slots, the same keeps in the
/// same order, and the same window.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Probe {
    pub subject: Option<Slot<NamedOrBlankNode>>,
    pub predicate: Option<Slot<NamedNode>>,
    pub object: Option<Slot<Term>>,
    pub graph: Option<Slot<GraphName>>,
    /// Keeps applied to the match, planned together as
    /// [`keep_many`](VortexRdfStore::keep_many) plans them: settled first by
    /// the bounds, then applied in column order, whatever order they are
    /// listed in here.
    pub keeps: Vec<(QuadColumn, Keep)>,
    /// Rows to skip before the window (see
    /// [`window`](VortexRdfStore::window)); `0` skips none.
    pub offset: usize,
    /// Rows to take; `None` takes every row after the offset.
    pub limit: Option<usize>,
}

/// A probe of `pattern`'s codes, with no narrowing.
impl From<CodePattern> for Probe {
    fn from(pattern: CodePattern) -> Self {
        Self {
            subject: pattern.subject.map(Slot::Code),
            predicate: pattern.predicate.map(Slot::Code),
            object: pattern.object.map(Slot::Code),
            graph: pattern.graph.map(Slot::Code),
            ..Self::default()
        }
    }
}

impl Probe {
    /// A probe of a pattern of terms, with no narrowing.
    pub fn new(
        subject: Option<NamedOrBlankNode>,
        predicate: Option<NamedNode>,
        object: Option<Term>,
        graph: Option<GraphName>,
    ) -> Self {
        Self {
            subject: subject.map(Slot::Term),
            predicate: predicate.map(Slot::Term),
            object: object.map(Slot::Term),
            graph: graph.map(Slot::Term),
            ..Self::default()
        }
    }

    /// A probe, with no narrowing, of a quad pattern spelled as text: the four
    /// optional term spellings the string-typed frontends (Python, Java and
    /// the CLI) accept. The subject is a named or blank node, the predicate a
    /// named node, the object any term (a bare IRI, without angle brackets,
    /// included), the graph a named or blank node or a default-graph spelling
    /// (`""`, `default`, `[]`); a `None` slot stays free.
    ///
    /// The first invalid slot, in subject-predicate-object-graph order, is an
    /// [`InvalidInput`](crate::VortexRdfError::InvalidInput) error whose
    /// message leads with the slot (`pattern subject:`, `pattern predicate:`,
    /// `pattern object:` or `pattern graph:`), then the term parser's reason.
    /// The CLI picks the hint it reports for a flag by that label.
    pub fn parse(
        subject: Option<&str>,
        predicate: Option<&str>,
        object: Option<&str>,
        graph: Option<&str>,
    ) -> Result<Self> {
        Self::from_slots([subject, predicate, object, graph].map(|term| term.map(Slot::Term)))
    }

    /// A probe, with no narrowing, of a pattern whose bound positions, in
    /// `(s, p, o, g)` order, are each a term spelled as text or a term code:
    /// the slots the bindings take, which bind a position to one or the
    /// other. A spelled term parses, and fails, as [`parse`](Self::parse)'s
    /// do; a code is bound as it is.
    pub fn from_slots(slots: [Option<Slot<&str>>; 4]) -> Result<Self> {
        let [subject, predicate, object, graph] = slots;
        Ok(Self {
            subject: parsed(subject, |s| {
                at("pattern subject", terms::subject(s, Trust::Input))
            })?,
            predicate: parsed(predicate, |p| {
                at("pattern predicate", terms::named_node(p, Trust::Input))
            })?,
            object: parsed(object, |o| {
                at("pattern object", terms::term(o, Trust::Input))
            })?,
            graph: parsed(graph, |g| {
                at("pattern graph", terms::graph_name(g, Trust::Input))
            })?,
            ..Self::default()
        })
    }

    /// This probe with a keep on `column` appended.
    pub fn keep(mut self, column: QuadColumn, keep: Keep) -> Self {
        self.keeps.push((column, keep));
        self
    }

    /// This probe windowed to `limit` rows after `offset`.
    pub fn window(mut self, offset: usize, limit: Option<usize>) -> Self {
        self.offset = offset;
        self.limit = limit;
        self
    }

    /// The rows of the match this probe's window reaches: the offset's and
    /// the limit's, none for a limit of no row, whatever the offset, or
    /// every row without a limit.
    pub(super) fn reach(&self) -> usize {
        match self.limit {
            Some(0) => 0,
            Some(limit) => self.offset.saturating_add(limit),
            None => usize::MAX,
        }
    }

    /// The probe's pattern, as the match takes it.
    fn pattern(&self) -> QuadPattern<'_> {
        QuadPattern {
            subject: self.subject.as_ref().map(Slot::as_ref),
            predicate: self.predicate.as_ref().map(Slot::as_ref),
            object: self.object.as_ref().map(Slot::as_ref),
            graph: self.graph.as_ref().map(Slot::as_ref),
        }
    }

    /// The probe's pattern as codes, when it binds no term: what a located
    /// run is asked for.
    pub(crate) fn code_pattern(&self) -> Option<CodePattern> {
        fn code<T>(slot: &Option<Slot<T>>) -> Option<Option<TermCode>> {
            match slot {
                None => Some(None),
                Some(Slot::Code(code)) => Some(Some(*code)),
                Some(Slot::Term(_)) => None,
            }
        }
        Some(CodePattern::new(
            code(&self.subject)?,
            code(&self.predicate)?,
            code(&self.object)?,
            code(&self.graph)?,
        ))
    }
}

/// A position's slot with its spelled term parsed by `parse`, a code kept.
fn parsed<T>(
    slot: Option<Slot<&str>>,
    parse: impl FnOnce(&str) -> Result<T>,
) -> Result<Option<Slot<T>>> {
    slot.map(|slot| match slot {
        Slot::Term(spelled) => parse(spelled).map(Slot::Term),
        Slot::Code(code) => Ok(Slot::Code(code)),
    })
    .transpose()
}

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

    /// The row count of one probe's match through the general match, its
    /// window included, counted as its view: with a limit,
    /// [`size_capped`](Self::size_capped) at `offset + limit`, which stops
    /// reading at the cap, less the offset; without one, [`size`](Self::size)
    /// less the offset, a located index run leaving its ids to the count.
    pub(crate) async fn matched_count(&self, probe: &Probe) -> Result<usize> {
        let need = IdsNeed::CountOrWindow {
            reach: probe.reach(),
        };
        let view = self.run_pattern_and_keeps(probe, need, true).await?;
        match probe.limit {
            // An offset consumes rows before the cap counts them.
            Some(limit) => Ok(view
                .size_capped(probe.offset.saturating_add(limit))
                .await?
                .saturating_sub(probe.offset)),
            None => Ok(view.size().await?.saturating_sub(probe.offset)),
        }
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
    /// read to ask a run.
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
        // A window that cannot cut a row is the matched view itself.
        let limit = probe.limit.unwrap_or(usize::MAX);
        Ok(view
            .window_cutting(probe.offset, limit)
            .await?
            .unwrap_or(view))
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
    /// in that order: a located run read `batch_rows` of its rows at a time,
    /// each at most once and none past the window's last; any other probe's
    /// view's [`code_chunks`](Self::code_chunks), and no chunk for a term the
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
        let view = self.run_probe(probe).await?;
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
        let view = self.run_probe(probe).await?;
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
    /// its keeps and window kept, so the located run of its pattern can
    /// answer it, and the general match, where none does, takes the codes
    /// without looking the terms up again; `None` when the dictionary lacks
    /// a term, so no row matches. Any other probe comes back as it is, and
    /// its match looks its terms up itself: one of codes alone, or one on a
    /// view no run reads ([`coded_as_given`](Self::coded_as_given)). On a
    /// pending view, so, a probe that binds the view's role to the same term
    /// is one match of both patterns, as the pending pattern spells it.
    async fn coded<'p>(&self, probe: &'p Probe) -> Result<Option<Coded<'p>>> {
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
        let coded = Probe {
            keeps: probe.keeps.clone(),
            ..Probe::from(pattern)
        }
        .window(probe.offset, probe.limit);
        Ok(Some(Coded::Codes(Box::new(coded))))
    }

    /// The probe as the reads take it when [`coded`](Self::coded) has nothing
    /// to look up: one binding codes alone, or one on a view no located run
    /// reads ([`can_locate`](Self::can_locate)). The reads ask it first, and
    /// inline it, so such a probe (every search by codes is one) builds and
    /// polls no lookup future: awaited for every probe, that future cost a
    /// search through the Java binding 64 to 80 instructions, up to 0.8%
    /// (callgrind).
    #[inline]
    fn coded_as_given<'p>(&self, probe: &'p Probe) -> Option<Coded<'p>> {
        (probe.code_pattern().is_some() || !self.can_locate()).then_some(Coded::Given(probe))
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
enum Coded<'p> {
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
