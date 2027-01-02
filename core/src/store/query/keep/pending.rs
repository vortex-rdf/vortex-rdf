//! Keeps that wait on a view. A keep that only a pass over a view's rows
//! answers is not run when called: the view [`keep`] returns holds it, in
//! order with every keep after it. A keep a lookup answers
//! (`keep_without_pass`) still runs at once, on the view without its waiting
//! keeps, and the view it returns carries them on. A served view's lookup of
//! enough codes that finds the kept rows in order, the first first, called
//! with no keep waiting, waits too (`served_lookup_waits`): a search of its
//! run, a location of its subjects in the base, or a subject range whose run
//! moves to the base's rows of it (`served_range_moves`), the last two read
//! off the base in base order; its own read may stop it; a keep after it runs
//! it first, as it ran when called. But on a served view a keep that
//! `keep_many` runs before a waiting one, of an earlier column, plans them
//! all as `keep_many` does, over the rows beneath them, whether or not a read
//! ran them ([`waits_past`](VortexRdfStore::waits_past)): its subject set
//! kept after keeps that wait is located in the base first, as it is when
//! kept first (elsewhere a subject set is located or searched beneath waiting
//! keeps). Where a read ran them, the keep narrows their run instead wherever
//! planning again would only pass the rows beneath them, every one tested
//! again for the run's fewer: where the keeps would all wait again as passes
//! ([`waits_as_passes`](VortexRdfStore::waits_as_passes)), the same rows in
//! the same order, and in memory for a column no probe of the serving
//! component reads, kept now. A read runs the waiting keeps
//! first ([`resolved`]): over every row, once for the view and its clones,
//! which share the run in their [`PendingKeeps`]; a window or capped count,
//! only as far as it reaches ([`pending_reaching`]). A count of every row of
//! a served view whose subject range waits for its run's move counts the
//! run its reads take instead, none of its rows gathered into a view, and
//! keeps the count in their [`PendingKeeps`] for later counts
//! ([`pending_moved_count`]); a window past the first row then runs the
//! range over every row, as a read does. Every view a read derives starts
//! from that run, so no path below the public reads meets a waiting keep. A
//! by-reference view's keeps run on the located run of its pattern, none of
//! its ids read, where that costs less than the pass over them: a window or
//! capped count walks it only as far as it reaches, and a read of every row
//! takes it where it lists a keep or tests nothing at its rows by row id. A
//! small file run whose ids the point reads read passes over them where its
//! run would test every keep at every row (`reference.rs`).
//!
//! [`keep`]: VortexRdfStore::keep
//! [`resolved`]: VortexRdfStore::resolved
//! [`pending_reaching`]: VortexRdfStore::pending_reaching
//! [`pending_moved_count`]: VortexRdfStore::pending_moved_count

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use tokio::sync::OnceCell;

use super::Keep;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::predicate_counts::HeldPredicate;
use crate::store::query::located::CutRun;
use crate::store::query::served::Served;
use crate::store::schema::QuadColumn;

/// The keeps waiting on a view, and the view they leave once a read runs
/// them over its every row, or a count of a moved subject range's run: one
/// for the view and its clones.
pub(in crate::store) struct PendingKeeps {
    /// What waits.
    waiting: Waiting,
    /// The view the keeps leave over every row, run by the first read that
    /// needs it and read by every clone after it.
    whole: OnceCell<VortexRdfStore>,
    /// Whether the located run of a by-reference view's pattern declined
    /// the keeps for any read (`reference.rs`), which no later read of the
    /// view or its clones then asks.
    run_declined: AtomicBool,
    /// The run of a by-reference view's pattern cut to the rows the keeps
    /// leave, where a count found it, none of its ids read (`reference.rs`):
    /// its length is every later count of the view and its clones, and their
    /// reads start from it.
    cut: OnceLock<CutRun>,
    /// The count of the rows a served view's waiting subject range leaves,
    /// where a count of every row counted the run each read of the range
    /// takes (moved to the quad table's rows of it, or a reference run cut
    /// to them), none of those rows gathered into a view
    /// (`served_moved_count`): every later count of the view and its clones
    /// until a read runs the range.
    moved: OnceLock<usize>,
}

impl PendingKeeps {
    /// The keeps only a pass answers, by reference, in the order they were
    /// called. A lookup waits only on a served view, with no keep before it,
    /// and a keep after it runs it first ([`keep`](VortexRdfStore::keep)), so
    /// the keeps asked for, a later keep's or a by-reference view's, are
    /// passes.
    pub(super) fn passes(&self) -> Vec<(QuadColumn, &Keep)> {
        match &self.waiting {
            Waiting::Passes(keeps) => keeps.iter().map(|(column, keep)| (*column, keep)).collect(),
            Waiting::Lookup(_) => unreachable!("a keep runs the lookup waiting on its view first"),
        }
    }

    /// Whether a read found the pattern's located run declining the keeps
    /// whatever it reaches.
    pub(super) fn run_declined(&self) -> bool {
        self.run_declined.load(Ordering::Relaxed)
    }

    /// Records that the pattern's located run declines the keeps for any
    /// read.
    pub(super) fn decline_run(&self) {
        self.run_declined.store(true, Ordering::Relaxed);
    }

    /// The count of the rows the keeps leave, if a count found the
    /// pattern's run cut to them.
    pub(super) fn counted(&self) -> Option<usize> {
        self.cut.get().map(CutRun::len)
    }

    /// The pattern's run cut to the rows the keeps leave, if a count found
    /// it.
    pub(super) fn cut(&self) -> Option<&CutRun> {
        self.cut.get()
    }

    /// Records `cut`, the run a count found, and returns the count of the
    /// cut recorded.
    pub(super) fn count(&self, cut: CutRun) -> usize {
        self.cut.get_or_init(|| cut).len()
    }
}

/// What waits on a view.
enum Waiting {
    /// Keeps only a pass over the view's rows answers, in the order they
    /// were called, each over the previous one's rows.
    Passes(Vec<(QuadColumn, Keep)>),
    /// A served view's keep a lookup answers, a search, a location or a
    /// subject range's move to the base's rows of it (`served_range_moves`),
    /// finding the kept rows in order, the first first
    /// (`served_lookup_waits`): a window or capped count stops it once it
    /// has found the rows it reaches.
    Lookup((QuadColumn, Keep)),
}

impl VortexRdfStore {
    /// Whether keeps wait on this view.
    pub(in crate::store) fn has_pending_keeps(&self) -> bool {
        self.pending_keeps.is_some()
    }

    /// This view without the keeps waiting on it: its rows before them.
    pub(in crate::store) fn without_pending_keeps(&self) -> Self {
        Self {
            pending_keeps: None,
            ..self.clone()
        }
    }

    /// This view with `waiting` on it, run by none of its reads yet: its
    /// rows, those the keeps leave, hold some of its predicate's quads.
    fn with_waiting(&self, waiting: Waiting) -> Self {
        Self {
            pending_keeps: Some(Arc::new(PendingKeeps {
                waiting,
                whole: OnceCell::new(),
                run_declined: AtomicBool::new(false),
                cut: OnceLock::new(),
                moved: OnceLock::new(),
            })),
            predicate_counts: self.predicate_counts.map(HeldPredicate::narrowed),
            ..self.clone()
        }
    }

    /// The keeps only a pass answers waiting on this view
    /// ([`PendingKeeps::passes`]), none where no keep waits.
    fn waiting_passes(&self) -> Vec<(QuadColumn, Keep)> {
        self.pending_keeps
            .as_deref()
            .map_or_else(Vec::new, |pending| {
                pending
                    .passes()
                    .into_iter()
                    .map(|(column, keep)| (column, keep.clone()))
                    .collect()
            })
    }

    /// This view with the keep of `column` to `keep` waiting after its own.
    pub(super) fn with_pending_keep(&self, column: QuadColumn, keep: &Keep) -> Self {
        observe!(KeepPending);
        let mut keeps = self.waiting_passes();
        keeps.push((column, keep.clone()));
        self.with_waiting(Waiting::Passes(keeps))
    }

    /// This view, which no keep waits on, with the lookup of `column` for
    /// `keep` waiting for its read (`served_lookup_waits`), or a subject
    /// range's move to the base's rows of it (`served_range_moves`).
    pub(super) fn with_waiting_lookup(&self, column: QuadColumn, keep: &Keep) -> Self {
        observe!(LookupWaiting);
        self.with_waiting(Waiting::Lookup((column, keep.clone())))
    }

    /// Whether a keep waiting on this view, the lookup's or a pass's, is of
    /// a column `keep_many` runs after `column`
    /// ([`in_column_order`](super::in_column_order)).
    pub(super) fn waits_past(&self, column: QuadColumn) -> bool {
        let after = |waiting: &QuadColumn| waiting.index() > column.index();
        self.pending_keeps
            .as_deref()
            .is_some_and(|pending| match &pending.waiting {
                Waiting::Passes(keeps) => keeps.iter().any(|(waiting, _)| after(waiting)),
                Waiting::Lookup((waiting, _)) => after(waiting),
            })
    }

    /// Every keep waiting on this view, the lookup or the passes, in the
    /// order they were called; none where no keep waits.
    pub(super) fn waiting_keeps(&self) -> Vec<(QuadColumn, Keep)> {
        match self
            .pending_keeps
            .as_deref()
            .map(|pending| &pending.waiting)
        {
            Some(Waiting::Passes(keeps)) => keeps.clone(),
            Some(Waiting::Lookup(lookup)) => vec![lookup.clone()],
            None => Vec::new(),
        }
    }

    /// Whether `count` keeps wait on this view, each one only a pass
    /// answers: what [`keep_many`](VortexRdfStore::keep_many) leaves of
    /// `count` keeps it found no other way to keep.
    pub(super) fn waits_as_passes(&self, count: usize) -> bool {
        self.pending_keeps.as_deref().is_some_and(
            |pending| matches!(&pending.waiting, Waiting::Passes(keeps) if keeps.len() == count),
        )
    }

    /// Whether a lookup waits on this view.
    pub(super) fn has_waiting_lookup(&self) -> bool {
        self.pending_keeps
            .as_deref()
            .is_some_and(|pending| matches!(pending.waiting, Waiting::Lookup(_)))
    }

    /// The subject range waiting on this view for its run's move to the
    /// base's rows of it
    /// ([`served_range_moves`](VortexRdfStore::served_range_moves)), if one
    /// waits.
    pub(super) fn waiting_moved_range(&self) -> Option<&Keep> {
        match self.pending_keeps.as_deref() {
            Some(PendingKeeps {
                waiting: Waiting::Lookup((QuadColumn::S, keep @ Keep::Range(..))),
                ..
            }) => Some(keep),
            _ => None,
        }
    }

    /// Whether the lookup waiting on this view locates subjects in the base
    /// ([`served_lookup_locates`](VortexRdfStore::served_lookup_locates)):
    /// the view a read runs it to is a view on the base, read in base order
    /// and served by no index, as when it runs when called.
    pub(in crate::store) fn waits_to_locate(&self) -> bool {
        match self.pending_keeps.as_deref() {
            Some(PendingKeeps {
                waiting: Waiting::Lookup((column, _)),
                ..
            }) => self.served_lookup_locates(*column),
            _ => false,
        }
    }

    /// The lookup of `column` for `keep` that waits on this view, run on the
    /// view beneath it as [`keep`](VortexRdfStore::keep) would have run it
    /// when called, found as far as the code whose rows bring them to
    /// `reach` (`usize::MAX`: every code), a moved subject range as far as
    /// its `reach`th row, and whether the view it leaves holds every kept
    /// row. A lookup waits only where it may answer,
    /// weighed against the most rows the view may hold, but may still
    /// decline when it runs (weighed against the rows the view holds, or at
    /// a file chunk its searches cross that has no probe): the pass answers
    /// then, the lookup not tried again. A search's pass stops once it has
    /// kept `reach` rows, in the index's order; a location's passes every
    /// row, its kept rows read off the base, in base order, as the view's
    /// statistics gave them before the read: every kept row.
    async fn run_waiting_lookup(
        &self,
        column: QuadColumn,
        keep: &Keep,
        reach: usize,
    ) -> Result<(Self, bool)> {
        // Where a location gives up, the pass that answers keeps every row,
        // as a declined location's does below.
        if let Some(found) = self
            .served_keep_without_pass(column, keep, true, reach)
            .await?
        {
            return Ok(found);
        }
        let passes = [(column, keep)];
        if self.served_lookup_locates(column) {
            let passed = Box::pin(self.passed(&passes, usize::MAX)).await?;
            return Ok((passed.served_on_base().await?, true));
        }
        Ok((Box::pin(self.passed(&passes, reach)).await?, false))
    }

    /// `kept`, a narrowing of this view's rows before its waiting keeps, with
    /// those keeps waiting on it. Its run is its own: this view's would hand
    /// it rows it does not hold.
    pub(super) fn carrying_pending_keeps(&self, kept: Self) -> Self {
        if !self.has_pending_keeps() {
            return kept;
        }
        kept.with_waiting(Waiting::Passes(self.waiting_passes()))
    }

    /// The view this view's reads read: the view itself when no keep waits
    /// on it, else the view its waiting keeps leave, run over its every row
    /// by the first read that asks and cached for the view and its clones.
    /// Concurrent first reads wait on one run. A run that fails is not
    /// cached, so the next read runs the keeps again.
    pub(in crate::store) async fn resolved(&self) -> Result<&Self> {
        match &self.pending_keeps {
            None => Ok(self),
            Some(pending) => {
                pending
                    .whole
                    .get_or_try_init(|| self.run_pending_keeps_whole())
                    .await
            }
        }
    }

    /// The view this view's waiting keeps leave, if a read has run them.
    pub(in crate::store) fn resolved_if_run(&self) -> Option<&Self> {
        self.pending_keeps.as_ref()?.whole.get()
    }

    /// The first `reach` rows of the view this view's waiting keeps leave,
    /// and none past them, but where lookups answer every keep: every kept
    /// row then, for the reader to cut. A by-reference view's are a walk of
    /// the located run of its pattern that stops at its `reach`th kept row
    /// ([`pattern_kept`](Self::pattern_kept)), none of its ids read; where
    /// that run declines, or a small file run's ids are read and its run
    /// would test every keep at every row, the lookups its keeps allow,
    /// which `keep` left waiting with them, then a pass
    /// ([`keep_reaching`](Self::keep_reaching)). A served view's waiting
    /// lookup stops at the code whose rows bring them to `reach`, that
    /// code's rows past it kept too, and a moved subject range at its
    /// `reach`th row. Any other view's are one pass over its
    /// rows before the keeps, in their order (base order, or a served view's
    /// index's order), that stops once `reach` are kept
    /// ([`passed`](Self::passed)). A walk, pass or waiting lookup that keeps
    /// fewer went through every row, as does a declined location's pass,
    /// which keeps every row, and a by-reference view's lookups, which stop
    /// at no reach, kept every row where they keep more, so their rows are
    /// the keeps' run: it is cached for the view and its
    /// clones, as a read that runs them whole caches theirs. The empty view
    /// for no row, which reads nothing, and the view as it is, every row,
    /// where no keep waits on it.
    pub(in crate::store) async fn pending_reaching(&self, reach: usize) -> Result<Self> {
        let unkept = self.without_pending_keeps();
        let Some(pending) = &self.pending_keeps else {
            return Ok(unkept);
        };
        if reach == 0 {
            return Ok(unkept.empty_view());
        }
        // The pass, every view's but a by-reference one's, runs inline: a
        // read's future then holds the pass, the view it reads and a few
        // words. A by-reference view's walk of its pattern's run and its
        // lookups, and a served view's waiting lookup, rarer than the pass
        // and as large or larger, are boxed, so none sets the size of every
        // read's future.
        let (reached, whole) = match &pending.waiting {
            Waiting::Passes(keeps) => {
                let passes = pending.passes();
                let reached = if unkept.run_pattern().is_none() {
                    unkept.passed(&passes, reach).await?
                } else if let Some(kept) = Box::pin(unkept.pattern_kept(pending, reach)).await? {
                    kept
                } else {
                    // Keeps `keep` left waiting before looking them up:
                    // their lookups first, then the pass.
                    Box::pin(unkept.keep_reaching(keeps, reach)).await?
                };
                // Fewer kept rows than the walk or pass reached for: it went
                // through every row. More: lookups, which stop at no reach,
                // kept every row.
                let whole = reached
                    .quads
                    .selection_count()?
                    .is_some_and(|rows| rows != reach);
                (reached, whole)
            }
            Waiting::Lookup((column, keep)) => {
                let (reached, whole) =
                    Box::pin(unkept.run_waiting_lookup(*column, keep, reach)).await?;
                // Every kept row, or fewer than the read reached for: it went
                // through every code. More are the rows of the code that
                // brought them to `reach`, past it.
                let whole = whole
                    || reached
                        .quads
                        .selection_count()?
                        .is_some_and(|rows| rows < reach);
                (reached, whole)
            }
        };
        // A cell already set, or a run in flight, keeps its own.
        if whole {
            let _ = pending.whole.set(reached.clone());
        }
        Ok(reached)
    }

    /// [`window`](Self::window) of this view when keeps wait on it, `None`
    /// when none does. A window of no row reads nothing. One that reaches
    /// every row (its `offset + limit` saturating), or of a view whose keeps
    /// a read has run, or one past the first row of a view whose moved
    /// subject range a count counted
    /// ([`pending_moved_count`](Self::pending_moved_count)), is the window of
    /// their run, run over every row and cached for the view and its clones.
    /// Any other is the window of the
    /// kept view's first `offset + limit` rows
    /// ([`pending_reaching`](Self::pending_reaching)): the keeps' pass, or a
    /// by-reference view's walk of its pattern's run, stops at its last row.
    pub(in crate::store) async fn pending_window(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<Self>> {
        if !self.has_pending_keeps() {
            return Ok(None);
        }
        if limit == 0 {
            return Ok(Some(self.empty_view()));
        }
        let reach = offset.saturating_add(limit);
        // A window past the first row of a view whose moved subject range a
        // count counted runs the range whole, as that count ran it before it
        // counted the run: the pages after a count then cut one run, where
        // each would walk the moved rows to its last row again.
        if reach == usize::MAX
            || self.resolved_if_run().is_some()
            || (offset > 0 && self.moved_counted().is_some())
        {
            let run = self.resolved().await?;
            return Box::pin(run.window(offset, limit)).await.map(Some);
        }
        let reached = self.pending_reaching(reach).await?;
        Box::pin(reached.window(offset, limit)).await.map(Some)
    }

    /// [`size_capped`](Self::size_capped) of this view when keeps wait on it,
    /// `None` when none does. Where a by-reference view's waiting subject
    /// ranges cut its pattern's run, the cut's length, capped, no row id read
    /// ([`pending_count`](Self::pending_count)). Where a served view's
    /// subject range waits for its run's move, a cap of every row is the
    /// count of the run its reads take, none of its rows gathered, and any
    /// cap is that count, capped, once a count has found it
    /// ([`pending_moved_count`](Self::pending_moved_count)). Otherwise a cap
    /// of every row (`usize::MAX`), or one on a view whose keeps a read has
    /// run, is the capped count of their run, run over every row and cached
    /// for the view and its clones. Any other is
    /// the capped count of the kept view's first `limit` rows
    /// ([`pending_reaching`](Self::pending_reaching)): the keeps' pass, or a
    /// by-reference view's walk of its pattern's run, stops once it has kept
    /// `limit`, a waiting lookup at the code whose rows bring them there, and
    /// the count of lookups that keep more stops there too.
    pub(in crate::store) async fn pending_count_capped(
        &self,
        limit: usize,
    ) -> Result<Option<usize>> {
        if !self.has_pending_keeps() {
            return Ok(None);
        }
        if let Some(rows) = self.pending_count().await? {
            return Ok(Some(rows.min(limit)));
        }
        // A cap of every row counts a waiting moved range's run, as `size`
        // does; a smaller one takes that count once a count found it, and
        // otherwise reads only as far as it reaches, below.
        let moved = match limit {
            usize::MAX => self.pending_moved_count().await?,
            _ => self.moved_counted(),
        };
        if let Some(rows) = moved {
            return Ok(Some(rows.min(limit)));
        }
        if limit == usize::MAX || self.resolved_if_run().is_some() {
            let run = self.resolved().await?;
            return Box::pin(run.size_capped(limit)).await.map(Some);
        }
        let reached = self.pending_reaching(limit).await?;
        Box::pin(reached.size_capped(limit)).await.map(Some)
    }

    /// The count of the rows this view's waiting keeps leave, where its
    /// pattern's located run counts them unread
    /// ([`pattern_counted`](Self::pattern_counted)): a by-reference view of
    /// one predicate or object ([`counted_codes`](Self::counted_codes)),
    /// whose waiting keeps are subject ranges over a base sorted by
    /// subject, which cut that run, and which no read has run yet (a read's
    /// run counts its own rows). The cut is kept for the view and its
    /// clones: a later count is its length, and a later read starts from it.
    /// `None` for any other view, for the caller's count of the view the
    /// keeps' read leaves: a keep listed or tested at the run's rows reads
    /// them, which that read would read again, so the count leaves it to the
    /// read, whose run is cached.
    pub(in crate::store) async fn pending_count(&self) -> Result<Option<usize>> {
        let Some(pending) = &self.pending_keeps else {
            return Ok(None);
        };
        let Waiting::Passes(keeps) = &pending.waiting else {
            return Ok(None);
        };
        let cuts = keeps
            .iter()
            .all(|(column, keep)| *column == QuadColumn::S && matches!(keep, Keep::Range(..)));
        if !cuts
            || pending.run_declined()
            || self.resolved_if_run().is_some()
            || !self.quads.subject_sorted()
        {
            return Ok(None);
        }
        if let Some(rows) = pending.counted() {
            return Ok(Some(rows));
        }
        // A run of a second pinned slot, or of a pinned graph, checks it at
        // its rows: no cut of it counts, and the run is left unlocated.
        let Some(codes) = self.counted_codes() else {
            return Ok(None);
        };
        // Boxed, with the view the run is counted from: only a by-reference
        // view counts its run, and every count of a view whose keeps wait
        // awaits this future.
        Box::pin(async move {
            let unkept = self.without_pending_keeps();
            unkept.pattern_counted(pending, codes).await
        })
        .await
    }

    /// The count of every row this served view's waiting subject range
    /// leaves, where its run moves to the quad table's rows of the range
    /// (`served_range_moves`) and no read has run it yet (a read's run
    /// counts its own rows): the count a count found, else the run each
    /// read of the range takes, counted as a probe's count counts it
    /// ([`served_moved_count`](Self::served_moved_count)), none of its rows
    /// gathered into a view, and the count kept for the view and its clones.
    /// `None` for any other view, and where no read would take that run, for
    /// the caller's count of the read.
    pub(in crate::store) async fn pending_moved_count(&self) -> Result<Option<usize>> {
        let (Some(keep), Some(pending)) = (self.waiting_moved_range(), &self.pending_keeps) else {
            return Ok(None);
        };
        if self.resolved_if_run().is_some() {
            return Ok(None);
        }
        if let Some(&rows) = pending.moved.get() {
            return Ok(Some(rows));
        }
        // Boxed: only a served view's moved range counts its run, and every
        // count of a view whose keeps wait awaits this future.
        Box::pin(async move {
            let unkept = self.without_pending_keeps();
            let Some(rows) = unkept.served_moved_count(keep).await? else {
                return Ok(None);
            };
            observe!(ServedRangeCounted(rows));
            Ok(Some(*pending.moved.get_or_init(|| rows)))
        })
        .await
    }

    /// The count of every row this served view's waiting subject range
    /// leaves, if a count found it
    /// ([`pending_moved_count`](Self::pending_moved_count)) and no read has
    /// run the range since.
    fn moved_counted(&self) -> Option<usize> {
        let pending = self.pending_keeps.as_deref()?;
        if self.resolved_if_run().is_some() {
            return None;
        }
        pending.moved.get().copied()
    }

    /// This view's waiting keeps run over its every row, in order: the view
    /// they leave, with no keep waiting, in base order or, served, in its
    /// index's order. A by-reference view's run on the located run of its
    /// pattern where that run tests nothing at its rows by row id, each keep
    /// listed ([`pattern_kept`](Self::pattern_kept)), none of its ids read.
    async fn run_pending_keeps_whole(&self) -> Result<Self> {
        let Some(pending) = &self.pending_keeps else {
            return Ok(self.clone());
        };
        let unkept = self.without_pending_keeps();
        match &pending.waiting {
            Waiting::Passes(keeps) => {
                observe!(PendingKeepsRun(keeps.len()));
                // Boxed, as in `pending_reaching`: every read of a view whose
                // keeps wait awaits this future until their run is cached,
                // and the walk, which only a by-reference view takes, would
                // set its size.
                if unkept.run_pattern().is_some()
                    && let Some(kept) = Box::pin(unkept.pattern_kept(pending, usize::MAX)).await?
                {
                    return Ok(kept);
                }
                // A served view's in the index's order, as its windows pass
                // them: planned again, one might leave that order for a
                // lookup in the base. Boxed as well: no other view's are
                // passed here.
                if Served::of(&unkept.quads).is_some() {
                    return Box::pin(unkept.passed(&pending.passes(), usize::MAX)).await;
                }
                unkept.keep_many_now(keeps).await
            }
            Waiting::Lookup((column, keep)) => {
                observe!(PendingKeepsRun(1));
                // Boxed for the same reason: only a served view's lookup
                // waits.
                let (run, _) =
                    Box::pin(unkept.run_waiting_lookup(*column, keep, usize::MAX)).await?;
                Ok(run)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use oxrdf::Quad;

    use crate::error::Result;
    use crate::{CodePattern, Indexes, LayoutStrategy, Probe, RawQuad, VortexRdfStore};

    /// The futures of a view's reads are `Send`, so a binding layer can await
    /// them on its runtime's workers.
    #[test]
    fn view_read_futures_are_send() {
        fn assert_send<T: Send>(_: &T) {}
        fn check(view: &VortexRdfStore, quad: &Quad, probe: &Probe, pattern: CodePattern) {
            assert_send(&view.window(0, 10));
            assert_send(&view.partitions(NonZeroUsize::MIN));
            assert_send(&view.size());
            assert_send(&view.size_capped(10));
            assert_send(&view.exists());
            assert_send(&view.code_columns_gathered());
            assert_send(&view.quads_vec());
            assert_send(&view.shared_quads_vec());
            assert_send(&view.match_pattern(None, None, None, None));
            assert_send(&view.contains(quad));
            assert_send(&view.to_bytes());
            assert_send(&view.run_probe(probe));
            assert_send(&view.count_probe(probe));
            assert_send(&view.probe_codes(probe));
            assert_send(&view.probe_rows(probe));
            assert_send(&view.locate_codes(pattern, 0, None));
        }
        let _ = check;
    }

    /// While its pass runs, a window or capped count of a view whose keeps
    /// wait holds the pass, the view the pass reads and a few words: no
    /// by-reference view's walk of its pattern's run or its result, and no
    /// lookups' future. Every read that may run waiting keeps (a probe's
    /// count among them) holds this future, and an executor moves a future
    /// whole, so a kilobyte more here is paid by every such read, keeps or
    /// not.
    #[tokio::test]
    async fn a_pending_reads_future_holds_its_pass_and_little_more() {
        let quads = futures::stream::iter(Vec::<Result<RawQuad>>::new());
        let view =
            VortexRdfStore::from_quads(quads, LayoutStrategy::Dictionary, Indexes::default())
                .await
                .expect("store");
        let reaching = size_of_val(&view.pending_reaching(10));
        let pass = size_of_val(&view.passed(&[], 10));
        let unkept = size_of::<VortexRdfStore>();
        let words = 16 * size_of::<usize>();
        assert!(
            reaching <= pass + unkept + words,
            "{reaching} bytes: more than the pass's {pass}, a view's {unkept} and {words}"
        );
    }

    /// While the keeps run over its every row, a read of a view whose keeps
    /// wait, which every read of it awaits until that run is cached
    /// ([`resolved`](VortexRdfStore::resolved)), holds the run, the view
    /// it runs over and a few words: no by-reference view's walk of its
    /// pattern's run, which no other view takes.
    #[tokio::test]
    async fn a_whole_reads_future_holds_its_run_and_little_more() {
        let quads = futures::stream::iter(Vec::<Result<RawQuad>>::new());
        let view =
            VortexRdfStore::from_quads(quads, LayoutStrategy::Dictionary, Indexes::default())
                .await
                .expect("store");
        let whole = size_of_val(&view.run_pending_keeps_whole());
        let run = size_of_val(&view.keep_many_now(&[]));
        let unkept = size_of::<VortexRdfStore>();
        let words = 16 * size_of::<usize>();
        assert!(
            whole <= run + unkept + words,
            "{whole} bytes: more than the run's {run}, a view's {unkept} and {words}"
        );
    }
}
