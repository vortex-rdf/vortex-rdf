//! Keeps that wait on a view. A keep that only a pass over a view's rows
//! answers is not run when called: the view [`keep`] returns holds it, in
//! order with every keep after it. A keep a lookup answers
//! (`keep_without_pass`) still runs at once, on the view without its waiting
//! keeps, and the view it returns carries them on; a served view's subject
//! set behind a waiting keep waits too, since one located in the base comes
//! back in base order. So does a served view's lookup of enough codes that
//! finds the kept rows in order, the first first, called with no keep
//! waiting (`served_lookup_waits`): a search of its run, or a location of
//! its subjects in the base, whose kept view reads off the base in base
//! order; its own read may stop it; any keep after it runs it first, as it
//! ran when called. A read runs the waiting keeps
//! first ([`resolved`]): over every row, once for the view and its clones,
//! which share the run in their [`PendingKeeps`]; a window or capped count,
//! only as far as it reaches ([`pending_reaching`]). Every view a read
//! derives starts from that run, so no path below the public reads meets a
//! waiting keep.
//!
//! [`keep`]: VortexRdfStore::keep
//! [`resolved`]: VortexRdfStore::resolved
//! [`pending_reaching`]: VortexRdfStore::pending_reaching

use std::sync::Arc;

use tokio::sync::OnceCell;

use super::Keep;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::schema::QuadColumn;

/// The keeps waiting on a view, and the view they leave once a read runs
/// them over its every row: one for the view and its clones.
pub(in crate::store) struct PendingKeeps {
    /// What waits.
    waiting: Waiting,
    /// The view the keeps leave over every row, run by the first read that
    /// needs it and read by every clone after it.
    whole: OnceCell<VortexRdfStore>,
}

/// What waits on a view.
enum Waiting {
    /// Keeps only a pass over the view's rows answers, in the order they
    /// were called, each over the previous one's rows.
    Passes(Vec<(QuadColumn, Keep)>),
    /// A served view's keep a lookup answers, a search or a location,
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

    /// This view with `waiting` on it, run by none of its reads yet.
    fn with_waiting(&self, waiting: Waiting) -> Self {
        Self {
            pending_keeps: Some(Arc::new(PendingKeeps {
                waiting,
                whole: OnceCell::new(),
            })),
            ..self.clone()
        }
    }

    /// The keeps only a pass answers waiting on this view. A search waiting
    /// on it has run before any keep after it is called
    /// ([`keep`](VortexRdfStore::keep)), so none is carried as a pass.
    fn waiting_passes(&self) -> Vec<(QuadColumn, Keep)> {
        match self
            .pending_keeps
            .as_deref()
            .map(|pending| &pending.waiting)
        {
            Some(Waiting::Passes(keeps)) => keeps.clone(),
            Some(Waiting::Lookup(_)) => {
                unreachable!("a keep runs the lookup waiting on its view first")
            }
            None => Vec::new(),
        }
    }

    /// This view with the keep of `column` to `keep` waiting after its own.
    pub(super) fn with_pending_keep(&self, column: QuadColumn, keep: &Keep) -> Self {
        observe!(KeepPending);
        let mut keeps = self.waiting_passes();
        keeps.push((column, keep.clone()));
        self.with_waiting(Waiting::Passes(keeps))
    }

    /// This view, which no keep waits on, with the lookup of `column` for
    /// `keep` waiting for its read (`served_lookup_waits`).
    pub(super) fn with_waiting_lookup(&self, column: QuadColumn, keep: &Keep) -> Self {
        observe!(LookupWaiting);
        self.with_waiting(Waiting::Lookup((column, keep.clone())))
    }

    /// Whether a lookup waits on this view.
    pub(super) fn has_waiting_lookup(&self) -> bool {
        self.pending_keeps
            .as_deref()
            .is_some_and(|pending| matches!(pending.waiting, Waiting::Lookup(_)))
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
    /// `reach` (`usize::MAX`: every code), and whether the view it leaves
    /// holds every kept row. A lookup waits only where it may answer,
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
        if let Some(found) = self
            .served_keep_without_pass(column, keep, true, reach)
            .await?
        {
            return Ok((found, false));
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

    /// The first `reach` rows of the view this view's waiting keeps leave:
    /// one pass over its rows before the keeps, in their order (base order,
    /// or a served view's index's order), that stops once `reach` are kept
    /// ([`passed`](Self::passed)), none past them; or a waiting lookup,
    /// which stops at the code whose rows bring them to `reach`, that code's
    /// rows past it kept too. Either that keeps fewer went through every
    /// row, as does a declined location's pass, which keeps every row, so
    /// its rows are the keeps' run: it is cached for the view and its
    /// clones, as a read that runs them whole caches theirs. The empty view
    /// for no row, which reads nothing.
    pub(in crate::store) async fn pending_reaching(&self, reach: usize) -> Result<Self> {
        let unkept = self.without_pending_keeps();
        let Some(pending) = &self.pending_keeps else {
            return Ok(unkept);
        };
        if reach == 0 {
            return Ok(unkept.empty_view());
        }
        let (reached, whole) = match &pending.waiting {
            Waiting::Passes(keeps) => {
                let passes: Vec<(QuadColumn, &Keep)> =
                    keeps.iter().map(|(column, keep)| (*column, keep)).collect();
                (unkept.passed(&passes, reach).await?, false)
            }
            Waiting::Lookup((column, keep)) => {
                unkept.run_waiting_lookup(*column, keep, reach).await?
            }
        };
        // Every kept row, or fewer than the read reached for: it went
        // through every row. A cell already set, or a run in flight, keeps
        // its own.
        if whole
            || reached
                .quads
                .selection_count()?
                .is_some_and(|rows| rows < reach)
        {
            let _ = pending.whole.set(reached.clone());
        }
        Ok(reached)
    }

    /// [`window`](Self::window) of this view when keeps wait on it, `None`
    /// when none does. A window of no row reads nothing. One that reaches
    /// every row (its `offset + limit` saturating), or of a view whose keeps
    /// a read has run, is the window of their run, run over every row and
    /// cached for the view and its clones. Any other is the window of the
    /// kept view's first `offset + limit` rows
    /// ([`pending_reaching`](Self::pending_reaching)): the keeps' pass stops
    /// at its last row.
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
        if reach == usize::MAX || self.resolved_if_run().is_some() {
            let run = self.resolved().await?;
            return Box::pin(run.window(offset, limit)).await.map(Some);
        }
        let reached = self.pending_reaching(reach).await?;
        Box::pin(reached.window(offset, limit)).await.map(Some)
    }

    /// [`size_capped`](Self::size_capped) of this view when keeps wait on
    /// it, `None` when none does. A cap of every row (`usize::MAX`), or one
    /// on a view whose keeps a read has run, is the capped count of their
    /// run, run over every row and cached for the view and its clones. Any
    /// other is the capped count of the kept view's first `limit` rows
    /// ([`pending_reaching`](Self::pending_reaching)): the keeps' pass stops
    /// once it has kept `limit`, a search at the code whose rows bring them
    /// there.
    pub(in crate::store) async fn pending_count_capped(
        &self,
        limit: usize,
    ) -> Result<Option<usize>> {
        if !self.has_pending_keeps() {
            return Ok(None);
        }
        if limit == usize::MAX || self.resolved_if_run().is_some() {
            let run = self.resolved().await?;
            return Box::pin(run.size_capped(limit)).await.map(Some);
        }
        let reached = self.pending_reaching(limit).await?;
        Box::pin(reached.size_capped(limit)).await.map(Some)
    }

    /// This view's waiting keeps run over its every row, in order: the view
    /// they leave, with no keep waiting, in base order or, served, in its
    /// index's order.
    async fn run_pending_keeps_whole(&self) -> Result<Self> {
        let Some(pending) = &self.pending_keeps else {
            return Ok(self.clone());
        };
        let unkept = self.without_pending_keeps();
        match &pending.waiting {
            Waiting::Passes(keeps) => {
                observe!(PendingKeepsRun(keeps.len()));
                unkept.keep_many_now(keeps).await
            }
            Waiting::Lookup((column, keep)) => {
                observe!(PendingKeepsRun(1));
                let (run, _) = unkept.run_waiting_lookup(*column, keep, usize::MAX).await?;
                Ok(run)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use oxrdf::Quad;

    use crate::{CodePattern, Probe, VortexRdfStore};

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
}
