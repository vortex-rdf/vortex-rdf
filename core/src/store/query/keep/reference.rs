//! A by-reference view's keeps, read through the located run of its pattern.
//! A match over every row that a by-reference index answers (`?p??` by
//! `index:ref-p`, `??o?` by `index:ref-o`) leaves its run's ids unread and,
//! where the run is at least 1,024 rows wide or of unknown width, names its
//! pattern (`query/matching`): its rows are those the pattern's located run
//! holds, the run a probe of the same pattern reads (`query/located`), found
//! by the codes the match resolved, no term of it looked up again. A keep
//! on a slot the pattern binds is settled when called by the code its match
//! resolved there ([`keep`]), the ids still unread. A keep on another of `p`,
//! `o` or `g`, or a subject range over a base sorted by subject, waits, the
//! ids still unread, but on a file run few enough rows to read point by
//! point ([`read_by_points`]), or a subject range once a read of the view
//! or a clone has sorted its ids, which a binary search of them keeps
//! when called ([`ids_read`]); a read runs the waiting keeps on that run
//! as a probe's keeps do: a subject range cutting the run to the positions
//! listing its rows, by searches alone, a keep on the other reference slot
//! listed from that slot's own index where its codes and rows cost less
//! than the run's test, and any other tested at the run's rows as its blocks
//! are read, a window or capped count walking them only to its last row. A
//! read of every row that would test a keep at every row of a run no range
//! cut passes over the run's ids instead, on either backend, the pass
//! costing less (measured in memory; `pending.rs`). A count of subject
//! ranges that leave the cut run nothing to test is the cut's length, no
//! id of it read, and the cut is kept for the view's later counts and reads,
//! which start from it ([`pattern_counted`]). The kept rows are a view
//! on the base, in base order ([`located_view`]), as a subject set located in
//! the base leaves (`subjects.rs`).
//!
//! [`ids_read`]: VortexRdfStore::ids_read
//! [`keep`]: VortexRdfStore::keep
//! [`located_view`]: VortexRdfStore::located_view
//! [`pattern_counted`]: VortexRdfStore::pattern_counted
//! [`read_by_points`]: VortexRdfStore::read_by_points

use super::pending::PendingKeeps;
use crate::CodePattern;
use crate::error::Result;
use crate::observe::observe;
use crate::store::Backend;
use crate::store::VortexRdfStore;
use crate::store::layouts::OwnedQuadPattern;
use crate::store::query::located::{PatternRows, every_row_tested, locate_enabled};
#[cfg(feature = "file-io")]
use crate::store::query::planner::{Question, decide};
use crate::store::view::selection::{NamedRun, ViewSelection};

impl VortexRdfStore {
    /// The pattern this view's pending ids are the matches of, where its
    /// keeps read through that pattern's located run
    /// ([`pattern_kept`](Self::pattern_kept)): an unserved view whose match
    /// over every row left its ids unread and named its pattern, binding no
    /// subject (whose run may be the subject-sorted base's own), on a store
    /// whose runs locate ([`locate_enabled`]). Such a view is a
    /// by-reference index's whole run, whose rows are the quad table's, or
    /// any other run its match left pending and unserved (a by-copy run
    /// with no serve plan): nothing read tells them apart, so the second is
    /// admitted too, and a read finds its pattern's located run no
    /// reference index's and passes over its ids, as any pending view's
    /// keeps pass ([`located_pattern_rows`](Self::located_pattern_rows)).
    /// `None` for any other view. Decided without a read.
    pub(in crate::store::query) fn run_pattern(&self) -> Option<&OwnedQuadPattern> {
        self.run_named().map(|named| &named.pattern)
    }

    /// The named run of [`run_pattern`](Self::run_pattern): its pattern
    /// beside the codes its match resolved for the roles it binds, which
    /// the reads of the view's keeps pin. `None` where `run_pattern` is.
    fn run_named(&self) -> Option<&NamedRun> {
        if !locate_enabled() || !self.is_code_view() || self.quads.served_component().is_some() {
            return None;
        }
        let ViewSelection::Pending {
            matches: Some(named),
            ..
        } = &self.quads.selection
        else {
            return None;
        };
        named
            .pattern
            .as_pattern()
            .subject
            .is_none()
            .then_some(named)
    }

    /// Whether this file view's rows, counted without a read (a
    /// by-reference run's located width), are few enough that a keep reads
    /// them point by point ([`Question::FilePoints`]): a keep on such a run
    /// is then kept when called, as on any small file selection, where a
    /// waiting keep would walk the run again for every window; one the point
    /// reads decline waits, its reads passing over the ids they read where
    /// the run would test every keep at every row
    /// ([`passes_read_ids`](Self::passes_read_ids)). `false` in memory, where
    /// no lookup answers a keep on `p`, `o` or `g`, and for rows not counted.
    pub(super) fn read_by_points(&self) -> Result<bool> {
        match &self.quads.backend {
            Backend::InMemory(_) => Ok(false),
            #[cfg(feature = "file-io")]
            Backend::File(_) => {
                let Some(selected) = self.quads.selection_count()? else {
                    return Ok(false);
                };
                Ok(decide(Question::FilePoints { selected }).is_lookup())
            }
        }
    }

    /// Whether this run's ids are read already, and its keeps pass over them
    /// rather than walk the run where it would test each at every row
    /// ([`pattern_kept`](Self::pattern_kept)): a file run few enough to read
    /// point by point ([`read_by_points`](Self::read_by_points)), whose ids
    /// a keep's point reads read and declined, passed as a small file
    /// selection's keeps pass. Where its run lists a set or range, it still
    /// walks, as a larger run whose ids some other read read always does: no
    /// pass over its ids costs less.
    fn passes_read_ids(&self) -> Result<bool> {
        Ok(self.ids_read() && self.read_by_points()?)
    }

    /// Whether a read sorted this pending view's ids into base order, by
    /// this view or any clone ([`LazyRowIds::is_read`]): a keep then cuts
    /// or passes over the ids read rather than walk the run. `false` for
    /// any other selection.
    ///
    /// [`LazyRowIds::is_read`]: crate::store::indexes::LazyRowIds::is_read
    pub(super) fn ids_read(&self) -> bool {
        matches!(&self.quads.selection, ViewSelection::Pending { ids, .. } if ids.is_read())
    }

    /// The view the keeps of `pending` leave of this by-reference view's
    /// first `reach` rows (`usize::MAX`: every row), none of its ids read:
    /// the rows its pattern's located run keeps, read as a probe's keeps are
    /// ([`located_pattern_rows`](Self::located_pattern_rows)), as a view on
    /// the base in base order ([`located_view`](Self::located_view)); where
    /// a count recorded the run cut on `pending`
    /// ([`pattern_counted`](Self::pattern_counted)), read from that cut, the
    /// run neither located nor cut again. `None` for any other view
    /// ([`run_pattern`](Self::run_pattern)), for a read of every row, or of
    /// a small file run whose ids are read
    /// ([`passes_read_ids`](Self::passes_read_ids)), whose keeps the run
    /// would each test at every row ([`every_row_tested`]), or where the run
    /// declines, for the caller's pass. A decline that holds for any read
    /// is recorded on `pending`, so no later read of the view or its clones
    /// asks the run again.
    pub(super) async fn pattern_kept(
        &self,
        pending: &PendingKeeps,
        reach: usize,
    ) -> Result<Option<Self>> {
        let Some(named) = self.run_named() else {
            return Ok(None);
        };
        // A count's cut: the read starts from it, the run neither located nor
        // cut again.
        if let Some(cut) = pending.cut() {
            let rows = cut.rows(reach).await?;
            observe!(PendingKeepsLocated(rows.len()));
            return Ok(Some(self.located_view(rows)));
        }
        if pending.run_declined() {
            return Ok(None);
        }
        // Where the run would test every keep at every row, a read of every
        // row, or any read of a small file run whose ids are read, passes
        // over the ids, its codes and run never looked up.
        let mut bound = [false; 4];
        for term in named.pattern.as_pattern().bound_roles() {
            bound[term.role().index()] = true;
        }
        if every_row_tested(bound, &pending.passes(), self.quads.subject_sorted())
            && (reach == usize::MAX || self.passes_read_ids()?)
        {
            return Ok(None);
        }
        let Some(codes) = self.named_codes(named) else {
            pending.decline_run();
            return Ok(None);
        };
        let every_row = self.derived(self.quads.unrestricted());
        let keeps = pending.passes();
        match every_row.located_pattern_rows(codes, &keeps, reach).await? {
            PatternRows::Kept(rows) => {
                observe!(PendingKeepsLocated(rows.len()));
                Ok(Some(self.located_view(rows)))
            }
            PatternRows::Passed => Ok(None),
            PatternRows::Declined => {
                pending.decline_run();
                Ok(None)
            }
        }
    }

    /// The count of the rows the keeps of `pending`, every one a subject
    /// range over a base sorted by subject
    /// ([`pending_count`](Self::pending_count)), leave of this by-reference
    /// view, where they cut the located run of `codes`, its pattern's
    /// ([`counted_codes`](Self::counted_codes)), as
    /// [`located_pattern_cut`](Self::located_pattern_cut) cuts it: the cut's
    /// length, no row id of it read and no view of its rows built, the cut
    /// recorded on `pending` for the view and its clones, whose later reads
    /// start from it ([`pattern_kept`](Self::pattern_kept)). `None` for the
    /// caller's read of the rows: a run not of its reference index, or one
    /// that checks a slot at its rows or declines the cut.
    pub(super) async fn pattern_counted(
        &self,
        pending: &PendingKeeps,
        codes: CodePattern,
    ) -> Result<Option<usize>> {
        let every_row = self.derived(self.quads.unrestricted());
        let cuts = pending.passes();
        let Some(cut) = every_row.located_pattern_cut(codes, &cuts).await? else {
            return Ok(None);
        };
        observe!(PendingKeepsCounted(cut.len()));
        Ok(Some(pending.count(cut)))
    }

    /// The codes of this view's named run where a cut of the run may count
    /// its rows ([`pattern_counted`](Self::pattern_counted)): its pattern
    /// pins one predicate or object alone, whose reference index's run
    /// checks nothing at its rows. `None` for any other view, before its run
    /// is located: a run of a second pinned slot, or of a pinned graph,
    /// checks it at its rows, and no cut of it counts.
    pub(super) fn counted_codes(&self) -> Option<CodePattern> {
        let pins = self.named_pins(self.run_named()?)?;
        let [None, predicate, object, None] = pins else {
            return None;
        };
        (predicate.is_some() != object.is_some())
            .then(|| CodePattern::new(None, predicate, object, None))
    }

    /// The codes `named`'s pattern pins ([`named_pins`](Self::named_pins)),
    /// as the code pattern its located run is found by.
    fn named_codes(&self, named: &NamedRun) -> Option<CodePattern> {
        let [subject, predicate, object, graph] = self.named_pins(named)?;
        Some(CodePattern::new(subject, predicate, object, graph))
    }
}
