//! Pattern matching: composing a pattern's restrictions into derived views
//! over the base. This module takes a pattern to the backend that matches
//! it, chains a match on a view that still holds a pattern's pending matches
//! into one match of both, and decides what a view's ids may leave pending
//! ([`IdsNeed`]); `memory` matches an in-memory base and `file` a file's. A
//! pattern chained on a narrowed served view filters its rows in its index's
//! order (`query::served`).

#[cfg(feature = "file-io")]
mod file;
mod memory;

use std::sync::Arc;

use oxrdf::{GraphName, NamedNode, NamedOrBlankNode, Quad, Term};

use crate::debug;
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::ResolvedRowIds;
use crate::store::layouts::{OwnedQuadPattern, PatternCodes, Prepared, QuadPattern, TermRef};
use crate::store::predicate_counts::{HeldPredicate, PredicateCounts};
use crate::store::query::served::Served;
use crate::store::schema::QuadColumn;
use crate::store::view::selection::{NamedRun, RowSelection, ViewSelection};
use crate::store::{Backend, VortexRdfStore};
use crate::zone_stats::zone_map::eq_on_bounds;

/// What the caller of a match does with the view: read its rows, or only
/// count or window it. Either way an index run that is the view's sole
/// restriction leaves its row ids pending, behind its serve plan or, with
/// none, for the first read that needs them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IdsNeed {
    /// The view may be read row by row, and chained on (the public
    /// `match_pattern`): its pending run names its pattern where the run is
    /// wide, so a match chained on it is one match of both patterns, and a
    /// run its graph check narrowed has its served rows found at once.
    Rows,
    /// The view is only counted (`size`, `size_capped`), windowed or kept,
    /// and needs at most its first `reach` rows (`usize::MAX`: all of them):
    /// a count of a pending run reads no id, and a window reads only the
    /// rows it takes.
    CountOrWindow { reach: usize },
    /// The view is kept, then counted or windowed (a probe's keeps): as
    /// `CountOrWindow` of every row, its pending run naming its pattern where
    /// the run is wide, as `Rows`' does, so that a subject set kept on it is
    /// located in the base ([`located_keep`](VortexRdfStore::located_keep))
    /// whatever the read takes of what it keeps, and a run its graph check
    /// narrowed served as `Rows`' is, so that a lookup of its keeps checks
    /// only the rows it finds where that costs less than checking the run.
    Kept,
}

impl IdsNeed {
    /// Whether the view is only counted, windowed or kept.
    pub(crate) fn counts_or_windows(self) -> bool {
        matches!(self, IdsNeed::CountOrWindow { .. } | IdsNeed::Kept)
    }

    /// Whether the view is only windowed or its count capped: it reaches
    /// only its first rows, in base order.
    fn windows(self) -> bool {
        matches!(self, IdsNeed::CountOrWindow { reach } if reach < usize::MAX)
    }
}

impl VortexRdfStore {
    // ── pattern matching ──────────────────────────────────────────────────────

    /// A view of this store narrowed to the quads matching the pattern
    /// (`None` = free), with no quad decoded: the restrictions compose with
    /// this view's own (a prefix binary search over the sorted base, an
    /// index's row ids, on file also a pushed-down filter or a pruned row
    /// range, then a column-wise scan of whatever remains). The view shares
    /// the base, so matches chain.
    pub async fn match_pattern(
        &self,
        subject: Option<&NamedOrBlankNode>,
        predicate: Option<&NamedNode>,
        object: Option<&Term>,
        graph: Option<&GraphName>,
    ) -> Result<Self> {
        if self.has_pending_keeps() {
            let resolved = self.resolved().await?;
            return Box::pin(resolved.match_pattern(subject, predicate, object, graph)).await;
        }
        self.match_pattern_for(subject, predicate, object, graph, IdsNeed::Rows)
            .await
    }

    /// [`match_pattern`](Self::match_pattern) for a caller whose use of the
    /// view `need` describes; with [`IdsNeed::CountOrWindow`] or
    /// [`IdsNeed::Kept`] the view must only be counted, windowed or kept.
    pub(crate) async fn match_pattern_for(
        &self,
        subject: Option<&NamedOrBlankNode>,
        predicate: Option<&NamedNode>,
        object: Option<&Term>,
        graph: Option<&GraphName>,
        need: IdsNeed,
    ) -> Result<Self> {
        let pattern = QuadPattern::new(subject, predicate, object, graph);
        self.match_slots(pattern, need).await
    }

    /// [`match_pattern_for`](Self::match_pattern_for) of a pattern whose
    /// bound positions may be codes as well as terms (a probe's); a code
    /// needs the term dictionary, which the caller has checked.
    pub(crate) async fn match_slots(
        &self,
        pattern: QuadPattern<'_>,
        need: IdsNeed,
    ) -> Result<Self> {
        self.match_base(pattern, need).await
    }

    /// Match the pattern against the base, composing its restrictions into a
    /// derived view. `need` is the caller's use of the view, which decides
    /// whether a resolution's ids may stay deferred.
    async fn match_base(&self, pattern: QuadPattern<'_>, need: IdsNeed) -> Result<Self> {
        // A view whose base still holds the pending matches of one pattern
        // over every row is matched as one match of both patterns, which
        // never computes those ids.
        if let ViewSelection::Pending {
            matches: Some(first),
            ..
        } = &self.quads.selection
            && let Some(both) = first.pattern.and(pattern)
        {
            return self.match_both(both, need).await;
        }
        let t = debug::timer();

        let Prepared::Codes(mut codes) = self.layout.prepare_pattern(pattern).await? else {
            debug::step!(t, "[match_pattern] Layout proved the pattern unmatchable");
            return Ok(self.empty_view());
        };
        debug::step!(t, "[match_pattern] Prepared pattern codes");
        let predicate_counts = self.bound_predicate_counts(pattern, &codes)?;
        // A narrowed served view (a window, keep or partition of a served
        // match) keeps its rows the pattern matches, in its index's order.
        // Boxed, so every other match's future stays its own size.
        if let Some(served) = Served::of(&self.quads).filter(Served::is_narrowed) {
            let chained = Box::pin(self.served_chain(served, pattern, &mut codes)).await?;
            return Ok(chained.holding_predicate(predicate_counts, false));
        }

        // A graph every base quad is in constrains nothing. Kept, it is a
        // residual term of every index whose key does not start with the
        // bound roles and the graph: checked inside a serving index's run or
        // left to the residual in memory, scanned under a filter on file, and
        // either way the view loses the index's serve plan.
        let mut base_pattern = pattern;
        if let Some(graph) = pattern.graph
            && let Some((min, max)) = self.quads.backend.column_bounds(QuadColumn::G)
            && let Some(code) = codes.probe_code(TermRef::Graph(graph))?
            && eq_on_bounds(min, max, code) == Some(true)
        {
            observe!(GraphImplied);
            base_pattern.graph = None;
            debug::step!(t, "[match_pattern] Graph of every base quad dropped");
        }
        let every_row = self.quads.is_unrefined();
        let mut matched = match &self.quads.backend {
            Backend::InMemory(memory) => {
                self.match_base_in_memory(memory, base_pattern, &mut codes, need, t)?
            }
            #[cfg(feature = "file-io")]
            Backend::File(base) => {
                self.match_base_file(base, base_pattern, &mut codes, t)
                    .await?
            }
        };
        // Matched over every base row, pending ids are (with the filter the
        // match left beside them) exactly the pattern's matches. A view built
        // for its rows, which a caller may chain on, or for a probe's keeps,
        // which may locate its subjects in the base, names the pattern where
        // its run is wide enough that computing the ids costs more than
        // keeping the pattern, beside the codes the match resolved for it:
        // a graph the match dropped included, as every row holds it.
        if every_row
            && matches!(need, IdsNeed::Rows | IdsNeed::Kept)
            && let ViewSelection::Pending { ids, matches } = &mut matched.quads.selection
            && ids.len_if_known().is_none_or(|rows| rows >= CHAIN_MIN_ROWS)
        {
            let mut resolved = [None; 4];
            for term in pattern.bound_roles() {
                resolved[term.role().index()] = codes.probe_code(term)?;
            }
            *matches = Some(Arc::new(NamedRun {
                pattern: OwnedQuadPattern::of(pattern),
                codes: resolved,
            }));
        }
        let counted = every_row && matched.counted_by_predicate(base_pattern);
        Ok(matched.holding_predicate(predicate_counts, counted))
    }

    /// The counts of the predicate `pattern` binds, which every row its
    /// match keeps holds; `None` when it binds none, or the store has no
    /// counts of it.
    fn bound_predicate_counts(
        &self,
        pattern: QuadPattern<'_>,
        codes: &PatternCodes,
    ) -> Result<Option<PredicateCounts>> {
        let (Some(stats), Some(predicate)) = (&self.predicate_stats, pattern.predicate) else {
            return Ok(None);
        };
        Ok(codes
            .probe_code(TermRef::Predicate(predicate))?
            .and_then(|code| stats.get(code)))
    }

    /// This view, its rows holding the predicate `counts` counts, which count
    /// them if `counted`; the view as it is when `counts` are unknown.
    fn holding_predicate(mut self, counts: Option<PredicateCounts>, counted: bool) -> Self {
        if let Some(counts) = counts {
            self.predicate_counts = Some(HeldPredicate { counts, counted });
        }
        self
    }

    /// The base of a chained match whose view still holds the pending
    /// matches of a pattern over every base row, `both` binding that
    /// pattern's roles and the chained one's: one match of `both` over every
    /// base row, which the pending ids never enter. A view built for its rows
    /// gets the ids in base order with no serve plan, as a chained match
    /// always leaves them; one only counted or windowed keeps what the match
    /// left.
    async fn match_both(&self, both: QuadPattern<'_>, need: IdsNeed) -> Result<Self> {
        observe!(ChainMerged);
        let t = debug::timer();
        let every_row = self.derived(self.quads.unrestricted());
        let matched = Box::pin(every_row.match_base(both, need)).await?;
        if need.counts_or_windows() {
            debug::step!(
                t,
                "[match_pattern] Chained match answered as one match of both patterns"
            );
            return Ok(matched);
        }
        let ids = matched.quads.materialized_selection().await?;
        debug::step!(
            t,
            "[match_pattern] Chained match answered as one match of both patterns (ids in base order)"
        );
        Ok(matched.derived(matched.quads.with_selection(ViewSelection::Exact(ids))))
    }

    // ── pattern matching helpers ─────────────────────────────────────────────

    /// Whether the store holds a quad equal to `quad`: one fully-bound
    /// `match_pattern`, through whatever fast path applies, read only as far
    /// as its first row ([`exists`](Self::exists)).
    pub async fn contains(&self, quad: &Quad) -> Result<bool> {
        let matched = self
            .match_pattern(
                Some(&quad.subject),
                Some(&quad.predicate),
                Some(&quad.object),
                Some(&quad.graph_name),
            )
            .await?;
        matched.exists().await
    }
}

/// `existing` narrowed by an index resolution's row ids: a lazy resolution
/// the caller may leave unread (`defer`) becomes the view's pending
/// selection, its ids computed by the first consumer that needs them; any
/// other lazy one's ids, like an eager resolution's, are intersected into
/// `existing`, which they can only narrow. Synchronous, as the in-memory
/// match is: an in-memory run's ids are computed here, while the file match
/// reads a file run's (they take I/O) before folding, so they are found
/// computed.
fn fold_row_ids(
    existing: RowSelection,
    row_ids: ResolvedRowIds,
    defer: bool,
) -> Result<ViewSelection> {
    Ok(match row_ids {
        ResolvedRowIds::Lazy(lazy) if defer => ViewSelection::pending(lazy),
        ResolvedRowIds::Lazy(lazy) => {
            ViewSelection::Exact(existing.intersect_ids(lazy.materialized()?))
        }
        #[cfg(feature = "file-io")]
        ResolvedRowIds::Eager(ids) => ViewSelection::Exact(existing.intersect_ids(ids)),
    })
}

/// The narrowest pending run whose match, built for its rows, names its
/// pattern, so that a match chained on its view is one match of both
/// patterns ([`VortexRdfStore::match_both`]): copying the pattern's terms
/// costs about what computing a thousand of the run's ids does (a few
/// allocations, some 2,000 instructions), and a run of unknown width (a file
/// run the resolver did not locate) would cost a scan of the index child.
const CHAIN_MIN_ROWS: usize = 1_024;

/// Selection size below which a view the subject search already narrowed
/// skips index routing and filters its remaining rows column-wise (see
/// `match_base`): a lookup costs the rows matching the component it resolves,
/// not the rows the view still holds. An unrefined view never skips.
const INDEX_ROUTING_MIN_ROWS: usize = 4_096;
