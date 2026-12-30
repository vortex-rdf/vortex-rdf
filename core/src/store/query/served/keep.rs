//! A served view's [`keep`](VortexRdfStore::keep): the rows it keeps, found
//! by the cheapest access path the view's sort keys and the keep's column
//! leave ([`ServedKeys`](crate::store::indexes::ServedKeys)), so the rows
//! tested are those that can pass rather than every row the view covers.
//! The kept view stays served, in the index's order, but for a subject set
//! located in the base or a subject range moved to it (3) or a predicate
//! keep listed from its own index (4).
//!
//! 1. A column the view's terms pin holds one code over the view: the keep
//!    keeps the view as it is, or nothing.
//! 2. The column the view's run is sorted by (the first sort key after the
//!    pinned ones: the object of `?p??`, the subject of `?po?` and `??o?`)
//!    is searched: each kept code's rows are a run of the view's run, found
//!    by binary search ([`Served::searched`]), a range's and a set of
//!    consecutive codes' (the range it fills, [`Keep::as_searched`]) one run
//!    found by two. A run a residual term (a graph pinned past a free key)
//!    filters and no read has narrowed yet (its graph check pending in
//!    memory, unlocated on file) is searched whole, and the term is checked
//!    at the rows the searches find alone ([`Served::lookup_rows`]), or over
//!    the run once where that costs less ([`Served::rows_in`]): under a
//!    bound graph the keep costs what it costs on the union, plus checking
//!    the graph of the rows it found.
//! 3. A subject, which `index:posg` sorts behind the object (`?p??`, and
//!    `?p?g`, whose graph is pinned past the object), is located in the base,
//!    which is sorted by subject, for a set kept of the view's whole run
//!    while no keep of 5 waits before it: each kept subject's rows found by
//!    binary search and narrowed to the view's pinned prefix the same way
//!    (`query/keep/subjects.rs`). A column pinned past that prefix is read at
//!    those rows, which hold the subjects' rows in every graph, so a
//!    graph-bound view is located only while those reads cost less than the
//!    pass; a run whose graph check or location is pending stays so, the
//!    location reading none of it. The kept view is a view on the base, read
//!    in base order, since finding those rows in the index would cost a
//!    search a row. On file a search that reaches a chunk whose encoding the
//!    probes decline gives up there. Behind no column pinned past the prefix
//!    how many subjects it located first depends on how far the read reaches:
//!    every row the view covers is then tested once, when called, and the
//!    kept rows read off the base, in base order, as every other read of the
//!    keep reads them. Behind one every read searches every subject and gives
//!    up alike: it passes (5). A narrowed view (a window, partition, keep or
//!    chained match) passes (5), since the rows it covers are a part of the
//!    run the base does not know.
//!    A subject range kept of the view's whole run while no keep of 5 waits
//!    before it moves the view's pattern's located run to the base's rows of
//!    the range, found by two searches of its subjects, where checking the
//!    pattern's terms at those rows costs less than testing the range at the
//!    run's ([`Question::RunToBase`], `query/located/keep.rs`): asked when
//!    the keep is called, of the run's rows its plan located, none of the
//!    view's rows found, the run located then only where it may not answer
//!    unread (`?p?g`'s graph checked row by row past the gap, or no probe
//!    reading `index:posg`), and again by each read, whose located run
//!    decides alike. Where it moves, the range waits as a lookup each read
//!    takes from those rows, a window or capped count only to its last row,
//!    the kept view a view on the base, in base order, and a count of every
//!    row counts the run each read takes, as a probe's count counts it, none
//!    of its rows gathered, the count kept for the view's later counts
//!    ([`served_moved_count`](VortexRdfStore::served_moved_count)); where it
//!    does not, or
//!    the run is too short to move to any rows of the base, the pass answers
//!    it (5), in the index's order, for every read alike. A keep of the
//!    column the run is sorted by (2), kept with the range or after it while
//!    its move waits, searches first instead, and the pass answers the range
//!    (5) over the rows that search leaves, the run not moved: the move is
//!    weighed against the whole run, which the search narrows.
//! 4. A predicate, which `index:ospg` sorts behind the subject (`??o?`, and
//!    `??og`, whose graph is pinned past both), is listed from its own
//!    index for a set or range kept of the view's whole run while no keep
//!    of 5 waits before it, over a base in global `(s, p, o, g)` order: each
//!    kept predicate's run of `index:posg` narrowed to the view's object (a
//!    range's one slice checks it in place), the graph checked in place
//!    there, and the runs' row ids merged
//!    (`query/located/listed.rs`). The listing needs none of the view's
//!    rows, so it is weighed before they are found. The kept view is a view
//!    on the base, read in base order, as 3's is.
//! 5. Any other keep, and a set too large for its lookups to cost less than
//!    the pass ([`Question::ServedSearch`], [`Question::ServedLocate`]), tests
//!    the rows the view covers in the index's order. It waits on the view
//!    (`query/keep/pending.rs`): a window or capped count tests them only
//!    until it has kept the rows it reaches
//!    ([`served_passed`](VortexRdfStore::served_passed)), a run whose graph
//!    check has not run walked a part of its matches at a time and a file run
//!    not yet located found in growing pieces of its bound; any other read
//!    tests every row ([`Served::admitted`]). The pass classes the rows by the
//!    zones of the index rows they lie in, against the index's zone maps
//!    ([`Served::keep_zones`]): it skips a zone holding none of the kept codes
//!    and keeps a zone holding only kept codes untested; a bounded pass
//!    classes none of a first piece of its rows, and a run whose graph check
//!    or location is pending none at all. A subject set kept behind a
//!    waiting keep of the subject waits too (3 would read it in base order);
//!    one kept behind a waiting keep of a later column is planned again with
//!    it, as `keep_many` plans the two, and located first
//!    (`query/keep/pending.rs`). In memory a column no probe of the component
//!    reads is kept when called, as an unserved view's keep is.
//!
//! A probe's window or capped count whose last keep a search of a range of
//! the index (2) or a location behind no column pinned past the base's
//! prefix (3) answers, no keep a pass answers before it, stops it once it
//! has found the rows the read reaches: they are the kept rows' first. A
//! run whose rows are pending (2) is searched for every code whatever the
//! read reaches, its runs holding other rows than the view's. A view's set
//! of at least 128 codes (`WAITING_LOOKUP_MIN_CODES`) kept of its whole run
//! with no keep waiting before it, searched (2) in a column a pass reads
//! behind no column pinned past a free one (but for consecutive codes,
//! searched as the range they fill), or located (3) behind no column pinned
//! past the base's prefix, waits for the view's read the same way
//! ([`served_lookup_waits`](VortexRdfStore::served_lookup_waits),
//! `query/keep/pending.rs`): its window or capped count stops the lookup
//! there, any other read looks up every code, and a later keep runs it
//! first, as it ran when called. A located set's view reads off the base,
//! in base order, before the read runs it as after.
//!
//! The keep planner (`query/planner`) weighs each lookup against the pass.

use std::borrow::Cow;
use std::sync::Arc;

use super::{LookupRows, Served};
use crate::CodePattern;
use crate::debug;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::{KeyRole, ServedSpan};
use crate::store::query::keep::{Keep, KeepTest, Located, pinned_past_prefix};
use crate::store::query::located::{PatternRows, RunMove};
use crate::store::query::planner::{Question, decide, moves_to_some_base};
use crate::store::schema::QuadColumn;

/// The fewest codes of a set whose lookup waits for the view's read
/// ([`served_lookup_waits`](VortexRdfStore::served_lookup_waits)). Waiting
/// costs about half of one code's search (a view and its run, made and
/// dropped), which a read that looks up every code pays on top of the
/// lookups: at this many codes about 0.4% of them on BSBM-10K's served
/// `?p??` views, a subject located costing about what a code searched
/// does, while a window or capped count that stops early saves every
/// lookup past its reach. A smaller set is looked up when called.
const WAITING_LOOKUP_MIN_CODES: usize = 128;

/// [`WAITING_LOOKUP_MIN_CODES`], or what a test forced on this thread.
fn waiting_lookup_min_codes() -> usize {
    #[cfg(test)]
    if let Some(codes) = crate::store::test_hooks::forced_waiting_lookup_min() {
        return codes;
    }
    WAITING_LOOKUP_MIN_CODES
}

impl VortexRdfStore {
    /// [`keep`](Self::keep) of a served view, run when called: its rows
    /// whose `column` code the keep admits, by the first access path that
    /// answers (see the module docs): a lookup
    /// ([`served_keep_without_pass`](Self::served_keep_without_pass)), else
    /// a pass testing every row the view covers. Each keeps the view
    /// served, its rows in the index's order on the plan, row ids unsorted,
    /// but the location and the listing, which keep them as a view on the
    /// base, in base order. None kept is the empty view. `None` for a view
    /// no plan serves, or an in-memory one whose column no probe of its
    /// component reads: an in-memory pass reads the column through it.
    pub(in crate::store::query) async fn served_keep(
        &self,
        column: QuadColumn,
        keep: &Keep,
    ) -> Result<Option<Self>> {
        let Some(served) = Served::of(&self.quads) else {
            return Ok(None);
        };
        if let Some((kept, _)) = self
            .served_keep_without_pass(column, keep, true, usize::MAX)
            .await?
        {
            return Ok(Some(kept));
        }
        self.served_pass(&served, column, keep).await
    }

    /// The rows of this served view whose `column` code the keep admits, by
    /// a pass testing every row the view covers, in the index's order: the
    /// view narrowed to them, served, or the empty view. `None` for an
    /// in-memory view whose column no probe of its component reads.
    async fn served_pass(
        &self,
        served: &Served<'_>,
        column: QuadColumn,
        keep: &Keep,
    ) -> Result<Option<Self>> {
        let span = served.span().await?;
        if span.len() == 0 {
            return Ok(Some(self.empty_view()));
        }
        let test = keep.test(span.len());
        let zones = served.keep_zones(&[(column, keep)], span.len()).await?;
        let Some(kept) = served.admitted(column, zones.as_ref(), test).await? else {
            return Ok(None);
        };
        observe!(ServedKeepPass(span.len()));
        self.served_kept(served, ServedSpan::Kept(Arc::new(kept)))
            .map(Some)
    }

    /// The keep of a served view a lookup answers, run when called (see the
    /// module docs): the pinned code, a search of the view's run, or, with
    /// `locate`, a keep on `p` or `o` behind the run's key listed from that
    /// slot's own index ([`view_listing`](Self::view_listing)), a location
    /// of the kept subjects in the base, or the move of a subject range's
    /// rows to it ([`served_moved_rows`](Self::served_moved_rows)), each
    /// kept as a view on the base.
    /// Whether a lookup may answer is weighed first against the most rows the
    /// view may hold, so a keep only the pass answers finds none of its rows:
    /// an unlocated run stays unlocated, and a pending graph check pending.
    /// A lookup that answers leaves them so too: it searches or locates
    /// against the run, checking the rows it found alone
    /// ([`Served::lookup_rows`]).
    /// `locate` is false behind a keep that waits, of this keep's column or
    /// an earlier one (one of a later column is planned again with this
    /// keep, as `keep_many` plans them): run as called, that keep's pass
    /// narrows the view first, and a narrowed view's subject set or keep on
    /// `p` or `o` is passed, its rows in the index's order. A search of a
    /// range of the index, and a location behind no column pinned past the
    /// base's prefix, find the kept rows in order: they stop once they hold
    /// `reach` (`usize::MAX`: every row), the kept view then holding the
    /// first rows of the whole keep. The kept view comes with whether it
    /// holds every kept row whatever `reach`: a pinned code's, a listing's,
    /// an empty view's, and the pass's that answers where a location gives
    /// up. `None` where only a pass answers, and for a view no plan serves.
    pub(in crate::store::query) async fn served_keep_without_pass(
        &self,
        column: QuadColumn,
        keep: &Keep,
        locate: bool,
        reach: usize,
    ) -> Result<Option<(Self, bool)>> {
        let Some(served) = Served::of(&self.quads) else {
            return Ok(None);
        };
        let keys = served.keys();
        let sorted = match keys.role(column) {
            KeyRole::Pinned(code) => {
                observe!(ServedKeepPinned);
                let kept = if keep.admits(code) {
                    self.clone()
                } else {
                    self.empty_view()
                };
                return Ok(Some((kept, true)));
            }
            KeyRole::Sorted => true,
            KeyRole::Behind => false,
        };
        // A set or range on `p` or `o` behind the run's key, listed from
        // that slot's own index before the view's span is found: the listing
        // needs none of the view's rows, which a pass it leaves the keep to
        // reads in its turn.
        if matches!(column, QuadColumn::P | QuadColumn::O)
            && !sorted
            && locate
            && !served.is_narrowed()
            && self.quads.subject_sorted()
        {
            let pins = keys.pins();
            // Weighed against the most rows the view may hold, as a lookup is
            // ([`Served::may_look_up`]).
            let at_most = served.rows_at_most();
            let Some(listing) = self.view_listing(column, keep, &pins, None, at_most, true) else {
                return Ok(None);
            };
            // Boxed: its searches and reads would otherwise enlarge every
            // served keep's future.
            return Ok(Box::pin(listing.rows())
                .await?
                .map(|rows| (self.located_view(rows), true)));
        }
        if !served.may_look_up(column, keep, locate) {
            return Ok(None);
        }
        // A subject range behind the key: the view's pattern's run moved to
        // the base's rows of it, none of the view's rows found.
        if !sorted && let (QuadColumn::S, Keep::Range(..)) = (column, keep) {
            let moved = Box::pin(self.served_moved_rows(&served, keep, reach)).await?;
            return Ok(moved.map(|rows| {
                observe!(ServedRangeMoved(rows.len()));
                (self.located_view(rows), false)
            }));
        }
        // The rows the lookup searches or locates against: a run whose graph
        // check or location is pending stays so, the lookup checking only
        // the rows it finds where that costs less than checking the run.
        let rows = served.lookup_rows().await?;
        if rows.len() == 0 {
            return Ok(Some((self.empty_view(), true)));
        }
        if sorted {
            if let Some(kept) = served.searched(column, keep, &rows, reach).await? {
                observe!(ServedKeepSearched(kept.len()));
                return self
                    .served_kept(&served, kept)
                    .map(|kept| Some((kept, false)));
            }
        } else if let (QuadColumn::S, Keep::Set(codes)) = (column, keep)
            && decide(Question::ServedLocate {
                subjects: codes.len(),
                rows: rows.len(),
            })
            .is_lookup()
        {
            let pins = keys.pins();
            let located = self
                .quads
                .backend
                .located_subjects(&pins, codes.as_slice(), rows.len(), reach)
                .await?;
            match located {
                Located::Rows(found) => return Ok(Some((self.located_view(found), false))),
                // How many subjects it located depends on the reach; the
                // pass's rows, read off the base, keep base order for all.
                Located::GaveUp => {
                    if let Some(passed) = self.served_pass(&served, column, keep).await? {
                        let kept = passed.served_on_base().await?;
                        return Ok(Some((kept, true)));
                    }
                }
                Located::Declined => {}
            }
        }
        Ok(None)
    }

    /// Whether this served view's keep of `column` to `keep` is a lookup
    /// that finds the kept rows in order, the first first, so a read of the
    /// kept view's first rows may stop it there (see the module docs): a set
    /// of at least [`WAITING_LOOKUP_MIN_CODES`] codes kept of the view's
    /// whole run where a lookup may answer it ([`Served::may_look_up`]),
    /// searched in the column the run is sorted by, which a pass reads
    /// ([`Served::passes`]), behind no key pinned past a free one (but for
    /// one of consecutive codes, searched as the range it fills,
    /// [`Keep::as_searched`]), or located in a base it can search (sorted by
    /// subject, its columns with probes) behind no column pinned past the
    /// base's prefix ([`pinned_past_prefix`]). A search's rows stay served,
    /// in the index's order, and a location's are read off the base, in base
    /// order ([`served_lookup_locates`](Self::served_lookup_locates)),
    /// whether it answers or the pass does, so only the view's count waits
    /// on its read. False for a view no plan serves.
    pub(in crate::store::query) fn served_lookup_waits(
        &self,
        column: QuadColumn,
        keep: &Keep,
    ) -> bool {
        if !matches!(keep, Keep::Set(codes) if codes.len() >= waiting_lookup_min_codes()) {
            return false;
        }
        let Some(served) = Served::of(&self.quads) else {
            return false;
        };
        // A set of consecutive codes in the column the run is sorted by is
        // searched as the range it fills: two searches, which no read stops.
        if !matches!(&*served.looked_up(column, keep), Keep::Set(_)) {
            return false;
        }
        let keys = served.keys();
        let pins = keys.pins();
        let role = keys.role(column);
        let in_order = match role {
            KeyRole::Sorted => {
                served.passes(column) && keys.free().iter().all(|&key| keys.pinned(key).is_none())
            }
            KeyRole::Behind => pinned_past_prefix(&pins).next().is_none(),
            KeyRole::Pinned(_) => false,
        };
        // The base is asked last, after the planner, which declines most
        // larger sets: it reads the base's stamp and probes.
        in_order
            && !served.is_narrowed()
            && served.may_look_up(column, keep, true)
            && (role != KeyRole::Behind || self.quads.backend.may_locate_subjects(&pins))
    }

    /// Whether a lookup of this served view's `column` locates subjects in
    /// the base, whose kept view is a view on the base, read in base order,
    /// rather than searching the view's run: the column its run sorts
    /// behind another key ([`KeyRole::Behind`]). False for a view no plan
    /// serves.
    pub(in crate::store) fn served_lookup_locates(&self, column: QuadColumn) -> bool {
        Served::of(&self.quads).is_some_and(|served| served.keys().role(column) == KeyRole::Behind)
    }

    /// Whether this served view's `keep` of `column` asks whether its run
    /// moves to the base's rows of the range, and what the keep tells of it
    /// unread ([`run_move_now`](Self::run_move_now)): asked of a subject
    /// range kept of its whole run, behind the run's key, of the run's rows
    /// its plan located, the run not located again and none of its rows
    /// read. `None` for a view no plan serves, another keep, or a narrowed
    /// view. Told before any future is boxed, so a keep whose run stays
    /// unread (a base in memory) allocates none, nor one that asks nothing:
    /// a set fails it at the keep's kind. Where a file's location declined
    /// the keep asks the located run ([`RunMove::Unlocated`]).
    pub(in crate::store::query) fn served_range_move(
        &self,
        column: QuadColumn,
        keep: &Keep,
    ) -> Option<RunMove> {
        if !matches!(keep, Keep::Range(..)) {
            return None;
        }
        let served = Served::of(&self.quads)?;
        if served.keys().role(column) != KeyRole::Behind || !served.may_look_up(column, keep, true)
        {
            return None;
        }
        let Some(rows) = served.run_rows() else {
            return Some(RunMove::Unlocated);
        };
        Some(self.run_move_now(served_pattern(&served), keep, rows as u64))
    }

    /// Whether this served view's subject range `keep` is a lookup (see the
    /// module docs), its move as the keep told it
    /// ([`served_range_move`](Self::served_range_move)): its pattern's run
    /// moves to the base's rows of the range, the rows found admitted or a
    /// file's subject column searched for them first
    /// ([`run_moves_to_base`](Self::run_moves_to_base)), as each read's
    /// located run moves it ([`served_moved_rows`](Self::served_moved_rows)),
    /// so a read takes them in base order where the move answers and the
    /// pass tests the view's rows in the index's order where it does not,
    /// each read alike. Where a file's location declined, or that located
    /// run may not be the plan's run, nor answer unread, the keep asks it
    /// as each read does.
    pub(in crate::store::query) async fn served_range_moves(
        &self,
        told: RunMove,
        keep: &Keep,
    ) -> Result<bool> {
        let Some(served) = Served::of(&self.quads) else {
            return Ok(false);
        };
        if let Some(moves) = self
            .run_moves_to_base(served_pattern(&served), told)
            .await?
        {
            return Ok(moves);
        }
        // Boxed: the run's location would otherwise enlarge the future of
        // every move told above.
        let moved = Box::pin(self.served_moved_rows(&served, keep, 0)).await?;
        Ok(moved.is_some())
    }

    /// Whether this served view's subject range `keep` of `column`, kept of
    /// its whole run, waits behind a keep of `later` the run searches
    /// ([`served_searches`](Self::served_searches)) rather than ask whether
    /// its run moves ([`served_range_moves`](Self::served_range_moves)):
    /// the move is weighed against the whole run, which the search narrows
    /// first, so the range is passed over the rows the search leaves, as a
    /// view no move answers passes it. False for a view no plan serves, one
    /// keeps wait on, another keep, or no later keep the run searches.
    pub(in crate::store::query) fn served_range_defers(
        &self,
        column: QuadColumn,
        keep: &Keep,
        later: &[(QuadColumn, Keep)],
    ) -> bool {
        column == QuadColumn::S
            && matches!(keep, Keep::Range(..))
            && !self.has_pending_keeps()
            && self.served_lookup_locates(column)
            && later
                .iter()
                .any(|(column, keep)| self.served_searches(*column, keep))
    }

    /// Whether this served view's run answers the keep of `column` to `keep`
    /// by searching the column it is sorted by
    /// ([`KeyRole::Sorted`]): a range, or a set whose searches cost less than
    /// testing the view's rows ([`Question::ServedSearch`]). False for a view
    /// no plan serves.
    pub(in crate::store::query) fn served_searches(&self, column: QuadColumn, keep: &Keep) -> bool {
        Served::of(&self.quads).is_some_and(|served| {
            served.keys().role(column) == KeyRole::Sorted && served.may_look_up(column, keep, false)
        })
    }

    /// The base rows, ascending, of the first `reach` rows of this served
    /// view, which covers its pattern's every match, that the subject range
    /// `keep` admits, read from the pattern's located run moved to the
    /// quad table's rows of the range, its bound slots checked there
    /// ([`located_pattern_rows`](Self::located_pattern_rows)), where that
    /// costs less than testing the range at the run's rows
    /// ([`Question::RunToBase`]): decided by the store and the range alone,
    /// so every read decides alike. `None` where the run stays.
    async fn served_moved_rows(
        &self,
        served: &Served<'_>,
        keep: &Keep,
        reach: usize,
    ) -> Result<Option<Vec<u64>>> {
        let pattern = served_pattern(served);
        let every_row = self.derived(self.quads.unrestricted());
        let keeps = [(QuadColumn::S, keep)];
        Ok(
            match every_row
                .located_pattern_rows(pattern, &keeps, reach)
                .await?
            {
                PatternRows::Kept(rows) => Some(rows),
                PatternRows::Passed | PatternRows::Declined => None,
            },
        )
    }

    /// The number of rows the subject range `keep` leaves of this served
    /// view, which covers its pattern's every match, where each read of the
    /// range takes its pattern's located run moved to the quad table's rows
    /// of it ([`served_moved_rows`](Self::served_moved_rows)): that run, or
    /// a reference run cut to those rows, counted as a probe's count counts
    /// it ([`located_pattern_count`](Self::located_pattern_count)), none of
    /// its rows gathered into a view. `None` where a read would not take it:
    /// a view no plan serves, a range no lookup answers
    /// ([`Served::may_look_up`]), or a run that stays or declines, for the
    /// caller's count of the read.
    pub(in crate::store::query) async fn served_moved_count(
        &self,
        keep: &Keep,
    ) -> Result<Option<usize>> {
        let Some(served) = Served::of(&self.quads) else {
            return Ok(None);
        };
        // As a read takes the move (`served_keep_without_pass`).
        if served.keys().role(QuadColumn::S) != KeyRole::Behind
            || !served.may_look_up(QuadColumn::S, keep, true)
        {
            return Ok(None);
        }
        let pattern = served_pattern(&served);
        let every_row = self.derived(self.quads.unrestricted());
        let keeps = [(QuadColumn::S, keep)];
        let counted = every_row.located_pattern_count(pattern, &keeps).await?;
        Ok(counted.map(|rows| rows as usize))
    }

    /// The first `reach` rows the keeps of `passes` leave of this served
    /// view, by one pass over its rows in the index's order that stops once
    /// `reach` are kept ([`Served::admitted_reaching`]): the view narrowed
    /// to them, served. Each keep is compiled once for the most rows the
    /// view may hold. `None` for a view no plan serves, or an in-memory one
    /// with a column no probe of its component reads.
    pub(in crate::store::query) async fn served_passed(
        &self,
        passes: &[(QuadColumn, &Keep)],
        reach: usize,
    ) -> Result<Option<Self>> {
        let Some(served) = Served::of(&self.quads) else {
            return Ok(None);
        };
        let t = debug::timer();
        let rows = served.rows_at_most();
        let tests: Vec<KeepTest> = passes.iter().map(|(_, keep)| keep.test(rows)).collect();
        let Some((kept, tested)) = served.admitted_reaching(passes, tests, reach).await? else {
            return Ok(None);
        };
        debug::step!(
            t,
            "[keep] {:?} passed in the index's order until {} of {tested} rows were kept",
            passes.iter().map(|(column, _)| column).collect::<Vec<_>>(),
            kept.len()
        );
        observe!(ServedKeepReached {
            tested,
            kept: kept.len()
        });
        self.served_kept(&served, ServedSpan::Kept(Arc::new(kept)))
            .map(Some)
    }
}

impl Served<'_> {
    /// The keep as a lookup of `column` takes it: on the column the run is
    /// sorted by, a set of consecutive codes as the range it fills, searched
    /// at its two ends ([`Keep::as_searched`]); elsewhere the keep itself, a
    /// subject set behind that column located subject by subject.
    fn looked_up<'k>(&self, column: QuadColumn, keep: &'k Keep) -> Cow<'k, Keep> {
        match self.keys().role(column) {
            KeyRole::Sorted => keep.as_searched(),
            KeyRole::Pinned(_) | KeyRole::Behind => Cow::Borrowed(keep),
        }
    }

    /// Whether a lookup may answer the keep of `column` to `keep`, weighed
    /// against the most rows the view may hold before its rows are found: a
    /// lookup too costly over them is too costly over the rows it holds. The
    /// pinned code answers a column the view's terms pin; a search, the
    /// column the run is sorted by, a range (a set of consecutive codes among
    /// them, [`looked_up`](Self::looked_up)) or a set, or several ranges at
    /// two codes a range, whose searches cost less than the pass
    /// ([`Question::ServedSearch`]); and, with `locate` (no keep a pass
    /// answers waits before it), a location in the base, a subject set behind
    /// it kept of the view's whole run ([`Question::ServedLocate`]), or the
    /// move of the view's pattern's run to the base's rows of a subject range
    /// behind it, which the move weighs ([`Question::RunToBase`]). Several
    /// ranges behind that column are left to the pass: a location takes a
    /// set's subjects, and a move one range.
    fn may_look_up(&self, column: QuadColumn, keep: &Keep, locate: bool) -> bool {
        let at_most = self.rows_at_most();
        match (self.keys().role(column), &*self.looked_up(column, keep)) {
            (KeyRole::Pinned(_), _) => true,
            (KeyRole::Sorted, keep) => keep.searched_codes().is_none_or(|codes| {
                decide(Question::ServedSearch {
                    codes,
                    rows: at_most,
                    pending: self.pending_run().is_some(),
                })
                .is_lookup()
            }),
            (KeyRole::Behind, Keep::Set(codes)) => {
                column == QuadColumn::S
                    && locate
                    && !self.is_narrowed()
                    && decide(Question::ServedLocate {
                        subjects: codes.len(),
                        rows: at_most,
                    })
                    .is_lookup()
            }
            // A subject range behind it, kept of the view's whole run, by its
            // run moved to the quad table's rows of it, over a base sorted by
            // subject, the run long enough to move to some of them
            // ([`served_moved_rows`](VortexRdfStore::served_moved_rows)).
            (KeyRole::Behind, Keep::Range(..)) => {
                column == QuadColumn::S
                    && locate
                    && !self.is_narrowed()
                    && moves_to_some_base(at_most as u64)
                    && self.quads.subject_sorted()
            }
            (KeyRole::Behind, Keep::Ranges(_)) => false,
        }
    }

    /// The view's rows whose `column` code the keep admits, `column` being
    /// the one its run is sorted by ([`KeyRole::Sorted`]): the runs of the
    /// rows the lookup searches (`rows`, [`Served::lookup_rows`]) that hold
    /// the kept codes, found by binary search through the index's probes
    /// ([`SortedColumn::runs`](crate::store::query::keep::SortedColumn::runs)),
    /// then the view's rows inside them ([`Served::rows_in`]): cut from the
    /// rows the view covers, no row id read, or, over a run whose graph check
    /// or location is pending, checked at those runs alone where that costs
    /// less than checking the run. Over a range of the index the runs are the
    /// view's rows, so a set's searches stop once they hold `reach`; runs,
    /// kept rows or a pending run may hold only part of theirs, so every code
    /// is searched. A set of consecutive codes is searched, and priced, as
    /// the range it fills ([`Keep::as_searched`]), and several ranges as two
    /// codes a range ([`Keep::searched_codes`]). `None` declines to the pass:
    /// a set, or ranges, whose searches would not cost less than testing the
    /// view's rows ([`Question::ServedSearch`]), or a column without probes.
    async fn searched(
        &self,
        column: QuadColumn,
        keep: &Keep,
        rows: &LookupRows,
        reach: usize,
    ) -> Result<Option<ServedSpan>> {
        let keep = keep.as_searched();
        if let Some(codes) = keep.searched_codes()
            && !decide(Question::ServedSearch {
                codes,
                rows: rows.len(),
                pending: matches!(rows, LookupRows::Pending(_)),
            })
            .is_lookup()
        {
            return Ok(None);
        }
        let Some(index) = self.index_column(column) else {
            return Ok(None);
        };
        let reach = match rows {
            LookupRows::Found(ServedSpan::Range(_)) => reach,
            _ => usize::MAX,
        };
        let Some(runs) = index.runs(rows.extent(), &keep, reach).await? else {
            return Ok(None);
        };
        Ok(Some(self.rows_in(rows, &runs).await?))
    }
}

/// The pattern a served view's run answers: its pins, which describe its
/// every match.
fn served_pattern(served: &Served<'_>) -> CodePattern {
    let [subject, predicate, object, graph] = served.keys().pins();
    CodePattern::new(subject, predicate, object, graph)
}
