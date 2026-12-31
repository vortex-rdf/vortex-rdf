//! A set or range keep on `p` or `o` that a located run neither binds nor
//! sorts, read from its codes' own runs in that slot's own index
//! ([`LocatedRun::listed`]): a copy index whose key leads with the slot
//! (`index:posg` for `p`, `index:ospg` for `o`), each code's run narrowed by
//! binary search to the run's bound slots after it in the copy's order, else
//! the slot's reference index, whose code's run lists, ascending, every
//! quad-table row holding the code there. A range lists by its codes where
//! the bound slots after it, or the run's positions, narrow each code's run
//! and their searches cost less, else as the one slice of the index its
//! bounds' two searches find, its rows checked for the bound slots, and cut
//! to the run's positions, as they are read ([`Listing`]); several ranges
//! list a slice each. The codes' runs, merged by row id, list the rows the
//! keep admits in row-id order: a reference run's own order, a quad-table
//! run's, and an `index:ospg` run's over a base in global `(s, p, o, g)`
//! order. Cut to a quad-table run's positions, and checked by id against the
//! run's pattern where the index leaves a bound slot unchecked, they are the
//! run's rows the keep admits: a window or stream of them cuts the rows the
//! run's test of the keep would, in the same order, and a count counts them.
//! Where the codes' runs come out of row-id order the listing leaves them so
//! ([`Listing::listed_rows`]), unread in the index where it checks none of
//! their rows in place, and a count takes them unmerged where nothing is left
//! to check, or walks them a run at a time where they are long enough that a
//! block each costs less than their merge ([`LocatedRun::counts_unmerged`]).
//! Listing costs a search a code, or a slice's two, and the rows the codes
//! list, against the test's read of the kept slot at every row of the run, or
//! as far as a window's last row, and is taken only where it costs less
//! ([`Question::Listing`]). That estimate takes the rows the codes list for
//! rows of the run, so a window a reference run leaves to test lists the rest
//! of the run once the test has cost as much as the listing
//! ([`LocatedRun::relisted`]): a keep the run rarely holds costs a window
//! about twice the cheaper way at most, not a read of every row.

use std::ops::Range;

use vortex_buffer::Buffer;

use super::column::{Column, Columns};
use super::keep::{RunKeep, keep_bit};
use super::locate_enabled;
use super::plan::{REFERENCES, Tables, sorted_slot};
use super::run::{Check, CheckKind, LocatedRun, OtherReference, RunTable};
use super::statistics::{Statistics, gap_rows};
use crate::error::Result;
use crate::store::VortexRdfStore;
use crate::store::indexes::StoreTable;
use crate::store::query::keep::Keep;
use crate::store::query::planner::{Question, decide};
use crate::store::schema::{QuadColumn, TermCode};

mod listing;

pub(super) use listing::ListedRows;
use listing::{Listing, Searched, pin_bits};

/// A view's set or range keep whose listing the planner takes before a
/// search ([`view_listing`](VortexRdfStore::view_listing)), its rows read
/// by [`rows`](Self::rows).
pub(in crate::store::query) struct ViewListing {
    /// The keep's listing from the kept slot's own index.
    listing: Listing,
    /// The rows of the view whose pass the listing is weighed against.
    view_rows: usize,
    /// Whether that pass is a served view's.
    served: bool,
}

impl VortexRdfStore {
    /// The listing of the base rows holding one of `codes` (ascending) in
    /// `column` (`p` or `o`) from the codes' runs in the slot's own index
    /// ([`Listing::of`]), over rows whose bound slots are `pins` and within
    /// `span`'s base rows, where its codes cost less than a pass over the
    /// view's `view_rows` rows ([`Question::ViewListing`]): asked here,
    /// unboxed, so a keep the planner passes up costs no listing's future,
    /// and again after each search ([`ViewListing::rows`]). Every row listed
    /// lies in the span; those of a pinned slot the index leaves unchecked
    /// may hold another code there, which a `served` view declines, its
    /// rows the listed ones, weighed against a served pass; any other
    /// view's are intersected with its rows, against an unserved pass.
    /// `None` declines: located reads off (`VORTEX_RDF_LOCATE`), a view not
    /// of codes, no index of the slot, or a listing that costs more.
    pub(in crate::store::query) fn view_listing(
        &self,
        column: QuadColumn,
        keep: &Keep,
        pins: &[Option<TermCode>; 4],
        span: Option<Range<u64>>,
        view_rows: usize,
        served: bool,
    ) -> Option<ViewListing> {
        if !locate_enabled() || !self.is_code_view() {
            return None;
        }
        let tables = Tables::base(self);
        let span = span.map(|span| (span, 0));
        let sorted = self.quads.subject_sorted();
        let pays = |codes| weigh_view_listing(codes, view_rows, served)(0, 0);
        let listing = Listing::of(&tables, column.index(), keep, pins, span, sorted, pays)?;
        if served && listing.covered() != pin_bits(pins) {
            return None;
        }
        if !weigh_view_listing(listing.searches(), view_rows, served)(0, 0) {
            return None;
        }
        Some(ViewListing {
            listing,
            view_rows,
            served,
        })
    }
}

impl ViewListing {
    /// The base rows the listing lists, ascending: its codes searched while
    /// their runs cost less than the view's pass, asked after each search
    /// ([`Question::ViewListing`]). `None` declines: a listing that costs
    /// more once searched, or a file chunk that declines a search.
    pub(in crate::store::query) async fn rows(self) -> Result<Option<Vec<u64>>> {
        let weigh = weigh_view_listing(self.listing.searches(), self.view_rows, self.served);
        let Some((runs, listed)) = self.listing.searched_runs(weigh).await? else {
            return Ok(None);
        };
        Ok(Some(self.listing.listed_ids(&runs, listed).await?))
    }
}

/// [`Question::ViewListing`] of a keep listed by `codes` searches for a view
/// of `rows` rows, `served` or not: asked with the searches made so far and
/// the rows their runs list.
fn weigh_view_listing(codes: usize, rows: usize, served: bool) -> impl Fn(usize, u64) -> bool {
    move |searched, listed| {
        decide(Question::ViewListing {
            codes,
            searched,
            listed,
            rows,
            served,
        })
        .is_lookup()
    }
}

/// Whether `slot` has an index of its own a set or range on it may be
/// listed from: `p` or `o`.
fn listable(slot: usize) -> bool {
    slot == QuadColumn::P.index() || slot == QuadColumn::O.index()
}

/// A set or range keep a reference run tests that a window may still list
/// ([`relisted`](LocatedRun::relisted)): passed up for the rows the window
/// was estimated to reach, its listing, weighed with the rows it lists
/// where the window searched it, costs less than the test of every row of
/// the run.
pub(super) struct Relisting {
    /// The keep's listing from the kept slot's reference index.
    listing: Listing,
    /// The keep's bit among the run's keeps left to test ([`RunKeep::bit`]).
    pub(super) keep: u32,
    /// The codes' runs in `val`, and the rows they list, once searched: by
    /// the window that passed up a slice it found, else by the relisting.
    searched: Option<(Vec<Range<u64>>, u64)>,
}

/// A sorted run's set or range whose listing the planner takes before a
/// search ([`sorted_listing`](LocatedRun::sorted_listing)).
struct SortedListing<'a> {
    /// The keep's place among the keeps left to test.
    keep: usize,
    /// Its listing from the kept slot's own index.
    listing: Listing,
    /// The quad table's columns, which the rows listed read, where the
    /// run's are a copy's (`index:ospg`); `None` for the run's own.
    quads: Option<&'a Columns>,
}

/// [`Question::Listing`] of a keep listed by `codes` searches (a set's or
/// a range's codes, or two a slice) on a run of `rows` rows for a window
/// reaching `reach` of its matches, whose test reads `first` rows at least:
/// asked with the searches made so far and the rows their runs list.
fn weigh_listing(codes: usize, rows: u64, reach: usize, first: u64) -> impl Fn(usize, u64) -> bool {
    move |searched, listed| {
        decide(Question::Listing {
            codes,
            searched,
            listed,
            rows,
            reach,
            first,
            gap_rows: gap_rows(),
        })
        .is_lookup()
    }
}

impl LocatedRun {
    /// Of `tested`, the `(slot, keep)`s left to test on the run, the place of
    /// the one whose rows the run becomes, `None` for none: the first set or
    /// range on `p` or `o` the run neither binds nor sorts whose searches and
    /// the rows they list cost less than the run's test for a window reaching
    /// `reach` of its matches (`usize::MAX`: all of them;
    /// [`Question::Listing`]), weighed before any search and again after
    /// each, and list at most a checked run's rows ([`gap_rows`]). A
    /// reference run lists the keep on its other reference slot from that
    /// slot's reference index, a range as the slice its bounds' two searches
    /// find, several ranges as a slice each, and leaves the first keep a
    /// window passes up for the window to list once its test costs more
    /// ([`Relisting`]), where a read of every row would list it: weighed
    /// before a search, and with the rows listed where the window searched
    /// it. A sorted run lists from the slot's own index ([`Listing::of`]), a
    /// range by its codes or as its slice and several ranges as a slice each,
    /// within its positions where they are quad-table rows; an `index:ospg`
    /// run, whose positions are not, only while no keep's search has
    /// `narrowed` it, and over a base in global `(s, p, o, g)` order, its own
    /// then. The run is then the rows listed ([`listed_run`]): merged by row
    /// id, or the codes' runs as they come, or a range's slice holding them,
    /// unread, for a count to take unmerged, where [`Listing::listed_rows`]
    /// leaves them so.
    pub(super) async fn listed(
        &mut self,
        store: &VortexRdfStore,
        tested: &[(usize, &Keep)],
        reach: usize,
        narrowed: bool,
    ) -> Result<Option<usize>> {
        match &self.table {
            RunTable::Reference { .. } => self.reference_listed(store, tested, reach).await,
            RunTable::Sorted { .. } => {
                let Some(found) = self.sorted_listing(store, tested, reach, narrowed, 0) else {
                    return Ok(None);
                };
                // Boxed: its searches and reads would otherwise enlarge every
                // keep's future, a run's whose listing is passed up too.
                Box::pin(self.sorted_listed(store, tested, reach, narrowed, found)).await
            }
            RunTable::Listed { .. } => Ok(None),
        }
    }

    /// [`listed`](Self::listed) of a reference run.
    async fn reference_listed(
        &mut self,
        store: &VortexRdfStore,
        tested: &[(usize, &Keep)],
        reach: usize,
    ) -> Result<Option<usize>> {
        let (rows, run) = (self.len(), self.positions());
        // The rows the window's test reads at least, and a read of every
        // row's.
        let (first, every) = (self.first_block(reach), self.first_block(usize::MAX));
        let RunTable::Reference {
            rid,
            quads,
            table,
            span,
        } = &self.table
        else {
            return Ok(None);
        };
        for (keep, &(slot, kept)) in tested.iter().enumerate() {
            if !listable(slot) {
                continue;
            }
            // The searches the run's listing makes: a range past two codes
            // listed as its slice, as is a set of as many consecutive codes
            // on a run no subject range cut.
            let codes = Listing::reference_searches(kept, span.is_some());
            let weigh = |reach, first| weigh_listing(codes, rows, reach, first);
            let now = weigh(reach, first)(0, 0);
            let mut later =
                reach != usize::MAX && self.relisting.is_none() && weigh(usize::MAX, every)(0, 0);
            if !now && !later {
                continue;
            }
            let Some(mut relisting) =
                Relisting::of(store, slot, kept, span.clone(), keep_bit(keep))
            else {
                continue;
            };
            let listing = &relisting.listing;
            if now {
                // The codes searched and the rows they list as the window
                // passes the listing up, which a read of every row is then
                // weighed with.
                let mut seen = (0, 0);
                let weigh_now = weigh(reach, first);
                // Boxed: its searches and reads would otherwise enlarge every
                // keep's future, a sorted run's too.
                let searched = Box::pin(listing.searched_or_found(|searched, listed| {
                    seen = (searched, listed);
                    weigh_now(searched, listed)
                }))
                .await?;
                match searched {
                    Searched::Taken(runs, listed) => {
                        let listed_rows = Box::pin(listing.listed_rows(runs, listed)).await?;
                        let other = other_reference(rid, run, *table);
                        let tested = (Vec::new(), Statistics::Settled);
                        *self = listed_run(self.codes, quads, other, 0, listed_rows, tested);
                        return Ok(Some(keep));
                    }
                    // A slice passed up once found, which a later read of the
                    // run lists, if it does, without searching it again.
                    Searched::Found(runs, listed) => relisting.searched = Some((runs, listed)),
                    Searched::Ended => {}
                }
                later = later && weigh(usize::MAX, every)(seen.0, seen.1);
            }
            if later {
                self.relisting = Some(Box::new(relisting));
            }
        }
        Ok(None)
    }

    /// Of `tested` from its `from`th on, the first set or range a sorted run
    /// may list whose listing the planner takes before a search, with that
    /// listing ([`listed`](Self::listed)): asked here, unboxed, so a run
    /// whose keeps it passes up costs no listing's future, and before the
    /// listing's tables are found, at the fewest searches any listing of the
    /// keep makes ([`Listing::least_searches`]). `None` for none, or a run
    /// whose positions a keep may not list within: an `index:ospg` run a
    /// keep's search has `narrowed`, or over a base in no global order, or a
    /// run of any other copy.
    fn sorted_listing<'s>(
        &self,
        store: &'s VortexRdfStore,
        tested: &[(usize, &Keep)],
        reach: usize,
        narrowed: bool,
        from: usize,
    ) -> Option<SortedListing<'s>> {
        let RunTable::Sorted { table, .. } = &self.table else {
            return None;
        };
        let sorted_slot = sorted_slot(*table, &self.codes);
        let keeps = tested.iter().enumerate().skip(from);
        let mut keeps = keeps
            .filter(|&(_, &(slot, _))| listable(slot) && sorted_slot != Some(slot))
            .map(|(keep, &(slot, kept))| (keep, slot, kept))
            .peekable();
        keeps.peek()?;
        // A quad-table run's base is in global order (`located_run`); an
        // `index:ospg` run's positions are not quad-table rows, and its order
        // is theirs only over a base in global order.
        match table {
            StoreTable::Quads => {}
            StoreTable::Ospg if !narrowed && store.quads.subject_sorted() => {}
            _ => return None,
        }
        let (rows, first) = (self.len(), self.first_block(reach));
        for (keep, slot, kept) in keeps {
            if !weigh_listing(Listing::least_searches(kept), rows, reach, first)(0, 0) {
                continue;
            }
            // A located run's base has its tables (`located_run`).
            let tables = Tables::of(store)?;
            let (span, quads) = match table {
                // Every position holds the bound slots leading `(s, p, o, g)`.
                StoreTable::Quads => {
                    let leading = self.codes.iter().take_while(|code| code.is_some());
                    let bits = leading.count();
                    (Some((self.positions(), (1 << bits) - 1)), None)
                }
                _ => (None, Some(tables.sorted(0)?)),
            };
            let sorted = store.quads.subject_sorted();
            let pins = &self.codes;
            let pays = |codes| weigh_listing(codes, rows, reach, first)(0, 0);
            if let Some(listing) = Listing::of(&tables, slot, kept, pins, span, sorted, pays) {
                return Some(SortedListing {
                    keep,
                    listing,
                    quads,
                });
            }
        }
        None
    }

    /// [`listed`](Self::listed) of a sorted run from the keep `found` names
    /// ([`sorted_listing`](Self::sorted_listing)) on: its codes, or its
    /// slice's bounds, searched while the planner takes the listing, else
    /// the next keep's.
    async fn sorted_listed(
        &mut self,
        store: &VortexRdfStore,
        tested: &[(usize, &Keep)],
        reach: usize,
        narrowed: bool,
        mut found: SortedListing<'_>,
    ) -> Result<Option<usize>> {
        let (rows, first) = (self.len(), self.first_block(reach));
        loop {
            let SortedListing {
                keep,
                ref listing,
                quads,
            } = found;
            let weigh = weigh_listing(listing.searches(), rows, reach, first);
            if let Some((runs, listed)) = listing.searched_runs(weigh).await? {
                let listed_rows = listing.listed_rows(runs, listed).await?;
                let quads = match (quads, &self.table) {
                    (Some(quads), _) | (None, RunTable::Sorted { columns: quads, .. }) => quads,
                    _ => return Ok(None),
                };
                let tested = (Vec::new(), Statistics::Settled);
                let covered = listing.covered();
                *self = listed_run(self.codes, quads, None, covered, listed_rows, tested);
                return Ok(Some(keep));
            }
            match self.sorted_listing(store, tested, reach, narrowed, keep + 1) {
                Some(next) => found = next,
                None => return Ok(None),
            }
        }
    }

    /// Whether the run, its first `at` positions tested without filling a
    /// window, is now the rest of its rows its keep lists ([`Relisting`]),
    /// from its row at `at` on: its codes, or its slice's bounds unless the
    /// window found them, searched once the test has cost more rows than
    /// their searches, then listed once it has cost more than the whole
    /// listing, each while it costs less than the rest of the test
    /// ([`Question::Relisting`]). The rows before `at` are the test's, so a
    /// window, count or stream of the run goes on where it was, the rows
    /// listed checked by id as [`listed`](Self::listed) checks them. A search
    /// that shows the listing costs more than the rest of the test, or that a
    /// file chunk declines, leaves the run to its test.
    pub(super) async fn relisted(&mut self, at: u64) -> Result<bool> {
        match self.relisting {
            // Boxed: its searches and reads would otherwise enlarge every
            // read's future, a run's with nothing to list too.
            Some(_) => Box::pin(self.relist(at)).await,
            None => Ok(false),
        }
    }

    /// [`relisted`](Self::relisted) of a run with a set or range to list.
    async fn relist(&mut self, at: u64) -> Result<bool> {
        let (rows, run) = (self.len(), self.positions());
        let every = self.first_block(usize::MAX);
        let (
            RunTable::Reference {
                rid, quads, table, ..
            },
            Some(relisting),
        ) = (&self.table, &mut self.relisting)
        else {
            return Ok(false);
        };
        let codes = relisting.listing.searches();
        let searched = match relisting.searched.take() {
            Some(searched) => searched,
            None if !decide(Question::Relisting {
                codes,
                listed: None,
                tested: at,
                rows,
            })
            .is_lookup() =>
            {
                return Ok(false);
            }
            None => {
                let weigh = weigh_listing(codes, rows - at, usize::MAX, every);
                match relisting.listing.searched_runs(weigh).await? {
                    Some(searched) => searched,
                    None => {
                        self.relisting = None;
                        return Ok(false);
                    }
                }
            }
        };
        let (runs, listed) = relisting.searched.insert(searched);
        let relist = Question::Relisting {
            codes,
            listed: Some(*listed),
            tested: at,
            rows,
        };
        if !decide(relist).is_lookup() {
            return Ok(false);
        }
        let mut ids = relisting.listing.listed_ids(runs, *listed).await?;
        // The test read the run's rows before the one at `at`, whose id the
        // rows listed are cut at.
        let from = run.start + at;
        let first = rid.read(from..from + 1).await?[0];
        ids.drain(..ids.partition_point(|&id| id < first));
        let mut keeps = std::mem::take(&mut self.keeps);
        keeps.retain(|keep| keep.bit != relisting.keep);
        let statistics = std::mem::replace(&mut self.statistics, Statistics::Settled).listed();
        let other = other_reference(rid, from..run.end, *table);
        let rows = ListedRows::Read {
            ids: Buffer::from(ids),
            ends: None,
        };
        *self = listed_run(self.codes, quads, other, 0, rows, (keeps, statistics));
        Ok(true)
    }
}

impl Relisting {
    /// The listing of `keep`, a set or a range on `slot`, the keep of bit
    /// `bit` left to test on a reference run: on the run's other reference
    /// slot, whose index `store` holds, within the quad-table rows a subject
    /// range cut the run to, its `span`. `None` on any other slot.
    fn of(
        store: &VortexRdfStore,
        slot: usize,
        keep: &Keep,
        span: Option<Range<u64>>,
        bit: u32,
    ) -> Option<Self> {
        // The kept slot's own reference index, the other one: the run's key
        // is bound.
        let listing = Listing::by_reference(&Tables::of(store)?, slot, keep, span)?;
        Some(Self {
            listing,
            keep: bit,
            searched: None,
        })
    }
}

/// The key of reference table `table` with its run at `run` of `rid`, which
/// a listed run checks its key's code against ([`OtherReference`]).
fn other_reference(
    rid: &Column,
    run: Range<u64>,
    table: StoreTable,
) -> Option<(usize, OtherReference)> {
    let (_, key) = REFERENCES.iter().find(|&&(own, _)| own == table)?;
    let rid = rid.clone();
    Some((*key, OtherReference { rid, run }))
}

/// A run's rows that a keep lists, `rows` (quad-table rows, ascending or
/// in its codes' ascending runs: [`ListedRows`]), as a run testing `keeps`
/// with `statistics` ([`RunTable::Listed`]), the quad table's columns
/// (`quads`) reading them: every slot `codes` binds that the listing did
/// not cover (`covered`, its bits) checked by id, the one `other` names
/// against its reference run ([`OtherReference`]), the others in the quad
/// table.
fn listed_run(
    codes: [Option<TermCode>; 4],
    quads: &Columns,
    mut other: Option<(usize, OtherReference)>,
    covered: u32,
    rows: ListedRows,
    (keeps, statistics): (Vec<RunKeep>, Statistics),
) -> LocatedRun {
    let checks = codes
        .iter()
        .enumerate()
        .filter(|&(slot, _)| covered & (1 << slot) == 0)
        .filter_map(|(slot, &code)| {
            let code = code?;
            let other = other.take_if(|(key, _)| *key == slot).map(|(_, run)| run);
            let kind = CheckKind::ById { other };
            Some(Check { slot, code, kind })
        })
        .collect();
    let positions = 0..rows.len();
    let table = RunTable::Listed {
        rows,
        quads: quads.clone(),
    };
    let mut listed = LocatedRun::new(codes, positions, table, checks);
    listed.keeps = keeps;
    listed.statistics = statistics;
    listed
}
