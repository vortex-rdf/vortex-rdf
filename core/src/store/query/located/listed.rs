//! A set keep on `p` or `o` that a located run neither binds nor sorts,
//! read from its codes' own runs in that slot's own index
//! ([`LocatedRun::listed`]): a copy index whose key leads with the slot
//! (`index:posg` for `p`, `index:ospg` for `o`), each code's run narrowed by
//! binary search to the run's bound slots after it in the copy's order,
//! else the slot's reference index, whose code's run lists, ascending,
//! every quad-table row holding the code there ([`Listing`]). The codes'
//! runs, merged by row id, list the rows the keep admits in row-id order:
//! a reference run's own order, a quad-table run's, and an `index:ospg`
//! run's over a base in global `(s, p, o, g)` order. Cut to a quad-table
//! run's positions, and checked by id against the run's pattern where the
//! index leaves a bound slot unchecked, they are the run's rows the keep
//! admits: a window, count or stream of them cuts the rows the run's test
//! of the keep would, in the same order. Listing costs a search a code and
//! the rows the codes list, against the test's read of the kept slot at
//! every row of the run, or as far as a window's last row, and is taken
//! only where it costs less ([`Question::Listing`]). That estimate takes
//! the rows the codes list for rows of the run, so a window a reference
//! run leaves to test lists the rest of the run once the test has cost as
//! much as the listing ([`LocatedRun::relisted`]): a set the run rarely
//! holds costs a window about twice the cheaper way at most, not a read of
//! every row.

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

use listing::{Listing, pin_bits};

impl VortexRdfStore {
    /// The base rows holding one of `codes` (ascending) in `column` (`p` or
    /// `o`), ascending, read from the codes' runs in the slot's own index
    /// ([`Listing::of`]), over rows whose bound slots are `pins` and within
    /// `span`'s base rows: while their codes and the rows they list cost
    /// less than a pass over the view's `view_rows` rows
    /// ([`Question::ViewListing`]), asked before the first search and after
    /// each. Every row listed lies in the span; those of a pinned slot the
    /// index leaves unchecked may hold another code there, which `exact`
    /// declines. `None` declines: located reads off (`VORTEX_RDF_LOCATE`),
    /// a view not of codes, no index of the slot, a listing that costs more,
    /// or a file chunk that declines a search.
    pub(in crate::store::query) async fn listed_rows(
        &self,
        column: QuadColumn,
        codes: &Buffer<TermCode>,
        pins: &[Option<TermCode>; 4],
        span: Option<Range<u64>>,
        view_rows: usize,
        exact: bool,
    ) -> Result<Option<Vec<u64>>> {
        if !locate_enabled() || !self.is_code_view() {
            return Ok(None);
        }
        let tables = Tables::base(self);
        let span = span.map(|span| (span, 0));
        let sorted = self.quads.subject_sorted();
        let Some(listing) = Listing::of(&tables, column.index(), codes, pins, span, sorted) else {
            return Ok(None);
        };
        if exact && listing.covered() != pin_bits(pins) {
            return Ok(None);
        }
        let weigh = |searched, listed| {
            decide(Question::ViewListing {
                codes: codes.len(),
                searched,
                listed,
                rows: view_rows,
            })
            .is_lookup()
        };
        if !weigh(0, 0) {
            return Ok(None);
        }
        let Some((runs, listed)) = listing.searched_runs(weigh).await? else {
            return Ok(None);
        };
        Ok(Some(listing.listed_ids(&runs, listed).await?))
    }
}

/// Whether `slot` has an index of its own a set on it may be listed from:
/// `p` or `o`.
fn listable(slot: usize) -> bool {
    slot == QuadColumn::P.index() || slot == QuadColumn::O.index()
}

/// A set keep a reference run tests that a window may still list
/// ([`relisted`](LocatedRun::relisted)): passed up for the rows the window
/// was estimated to reach, its listing costs less than the test of every
/// row of the run.
pub(super) struct Relisting {
    /// The set's listing from the kept slot's reference index.
    listing: Listing,
    /// The keep's bit among the run's keeps left to test ([`RunKeep::bit`]).
    pub(super) keep: u32,
    /// The codes' runs in `val`, and the rows they list, once searched.
    searched: Option<(Vec<Range<u64>>, u64)>,
}

impl LocatedRun {
    /// Of `tested`, the `(slot, keep)`s left to test on the run, the place
    /// of the one whose rows the run becomes, `None` for none: the first
    /// set on `p` or `o` the run neither binds nor sorts whose codes and
    /// the rows they list cost less than the run's test for a window
    /// reaching `reach` of its matches (`usize::MAX`: all of them;
    /// [`Question::Listing`]), weighed before any search and again after
    /// each, and list at most a checked run's rows ([`gap_rows`]). A
    /// reference run lists the set on its other reference slot from that
    /// slot's reference index, and leaves the first set a window passes up,
    /// where a read of every row would list it, for the window to list once
    /// its test costs more ([`Relisting`]). A sorted run lists from the
    /// slot's own index ([`Listing::of`]), within its positions where they
    /// are quad-table rows; an `index:ospg` run, whose positions are not,
    /// only while no keep's search has `narrowed` it, and over a base in
    /// global `(s, p, o, g)` order, its own then. The run is then the rows
    /// listed, merged by row id ([`listed_run`]).
    pub(super) async fn listed(
        &mut self,
        store: &VortexRdfStore,
        tested: &[(usize, &Keep)],
        reach: usize,
        narrowed: bool,
    ) -> Result<Option<usize>> {
        match &self.table {
            RunTable::Reference { .. } => self.reference_listed(store, tested, reach).await,
            RunTable::Sorted { table, .. } => {
                let sorted = sorted_slot(*table, &self.codes);
                let candidate = tested.iter().any(|&(slot, keep)| {
                    matches!(keep, Keep::Set(_)) && listable(slot) && sorted != Some(slot)
                });
                if !candidate {
                    return Ok(None);
                }
                // Boxed: its searches and reads would otherwise enlarge every
                // keep's future, a run's with nothing to list too.
                Box::pin(self.sorted_listed(store, tested, reach, narrowed)).await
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
        let RunTable::Reference { rid, quads, table } = &self.table else {
            return Ok(None);
        };
        for (keep, &(slot, set)) in tested.iter().enumerate() {
            let Keep::Set(codes) = set else {
                continue;
            };
            let weigh = |reach, first| {
                move |searched, listed| {
                    decide(Question::Listing {
                        codes: codes.len(),
                        searched,
                        listed,
                        rows,
                        reach,
                        first,
                        gap_rows: gap_rows(),
                    })
                    .is_lookup()
                }
            };
            let now = weigh(reach, first)(0, 0);
            let later =
                reach != usize::MAX && self.relisting.is_none() && weigh(usize::MAX, every)(0, 0);
            if !now && !later {
                continue;
            }
            let Some(relisting) = Relisting::of(store, slot, codes, keep_bit(keep)) else {
                continue;
            };
            let listing = &relisting.listing;
            // Boxed: its searches and reads would otherwise enlarge every
            // keep's future, a sorted run's too.
            if now
                && let Some((runs, listed)) =
                    Box::pin(listing.searched_runs(weigh(reach, first))).await?
            {
                let ids = Box::pin(listing.listed_ids(&runs, listed)).await?;
                let other = other_reference(rid, run, *table);
                let tested = (Vec::new(), Statistics::Settled);
                *self = listed_run(self.codes, quads, other, 0, ids, tested);
                return Ok(Some(keep));
            }
            if later {
                self.relisting = Some(Box::new(relisting));
            }
        }
        Ok(None)
    }

    /// [`listed`](Self::listed) of a sorted run with a set it may list.
    async fn sorted_listed(
        &mut self,
        store: &VortexRdfStore,
        tested: &[(usize, &Keep)],
        reach: usize,
        narrowed: bool,
    ) -> Result<Option<usize>> {
        let RunTable::Sorted { columns, table } = &self.table else {
            return Ok(None);
        };
        let Some(tables) = Tables::of(store) else {
            return Ok(None);
        };
        let sorted = store.quads.subject_sorted();
        let (span, quads) = match table {
            // Every position holds the bound slots leading `(s, p, o, g)`.
            StoreTable::Quads => {
                let leading = self.codes.iter().take_while(|code| code.is_some());
                let bits = leading.count();
                (Some((self.positions(), (1 << bits) - 1)), columns)
            }
            StoreTable::Ospg if !narrowed && sorted => match tables.sorted(0) {
                Some(quads) => (None, quads),
                None => return Ok(None),
            },
            _ => return Ok(None),
        };
        let (quads, table) = (quads.clone(), *table);
        let (rows, first) = (self.len(), self.first_block(reach));
        for (keep, &(slot, set)) in tested.iter().enumerate() {
            let Keep::Set(codes) = set else {
                continue;
            };
            if !listable(slot) || sorted_slot(table, &self.codes) == Some(slot) {
                continue;
            }
            let weigh = |searched, listed| {
                decide(Question::Listing {
                    codes: codes.len(),
                    searched,
                    listed,
                    rows,
                    reach,
                    first,
                    gap_rows: gap_rows(),
                })
                .is_lookup()
            };
            if !weigh(0, 0) {
                continue;
            }
            let Some(listing) =
                Listing::of(&tables, slot, codes, &self.codes, span.clone(), sorted)
            else {
                continue;
            };
            let Some((runs, listed)) = listing.searched_runs(weigh).await? else {
                continue;
            };
            let ids = listing.listed_ids(&runs, listed).await?;
            let tested = (Vec::new(), Statistics::Settled);
            *self = listed_run(self.codes, &quads, None, listing.covered(), ids, tested);
            return Ok(Some(keep));
        }
        Ok(None)
    }

    /// Whether the run, its first `at` positions tested without filling a
    /// window, is now the rest of its rows its set lists ([`Relisting`]),
    /// from its row at `at` on: its codes searched once the test has cost
    /// more rows than their searches, then listed once it has cost more
    /// than the whole listing, each while it costs less than the rest of
    /// the test ([`Question::Relisting`]). The rows before `at` are the
    /// test's, so a window, count or stream of the run goes on where it was,
    /// the rows listed checked by id as [`listed`](Self::listed) checks
    /// them. A search that shows the listing costs more than the rest of the
    /// test, or that a file chunk declines, leaves the run to its test.
    pub(super) async fn relisted(&mut self, at: u64) -> Result<bool> {
        match self.relisting {
            // Boxed: its searches and reads would otherwise enlarge every
            // read's future, a run's with nothing to list too.
            Some(_) => Box::pin(self.relist(at)).await,
            None => Ok(false),
        }
    }

    /// [`relisted`](Self::relisted) of a run with a set to list.
    async fn relist(&mut self, at: u64) -> Result<bool> {
        let (rows, run) = (self.len(), self.positions());
        let every = self.first_block(usize::MAX);
        let (RunTable::Reference { rid, quads, table }, Some(relisting)) =
            (&self.table, &mut self.relisting)
        else {
            return Ok(false);
        };
        let codes = relisting.listing.codes.len();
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
                let weigh = |searched, listed| {
                    decide(Question::Listing {
                        codes,
                        searched,
                        listed,
                        rows: rows - at,
                        reach: usize::MAX,
                        first: every,
                        gap_rows: gap_rows(),
                    })
                    .is_lookup()
                };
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
        *self = listed_run(self.codes, quads, other, 0, ids, (keeps, statistics));
        Ok(true)
    }
}

impl Relisting {
    /// The listing of a set of `codes` on `slot`, the keep of bit `keep`
    /// left to test on a reference run: on the run's other reference slot,
    /// whose index `store` holds. `None` on any other slot.
    fn of(
        store: &VortexRdfStore,
        slot: usize,
        codes: &Buffer<TermCode>,
        keep: u32,
    ) -> Option<Self> {
        // The kept slot's own reference index, the other one: the run's key
        // is bound.
        let listing = Listing::by_reference(&Tables::of(store)?, slot, codes)?;
        Some(Self {
            listing,
            keep,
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

/// A run's rows that a set lists, `ids` (ascending quad-table rows), as a
/// run testing `keeps` with `statistics` ([`RunTable::Listed`]), the quad
/// table's columns (`quads`) reading them: every slot `codes` binds that
/// the listing did not cover (`covered`, its bits) checked by id, the one
/// `other` names against its reference run ([`OtherReference`]), the
/// others in the quad table.
fn listed_run(
    codes: [Option<TermCode>; 4],
    quads: &Columns,
    mut other: Option<(usize, OtherReference)>,
    covered: u32,
    ids: Vec<u64>,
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
    let positions = 0..ids.len() as u64;
    let table = RunTable::Listed {
        ids: Buffer::from(ids),
        quads: quads.clone(),
    };
    let mut listed = LocatedRun::new(codes, positions, table, checks);
    listed.keeps = keeps;
    listed.statistics = statistics;
    listed
}
