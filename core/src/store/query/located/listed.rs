//! A set keep on the other reference slot of a reference run, read from its
//! codes' own runs ([`LocatedRun::listed`]): `o` kept on a predicate's run in
//! `index:ref-p`, or `p` on an object's in `index:ref-o`. A code's run in
//! the kept slot's own reference index lists, ascending, the quad-table rows
//! holding the code there, whatever their other slots, so the set's runs,
//! merged by row id, list every row the keep admits, in row-id order, the
//! order of the run's own rows. Checked by id against the run's pattern,
//! its key against the run's own rows, they are the run's rows the keep
//! admits: a window, count or stream of them cuts the rows the run's test
//! of the keep would, in the same order. Listing costs a search a code and
//! the rows the codes list, against the test's read of the kept slot at
//! every row of the run, or as far as a window's last row, and is taken
//! only where it costs less ([`Question::Listing`]). That estimate takes
//! the rows the codes list for rows of the run, so a window it leaves to
//! test lists the rest of the run once the test has cost as much as the
//! listing ([`LocatedRun::relisted`]): a set the run rarely holds costs a
//! window about twice the cheaper way at most, not a read of every row.

use std::ops::Range;

use vortex_buffer::Buffer;

use super::column::{Column, Columns};
use super::keep::{RunKeep, keep_bit};
use super::plan::{REFERENCES, Tables};
use super::run::{Check, CheckKind, LocatedRun, OtherReference, RunTable};
use super::statistics::{Statistics, gap_rows};
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::StoreTable;
use crate::store::query::keep::Keep;
use crate::store::query::planner::{Question, decide};
use crate::store::schema::TermCode;

/// A set keep a reference run tests that a window may still list
/// ([`relisted`](LocatedRun::relisted)): passed up for the rows the window
/// was estimated to reach, its listing costs less than the test of every
/// row of the run.
pub(super) struct Relisting {
    /// The kept slot's reference index, `[val, rid]`.
    index: [Column; 2],
    /// The kept slot, named only by the searches' events, which tests alone
    /// record.
    #[cfg_attr(not(test), allow(dead_code))]
    slot: usize,
    codes: Buffer<TermCode>,
    /// The keep's bit among the run's keeps left to test ([`RunKeep::bit`]).
    pub(super) keep: u32,
    /// The codes' runs in `val`, and the rows they list, once searched.
    searched: Option<(Vec<Range<u64>>, u64)>,
}

impl LocatedRun {
    /// Of `tested`, the `(slot, keep)`s left to test on the run, the place
    /// of the one whose rows the run becomes, `None` for none: the first
    /// set, on the other reference slot of a reference run, whose codes and
    /// the rows they list cost less than the run's test for a window
    /// reaching `reach` of its matches (`usize::MAX`: all of them;
    /// [`Question::Listing`]), weighed before any search and again after
    /// each, and list at most a checked run's rows ([`gap_rows`]). The run
    /// is then the rows listed, merged by row id ([`listed_run`]). The first
    /// set a window passes up, where a read of every row would list it, is
    /// left for the window to list once its test costs more ([`Relisting`]).
    pub(super) async fn listed(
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
            let now = decide(Question::Listing {
                codes: codes.len(),
                searched: 0,
                listed: 0,
                rows,
                reach,
                first,
                gap_rows: gap_rows(),
            })
            .is_lookup();
            let later = reach != usize::MAX
                && self.relisting.is_none()
                && decide(Question::Listing {
                    codes: codes.len(),
                    searched: 0,
                    listed: 0,
                    rows,
                    reach: usize::MAX,
                    first: every,
                    gap_rows: gap_rows(),
                })
                .is_lookup();
            if !now && !later {
                continue;
            }
            let Some(listing) = Relisting::of(store, slot, codes, keep_bit(keep)) else {
                continue;
            };
            // Boxed: its searches and reads would otherwise enlarge every
            // keep's future, a sorted run's too.
            if now
                && let Some((runs, listed)) =
                    Box::pin(searched_runs(&listing, rows, reach, first)).await?
            {
                let ids = Box::pin(listed_ids(&listing.index[1], &runs, listed)).await?;
                let reference = (rid, quads, *table);
                let tested = (Vec::new(), Statistics::Settled);
                *self = listed_run(self.codes, reference, run, ids, tested);
                return Ok(Some(keep));
            }
            if later {
                self.relisting = Some(Box::new(listing));
            }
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
        let (RunTable::Reference { rid, quads, table }, Some(listing)) =
            (&self.table, &mut self.relisting)
        else {
            return Ok(false);
        };
        let codes = listing.codes.len();
        let searched = match listing.searched.take() {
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
            None => match searched_runs(listing, rows - at, usize::MAX, every).await? {
                Some(searched) => searched,
                None => {
                    self.relisting = None;
                    return Ok(false);
                }
            },
        };
        let (runs, listed) = listing.searched.insert(searched);
        let relist = Question::Relisting {
            codes,
            listed: Some(*listed),
            tested: at,
            rows,
        };
        if !decide(relist).is_lookup() {
            return Ok(false);
        }
        let mut ids = listed_ids(&listing.index[1], runs, *listed).await?;
        // The test read the run's rows before the one at `at`, whose id the
        // rows listed are cut at.
        let from = run.start + at;
        let first = rid.read(from..from + 1).await?[0];
        ids.drain(..ids.partition_point(|&id| id < first));
        let mut keeps = std::mem::take(&mut self.keeps);
        keeps.retain(|keep| keep.bit != listing.keep);
        let statistics = std::mem::replace(&mut self.statistics, Statistics::Settled).listed();
        let reference = (rid, quads, *table);
        *self = listed_run(
            self.codes,
            reference,
            from..run.end,
            ids,
            (keeps, statistics),
        );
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
        let kept = REFERENCES.iter().position(|&(_, key)| key == slot)?;
        let index = Tables::of(store)?.reference(kept)?.clone();
        Some(Self {
            index,
            slot,
            codes: codes.clone(),
            keep,
            searched: None,
        })
    }
}

/// The runs `listing`'s codes (ascending) hold in its index's `val`, each
/// searched once, and the rows they list between them, for a run of `rows`
/// rows whose test reads `first` rows at least and a window reaching
/// `reach` of its matches: weighed after each search ([`Question::Listing`]),
/// so a long run ends the listing at its own search. `None` where the
/// listing costs more than the run's test, lists more rows than a checked
/// run reads ([`gap_rows`]), or a file chunk declines a search.
async fn searched_runs(
    listing: &Relisting,
    rows: u64,
    reach: usize,
    first: u64,
) -> Result<Option<(Vec<Range<u64>>, u64)>> {
    let (codes, [val, _]) = (&listing.codes, &listing.index);
    let mut runs = Vec::with_capacity(codes.len());
    let mut listed = 0;
    // A set built as `Keep::Set` directly may repeat a code: searched once.
    let distinct = codes.chunk_by(|a, b| a == b).map(|same| same[0]);
    for (searched, code) in (1..).zip(distinct) {
        observe!(ReferenceSearched { slot: listing.slot });
        let Some(run) = val.bounds(code).await? else {
            return Ok(None);
        };
        listed += run.end - run.start;
        let list = Question::Listing {
            codes: codes.len(),
            searched,
            listed,
            rows,
            reach,
            first,
            gap_rows: gap_rows(),
        };
        if !decide(list).is_lookup() {
            return Ok(None);
        }
        if !run.is_empty() {
            runs.push(run);
        }
    }
    Ok(Some((runs, listed)))
}

/// The quad-table rows that `runs` of a reference index's `rid`, `listed`
/// between them, list, merged by row id.
async fn listed_ids(rid: &Column, runs: &[Range<u64>], listed: u64) -> Result<Vec<u64>> {
    observe!(LocatedKeepListed(listed));
    let mut ids = Vec::with_capacity(listed as usize);
    for run in runs {
        ids.extend(rid.read(run.clone()).await?.iter());
    }
    // Each code's rows ascend, and no row holds two of the codes: merged,
    // they come in row-id order, each once. Sorted in place, which takes
    // runs already in order (a tree's) in one pass and many short runs
    // faster than a stable sort merges them; a heap's k-way merge was
    // slower on every shape measured, and a stable sort faster only on a
    // few long runs, at a scratch buffer as long as the rows.
    ids.sort_unstable();
    debug_assert!(ids.is_sorted_by(|a, b| a < b), "a row listed twice");
    Ok(ids)
}

/// A reference run's rows that a set lists, `ids` (ascending quad-table
/// rows), as a run testing `keeps` with `statistics`
/// ([`RunTable::Listed`]): every slot `codes` binds checked by id, the
/// reference table's key against the run's own rows at `run`, its
/// positions from the first the listing stands for ([`OtherReference`]),
/// the others in the quad table.
fn listed_run(
    codes: [Option<TermCode>; 4],
    (rid, quads, table): (&Column, &Columns, StoreTable),
    run: Range<u64>,
    ids: Vec<u64>,
    (keeps, statistics): (Vec<RunKeep>, Statistics),
) -> LocatedRun {
    let key = REFERENCES
        .iter()
        .find(|&&(own, _)| own == table)
        .map(|&(_, key)| key);
    let checks = codes
        .iter()
        .enumerate()
        .filter_map(|(slot, &code)| {
            let other = (key == Some(slot)).then(|| OtherReference {
                rid: rid.clone(),
                run: run.clone(),
            });
            let kind = CheckKind::ById { other };
            Some(Check {
                slot,
                code: code?,
                kind,
            })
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
