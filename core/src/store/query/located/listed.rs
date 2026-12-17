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
//! only where it costs less ([`listing_pays`]).

use vortex_buffer::Buffer;

use super::column::Column;
use super::plan::{REFERENCES, Tables};
use super::run::{Check, CheckKind, FIRST_GAP_BLOCK, LocatedRun, OtherReference, RunTable};
use super::statistics::gap_rows;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::query::keep::Keep;
use crate::store::query::keep::cost::listing_costs_less;
use crate::store::schema::TermCode;

impl LocatedRun {
    /// Whether `keep` on `slot`, a free slot, is applied whole by listing
    /// the rows its codes' runs list in `slot`'s reference index: a set, on
    /// a reference run of the other index, whose codes and the rows they
    /// list cost less than the run's test for a window reaching `reach` of
    /// its matches (`usize::MAX`: all of them; [`listing_pays`]), weighed
    /// before any search and again after each, and list at most a checked
    /// run's rows ([`gap_rows`]). The run is then the rows listed, merged by
    /// row id ([`RunTable::Listed`]), every slot its pattern binds checked
    /// by id: the run's key against its own rows ([`OtherReference`]), the
    /// others in the quad table. `false` leaves the run as it was: another
    /// keep or run, a listing costing more, or a search a file chunk
    /// declines.
    pub(super) async fn listed(
        &mut self,
        store: &VortexRdfStore,
        slot: usize,
        keep: &Keep,
        reach: usize,
    ) -> Result<bool> {
        let (Keep::Set(codes), RunTable::Reference { rid, quads, table }) = (keep, &self.table)
        else {
            return Ok(false);
        };
        // The kept slot's own reference index, the other one: the run's key
        // is bound.
        let Some(kept) = REFERENCES.iter().position(|&(_, key)| key == slot) else {
            return Ok(false);
        };
        let rows = self.len();
        if !listing_pays(codes.len(), 0, rows, reach) {
            return Ok(false);
        }
        let Some(index) = Tables::of(store).and_then(|tables| tables.reference(kept)) else {
            return Ok(false);
        };
        // Boxed: its searches and reads would otherwise enlarge every keep's
        // future, a sorted run's too.
        let Some(ids) = Box::pin(listed_rows(index, slot, codes, rows, reach)).await? else {
            return Ok(false);
        };
        let key = REFERENCES
            .iter()
            .find(|&&(own, _)| own == *table)
            .map(|&(_, key)| key);
        let run = self.positions();
        let checks = self
            .codes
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
        *self = LocatedRun::new(self.codes, positions, table, checks);
        Ok(true)
    }
}

/// Searches after which a listing takes the codes not yet searched to list
/// as many rows each as those searched did ([`listed_rows`]): before, a
/// long run among the first codes would end a listing the others make
/// cheap; after, a set of runs too long to list ends at that search rather
/// than near its last, where the rows listed alone would show it.
const PROJECTED_SEARCHES: u64 = 16;

/// The quad-table rows `codes` (ascending) list at `slot` in its reference
/// index `[val, rid]`, merged by row id, for a run of `rows` rows and a
/// window reaching `reach` of its matches: each code's run in `val`,
/// weighed after each search with the rows listed so far, and from the
/// [`PROJECTED_SEARCHES`]th on with those the codes not yet searched would
/// list at the same rate, so a long run ends the listing at its own search;
/// then their `rid`s read and merged. `None` where the listing costs more
/// than the run's test ([`listing_pays`]), lists more rows than a checked
/// run reads ([`gap_rows`]), or a file chunk declines a search.
async fn listed_rows(
    [val, rid]: &[Column; 2],
    // Named only by the searches' events, which tests alone record.
    #[cfg_attr(not(test), allow(unused_variables))] slot: usize,
    codes: &[TermCode],
    rows: u64,
    reach: usize,
) -> Result<Option<Vec<u64>>> {
    let mut runs = Vec::with_capacity(codes.len());
    let mut listed = 0;
    // A set built as `Keep::Set` directly may repeat a code: searched once.
    let distinct = codes.chunk_by(|a, b| a == b).map(|same| same[0]);
    for (searched, code) in (1..).zip(distinct) {
        observe!(ReferenceSearched { slot });
        let Some(run) = val.bounds(code).await? else {
            return Ok(None);
        };
        listed += run.end - run.start;
        let projected = match searched < PROJECTED_SEARCHES {
            true => listed,
            false => listed.saturating_mul(codes.len() as u64) / searched,
        };
        if listed > gap_rows() || !listing_pays(codes.len(), projected, rows, reach) {
            return Ok(None);
        }
        runs.push(run);
    }
    observe!(LocatedKeepListed(listed));
    let mut ids = Vec::with_capacity(listed as usize);
    for run in runs.into_iter().filter(|run| !run.is_empty()) {
        ids.extend(rid.read(run).await?.iter());
    }
    // Each code's rows ascend, and no row holds two of the codes: merged,
    // they come in row-id order, each once.
    ids.sort_unstable();
    debug_assert!(ids.is_sorted_by(|a, b| a < b), "a row listed twice");
    Ok(Some(ids))
}

/// Whether listing `codes` codes, whose runs list `listed` rows between
/// them, costs less than the test of a run of `rows` rows for a window
/// reaching `reach` of its matches ([`listing_costs_less`]). The test reads
/// the run in order and stops at the window's last kept row, having read
/// at least its first block ([`FIRST_GAP_BLOCK`]): the kept rows taken as
/// spread evenly, as many as the rows listed, and at least one a code, a
/// window short of them all reads its share of the run.
fn listing_pays(codes: usize, listed: u64, rows: u64, reach: usize) -> bool {
    let kept = listed.max(codes as u64).max(1);
    let tested = (reach as u64).saturating_mul(rows) / kept;
    listing_costs_less(codes, listed, tested.max(FIRST_GAP_BLOCK).min(rows))
}
