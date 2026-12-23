//! [`Listing`]: a set of codes on `p` or `o` read from their runs in the
//! slot's own index, each code's run searched once and the runs' rows,
//! checked in place, merged by row id: a located run's set and a view's
//! alike list through it.

use std::ops::Range;

use vortex_buffer::Buffer;

use super::super::column::Column;
use super::super::plan::{REFERENCES, TABLES, Tables};
use crate::error::Result;
use crate::observe::observe;
use crate::store::schema::{GRAPH_SLOT, TermCode};

/// A set of `codes` on `slot` read from their runs in the slot's own index,
/// merged by row id ([`listed_ids`](Self::listed_ids)): a copy whose key
/// leads with the slot, each code's run narrowed by binary search to the
/// bound slots after it in the copy's key order, the bound slots past those
/// checked in place on the copy's own columns; else the slot's reference
/// index, a bound graph checked in place on its child's own `g` where it
/// holds one. Every row listed lies in `span`'s quad-table rows: each run
/// cut to them by binary search where its row ids ascend, else its rows
/// outside them dropped as read.
pub(super) struct Listing {
    /// The kept slot, named only by the searches' events, which tests alone
    /// record.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) slot: usize,
    pub(super) codes: Buffer<TermCode>,
    /// The index's column of the kept slot, which it sorts.
    lead: Column,
    /// The bound slots after the kept one leading a copy's key order, in
    /// that order, each column with its code.
    narrowing: Vec<(Column, TermCode)>,
    /// Whether the index is a reference index, whose searches the events
    /// name.
    reference: bool,
    /// The quad-table row of each of the index's rows.
    rid: Column,
    /// The bound slots checked in place, each column of the index with its
    /// code.
    checked: Vec<(Column, TermCode)>,
    /// The quad-table rows every row listed lies in.
    span: Option<Range<u64>>,
    /// Whether a code's narrowed run lists its row ids ascending, so a span
    /// cuts it by binary search.
    ascending: bool,
    /// The bits (`1 << slot`) of the bound slots every row listed holds.
    covered: u32,
}

impl Listing {
    /// The listing of a set of `codes` on `slot` (`p` or `o`), over rows
    /// whose bound slots are `pins` (`slot` among the free ones), within
    /// `span`'s quad-table rows, every one of which holds the pins of the
    /// span's bits: from a copy whose key leads with `slot`, else from the
    /// slot's reference index. A copy lists rows holding every pin, a
    /// reference index those holding the span's pins and a graph it checks
    /// in place. `sorted` says the base is in global `(s, p, o, g)` order, so
    /// a copy's run of its bound prefix lists its row ids ascending where its
    /// key order past the prefix ascends in `(s, p, o, g)` position too
    /// (`index:ospg` past `o` or `(o, s)`, `index:posg` past `(p, o)`), as a
    /// reference index's run of a code always does. `None` for any other
    /// slot, or with neither index.
    pub(super) fn of(
        tables: &Tables<'_>,
        slot: usize,
        codes: &Buffer<TermCode>,
        pins: &[Option<TermCode>; 4],
        span: Option<(Range<u64>, u32)>,
        sorted: bool,
    ) -> Option<Self> {
        let (span, span_pins) = span.unzip();
        let copy = TABLES.iter().position(|&(_, order)| order[0] == slot);
        if let Some(table) = copy
            && let (Some(columns), Some(rid)) = (tables.sorted(table), tables.sorted_rid(table))
        {
            let order = &TABLES[table].1;
            let prefix = 1 + order[1..]
                .iter()
                .take_while(|&&key| pins[key].is_some())
                .count();
            let pinned = |&key: &usize| Some((columns[key].clone(), pins[key]?));
            return Some(Self {
                slot,
                codes: codes.clone(),
                lead: columns[slot].clone(),
                narrowing: order[1..prefix].iter().filter_map(pinned).collect(),
                reference: false,
                rid: rid.clone(),
                checked: order[prefix..].iter().filter_map(pinned).collect(),
                span,
                ascending: sorted && order[prefix..].is_sorted(),
                covered: pin_bits(pins),
            });
        }
        let mut listing = Self::by_reference(tables, slot, codes, span)?;
        let index = REFERENCES.iter().position(|&(_, key)| key == slot)?;
        if let Some(code) = pins[GRAPH_SLOT]
            && let Some(graph) = tables.reference_graph(index)
        {
            listing.checked.push((graph.clone(), code));
            listing.covered |= 1 << GRAPH_SLOT;
        }
        listing.covered |= span_pins.unwrap_or(0) & pin_bits(pins);
        Some(listing)
    }

    /// The listing of a set of `codes` on `slot` from the slot's reference
    /// index alone, checking no pin, within `span`'s quad-table rows: a
    /// reference run's set, on its other reference slot, which the run
    /// checks by id, within the rows a subject range cut the run to. `None`
    /// for a slot with no reference index, or a base without one.
    pub(super) fn by_reference(
        tables: &Tables<'_>,
        slot: usize,
        codes: &Buffer<TermCode>,
        span: Option<Range<u64>>,
    ) -> Option<Self> {
        let index = REFERENCES.iter().position(|&(_, key)| key == slot)?;
        let [val, rid] = tables.reference(index)?;
        Some(Self {
            slot,
            codes: codes.clone(),
            lead: val.clone(),
            narrowing: Vec::new(),
            reference: true,
            rid: rid.clone(),
            checked: Vec::new(),
            span,
            ascending: true,
            covered: 0,
        })
    }

    /// The bits (`1 << slot`) of the bound slots every row listed holds,
    /// which the rows need not be checked for.
    pub(super) fn covered(&self) -> u32 {
        self.covered
    }

    /// The runs the codes (ascending) hold in the index, each searched once
    /// and then [`narrowed`](Self::narrowed), and the rows they list between
    /// them, `weigh(searched, listed)` asked after each search with the
    /// codes searched so far and the rows their runs list: `false` ends the
    /// listing. A code repeated, in a set built as `Keep::Set` directly, is
    /// searched once and counted with its repeats, so `searched` counts the
    /// codes as given, as the weighing's code count does. `None` where it
    /// ends, or a file chunk declines a search.
    pub(super) async fn searched_runs(
        &self,
        mut weigh: impl FnMut(usize, u64) -> bool,
    ) -> Result<Option<(Vec<Range<u64>>, u64)>> {
        let mut runs = Vec::with_capacity(self.codes.len());
        let mut listed = 0;
        // A set with no bound slot to narrow its runs to and no span to cut
        // them to (an uncut reference run's, which the run checks by id) is
        // searched in each code's run alone.
        let narrows = !self.narrowing.is_empty() || self.span.is_some() && self.ascending;
        let mut searched = 0;
        for same in self.codes.chunk_by(|a, b| a == b) {
            let code = same[0];
            searched += same.len();
            if self.reference {
                observe!(ReferenceSearched { slot: self.slot });
            }
            let Some(mut run) = self.lead.bounds(code).await? else {
                return Ok(None);
            };
            if narrows {
                let Some(narrowed) = self.narrowed(run).await? else {
                    return Ok(None);
                };
                run = narrowed;
            }
            listed += run.end - run.start;
            if !weigh(searched, listed) {
                return Ok(None);
            }
            if !run.is_empty() {
                runs.push(run);
            }
        }
        Ok(Some((runs, listed)))
    }

    /// `run`, the index's rows holding a code in the kept slot, narrowed key
    /// by key to the bound slots after it, then to the span where their row
    /// ids ascend: `from.start..to.start` of the span's bounds in `rid`.
    /// `None` where a file chunk declines a search.
    async fn narrowed(&self, mut run: Range<u64>) -> Result<Option<Range<u64>>> {
        for (column, pin) in &self.narrowing {
            if run.is_empty() {
                break;
            }
            let Some(narrowed) = column.bounds_in(run, *pin).await? else {
                return Ok(None);
            };
            run = narrowed;
        }
        if let Some(span) = self.span.as_ref().filter(|_| self.ascending)
            && !run.is_empty()
        {
            let Some([from, to]) = self.rid.bounds_of(run, [span.start, span.end]).await? else {
                return Ok(None);
            };
            run = from.start..to.start;
        }
        Ok(Some(run))
    }

    /// The quad-table rows that `runs` of the index list, `listed` between
    /// them: those whose rows pass every check in place and, where a run's
    /// row ids do not ascend, lie in the span, merged by row id.
    pub(super) async fn listed_ids(&self, runs: &[Range<u64>], listed: u64) -> Result<Vec<u64>> {
        observe!(LocatedKeepListed(listed));
        let mut ids = Vec::with_capacity(listed as usize);
        let outside = self.span.as_ref().filter(|_| !self.ascending);
        for run in runs {
            let rids = self.rid.read(run.clone()).await?;
            if self.checked.is_empty() && outside.is_none() {
                ids.extend(rids.iter());
                continue;
            }
            let mut kept: Vec<usize> = (0..rids.len()).collect();
            for (column, code) in &self.checked {
                let values = column.read(run.clone()).await?;
                kept.retain(|&at| values[at] == *code);
            }
            if let Some(span) = outside {
                kept.retain(|&at| span.contains(&rids[at]));
            }
            ids.extend(kept.into_iter().map(|at| rids[at]));
        }
        // Each code's rows ascend, or are sorted here, and no row holds two
        // of the codes: merged, they come in row-id order, each once. Sorted
        // in place, which takes runs already in order (a tree's) in one pass
        // and many short runs faster than a stable sort merges them; a
        // heap's k-way merge was slower on every shape measured, and a
        // stable sort faster only on a few long runs, at a scratch buffer as
        // long as the rows.
        ids.sort_unstable();
        debug_assert!(ids.is_sorted_by(|a, b| a < b), "a row listed twice");
        Ok(ids)
    }
}

/// The bits (`1 << slot`) of the slots `pins` binds.
pub(super) fn pin_bits(pins: &[Option<TermCode>; 4]) -> u32 {
    pins.iter()
        .enumerate()
        .filter(|(_, pin)| pin.is_some())
        .fold(0, |bits, (slot, _)| bits | 1 << slot)
}
