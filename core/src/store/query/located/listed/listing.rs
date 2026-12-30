//! [`Listing`]: a set's or a range's codes on `p` or `o` read from the
//! slot's own index, the rows they hold checked in place and merged by row
//! id, or left a code's run at a time for a located run's count, unread in
//! the index where none is checked in place, as is a reference index's
//! range slice, which a count in memory splits into its codes' runs
//! ([`Listing::listed_rows`], [`ListedRows`]): a set's codes each searched
//! once, a range as its codes, each searched as a set's is, or as the
//! index's one slice from its first code up to its end, found by two
//! searches, and several ranges as a slice each. A set of consecutive codes
//! is listed as the range it fills ([`Keep::as_searched`]). A located run's
//! keep and a view's alike list through it.

use std::ops::Range;

use vortex_buffer::Buffer;

use super::super::column::Column;
use super::super::plan::{REFERENCES, TABLES, Tables};
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::sort_unique_ids;
use crate::store::query::keep::{CodeRanges, Keep};
use crate::store::schema::{GRAPH_SLOT, TermCode};

/// A set's or a range's codes on `slot` read from the slot's own index,
/// merged by row id ([`listed_ids`](Self::listed_ids)), or a code's run at
/// a time for a located run's count ([`listed_rows`](Self::listed_rows)),
/// left in the index where none of its rows is checked in place:
/// a copy whose key leads with the slot, each code's run narrowed by
/// binary search to the bound slots after it in the copy's key order, the
/// bound slots past those checked in place on the copy's own columns; else
/// the slot's reference index, a bound graph checked in place on its
/// child's own `g` where it holds one. A range's slice is narrowed by no
/// search: every bound slot its codes' runs would be narrowed to is
/// checked in place. Every row listed lies in `span`'s quad-table rows:
/// each run cut to them by binary search where its row ids ascend, else
/// its rows outside them dropped as read.
pub(super) struct Listing {
    /// The kept slot, named only by the searches' events, which tests alone
    /// record.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) slot: usize,
    /// What the listing searches the index's kept column for.
    listed: Listed,
    /// The index's column of the kept slot, which it sorts.
    lead: Column,
    /// The bound slots after the kept one leading a copy's key order, in
    /// that order, each column with its code.
    narrowing: Vec<(Column, TermCode)>,
    /// Whether the index is a reference index, whose searches the events
    /// name and each of whose codes' runs lists its row ids ascending.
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

/// What [`searched_or_found`](Listing::searched_or_found) makes of a
/// listing's runs.
pub(super) enum Searched {
    /// Taken by the weighing: the runs, and the rows they list.
    Taken(Vec<Range<u64>>, u64),
    /// Passed up by the weighing once found: a range's slice, which its two
    /// searches find before it is weighed.
    Found(Vec<Range<u64>>, u64),
    /// Ended by the weighing before every run was found, or by a file chunk
    /// that declines a search.
    Ended,
}

/// What a listing searches its index's kept column for.
enum Listed {
    /// A set's codes, ascending, each searched once.
    Set(Buffer<TermCode>),
    /// A range's codes, each searched as a set's code is.
    Codes(Range<TermCode>),
    /// A range's slice: the rows from its first code up to its end.
    Slice(Range<TermCode>),
    /// Several ranges' slices, ascending, each found as a range's one is.
    Slices(CodeRanges),
}

impl Listed {
    /// A set's codes, a range's, or several ranges' slices, a set of
    /// consecutive codes listed as the range it fills
    /// ([`Keep::as_searched`]).
    fn of(keep: &Keep) -> Self {
        match &*keep.as_searched() {
            Keep::Set(codes) => Self::Set(codes.clone()),
            Keep::Range(lo, hi) => Self::Codes(*lo..*hi),
            Keep::Ranges(ranges) => Self::Slices(ranges.clone()),
        }
    }
}

impl Listing {
    /// The listing of `keep`, a set or a range on `slot` (`p` or `o`), over
    /// rows whose bound slots are `pins` (`slot` among the free ones), within
    /// `span`'s quad-table rows, every one of which holds the pins of the
    /// span's bits: from a copy whose key leads with `slot`, else from the
    /// slot's reference index. A copy lists rows holding every pin, a
    /// reference index those holding the span's pins and a graph it checks in
    /// place. `sorted` says the base is in global `(s, p, o, g)` order, so a
    /// copy's run of its bound prefix lists its row ids ascending where its
    /// key order past the prefix ascends in `(s, p, o, g)` position too
    /// (`index:ospg` past `o` or `(o, s)`, `index:posg` past `(p, o)`), as a
    /// reference index's run of a code always does. A range of more than two
    /// codes is listed as its codes where the index narrows each code's run
    /// past its search and `pays(codes)` (the planner takes a listing that
    /// searches that many codes before any search), else as its slice, as
    /// each of several ranges always is. `None` for any other slot, or with
    /// neither index.
    pub(super) fn of(
        tables: &Tables<'_>,
        slot: usize,
        keep: &Keep,
        pins: &[Option<TermCode>; 4],
        span: Option<(Range<u64>, u32)>,
        sorted: bool,
        pays: impl FnOnce(usize) -> bool,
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
            let listing = Self {
                slot,
                listed: Listed::of(keep),
                lead: columns[slot].clone(),
                narrowing: order[1..prefix].iter().filter_map(pinned).collect(),
                reference: false,
                rid: rid.clone(),
                checked: order[prefix..].iter().filter_map(pinned).collect(),
                span,
                ascending: sorted && order[prefix..].is_sorted(),
                covered: pin_bits(pins),
            };
            return Some(listing.sliced(pays));
        }
        let mut listing = Self::reference(tables, slot, keep, span)?;
        let index = REFERENCES.iter().position(|&(_, key)| key == slot)?;
        if let Some(code) = pins[GRAPH_SLOT]
            && let Some(graph) = tables.reference_graph(index)
        {
            listing.checked.push((graph.clone(), code));
            listing.covered |= 1 << GRAPH_SLOT;
        }
        listing.covered |= span_pins.unwrap_or(0) & pin_bits(pins);
        Some(listing.sliced(pays))
    }

    /// The listing of `keep`, a set or a range on `slot`, from the slot's
    /// reference index alone, checking no pin, within `span`'s quad-table
    /// rows: a reference run's keep, on its other reference slot, which the
    /// run checks by id, within the rows a subject range cut the run to. A
    /// range of more than two codes is listed as its slice, and so is a set
    /// of as many consecutive codes on an uncut run; within a span, each of
    /// such a set's codes' runs is cut to it by binary search, as any set's
    /// ([`reference_searches`](Self::reference_searches)). Several ranges are
    /// listed as a slice each. `None` for a slot with no reference index, or
    /// a base without one.
    pub(super) fn by_reference(
        tables: &Tables<'_>,
        slot: usize,
        keep: &Keep,
        span: Option<Range<u64>>,
    ) -> Option<Self> {
        let set = matches!(keep, Keep::Set(_));
        Some(Self::reference(tables, slot, keep, span)?.sliced(|_| set))
    }

    /// The listing of `keep` on `slot` from the slot's reference index,
    /// within `span`'s quad-table rows, checking no pin, a range left
    /// unsliced.
    fn reference(
        tables: &Tables<'_>,
        slot: usize,
        keep: &Keep,
        span: Option<Range<u64>>,
    ) -> Option<Self> {
        let index = REFERENCES.iter().position(|&(_, key)| key == slot)?;
        let [val, rid] = tables.reference(index)?;
        Some(Self {
            slot,
            listed: Listed::of(keep),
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

    /// This listing, a range of more than two codes listed as its slice
    /// unless the index narrows each code's run past its search and
    /// `pays(codes)`, and several ranges as a slice each: a slice's rows are
    /// then checked in place for the bound slots its codes' runs would be
    /// narrowed to, and dropped as read outside the span, their row ids
    /// ascending only code by code.
    fn sliced(mut self, pays: impl FnOnce(usize) -> bool) -> Self {
        match &self.listed {
            Listed::Codes(range) => {
                let codes = range_codes(range);
                if codes <= 2 || self.narrows() && pays(codes) {
                    return self;
                }
                self.listed = Listed::Slice(range.clone());
            }
            Listed::Slices(_) => {}
            Listed::Set(_) | Listed::Slice(_) => return self,
        }
        self.checked.append(&mut self.narrowing);
        self.ascending = false;
        self
    }

    /// Whether each code's run is narrowed past its search: to the bound
    /// slots after the kept one, or cut to the span by binary search. A run
    /// neither narrows (an uncut reference run's, which the run checks by
    /// id) is searched alone.
    fn narrows(&self) -> bool {
        !self.narrowing.is_empty() || self.span.is_some() && self.ascending
    }

    /// The codes the listing searches its index for: a set's, a range's
    /// listed code by code, or two a slice, its first code and its end.
    pub(super) fn searches(&self) -> usize {
        match &self.listed {
            Listed::Set(codes) => codes.len(),
            Listed::Codes(range) => range_codes(range),
            Listed::Slice(_) => 2,
            Listed::Slices(ranges) => 2 * ranges.iter().len(),
        }
    }

    /// The fewest codes a listing of `keep` searches its index for, which
    /// a caller weighs before building it: a set's codes, and a range's up
    /// to two, its slice's, where a listing narrowing each code's run may
    /// search them all, and two a range of several, a slice each; a set of
    /// consecutive codes counts as the range it fills ([`Listed::of`]).
    pub(super) fn least_searches(keep: &Keep) -> usize {
        match &*keep.as_searched() {
            Keep::Set(codes) => codes.len(),
            Keep::Range(lo, hi) => range_codes(&(*lo..*hi)).min(2),
            Keep::Ranges(ranges) => 2 * ranges.iter().len(),
        }
    }

    /// The codes a reference run's listing of `keep` searches its index for
    /// ([`by_reference`](Self::by_reference)), `cut` for a run a subject
    /// range cut: there a set's codes, consecutive or not, elsewhere the
    /// fewest any listing of it searches
    /// ([`least_searches`](Self::least_searches)).
    pub(super) fn reference_searches(keep: &Keep, cut: bool) -> usize {
        match keep {
            Keep::Set(codes) if cut => codes.len(),
            _ => Self::least_searches(keep),
        }
    }

    /// The bits (`1 << slot`) of the bound slots every row listed holds,
    /// which the rows need not be checked for.
    pub(super) fn covered(&self) -> u32 {
        self.covered
    }

    /// The runs the listing's codes hold in the index, and the rows they list
    /// between them, `weigh(searched, listed)` asked with the codes searched
    /// so far and the rows their runs list: `false` ends the listing. A set's
    /// or a range's codes (ascending) are each searched once and then
    /// [`narrowed`](Self::narrowed), the weighing asked after each search; a
    /// code repeated, in a set built as `Keep::Set` directly, is searched
    /// once and counted with its repeats, so `searched` counts the codes as
    /// given, as the weighing's code count does. A range's slice is one run,
    /// found by searching its first code and its end, the weighing asked
    /// once, after both, as of two codes, and after each slice of several
    /// ranges, as of two more. `None` where it ends, or a file chunk declines
    /// a search.
    pub(super) async fn searched_runs(
        &self,
        mut weigh: impl FnMut(usize, u64) -> bool,
    ) -> Result<Option<(Vec<Range<u64>>, u64)>> {
        match &self.listed {
            Listed::Set(codes) => {
                let same = codes.chunk_by(|a, b| a == b);
                let codes_searched = same.map(|same| (same[0], same.len()));
                self.searched_codes(codes_searched, codes.len(), weigh)
                    .await
            }
            Listed::Codes(range) => {
                let codes = range.clone().map(|code| (code, 1));
                self.searched_codes(codes, 0, weigh).await
            }
            Listed::Slice(range) => {
                let found = self.found_slice(range.clone()).await?;
                Ok(found.filter(|&(_, listed)| weigh(2, listed)))
            }
            Listed::Slices(ranges) => {
                let mut runs = Vec::with_capacity(ranges.iter().len());
                let mut listed = 0;
                for (at, range) in ranges.iter().enumerate() {
                    let Some((slice, rows)) = self.found_slice(range).await? else {
                        return Ok(None);
                    };
                    listed += rows;
                    if !weigh(2 * (at + 1), listed) {
                        return Ok(None);
                    }
                    runs.extend(slice);
                }
                Ok(Some((runs, listed)))
            }
        }
    }

    /// [`searched_runs`](Self::searched_runs) for a window that may pass the
    /// listing up and list it later: a range's slice, which its two searches
    /// find before it is weighed, is handed back where the weighing passes
    /// it up, for the later listing to take without searching it again.
    pub(super) async fn searched_or_found(
        &self,
        mut weigh: impl FnMut(usize, u64) -> bool,
    ) -> Result<Searched> {
        let Listed::Slice(range) = &self.listed else {
            return Ok(match self.searched_runs(weigh).await? {
                Some((runs, listed)) => Searched::Taken(runs, listed),
                None => Searched::Ended,
            });
        };
        Ok(match self.found_slice(range.clone()).await? {
            Some((runs, listed)) if weigh(2, listed) => Searched::Taken(runs, listed),
            Some((runs, listed)) => Searched::Found(runs, listed),
            None => Searched::Ended,
        })
    }

    /// The runs `codes`, each with its repeats, hold in the index, each
    /// searched once and then narrowed, as
    /// [`searched_runs`](Self::searched_runs) lists a set's or a range's,
    /// into a vector of `capacity`.
    async fn searched_codes(
        &self,
        codes: impl Iterator<Item = (TermCode, usize)>,
        capacity: usize,
        mut weigh: impl FnMut(usize, u64) -> bool,
    ) -> Result<Option<(Vec<Range<u64>>, u64)>> {
        let mut runs = Vec::with_capacity(capacity);
        let mut listed = 0;
        let narrows = self.narrows();
        let mut searched = 0;
        for (code, repeats) in codes {
            searched += repeats;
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

    /// A range's slice: the index's one run from the start of `range`'s
    /// first code to the start of its end, found by two searches, and the
    /// rows it lists, which the caller weighs as of two codes. `None` where
    /// a file chunk declines a search.
    async fn found_slice(&self, range: Range<TermCode>) -> Result<Option<(Vec<Range<u64>>, u64)>> {
        let mut starts = [0; 2];
        for (start, code) in starts.iter_mut().zip([range.start, range.end]) {
            if self.reference {
                observe!(ReferenceSearched { slot: self.slot });
            }
            let Some(run) = self.lead.bounds(code).await? else {
                return Ok(None);
            };
            *start = run.start;
        }
        let [from, to] = starts;
        let listed = to.saturating_sub(from);
        Ok(Some((
            Vec::from_iter((from < to).then_some(from..to)),
            listed,
        )))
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
    /// them, run after run, beside where each run that keeps any ends among
    /// them: those whose rows pass every check in place and, where a run's
    /// row ids do not ascend, lie in the span.
    async fn listed_runs(&self, runs: &[Range<u64>], listed: u64) -> Result<(Vec<u64>, Vec<u64>)> {
        let outside = self.span.as_ref().filter(|_| !self.ascending);
        if self.checked.is_empty() && outside.is_none() {
            return Ok((read_ids(&self.rid, runs, listed).await?, run_ends(runs)));
        }
        let mut ids = Vec::with_capacity(listed as usize);
        let mut ends = Vec::with_capacity(runs.len());
        for run in runs {
            let rids = self.rid.read(run.clone()).await?;
            let mut kept: Vec<usize> = (0..rids.len()).collect();
            for (column, code) in &self.checked {
                let values = column.read(run.clone()).await?;
                kept.retain(|&at| values[at] == *code);
            }
            if let Some(span) = outside {
                kept.retain(|&at| span.contains(&rids[at]));
            }
            ids.extend(kept.into_iter().map(|at| rids[at]));
            if ids.len() as u64 > ends.last().copied().unwrap_or(0) {
                ends.push(ids.len() as u64);
            }
        }
        observe!(LocatedListRead(ids.len() as u64));
        Ok((ids, ends))
    }

    /// The quad-table rows that `runs` of the index list, `listed` between
    /// them, as a located run reads them ([`RunTable::Listed`]): where each
    /// code's run lists its row ids ascending and none of its rows is
    /// checked in place, every row of each run is a row listed, and the
    /// runs are left unread in the index ([`ListedRows::InPlace`]), for a
    /// count to read them in place where they are long enough on average,
    /// and any other read to list them first; a reference index's range
    /// slice whose every row is listed, none checked in place and no span
    /// to drop rows outside of, is left unread too ([`ListedRows::Slice`]),
    /// for a count in memory to split into its codes' runs and walk in
    /// place where they are long enough on average, and any other read to
    /// read and merge as below; otherwise read now: where the
    /// codes' runs each ascend but come out of row-id order, as they come,
    /// with where each that the checks in place leave rows of ends, which a
    /// count, keeping no row, may take unmerged, and any other read merges
    /// first; runs that ascend in row-id order as they come; any others
    /// merged as [`listed_ids`](Self::listed_ids) merges them.
    ///
    /// [`RunTable::Listed`]: super::super::run::RunTable::Listed
    pub(super) async fn listed_rows(
        &self,
        runs: Vec<Range<u64>>,
        listed: u64,
    ) -> Result<ListedRows> {
        observe!(LocatedKeepListed(listed));
        if self.ascending && self.checked.is_empty() {
            let rows = ListedRows::InPlace {
                rid: self.rid.clone(),
                ends: run_ends(&runs).into_boxed_slice(),
                runs: runs.into_boxed_slice(),
            };
            debug_assert_eq!(rows.len(), listed, "the rows the runs list");
            return Ok(rows);
        }
        if let Listed::Slice(codes) = &self.listed
            && self.reference
            && self.checked.is_empty()
            && self.span.is_none()
            && let [slice] = &runs[..]
        {
            debug_assert_eq!(slice.end - slice.start, listed, "the rows the slice lists");
            return Ok(ListedRows::Slice {
                lead: self.lead.clone(),
                rid: self.rid.clone(),
                slot: self.slot,
                codes: codes.clone(),
                slice: slice.clone(),
            });
        }
        let (mut ids, ends) = self.listed_runs(&runs, listed).await?;
        let rows = match self.ascending {
            true => ListedRows::of_runs(ids, ends.into_boxed_slice()),
            false => {
                sort_unique_ids(&mut ids);
                let ids = Buffer::from(ids);
                ListedRows::Read { ids, ends: None }
            }
        };
        debug_assert!(rows.ascend(), "a listing's rows out of order");
        Ok(rows)
    }

    /// The quad-table rows that `runs` of the index list, `listed` between
    /// them: those whose rows pass every check in place and, where a run's
    /// row ids do not ascend, lie in the span, merged by row id.
    pub(super) async fn listed_ids(&self, runs: &[Range<u64>], listed: u64) -> Result<Vec<u64>> {
        observe!(LocatedKeepListed(listed));
        let (mut ids, _) = self.listed_runs(runs, listed).await?;
        // Each code's rows ascend, or are sorted here, and no row holds two
        // of the codes: merged, they come in row-id order, each once. Sorted
        // in place as a copy run's ids are: left as they are when already in
        // order (a tree's), set as the bits of a bitmap over their span when
        // it holds under 64 rows per id, merged as the runs they come in
        // when they spread wider in two, or in up to four from 2,048 ids
        // (two to four codes' ascending rows), and compared otherwise. A
        // heap's k-way merge was slower on every shape measured, and a
        // stable sort faster only on a few long runs.
        sort_unique_ids(&mut ids);
        debug_assert!(ids.is_sorted_by(|a, b| a < b), "a row listed twice");
        Ok(ids)
    }
}

/// The quad-table rows a listing lists for a located run
/// ([`Listing::listed_rows`]), one a position: read into one list, or left
/// unread in the index, every row listed: the codes' runs, or a range's
/// slice holding them one after another.
#[derive(Clone)]
pub(in crate::store::query::located) enum ListedRows {
    /// `ids` ascending, or, where `ends` holds where each of the codes' runs
    /// ends among them, those runs as they come, each ascending.
    Read {
        ids: Buffer<u64>,
        ends: Option<Box<[u64]>>,
    },
    /// The codes' runs in the index, unread: `runs` of `rid`, each listing
    /// its rows' ids ascending, every one of them a row listed, the runs as
    /// they come, in row-id order or not; `ends`, where each ends among the
    /// rows listed. A count that checks their rows reads them there, a run
    /// at a time, where they are long enough on average, building no list
    /// ([`at`](Self::at)); any other read lists them first
    /// ([`read`](Self::read)), which tells whether they come in row-id
    /// order.
    InPlace {
        rid: Column,
        runs: Box<[Range<u64>]>,
        ends: Box<[u64]>,
    },
    /// A range's slice of a reference index, unread: `slice` of `rid`,
    /// every row of it listed, the runs of `codes` in `lead`, the index's
    /// kept column, one after another, each listing its rows' ids
    /// ascending, out of row-id order between them; `slot`, the kept slot,
    /// named only by the events of the searches that split it, which tests
    /// alone record. A count that checks its rows in memory splits it into
    /// those runs ([`split`](Self::split)) where they are long enough on
    /// average to walk in place; any other read reads and merges it
    /// ([`read`](Self::read)). Where its runs end is not known until then,
    /// so no walk or read takes rows of it as it is.
    Slice {
        lead: Column,
        rid: Column,
        #[cfg_attr(not(test), allow(dead_code))]
        slot: usize,
        codes: Range<TermCode>,
        slice: Range<u64>,
    },
}

impl ListedRows {
    /// How many rows are listed.
    pub(in crate::store::query::located) fn len(&self) -> u64 {
        match self {
            ListedRows::Read { ids, .. } => ids.len() as u64,
            ListedRows::InPlace { ends, .. } => ends.last().copied().unwrap_or(0),
            ListedRows::Slice { slice, .. } => slice.end - slice.start,
        }
    }

    /// Where each of the codes' runs ends among the rows listed, where they
    /// come as the index lists them, each ascending: always for runs left
    /// in the index, whatever their order; `None` for rows read that ascend
    /// as one. A slice is split or read first.
    pub(in crate::store::query::located) fn ends(&self) -> Option<&[u64]> {
        match self {
            ListedRows::Read { ends, .. } => ends.as_deref(),
            ListedRows::InPlace { ends, .. } => Some(ends),
            ListedRows::Slice { .. } => unreachable!("a slice's runs asked before it is split"),
        }
    }

    /// The rows listed at positions `at`, ascending: within one of the
    /// codes' runs where they come as the index lists them, as every read
    /// takes them. Sliced off the list where it is read, so shared with
    /// it, else read in place from the index. A slice is split or read
    /// first.
    pub(in crate::store::query::located) async fn at(&self, at: Range<u64>) -> Result<Buffer<u64>> {
        match self {
            ListedRows::Read { ids, .. } => {
                let ids = ids.slice(at.start as usize..at.end as usize);
                debug_assert!(
                    ids.is_sorted_by(|a, b| a < b),
                    "listed rows read across two runs"
                );
                Ok(ids)
            }
            ListedRows::InPlace { rid, runs, ends } => {
                let run = ends.partition_point(|&end| end <= at.start);
                // Past its run's end, the index lists rows not listed.
                assert!(at.end <= ends[run], "listed rows read across two runs");
                let start = run.checked_sub(1).map_or(0, |before| ends[before]);
                let from = runs[run].start + (at.start - start);
                rid.read(from..from + (at.end - at.start)).await
            }
            ListedRows::Slice { .. } => unreachable!("a slice read before it is split"),
        }
    }

    /// The rows read into one list where left in the index, as a listing
    /// that checks rows in place reads them: the codes' runs one after
    /// another ([`InPlace`](Self::InPlace)), where each ends kept where
    /// they come out of row-id order; a range's slice
    /// ([`Slice`](Self::Slice)), whose runs' ends are not known, merged
    /// into row-id order.
    pub(in crate::store::query::located) async fn read(&mut self) -> Result<()> {
        match self {
            ListedRows::Read { .. } => return Ok(()),
            ListedRows::InPlace { rid, runs, ends } => {
                let ids = read_ids(rid, runs, ends.last().copied().unwrap_or(0)).await?;
                *self = ListedRows::of_runs(ids, std::mem::take(ends));
            }
            ListedRows::Slice { rid, slice, .. } => {
                let listed = slice.end - slice.start;
                let mut ids = read_ids(rid, std::slice::from_ref(slice), listed).await?;
                sort_unique_ids(&mut ids);
                let ids = Buffer::from(ids);
                *self = ListedRows::Read { ids, ends: None };
            }
        }
        debug_assert!(self.ascend(), "a listing's rows out of order");
        Ok(())
    }

    /// A range's slice left in the index ([`Slice`](Self::Slice)) split
    /// into its codes' runs, left there too ([`InPlace`](Self::InPlace)),
    /// for a count to walk in place, where the index is held in memory and
    /// the range's codes hold `run_rows` rows or more on average: a run a
    /// code the slice holds, each found by a search of the index's kept
    /// column ([`Column::runs_now`]). Left whole otherwise, for the count
    /// to read and merge as any other read does ([`merge`](Self::merge)):
    /// on file, and where the range's codes, those the slice lacks too,
    /// hold fewer rows, which tells without a search that its runs do.
    pub(in crate::store::query::located) fn split(&mut self, run_rows: u64) {
        let ListedRows::Slice {
            lead,
            rid,
            codes,
            slice,
            ..
        } = &*self
        else {
            return;
        };
        let listed = slice.end - slice.start;
        if run_rows.saturating_mul(range_codes(codes) as u64) > listed {
            return;
        }
        let Some(runs) = lead.runs_now(slice.clone()) else {
            return;
        };
        #[cfg(test)]
        if let ListedRows::Slice { slot, .. } = &*self {
            for _ in &runs {
                observe!(ReferenceSearched { slot: *slot });
            }
        }
        let rows = ListedRows::InPlace {
            rid: rid.clone(),
            ends: run_ends(&runs).into_boxed_slice(),
            runs: runs.into_boxed_slice(),
        };
        debug_assert_eq!(rows.len(), listed, "the rows the slice's runs list");
        *self = rows;
    }

    /// The codes' runs read into one list, `ids`, one after another, each
    /// ascending and ending at `ends` among them: one ascending run where
    /// they come in row-id order ([`in_row_order`]), as they come otherwise.
    fn of_runs(ids: Vec<u64>, ends: Box<[u64]>) -> Self {
        let ends = (!in_row_order(&ids, &ends)).then_some(ends);
        let ids = Buffer::from(ids);
        ListedRows::Read { ids, ends }
    }

    /// The rows, read where left in the index ([`read`](Self::read)),
    /// merged into row-id order where the codes' runs come as the index
    /// lists them: once, before any read that keeps rows, and before a
    /// count's that checks runs too short to walk. Sorted in place as a
    /// listing's row ids are ([`Listing::listed_ids`]).
    pub(in crate::store::query::located) async fn merge(&mut self) -> Result<()> {
        self.read().await?;
        if let ListedRows::Read { ids, ends } = self
            && ends.take().is_some()
        {
            let mut merged = std::mem::take(ids).into_mut();
            sort_unique_ids(&mut merged);
            debug_assert!(merged.is_sorted_by(|a, b| a < b), "a row listed twice");
            *ids = merged.freeze();
        }
        Ok(())
    }

    /// Whether the rows ascend as listed: each run, or all of them where no
    /// `ends` are kept, row after row, and the runs' ends rise to the last
    /// row. Runs left in the index are taken to, unread.
    fn ascend(&self) -> bool {
        let ListedRows::Read { ids, ends } = self else {
            return true;
        };
        let whole = [ids.len() as u64];
        let mut start = 0;
        ends.as_deref().unwrap_or(&whole).iter().all(|&end| {
            let run = ids.get(start..end as usize);
            start = end as usize;
            run.is_some_and(|run| run.is_sorted_by(|a, b| a < b))
        }) && start == ids.len()
    }
}

/// The row ids `runs` of `rid` list, `listed` between them, read into one
/// list run after run.
async fn read_ids(rid: &Column, runs: &[Range<u64>], listed: u64) -> Result<Vec<u64>> {
    let mut ids = Vec::with_capacity(listed as usize);
    for run in runs {
        ids.extend(rid.read(run.clone()).await?.iter());
    }
    observe!(LocatedListRead(ids.len() as u64));
    Ok(ids)
}

/// Where each of `runs` ends among the rows they list, one after another:
/// each holds a row, as each run a listing reads does
/// ([`searched_codes`](Listing::searched_codes),
/// [`found_slice`](Listing::found_slice), [`ListedRows::split`]).
fn run_ends(runs: &[Range<u64>]) -> Vec<u64> {
    debug_assert!(runs.iter().all(|run| !run.is_empty()), "an empty run");
    let mut end = 0;
    runs.iter()
        .map(|run| {
            end += run.end - run.start;
            end
        })
        .collect()
}

/// Whether `ids`, runs each ascending that end at `ends`, ascend whole:
/// each run's last row below the next's first.
fn in_row_order(ids: &[u64], ends: &[u64]) -> bool {
    ends.iter()
        .map(|&end| end as usize)
        .filter(|&end| end > 0 && end < ids.len())
        .all(|end| ids[end - 1] < ids[end])
}

/// The codes from `range`'s first up to its end: none past an end at or
/// below its first, and `usize::MAX` for more than a `usize` counts.
fn range_codes(range: &Range<TermCode>) -> usize {
    usize::try_from(range.end.saturating_sub(range.start)).unwrap_or(usize::MAX)
}

/// The bits (`1 << slot`) of the slots `pins` binds.
pub(super) fn pin_bits(pins: &[Option<TermCode>; 4]) -> u32 {
    pins.iter()
        .enumerate()
        .filter(|(_, pin)| pin.is_some())
        .fold(0, |bits, (slot, _)| bits | 1 << slot)
}
