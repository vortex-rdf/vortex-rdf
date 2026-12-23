//! A filter evaluated over one file split ([`SplitFilter`]): its zone step,
//! statistics-only pruning, then each conjunct over what survives, in the
//! order the splits learn from what each conjunct kept ([`ConjunctOrder`]).

use std::ops::{BitOr, Range};
use std::sync::{Arc, Mutex, PoisonError};

use vortex_array::MaskFuture;
use vortex_expr::BoundExpression;
use vortex_layout::LayoutReader;
use vortex_mask::Mask;
use vortex_scan::selection::Selection;

use crate::error::Result;
use crate::observe::observe;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::scan::file_exprs::PushedFilter;
use crate::store::scan::file_zones::{FilterZones, every_row_zones, unread_zones};
use crate::store::schema::{COL_G, COL_O, COL_O_VALUE, COL_P, COL_S};
use crate::store::view::selection::RowSelection;

use super::{bound_conjuncts, prune_mask, selection_split_ranges};

/// The rank of a filter column in the prior order of [`ConjunctOrder`]: an
/// equality on the subject or object column is expected to keep fewer rows
/// than one on the predicate or graph column, whose distinct values are few.
fn column_rank(column: &str) -> u8 {
    match column {
        COL_S => 0,
        COL_O | COL_O_VALUE => 1,
        COL_P => 2,
        COL_G => 3,
        _ => 4,
    }
}

/// The prior order of `filter`'s `n` top-level conjuncts: by column rank
/// when every conjunct is a code equality, ties in the filter's order; the
/// filter's order otherwise.
fn prior_order(filter: &PushedFilter, n: usize) -> Vec<usize> {
    let mut prior: Vec<usize> = (0..n).collect();
    if let Some(eqs) = filter.eqs()
        && eqs.len() == n
    {
        let columns: Vec<&str> = eqs.iter().map(|(column, _)| column.as_ref()).collect();
        // A stable sort: ties keep the filter's order.
        prior.sort_by_key(|&i| column_rank(columns[i]));
    }
    prior
}

/// The order in which the split tasks of one evaluation test a filter's
/// conjuncts. Until every conjunct has been tested by some split, a prior by
/// column ([`column_rank`], ties in the filter's order); from then on,
/// ascending observed selectivity (rows kept over rows tested, summed over
/// the splits so far), so a split tests the conjunct that discards the most
/// rows first and skips the others wherever it leaves nothing. The pruning
/// phase runs in the same order. Any order answers the same mask.
struct ConjunctOrder {
    conjuncts: Vec<BoundExpression>,
    prior: Vec<usize>,
    /// Per conjunct, the rows tested and the rows kept so far.
    observed: Mutex<Vec<(u64, u64)>>,
}

impl ConjunctOrder {
    /// `conjuncts` are `filter`'s top-level conjuncts, bound, in its order.
    fn new(filter: &PushedFilter, conjuncts: Vec<BoundExpression>) -> Self {
        let prior = prior_order(filter, conjuncts.len());
        let observed = Mutex::new(vec![(0, 0); conjuncts.len()]);
        Self {
            conjuncts,
            prior,
            observed,
        }
    }

    /// The conjunct indexes in the order the next split tests them.
    fn sequence(&self) -> Vec<usize> {
        let observed = self.observed.lock().unwrap_or_else(PoisonError::into_inner);
        if observed.iter().any(|&(tested, _)| tested == 0) {
            return self.prior.clone();
        }
        let selectivity: Vec<f64> = observed
            .iter()
            .map(|&(tested, kept)| kept as f64 / tested as f64)
            .collect();
        drop(observed);
        let mut order = self.prior.clone();
        order.sort_by(|&a, &b| selectivity[a].total_cmp(&selectivity[b]));
        order
    }

    /// Record one split's test of conjunct `idx`: `tested` rows in, `kept`
    /// rows out.
    fn report(&self, idx: usize, tested: usize, kept: usize) {
        let mut observed = self.observed.lock().unwrap_or_else(PoisonError::into_inner);
        observed[idx].0 += tested as u64;
        observed[idx].1 += kept as u64;
    }
}

/// A filter evaluated over one file split, a narrowing mask threaded through
/// the layout reader's phases: for a filter of equalities, the zones where
/// every row holds every value taken unevaluated ([`every_row_zones`]);
/// then statistics-only pruning, then each conjunct's evaluation over what
/// survives, in the order `order` gives. Answers the split-relative mask of
/// the rows that match, exactly; mirrors the filter phase of vortex's
/// `split_exec`.
async fn evaluate_filter_split(
    reader: Arc<dyn LayoutReader>,
    order: &ConjunctOrder,
    zones: Option<&FilterZones>,
    range: &Range<u64>,
    start_mask: Mask,
) -> Result<Mask> {
    let (all, start_mask) = every_row_zones(zones, range, start_mask).await?;
    let matched = evaluate_conjuncts(reader, order, range, start_mask).await?;
    Ok(match all {
        Some(all) => matched.bitor(&all),
        None => matched,
    })
}

/// How many rows of `start` (over split `range`) the filter matches:
/// [`evaluate_filter_split`]'s count, the zones a count takes unread
/// ([`unread_zones`]: every-row zones by their sizes, mixed zones by their
/// records) beside the conjuncts evaluated over the rest.
async fn count_filter_split(
    reader: Arc<dyn LayoutReader>,
    order: &ConjunctOrder,
    zones: Option<&FilterZones>,
    range: &Range<u64>,
    start: Mask,
) -> Result<usize> {
    let (unread, start) = unread_zones(zones, range, start).await?;
    let matched = evaluate_conjuncts(reader, order, range, start).await?;
    Ok(unread + matched.true_count())
}

/// [`evaluate_filter_split`]'s pruning and evaluation of the conjuncts.
async fn evaluate_conjuncts(
    reader: Arc<dyn LayoutReader>,
    order: &ConjunctOrder,
    range: &Range<u64>,
    start_mask: Mask,
) -> Result<Mask> {
    let sequence = order.sequence();
    // Phase 1: statistics-only pruning ([`prune_mask`]), no I/O beyond the
    // cached stats. The conjuncts are yielded by index: a closure over a
    // borrowed item is higher-ranked, and the futures holding it across the
    // awaits cannot be proven `Send`.
    let bound = (0..sequence.len()).map(|k| Ok(&order.conjuncts[sequence[k]]));
    let mut mask = prune_mask(&reader, bound, range, start_mask).await?;
    observe!(SplitFilterRows(mask.true_count() as u64));
    // Phase 2: for whatever the stats couldn't rule out, read and evaluate each
    // conjunct for real, threading the narrowing mask so later conjuncts see
    // fewer rows, and report what each kept.
    for &i in &sequence {
        if mask.all_false() {
            return Ok(mask);
        }
        let tested = mask.true_count();
        mask = reader
            .filter_evaluation(range, &order.conjuncts[i], MaskFuture::ready(mask))?
            .await?;
        order.report(i, tested, mask.true_count());
    }
    Ok(mask)
}

/// A filter bound for evaluation over a file's splits, one split at a
/// time ([`evaluate`](Self::evaluate), or [`count`](Self::count) for a
/// count alone): the file's cached layout reader tree, shared by every
/// split, so the zone-map stats are looked up once, the filter's conjuncts
/// in the order the splits test them ([`ConjunctOrder`]), and its zone step
/// ([`FilterZones`]).
pub(in crate::store::scan) struct SplitFilter {
    reader: Arc<dyn LayoutReader>,
    order: ConjunctOrder,
    zones: Option<FilterZones>,
}

impl SplitFilter {
    /// `filter` bound against `file`'s reader, for every split of
    /// `selection` to share.
    pub(in crate::store::scan) fn new(
        file: &NativeStoreFile,
        filter: &PushedFilter,
        selection: &RowSelection,
    ) -> Result<Arc<Self>> {
        let reader = file.layout_reader()?;
        let order = ConjunctOrder::new(
            filter,
            bound_conjuncts(file, reader.as_ref(), filter.expr()).collect::<Result<_>>()?,
        );
        Ok(Arc::new(Self {
            reader,
            order,
            zones: FilterZones::of(file, filter, selection.len(file.row_count() as usize)),
        }))
    }

    /// The split ranges a count of `selection` evaluates, beside the
    /// [`Selection`] that narrows each one's mask: the selection's split
    /// ranges ([`selection_split_ranges`]), cut at zone starts where a
    /// record could count a zone they cut ([`FilterZones::count_ranges`]).
    pub(super) async fn count_ranges(
        &self,
        file: &NativeStoreFile,
        selection: &RowSelection,
    ) -> Result<(Selection, Vec<Range<u64>>)> {
        let (mask_selection, ranges) = selection_split_ranges(file, selection)?;
        let ranges = match &self.zones {
            Some(zones) => zones.count_ranges(ranges).await?,
            None => ranges,
        };
        Ok((mask_selection, ranges))
    }

    /// The rows of `start` (one bit per row of split `range`) the filter
    /// matches: zone-map pruning first, then the conjuncts
    /// ([`evaluate_filter_split`]).
    pub(in crate::store::scan) async fn evaluate(
        &self,
        range: &Range<u64>,
        start: Mask,
    ) -> Result<Mask> {
        observe!(SplitEvaluated);
        let reader = Arc::clone(&self.reader);
        evaluate_filter_split(reader, &self.order, self.zones.as_ref(), range, start).await
    }

    /// How many rows of `start` (one bit per row of split `range`) the
    /// filter matches: [`evaluate`](Self::evaluate)'s count, with the zones
    /// a count takes unread ([`count_filter_split`]).
    async fn count(&self, range: &Range<u64>, start: Mask) -> Result<usize> {
        observe!(SplitEvaluated);
        let reader = Arc::clone(&self.reader);
        count_filter_split(reader, &self.order, self.zones.as_ref(), range, start).await
    }
}

/// A split task's mask of the rows of `start` the filter matches
/// ([`SplitFilter::evaluate`]), beside its range.
pub(super) async fn split_mask(
    filter: Arc<SplitFilter>,
    range: Range<u64>,
    start: Mask,
) -> Result<(Mask, Range<u64>)> {
    let mask = filter.evaluate(&range, start).await?;
    Ok((mask, range))
}

/// A split task's count of the rows of `start` the filter matches
/// ([`SplitFilter::count`]), beside its range.
pub(super) async fn split_count(
    filter: Arc<SplitFilter>,
    range: Range<u64>,
    start: Mask,
) -> Result<(usize, Range<u64>)> {
    let count = filter.count(&range, start).await?;
    Ok((count, range))
}

#[cfg(test)]
mod tests;
