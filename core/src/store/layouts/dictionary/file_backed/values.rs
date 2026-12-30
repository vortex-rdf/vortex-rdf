//! A [`FileBackedDict`]'s value columns, read a leaf at a time. Each
//! column's flat leaves are listed when the handle opens, with no read; a
//! leaf is decoded where a verdict, a lookup or a read of values by code
//! ([`FileBackedDict::values_of_codes`],
//! [`FileBackedDict::values_of_range`]) needs the values of its rows, and
//! kept in a byte-bounded, least-recently-used cache
//! ([`VALUE_CACHE_BYTES`] per open file). A search of a section's values
//! asks the windows' bounds first, whose terms give their values with no
//! read, so it reads the leaves of one window's rows at most: one leaf, in
//! a file this crate wrote, whose leaves hold one window's values each.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::{Stream, StreamExt as _, TryStreamExt as _};
use vortex_array::VortexSessionExecute;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::layouts::struct_::Struct as StructLayout;
use vortex_layout::{LayoutChildType, LayoutRef};
use vortex_rdf_encoded_search::{fetch_flat, flat_leaves};

use crate::error::{Result, VortexRdfError};
use crate::io::read::available_parallelism;
use crate::session::VORTEX_SESSION;
use crate::store::array::trusted_str;
use crate::store::schema::TermCode;

use super::super::order::{TermKey, TermValue, TypeSection, ValueColumn};
use super::super::values::by_code::{
    CodeValuesBuilder, check_range, valued_positions, valued_runs,
};
use super::super::values::{CodeValues, ColumnValues, DecimalShape, Piece, pieces};
use super::super::verdicts::{VerdictReads, column_of};
use super::super::window_search::{Bounded, WindowBounds as _, search_bounds};
use super::cache::ByteLru;
use super::grouped::Grouped;
use super::{FileBackedDict, Windows};

/// The charge one open file's kept value leaves may hold: their values'
/// bytes plus [`VALUE_ENTRY_OVERHEAD`] each, the least recently used
/// dropped first. A leaf of 65,536 values is 512 KiB of integers, doubles,
/// numbers or dateTimes and 1 MiB of decimals, so seven or three fit.
pub(super) const VALUE_CACHE_BYTES: usize = 4 << 20;

/// What each kept leaf is charged beyond its values' bytes: its `Arc`, its
/// runs and its map entry. It caps the leaves a budget admits when they
/// are tiny, at `VALUE_CACHE_BYTES / VALUE_ENTRY_OVERHEAD` (16,384).
pub(in crate::store::layouts::dictionary) const VALUE_ENTRY_OVERHEAD: usize = 256;

/// The kept leaves of one file's value columns, by column and by the
/// leaf's place among its column's.
type ValueCache = ByteLru<(ValueColumn, usize), LeafValues>;

/// One flat leaf of a value column, and the ranks of the terms its rows
/// are of.
struct ValueLeaf {
    layout: FlatLayout,
    ranks: Range<usize>,
}

/// A leaf's values, decoded: those of the valued terms among its rows, in
/// row order.
pub(super) struct LeafValues {
    values: ColumnValues,
    /// The runs of the leaf's rows that hold values, ascending: the ranks
    /// of each beside where its values start among `values`. One run in a
    /// leaf this crate wrote, which is all values.
    runs: Box<[(Range<usize>, usize)]>,
    /// Test hook: counts the leaf among its handle's while it is alive.
    #[cfg(test)]
    _alive: AliveLeaf,
}

/// Test hook: how many decoded leaves of one handle are alive, kept or in
/// use, and the most there were at once since open.
#[cfg(test)]
#[derive(Default)]
struct LeavesAlive {
    alive: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
}

/// Test hook: one decoded leaf in its handle's count, until it is dropped.
#[cfg(test)]
struct AliveLeaf(Arc<LeavesAlive>);

#[cfg(test)]
impl AliveLeaf {
    fn counted(leaves: &Arc<LeavesAlive>) -> Self {
        use std::sync::atomic::Ordering::Relaxed;
        let alive = leaves.alive.fetch_add(1, Relaxed) + 1;
        leaves.peak.fetch_max(alive, Relaxed);
        Self(Arc::clone(leaves))
    }
}

#[cfg(test)]
impl Drop for AliveLeaf {
    fn drop(&mut self) {
        self.0
            .alive
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl LeafValues {
    /// The run of valued rows holding `rank`, beside where its values
    /// start; `None` for a row with no value.
    fn run_of(&self, rank: usize) -> Option<(Range<usize>, usize)> {
        let at = self.runs.partition_point(|(ranks, _)| ranks.end <= rank);
        let (ranks, held) = self.runs.get(at)?;
        ranks.contains(&rank).then(|| (ranks.clone(), *held))
    }
}

/// A file-backed dictionary's value columns: each one's leaves, and the
/// leaves kept decoded.
pub(super) struct ValueLeaves {
    /// By column ([`ValueColumn::index`]), its leaves in row order; none
    /// for a column the child does not hold.
    leaves: [Box<[ValueLeaf]>; ValueColumn::ALL.len()],
    /// The precision and scale of the decimal column; `None` when the child
    /// holds none.
    decimal: Option<DecimalShape>,
    /// The lock is held for a lookup or an insert, never across an
    /// `.await`.
    cache: Mutex<ValueCache>,
    /// Test hook: leaves decoded from their segments since open.
    #[cfg(test)]
    read: std::sync::atomic::AtomicUsize,
    /// Test hook: the decoded leaves alive.
    #[cfg(test)]
    alive: Arc<LeavesAlive>,
}

impl ValueLeaves {
    /// The value columns of the dictionary child `dict`, a struct of a term
    /// column of `terms` rows: each one's flat leaves, found with no read,
    /// kept decoded within `budget` bytes. `None` when a value column's
    /// shape gives no flat leaves of its values (as a dictionary layout's
    /// codes are none): the caller lifts the dictionary resident. A
    /// `Deserialization` error for a column of another number of rows than
    /// the term column.
    pub(super) fn of(dict: &LayoutRef, terms: usize, budget: usize) -> Result<Option<Self>> {
        if dict.as_opt::<StructLayout>().is_none() {
            return Ok(None);
        }
        let mut leaves = ValueColumn::ALL.map(|_| Box::default());
        let mut decimal = None;
        for slot in 0..dict.nslots() {
            let Some(LayoutChildType::Field(name)) = dict.slot_type(slot) else {
                continue;
            };
            let column = ValueColumn::ALL
                .into_iter()
                .find(|column| column.name() == name.as_ref());
            let (Some(column), Some(field)) = (column, dict.slot(slot)?) else {
                continue;
            };
            if field.row_count() != terms as u64 {
                return Err(VortexRdfError::Deserialization(format!(
                    "the dictionary component's {name} column holds {} rows, its term column \
                     {terms}",
                    field.row_count()
                )));
            }
            let Some(flat) = flat_leaves(&field) else {
                return Ok(None);
            };
            let mut held = Vec::with_capacity(flat.len());
            for leaf in flat {
                // A dictionary layout's codes leaves hold codes, not values.
                // The rows are the term column's, which a `usize` counts.
                let (Ok(start), Ok(rows), None) = (
                    usize::try_from(leaf.row_offset),
                    usize::try_from(leaf.layout.row_count()),
                    &leaf.dict_values,
                ) else {
                    return Ok(None);
                };
                held.push(ValueLeaf {
                    layout: leaf.layout,
                    ranks: start..start + rows,
                });
            }
            leaves[column.index()] = held.into();
            if let Some(shape) = DecimalShape::of(field.dtype()) {
                decimal = Some(shape);
            }
        }
        Ok(Some(Self {
            leaves,
            decimal,
            cache: Mutex::new(ValueCache::new(budget)),
            #[cfg(test)]
            read: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            alive: Arc::default(),
        }))
    }

    /// The cache's guard. Every entry is complete when it is inserted, so a
    /// lock poisoned by a panic elsewhere guards a consistent cache and is
    /// taken over.
    fn cache(&self) -> MutexGuard<'_, ValueCache> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many leaves `column` has, the ones all null too (a test
    /// inspection).
    #[cfg(test)]
    pub(super) fn leaf_count(&self, column: ValueColumn) -> usize {
        self.leaves[column.index()].len()
    }

    /// Leaves decoded from their segments since open (a test inspection).
    #[cfg(test)]
    pub(super) fn debug_read(&self) -> usize {
        self.read.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The most decoded leaves alive at once since open (a test
    /// inspection).
    #[cfg(test)]
    pub(super) fn debug_peak(&self) -> usize {
        self.alive.peak.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// What the kept leaves are charged (a test inspection).
    #[cfg(test)]
    pub(super) fn debug_cached_bytes(&self) -> usize {
        self.cache().bytes
    }
}

/// The error of a row of `column` that holds no value where the type
/// sections name a valued term.
fn no_value(column: ValueColumn, rank: usize) -> VortexRdfError {
    VortexRdfError::Deserialization(format!(
        "the dictionary component's {} column holds no value at row {rank}, the row of a valued \
         term",
        column.name()
    ))
}

impl Windows {
    /// The leaf of `column` holding the row of the term at `rank`, decoded:
    /// [`leaf_of`](Self::leaf_of), then
    /// [`value_leaf_at`](Self::value_leaf_at).
    async fn value_leaf(&self, column: ValueColumn, rank: usize) -> Result<Arc<LeafValues>> {
        let at = self.leaf_of(column, rank)?;
        self.value_leaf_at(column, at).await
    }

    /// The place among `column`'s leaves of the one holding the row of the
    /// term at `rank`, found with no read. A `Deserialization` error when
    /// none does.
    fn leaf_of(&self, column: ValueColumn, rank: usize) -> Result<usize> {
        let leaves = &self.values.leaves[column.index()];
        let at = leaves.partition_point(|leaf| leaf.ranks.end <= rank);
        match leaves.get(at) {
            Some(leaf) if leaf.ranks.contains(&rank) => Ok(at),
            _ => Err(no_value(column, rank)),
        }
    }

    /// The leaf at place `at` among `column`'s ([`leaf_of`](Self::leaf_of)),
    /// decoded: the kept one, else read from its segment, its values taken
    /// as the type sections name them ([`pieces`]), and kept. The read runs
    /// with the lock released, so two tasks missing one leaf both read it
    /// and the cache keeps the first. A `Deserialization` error for a leaf
    /// whose values are at other rows than its valued terms'.
    async fn value_leaf_at(&self, column: ValueColumn, at: usize) -> Result<Arc<LeafValues>> {
        let leaf = &self.values.leaves[column.index()][at];
        let key = (column, at);
        if let Some(kept) = self.values.cache().get(key) {
            return Ok(kept);
        }
        let rows = fetch_flat(&leaf.layout, &self.source, &VORTEX_SESSION).await?;
        let code_space = self.code_space;
        let codes = code_space.code_at(leaf.ranks.start)..code_space.code_at(leaf.ranks.end);
        let valued = pieces(&self.sections, column, codes);
        let mut values = ColumnValues::default();
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        values.take(column, &rows, &valued, &mut ctx)?;
        let mut runs = Vec::new();
        let (mut row, mut held) = (leaf.ranks.start, 0);
        for piece in valued {
            match piece {
                Piece::Null(rows) => row += rows,
                Piece::Values(rows) => {
                    runs.push((row..row + rows, held));
                    row += rows;
                    held += rows;
                }
            }
        }
        #[cfg(test)]
        self.values
            .read
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let bytes = values.heap_bytes().saturating_add(VALUE_ENTRY_OVERHEAD);
        let decoded = Arc::new(LeafValues {
            values,
            runs: runs.into(),
            #[cfg(test)]
            _alive: AliveLeaf::counted(&self.values.alive),
        });
        Ok(self.values.cache().keep(key, decoded, bytes))
    }

    /// The rank of `code`, one the sections place in the dictionary.
    fn rank_of_valued(&self, code: TermCode) -> usize {
        self.code_space.ranks_of(code..code + 1).start
    }

    /// `(leaf, position)` for each of `codes` with a value in `column`, in
    /// the codes' order: the leaf's place among the column's and the code's
    /// among `codes`, found with no read. An `InvalidInput` error for a
    /// code outside the dictionary.
    fn located_values(
        &self,
        column: ValueColumn,
        codes: &[TermCode],
    ) -> Result<Vec<(usize, usize)>> {
        let leaves = &self.values.leaves[column.index()];
        let mut located = Vec::new();
        // The leaf of the code before, which a code inside it is placed in
        // with no search; and the first error of a code with no leaf.
        let (mut at, mut ranks) = (0, 0..0);
        let mut missing = Ok(());
        valued_positions(&self.sections, column, codes, |position, _, code| {
            if missing.is_err() {
                return;
            }
            let rank = self.rank_of_valued(code);
            if !ranks.contains(&rank) {
                match self.leaf_of(column, rank) {
                    Ok(found) => (at, ranks) = (found, leaves[found].ranks.clone()),
                    Err(error) => {
                        missing = Err(error);
                        return;
                    }
                }
            }
            located.push((at, position));
        })?;
        missing.map(|()| located)
    }

    /// `(leaf, ranks)` for the codes of `codes` with a value in `column`,
    /// ascending: their ranks cut where a section or a leaf ends, each cut
    /// beside its leaf's place among the column's, found with no read.
    /// `codes` is a range [`check_range`] takes.
    fn located_runs(
        &self,
        column: ValueColumn,
        codes: Range<TermCode>,
    ) -> Result<Vec<(usize, Range<usize>)>> {
        let leaves = &self.values.leaves[column.index()];
        let mut located = Vec::new();
        for (_, run) in valued_runs(&self.sections, column, codes) {
            let mut ranks = self.code_space.ranks_of(run);
            while !ranks.is_empty() {
                let at = self.leaf_of(column, ranks.start)?;
                let end = ranks.end.min(leaves[at].ranks.end);
                located.push((at, ranks.start..end));
                ranks.start = end;
            }
        }
        Ok(located)
    }

    /// The leaves of `column` at the places `parts`, decoded, each beside
    /// its place and in the order of `parts`: the kept ones, and the reads
    /// of the others overlapped. The stream holds no more leaves than it
    /// reads at once, so a caller that drops each one before it takes the
    /// next holds that many at most.
    fn value_leaves(
        &self,
        column: ValueColumn,
        parts: impl Iterator<Item = usize>,
    ) -> impl Stream<Item = Result<(usize, Arc<LeafValues>)>> {
        futures::stream::iter(parts)
            .map(move |at| async move {
                let leaf = self.value_leaf_at(column, at).await?;
                Ok((at, leaf))
            })
            .buffered(available_parallelism().max(4))
    }

    /// The value of the term at `rank`, a valued term of a section of
    /// `column`: one leaf read at most.
    async fn value_at(&self, column: ValueColumn, rank: usize) -> Result<TermValue> {
        let leaf = self.value_leaf(column, rank).await?;
        leaf.run_of(rank)
            .and_then(|(ranks, held)| leaf.values.get(column, held + (rank - ranks.start)))
            .ok_or_else(|| no_value(column, rank))
    }

    /// Among `ranks`, a run of the valued terms of one section of `column`:
    /// the rank of the first whose value is not `below`, the run's end
    /// when every one's is. `below` holds for the values of the run's first
    /// terms and for none after them. The windows' bounds are asked first:
    /// a window's first and last term give their values with no read
    /// ([`search_bounds`]), so the answer is read off them or lies among
    /// one window's rows, whose leaves alone are read.
    async fn first_value_not(
        &self,
        column: ValueColumn,
        ranks: Range<usize>,
        below: &(impl Fn(TermValue) -> bool + Sync),
    ) -> Result<usize> {
        // A bound in the run is a valued term of the section, so its key
        // holds the value its row has in the column.
        let bound = |term: &[u8]| match TermKey::of(trusted_str(term)).value() {
            Some(value) if below(value) => Ordering::Less,
            _ => Ordering::Greater,
        };
        match search_bounds(self, ranks, bound) {
            Bounded::Answered(Ok(rank) | Err(rank)) => Ok(rank),
            Bounded::Inside { w, rows } => {
                let (start, _) = self.extent(w);
                self.first_in_leaves(column, start + rows.start..start + rows.end, below)
                    .await
            }
        }
    }

    /// [`first_value_not`](Self::first_value_not) by the leaves alone: the
    /// leaf holding the middle of the run is read and its rows of the run
    /// searched, and where every one of them is on one side of the answer
    /// the run is cut there, so a run in one leaf reads that leaf and a run
    /// in several a bisection of them.
    async fn first_in_leaves(
        &self,
        column: ValueColumn,
        ranks: Range<usize>,
        below: &(impl Fn(TermValue) -> bool + Sync),
    ) -> Result<usize> {
        let (mut lo, mut hi) = (ranks.start, ranks.end);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let leaf = self.value_leaf(column, mid).await?;
            let (run, held) = leaf.run_of(mid).ok_or_else(|| no_value(column, mid))?;
            let part = lo.max(run.start)..hi.min(run.end);
            let at = |rank: usize| held + (rank - run.start);
            let values = at(part.start)..at(part.end);
            let first = leaf.values.first_not(column, values.clone(), below);
            let first = part.start + (first - values.start);
            if first == part.start && part.start > lo {
                hi = part.start;
            } else if first == part.end && part.end < hi {
                lo = part.end;
            } else {
                return Ok(first);
            }
        }
        Ok(lo)
    }

    /// Among `ranks`, a run of one window's valued terms of one section of
    /// `value`'s column, which ascend: the run of those of `value`, and no
    /// rank, where it would stand, when none is. `-0.0` equals `0.0`, as in
    /// the dictionary's order.
    pub(super) async fn equal_values(
        &self,
        ranks: Range<usize>,
        value: TermValue,
    ) -> Result<Range<usize>> {
        let (column, bits) = (value.column(), value.order_bits());
        let lower = |held: TermValue| held.order_bits() < bits;
        let first = self.first_in_leaves(column, ranks.clone(), &lower).await?;
        let equal = |held: TermValue| held.order_bits() == bits;
        let past = self
            .first_in_leaves(column, first..ranks.end, &equal)
            .await?;
        Ok(first..past)
    }
}

impl FileBackedDict {
    /// `TermDictionary::values_of_codes` over the file: every code is
    /// checked and placed in its leaf before a leaf is read, then the leaves
    /// that hold a value are taken once each, the kept ones and the reads of
    /// the others overlapped. A leaf is let go once its values are copied
    /// out, so a call holds no more of them than it reads at once, however
    /// many it asks for.
    pub(crate) async fn values_of_codes(
        &self,
        column: ValueColumn,
        codes: &[TermCode],
    ) -> Result<CodeValues> {
        let inner = &*self.0;
        let located = inner.located_values(column, codes)?;
        let mut rows = CodeValuesBuilder::nulls(column, codes.len(), inner.values.decimal);
        if located.is_empty() {
            return Ok(rows.finish());
        }
        // The leaves the values fall in.
        let (lo, hi) = located.iter().fold((usize::MAX, 0), |(lo, hi), &(at, _)| {
            (lo.min(at), hi.max(at + 1))
        });
        let grouped = Grouped::by_part(&located, lo..hi);
        let mut leaves = inner.value_leaves(column, grouped.parts());
        // Each position of a leaf beside its value's index there; one
        // buffer, carried from leaf to leaf.
        let mut placed: Vec<(usize, usize)> = Vec::new();
        while let Some((at, leaf)) = leaves.try_next().await? {
            // The run of the position before, which a rank inside it needs
            // no search for.
            let (mut run, mut held) = (0..0, 0);
            for &position in grouped.positions(at) {
                let rank = inner.rank_of_valued(codes[position]);
                if !run.contains(&rank) {
                    (run, held) = leaf.run_of(rank).ok_or_else(|| no_value(column, rank))?;
                }
                placed.push((position, held + (rank - run.start)));
            }
            rows.put_each(&leaf.values, placed.drain(..));
        }
        Ok(rows.finish())
    }

    /// `TermDictionary::values_of_range` over the file, by the steps of
    /// [`values_of_codes`](Self::values_of_codes): the range is checked and
    /// its values placed in their leaves before a leaf is read, each leaf
    /// is taken once, whatever sections it holds, and let go once its values
    /// are copied out.
    pub(crate) async fn values_of_range(
        &self,
        column: ValueColumn,
        codes: Range<TermCode>,
    ) -> Result<CodeValues> {
        let inner = &*self.0;
        let len = check_range(&inner.sections, &codes)?;
        let located = inner.located_runs(column, codes.clone())?;
        let mut rows = CodeValuesBuilder::nulls(column, len, inner.values.decimal);
        // The rank of the first row.
        let first = inner.code_space.ranks_of(codes).start;
        let mut parts: Vec<usize> = located.iter().map(|&(at, _)| at).collect();
        parts.dedup();
        let mut leaves = inner.value_leaves(column, parts.into_iter());
        let mut runs = located.iter().peekable();
        while let Some((at, leaf)) = leaves.try_next().await? {
            while let Some((_, ranks)) = runs.next_if(|(part, _)| *part == at) {
                // One section's rows in one leaf are inside one run of it.
                let (run, held) = leaf
                    .run_of(ranks.start)
                    .ok_or_else(|| no_value(column, ranks.start))?;
                let held = held + (ranks.start - run.start);
                rows.put_run(ranks.start - first, &leaf.values, held..held + ranks.len());
            }
        }
        Ok(rows.finish())
    }
}

impl VerdictReads for FileBackedDict {
    async fn value_of(&self, section: &TypeSection<'_>, code: TermCode) -> Result<TermValue> {
        let column = column_of(section, &(code..code + 1))?;
        let ranks = self.0.code_space.ranks_of(code..code + 1);
        self.0.value_at(column, ranks.start).await
    }

    async fn first_not(
        &self,
        section: &TypeSection<'_>,
        codes: Range<TermCode>,
        below: impl Fn(TermValue) -> bool + Send + Sync,
    ) -> Result<TermCode> {
        if codes.is_empty() {
            return Ok(codes.start);
        }
        let column = column_of(section, &codes)?;
        let code_space = self.0.code_space;
        let ranks = code_space.ranks_of(codes);
        let first = self.0.first_value_not(column, ranks, &below).await?;
        Ok(code_space.code_at(first))
    }

    async fn iri_prefix_codes(&self, prefix: &str) -> Result<Option<Range<TermCode>>> {
        if !self.bracketed_iris() {
            return Ok(None);
        }
        // The prefix holds no `>`, so it names one run of the IRIs.
        self.prefix_range(&format!("<{prefix}")).await.map(Some)
    }
}
