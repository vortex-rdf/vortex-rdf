//! [`Keep`]: a view narrowed to the rows whose code in one column is in a
//! set or range, the restriction a `VALUES` block or a `FILTER` on a term
//! predicate pushes below a pattern. Windows (`LIMIT`/`OFFSET`) are in
//! `query/window.rs`, the capped counts behind `ASK` in `read/count.rs`.
//!
//! A keep is a derived view that composes with
//! [`match_pattern`](VortexRdfStore::match_pattern) in either order and reads
//! through the same paths (`size`, `code_columns_gathered`, `quads`). Keeps
//! apply after the pattern and never as scan expressions: in memory
//! (`memory/`) as a binary search inside a sorted run or a pass over the
//! column's selected rows, on file (`file.rs`) as the located runs of a sorted
//! subject column or else one pass over the view's splits, the column read at
//! the rows the pending filter leaves. A served view's keep stays served,
//! but for a subject set located in the base (`query/served/keep.rs`), as a
//! by-reference view's whole run, its ids unread, is kept too
//! (`subjects.rs`); its keeps on the other slots wait, the ids still
//! unread, for a read to run them on the located run of its pattern, as a
//! probe's keeps are run, but on a file run few enough rows for point reads,
//! which keep them when called (`reference.rs`). Every
//! keep on a view that locates its rows by binary search searches through one
//! handle, whichever backend holds the column ([`SortedColumn`]), and every
//! rule that weighs a lookup against the pass, or a located run's listing
//! against its test, is the keep planner's (`query/planner`).
//! A [`Probe`](crate::Probe)'s keeps are applied to the located run of its
//! pattern where one answers it (`query/located/keep.rs`), through the
//! run's own columns.
//!
//! A keep only a pass over a view's rows answers waits on the view
//! (`pending.rs`), no row tested, while one a search, a location or point
//! reads answer narrows its rows at once, beneath any keep waiting; on a
//! served view a subject set kept behind a waiting keep waits too, so its
//! rows stay in the index's order. A window of the view runs the waiting
//! keeps only as far as its last row, a capped count only until it reaches
//! its cap, in one pass that stops there, as a probe's keeps are passed: an
//! unserved view's in base order, a served one's in the index's order, a
//! run whose graph is checked, or whose rows on file are found, only as far
//! as the pass reaches (`query/served/keep.rs`). Any other read runs them
//! over every row first, once for the view and its clones, as does a
//! window's or count's pass that keeps fewer rows than it reaches for. A
//! by-reference view's keep on `p`, `o` or `g` that no point reads answer
//! waits too, and its reads run on its pattern's located run in place of
//! the pass over the run's ids where that costs less: a window or capped
//! count walks it, and a read of every row takes it where it lists a set
//! or tests nothing at its rows by row id. A small file run whose ids the
//! point reads read passes over them where its run would test every keep
//! at every row (`reference.rs`).

#[cfg(feature = "file-io")]
mod file;
mod listed;
mod memory;
mod pending;
mod reference;
mod sorted;
mod subjects;
mod zones;

pub(in crate::store) use pending::PendingKeeps;
pub(in crate::store::query) use sorted::SortedColumn;
pub(in crate::store::query) use zones::keeps_zone_set;

use std::ops::Range;

use vortex_buffer::Buffer;

use crate::error::Result;
use crate::store::Backend;
use crate::store::VortexRdfStore;
use crate::store::query::served::Served;
#[cfg(feature = "file-io")]
use crate::store::scan::file_keeps::ChunkTest;
use crate::store::schema::{QuadColumn, TermCode};

/// Which term codes a [`keep`](VortexRdfStore::keep) admits in a column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Keep {
    /// Any of these codes; ascending and unique, as [`Keep::set`] builds
    /// them.
    Set(Buffer<TermCode>),
    /// Any code in the half-open range `lo..hi`. Codes rank the dictionary's
    /// spellings in byte order, so a term kind or an IRI namespace is one
    /// such range (see `DictReader::prefix_range`).
    Range(TermCode, TermCode),
}

impl Keep {
    /// The keep admitting exactly `codes` (any order, repeats folded).
    pub fn set(codes: impl IntoIterator<Item = TermCode>) -> Self {
        let mut codes: Vec<TermCode> = codes.into_iter().collect();
        codes.sort_unstable();
        codes.dedup();
        Keep::Set(Buffer::from(codes))
    }

    /// The keep admitting every code in `range`.
    pub fn range(range: Range<TermCode>) -> Self {
        Keep::Range(range.start, range.end.max(range.start))
    }

    /// Whether the keep admits no code at all.
    pub fn is_empty(&self) -> bool {
        match self {
            Keep::Set(codes) => codes.is_empty(),
            Keep::Range(lo, hi) => hi <= lo,
        }
    }

    /// Whether `code` is admitted.
    pub fn admits(&self, code: TermCode) -> bool {
        match self {
            Keep::Set(codes) => codes.as_slice().binary_search(&code).is_ok(),
            Keep::Range(lo, hi) => (*lo..*hi).contains(&code),
        }
    }

    /// The keep compiled for a row loop over at most `rows` rows.
    pub(in crate::store::query) fn test(&self, rows: usize) -> KeepTest {
        match self {
            Keep::Range(lo, hi) => KeepTest::Range(*lo, *hi),
            Keep::Set(set) => {
                let codes = set.as_slice();
                let (Some(&lo), Some(&hi)) = (codes.first(), codes.last()) else {
                    return KeepTest::Range(0, 0);
                };
                // A bitmap, a bit per code of the span, while the span is
                // within 8 bits per member or within the rows' cap
                // ([`bitmap_span_cap`]), whichever is wider. A span wider
                // than a `usize` (on a 32-bit target) takes the sorted test,
                // not a wrapped bitmap.
                let widest = codes.len().saturating_mul(8).max(bitmap_span_cap(rows));
                let span = usize::try_from(hi - lo).ok().filter(|&span| span < widest);
                match span {
                    Some(span) => {
                        let mut bits = vec![0u64; (span + 1).div_ceil(64)];
                        for &code in codes {
                            // At most `span`, so it fits a `usize`.
                            let bit = (code - lo) as usize;
                            bits[bit / 64] |= 1u64 << (bit % 64);
                        }
                        KeepTest::Bitmap { lo, hi, bits }
                    }
                    None => KeepTest::Sorted(set.clone()),
                }
            }
        }
    }

    /// The keep as a test of chunks of term codes ([`ChunkTest`]) holding at
    /// most `rows` rows between them: a range by Vortex's `between` kernel
    /// over the chunk as it is encoded, a set over the decoded codes, each
    /// tested as [`test`](Self::test) does.
    #[cfg(feature = "file-io")]
    fn chunk_test(&self, rows: usize) -> ChunkTest {
        use std::sync::Arc;

        use vortex_array::arrays::{BoolArray, PrimitiveArray};
        use vortex_buffer::BitBuffer;
        use vortex_expr::{ArrayExprExt as _, lit, root};
        use vortex_functions::between::{BetweenOptions, StrictComparison};
        use vortex_functions::expr::between;
        use vortex_mask::Mask;

        match self {
            Keep::Range(lo, hi) => {
                let expr = if hi <= lo {
                    lit(false)
                } else {
                    let inclusive = BetweenOptions {
                        lower_strict: StrictComparison::NonStrict,
                        upper_strict: StrictComparison::NonStrict,
                    };
                    between(root(), lit(*lo), lit(*hi - 1), inclusive)
                };
                Arc::new(move |chunk, ctx| {
                    let admitted = chunk.apply(&expr)?.execute::<BoolArray>(ctx)?;
                    Ok(Mask::from_buffer(admitted.into_bit_buffer()))
                })
            }
            Keep::Set(_) => {
                let test = self.test(rows);
                Arc::new(move |chunk, ctx| {
                    let codes = chunk.execute::<PrimitiveArray>(ctx)?;
                    let codes = codes.as_slice::<TermCode>();
                    Ok(Mask::from_buffer(BitBuffer::collect_bool(
                        codes.len(),
                        |i| test.admits(codes[i]),
                    )))
                })
            }
        }
    }
}

impl From<Buffer<TermCode>> for Keep {
    /// The keep admitting exactly `codes`: a buffer that is already ascending
    /// and unique becomes the set as it stands, shared rather than copied;
    /// any other is sorted with its repeats folded ([`ascending_unique`]).
    fn from(codes: Buffer<TermCode>) -> Self {
        Keep::Set(ascending_unique(codes))
    }
}

/// `codes` ascending and unique, as [`Keep::set`] leaves a set's codes: the
/// buffer as it stands, shared rather than copied, where it already is;
/// else its codes sorted with repeats folded.
fn ascending_unique(codes: Buffer<TermCode>) -> Buffer<TermCode> {
    if codes.windows(2).all(|pair| pair[0] < pair[1]) {
        return codes;
    }
    let mut codes = codes.as_slice().to_vec();
    codes.sort_unstable();
    codes.dedup();
    Buffer::from(codes)
}

/// The widest code span a set's test takes as a bitmap whatever the set's
/// size: 2^23 codes, a bitmap of 1 MiB. A wider span takes one only while it
/// is within 8 bits per member, so a few codes spread over a large
/// dictionary are binary-searched rather than given a bitmap the size of the
/// dictionary.
const BITMAP_SPAN_FLOOR: usize = 1 << 23;

/// The codes of span a set's bitmap may cover per row it tests, past 8 bits
/// per member: 256 bits, 32 bytes, so zeroing the bitmap costs a row less
/// than one step of the binary search it replaces.
const BITMAP_SPAN_PER_ROW: usize = 256;

/// The widest span a set of any size takes as a bitmap when it tests `rows`
/// rows: [`BITMAP_SPAN_PER_ROW`] codes per row, up to [`BITMAP_SPAN_FLOOR`].
/// A few rows keep a sparse set's binary search rather than pay for a bitmap
/// many times their size.
fn bitmap_span_cap(rows: usize) -> usize {
    rows.saturating_mul(BITMAP_SPAN_PER_ROW)
        .min(BITMAP_SPAN_FLOOR)
}

/// A [`Keep`] as a per-row test: a range compare, a bitmap over a set's span
/// (see [`bitmap_span_cap`]), or a binary search of a set too sparse for
/// one.
pub(in crate::store::query) enum KeepTest {
    Range(TermCode, TermCode),
    Bitmap {
        lo: TermCode,
        hi: TermCode,
        bits: Vec<u64>,
    },
    Sorted(Buffer<TermCode>),
}

impl KeepTest {
    /// Whether the keep admits `code`. A range, and a bitmap's span, bound
    /// the code with one unsigned compare of its offset from `lo` (a code
    /// below `lo` wraps past any span), not one compare a side: where codes
    /// fall either side of a narrow span in no order, as a subject's do in
    /// a run sorted by object, the branch on each side is taken at random.
    #[inline]
    pub(in crate::store::query) fn admits(&self, code: TermCode) -> bool {
        match self {
            KeepTest::Range(lo, hi) => in_range(*lo, *hi)(code),
            KeepTest::Bitmap { lo, hi, bits } => in_bitmap(*lo, *hi, bits)(code),
            KeepTest::Sorted(codes) => in_set(codes)(code),
        }
    }

    /// Narrows `items` in place to those whose code (`code_of` an item's
    /// index and the item) the keep admits, in order. The test's kind is
    /// matched once, not at every item, so each kind's loop holds its
    /// bounds rather than reading the test again at every item.
    pub(in crate::store::query) fn retain<T: Copy>(
        &self,
        items: &mut Vec<T>,
        code_of: impl Fn(usize, T) -> TermCode,
    ) {
        match self {
            KeepTest::Range(lo, hi) => retain_admitted(items, code_of, in_range(*lo, *hi)),
            KeepTest::Bitmap { lo, hi, bits } => {
                retain_admitted(items, code_of, in_bitmap(*lo, *hi, bits))
            }
            KeepTest::Sorted(codes) => retain_admitted(items, code_of, in_set(codes)),
        }
    }
}

/// A range's test ([`KeepTest::admits`]).
#[inline]
fn in_range(lo: TermCode, hi: TermCode) -> impl Fn(TermCode) -> bool {
    let width = hi.saturating_sub(lo);
    move |code| code.wrapping_sub(lo) < width
}

/// A bitmap's test over the span `lo..=hi` ([`KeepTest::admits`]).
#[inline]
fn in_bitmap(lo: TermCode, hi: TermCode, bits: &[u64]) -> impl Fn(TermCode) -> bool + '_ {
    let width = hi - lo;
    move |code| {
        let offset = code.wrapping_sub(lo);
        if offset > width {
            return false;
        }
        // `offset <= hi - lo`, a span the bitmap was sized for.
        let bit = offset as usize;
        bits[bit / 64] & (1u64 << (bit % 64)) != 0
    }
}

/// A sorted set's test, a binary search ([`KeepTest::admits`]).
#[inline]
fn in_set(codes: &Buffer<TermCode>) -> impl Fn(TermCode) -> bool + '_ {
    let codes = codes.as_slice();
    move |code| codes.binary_search(&code).is_ok()
}

/// [`KeepTest::retain`] by one kind's test, `admits`: a plain loop over the
/// items, which a filtering iterator's collect is not always compiled to.
#[inline]
fn retain_admitted<T: Copy>(
    items: &mut Vec<T>,
    code_of: impl Fn(usize, T) -> TermCode,
    admits: impl Fn(TermCode) -> bool,
) {
    let mut kept = 0;
    for at in 0..items.len() {
        let item = items[at];
        if admits(code_of(at, item)) {
            items[kept] = item;
            kept += 1;
        }
    }
    items.truncate(kept);
}

impl VortexRdfStore {
    /// Narrow this view to the rows whose code in `column` the keep admits
    /// (the rows a `VALUES` block or a term predicate selects; see
    /// `DictReader::filter_codes`), inside the store rather than over
    /// gathered columns. Composes with [`match_pattern`] in either order and
    /// reads through the same paths; an empty keep is the empty view.
    ///
    /// Requires the Dictionary layout (codes are the store's vocabulary only
    /// then, as for [`dict_reader`](Self::dict_reader)); anything else is an
    /// `InvalidOperation` error.
    ///
    /// A keep that only a pass over the view's rows answers waits on the
    /// view, none of its rows tested (a pending view's deferred row ids
    /// still materialize first, as below): the view `keep` returns holds it,
    /// and a later keep that a binary search, a location or point reads
    /// answer narrows the rows beneath it at once, so the kept rows are those
    /// the keeps leave run when called, in the same order (base order, or a
    /// served view's index's order). A [`window`](Self::window) of the view
    /// runs the waiting keeps only as far as its last row, and a
    /// [`size_capped`](Self::size_capped) count only until it reaches its
    /// cap, in one pass over the rows in that order that stops there; any
    /// other read, and a partition into more than one view, runs them over
    /// every row first, in the order given, once for the view and its
    /// clones, as does a window's or count's pass that keeps fewer rows than
    /// it reaches for. Until then [`view_statistics`](Self::view_statistics)
    /// bounds the rows by those before the keeps, with `pending_filter` set.
    /// On a served view a subject set kept behind a waiting keep waits too,
    /// rather than being located in the base, and in memory a keep on a
    /// column no probe of the serving component reads runs when called, the
    /// keeps waiting before it with it. A set of at least 128 codes the
    /// binary search below answers, kept of a served view's whole run behind
    /// no column pinned past a free one, with no keep waiting before it,
    /// waits too: a window or capped count stops its searches once they have
    /// found the rows it reaches, the kept rows' first, any other read runs
    /// them over every code, as above, and a later keep runs them first, as
    /// they ran when called. The paths below are those a keep takes when it
    /// runs.
    ///
    /// In memory the keep is a binary search when the selected rows are a
    /// run of the sorted base that `column` orders (a bound prefix of the
    /// `(s, p, o, g)` order, as a subject-bound match leaves, or every row of
    /// a base sorted by subject for a keep on `s`), or when it is a keep on
    /// `s` of a base sorted by subject over an id list (the admitted runs are
    /// found in the whole base and intersected with the ids), else one pass over the
    /// column's selected rows: read in place from a canonical column, else a
    /// piece of a chunk at a time, decoded and compared where the selected
    /// rows are dense and read through the column's probe where they are
    /// sparse or few. A match's compare left pending is narrowed by
    /// that binary search to the rows it admits, and stays pending over them
    /// (compared at once where they fit one piece), as a file view's pending
    /// filter does; any other keep compares it first. On file, a keep on
    /// the subject column of a store sorted by it is located: the rows it
    /// admits are runs of that column, found in the mapped leaf metadata and
    /// intersected with the view's rows, so nothing is read and a pending
    /// filter stays pending (a set of more than one code per sixteen rows of
    /// the view streams instead). In memory and on file alike, a set on `p`
    /// or `o` that neither a search nor a location answers is listed from
    /// that slot's own index (`query/keep/listed.rs`) where its codes and the
    /// rows they list between them cost less than the pass: each code's run
    /// cut to the view's first to last row, the runs merged by row id and
    /// intersected with the view's rows, a pending compare or filter left
    /// pending over them. Any other keep on file is one pass over the splits
    /// the view's rows touch: each evaluates the view's pending filter, reads
    /// the column at the rows it left and tests them (a range by Vortex's
    /// `between` kernel, a set against the decoded codes), never as a scan
    /// expression. A view a by-copy index serves is kept in its index's order
    /// and stays served, the kept rows read off the index: a keep on a column
    /// the view's terms pin is answered by its code; one on the column the
    /// view's run is sorted by (the object of `?p??`, the subject of `?po?`
    /// and `??o?`) by binary search of the run, a range or a set small
    /// against the view; any other keep tests the view's rows in the index's
    /// order (on file an unlocated run's rows are found by row index first,
    /// a window's or capped count's pass finding them only as far as it
    /// reaches). A small subject set of a whole `?p??` or `?p?g` view, whose
    /// run sorts the subject behind the object, is located in the
    /// subject-sorted base instead, and kept as a view on the base, read in
    /// base order: finding its rows in the index would cost a search a row.
    /// A window, partition, keep or chained match of such a view tests its
    /// rows. In memory that pass reads the column through the serving
    /// component's probe; a column none reads (an encoding the probes
    /// decline) is kept as an unserved view is, in base order. A small
    /// subject set of a by-reference index's whole run (`?p??`, `??o?`),
    /// whose ids the match leaves unread, is located in the base the same
    /// way, none of the run's ids read, and a keep on its `p`, `o` or `g` (of
    /// a pattern binding no subject) waits with them unread, but on file
    /// where the run counts few enough rows to read point by point (at most
    /// 4,096), as a small selection's keep is read: such a keep reads the
    /// run's ids and is kept when called, where waiting it would walk the run
    /// again for every window, or else waits, its reads passing over the ids
    /// read where the run would test every keep at every row. A read of every
    /// row runs the waiting keeps on the pattern's located run, as a probe's
    /// keeps run, where that run lists a set on the other reference slot from
    /// that slot's own index (its codes and rows costing less than the run's
    /// test) or tests nothing at its rows by row id (a keep on a slot the
    /// pattern binds decided by its code, and no bound slot checked by row
    /// id); otherwise it passes over the run's ids. A window
    /// or capped count walks that run only to its last row, as a probe's
    /// window does; where the run declines, the keeps are looked up, then
    /// passed, as they would have been when called, and no later read of the
    /// view or its clones asks the run again. Any other pending view's
    /// deferred row ids (a narrower run, a larger set of subjects, a keep on
    /// another column of a pattern binding the subject) materialize first.
    ///
    /// [`match_pattern`]: Self::match_pattern
    pub async fn keep(&self, column: QuadColumn, keep: &Keep) -> Result<Self> {
        self.ensure_code_view("keep")?;
        if keep.is_empty() {
            return Ok(self.empty_view());
        }
        if let Some(all) = self.settled_by_bounds(column, keep) {
            return Ok(if all { self.clone() } else { self.empty_view() });
        }
        // Waiting keeps a read has run over every row: keep their run.
        if let Some(run) = self.resolved_if_run() {
            return Box::pin(run.keep(column, keep)).await;
        }
        // A search waiting for the view's read runs first, over every code,
        // as it ran when called, and its run is kept for the view and its
        // clones: this keep narrows the rows it finds.
        if self.has_waiting_search() {
            let run = Box::pin(self.resolved()).await?;
            return Box::pin(run.keep(column, keep)).await;
        }
        // A served view's search that finds the kept rows in order waits for
        // the view's read, which may stop it at the rows it reaches.
        if !self.has_pending_keeps() && self.served_search_waits(column, keep) {
            return Ok(self.with_waiting_search(column, keep));
        }
        // A keep no pass answers runs now, on the rows before the waiting
        // keeps, and its view carries them; any other keep waits with them.
        let unkept = self.without_pending_keeps();
        // A subject set of a run whose ids are unread, located in the base.
        if let Some(kept) = unkept.located_keep(column, keep).await? {
            return Ok(self.carrying_pending_keeps(kept));
        }
        // A keep on another slot of a by-reference run waits, the run's ids
        // unread, for a read to run it on the pattern's located run; on
        // file, a run few enough to read point by point is kept now.
        if column != QuadColumn::S && unkept.run_pattern().is_some() && !unkept.read_by_points()? {
            return Ok(self.with_pending_keep(column, keep));
        }
        let first = !self.has_pending_keeps();
        if let Some(kept) = unkept
            .keep_without_pass(column, keep, first, usize::MAX)
            .await?
        {
            return Ok(self.carrying_pending_keeps(kept));
        }
        // A served pass in memory reads the column through a probe of the
        // component: a column none reads is kept now, on the keeps' run.
        if Served::of(&self.quads).is_some_and(|served| !served.passes(column)) {
            return self.resolved().await?.keep_now(column, keep).await;
        }
        Ok(self.with_pending_keep(column, keep))
    }

    /// [`keep`](Self::keep) for several columns at once, applied in the order
    /// given (each over the previous one's result). The keeps only a pass
    /// answers wait together, and a window or capped count of the view tests
    /// them all in one pass that stops at its last row.
    pub async fn keep_many(&self, keeps: &[(QuadColumn, Keep)]) -> Result<Self> {
        let mut view = self.clone();
        for (column, keep) in keeps {
            view = view.keep(*column, keep).await?;
        }
        Ok(view)
    }

    /// The keep of this view, which no keep waits on, run when called: a
    /// served view's served too, in the index's order, or a subject set
    /// located in the base, in base order; any other view's searched, located
    /// or passed over its rows, in base order.
    async fn keep_now(&self, column: QuadColumn, keep: &Keep) -> Result<Self> {
        self.ensure_code_view("keep")?;
        if keep.is_empty() {
            return Ok(self.empty_view());
        }
        if let Some(all) = self.settled_by_bounds(column, keep) {
            return Ok(if all { self.clone() } else { self.empty_view() });
        }
        // A served view's keep: served too, in the index's order, or a
        // subject set located in the base, in base order.
        if let Some(kept) = self.served_keep(column, keep).await? {
            return Ok(kept);
        }
        // A subject set of a run whose ids are unread, located in the base.
        if let Some(kept) = self.located_keep(column, keep).await? {
            return Ok(kept);
        }
        match &self.quads.backend {
            Backend::InMemory(memory) => self.keep_in_memory(memory, column, keep).await,
            #[cfg(feature = "file-io")]
            Backend::File(base) => self.keep_file(base, column, keep).await,
        }
    }

    /// [`keep_now`](Self::keep_now) for several columns at once, applied in
    /// the order given (each over the previous one's result).
    async fn keep_many_now(&self, keeps: &[(QuadColumn, Keep)]) -> Result<Self> {
        let mut view = self.clone();
        for (column, keep) in keeps {
            view = view.keep_now(*column, keep).await?;
        }
        Ok(view)
    }

    /// [`keep_many`](Self::keep_many) for a probe's read that takes only the
    /// kept view's first `reach` rows (a window's `offset + limit`, a capped
    /// count's cap; `usize::MAX`: every row): the view it returns holds those
    /// rows, the kept view's first, and those past them a lookup found, or,
    /// where a served view's in-memory column has no probe for the pass,
    /// every kept row ([`passed`](Self::passed)), for the reader to cut. A
    /// read of every row runs the keeps when called
    /// ([`keep_many_now`](Self::keep_many_now)). Any other takes first the
    /// keeps answered without a pass over the view's rows, in order (a
    /// subject set of a run whose ids are unread located in the base, as
    /// [`keep`](Self::keep) locates it, else
    /// [`keep_without_pass`](Self::keep_without_pass); a served view's
    /// subjects located only while no pass keep is before them), the last,
    /// with no pass keep before it, found only as far as the code whose rows
    /// reach `reach` where its lookup finds them in order, then every other
    /// keep in one pass over its rows, which stops once `reach` rows are
    /// kept ([`passed`](Self::passed)); a reach of no row reads nothing. The
    /// pass runs in the order of the view the lookups leave (base order, or
    /// a served view's index's order), so its first `reach` rows are those
    /// the pass stops at.
    pub(in crate::store::query) async fn keep_reaching(
        &self,
        keeps: &[(QuadColumn, Keep)],
        reach: usize,
    ) -> Result<Self> {
        if reach == usize::MAX {
            return self.keep_many_now(keeps).await;
        }
        self.ensure_code_view("keep")?;
        // A read of no row keeps none, so it reads nothing.
        if reach == 0 {
            return Ok(self.empty_view());
        }
        let mut view = self.clone();
        let mut passes: Vec<(QuadColumn, &Keep)> = Vec::new();
        for (i, (column, keep)) in keeps.iter().enumerate() {
            if keep.is_empty() {
                return Ok(self.empty_view());
            }
            match view.settled_by_bounds(*column, keep) {
                Some(true) => continue,
                Some(false) => return Ok(self.empty_view()),
                None => {}
            }
            // A subject set of a run whose ids are unread, located in the
            // base as `keep` locates it.
            if let Some(kept) = view.located_keep(*column, keep).await? {
                view = kept;
                continue;
            }
            // The last keep's lookup, no keep left to a pass before it, finds
            // rows nothing narrows after it, the kept view's: it may stop at
            // the reach.
            let last = i + 1 == keeps.len() && passes.is_empty();
            let bound = if last { reach } else { usize::MAX };
            match view
                .keep_without_pass(*column, keep, passes.is_empty(), bound)
                .await?
            {
                Some(kept) => view = kept,
                None => passes.push((*column, keep)),
            }
        }
        if passes.is_empty() {
            return Ok(view);
        }
        view.passed(&passes, reach).await
    }

    /// The keep of this view where no pass over its rows answers it: a
    /// served view's pinned code, a search of its run, or, `first` (no keep
    /// a pass answers before it), its subjects located in the base, which
    /// stop at `reach` kept rows where they find them in order
    /// ([`served_keep_without_pass`](Self::served_keep_without_pass)); an
    /// unserved view's searched or located in the sorted base, or on file
    /// read point by point at a small selection, every kept row found.
    /// `None` where only a pass answers it.
    async fn keep_without_pass(
        &self,
        column: QuadColumn,
        keep: &Keep,
        first: bool,
        reach: usize,
    ) -> Result<Option<Self>> {
        if Served::of(&self.quads).is_some() {
            return self
                .served_keep_without_pass(column, keep, first, reach)
                .await;
        }
        match &self.quads.backend {
            Backend::InMemory(memory) => {
                self.keep_without_pass_in_memory(memory, column, keep).await
            }
            #[cfg(feature = "file-io")]
            Backend::File(base) => self.keep_without_pass_file(base, column, keep).await,
        }
    }

    /// The rows of this view that every keep of `passes` admits, by one pass
    /// over them that stops once `reach` are kept: the first `reach` of
    /// them, every one for `usize::MAX`. A served view's are passed in the
    /// index's order and stay served
    /// ([`served_passed`](Self::served_passed)); where an in-memory column
    /// has no probe for that pass, its keeps run over every row, in order,
    /// as [`keep_now`](Self::keep_now) runs them. Any other view's are
    /// passed in base order.
    async fn passed(&self, passes: &[(QuadColumn, &Keep)], reach: usize) -> Result<Self> {
        if Served::of(&self.quads).is_some() {
            if let Some(kept) = self.served_passed(passes, reach).await? {
                return Ok(kept);
            }
            let mut view = self.clone();
            for (column, keep) in passes {
                view = view.keep_now(*column, keep).await?;
            }
            return Ok(view);
        }
        match &self.quads.backend {
            Backend::InMemory(memory) => self.passed_in_memory(memory, passes, reach),
            #[cfg(feature = "file-io")]
            Backend::File(base) => self.passed_file(base, passes, reach).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The keep futures are `Send`, so a binding layer can await a keep on
    /// its runtime's workers.
    #[test]
    fn keep_futures_are_send() {
        fn assert_send<T: Send>(_: &T) {}
        fn check(view: &VortexRdfStore, keep: &Keep, keeps: &[(QuadColumn, Keep)]) {
            let fut = view.keep(QuadColumn::S, keep);
            assert_send(&fut);
            let fut = view.keep_many(keeps);
            assert_send(&fut);
        }
        let _ = check;
    }

    #[test]
    fn keep_set_sorts_and_dedups() {
        let keep = Keep::set([5, 1, 3, 3, 1]);
        assert_eq!(keep, Keep::Set(Buffer::from(vec![1u64, 3, 5])));
        assert!(keep.admits(3) && !keep.admits(4));
        assert!(Keep::set([]).is_empty());
        assert!(Keep::range(4..4).is_empty());
        let (lo, hi) = (9, 4);
        assert!(Keep::range(lo..hi).is_empty());
        assert!(Keep::range(2..5).admits(4) && !Keep::range(2..5).admits(5));
    }

    #[test]
    fn keep_from_a_buffer_shares_a_sorted_one_and_sorts_any_other() {
        let sorted = Buffer::from(vec![1u64, 3, 5]);
        let Keep::Set(shared) = Keep::from(sorted.clone()) else {
            panic!("a code buffer is a set keep");
        };
        assert_eq!(
            shared.as_ptr(),
            sorted.as_ptr(),
            "the sorted buffer was copied"
        );
        // Out of order, or ascending with a repeat: sorted and folded.
        for codes in [vec![5u64, 1, 3, 3, 1], vec![1, 3, 3, 5]] {
            assert_eq!(Keep::from(Buffer::from(codes)), Keep::Set(sorted.clone()));
        }
        assert!(Keep::from(Buffer::<TermCode>::empty()).is_empty());
    }

    #[test]
    fn keep_test_matches_admits() {
        let dense = Keep::set((100..140).step_by(3));
        // Three codes over a span within the bitmap floor, and over one past
        // it, where three codes are far from 8 bits per member.
        let spread = Keep::set([1, 1_000, 1_000_000]);
        let far = BITMAP_SPAN_FLOOR as TermCode + 2;
        let sparse = Keep::set([1, 1_000, far]);
        let range = Keep::range(10..20);
        // A set of one code, a bitmap of no span, at either end of the
        // codes; a range up to the last code; one built reversed, empty.
        let one = Keep::set([500]);
        let first = Keep::set([0]);
        let last = Keep::set([TermCode::MAX]);
        let widest = Keep::range(1..TermCode::MAX);
        let reversed = Keep::Range(20, 10);
        let rows = usize::MAX;
        for keep in [
            &dense, &spread, &sparse, &range, &one, &first, &last, &widest, &reversed,
        ] {
            let test = keep.test(rows);
            let edges = [
                999_999,
                1_000_000,
                1_000_001,
                far - 1,
                far,
                far + 1,
                TermCode::MAX - 1,
                TermCode::MAX,
            ];
            let codes: Vec<TermCode> = (0..1_100).chain(edges).collect();
            for &code in &codes {
                assert_eq!(test.admits(code), keep.admits(code), "{keep:?} at {code}");
            }
            // Narrowing a list, by each kind's own loop: to the items whose
            // codes `admits` admits, in order, given by item or by index.
            let mut kept = codes.clone();
            test.retain(&mut kept, |_, code| code);
            let admitted: Vec<TermCode> =
                codes.iter().copied().filter(|&c| keep.admits(c)).collect();
            assert_eq!(kept, admitted, "{keep:?}");
            let mut at: Vec<usize> = (0..codes.len()).rev().collect();
            test.retain(&mut at, |i, _| codes[codes.len() - 1 - i]);
            let mut admitted_at: Vec<usize> = (0..codes.len())
                .filter(|&k| keep.admits(codes[k]))
                .collect();
            admitted_at.reverse();
            assert_eq!(at, admitted_at, "{keep:?}");
        }
        assert!(matches!(one.test(rows), KeepTest::Bitmap { .. }));
        assert!(matches!(last.test(rows), KeepTest::Bitmap { .. }));
        assert!(matches!(dense.test(rows), KeepTest::Bitmap { .. }));
        assert!(matches!(spread.test(rows), KeepTest::Bitmap { .. }));
        assert!(matches!(sparse.test(rows), KeepTest::Sorted(_)));
        // Over fewer rows a sparse set's bitmap is capped by them: the spread
        // set's span of 999,999 codes takes one from 3,907 rows (256 codes
        // each), while a dense set takes one however few the rows.
        assert!(matches!(spread.test(3_906), KeepTest::Sorted(_)));
        assert!(matches!(spread.test(3_907), KeepTest::Bitmap { .. }));
        assert!(matches!(dense.test(1), KeepTest::Bitmap { .. }));
    }
}
