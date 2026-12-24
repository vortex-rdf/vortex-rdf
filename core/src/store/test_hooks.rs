//! Test hooks on [`VortexRdfStore`]: read-only accessors over internal state
//! no public API reports, so tests assert which mechanism answered a query
//! (a located run, a deferred selection's row ids, a prefix-probe range, a
//! retained wire encoding) rather than only the result. What a planner can
//! observe — the serving component, the selection kind, the sort order, a
//! pending filter, the dictionary's residency — is asserted through
//! [`view_statistics`](VortexRdfStore::view_statistics) and
//! [`dict_reader`](VortexRdfStore::dict_reader).
//!
//! The values a test forces on production code (a code or row-id base, a
//! batch's term share, a spilled rank's width, a split limit, an in-memory
//! chunk size, a failing cut) are here too, each a guard of
//! [`Override`]. Which points production code reached is recorded as events
//! instead ([`crate::observe`]).

use std::cell::Cell;
use std::ops::Range;
use std::thread::LocalKey;

use oxrdf::NamedOrBlankNode;
use vortex_array::ArrayRef;
use vortex_array::arrays::{Struct, StructArray};

use crate::error::Result;
use crate::store::FileBase;
use crate::store::array;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use crate::store::builders::runs::RankWidth;
use crate::store::indexes::IndexComponent;
use crate::store::layouts::ResolvedLayout;
use crate::store::layouts::{DictAccess, Prepared, QuadPattern};
use crate::store::persist::native_file::FileCounter;
use crate::store::schema::QuadColumn;
use crate::store::view::selection::{RowSelection, ViewSelection};
use crate::store::{RowId, Slot, TermCode, VortexRdfStore};

/// A column's recorded graphs per zone, as
/// [`VortexRdfStore::debug_zone_records`] reads them: `(code, rows)` pairs,
/// `None` for a zone past 16 graphs.
pub(crate) type ZoneRecords = Vec<Option<Vec<(u64, u32)>>>;

/// A thread's override of a value production code reads, live while the
/// guard is: `cell` holds the value, `None` meaning the production one, and
/// dropping the guard restores what it replaced, so guards nest. Every
/// guard of the test seams is one, most through [`override_hook!`].
/// Thread-local because the tests share a process and run on the
/// current-thread runtime, so a test sees only its own.
pub(crate) struct Override<T: Copy + 'static> {
    cell: &'static LocalKey<Cell<Option<T>>>,
    replaced: Option<T>,
}

impl<T: Copy + 'static> Override<T> {
    /// Hold `value` in `cell` until the guard drops.
    pub(crate) fn set(cell: &'static LocalKey<Cell<Option<T>>>, value: T) -> Self {
        Self {
            cell,
            replaced: cell.replace(Some(value)),
        }
    }
}

impl<T: Copy + 'static> Drop for Override<T> {
    fn drop(&mut self) {
        self.cell.set(self.replaced);
    }
}

/// One test seam ([`Override`]): the thread-local cell holding the forced
/// value, the getter production code reads (`None`: the production value)
/// and the guard a test holds, whose `set` forces the value until it drops.
/// A trailing `cfg(...)` gates all three.
///
/// ```ignore
/// override_hook! {
///     /// While alive, this thread's reads decide zone by zone (`true`) or
///     /// row by row (`false`).
///     ZONES: bool, forced_zones, ForcedZones;
/// }
/// let _on = ForcedZones::set(true);
/// assert_eq!(forced_zones(), Some(true));
/// ```
macro_rules! override_hook {
    ($(
        $(#[doc = $doc:literal])+
        $cell:ident: $t:ty, $get:ident, $guard:ident $(, cfg($cfg:meta))?;
    )+) => {$(
        thread_local! {
            $(#[cfg($cfg)])?
            static $cell: Cell<Option<$t>> = const { Cell::new(None) };
        }

        #[doc = concat!("The value a [`", stringify!($guard), "`] forced on this thread, `None` without one.")]
        $(#[cfg($cfg)])?
        pub(crate) fn $get() -> Option<$t> {
            $cell.get()
        }

        $(#[doc = $doc])+
        $(#[cfg($cfg)])?
        pub(crate) struct $guard {
            _guard: Override<$t>,
        }

        $(#[cfg($cfg)])?
        impl $guard {
            /// Force the value until the guard drops.
            pub(crate) fn set(value: $t) -> Self {
                Self {
                    _guard: Override::set(&$cell, value),
                }
            }
        }
    )+};
}

override_hook! {
    /// While alive, every dictionary built or opened on this thread numbers
    /// its terms from `base` instead of 0: code = `base` + rank, read once
    /// by every dictionary constructor (`TermDictionary::new`,
    /// `FileBackedDict::open`). A dictionary of a handful of terms then
    /// hands out codes past `u32::MAX`, so a test drives codes a 32-bit
    /// width cannot hold through every path (the build's code map, the
    /// written code columns, matches, keeps, index children, the dictionary
    /// handles and the column kernels) without four billion terms. The base
    /// is never written: a file built under a guard must be reopened under
    /// the same one, as a file of 2^32 more terms would be.
    CODE_BASE: TermCode, code_base, CodeBase;

    /// While alive, this thread's FSST training samples hold at most
    /// `(terms, bytes)` in place of `SAMPLE_TERMS` and `SAMPLE_BYTES`
    /// (`TermSample`), so a handful of terms makes a sample smaller than its
    /// dictionary.
    SAMPLE_SIZE: (usize, usize), sample_size, SampleSize;

    /// While alive, every out-of-core build on this thread spills its term
    /// ranks at `width` instead of the width its term count picks
    /// ([`RankWidth::for_terms`], read once at the freeze), so a handful of
    /// terms writes the eight-byte records of a build past 2^32 terms. Not
    /// built for wasm32-unknown-unknown, which has no out-of-core build.
    RANK_WIDTH: RankWidth, forced_rank_width, ForcedRankWidth, cfg(not(all(target_arch = "wasm32", target_os = "unknown")));

    /// While alive, every out-of-core build on this thread gives a batch of
    /// terms `bytes` in place of the term share its memory budget leaves
    /// (`MemoryPlan::term_share`), so a handful of terms fills the batches a
    /// build past its budget fills. Not built for wasm32-unknown-unknown,
    /// which has no out-of-core build.
    TERM_SHARE: u64, forced_term_share, ForcedTermShare, cfg(not(all(target_arch = "wasm32", target_os = "unknown")));

    /// While alive, every block store a build on this thread writes caches
    /// `bytes` of blocks in place of `BLOCK_CACHE_BYTES`, so a handful of
    /// terms meets the cache misses of a string-layout build whose blocks
    /// outnumber its cache. Not built for wasm32-unknown-unknown, which has
    /// no out-of-core build.
    BLOCK_CACHE: usize, forced_block_cache, ForcedBlockCache, cfg(not(all(target_arch = "wasm32", target_os = "unknown")));

    /// While alive, every out-of-core build on this thread sizes its store
    /// writer's concurrency for `cores` cores in place of the machine's
    /// (`MemoryPlan::write_concurrency`), so a test on four cores sees the
    /// concurrency a 64-core machine writes at. Not built for
    /// wasm32-unknown-unknown, which has no out-of-core build.
    CORES: usize, forced_cores, ForcedCores, cfg(not(all(target_arch = "wasm32", target_os = "unknown")));

    /// While alive, every indexed build on this thread numbers its rows from
    /// `base` instead of 0 (row id = `base` + row) and every reader on this
    /// thread maps a row id back to its row by taking `base` off again. A
    /// handful of quads then carry row ids a 32-bit width cannot hold,
    /// through every path that stores or reads one: the in-memory index
    /// builds, the out-of-core merge's spilled records, the written `rid`
    /// columns, located runs and the rebuilds. A base close to `RowId::MAX`
    /// instead makes the refusal of an id past the last one reachable with a
    /// handful of quads. The base is never written: a store built under a
    /// guard must be read under the same one, as a store of 2^32 more rows
    /// would be.
    ROW_ID_BASE: RowId, row_id_base, RowIdBase;

    /// While alive, this thread's split loops, row scans and filter
    /// evaluations alike, run inline up to `limit` splits and spawn above it,
    /// in place of the production limit.
    SPLIT_LIMIT: usize, forced_split_limit, ForcedLimit;

    /// While alive, this thread's in-memory chunk streams (`quads`,
    /// `shared_quad_chunks`, the N-Triples/N-Quads export) hold at most
    /// `rows` rows a chunk, in place of the production cap.
    CHUNK_ROWS: usize, forced_chunk_rows, ForcedChunkRows;

    /// While alive, this thread's reads of located rows read at most `rows`
    /// rows point by point, in place of
    /// [`LOCATED_POINT_READ_MAX_ROWS`](crate::store::view::selection::LOCATED_POINT_READ_MAX_ROWS):
    /// a fixture too small for a run past the production cap still has runs
    /// past this one.
    POINT_CAP: usize, forced_point_cap, ForcedPointCap;

    /// While alive, a served view's lookup (a search or a location) of a set
    /// of at least `codes` codes waits for the view's read on this thread, in
    /// place of `WAITING_LOOKUP_MIN_CODES` (`query/served/keep.rs`): a
    /// fixture too small for the planner to look up that many codes still
    /// has sets that wait.
    WAITING_LOOKUP_MIN: usize, forced_waiting_lookup_min, ForcedWaitingLookupMin;

    /// While alive, a location of subjects in the base declines on this
    /// thread when `true` (`query/keep/subjects.rs`), as one does where a
    /// chunk its searches cross has no probe.
    LOCATION_DECLINES: bool, forced_location_declines, ForcedLocationDeclines;

    /// While alive, a served view's point reads of its index's columns
    /// decline on this thread when `true` (`serve/memory.rs`,
    /// `scan/file_reads.rs`), as they do where a column or a chunk of it has
    /// no probe: a take at the rows' positions reads them in memory, a scan
    /// at their row indices on file.
    POINT_READS_DECLINE: bool, forced_point_reads_decline, ForcedPointReadsDecline;

    /// While alive, this thread's reads decide their checked rows zone by
    /// zone (`true`) or row by row (`false`), whatever `VORTEX_RDF_ZONES`
    /// says.
    ZONES: bool, forced_zones, ForcedZones;

    /// While alive, this thread's in-memory compares cut a selection into
    /// morsels of `.0` rows in place of
    /// [`MORSEL_ROWS`](crate::store::scan::spread::MORSEL_ROWS) and share
    /// them with up to `.1` helper threads of their own, not the process's
    /// budget's: as many as their morsels past the first leave work for,
    /// and [`MAX_HELPERS`](crate::store::scan::spread::MAX_HELPERS) at most.
    /// A fixture of a few thousand rows spreads over them whatever else the
    /// test process runs.
    SPREAD: (usize, usize), forced_spread, ForcedSpread;

    /// While alive, this thread's store writes record the graph columns'
    /// `vortexrdf.value_counts` (`true`) or leave the statistic out
    /// (`false`), as a file without it.
    VALUE_COUNTS: bool, forced_value_counts, ForcedValueCounts;

    /// While alive, this thread's builds give the Dictionary layout's
    /// reference children each row's graph (`true`) or write `{val, rid}`
    /// alone (`false`), as a file without the column.
    REFERENCE_GRAPHS: bool, forced_reference_graphs, ForcedReferenceGraphs;

    /// While alive, this thread's located runs check a gap run row by row
    /// only when it holds at most `rows` rows, in place of `GAP_ROWS`.
    GAP_ROWS: u64, forced_gap_rows, ForcedGapRows;

    /// While alive, this thread's located runs weigh each lookup of the
    /// general match as `rows` rows of their test, in place of
    /// `SEARCHED_TEST_ROWS` and `LOCATED_TEST_ROWS`.
    LOOKUP_TEST_ROWS: u64, forced_lookup_test_rows, ForcedLookupTestRows;

    /// While alive, this thread's located runs weigh a keep's listing
    /// as `(per code, per row listed)` rows of their test, in place of
    /// `LISTED_CODE_TEST_ROWS` and `LISTED_ROW_TEST_ROWS`: `(0, 0)` lists
    /// wherever a listing answers.
    LISTING_TEST_ROWS: (u64, u64), forced_listing_test_rows, ForcedListingTestRows;

    /// While alive, this thread's views weigh a keep's listing as
    /// `(per code, per row listed)` rows of their pass, in place of
    /// `VIEW_LISTED_CODE_ROWS` and `VIEW_LISTED_ROW_ROWS`: `(0, 0)` lists
    /// wherever a listing answers.
    VIEW_LISTING_ROWS: (u64, u64), forced_view_listing_rows, ForcedViewListingRows;
}

thread_local! {
    /// The cuts this thread's `rechunk` iterators make before one fails,
    /// while a [`FailingCut`] guard is live.
    static CUTS_BEFORE_FAILURE: Cell<Option<usize>> = const { Cell::new(None) };
}

/// One cut of this thread's `rechunk` iterators: an error when it is the cut
/// a [`FailingCut`] names.
pub(crate) fn rechunk_cut() -> crate::error::Result<()> {
    match CUTS_BEFORE_FAILURE.get() {
        Some(0) => {
            CUTS_BEFORE_FAILURE.set(None);
            Err(crate::error::VortexRdfError::Vortex(
                vortex_error::vortex_err!("a cut failed (test hook)"),
            ))
        }
        Some(n) => {
            CUTS_BEFORE_FAILURE.set(Some(n - 1));
            Ok(())
        }
        None => Ok(()),
    }
}

/// While alive, the cut this thread's `rechunk` iterators make `n` cuts from
/// now (`0`: the next) fails. Dropping it restores the failure it replaced
/// ([`Override`]).
pub(crate) struct FailingCut {
    _guard: Override<usize>,
}

impl FailingCut {
    /// Fail the cut `n` cuts from now.
    pub(crate) fn after(n: usize) -> Self {
        Self {
            _guard: Override::set(&CUTS_BEFORE_FAILURE, n),
        }
    }
}

impl VortexRdfStore {
    /// The view whose rows this view's reads read: the view itself, or the
    /// run of the keeps waiting on it. A hook on a view whose waiting keeps
    /// no read has run panics: it would describe rows no read reads, so the
    /// test reads the view first.
    fn debug_read_view(&self) -> &Self {
        if !self.has_pending_keeps() {
            return self;
        }
        self.resolved_if_run()
            .expect("a view's state asked before a read ran its waiting keeps")
    }

    /// The in-memory base; `None` for a file-backed store.
    fn in_memory_base(&self) -> Option<&ArrayRef> {
        self.quads.in_memory().map(|memory| &memory.base)
    }

    /// The in-memory base's zone maps; `None` for a file-backed store.
    pub(crate) fn debug_base_zones(&self) -> Option<&crate::zone_stats::quad_zones::QuadZones> {
        self.quads.in_memory().map(|memory| &*memory.zones)
    }

    /// The in-memory index components; `None` for a file-backed store.
    fn in_memory_components(&self) -> Option<&[IndexComponent]> {
        self.quads.in_memory().map(|memory| &*memory.components)
    }

    /// Whether a pending selection's row ids have been computed: `false` for
    /// a still-deferred resolution, `None` when the selection is not pending
    /// at all.
    pub(crate) fn debug_row_ids_materialized(&self) -> Option<bool> {
        match &self.debug_read_view().quads.selection {
            ViewSelection::Exact(_) => None,
            ViewSelection::Pending { ids, .. } => Some(ids.debug_materialized()),
            ViewSelection::Residual(residual) => Some(residual.debug_materialized()),
        }
    }

    /// This view's rows as an exact selection in base row order, with no
    /// serve plan: what an unserved view of the same rows reads, a served
    /// view's base-order expectation.
    pub(crate) async fn debug_unserved(&self) -> Result<VortexRdfStore> {
        let view = self.resolved().await?;
        let selection = view.quads.materialized_selection().await?;
        let quads = view.quads.with_selection(ViewSelection::Exact(selection));
        Ok(view.derived(quads))
    }

    /// The exact row range this view's base selection is, when it is one
    /// (what the prefix probe leaves behind); `None` for every other shape.
    pub(crate) fn debug_selection_range(&self) -> Option<Range<u64>> {
        match &self.debug_read_view().quads.selection {
            ViewSelection::Exact(RowSelection::Range(range)) => Some(range.clone()),
            _ => None,
        }
    }

    /// The pending selection's id count as far as it is known without
    /// reading (an in-memory run's or a located file run's width, or ids
    /// already read): `Some(None)` for a file run whose ids are unread and
    /// whose width is unknown, `None` for an exact selection.
    pub(crate) fn debug_pending_len(&self) -> Option<Option<usize>> {
        match &self.debug_read_view().quads.selection {
            ViewSelection::Pending { ids, .. } => Some(ids.len_if_known()),
            ViewSelection::Residual(residual) => Some(residual.len_if_known()),
            ViewSelection::Exact(_) => None,
        }
    }

    /// The window by position (`offset`, `limit`) of a pending selection's
    /// lazy ids, as a located window reads it
    /// ([`LazyRowIds::window`](crate::store::indexes::LazyRowIds::window)):
    /// `Ok(None)` when the ids decline it, or for a view whose selection is
    /// not pending.
    pub(crate) async fn debug_pending_window(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<vortex_buffer::Buffer<crate::store::schema::RowId>>> {
        match &self.resolved().await?.quads.selection {
            ViewSelection::Pending { ids, .. } => ids.window(offset, limit).await,
            ViewSelection::Residual(_) | ViewSelection::Exact(_) => Ok(None),
        }
    }

    /// Whether every non-nullable integer child of an in-memory base is a
    /// canonical primitive (adoption decoded everything, or the children
    /// were built canonical). Vacuously true for a file-backed store, whose
    /// base is not held in memory.
    pub(crate) fn debug_base_int_children_canonical(&self) -> bool {
        self.in_memory_base().is_none_or(|base| {
            as_struct(base).is_some_and(|base| debug_int_children_canonical(&base))
        })
    }

    /// Whether the named in-memory component's rows hold canonical integer
    /// children. `None` when this store holds no such in-memory component.
    pub(crate) fn debug_index_component_int_children_canonical(&self, name: &str) -> Option<bool> {
        let component = self
            .in_memory_components()?
            .iter()
            .find(|c| c.identity.name == name)?;
        Some(debug_int_children_canonical(component.rows().ok()?))
    }

    /// Whether every sorted-stamped child of an in-memory base resolves an
    /// encoded search probe (see [`debug_sorted_children_probe_resolvable`]):
    /// false only when a bounds search on some child would fall through to
    /// the generic kernel. Vacuously true for a file-backed store.
    pub(crate) fn debug_base_probe_resolvable(&self) -> bool {
        self.in_memory_base().is_none_or(|base| {
            as_struct(base).is_some_and(|base| debug_sorted_children_probe_resolvable(&base))
        })
    }

    /// Whether the named in-memory component's probe cache has resolved its
    /// columns: at construction, or at a deferred component's first use.
    /// `None` when this store holds no such in-memory component.
    pub(crate) fn debug_index_component_probes_resolved(&self, name: &str) -> Option<bool> {
        self.in_memory_components()?
            .iter()
            .find(|c| c.identity.name == name)
            .map(IndexComponent::probes_resolved)
    }

    /// The named in-memory component's zone bounds of its column `column`
    /// (`s`, `p`, `o` or `g`), `(min, max)` per zone
    /// ([`IndexComponent::zones`]); `None` when this store holds no such
    /// component or that column keeps no zone map.
    pub(crate) fn debug_component_zone_bounds(
        &self,
        name: &str,
        column: &str,
    ) -> Option<Vec<(TermCode, TermCode)>> {
        self.in_memory_components()?
            .iter()
            .find(|c| c.identity.name == name)?
            .zones()
            .of_column(column)
            .map(|zones| zones.zone_bounds_list())
    }

    /// The named in-memory component's graph-column recorded graphs, each
    /// zone's `(code, rows)` pairs or `None` past what the statistic records;
    /// `None` as for [`debug_component_zone_bounds`](Self::debug_component_zone_bounds),
    /// or for a map without the statistic.
    pub(crate) fn debug_component_zone_records(&self, name: &str) -> Option<ZoneRecords> {
        let records = self
            .in_memory_components()?
            .iter()
            .find(|c| c.identity.name == name)?
            .zones()
            .get(crate::store::schema::GRAPH_SLOT)?
            .recorded()?;
        Some(
            records
                .iter()
                .map(|zone| zone.as_ref().map(|pairs| pairs.to_vec()))
                .collect(),
        )
    }

    /// How many times the file-backed dictionary was lifted whole into memory
    /// since the file opened (shared by every view of the file); `None` for a
    /// resident dictionary or another layout.
    pub(crate) fn debug_dict_lifts(&self) -> Option<usize> {
        match &self.layout {
            ResolvedLayout::Dictionary(DictAccess::FileBacked(fb)) => Some(fb.debug_lifts()),
            _ => None,
        }
    }

    /// Whether this store reads a memory-mapped file: `Some(true)` for a
    /// mapped open, `Some(false)` for a file read through Vortex's reader,
    /// `None` for an in-memory store.
    pub(crate) fn debug_file_mapped(&self) -> Option<bool> {
        self.quads.file().map(|base| base.file.is_mapped())
    }

    /// The store's file handle; `None` off-file.
    pub(crate) fn debug_native_file(
        &self,
    ) -> Option<std::sync::Arc<crate::store::persist::native_file::NativeStoreFile>> {
        self.quads
            .file()
            .map(|base| std::sync::Arc::clone(&base.file))
    }

    /// How many (scope, filter shape) trees the file handle has bound;
    /// `None` off-file.
    pub(crate) fn debug_bound_exprs(&self) -> Option<usize> {
        self.quads.file().map(|base| base.file.debug_bound_exprs())
    }

    /// The file's current quad-table root reader; `None` off-file. A test
    /// holds it weakly to see whether a reader tree outlives its retirement.
    pub(crate) fn debug_root_reader(&self) -> Option<vortex_layout::LayoutReaderRef> {
        self.quads.file()?.file.layout_reader().ok()
    }

    /// How many times a keep has read a quad column (one pass per keep) on
    /// this file handle (shared by every view of the file); `None` off-file.
    pub(crate) fn debug_column_streams(&self) -> Option<usize> {
        self.quads
            .file()
            .map(|base| base.file.count(FileCounter::ColumnStreams))
    }

    /// Whether this view defers an index run's ids with no serve plan to
    /// read through: a by-reference index's run, whose first read that
    /// needs its ids computes them.
    pub(crate) fn debug_pending_without_plan(&self) -> bool {
        let view = self.debug_read_view();
        matches!(view.quads.selection, ViewSelection::Pending { .. })
            && view.quads.served_component().is_none()
    }

    /// The base columns with zone bounds, of an in-memory view; none for any
    /// other.
    pub(crate) fn debug_zone_columns(&self) -> Vec<String> {
        match &self.quads.backend {
            crate::store::Backend::InMemory(memory) => memory.zones.columns(),
            crate::store::Backend::File(_) => Vec::new(),
        }
    }

    /// Base column `name`'s recorded graphs per zone (`None` for a zone past
    /// 16), of an in-memory view; `None` for a column that records none or
    /// any other view.
    pub(crate) fn debug_zone_records(&self, name: &str) -> Option<ZoneRecords> {
        match &self.quads.backend {
            crate::store::Backend::InMemory(memory) => {
                let records = memory.zones.of_column(name)?.recorded()?;
                Some(
                    records
                        .iter()
                        .map(|zone| zone.as_ref().map(|pairs| pairs.to_vec()))
                        .collect(),
                )
            }
            crate::store::Backend::File(_) => None,
        }
    }

    /// Base column `name`'s zone bounds, `(min, max)` per zone, of an
    /// in-memory view; `None` for a column without them or any other view.
    pub(crate) fn debug_zone_bounds(&self, name: &str) -> Option<Vec<(TermCode, TermCode)>> {
        match &self.quads.backend {
            crate::store::Backend::InMemory(memory) => memory
                .zones
                .of_column(name)
                .map(|zones| zones.zone_bounds_list()),
            crate::store::Backend::File(_) => None,
        }
    }

    /// Base column `name`'s exact `(min, max)` over the whole base
    /// ([`Backend::column_bounds`](crate::store::Backend::column_bounds)):
    /// an in-memory base keeps them with its zone map, a file in its
    /// footer's statistics; `None` for a column without them.
    pub(crate) fn debug_column_bounds(&self, name: &str) -> Option<(TermCode, TermCode)> {
        self.quads
            .backend
            .column_bounds(QuadColumn::from_name(name)?)
    }

    /// The base rows the filter masks a window kept on this view hold
    /// (see `FileFilter::Kept`); `None` on a view without them.
    pub(crate) fn debug_evaluated_len(&self) -> Option<usize> {
        self.debug_read_view().quads.evaluated_len()
    }

    /// The ranges of the filter masks a window kept on this view, in file
    /// order (see `FileFilter::Kept`); `None` on a view without them.
    pub(crate) fn debug_evaluated_ranges(&self) -> Option<Vec<std::ops::Range<u64>>> {
        let masks = self.debug_read_view().quads.file()?.filter.kept_masks()?;
        Some(masks.iter().map(|(_, range)| range.clone()).collect())
    }

    /// Whether this view's one-shot reads take its pending filter by the
    /// masks first, which makes its window evaluate the filter whatever the
    /// bound (see `reads_masks_first`).
    pub(crate) fn debug_reads_masks_first(&self) -> bool {
        self.debug_read_view()
            .reads_masks_first()
            .expect("the read choice needs only the file's splits")
    }

    /// A primary column's chunk-probe handle as `(row count, flat leaves)` —
    /// `None` off-file or when the column's shape declines the handle.
    pub(crate) fn debug_quad_column_chunks(&self, column: &str) -> Option<(u64, usize)> {
        self.quads
            .file()?
            .file
            .column_chunks(column)
            .map(|chunks| (chunks.row_count(), chunks.chunk_count()))
    }

    /// An index component column's chunk-probe handle as `(row count, flat
    /// leaves)` — `None` off-file or when the column's shape declines the
    /// handle.
    pub(crate) fn debug_component_column_chunks(
        &self,
        component: &str,
        column: &str,
    ) -> Option<(u64, usize)> {
        self.quads
            .file()?
            .file
            .component_column_chunks(component, column)
            .map(|chunks| (chunks.row_count(), chunks.chunk_count()))
    }

    /// How many row ids reads of located index-child runs have asked for on
    /// this file handle (shared by every view of the file); `None` off-file.
    pub(crate) fn debug_located_rid_reads(&self) -> Option<usize> {
        self.quads
            .file()
            .map(|base| base.file.count(FileCounter::LocatedRidReads))
    }

    /// How many of those reads were rid-only scans of the run instead of
    /// point reads, on this file handle; `None` off-file.
    pub(crate) fn debug_located_rid_scans(&self) -> Option<usize> {
        self.quads
            .file()
            .map(|base| base.file.count(FileCounter::LocatedRidScans))
    }

    /// How many passes those reads took, one for a run read alone or for
    /// runs read together, on this file handle; `None` off-file.
    pub(crate) fn debug_located_rid_passes(&self) -> Option<usize> {
        self.quads
            .file()
            .map(|base| base.file.count(FileCounter::LocatedRidPasses))
    }

    /// The exact row range the located-run kernel computes for the subject
    /// codes `range` (`lo <= s < hi`); `None` when it declines — off-file, a
    /// file not sorted by subject, a column without a probeable chunk.
    pub(crate) async fn debug_subject_code_range(
        &self,
        range: Range<TermCode>,
    ) -> Result<Option<Range<u64>>> {
        use crate::store::scan::subject_runs;
        let Some(FileBase { file, .. }) = self.quads.file() else {
            return Ok(None);
        };
        subject_runs::locate_subject_code_range(file, range).await
    }

    /// Whether one named integer child of an in-memory base is a canonical
    /// primitive. `None` when the base has no such child or is not in memory.
    pub(crate) fn debug_base_child_int_canonical(&self, name: &str) -> Option<bool> {
        use vortex_array::arrays::Primitive;
        use vortex_array::arrays::struct_::StructArrayExt;
        let base = as_struct(self.in_memory_base()?)?;
        let child = base.unmasked_field_by_name(name).ok()?;
        child.dtype().is_int().then(|| child.is::<Primitive>())
    }

    /// Whether the named in-memory index component has canonicalized its
    /// rows yet; `None` when this store holds no such component.
    pub(crate) fn debug_index_component_materialized(&self, name: &str) -> Option<bool> {
        self.in_memory_components()?
            .iter()
            .find(|c| c.identity.name == name)
            .map(|c| c.is_materialized())
    }

    /// The index-child row range a file view's serve plan located for its
    /// run. `None` without a plan, or when the plan's run is unlocated.
    pub(crate) fn debug_serve_row_range(&self) -> Option<Range<u64>> {
        use crate::store::indexes::ServedSpan;
        let view = self.debug_read_view();
        match view.quads.file_plan()?.span()? {
            ServedSpan::Range(range) => Some(range),
            ServedSpan::Runs(_) | ServedSpan::Kept(_) => None,
        }
    }

    /// The zone-map row range a bound subject prunes to on a file view:
    /// `Some(0..0)` when the layout or the statistics prove it absent, `None`
    /// off-file or when the statistics exclude nothing.
    pub(crate) async fn debug_subject_pruning_envelope(
        &self,
        subject: &NamedOrBlankNode,
    ) -> Result<Option<Range<u64>>> {
        use crate::store::scan::{file_exprs, file_filter};
        let Some(FileBase { file, .. }) = self.quads.file() else {
            return Ok(None);
        };
        let pattern = QuadPattern::new(Some(subject), None, None, None);
        let Prepared::Codes(mut codes) = self.layout.prepare_pattern(pattern).await? else {
            return Ok(Some(0..0));
        };
        match file_exprs::build_file_filter(pattern, &mut codes)? {
            Some(filter) => file_filter::row_range_from_pruning(file, &filter).await,
            None => Ok(None),
        }
    }

    /// The zone-map row range a bound graph prunes to on a file view, as the
    /// general match computes it: `Some(0..0)` when the layout or the
    /// statistics prove it absent, `None` off-file or when the statistics
    /// exclude nothing.
    pub(crate) async fn debug_graph_pruning_envelope(
        &self,
        graph: &oxrdf::GraphName,
    ) -> Result<Option<Range<u64>>> {
        use crate::store::scan::{file_exprs, file_filter};
        let Some(FileBase { file, .. }) = self.quads.file() else {
            return Ok(None);
        };
        let pattern = QuadPattern::new(None, None, None, Some(graph));
        let Prepared::Codes(mut codes) = self.layout.prepare_pattern(pattern).await? else {
            return Ok(Some(0..0));
        };
        match file_exprs::build_file_filter(pattern, &mut codes)? {
            Some(filter) => file_filter::row_range_from_pruning(file, &filter).await,
            None => Ok(None),
        }
    }

    /// The exact row range the encoded chunk-probe fast path computes for a
    /// bound subject; `None` when the fast path would not engage (off-file,
    /// unsorted file, unsupported layout, unknown term).
    pub(crate) async fn debug_subject_chunk_probe_range(
        &self,
        subject: &NamedOrBlankNode,
    ) -> Result<Option<Range<u64>>> {
        use crate::store::scan::subject_runs;
        let Some(FileBase { file, .. }) = self.quads.file() else {
            return Ok(None);
        };
        let pattern = QuadPattern::new(Some(subject), None, None, None);
        let Prepared::Codes(mut codes) = self.layout.prepare_pattern(pattern).await? else {
            return Ok(None);
        };
        subject_runs::locate_subject_run(file, &mut codes, Slot::Term(subject)).await
    }

    /// The index-child run the reference index's file resolution locates for
    /// a predicate/object pattern; `None` when the location declines and the
    /// resolution falls back to its pushed-down scan.
    pub(crate) async fn debug_reference_index_located_run(
        &self,
        predicate: Option<&oxrdf::NamedNode>,
        object: Option<&oxrdf::Term>,
    ) -> Result<Option<Range<u64>>> {
        let Some(FileBase { file, .. }) = self.quads.file() else {
            return Ok(None);
        };
        let pattern = QuadPattern::new(None, predicate, object, None);
        let Prepared::Codes(mut codes) = self.layout.prepare_pattern(pattern).await? else {
            return Ok(None);
        };
        crate::store::indexes::file::debug_located_run(
            crate::IndexType::SecondaryByReference,
            file,
            &self.layout,
            pattern,
            &mut codes,
        )
        .await
    }
}

/// `base` as a struct; `None` for a base that is not a canonical struct.
fn as_struct(base: &ArrayRef) -> Option<StructArray> {
    base.clone().try_downcast::<Struct>().ok()
}

/// Whether every non-nullable integer child of `struct_arr` is a canonical
/// primitive — the shared predicate behind the resident-adoption hooks.
fn debug_int_children_canonical(struct_arr: &StructArray) -> bool {
    use vortex_array::arrays::Primitive;
    use vortex_array::arrays::struct_::StructArrayExt;
    struct_arr.names().iter().all(|name| {
        let Ok(child) = struct_arr.unmasked_field_by_name(name.as_ref()) else {
            return false;
        };
        let int = child.dtype().is_int() && !child.dtype().is_nullable();
        !int || child.clone().try_downcast::<Primitive>().is_ok()
    })
}

/// Whether every sorted-stamped child of `struct_arr` binds an encoded
/// search probe — the property that keeps every bounds search off the
/// generic per-scalar kernel, whether the child is canonical or
/// wire-encoded. Unsorted children never take bounds searches, so they are
/// not constrained.
fn debug_sorted_children_probe_resolvable(struct_arr: &StructArray) -> bool {
    use vortex_array::arrays::struct_::StructArrayExt;
    struct_arr.names().iter().all(|name| {
        let Ok(child) = struct_arr.unmasked_field_by_name(name.as_ref()) else {
            return false;
        };
        !array::column_is_sorted(child)
            || vortex_rdf_encoded_search::SortedProbe::resolve(child).is_some()
    })
}
