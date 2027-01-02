//! The values a test forces on production code, such as a code or row-id
//! base, a batch's term share, a spilled rank's width, a split limit, an
//! in-memory chunk size or a failing cut. Each is a guard of [`Override`],
//! most declared through [`override_hook!`], and holds the value on the
//! test's own thread until it drops.

use std::cell::Cell;
use std::thread::LocalKey;

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use crate::store::builders::runs::RankWidth;
use crate::store::query::planner::Pick;
use crate::store::{RowId, TermCode};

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
    /// (`TermSample`), so a handful of terms makes a sample smaller than the
    /// terms it is drawn from. Not built for wasm32-unknown-unknown, which
    /// has no out-of-core build.
    SAMPLE_SIZE: (usize, usize), sample_size, SampleSize, cfg(not(all(target_arch = "wasm32", target_os = "unknown")));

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

    /// While alive, this thread's loops over a filter's splits run inline up
    /// to `limit` splits, in place of the most that each work is run inline
    /// for (`SplitWork`), and spawn above it: a stream from its second split
    /// on, unless that is the last, any other loop from the first. A row
    /// scan without a filter spawns none whatever the limit.
    SPLIT_LIMIT: usize, forced_split_limit, ForcedLimit;

    /// While alive, this thread's in-memory chunk streams (`quads`,
    /// `shared_quad_chunks`, the N-Triples/N-Quads export) hold at most
    /// `rows` rows a chunk, and its served streams that read their index
    /// ahead (code and row streams in memory, code streams on file) read at
    /// most `rows` rows ahead, in place of the production cap.
    CHUNK_ROWS: usize, forced_chunk_rows, ForcedChunkRows;

    /// While alive, this thread's reads of located rows read at most `rows`
    /// rows point by point, in place of
    /// [`LOCATED_POINT_READ_MAX_ROWS`](crate::store::view::selection::LOCATED_POINT_READ_MAX_ROWS):
    /// a fixture too small for a run past the production cap still has runs
    /// past this one.
    POINT_CAP: usize, forced_point_cap, ForcedPointCap;

    /// While alive, this thread's located reads of a file's codes, and its
    /// aggregates of a probe's column on file, yield to the runtime every
    /// `rows` rows they decode, in place of `YIELD_ROWS`
    /// (`scan/column_reads.rs`): a fixture of a few thousand rows still has
    /// runs whose reads yield.
    YIELD_ROWS: u64, forced_yield_rows, ForcedYieldRows, cfg(feature = "file-io");

    /// While alive, a keep's pass over a served file view reads at most `rows`
    /// of the view's rows at once on this thread, in place of `PASS_READ_ROWS`
    /// (`serve/file/keep.rs`): a fixture of a few thousand rows still has runs
    /// a pass reads in several pieces.
    PASS_READ_ROWS: usize, forced_pass_read_rows, ForcedPassReadRows, cfg(feature = "file-io");

    /// While alive, a served view's lookup (a search or a location) of a set
    /// of at least `codes` codes waits for the view's read on this thread, in
    /// place of `WAITING_LOOKUP_MIN_CODES` (`query/served/keep.rs`): a
    /// fixture too small for the planner to look up that many codes still
    /// has sets that wait.
    WAITING_LOOKUP_MIN: usize, forced_waiting_lookup_min, ForcedWaitingLookupMin;

    /// While alive, a location of subjects in the base finds no probe in the
    /// last chunk its searches cross on this thread when `true`
    /// (`query/keep/subjects.rs`).
    LOCATION_GIVES_UP: bool, forced_location_gives_up, ForcedLocationGivesUp;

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

    /// While alive, this thread's value counts of a sorted run are taken from
    /// its boundaries where the run holds at least `rows` rows a code, in
    /// place of `ROWS_PER_SEARCHED_CODE` (`located/aggregate.rs`): at 1, a
    /// run of any length with as many rows as codes.
    ROWS_PER_CODE: u64, forced_rows_per_searched_code, ForcedRowsPerSearchedCode;

    /// While alive, this thread's probes bind a free slot to the code a keep
    /// on its column admits alone where they would (`true`) or leave every
    /// keep a keep (`false`), so a test reaches a keep's own path with a keep
    /// of one code.
    KEEPS_BOUND: bool, forced_keeps_bound, ForcedKeepsBound;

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

    /// While alive, this thread's planner answers every question of the
    /// named kind (its [`Question::kind`]) with the pick, whatever its rule
    /// says, so a test can take either side of the choice.
    ///
    /// [`Question::kind`]: crate::store::query::planner::Question::kind
    PICK: (&'static str, Pick), forced_pick, ForcedPick;

    /// While alive, this thread's planner answers every question at random,
    /// whatever its rule says: by a hash of the seed and the question, so one
    /// question, asked again with the same facts, gets the same answer.
    PICK_SEED: u64, random_picks, RandomPicks;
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
