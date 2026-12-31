//! Cost estimates for the keep planner. Each comparison uses a local unit,
//! usually rows of the pass or test that a lookup would avoid.

// Served views (`query/served/keep.rs`), in rows of a pass.

/// Set up the column read and build the membership test.
pub(super) const PASS_FIXED_ROWS: usize = 8192;

/// Search both bounds of one code in the copy index.
pub(super) const SEARCHED_CODE_ROWS: usize = 128;

/// Locate one subject and any pinned prefix columns in the sorted base.
pub(super) const LOCATED_CODE_ROWS: usize = 128;

/// Check one located row against pins beyond the prefix. A bound graph
/// can require this check in every graph that contains the subject.
pub(super) const CHECKED_ROW_ROWS: usize = 3;

// Pending served runs (`query/served.rs`).

/// Check one row's graph in memory, in rows of the full graph check.
pub(super) const FOUND_ROW_ROWS_IN_MEMORY: u64 = 1;

/// Read residual columns at one point on file, in rows of a range read.
pub(super) const FOUND_ROW_ROWS_ON_FILE: u64 = 3;

/// Set up the check for each run found, in rows of a full check.
pub(super) const FOUND_RUN_ROWS: u64 = 48;

/// Extra pass rows per code for checking matches on a pending run.
pub(super) const PENDING_CODE_ROWS: usize = 32;

// Located runs (`query/located/keep.rs`), in rows of the run's test.

/// Search for a set member or the bounds of a range in the general match.
pub(super) const SEARCHED_TEST_ROWS: u64 = 64;

/// Locate one subject in the sorted base instead of testing the run.
pub(super) const LOCATED_TEST_ROWS: u64 = 64;

/// Set up a served view over a copy index run with a residual graph check.
pub(super) const GAP_SERVE_TEST_ROWS: u64 = 2048;

/// Check the graph of one row found by a search in that view.
pub(super) const FOUND_ROW_TEST_ROWS: u64 = 3;

/// Check one base row against the pattern after moving to a subject range.
pub(super) const BASE_ROW_TEST_ROWS: u64 = 6;

/// Search both ends of the subject range and set up the new run.
pub(super) const MOVED_RUN_FIXED_ROWS: u64 = 512;

// In-memory passes (`query/keep/memory/mod.rs`).

/// Maximum decoded rows per selected row. Probe sparser selections in place.
pub(crate) const KEEP_DECODE_ROWS_PER_ID: usize = 16;

/// Run-end probes can skip entire runs, so switch to probing sooner.
pub(crate) const RUN_END_DECODE_ROWS_PER_ID: usize = 8;

/// Decoded rows per probe read when comparing a pass with a search.
pub(super) const DECODED_ROWS_PER_READ: usize = 16;

/// Setup cost in probe reads for a pass that probes selected rows.
pub(super) const PROBED_PASS_FIXED_READS: usize = 64;

/// Setup cost in probe reads for a pass that decodes pieces.
pub(super) const DECODED_PASS_FIXED_READS: usize = 384;

/// Probe reads per code searched in a whole sorted column, compared with
/// a pass over an id list.
pub(super) const WHOLE_COLUMN_SEARCH_READS: usize = 8;

// File passes (`query/keep/file.rs`).

/// Point reads for the cost of locating one subject.
#[cfg(feature = "file-io")]
pub(super) const POINT_ROWS_PER_CODE: usize = 16;

/// Cost of setting up a split scan, in subject lookups.
#[cfg(feature = "file-io")]
pub(super) const PASS_SETUP_CODES: usize = 64;

/// Estimated rows per split: a 262,144-row leaf divided into three
/// near-equal splits of at most 100,000 rows. Price later splits in parallel.
#[cfg(feature = "file-io")]
pub(super) const SPLIT_PASS_ROWS: usize = 87_382;

/// Rows of the first split scanned for the cost of one lookup.
#[cfg(feature = "file-io")]
pub(super) const SPLIT_ROWS_PER_CODE: usize = 24;

/// Rows of subsequent splits scanned for the cost of one lookup.
#[cfg(feature = "file-io")]
pub(super) const PARALLEL_ROWS_PER_CODE: usize = 128;

/// Maximum selection size for point reads instead of a split scan.
#[cfg(feature = "file-io")]
pub(super) const POINT_KEEP_MAX_ROWS: usize = 4096;

// Reference run listings (`query/located/listed.rs`), in rows of the run's test.

/// Locate one code in its reference index and read its row ids.
pub(super) const LISTED_CODE_TEST_ROWS: u64 = 64;

/// Merge one listed id and check its row against the pattern.
pub(super) const LISTED_ROW_TEST_ROWS: u64 = 2;

/// Minimum sample before projecting the average run length onto unsearched
/// codes. Until then, count only known rows so one long run cannot skew
/// the estimate for the whole set.
pub(super) const PROJECTED_SEARCHES: usize = 16;

// View listings (`query/located/listed.rs`), in rows of the view's pass.

/// Locate one code in the kept column's index and read its row ids.
pub(super) const VIEW_LISTED_CODE_ROWS: u64 = 256;

/// Merge one listed id with the view's rows and count or read the match.
pub(super) const VIEW_LISTED_ROW_ROWS: u64 = 12;

/// Extra setup for an unserved view's pass over a listing: build the
/// keep test and check zones. Served views use [`PASS_FIXED_ROWS`].
pub(super) const VIEW_PASS_FIXED_ROWS: u64 = 2048;
