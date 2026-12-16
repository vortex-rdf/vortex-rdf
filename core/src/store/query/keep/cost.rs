//! When a keep looks its rows up instead of testing every row the view
//! selects: the rules that weigh a lookup against that pass, for a served
//! view, in memory and on file, with the constants behind each. Each rule
//! comes from its own measurement, so the constants are not
//! interchangeable.

use std::ops::Range;

use super::Keep;
use crate::store::view::selection::SCATTERED_POINT_READ_MAX_ROWS;

// ── A served view (`query/served/keep.rs`) ──────────────────────────────

/// What testing every row a served view covers costs whatever its rows, in
/// rows of the pass: setting up the column's read and building the test.
const PASS_FIXED_ROWS: usize = 8192;

/// What one code of a set costs searched in the view's run, in rows of the
/// pass: a binary search of the run for each of its bounds, through the
/// copy's probes.
pub(crate) const SEARCHED_CODE_ROWS: usize = 512;

/// What one subject, and one of its located rows, costs located in the base
/// and found in the copy, in rows of the pass: binary searches of the base
/// for the subject and each pinned column, a point read of each free key,
/// and a binary search of the run for each.
pub(crate) const LOCATED_CODE_ROWS: usize = 2048;

/// Whether `lookups` lookups costing `cost` rows of the pass each cost less
/// than a pass over the view's `rows` rows, its fixed cost included. The
/// costs are about twice what a lookup was measured to cost against the
/// pass, over views of 1,000 to 32,000 rows in memory and on file, so a
/// lookup taken beats the pass by a margin: a search allows 16 codes plus
/// one per 512 rows, a location 4 plus one per 2,048.
pub(crate) fn cheaper_than_pass(lookups: usize, cost: usize, rows: usize) -> bool {
    lookups.saturating_mul(cost) <= rows.saturating_add(PASS_FIXED_ROWS)
}

// ── In memory (`memory.rs`) ─────────────────────────────────────────────

/// Rows a decode reads per selected row, at most, for a piece to be decoded
/// and compared rather than read row by row through the column's probe: one
/// probe read costs as much as decoding many rows, so ids sparser than this
/// are cheaper read in place.
pub(super) const KEEP_DECODE_ROWS_PER_ID: usize = 16;

/// Whether searching `window` (a run of the sorted base that the keep's
/// column orders) for the rows `keep` admits costs less than a pass over
/// the `selected` rows they stand in for: a range is always two lower
/// bounds; a set's searches, one bounded search per code, are counted in
/// probe reads, against a pass that reads each row through the probe up to
/// [`SCATTERED_POINT_READ_MAX_ROWS`] rows, one probe read (`value_at`) a
/// row, and decodes them when wider, a probe read costing
/// [`KEEP_DECODE_ROWS_PER_ID`] decoded rows.
pub(super) fn searches_cost_less(keep: &Keep, window: &Range<usize>, selected: usize) -> bool {
    let Keep::Set(codes) = keep else {
        return true;
    };
    let searches = codes
        .len()
        .saturating_mul(window.len().max(1).ilog2() as usize + 1);
    let pass = if selected as u64 <= SCATTERED_POINT_READ_MAX_ROWS {
        selected
    } else {
        selected / KEEP_DECODE_ROWS_PER_ID
    };
    searches < pass
}

// ── On file (`file.rs`) ─────────────────────────────────────────────────

/// The selected rows one code of a subject set keep is worth when choosing
/// between looking the set up and streaming the column: a lookup costs two
/// binary searches over the mapped chunk metadata per code, whatever the
/// selection, the stream a little per selected row plus a fixed scan, and the
/// two meet near this many rows per code.
#[cfg(feature = "file-io")]
const LOCATED_SET_ROWS_PER_CODE: usize = 16;

/// Whether a set of `codes` codes on the subject column is looked up code by
/// code over a selection of `rows` rows rather than streamed: while it has at
/// most one code per [`LOCATED_SET_ROWS_PER_CODE`] rows, rounded up, so at
/// least one code over any non-empty selection.
#[cfg(feature = "file-io")]
pub(super) fn set_is_located(codes: usize, rows: usize) -> bool {
    codes <= rows.div_ceil(LOCATED_SET_ROWS_PER_CODE)
}

/// The most selected rows a keep tests by point reads at the rows rather
/// than a pass over the splits holding them
/// ([`kept_point_ids`](crate::store::scan::file_reads::kept_point_ids)).
#[cfg(feature = "file-io")]
pub(super) const POINT_KEEP_MAX_ROWS: usize = 4096;

// ── A located run (`query/located/keep.rs`) ─────────────────────────────

/// The most positions of a located run that a probe's keep is tested on
/// row by row, after the run's checks (a keep neither on a slot the pattern
/// binds nor applied whole by a search of the slot the run sorts): as many
/// as a checked run's first block reads at once (`FIRST_GAP_BLOCK`,
/// `located/run.rs`). A longer run declines, for the general match, whose
/// keeps look their rows up where that costs less than the pass.
pub(crate) const LOCATED_KEEP_MAX_ROWS: u64 = 4_096;

/// [`LOCATED_KEEP_MAX_ROWS`], or what a test forced on this thread.
pub(crate) fn located_keep_rows() -> u64 {
    #[cfg(test)]
    if let Some(rows) = crate::store::test_hooks::forced_located_keep_rows() {
        return rows;
    }
    LOCATED_KEEP_MAX_ROWS
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A search takes up to 16 codes plus one per 512 rows of the view, a
    /// location up to 4 plus one per 2,048.
    #[test]
    fn lookups_are_bounded_by_the_pass() {
        assert!(cheaper_than_pass(16, SEARCHED_CODE_ROWS, 0));
        assert!(!cheaper_than_pass(17, SEARCHED_CODE_ROWS, 0));
        assert!(cheaper_than_pass(17, SEARCHED_CODE_ROWS, 512));
        assert!(cheaper_than_pass(2_064, SEARCHED_CODE_ROWS, 1 << 20));
        assert!(!cheaper_than_pass(2_065, SEARCHED_CODE_ROWS, 1 << 20));
        assert!(cheaper_than_pass(4, LOCATED_CODE_ROWS, 0));
        assert!(!cheaper_than_pass(5, LOCATED_CODE_ROWS, 2_047));
        assert!(cheaper_than_pass(5, LOCATED_CODE_ROWS, 2_048));
        assert!(!cheaper_than_pass(usize::MAX, LOCATED_CODE_ROWS, 1 << 20));
    }

    /// A set is looked up while it has at most one code per sixteen rows of
    /// the selection, rounded up.
    #[cfg(feature = "file-io")]
    #[test]
    fn located_sets_are_bounded_by_the_selection() {
        assert!(set_is_located(1, 1));
        assert!(set_is_located(1, 16));
        assert!(!set_is_located(2, 16));
        assert!(set_is_located(2, 17));
        assert!(set_is_located(500_000, 8_000_000));
        assert!(!set_is_located(500_001, 8_000_000));
        assert!(!set_is_located(1, 0));
    }
}
