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

/// What the general match's search of a keep costs, in rows of a located
/// run's test of it, a search being a set's code or a range's bounds found
/// in the view's run that the keep's slot orders (a copy index's run, or
/// the subject-sorted quad table a reference run's rows come from), against
/// the run reading the slot at each row. On BSBM's predicate runs of 305 to
/// 69,862 rows, the test of a run's first and last objects cost 1.3 times
/// their search at 305 rows, 3.2 to 4.4 times at 1,980 and 9.7 to 34
/// times at 21,153, and a test of one subject on a reference run 6.4 times
/// its search at 305 rows on file. At 64 rows a search, no measured keep
/// the run tests costs more than the general match.
pub(crate) const SEARCHED_TEST_ROWS: u64 = 64;

/// What the general match's location of a subject costs, in rows of a
/// located run's test of it: its rows found in the subject-sorted base and
/// mapped onto the copy index the run reads (`served/keep.rs`), against the
/// run reading its subjects at each row. On BSBM's `index:posg` predicate
/// runs, the test of one subject broke even with its location near 2,000
/// rows on file and 1,300 in memory; at 1,024 rows a subject, no measured
/// subject set the run tests costs more than the general match.
pub(crate) const LOCATED_TEST_ROWS: u64 = 1_024;

/// Whether `lookups` of the general match, at `per_lookup` rows of a
/// located run's test each ([`SEARCHED_TEST_ROWS`], [`LOCATED_TEST_ROWS`],
/// or what a test forced on this thread), cost less than the run's test of
/// its `rows` rows.
pub(crate) fn lookups_cost_less(lookups: usize, per_lookup: u64, rows: u64) -> bool {
    #[cfg(test)]
    let per_lookup = crate::store::test_hooks::forced_lookup_test_rows().unwrap_or(per_lookup);
    (lookups as u64).saturating_mul(per_lookup) < rows
}

// ── A reference run's set, listed (`query/located/listed.rs`) ───────────

/// What one code of a set keep costs listed on a reference run, in rows of
/// the run's test: a search of the kept slot's reference index for the
/// code's run, and the read of its row ids. On a tree's and BSBM's
/// predicate runs of 10,000 to 336,255 rows, kept to 1 to 16,384 of their
/// objects, a code cost 150 ns listed in memory and 245 ns on file, where
/// the test cost 3.9 to 15 ns a row (4.3 at least on file): 39 and 57 rows
/// of the cheapest test, 26 and 34 of the median one.
pub(crate) const LISTED_CODE_TEST_ROWS: u64 = 64;

/// What one row a code's run lists costs, in rows of the run's test: its
/// row id merged with the other codes', and checked by id against the
/// run's pattern. On the same runs a row listed cost 12 to 14 ns, 2 to 4
/// rows of the cheapest test; rows a code lists one to a few, apart in the
/// quad table, cost up to 55 ns, and one long run's as little as 5 ns.
pub(crate) const LISTED_ROW_TEST_ROWS: u64 = 8;

/// Whether listing a set keep's `codes` codes, whose runs list `listed`
/// rows between them, costs less than the run's test of the `tested` rows
/// it reads ([`LISTED_CODE_TEST_ROWS`] a code, [`LISTED_ROW_TEST_ROWS`] a
/// row listed, or what a test forced on this thread). At about twice what a
/// code and a row cost, the rule could list 208 of 484 measured reads
/// (counts, whole reads and windows of 1 to 1,000 rows, in memory and on
/// file), each faster listed than tested, at 0.69 of the test's time at
/// most; together the 484 took 249 ms by the rule, 400 ms tested, and 240
/// ms each read the faster way. It passes up a code's long run, whose rows
/// list cheaper than that: one class's 100,000 rows of 336,255 counted
/// listed in 0.24 of the test's time.
pub(crate) fn listing_costs_less(codes: usize, listed: u64, tested: u64) -> bool {
    let (per_code, per_row) = (LISTED_CODE_TEST_ROWS, LISTED_ROW_TEST_ROWS);
    #[cfg(test)]
    let (per_code, per_row) =
        crate::store::test_hooks::forced_listing_test_rows().unwrap_or((per_code, per_row));
    (codes as u64)
        .saturating_mul(per_code)
        .saturating_add(listed.saturating_mul(per_row))
        < tested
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

    /// A located run declines a keep the general match looks up while the
    /// run holds more rows per lookup than one costs: 64 a search, 1,024 a
    /// subject located.
    #[test]
    fn lookups_beat_a_located_test_past_their_rows() {
        assert!(!lookups_cost_less(1, SEARCHED_TEST_ROWS, 64));
        assert!(lookups_cost_less(1, SEARCHED_TEST_ROWS, 65));
        assert!(!lookups_cost_less(2, SEARCHED_TEST_ROWS, 128));
        assert!(!lookups_cost_less(16, LOCATED_TEST_ROWS, 16_384));
        assert!(lookups_cost_less(16, LOCATED_TEST_ROWS, 16_385));
        assert!(!lookups_cost_less(usize::MAX, LOCATED_TEST_ROWS, u64::MAX));
    }

    /// A reference run lists a set while its codes, at 64 rows of the test
    /// each, and the rows they list, at 8 each, cost fewer rows than the
    /// test reads.
    #[test]
    fn listing_is_bounded_by_the_test() {
        assert!(!listing_costs_less(1, 0, 64));
        assert!(listing_costs_less(1, 0, 65));
        assert!(!listing_costs_less(16, 128, 2_048));
        assert!(listing_costs_less(16, 128, 2_049));
        assert!(!listing_costs_less(0, 1 << 20, 1 << 23));
        assert!(listing_costs_less(0, (1 << 20) - 1, 1 << 23));
        assert!(!listing_costs_less(usize::MAX, 0, u64::MAX));
        assert!(!listing_costs_less(1, u64::MAX, u64::MAX));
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
