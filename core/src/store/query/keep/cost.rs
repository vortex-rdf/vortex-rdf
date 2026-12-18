//! When a keep looks its rows up, or lists them, instead of testing every
//! row the view or run selects: the rules that weigh a lookup or a listing
//! against that pass, for a served view, in memory, on file and on a
//! located run, with the constants behind each. Each rule comes from its
//! own measurement, so the constants are not interchangeable.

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

/// What one subject costs located in the base, in rows of the pass: binary
/// searches of the subject-sorted base for it and each column the view pins
/// next in base order, its rows then read off the base as a view in base
/// order (a column pinned past those read at the rows, weighed apart:
/// [`CHECKED_ROW_ROWS`]). On BSBM-10K's `index:posg` runs of `rdfs:label`
/// (21,153 rows, one a subject) and `bsbm:productFeature` (212,342, about 21
/// a subject), a subject cost 27 to 33 rows of the pass in memory and 49 to
/// 122 on file, the most on the label run.
pub(crate) const LOCATED_CODE_ROWS: usize = 256;

/// What one row of a located subject's run costs checked, in rows of the
/// pass: the codes the view pins past the base's prefix (a bound graph)
/// read off the base at the row. The runs hold the subjects' rows in every
/// graph, kept or not, so their reads are weighed against the pass apart
/// from the subjects' searches. On predicates of 20,096 and 200,096 rows in
/// the default graph, whose kept subjects held 17 to 32,784 rows of them in
/// another graph too, a row read cost 1.1 to 1.6 rows of the pass on file
/// and 0.3 to 0.6 in memory.
pub(crate) const CHECKED_ROW_ROWS: usize = 3;

/// Whether `lookups` lookups costing `cost` rows of the pass each cost less
/// than a pass over the view's `rows` rows, its fixed cost included. The
/// costs are about twice what a lookup was measured to cost against the
/// pass, in memory and on file (a search over views of 1,000 to 32,000
/// rows, a location over runs of 21,153 and 212,342), so a lookup taken
/// beats the pass by a margin: a search allows 16 codes plus one per 512
/// rows, a location 32 subjects plus one per 256.
pub(crate) fn cheaper_than_pass(lookups: usize, cost: usize, rows: usize) -> bool {
    lookups.saturating_mul(cost) <= rows.saturating_add(PASS_FIXED_ROWS)
}

// ── In memory (`memory.rs`) ─────────────────────────────────────────────

/// Rows a decode reads per selected row, at most, for a piece to be decoded
/// and compared rather than read row by row through the column's probe: one
/// probe read costs as much as decoding many rows, so ids sparser than this
/// are cheaper read in place.
pub(super) const KEEP_DECODE_ROWS_PER_ID: usize = 16;

/// What one code of a set costs searched in the whole of a sorted column,
/// in probe reads, against a pass over an id list: the column's encoding
/// searched for its bounds ([`SortedColumn::runs`](super::SortedColumn::runs)),
/// whatever the column's length. On a BSBM-shaped base of 3.37 M rows, a
/// subject cost 0.29 to 0.33 µs searched so, where a pass over the 209,207
/// rows of a predicate's id list cost 0.61 to 0.71 ms: 5 to 7 probe reads at
/// the pass's [`KEEP_DECODE_ROWS_PER_ID`] rows a read.
const WHOLE_COLUMN_SEARCH_READS: usize = 8;

/// What a keep that declines its search does instead, which the search is
/// weighed against.
#[derive(Clone, Copy, Debug)]
pub(super) enum Declined {
    /// A pass over the selected rows.
    Pass,
    /// A pending compare of the selected rows, then the keep over its
    /// matches, by a search or a pass.
    Compare,
}

/// Whether searching `window` (a run of the sorted base that the keep's
/// column orders, of a column of `column_rows` rows) for the rows `keep`
/// admits costs less than what `declined` does over the `selected` rows: a
/// range is always two lower bounds; a set's searches, one per code, are
/// counted in probe reads against a pass that reads each row through the
/// probe up to [`SCATTERED_POINT_READ_MAX_ROWS`] rows, one probe read
/// (`value_at`) a row, and decodes them when wider, a probe read costing
/// [`KEEP_DECODE_ROWS_PER_ID`] decoded rows. A code costs
/// [`WHOLE_COLUMN_SEARCH_READS`] against a pass over an id list, which only
/// the whole column holds, else ⌊log2 window⌋ + 1, one at each step of a
/// bounded search.
///
/// The whole column's encoding also searches a pass over every row, or a
/// pending compare's rows, but their declines cost less than an id list's
/// pass, so their searches keep the bounded price. Over a BSBM-shaped base of
/// 3.37 M rows, a pass over every row took 1.1 ns a row, where one over a
/// predicate's id list took 3.6 ns or more; and a pattern's compare took 0.05
/// to 1.6 ms, where the pass over its rows is priced at about 10 ms.
pub(super) fn searches_cost_less(
    keep: &Keep,
    window: &Range<usize>,
    column_rows: usize,
    selected: usize,
    declined: Declined,
) -> bool {
    let Keep::Set(codes) = keep else {
        return true;
    };
    let over_ids = window.len() == column_rows && selected < column_rows;
    let per_code = match declined {
        Declined::Pass if over_ids => WHOLE_COLUMN_SEARCH_READS,
        _ => window.len().max(1).ilog2() as usize + 1,
    };
    let searches = codes.len().saturating_mul(per_code);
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
/// read off it in base order (`served/keep.rs`), against the run reading
/// its subjects at each row. On BSBM-10K's `index:posg` runs of
/// `rdfs:label` (21,153 rows, one a subject) and `bsbm:productFeature`
/// (212,342, about 21 a subject), in memory
/// and on file, counted or read, the run's test of a subject set cost 0.3
/// to 0.9 times the location at 41 and 52 rows a subject, and 1.02 to 2.2
/// times at 165 and 207; at 64 rows a subject, no measured set the run
/// tests costs more than the general match.
pub(crate) const LOCATED_TEST_ROWS: u64 = 64;

/// Whether `lookups` of the general match, at `per_lookup` rows of a
/// located run's test each ([`SEARCHED_TEST_ROWS`], [`LOCATED_TEST_ROWS`],
/// or what a test forced on this thread), cost less than the run's test of
/// its `rows` rows.
pub(crate) fn lookups_cost_less(lookups: usize, per_lookup: u64, rows: u64) -> bool {
    #[cfg(test)]
    let per_lookup = crate::store::test_hooks::forced_lookup_test_rows().unwrap_or(per_lookup);
    (lookups as u64).saturating_mul(per_lookup) < rows
}

/// Rows of its view whose checks the general match reads for one row of a
/// located run's test, on a gap run of a copy index (its graph checked row
/// by row): it reads them at every row of the view before any lookup, to
/// find the rows they pass (`FileServePlan::located_span` on file, the
/// checked run's row ids in memory), at about half the test's cost a row.
/// Over `(? p ? g1)` on `index:posg`, 100,000 rows in two graphs by turns,
/// that read cost 39 instructions a row of the view on file and 48 in
/// memory, against 79 and 75 a row of the run's test (callgrind). Where
/// the graphs cluster by object, a file's scan prunes most of that read
/// and its pass reads the rows the check passes as one range: there a set
/// the run tests between the two cut-offs costs a count 1.3 to 1.5 times
/// the general match's on file, but a 64-row window half of it.
pub(crate) const GAP_VIEW_ROWS_PER_TEST_ROW: u64 = 2;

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
/// row listed, or what a test forced on this thread). At 1.1 to 1.6 times
/// what a code was measured to cost in rows of the cheapest test (1.9 to
/// 2.5 of the median one), and 2 to 4 times what a row cost, the rule
/// could list 208 of 484 measured reads (counts, whole reads and windows
/// of 1 to 1,000 rows, in memory and on file), each faster listed than
/// tested, at 0.69 of the test's time at most; together the 484 took 249
/// ms by the rule, 400 ms tested, and 240 ms each read the faster way. It
/// passes up a code's long run, whose rows list cheaper than that: one
/// class's 100,000 rows of 336,255 counted listed in 0.24 of the test's
/// time.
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

/// The search from which a listing takes the codes not yet searched to list
/// as many rows each as those searched did ([`listing_pays`]): before it, a
/// long run among the first codes would end a listing the others make
/// cheap; from it, a set of runs too long to list ends at that search
/// rather than near its last, where the rows listed alone would show it.
const PROJECTED_SEARCHES: usize = 16;

/// Whether listing a set of `codes` codes on a reference run of `rows` rows
/// costs less than the run's test for a window reaching `reach` of its
/// matches (`usize::MAX`: all of them), its first `searched` codes' runs
/// having listed `listed` rows ([`listing_costs_less`]): weighed before the
/// first search, and after each with the rows listed so far, or from the
/// [`PROJECTED_SEARCHES`]th on with those the codes not yet searched would
/// list at the same rate. The test reads the run in order and stops at the
/// window's last kept row, having read at least its first block, of `first`
/// rows: the kept rows taken as spread evenly, as many as the rows listed,
/// and at least one a code, a window short of them all reads its share of
/// the run. A listing this ends has spent its searches alone, its row ids
/// read after the last: fewer than its codes, which cost less than the test
/// where the listing began.
pub(crate) fn listing_pays(
    codes: usize,
    searched: usize,
    listed: u64,
    rows: u64,
    reach: usize,
    first: u64,
) -> bool {
    let listed = match searched < PROJECTED_SEARCHES {
        true => listed,
        false => listed.saturating_mul(codes as u64) / searched as u64,
    };
    let kept = listed.max(codes as u64).max(1);
    let tested = (reach as u64).saturating_mul(rows) / kept;
    listing_costs_less(codes, listed, tested.max(first).min(rows))
}

/// Whether a window that [`listing_pays`] left to test a set of `codes`
/// codes on a reference run, having read the first `tested` of the run's
/// `rows` rows without filling, takes its next step to list the rest of
/// them instead: while the codes are not yet searched (`listed`: `None`),
/// their searches, once the test has cost more rows than they do; once
/// they have shown the rows their runs list, the listing, once the test has
/// cost more than all of it. Either step is taken only while it costs less
/// than the rest of the run's test. That estimate takes the rows the codes
/// list as all in the run, so a set the run rarely holds would have the
/// window read the whole run; this way a window costs about twice the
/// cheaper of its test and the listing at most, and the rows of the block
/// it reads past a step.
pub(crate) fn relisting_pays(codes: usize, listed: Option<u64>, tested: u64, rows: u64) -> bool {
    let rest = rows.saturating_sub(tested);
    match listed {
        None => listing_costs_less(codes, 0, tested) && listing_costs_less(codes, 0, rest),
        Some(listed) => {
            listing_costs_less(codes, listed, tested) && listing_costs_less(0, listed, rest)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A search takes up to 16 codes plus one per 512 rows of the view, a
    /// location up to 32 subjects plus one per 256.
    #[test]
    fn lookups_are_bounded_by_the_pass() {
        assert!(cheaper_than_pass(16, SEARCHED_CODE_ROWS, 0));
        assert!(!cheaper_than_pass(17, SEARCHED_CODE_ROWS, 0));
        assert!(cheaper_than_pass(17, SEARCHED_CODE_ROWS, 512));
        assert!(cheaper_than_pass(2_064, SEARCHED_CODE_ROWS, 1 << 20));
        assert!(!cheaper_than_pass(2_065, SEARCHED_CODE_ROWS, 1 << 20));
        assert!(cheaper_than_pass(32, LOCATED_CODE_ROWS, 0));
        assert!(!cheaper_than_pass(33, LOCATED_CODE_ROWS, 255));
        assert!(cheaper_than_pass(33, LOCATED_CODE_ROWS, 256));
        assert!(!cheaper_than_pass(usize::MAX, LOCATED_CODE_ROWS, 1 << 20));
    }

    /// A graph-bound location reads its subjects' rows in every graph up to
    /// 2,730 plus one per 3 rows of the view.
    #[test]
    fn checked_rows_are_bounded_by_the_pass() {
        assert!(cheaper_than_pass(2_730, CHECKED_ROW_ROWS, 0));
        assert!(!cheaper_than_pass(2_731, CHECKED_ROW_ROWS, 0));
        assert!(cheaper_than_pass(2_731, CHECKED_ROW_ROWS, 3));
        assert!(cheaper_than_pass(9_429, CHECKED_ROW_ROWS, 20_096));
        assert!(!cheaper_than_pass(9_430, CHECKED_ROW_ROWS, 20_096));
    }

    /// A located run declines a keep the general match looks up while the
    /// run holds more rows per lookup than one costs: 64 a search, 64 a
    /// subject located.
    #[test]
    fn lookups_beat_a_located_test_past_their_rows() {
        assert!(!lookups_cost_less(1, SEARCHED_TEST_ROWS, 64));
        assert!(lookups_cost_less(1, SEARCHED_TEST_ROWS, 65));
        assert!(!lookups_cost_less(2, SEARCHED_TEST_ROWS, 128));
        assert!(!lookups_cost_less(16, LOCATED_TEST_ROWS, 1_024));
        assert!(lookups_cost_less(16, LOCATED_TEST_ROWS, 1_025));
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

    /// A listing of 64 codes and 100 rows, 4,896 rows of the test, is
    /// weighed against the whole run for a read of every row, and against
    /// a window's share of it, the first block at least: a window reaching
    /// 5 of the 100 kept rows of a 100,000-row run reads 5,000 of its rows,
    /// one reaching 1 a first block of 4,096. A listing of 16 codes and 128
    /// rows, 2,048 rows of the test, costs less than that first block, but
    /// more than the window's share, 781 rows, where the first block is 64.
    /// From the sixteenth search, the codes not yet searched list as many
    /// rows each as those searched: 32 codes whose first 16 listed 160 rows
    /// list 320, 4,608 rows of the test; at the fifteenth, the 150 rows
    /// listed cost 3,248.
    #[test]
    fn listing_weighs_the_rows_a_window_reaches() {
        assert!(!listing_pays(64, 64, 100, 4_896, usize::MAX, 4_096));
        assert!(listing_pays(64, 64, 100, 4_897, usize::MAX, 4_096));
        assert!(listing_pays(64, 64, 100, 100_000, 5, 4_096));
        assert!(!listing_pays(64, 64, 100, 100_000, 1, 4_096));
        assert!(listing_pays(16, 16, 128, 100_000, 1, 4_096));
        assert!(!listing_pays(16, 16, 128, 100_000, 1, 64));
        assert!(!listing_pays(32, 16, 160, 4_608, usize::MAX, 4_096));
        assert!(listing_pays(32, 16, 160, 4_609, usize::MAX, 4_096));
        assert!(!listing_pays(32, 15, 150, 3_248, usize::MAX, 4_096));
        assert!(listing_pays(32, 15, 150, 3_249, usize::MAX, 4_096));
        assert!(!listing_pays(1, 0, 0, 64, usize::MAX, 4_096));
        assert!(listing_pays(1, 0, 0, 65, usize::MAX, 4_096));
    }

    /// A window left to test a set of 61 codes searches them, 3,904 rows of
    /// the test, once it has tested more rows than that, while they cost
    /// less than the rest of the run's test; and lists the 65 rows they
    /// list, 520 more, once it has tested more than the whole listing's
    /// 4,424 rows, while those 520 cost less than the rest.
    #[test]
    fn relisting_follows_the_rows_the_test_has_cost() {
        assert!(!relisting_pays(61, None, 3_904, 100_000));
        assert!(relisting_pays(61, None, 3_905, 100_000));
        assert!(!relisting_pays(61, None, 5_000, 8_904));
        assert!(relisting_pays(61, None, 5_000, 8_905));
        assert!(!relisting_pays(61, Some(65), 4_424, 100_000));
        assert!(relisting_pays(61, Some(65), 4_425, 100_000));
        assert!(!relisting_pays(61, Some(65), 5_000, 5_520));
        assert!(relisting_pays(61, Some(65), 5_000, 5_521));
    }

    /// A set's search of a whole column costs 8 probe reads a code against a
    /// pass over an id list, and ⌊log2 rows⌋ + 1 against any other decline,
    /// whichever search runs: a pass over a run, every row of the column
    /// included, or a pending compare. A pass reads up to 256 rows one at a
    /// time and decodes wider ones at 16 a read. A range is always searched.
    #[test]
    fn searches_are_priced_by_how_the_column_is_searched() {
        // Over a column of 3,000 rows.
        let searched = |codes: u64, window: Range<usize>, selected, declined| {
            searches_cost_less(&Keep::set(0..codes), &window, 3_000, selected, declined)
        };
        let (pass, compare) = (Declined::Pass, Declined::Compare);
        // 600 rows of an id list: 37 reads; 4 codes cost 32, 5 cost 40.
        assert!(searched(4, 0..3_000, 600, pass));
        assert!(!searched(5, 0..3_000, 600, pass));
        // 200 rows read one at a time: 24 codes cost 192, 25 cost 200.
        assert!(searched(24, 0..3_000, 200, pass));
        assert!(!searched(25, 0..3_000, 200, pass));
        // Every row, 187 reads decoded, passed or compared: 12 reads a code;
        // 15 codes cost 180, 16 cost 192.
        for declined in [pass, compare] {
            assert!(searched(15, 0..3_000, 3_000, declined));
            assert!(!searched(16, 0..3_000, 3_000, declined));
        }
        // A run of 2,000 rows, 125 reads decoded: 11 reads a code; 11 codes
        // cost 121, 12 cost 132.
        assert!(searched(11, 500..2_500, 2_000, pass));
        assert!(!searched(12, 500..2_500, 2_000, pass));
        let range = Keep::range(0..1 << 20);
        assert!(searches_cost_less(&range, &(0..3_000), 3_000, 1, pass));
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
