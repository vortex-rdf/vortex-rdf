//! The planner's questions, answered as the rules they replace answered
//! them: each rule's own cases restated as questions, and every question
//! checked against a copy of its rule over values at and around each
//! boundary.

use std::ops::Range;

use super::{Declined, Pick, Question, RunLookup, decide};

/// A search takes up to 16 codes plus one per 512 rows of the view, a
/// location up to 32 subjects plus one per 256.
#[test]
fn lookups_are_bounded_by_the_pass() {
    let search = |codes, rows| decide(Question::ServedSearch { codes, rows }).is_lookup();
    let locate = |subjects, rows| decide(Question::ServedLocate { subjects, rows }).is_lookup();
    assert!(search(16, 0));
    assert!(!search(17, 0));
    assert!(search(17, 512));
    assert!(search(2_064, 1 << 20));
    assert!(!search(2_065, 1 << 20));
    assert!(locate(32, 0));
    assert!(!locate(33, 255));
    assert!(locate(33, 256));
    assert!(!locate(usize::MAX, 1 << 20));
}

/// A graph-bound location reads its subjects' rows in every graph up to
/// 2,730 plus one per 3 rows of the view.
#[test]
fn checked_rows_are_bounded_by_the_pass() {
    let read =
        |located, view_rows| decide(Question::LocatedRowsRead { located, view_rows }).is_lookup();
    assert!(read(2_730, 0));
    assert!(!read(2_731, 0));
    assert!(read(2_731, 3));
    assert!(read(9_429, 20_096));
    assert!(!read(9_430, 20_096));
}

/// A located run declines a keep the general match looks up while the
/// run holds more rows per lookup than one costs: 64 a search, 64 a
/// subject located.
#[test]
fn lookups_beat_a_located_test_past_their_rows() {
    use RunLookup::{Located, Searched};
    let run = |lookups, lookup, rows| {
        decide(Question::RunDecline {
            lookups,
            lookup,
            copy: false,
            view_rows: 0,
            checked: 0,
            rows,
        })
        .is_lookup()
    };
    assert!(!run(1, Searched, 64));
    assert!(run(1, Searched, 65));
    assert!(!run(2, Searched, 128));
    assert!(!run(16, Located, 1_024));
    assert!(run(16, Located, 1_025));
    assert!(!run(usize::MAX, Located, u64::MAX));
}

/// A run longer than a checked run is read row by row declines whatever
/// its keeps: past the gap rows, not at them.
#[test]
fn runs_past_the_gap_rows_decline() {
    let length = |rows| {
        decide(Question::RunLength {
            rows,
            gap_rows: 1 << 23,
        })
    };
    assert_eq!(length(1 << 23), Pick::Pass);
    assert_eq!(length((1 << 23) + 1), Pick::Lookup);
}

/// On a copy index's run, a keep declines only while the general match
/// looks it up rather than passing over its view, at 512 rows of that
/// pass a code searched and 256 a subject located, beyond its fixed 8,192.
#[test]
fn copy_runs_decline_only_where_the_general_match_looks_up_for_less() {
    let run = |lookups, lookup, view_rows, rows| {
        decide(Question::RunDecline {
            lookups,
            lookup,
            copy: true,
            view_rows,
            checked: 0,
            rows,
        })
    };
    // 17 searches cost 8,704 rows of the pass, more than its 8,192.
    assert_eq!(run(17, RunLookup::Searched, 0, 1 << 20), Pick::Pass);
    // 16 cost 8,192, and the run's test of 1,025 rows more than their 1,024.
    assert_eq!(run(16, RunLookup::Searched, 0, 1_025), Pick::Lookup);
    // 33 locations cost 8,448, more than a pass over 255 rows, 8,447.
    assert_eq!(run(33, RunLookup::Located, 255, 1 << 20), Pick::Pass);
    // Over 256 rows they fit, and the test of 2,113 rows costs more than 2,112.
    assert_eq!(run(33, RunLookup::Located, 256, 2_113), Pick::Lookup);
}

/// The checks the general match reads first, at every row of a gap run's
/// view, count at half a row of the run's test each.
#[test]
fn checks_read_first_halve_the_rows_tested() {
    let run = |checked| {
        decide(Question::RunDecline {
            lookups: 1,
            lookup: RunLookup::Searched,
            copy: false,
            view_rows: 0,
            checked,
            rows: 129,
        })
    };
    // 128 checks leave 65 rows tested, more than a search's 64.
    assert_eq!(run(128), Pick::Lookup);
    // 130 leave 64, no more.
    assert_eq!(run(130), Pick::Pass);
}

/// A lookup price forced on the thread prices the run's test of the
/// general match's lookups, and neither the served questions nor the
/// served price inside a copy run's decline.
#[test]
fn forced_lookup_rows_price_only_the_run_test() {
    let _rows = crate::store::test_hooks::ForcedLookupTestRows::set(1);
    let decline = Question::RunDecline {
        lookups: 16,
        lookup: RunLookup::Located,
        copy: false,
        view_rows: 0,
        checked: 0,
        rows: 17,
    };
    assert_eq!(decide(decline), Pick::Lookup);
    assert_eq!(
        decide(Question::ServedSearch { codes: 17, rows: 0 }),
        Pick::Pass
    );
    let copy = Question::RunDecline {
        lookups: 17,
        lookup: RunLookup::Searched,
        copy: true,
        view_rows: 0,
        checked: 0,
        rows: 1 << 20,
    };
    assert_eq!(decide(copy), Pick::Pass);
}

/// Questions 1 to 3, 7 and 8 answer as the rules they replace, at every
/// pair of values around each boundary and on samples past them.
#[test]
fn served_and_run_questions_match_today() {
    let values = values();
    for &a in &values {
        for &b in &values {
            let (n, r) = (wide(a), wide(b));
            let search = decide(Question::ServedSearch { codes: n, rows: r });
            assert_eq!(
                search.is_lookup(),
                today::cheaper_than_pass(n, today::SEARCHED_CODE_ROWS, r),
                "search {n} {r}"
            );
            let locate = decide(Question::ServedLocate {
                subjects: n,
                rows: r,
            });
            assert_eq!(
                locate.is_lookup(),
                today::cheaper_than_pass(n, today::LOCATED_CODE_ROWS, r),
                "locate {n} {r}"
            );
            let read = decide(Question::LocatedRowsRead {
                located: n,
                view_rows: r,
            });
            assert_eq!(
                read.is_lookup(),
                today::cheaper_than_pass(n, today::CHECKED_ROW_ROWS, r),
                "read {n} {r}"
            );
            let length = decide(Question::RunLength {
                rows: a,
                gap_rows: b,
            });
            assert_eq!(length.is_lookup(), a > b, "length {a} {b}");
        }
    }
    pairs_then_samples(4, 200_000, |facts| {
        let &[lookups, view_rows, checked, rows] = facts else {
            unreachable!()
        };
        let lookups = wide(lookups);
        for (lookup, per_lookup, per_pass) in [
            (
                RunLookup::Searched,
                today::SEARCHED_TEST_ROWS,
                today::SEARCHED_CODE_ROWS,
            ),
            (
                RunLookup::Located,
                today::LOCATED_TEST_ROWS,
                today::LOCATED_CODE_ROWS,
            ),
        ] {
            for copy in [false, true] {
                let question = Question::RunDecline {
                    lookups,
                    lookup,
                    copy,
                    view_rows,
                    checked,
                    rows,
                };
                let want = today::run_declines(
                    lookups, per_lookup, per_pass, copy, view_rows, checked, rows,
                );
                assert_eq!(decide(question).is_lookup(), want, "{question:?}");
            }
        }
    });
}

/// A set's search of a whole column costs 8 probe reads a code against a
/// pass over an id list, and ⌊log2 rows⌋ + 1 against any other decline,
/// whichever search runs: a pass over a run, every row of the column
/// included, or a pending compare. A pass reads up to 256 rows one at a
/// time and decodes wider ones at 16 a read. A range is always searched.
#[test]
fn searches_are_priced_by_how_the_column_is_searched() {
    // Over a column of 3,000 rows.
    let searched = |codes, window: Range<usize>, selected, declined| {
        decide(Question::MemorySearch {
            codes: Some(codes),
            window_rows: window.len(),
            column_rows: 3_000,
            selected,
            declined,
        })
        .is_lookup()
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
    let range = Question::MemorySearch {
        codes: None,
        window_rows: 3_000,
        column_rows: 3_000,
        selected: 1,
        declined: pass,
    };
    assert_eq!(decide(range), Pick::Lookup);
}

/// Question 4 answers as the rule it replaces, for a set and a range and
/// either decline, at every pair of values around each boundary and on
/// samples past them.
#[test]
fn memory_search_matches_today() {
    pairs_then_samples(4, 200_000, |facts| {
        let &[codes, window_rows, column_rows, selected] = facts else {
            unreachable!()
        };
        let (window_rows, column_rows, selected) =
            (wide(window_rows), wide(column_rows), wide(selected));
        for codes in [Some(wide(codes)), None] {
            for declined in [Declined::Pass, Declined::Compare] {
                let question = Question::MemorySearch {
                    codes,
                    window_rows,
                    column_rows,
                    selected,
                    declined,
                };
                let want =
                    today::searches_cost_less(codes, window_rows, column_rows, selected, declined);
                assert_eq!(decide(question).is_lookup(), want, "{question:?}");
            }
        }
    });
}

/// A set is looked up while it has at most one code per sixteen rows of
/// the selection, rounded up.
#[cfg(feature = "file-io")]
#[test]
fn located_sets_are_bounded_by_the_selection() {
    let located = |codes, rows| decide(Question::FileLocate { codes, rows }).is_lookup();
    assert!(located(1, 1));
    assert!(located(1, 16));
    assert!(!located(2, 16));
    assert!(located(2, 17));
    assert!(located(500_000, 8_000_000));
    assert!(!located(500_001, 8_000_000));
    assert!(!located(1, 0));
}

/// A keep reads the rows it tests point by point up to 4,096 of them.
#[cfg(feature = "file-io")]
#[test]
fn point_reads_take_at_most_4096_rows() {
    assert_eq!(decide(Question::FilePoints { selected: 0 }), Pick::Lookup);
    assert_eq!(
        decide(Question::FilePoints { selected: 4_096 }),
        Pick::Lookup
    );
    assert_eq!(decide(Question::FilePoints { selected: 4_097 }), Pick::Pass);
}

/// Questions 5 and 6 answer as the rules they replace, at every value and
/// pair of values around each boundary.
#[cfg(feature = "file-io")]
#[test]
fn file_questions_match_today() {
    let values = values();
    for &a in &values {
        let selected = wide(a);
        let points = decide(Question::FilePoints { selected });
        assert_eq!(
            points.is_lookup(),
            selected <= today::POINT_KEEP_MAX_ROWS,
            "points {selected}"
        );
        for &b in &values {
            let (codes, rows) = (wide(a), wide(b));
            let locate = decide(Question::FileLocate { codes, rows });
            assert_eq!(
                locate.is_lookup(),
                today::set_is_located(codes, rows),
                "locate {codes} {rows}"
            );
        }
    }
}

/// A fact as a `usize`, past `usize::MAX` saturated.
fn wide(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

/// The values each fact takes: 0 to 3; one either side of each power of
/// two to 2^40 and the power itself; the rules' measured boundaries, each
/// with its neighbours; and either side of `u32::MAX`, and `u64::MAX`
/// (`usize::MAX` where a fact is a `usize`).
fn values() -> Vec<u64> {
    let mut values: Vec<u64> = (0..=3).collect();
    for k in 1..=40 {
        let power = 1u64 << k;
        values.extend([power - 1, power, power + 1]);
    }
    for boundary in [3u64, 8, 16, 64, 256, 512, 2_730, 2_731, 4_096, 8_192] {
        values.extend([boundary - 1, boundary, boundary + 1]);
    }
    let max = u64::from(u32::MAX);
    values.extend([max - 1, max, max + 1, u64::MAX]);
    values.sort_unstable();
    values.dedup();
    values
}

/// Runs `check` on `n` facts: every pair of them crossed at all
/// [`values`] with the others at 4,096, then `samples` draws of xorshift64
/// (seed `0x9E37_79B9_7F4A_7C15`), each fact one of the values or, every
/// other draw, a random value of random width.
fn pairs_then_samples(n: usize, samples: usize, mut check: impl FnMut(&[u64])) {
    let values = values();
    let mut facts = vec![4_096u64; n];
    for i in 0..n {
        for j in i + 1..n {
            for &a in &values {
                for &b in &values {
                    facts.fill(4_096);
                    facts[i] = a;
                    facts[j] = b;
                    check(&facts);
                }
            }
        }
    }
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..samples {
        for fact in facts.iter_mut() {
            let draw = next();
            *fact = match draw & 1 {
                0 => values[(draw >> 1) as usize % values.len()],
                _ => next() >> ((draw >> 1) % 64),
            };
        }
        check(&facts);
    }
}

/// The rules the questions replace, as they read before the planner.
mod today {
    use super::Declined;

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

    /// `looked_up`'s weighing of a located run's keep, from `lookups` of the
    /// general match at `per_lookup` rows of the run's test and `per_pass`
    /// rows of the general match's pass each.
    pub(crate) fn run_declines(
        lookups: usize,
        per_lookup: u64,
        per_pass: usize,
        copy: bool,
        view_rows: u64,
        checked: u64,
        rows: u64,
    ) -> bool {
        let view = usize::try_from(view_rows).unwrap_or(usize::MAX);
        let tested = rows.saturating_sub(checked / GAP_VIEW_ROWS_PER_TEST_ROW);
        (!copy || cheaper_than_pass(lookups, per_pass, view))
            && lookups_cost_less(lookups, per_lookup, tested)
    }

    // ── In memory (`query/keep/memory.rs`) ──────────────────────────────────

    /// Rows a decode reads per selected row, at most, for a piece to be decoded
    /// and compared rather than read row by row through the column's probe: one
    /// probe read costs as much as decoding many rows, so ids sparser than this
    /// are cheaper read in place.
    const KEEP_DECODE_ROWS_PER_ID: usize = 16;

    /// What one code of a set costs searched in the whole of a sorted column,
    /// in probe reads, against a pass over an id list: the column's encoding
    /// searched for its bounds
    /// ([`SortedColumn::runs`](crate::store::query::keep::SortedColumn::runs)),
    /// whatever the column's length. On a BSBM-shaped base of 3.37 M rows, a
    /// subject cost 0.29 to 0.33 µs searched so, where a pass over the 209,207
    /// rows of a predicate's id list cost 0.61 to 0.71 ms: 5 to 7 probe reads at
    /// the pass's [`KEEP_DECODE_ROWS_PER_ID`] rows a read.
    const WHOLE_COLUMN_SEARCH_READS: usize = 8;

    /// Rows up to which a keep's row tests read row by row, one probe read a
    /// row (`view/selection.rs`).
    const SCATTERED_POINT_READ_MAX_ROWS: u64 = 256;

    /// `keep_sorted_run`'s weighing of its search of a window of
    /// `window_rows` rows, for a set of `codes` codes or a range (`None`).
    pub(crate) fn searches_cost_less(
        codes: Option<usize>,
        window_rows: usize,
        column_rows: usize,
        selected: usize,
        declined: Declined,
    ) -> bool {
        let Some(codes) = codes else {
            return true;
        };
        let over_ids = window_rows == column_rows && selected < column_rows;
        let per_code = match declined {
            Declined::Pass if over_ids => WHOLE_COLUMN_SEARCH_READS,
            _ => window_rows.max(1).ilog2() as usize + 1,
        };
        let searches = codes.saturating_mul(per_code);
        let pass = if selected as u64 <= SCATTERED_POINT_READ_MAX_ROWS {
            selected
        } else {
            selected / KEEP_DECODE_ROWS_PER_ID
        };
        searches < pass
    }

    // ── On file (`query/keep/file.rs`) ──────────────────────────────────────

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
    pub(crate) fn set_is_located(codes: usize, rows: usize) -> bool {
        codes <= rows.div_ceil(LOCATED_SET_ROWS_PER_CODE)
    }

    /// The most selected rows a keep tests by point reads at the rows rather
    /// than a pass over the splits holding them
    /// ([`kept_point_ids`](crate::store::scan::file_reads::kept_point_ids)).
    #[cfg(feature = "file-io")]
    pub(crate) const POINT_KEEP_MAX_ROWS: usize = 4096;
}
