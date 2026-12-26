//! The planner's questions, answered by their rules: each rule's own cases
//! restated as questions, and every question checked against a copy of its
//! rule over values at and around each boundary.

use std::ops::Range;

use super::{
    Declined, Pick, Question, RunLookup, decide, locates_over_any_view, moves_to_some_base,
};
use crate::observe::Recorder;
use crate::store::test_hooks::ForcedPick;

/// A search takes up to 64 codes plus one per 128 rows of the view, as
/// does a location its subjects.
#[test]
fn lookups_are_bounded_by_the_pass() {
    let search = |codes, rows| {
        decide(Question::ServedSearch {
            codes,
            rows,
            pending: false,
        })
        .is_lookup()
    };
    let locate = |subjects, rows| decide(Question::ServedLocate { subjects, rows }).is_lookup();
    assert!(search(64, 0));
    assert!(!search(65, 0));
    assert!(search(65, 128));
    assert!(search(8_256, 1 << 20));
    assert!(!search(8_257, 1 << 20));
    assert!(locate(64, 0));
    assert!(!locate(65, 127));
    assert!(locate(65, 128));
    assert!(locate(8_256, 1 << 20));
    assert!(!locate(8_257, 1 << 20));
    assert!(!locate(usize::MAX, 1 << 20));
}

/// Over a run whose rows are pending, a search takes up to 51 codes plus
/// one per 160 rows of the run: each code's search, and the check of the
/// rows it finds.
#[test]
fn pending_searches_pay_their_checks() {
    let search = |codes, rows| {
        decide(Question::ServedSearch {
            codes,
            rows,
            pending: true,
        })
        .is_lookup()
    };
    assert!(search(51, 0));
    assert!(!search(52, 0));
    assert!(search(52, 128));
    assert!(search(1_378, 212_342));
    assert!(!search(1_379, 212_342));
    assert!(!search(usize::MAX, 1 << 20));
}

/// A lookup over a pending run checks the rows it found alone while, at a
/// row of the run's whole check each in memory and three on file, and 48
/// more a run, they cost fewer rows than the run: else the run is checked
/// whole.
#[test]
fn found_rows_are_bounded_by_the_run() {
    let alone = |found, runs, rows, on_file| {
        decide(Question::FoundRowsCheck {
            found,
            runs,
            rows,
            on_file,
        })
        .is_lookup()
    };
    assert!(alone(800, 1, 8_000, false));
    assert!(alone(7_951, 1, 8_000, false));
    assert!(!alone(7_952, 1, 8_000, false));
    assert!(!alone(7_980, 1, 8_000, false));
    assert!(alone(2_650, 1, 8_000, true));
    assert!(!alone(2_651, 1, 8_000, true));
    assert!(alone(100, 10, 781, true));
    assert!(!alone(100, 10, 780, true));
    assert!(!alone(0, 0, 0, false));
    assert!(!alone(u64::MAX, usize::MAX, u64::MAX, true));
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
/// looks it up rather than passing over its view, at 128 rows of that
/// pass a code searched or a subject located, beyond its fixed 8,192.
#[test]
fn copy_runs_decline_only_where_the_general_match_looks_up_for_less() {
    let run = |lookups, lookup, view_rows, rows| {
        decide(Question::RunDecline {
            lookups,
            lookup,
            copy: true,
            view_rows,
            rows,
        })
    };
    // 65 searches cost 8,320 rows of the pass, more than its 8,192.
    assert_eq!(run(65, RunLookup::Searched, 0, 1 << 20), Pick::Pass);
    // 64 cost 8,192, and the run's test of 4,097 rows more than their 4,096.
    assert_eq!(run(64, RunLookup::Searched, 0, 4_097), Pick::Lookup);
    // 65 locations cost 8,320, more than a pass over 127 rows, 8,319.
    assert_eq!(run(65, RunLookup::Located, 127, 1 << 20), Pick::Pass);
    // Over 128 rows they fit, and the test of 4,161 rows costs more than 4,160.
    assert_eq!(run(65, RunLookup::Located, 128, 4_161), Pick::Lookup);
}

/// The general match locates 64 subjects on a copy index's run rather than
/// pass over any view, one of no rows too, at 128 rows of the pass each
/// within its fixed 8,192, but not 65 over a view of none (8,320 rows): as a
/// run's decline prices them.
#[test]
fn copy_runs_locate_64_subjects_over_any_view() {
    let declines = |lookups| {
        decide(Question::RunDecline {
            lookups,
            lookup: RunLookup::Located,
            copy: true,
            view_rows: 0,
            rows: u64::MAX,
        })
        .is_lookup()
    };
    for lookups in [0, 1, 64, 65, 1_000] {
        assert_eq!(
            locates_over_any_view(lookups),
            declines(lookups),
            "{lookups}"
        );
    }
    assert!(locates_over_any_view(64));
    assert!(!locates_over_any_view(65));
}

/// A copy index's gap run declines a set on the slot it sorts only while
/// the general match searches the set rather than pass over its view, at
/// 160 rows of that pass a code, beyond its fixed 8,192, and serves it for
/// less than the run's test of the set's span: 2,048 rows of that test, 64
/// a code and 3 a row its searches find.
#[test]
fn gap_runs_decline_while_the_general_match_serves_for_less() {
    let gap = |codes, found, view_rows, rows| {
        decide(Question::CopyGapDecline {
            codes,
            found,
            view_rows,
            rows,
        })
    };
    // Two codes finding 200 rows cost 2,048 + 128 + 600 = 2,776 rows.
    assert_eq!(gap(2, 200, 0, 2_776), Pick::Pass);
    assert_eq!(gap(2, 200, 0, 2_777), Pick::Lookup);
    // 51 codes cost 8,160 rows of the pass, within its 8,192; 52 cost 8,320,
    // which fit a view of 128 rows.
    assert_eq!(gap(51, 0, 0, u64::MAX), Pick::Lookup);
    assert_eq!(gap(52, 0, 0, u64::MAX), Pick::Pass);
    assert_eq!(gap(52, 0, 128, u64::MAX), Pick::Lookup);
    // The rows found saturate the cost rather than wrap it.
    assert_eq!(gap(1, u64::MAX, u64::MAX, u64::MAX), Pick::Pass);
}

/// A copy index's run moves to a subject range's rows of the quad table
/// while they cost, at 6 rows of its test each and 512 more, less than the
/// run's test: a run of 8,000 rows moves to 1,247 of them, not 1,248, and a
/// run of 512 rows to none.
#[test]
fn a_run_moves_to_base_rows_costing_less_than_its_test() {
    let moves = |base_rows, rows| decide(Question::RunToBase { base_rows, rows }).is_lookup();
    assert!(moves(1_247, 8_000));
    assert!(!moves(1_248, 8_000));
    assert!(moves(0, 513));
    assert!(!moves(0, 512));
    assert!(!moves(u64::MAX, u64::MAX));
}

/// A run of 513 rows moves to some subject range's rows of the quad table,
/// an empty range's, and one of 512 rows to none.
#[test]
fn a_run_of_512_rows_moves_to_no_base_rows() {
    assert!(moves_to_some_base(513));
    assert!(!moves_to_some_base(512));
    assert!(!moves_to_some_base(0));
}

/// A lookup price forced on the thread prices the run's test of the
/// general match's lookups, a gap run's searches as any run's, and neither
/// the served questions nor the served price inside a copy run's decline.
#[test]
fn forced_lookup_rows_price_only_the_run_test() {
    let _rows = crate::store::test_hooks::ForcedLookupTestRows::set(1);
    let decline = Question::RunDecline {
        lookups: 16,
        lookup: RunLookup::Located,
        copy: false,
        view_rows: 0,
        rows: 17,
    };
    assert_eq!(decide(decline), Pick::Lookup);
    assert_eq!(
        decide(Question::ServedSearch {
            codes: 65,
            rows: 0,
            pending: false,
        }),
        Pick::Pass
    );
    let copy = Question::RunDecline {
        lookups: 65,
        lookup: RunLookup::Searched,
        copy: true,
        view_rows: 0,
        rows: 1 << 20,
    };
    assert_eq!(decide(copy), Pick::Pass);
    // 2,048 + 2 + 600 rows, where 64 a search would cost 2,776.
    let gap = Question::CopyGapDecline {
        codes: 2,
        found: 200,
        view_rows: 0,
        rows: 2_651,
    };
    assert_eq!(decide(gap), Pick::Lookup);
}

/// Questions 1 to 3, 7 and 8 answer as the rules they replace, at every
/// pair of values around each boundary and on samples past them.
#[test]
fn served_and_run_questions_match_today() {
    let values = values();
    for &a in &values {
        for &b in &values {
            let (n, r) = (wide(a), wide(b));
            let search = decide(Question::ServedSearch {
                codes: n,
                rows: r,
                pending: false,
            });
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
    pairs_then_samples(3, 200_000, |facts| {
        let &[lookups, view_rows, rows] = facts else {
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
                    rows,
                };
                let want =
                    today::run_declines(lookups, per_lookup, per_pass, copy, view_rows, rows);
                assert_eq!(decide(question).is_lookup(), want, "{question:?}");
            }
        }
    });
}

/// A set's search of a whole column costs 8 probe reads a code against a
/// pass over an id list, and ⌊log2 rows⌋ + 1 against any other decline,
/// whichever search runs: a pass over a run, every row of the column
/// included, or a pending compare. A pass reads up to 256 rows one at a
/// time and decodes wider ones at 16 a read, and costs 64 reads more
/// whatever its rows, 384 when it decodes, except over an id list. A range
/// is always searched.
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
    // 200 rows of an id list read one at a time: 24 codes cost 192, 25
    // cost 200.
    assert!(searched(24, 0..3_000, 200, pass));
    assert!(!searched(25, 0..3_000, 200, pass));
    // Every row, 187 reads decoded and 384 more, passed or compared: 12
    // reads a code; 47 codes cost 564, 48 cost 576.
    for declined in [pass, compare] {
        assert!(searched(47, 0..3_000, 3_000, declined));
        assert!(!searched(48, 0..3_000, 3_000, declined));
    }
    // A run of 2,000 rows, 125 reads decoded and 384 more: 11 reads a
    // code; 46 codes cost 506, 47 cost 517.
    assert!(searched(46, 500..2_500, 2_000, pass));
    assert!(!searched(47, 500..2_500, 2_000, pass));
    // A run of 40 rows read one at a time, and 64 reads more: 6 reads a
    // code; 17 codes cost 102, 18 cost 108.
    assert!(searched(17, 500..540, 40, pass));
    assert!(!searched(18, 500..540, 40, pass));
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

/// A set is looked up while it has at most one code per 16 rows of the
/// selection, rounded up, or, if fewer, 64 codes plus one per 24 of the
/// selection's first 87,382 rows and one per 128 rows past them.
#[test]
fn located_sets_are_bounded_by_the_selection() {
    let located = |codes, rows| decide(Question::FileLocate { codes, rows }).is_lookup();
    assert!(!located(1, 0));
    assert!(located(1, 1));
    assert!(located(1, 16));
    assert!(!located(2, 16));
    assert!(located(2, 17));
    assert!(located(188, 3_000));
    assert!(!located(189, 3_000));
    // From 3,072 rows the pass is the cheaper.
    assert!(located(192, 3_072));
    assert!(!located(193, 3_072));
    assert!(located(234, 4_096));
    assert!(!located(235, 4_096));
    // A split's rows: 3,640 codes for them.
    assert!(located(3_704, 87_382));
    assert!(!located(3_705, 87_382));
    assert!(!located(3_705, 87_509));
    assert!(located(3_705, 87_510));
    assert!(located(5_365, 300_000));
    assert!(!located(5_366, 300_000));
    assert!(located(65_521, 8_000_000));
    assert!(!located(65_522, 8_000_000));
    assert!(!located(usize::MAX, 8_000_000));
    // At the most rows, one code per 128 of them, without overflow.
    assert!(located(usize::MAX / 256, usize::MAX));
    assert!(!located(usize::MAX / 64, usize::MAX));
}

/// A file run searches a range whatever its rows, and a set as a subject
/// set is located: while it has at most one code per 16 rows of the run,
/// rounded up, or, if fewer, 64 codes plus one per 24 of the run's first
/// 87,382 rows and one per 128 rows past them.
#[test]
fn file_searches_take_ranges_and_sets_as_located() {
    let search = |codes, rows| decide(Question::FileSearch { codes, rows }).is_lookup();
    for rows in [0, 1, 8_000_000] {
        assert!(search(None, rows), "a range over {rows} rows");
    }
    for (codes, rows) in [
        (1, 1),
        (1, 16),
        (2, 16),
        (2, 17),
        (65_521, 8_000_000),
        (65_522, 8_000_000),
    ] {
        assert_eq!(
            search(Some(codes), rows),
            today::set_is_located(codes, rows),
            "{codes} codes over {rows} rows"
        );
    }
    assert!(search(Some(2), 17));
    assert!(!search(Some(2), 16));
}

/// A keep reads the rows it tests point by point up to 4,096 of them.
#[test]
fn point_reads_take_at_most_4096_rows() {
    assert_eq!(decide(Question::FilePoints { selected: 0 }), Pick::Lookup);
    assert_eq!(
        decide(Question::FilePoints { selected: 4_096 }),
        Pick::Lookup
    );
    assert_eq!(decide(Question::FilePoints { selected: 4_097 }), Pick::Pass);
}

/// Questions 5 and 6 answer as their rules' copies, at every value and pair
/// of values around each boundary.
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

/// The listing priced against `tested` rows alone: a window reaching no row
/// reads its first block, here all `tested` rows, and nothing is projected.
fn costs_less(codes: usize, listed: u64, tested: u64) -> bool {
    decide(Question::Listing {
        codes,
        searched: 0,
        listed,
        rows: tested,
        reach: 0,
        first: tested,
        gap_rows: u64::MAX,
    })
    .is_lookup()
}

/// A reference run lists a set while its codes, at 64 rows of the test
/// each, and the rows they list, at 2 each, cost fewer rows than the
/// test reads.
#[test]
fn listing_is_bounded_by_the_test() {
    assert!(!costs_less(1, 0, 64));
    assert!(costs_less(1, 0, 65));
    assert!(!costs_less(16, 128, 1_280));
    assert!(costs_less(16, 128, 1_281));
    assert!(!costs_less(0, 1 << 22, 1 << 23));
    assert!(costs_less(0, (1 << 22) - 1, 1 << 23));
    assert!(!costs_less(usize::MAX, 0, u64::MAX));
    assert!(!costs_less(1, u64::MAX, u64::MAX));
}

/// A listing of 64 codes and 100 rows, 4,296 rows of the test, is
/// weighed against the whole run for a read of every row, and against
/// a window's share of it, the first block at least: a window reaching
/// 5 of the 100 kept rows of a 100,000-row run reads 5,000 of its rows,
/// one reaching 1 a first block of 4,096. A listing of 16 codes and 128
/// rows, 1,280 rows of the test, costs less than that first block, but
/// more than the window's share, 781 rows, where the first block is 64.
/// From the sixteenth search, the codes not yet searched list as many
/// rows each as those searched: 32 codes whose first 16 listed 160 rows
/// list 320, 2,688 rows of the test; at the fifteenth, the 150 rows
/// listed cost 2,348.
#[test]
fn listing_weighs_the_rows_a_window_reaches() {
    let pays = |codes, searched, listed, rows, reach, first| {
        decide(Question::Listing {
            codes,
            searched,
            listed,
            rows,
            reach,
            first,
            gap_rows: u64::MAX,
        })
        .is_lookup()
    };
    assert!(!pays(64, 64, 100, 4_296, usize::MAX, 4_096));
    assert!(pays(64, 64, 100, 4_297, usize::MAX, 4_096));
    assert!(pays(64, 64, 100, 100_000, 5, 4_096));
    assert!(!pays(64, 64, 100, 100_000, 1, 4_096));
    assert!(pays(16, 16, 128, 100_000, 1, 4_096));
    assert!(!pays(16, 16, 128, 100_000, 1, 64));
    assert!(!pays(32, 16, 160, 2_688, usize::MAX, 4_096));
    assert!(pays(32, 16, 160, 2_689, usize::MAX, 4_096));
    assert!(!pays(32, 15, 150, 2_348, usize::MAX, 4_096));
    assert!(pays(32, 15, 150, 2_349, usize::MAX, 4_096));
    assert!(!pays(1, 0, 0, 64, usize::MAX, 4_096));
    assert!(pays(1, 0, 0, 65, usize::MAX, 4_096));
}

/// A window left to test a set of 61 codes searches them, 3,904 rows of
/// the test, once it has tested more rows than that, while they cost
/// less than the rest of the run's test; and lists the 65 rows they
/// list, 130 more, once it has tested more than the whole listing's
/// 4,034 rows, while those 130 cost less than the rest.
#[test]
fn relisting_follows_the_rows_the_test_has_cost() {
    let relist = |codes, listed, tested, rows| {
        decide(Question::Relisting {
            codes,
            listed,
            tested,
            rows,
        })
        .is_lookup()
    };
    assert!(!relist(61, None, 3_904, 100_000));
    assert!(relist(61, None, 3_905, 100_000));
    assert!(!relist(61, None, 5_000, 8_904));
    assert!(relist(61, None, 5_000, 8_905));
    assert!(!relist(61, Some(65), 4_034, 100_000));
    assert!(relist(61, Some(65), 4_035, 100_000));
    assert!(!relist(61, Some(65), 5_000, 5_130));
    assert!(relist(61, Some(65), 5_000, 5_131));
}

/// A listing ends once its codes' runs list more rows than a checked run
/// reads row by row: past the gap rows, not at them.
#[test]
fn listing_stops_past_the_gap_rows() {
    let list = |gap_rows| {
        decide(Question::Listing {
            codes: 1,
            searched: 1,
            listed: 101,
            rows: 1 << 20,
            reach: usize::MAX,
            first: 4_096,
            gap_rows,
        })
    };
    assert_eq!(list(101), Pick::Lookup);
    assert_eq!(list(100), Pick::Pass);
}

/// Listing prices forced on the thread price every listing comparison, a
/// window's relisting included.
#[test]
fn forced_listing_rows_price_every_listing_comparison() {
    let relist = || {
        decide(Question::Relisting {
            codes: 61,
            listed: None,
            tested: 3_904,
            rows: 100_000,
        })
    };
    assert!(!costs_less(1, 0, 64));
    assert_eq!(relist(), Pick::Pass);
    let _rows = crate::store::test_hooks::ForcedListingTestRows::set((1, 1));
    assert!(costs_less(1, 0, 64));
    assert_eq!(relist(), Pick::Lookup);
}

/// Questions 9 and 10 answer as the rules they replace, the listing's cap
/// on the rows its runs list included, at every pair of values around each
/// boundary and on samples past them; a relisting both before its codes
/// are searched and after.
#[test]
fn listing_questions_match_today() {
    pairs_then_samples(7, 200_000, |facts| {
        let &[codes, searched, listed, rows, reach, first, gap_rows] = facts else {
            unreachable!()
        };
        let (codes, searched, reach) = (wide(codes), wide(searched), wide(reach));
        let question = Question::Listing {
            codes,
            searched,
            listed,
            rows,
            reach,
            first,
            gap_rows,
        };
        let want =
            listed <= gap_rows && today::listing_pays(codes, searched, listed, rows, reach, first);
        assert_eq!(decide(question).is_lookup(), want, "{question:?}");
    });
    pairs_then_samples(4, 200_000, |facts| {
        let &[codes, listed, tested, rows] = facts else {
            unreachable!()
        };
        let codes = wide(codes);
        for listed in [None, Some(listed)] {
            let question = Question::Relisting {
                codes,
                listed,
                tested,
                rows,
            };
            let want = today::relisting_pays(codes, listed, tested, rows);
            assert_eq!(decide(question).is_lookup(), want, "{question:?}");
        }
    });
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
    for boundary in [
        3u64, 8, 16, 64, 256, 512, 2_730, 2_731, 4_096, 8_192, 87_382,
    ] {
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

/// The rules the questions replace, their code as it read before the
/// planner or as changed on purpose since, to check the planner's answers
/// against. Each rate's measurements are documented with the planner's own,
/// in `rates.rs`. When a rule is changed on purpose, change or delete its
/// copy here.
mod today {
    use super::Declined;

    // ── A served view (`query/served/keep.rs`) ──────────────────────────────

    /// A served view's pass, whatever its rows, in rows of the pass.
    const PASS_FIXED_ROWS: usize = 8192;

    /// One code searched in a served view's run, in rows of the pass.
    pub(crate) const SEARCHED_CODE_ROWS: usize = 128;

    /// One subject located in the base, in rows of the pass.
    pub(crate) const LOCATED_CODE_ROWS: usize = 128;

    /// One row of a located subject's run checked, in rows of the pass.
    pub(crate) const CHECKED_ROW_ROWS: usize = 3;

    /// Whether `lookups` lookups at `cost` rows each cost no more than a pass
    /// over `rows` rows.
    pub(crate) fn cheaper_than_pass(lookups: usize, cost: usize, rows: usize) -> bool {
        lookups.saturating_mul(cost) <= rows.saturating_add(PASS_FIXED_ROWS)
    }

    // ── A located run (`query/located/keep.rs`, `keep/decline.rs`) ──────────

    /// The general match's search of a keep, in rows of a located run's test.
    pub(crate) const SEARCHED_TEST_ROWS: u64 = 64;

    /// The general match's location of a subject, in rows of a located run's
    /// test.
    pub(crate) const LOCATED_TEST_ROWS: u64 = 64;

    /// Whether `lookups` lookups at `per_lookup` rows each, or the rate forced
    /// on this thread, cost less than a run's test of `rows` rows.
    pub(crate) fn lookups_cost_less(lookups: usize, per_lookup: u64, rows: u64) -> bool {
        #[cfg(test)]
        let per_lookup = crate::store::test_hooks::forced_lookup_test_rows().unwrap_or(per_lookup);
        (lookups as u64).saturating_mul(per_lookup) < rows
    }

    /// A located run's weighing of a keep it declines (`declining`).
    pub(crate) fn run_declines(
        lookups: usize,
        per_lookup: u64,
        per_pass: usize,
        copy: bool,
        view_rows: u64,
        rows: u64,
    ) -> bool {
        let view = usize::try_from(view_rows).unwrap_or(usize::MAX);
        (!copy || cheaper_than_pass(lookups, per_pass, view))
            && lookups_cost_less(lookups, per_lookup, rows)
    }

    // ── In memory (`query/keep/memory/mod.rs`) ──────────────────────────────

    /// Decoded rows of a pass that cost one probe read.
    const DECODED_ROWS_PER_READ: usize = 16;

    /// What a pass that reads its rows through the probe costs whatever its
    /// rows, in probe reads.
    const PROBED_PASS_FIXED_READS: usize = 64;

    /// What a pass that decodes its rows costs whatever its rows, in probe
    /// reads.
    const DECODED_PASS_FIXED_READS: usize = 384;

    /// One code searched in a whole sorted column, in probe reads.
    const WHOLE_COLUMN_SEARCH_READS: usize = 8;

    /// Rows up to which a keep's row tests read row by row
    /// (`view/selection.rs`).
    const SCATTERED_POINT_READ_MAX_ROWS: u64 = 256;

    /// `keep_sorted_run`'s weighing of its search of a window of `window_rows`
    /// rows, for a set of `codes` codes or a range (`None`).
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
        let id_list =
            declined == Declined::Pass && window_rows == column_rows && selected < column_rows;
        let per_code = if id_list {
            WHOLE_COLUMN_SEARCH_READS
        } else {
            window_rows.max(1).ilog2() as usize + 1
        };
        let searches = codes.saturating_mul(per_code);
        let pass = if selected as u64 <= SCATTERED_POINT_READ_MAX_ROWS {
            selected + if id_list { 0 } else { PROBED_PASS_FIXED_READS }
        } else {
            selected / DECODED_ROWS_PER_READ + if id_list { 0 } else { DECODED_PASS_FIXED_READS }
        };
        searches < pass
    }

    // ── On file (`query/keep/file.rs`) ──────────────────────────────────────

    /// The rows read point by point one code located costs as much as.
    const POINT_ROWS_PER_CODE: usize = 16;

    /// What a pass costs before its rows, in codes located.
    const PASS_SETUP_CODES: usize = 64;

    /// The rows of a split.
    const SPLIT_PASS_ROWS: usize = 87_382;

    /// The rows of a selection's first split one code located costs as much
    /// as passing over.
    const SPLIT_ROWS_PER_CODE: usize = 24;

    /// The rows past its first split one code located costs as much as
    /// passing over.
    const PARALLEL_ROWS_PER_CODE: usize = 128;

    /// Whether a subject set of `codes` codes is looked up code by code over a
    /// selection of `rows` rows.
    pub(crate) fn set_is_located(codes: usize, rows: usize) -> bool {
        let points = rows.div_ceil(POINT_ROWS_PER_CODE);
        let pass = PASS_SETUP_CODES
            + rows.min(SPLIT_PASS_ROWS) / SPLIT_ROWS_PER_CODE
            + rows.saturating_sub(SPLIT_PASS_ROWS) / PARALLEL_ROWS_PER_CODE;
        codes <= points.min(pass)
    }

    /// The most selected rows a keep tests by point reads.
    pub(crate) const POINT_KEEP_MAX_ROWS: usize = 4096;

    // ── A reference run's set, listed (`query/located/listed.rs`) ───────────

    /// One code of a set listed on a reference run, in rows of the run's test.
    pub(crate) const LISTED_CODE_TEST_ROWS: u64 = 64;

    /// One row a code's run lists, in rows of the run's test.
    pub(crate) const LISTED_ROW_TEST_ROWS: u64 = 2;

    /// Whether listing `codes` codes and their `listed` rows, at the rates or
    /// those forced on this thread, costs less than testing `tested` rows.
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

    /// The search from which a listing projects its unsearched codes' rows.
    const PROJECTED_SEARCHES: usize = 16;

    /// Whether listing a set on a reference run costs less than the run's test
    /// for a window reaching `reach` of its matches.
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

    /// Whether a window left to test a set takes its next step to search or
    /// list it instead.
    pub(crate) fn relisting_pays(
        codes: usize,
        listed: Option<u64>,
        tested: u64,
        rows: u64,
    ) -> bool {
        let rest = rows.saturating_sub(tested);
        match listed {
            None => listing_costs_less(codes, 0, tested) && listing_costs_less(codes, 0, rest),
            Some(listed) => {
                listing_costs_less(codes, listed, tested) && listing_costs_less(0, listed, rest)
            }
        }
    }
}

/// A forced pick answers every question of its kind, and only of its kind,
/// while its guard lives, and the recorder sees the pick taken.
#[test]
fn a_forced_pick_answers_its_kind_alone() {
    let run = || {
        decide(Question::RunLength {
            rows: 10,
            gap_rows: 5,
        })
    };
    let locate = || {
        decide(Question::ServedLocate {
            subjects: 1,
            rows: 1 << 20,
        })
    };
    assert_eq!(run(), Pick::Lookup);
    {
        let _forced = ForcedPick::set(("RunLength", Pick::Pass));
        let rec = Recorder::start();
        assert_eq!(run(), Pick::Pass);
        assert_eq!(locate(), Pick::Lookup);
        assert!(rec.planned().contains(&("RunLength", Pick::Pass)));
    }
    assert_eq!(run(), Pick::Lookup);
}
