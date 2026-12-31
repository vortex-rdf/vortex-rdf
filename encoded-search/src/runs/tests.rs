use std::ops::Range;

use super::*;
use crate::SortedProbe;
use crate::node::Node;
use crate::words::Words;

/// The reads `plan` makes, in order: `W` and a run's rows for a run read
/// whole, `L` and a stretch's rows for one listed.
fn shape(plan: &RunReads) -> Vec<(char, usize)> {
    plan.reads
        .iter()
        .map(|read| match read {
            Planned::Whole(run) => ('W', run.len()),
            Planned::Listed(rows) => ('L', rows.len()),
        })
        .collect()
}

/// A case of [`runs_of_the_fewest_rows_read_whole_and_short_ones_listed`]:
/// its name, its runs, and the reads planned for them.
type Case = (&'static str, Vec<Range<usize>>, Vec<(char, usize)>);

#[test]
#[should_panic(expected = "too many rows in runs")]
fn overlapping_ranges_cannot_wrap_the_total_row_count() {
    RunReads::new([0..usize::MAX, 0..1]);
}

/// A plan reads each run of at least `WHOLE_RUN_MIN_ROWS` rows whole and
/// lists each stretch of shorter runs between them at its rows, whatever
/// order the runs come in; an empty run plans nothing, and a stretch goes
/// on past one. A probe's read of the plan reads every run's rows, in the
/// runs' order.
#[test]
#[allow(
    clippy::single_range_in_vec_init,
    reason = "a case's runs are a list of ranges, and some cases hold just one"
)]
fn runs_of_the_fewest_rows_read_whole_and_short_ones_listed() {
    let values: Vec<u64> = (0..2_000u64).map(|row| row * 3 + 1).collect();
    let probe = SortedProbe {
        root: Node::Primitive(Words::U64(&values)),
    };
    let min = WHOLE_RUN_MIN_ROWS;
    let cases: [Case; 9] = [
        ("no runs", vec![], vec![]),
        ("a lone short run", vec![10..14], vec![('L', 4)]),
        ("a run of the fewest rows", vec![0..min], vec![('W', min)]),
        (
            "a run one row short of them",
            vec![0..min - 1],
            vec![('L', min - 1)],
        ),
        (
            "long runs beside stretches of short ones",
            vec![0..100, 200..204, 210..214, 400..1_400, 1_500..1_503],
            vec![('W', 100), ('L', 8), ('W', 1_000), ('L', 3)],
        ),
        (
            "short runs around an empty one",
            vec![200..204, 250..250, 260..262],
            vec![('L', 6)],
        ),
        (
            "an empty run between long ones",
            vec![0..100, 150..150, 200..300],
            vec![('W', 100), ('W', 100)],
        ),
        (
            "out of order",
            vec![1_400..1_500, 5..9, 1..3, 0..min],
            vec![('W', 100), ('L', 6), ('W', min)],
        ),
        (
            "a long stretch",
            (0..100).map(|i| 10 * i..10 * i + 3).collect(),
            vec![('L', 300)],
        ),
    ];
    for (case, runs, reads) in cases {
        let plan = RunReads::new(runs.iter().cloned());
        assert_eq!(shape(&plan), reads, "{case}: the reads planned");
        let rows: Vec<usize> = runs.iter().cloned().flatten().collect();
        assert_eq!(plan.len(), rows.len(), "{case}: the rows the runs hold");
        let end = runs.iter().filter(|run| !run.is_empty()).map(|run| run.end);
        assert_eq!(
            plan.end(),
            end.max().unwrap_or(0),
            "{case}: one past the last row"
        );
        // The short runs' rows listed once, in the runs' order.
        let short = runs.iter().filter(|run| run.len() < min);
        assert_eq!(
            plan.rows,
            short.cloned().flatten().collect::<Vec<_>>(),
            "{case}"
        );
        let mut out = vec![0; rows.len()];
        probe.read_runs(&plan, &mut out);
        let want: Vec<u64> = rows.iter().map(|&row| values[row]).collect();
        assert_eq!(out, want, "{case}: the values read");
        let mut appended = vec![7];
        probe.extend_runs(&plan, &mut appended);
        assert_eq!(appended[0], 7, "{case}: the value held before");
        assert_eq!(appended[1..], want[..], "{case}: the values appended");
    }
}

/// A probe of `len` plain values, `3 * row + 1` at each row.
fn plain_values(len: u64) -> Vec<u64> {
    (0..len).map(|row| row * 3 + 1).collect()
}

/// An append of a range past the probe's last row panics, as a read into
/// a buffer of that many values does, before it appends anything.
#[test]
#[should_panic(expected = "3 values from 8 out of bounds")]
fn an_append_past_the_last_row_panics() {
    let values = plain_values(10);
    let probe = SortedProbe {
        root: Node::Primitive(Words::U64(&values)),
    };
    probe.extend_into(8, 3, &mut Vec::new());
}

/// An append of runs reaching past the probe's last row panics: here a
/// stretch of short runs, read at its rows.
#[test]
#[should_panic(expected = "index 200 out of bounds")]
fn an_append_of_runs_past_the_last_row_panics() {
    let values = plain_values(200);
    let probe = SortedProbe {
        root: Node::Primitive(Words::U64(&values)),
    };
    let plan = RunReads::new([0..WHOLE_RUN_MIN_ROWS, 150..201]);
    probe.extend_runs(&plan, &mut Vec::new());
}
