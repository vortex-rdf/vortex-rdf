use super::*;
use crate::words::Words;

fn run_end<'a>(ends: Node<'a>, values: Node<'a>, offset: usize, len: usize) -> Node<'a> {
    Node::RunEnd(RunEndNode::new(ends, values, offset, len))
}

/// A batched read walks the ends of the runs its rows span up to 128
/// runs a row and at most 65,536 runs, and gallops past that: a gallop
/// costs a search's steps a row, each a read of one end, where a walk
/// reads each end once, in bulk.
#[test]
fn a_batched_read_walks_up_to_128_runs_a_row() {
    assert!(walks_ends(128 * 410, 410, true), "128 runs a row");
    assert!(!walks_ends(128 * 410 + 1, 410, true), "past 128 runs a row");
    assert!(walks_ends(128, 1, true), "a single row's 128 runs");
    assert!(!walks_ends(129, 1, true), "a single row past 128 runs");
    assert!(walks_ends(65_536, 2_000, true), "the most runs walked");
    assert!(
        !walks_ends(65_537, 2_000, true),
        "past the most runs walked"
    );
}

/// Ends that append only through a zeroed tail
/// ([`Node::extends_unzeroed`]) keep the rule measured before the walk
/// appended its ends unzeroed: up to 4 runs a row, 64 runs whatever the
/// rows, and at most 65,536 runs.
#[test]
fn ends_read_through_a_zeroed_tail_walk_up_to_4_runs_a_row() {
    assert!(walks_ends(4 * 410, 410, false), "4 runs a row");
    assert!(!walks_ends(4 * 410 + 1, 410, false), "past 4 runs a row");
    assert!(walks_ends(64, 1, false), "a single row's 64 runs");
    assert!(!walks_ends(65, 1, false), "a single row past 64 runs");
    assert!(walks_ends(65_536, 20_000, false), "the most runs walked");
    assert!(
        !walks_ends(65_537, 20_000, false),
        "past the most runs walked"
    );
}

/// A node walks its ends by how they append: plain ends, and ends behind a
/// dictionary, which append as they read, up to 128 runs a row; ends
/// behind a frame a chunk, which append through a zeroed tail, up to 4.
#[test]
fn a_node_walks_its_ends_by_how_they_append() {
    // 1,000 runs of three rows, their ends stored plain, behind a
    // dictionary of themselves, and behind a frame of reference 0.
    let ends: Vec<u64> = (1..=1_000).map(|run| 3 * run).collect();
    let codes: Vec<u16> = (0..1_000).collect();
    let values: Vec<u64> = (0..1_000).collect();
    let plain = RunEndNode::new(
        Node::Primitive(Words::U64(&ends)),
        Node::Primitive(Words::U64(&values)),
        0,
        3_000,
    );
    let behind_dict = RunEndNode::new(
        Node::Dict(crate::dict::DictNode::new(
            Node::Primitive(Words::U16(&codes)),
            Node::Primitive(Words::U64(&ends)),
        )),
        Node::Primitive(Words::U64(&values)),
        0,
        3_000,
    );
    let behind_frames = RunEndNode::new(
        Node::ChunkedFoR {
            references: Box::new(Node::Primitive(Words::U64(&[0]))),
            offset: 0,
            child: Box::new(Node::Primitive(Words::U64(&ends))),
        },
        Node::Primitive(Words::U64(&values)),
        0,
        3_000,
    );
    assert!(plain.walks(100 * 4, 4), "plain ends, 100 runs a row");
    assert!(
        behind_dict.walks(100 * 4, 4),
        "dictionary ends, 100 runs a row"
    );
    assert!(
        !behind_frames.walks(100 * 4, 4),
        "ends behind frames, 100 runs a row"
    );
    assert!(
        behind_frames.walks(4 * 20, 20),
        "ends behind frames, 4 runs a row"
    );
}

/// A gallop through a walk's buffered ends finds the first end from a
/// run on that passes a position, as a step-by-step walk finds it: the
/// run itself, the next one, one a few doublings away and the last.
#[test]
fn a_gallop_finds_the_first_end_past_a_position() {
    let ends = [3u64, 7, 10, 12, 20, 21, 22, 40, 41, 90];
    for from in 0..ends.len() {
        // A walk gallops from the run after one whose end the position
        // reaches, so no earlier end passes it; the last end passes
        // every position.
        let earliest = from.checked_sub(1).map_or(0, |run| ends[run]);
        for pos in earliest..ends[ends.len() - 1] {
            let want = from + ends[from..].iter().take_while(|&&end| end <= pos).count();
            assert_eq!(
                gallop_past(&ends, from, pos),
                want,
                "from {from}, pos {pos}"
            );
        }
    }
}

/// Run ends that do not ascend (only a corrupt or crafted file holds
/// them; Vortex checks their order in debug builds only) never wrap a
/// count or a read: a run whose end does not pass the window's position
/// adds no rows.
/// Run ends that never reach the window's end, under nodes that read
/// past their length without a bounds check (constant ends and values,
/// only a corrupt file holds them), fail the walk instead of looping
/// on the same position forever.
#[test]
#[should_panic(expected = "corrupt run ends")]
fn run_ends_short_of_the_window_panic_rather_than_hang() {
    let n = run_end(
        Node::Constant { value: 3, len: 2 },
        Node::Constant { value: 1, len: 2 },
        5,
        5,
    );
    let mut c = crate::search::Count(0);
    n.eq_into(0, 5, 1, 0, &mut c);
}

#[test]
fn run_ends_out_of_order_count_no_more_than_their_rows() {
    let (ends, values) = ([9u64, 9, 9, 2, 30], [1u64; 5]);
    let n = run_end(
        Node::Primitive(Words::U64(&ends)),
        Node::Primitive(Words::U64(&values)),
        5,
        10,
    );
    let mut c = crate::search::Count(0);
    n.eq_into(0, 10, 1, 0, &mut c);
    assert_eq!(c.0, 10);
    let mut out = [0u64; 10];
    n.read_into(0, &mut out);
    assert_eq!(out, [1; 10]);
}

#[test]
fn runend_offset_clamp() {
    // ends [4, 8, 10] over values [2, 5, 9]; sliced view offset=2 len=6
    // logical rows: positions 2..8 -> [2, 2, 5, 5, 5, 5]
    let ends = Node::Primitive(Words::U64(&[4, 8, 10]));
    let values = Node::Primitive(Words::U64(&[2, 5, 9]));
    let n = run_end(ends, values, 2, 6);
    assert_eq!((n.lower_bound(2), n.upper_bound(2)), (0, 2));
    assert_eq!((n.lower_bound(5), n.upper_bound(5)), (2, 6));
    assert_eq!((n.lower_bound(9), n.upper_bound(9)), (6, 6));
    assert_eq!(n.value_at(0), 2);
    assert_eq!(n.value_at(2), 5);
    assert_eq!(n.value_at(5), 5);
}

#[test]
fn runend_bounds_search_once_and_cross_repeated_values() {
    // ends [2, 3, 6, 7, 9, 12] over values [1, 4, 4, 4, 7, 9]: adjacent
    // runs repeat 4, which a RunEnd may hold although a writer merges
    // them. Logical rows: [1, 1, 4, 4, 4, 4, 4, 7, 7, 9, 9, 9].
    let ends = [2u64, 3, 6, 7, 9, 12];
    let values = [1u64, 4, 4, 4, 7, 9];
    let rows: Vec<u64> = values
        .iter()
        .zip(ends.iter())
        .scan(0u64, |start, (&v, &end)| {
            let run = (*start..end).map(move |_| v);
            *start = end;
            Some(run)
        })
        .flatten()
        .collect();
    // Unsliced, then three windows (one a single run, one ending mid-run).
    for (offset, len) in [(0usize, 12usize), (2, 6), (3, 4), (8, 1), (5, 0)] {
        let n = run_end(
            Node::Primitive(Words::U64(&ends)),
            Node::Primitive(Words::U64(&values)),
            offset,
            len,
        );
        let window = &rows[offset..offset + len];
        for needle in (0..=10).chain([u64::MAX]) {
            let want = (
                window.partition_point(|&v| v < needle),
                window.partition_point(|&v| v <= needle),
            );
            assert_eq!(
                n.bounds(needle),
                want,
                "offset {offset} len {len} needle {needle}"
            );
            assert_eq!(
                (n.lower_bound(needle), n.upper_bound(needle)),
                want,
                "offset {offset} len {len} needle {needle}"
            );
        }
    }
}

/// A window finds the runs it overlaps when a search first needs them,
/// then keeps them: a long-lived probe's later searches read the ends
/// of the needle's own runs only, and a window taken of a searched node
/// answers for its own rows.
#[test]
fn a_window_finds_its_runs_once() {
    use crate::bitpacked::{packed_16, unpacked_by};
    // 2,048 runs of three rows, each valued by its run's number: value
    // `v` holds rows `3v..3v + 3`.
    let runs = 2_048u32;
    let ends: Vec<u32> = (1..=runs).map(|run| 3 * run).collect();
    let values: Vec<u64> = (0..u64::from(runs)).collect();
    let mut words = Vec::new();
    let column = run_end(
        Node::BitPacked(packed_16(&ends, &mut words)),
        Node::Primitive(Words::U64(&values)),
        0,
        3 * runs as usize,
    );
    // Rows 1,000..4,000: value `v` holds window rows `3v - 1,000` on.
    let node = Node::window(column, 1_000, 3_000).expect("a window of the runs");
    let first = unpacked_by(|| assert_eq!(node.bounds(500), (500, 503)));
    for (needle, want) in [(500, (500, 503)), (334, (2, 5)), (1_332, (2_996, 2_999))] {
        let later = unpacked_by(|| assert_eq!(node.bounds(needle), want));
        // The ends of the needle's first run and of the run past it.
        assert_eq!(later, 2, "needle {needle}");
        assert!(first > later, "the first search finds the window's runs");
    }
    assert_eq!(unpacked_by(|| assert_eq!(node.lower_bound(700), 1_100)), 1);
    assert_eq!(unpacked_by(|| assert_eq!(node.upper_bound(700), 1_103)), 1);
    let nested = Node::window(node, 600, 900).expect("a window of the window");
    assert_eq!(nested.bounds(700), (500, 503));
    assert_eq!((nested.lower_bound(0), nested.upper_bound(2_048)), (0, 900));
}

/// A bounded search of a run-end column finds the runs its window reaches
/// with two searches of the ends, then searches their values: a bisection
/// by position searches the ends again at each of its steps. The bounds
/// are clipped to the window where the needle's run, or the window's
/// first or last run, reaches past it.
#[test]
fn a_bounded_search_finds_the_runs_of_its_window_once() {
    use crate::bitpacked::{packed_16, unpacked_by};
    // 2,048 runs of three rows, each valued by its run's number: value
    // `v` holds rows `3v..3v + 3`.
    let runs = 2_048u32;
    let ends: Vec<u32> = (1..=runs).map(|run| 3 * run).collect();
    let values: Vec<u64> = (0..u64::from(runs)).collect();
    let mut words = Vec::new();
    let probe = crate::SortedProbe {
        root: run_end(
            Node::BitPacked(packed_16(&ends, &mut words)),
            Node::Primitive(Words::U64(&values)),
            0,
            3 * runs as usize,
        ),
    };
    // A search of the ends reads at most 12 of them (2,048 runs), and
    // each bound one more.
    let most = 2 * 12 + 2;
    for (window, needle, want) in [
        (1_000..4_000, 500, (1_500, 1_503)),
        (1_000..4_000, 333, (1_000, 1_002)),
        (1_000..4_000, 1_333, (3_999, 4_000)),
        (1_000..4_000, 0, (1_000, 1_000)),
        (1_000..4_000, 2_000, (4_000, 4_000)),
        (6_000..6_001, 2_000, (6_000, 6_001)),
        (0..6_144, 2_047, (6_141, 6_144)),
        (5..5, 1, (5, 5)),
    ] {
        let reads = unpacked_by(|| {
            assert_eq!(
                probe.bounds_in(window.clone(), needle),
                want,
                "window {window:?}, needle {needle}"
            );
        });
        assert!(
            reads <= most,
            "window {window:?}, needle {needle}: {reads} reads of the ends"
        );
    }
}

/// Reads that walk the buffered ends ([`walks_ends`]) find each row's
/// run whether rows share runs, sit in adjacent runs, skip dozens or
/// come in clumps far apart, each value the row's own, at an offset and
/// shifted by a base offset.
#[test]
fn walked_reads_find_each_rows_run() {
    // 3,000 runs of three rows, each valued by its run's number, their
    // ends stored as plain words and as the sequence they are.
    let runs = 3_000u64;
    let ends: Vec<u64> = (1..=runs).map(|run| 3 * run).collect();
    let values: Vec<u64> = (0..runs).collect();
    let sequence = Node::Sequence {
        base: 3,
        multiplier: 3,
        len: runs as usize,
    };
    for ends in [Node::Primitive(Words::U64(&ends)), sequence] {
        let node = run_end(
            ends,
            Node::Primitive(Words::U64(&values)),
            2,
            3 * runs as usize - 2,
        );
        let last = node.len() - 1;
        let lists: [(&str, Vec<usize>); 4] = [
            ("every row", (0..=last).collect()),
            ("every 3rd row", (0..=last).step_by(3).collect()),
            ("every 100th row", (0..=last).step_by(100).collect()),
            ("clumps", vec![5, 6, 7, 300, 301, 302, 303, 1_200, 1_500]),
        ];
        for (shape, indices) in &lists {
            for base_offset in [0, 1] {
                let indices: Vec<usize> = indices
                    .iter()
                    .copied()
                    .filter(|&index| index + base_offset <= last)
                    .collect();
                // Row `i`, shifted by the base offset, sits at stored
                // position `i + 2`, three rows a run: run `(i + 2) / 3`.
                let run = |index: usize| (index + base_offset).div_ceil(3);
                let span = run(indices[indices.len() - 1]) - run(indices[0]) + 1;
                let Node::RunEnd(runs) = &node else {
                    unreachable!("a run-end node")
                };
                assert!(runs.walks(span, indices.len()), "{shape} walks");
                let mut out = vec![0u64; indices.len()];
                node.read_indices_into(&indices, base_offset, &mut out);
                let want: Vec<u64> = indices
                    .iter()
                    .map(|&index| node.value_at(base_offset + index))
                    .collect();
                assert_eq!(out, want, "{shape}, base offset {base_offset}");
            }
        }
    }
}

/// Reads sparse over a run-end column's runs take the galloping search
/// from the previous row's run rather than the walk over every end
/// between the first row and the last: a list spanning more runs than
/// [`BUFFERED_RUNS_PER_INDEX`] per row read, or more than
/// [`BUFFERED_RUNS_MAX`] runs ([`walks_ends`]). Each
/// value is the row's own, for adjacent rows, repeated ones, jumps across
/// thousands of runs and the column's last row, at an offset and shifted
/// by a base offset.
#[test]
fn sparse_run_end_reads_find_each_rows_run() {
    // 100,000 runs of three rows, each valued by its run's number.
    let runs = 100_000u64;
    let ends: Vec<u64> = (1..=runs).map(|run| 3 * run).collect();
    let values: Vec<u64> = (0..runs).collect();
    let node = run_end(
        Node::Primitive(Words::U64(&ends)),
        Node::Primitive(Words::U64(&values)),
        2,
        3 * runs as usize - 2,
    );
    let last = node.len() - 1;
    let lists: [(&str, Vec<usize>); 3] = [
        // About 300 rows over every run: some 333 runs a row.
        ("every 997th row", (0..=last).step_by(997).collect()),
        // Ten rows over every run, the first ones in adjacent runs.
        (
            "a few rows",
            vec![0, 1, 2, 3, 3, 3, 4, 10_000, 10_001, last - 4, last],
        ),
        // 30,000 rows, under four runs a row, over 70,000 runs.
        ("every 7th row", (0..210_000).step_by(7).collect()),
    ];
    for (shape, indices) in &lists {
        for base_offset in [0, 1] {
            let indices: Vec<usize> = indices
                .iter()
                .copied()
                .filter(|&index| index + base_offset <= last)
                .collect();
            // Row `i`, shifted by the base offset, sits at stored
            // position `i + 2`, three rows a run: run `(i + 2) / 3`.
            let run = |index: usize| (index + base_offset).div_ceil(3);
            let span = run(indices[indices.len() - 1]) - run(indices[0]) + 1;
            let Node::RunEnd(runs) = &node else {
                unreachable!("a run-end node")
            };
            assert!(!runs.walks(span, indices.len()), "{shape} gallops");
            let mut out = vec![0u64; indices.len()];
            node.read_indices_into(&indices, base_offset, &mut out);
            let want: Vec<u64> = indices
                .iter()
                .map(|&index| node.value_at(base_offset + index))
                .collect();
            assert_eq!(out, want, "{shape}, base offset {base_offset}");
        }
    }
}
