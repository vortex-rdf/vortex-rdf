use super::*;
use crate::node::FL_CHUNK;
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

/// Ends that need a zeroed buffer use a smaller budget, with a minimum
/// for short spans and the same overall cap.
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

/// `count` runs of 1 to 4 rows, one in 50 of 300 more, as their ends and
/// values: a value every two runs, so that adjacent runs repeat one.
fn mixed_runs(count: usize) -> (Vec<u32>, Vec<u64>) {
    let mut end = 0;
    let ends = (0..count as u32).map(|run| {
        let long = if run % 50 == 49 { 300 } else { 0 };
        end += 1 + (run.wrapping_mul(2_654_435_761) >> 16) % 4 + long;
        end
    });
    (
        ends.collect(),
        (0..count as u64).map(|run| 10 + run / 2).collect(),
    )
}

/// How many runs a window's walk has read as each of its steps ends, while it
/// reads them at their positions: every run read one by one, then every block.
fn steps() -> impl Iterator<Item = usize> {
    let blocks = std::iter::successors(Some(FIRST_BLOCK), |size| {
        Some((2 * size).min(LARGEST_BLOCK))
    });
    (1..=WALKED_RUNS).chain(blocks.scan(WALKED_RUNS, |runs, size| {
        *runs += size;
        Some(*runs)
    }))
}

/// What a walk of the runs, one by one from the one that the node's search
/// finds for the window's start, reads in the window's rows: the runs' own
/// definition, for ends in any order.
fn walked(ends: &[u32], values: &[u64], window: Range<usize>) -> Vec<u64> {
    let first = run_from(&Node::Primitive(Words::U32(ends)), 0, window.start as u64);
    let mut rows = Vec::new();
    for (&end, &value) in ends[first..].iter().zip(&values[first..]) {
        let end = (end as usize).clamp(window.start + rows.len(), window.end);
        rows.resize(end - window.start, value);
    }
    assert_eq!(rows.len(), window.len(), "the runs fill the window");
    rows
}

/// What [`framed_patched_window`] stores: packed words, and the patches'
/// positions and values.
#[derive(Default)]
struct Stored {
    words: Vec<u32>,
    patched: Vec<u32>,
    patches: Vec<u32>,
}

/// `values` as a run-end column's child may hold them, all at once: bit-packed
/// from inside a FastLanes chunk on, one in a hundred a patch, in a window that
/// starts past the packed values' first, under a frame of reference.
fn framed_patched_window<'a>(values: &[u32], stored: &'a mut Stored) -> Node<'a> {
    use crate::bitpacked::{PackedNode, packed_16};
    use crate::node::PatchProbe;
    let (offset, ahead, len) = (300, 40, values.len());
    let reference = *values.iter().min().expect("values");
    let mut packed = vec![7; offset + ahead];
    packed.extend(values.iter().map(|value| value - reference));
    for at in (ahead..ahead + len).step_by(100) {
        stored.patched.push(at as u32);
        stored
            .patches
            .push(std::mem::take(&mut packed[offset + at]));
    }
    packed_16(&packed, &mut stored.words);
    let stored = &*stored;
    let patches = PatchProbe::new(
        Node::Primitive(Words::U32(&stored.patched)),
        Node::Primitive(Words::U32(&stored.patches)),
        0,
    );
    let words = Words::U32(&stored.words);
    let packed = PackedNode::new(words, 16, offset, ahead + len, Some(patches));
    Node::FoR {
        reference: reference.into(),
        child: Box::new(Node::Slice {
            child: Box::new(Node::BitPacked(packed.expect("16-bit words"))),
            start: ahead,
            len,
        }),
    }
}

/// A window's reads and its equality search give each row its run's value,
/// whether the window ends with a step of its walk, a run short of it or a run
/// past it, and wherever its edges cut its first and last runs: over ends and
/// values stored plain, and bit-packed in every way that a column's may be
/// ([`framed_patched_window`]), at an offset, appended after what the buffer
/// held.
#[test]
fn windows_of_any_run_count_read_each_runs_value() {
    use crate::bitpacked::packed_16;
    let (ends, values) = mixed_runs(4 * FL_CHUNK);
    let rows = ends[ends.len() - 1] as usize;
    let offset = 7;
    let narrow: Vec<u32> = values.iter().map(|&value| value as u32).collect();
    let (mut words, mut stored_ends, mut stored_values) = Default::default();
    let nodes = [
        (
            Node::Primitive(Words::U32(&ends)),
            Node::Primitive(Words::U64(&values)),
        ),
        (
            Node::BitPacked(packed_16(&ends, &mut words)),
            Node::Primitive(Words::U64(&values)),
        ),
        (
            framed_patched_window(&ends, &mut stored_ends),
            framed_patched_window(&narrow, &mut stored_values),
        ),
    ]
    .map(|(ends, values)| run_end(ends, values, offset, rows - offset));
    // The row, in the node's own positions, that run `run` starts at.
    let row_of = |run: usize| ends[run - 1] as usize - offset;
    let mut windows = vec![0..0, 0..1, 0..rows - offset];
    for first in [10, FL_CHUNK - 5, FL_CHUNK + 950] {
        for runs in steps()
            .take(8)
            // Many enough to be read by the chunk, up to the end of one too.
            .chain([FL_CHUNK, 2 * FL_CHUNK + 9])
            .chain([2 * FL_CHUNK - first % FL_CHUNK])
            .flat_map(|runs| [runs - 1, runs, runs + 1])
        {
            let (start, end) = (row_of(first), row_of(first + runs));
            windows.extend([
                start..end,
                start + 1..end,
                start..end + 1,
                start - 1..end - 1,
            ]);
        }
    }
    for node in &nodes {
        for window in windows.iter().filter(|window| window.start <= window.end) {
            let (start, len) = (window.start, window.len());
            let want = walked(&ends, &values, start + offset..start + offset + len);
            let mut read = vec![0; len];
            node.read_into(start, &mut read);
            assert_eq!(read, want, "read_into {window:?}");
            let mut appended = vec![u64::MAX; 3];
            node.extend_into(start, len, &mut appended);
            assert_eq!(appended[..3], [u64::MAX; 3], "extend_into {window:?}");
            assert_eq!(appended[3..], want, "extend_into {window:?}");
            let needle = want.get(len / 2).copied().unwrap_or(0);
            let mut hits = crate::search::Count(0);
            node.eq_into(start, len, needle, 0, &mut hits);
            let matching = want.iter().filter(|&&value| value == needle).count();
            assert_eq!(hits.0, matching, "eq_into {window:?}");
        }
    }
}

/// Runs of any length fill their own rows and none past the window's end,
/// where a few rows are left for a run: every run length from one row to
/// twenty, in windows that end on each row of a run, read over a buffer, and
/// appended to one with room for the window alone, which stays as it is.
#[test]
fn runs_of_any_length_stop_at_the_windows_end() {
    for rows in 1..=20 {
        let runs = 30;
        let ends: Vec<u32> = (1..=runs).map(|run| run * rows).collect();
        let values: Vec<u64> = (0..u64::from(runs)).map(|run| 100 + run).collect();
        let node = run_end(
            Node::Primitive(Words::U32(&ends)),
            Node::Primitive(Words::U64(&values)),
            0,
            (runs * rows) as usize,
        );
        let start = rows as usize / 2;
        for len in 0..=node.len() - start {
            let want = walked(&ends, &values, start..start + len);
            let mut read = vec![0; len];
            node.read_into(start, &mut read);
            assert_eq!(read, want, "read_into {len} rows of runs of {rows}");
            let mut appended = Vec::with_capacity(2 + len);
            appended.extend([7, 8]);
            let room = appended.capacity();
            node.extend_into(start, len, &mut appended);
            assert_eq!(appended[..2], [7, 8], "{len} rows of runs of {rows}");
            assert_eq!(appended[2..], want, "{len} rows of runs of {rows}");
            assert_eq!(appended.capacity(), room, "{len} rows of runs of {rows}");
        }
    }
}

/// After the search for its first run, a window reads its runs' ends, those
/// that its last block holds past them, but no more of these than it has rows
/// left, and the values of its own runs alone.
#[test]
fn a_window_reads_its_runs_and_the_ends_of_their_last_block() {
    use crate::bitpacked::{packed_16, unpacked_by};
    let runs_held = 1_000;
    // Runs of one row, which the rows left bound, and of as many rows as the
    // largest block holds runs, which they do not.
    for rows in [1, LARGEST_BLOCK] {
        let ends: Vec<u32> = (1..=runs_held).map(|run| (run * rows) as u32).collect();
        let values: Vec<u32> = (0..runs_held as u32).collect();
        let (mut end_words, mut value_words) = (Vec::new(), Vec::new());
        let node = |ends, values| RunEndNode::new(ends, values, 0, runs_held * rows);
        let packed_ends = node(
            Node::BitPacked(packed_16(&ends, &mut end_words)),
            Node::Primitive(Words::U32(&values)),
        );
        let packed_values = node(
            Node::Primitive(Words::U32(&ends)),
            Node::BitPacked(packed_16(&values, &mut value_words)),
        );
        let first = 5;
        let read_by = |node: &RunEndNode<'_>, runs: usize| {
            let (start, len) = (first * rows, runs * rows);
            let search = unpacked_by(|| {
                run_from(&node.ends, 0, start as u64);
            });
            let mut hits = crate::search::Count(0);
            unpacked_by(|| node.eq_into(start, len, 0, 0, &mut hits)) - search
        };
        for runs in 1..=5 * LARGEST_BLOCK {
            let step = steps().find(|&step| step >= runs).expect("a step");
            let ends_read = if rows == 1 { runs } else { step };
            assert_eq!(
                (read_by(&packed_ends, runs), read_by(&packed_values, runs)),
                (ends_read, runs),
                "ends and values read by a window of {runs} runs of {rows} rows"
            );
        }
    }
}

/// A window of many runs reads most of their ends and values by the FastLanes
/// chunk, and no chunk twice: an unpack for each run read one by one and for
/// each block up to the largest, then one for the rest of their chunk and one
/// for each chunk after it, where blocks of 64 runs would take well over a
/// hundred. So wherever packed values lie in the column: as its ends or its
/// values, under frames of reference, in a window, as a dictionary's codes.
#[test]
fn a_window_of_many_runs_unpacks_them_by_the_chunk() {
    use crate::bitpacked::{packed_16, unpacks_by};
    use crate::dict::DictNode;
    // From run 100 on, so that the first chunk is read in part.
    let (runs, first) = (8 * FL_CHUNK, 100);
    let ends: Vec<u32> = (1..=runs as u32).map(|run| 3 * run).collect();
    let values: Vec<u32> = (0..runs as u32).collect();
    let mut words: [Vec<u32>; 4] = Default::default();
    let [end_words, in_window, by_chunk, codes] = &mut words;
    let plain_ends = || Node::Primitive(Words::U32(&ends));
    let plain_values = || Node::Primitive(Words::U32(&values));
    let start = 3 * first;
    let want: Vec<u64> = (start as u64..3 * runs as u64).map(|row| row / 3).collect();
    for (column, ends, values) in [
        (
            "packed ends",
            Node::BitPacked(packed_16(&ends, end_words)),
            plain_values(),
        ),
        (
            "a frame over a window of packed values",
            plain_ends(),
            Node::FoR {
                reference: 0,
                child: Box::new(Node::Slice {
                    child: Box::new(Node::BitPacked(packed_16(&values, in_window))),
                    start: 0,
                    len: runs,
                }),
            },
        ),
        (
            "a frame a chunk over packed values",
            plain_ends(),
            Node::ChunkedFoR {
                references: Box::new(Node::Constant { value: 0, len: 8 }),
                offset: 0,
                child: Box::new(Node::BitPacked(packed_16(&values, by_chunk))),
            },
        ),
        (
            "packed codes",
            plain_ends(),
            Node::Dict(DictNode::new(
                Node::BitPacked(packed_16(&values, codes)),
                plain_values(),
            )),
        ),
    ] {
        let node = RunEndNode::new(ends, values, 0, 3 * runs);
        let mut read = vec![0; want.len()];
        let search = unpacks_by(|| {
            run_from(&node.ends, 0, start as u64);
        });
        let unpacks = unpacks_by(|| node.read_into(start, &mut read)) - search;
        assert_eq!(read, want, "{column}");
        // Blocks of 8, 16, 32 and 64 runs, then eight chunks.
        assert_eq!(unpacks, WALKED_RUNS + 4 + 8, "unpacks of {column}");
    }
}

/// A window goes on by the chunk from four of its largest blocks left on, by
/// the rows that the block before them held: for fewer runs, a chunk and the
/// buffers for it cost more than they save. Runs that no read unpacks it reads
/// in blocks to the end: by the chunk, it would read ends past its own for
/// nothing.
#[test]
fn a_window_reads_by_the_chunk_from_four_blocks_left() {
    use crate::bitpacked::{packed_16, unpacked_by};
    use crate::dict::DictNode;
    let (runs, rows) = (2_000, 20);
    let ends: Vec<u32> = (1..=runs).map(|run| run * rows).collect();
    let values: Vec<u32> = (0..runs).collect();
    let (mut words, mut behind) = (Vec::new(), Vec::new());
    let node = |ends| {
        let values = Node::Primitive(Words::U32(&values));
        RunEndNode::new(ends, values, 0, (runs * rows) as usize)
    };
    let packed = node(Node::BitPacked(packed_16(&ends, &mut words)));
    // Plain codes: the packed ends they stand for show how many are read.
    let plain = node(Node::Dict(DictNode::new(
        Node::Primitive(Words::U32(&values)),
        Node::BitPacked(packed_16(&ends, &mut behind)),
    )));
    // The runs read one by one, then the blocks up to the first largest one.
    let read = steps().nth(WALKED_RUNS + 3).expect("the steps");
    let blocks = 4 * LARGEST_BLOCK;
    for (stored, node, left, ends_read) in [
        ("packed", &packed, blocks - 1, blocks),
        ("packed", &packed, blocks, FL_CHUNK),
        ("plain", &plain, blocks, blocks),
        ("plain", &plain, 2 * blocks, 2 * blocks),
    ] {
        let search = unpacked_by(|| {
            run_from(&node.ends, 0, 0);
        });
        let len = (read + left) * rows as usize;
        let unpacked = unpacked_by(|| node.read_into(0, &mut vec![0; len])) - search;
        assert_eq!(unpacked, read + ends_read, "{stored}: {left} runs left");
    }
}

/// Ends out of order, which only a corrupt file holds, read in blocks as they
/// do one by one: a run whose end does not pass the walk's position adds no
/// rows, and the first to reach the window's end is its last. Every order of
/// five ends, one to four rows on, after the runs of each step in order, or of
/// a chunk, or after one run fewer.
#[test]
fn blocks_of_runs_out_of_order_read_as_a_walk_does() {
    let ends_of_steps = steps().take(6).chain([FL_CHUNK]);
    for ordered in ends_of_steps.flat_map(|runs| [runs - 1, runs]) {
        for order in 0..4_u32.pow(5) {
            let disordered = (0..5).map(|run| 1 + order / 4_u32.pow(run) % 4);
            let ends: Vec<u32> = (1..=ordered as u32)
                .chain(disordered.map(|rows| ordered as u32 + rows))
                .collect();
            let values: Vec<u64> = (0..ends.len() as u64).collect();
            let node = run_end(
                Node::Primitive(Words::U32(&ends)),
                Node::Primitive(Words::U64(&values)),
                0,
                ordered + 4,
            );
            // The windows from the first row to each end that a run reaches.
            let reach = ends.iter().max().copied().unwrap_or(0) as usize;
            for end in ordered + 1..=reach {
                let want = walked(&ends, &values, 0..end);
                let mut read = vec![u64::MAX; end];
                node.read_into(0, &mut read);
                assert_eq!(read, want, "read_into 0..{end} of ends {ends:?}");
                let mut appended = Vec::new();
                node.extend_into(0, end, &mut appended);
                assert_eq!(appended, want, "extend_into 0..{end} of ends {ends:?}");
            }
        }
    }
}

/// Run ends that stop short of the window fail the walk, whether they stop
/// within a step of it or as one ends, or with a chunk of runs.
#[test]
fn runs_short_of_the_window_panic() {
    let ends_of_steps = steps().take(7).chain([FL_CHUNK, 2 * FL_CHUNK]);
    for count in ends_of_steps.flat_map(|runs| [runs, runs + 1]) {
        let (ends, values) = mixed_runs(count);
        let rows = ends[ends.len() - 1] as usize;
        let node = run_end(
            Node::Primitive(Words::U32(&ends)),
            Node::Primitive(Words::U64(&values)),
            0,
            rows + 1,
        );
        let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            node.read_into(0, &mut vec![0; rows + 1]);
        }));
        let panic = read.expect_err("no run reaches the last row");
        let message = panic.downcast_ref::<&str>().copied();
        assert_eq!(
            message,
            Some("corrupt run ends: no run reaches the window's end"),
            "{count} runs"
        );
    }
}
