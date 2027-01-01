use super::search::clamp_to_len;
use super::*;

fn seq(base: u64, multiplier: u64, len: usize) -> Node<'static> {
    Node::Sequence {
        base,
        multiplier,
        len,
    }
}

#[test]
fn sequence_bounds_closed_form() {
    // 5, 8, 11, 14
    let n = seq(5, 3, 4);
    for (needle, lo, hi) in [
        (0, 0, 0),
        (4, 0, 0),
        (5, 0, 1),
        (6, 1, 1),
        (8, 1, 2),
        (13, 3, 3),
        (14, 3, 4),
        (15, 4, 4),
        (u64::MAX, 4, 4),
    ] {
        assert_eq!(n.lower_bound(needle), lo, "lower({needle})");
        assert_eq!(n.upper_bound(needle), hi, "upper({needle})");
    }
    assert_eq!(n.value_at(2), 11);
}

#[test]
fn quotients_past_the_index_width_clamp_to_len() {
    // u32 stands in for a 32-bit target's usize: a quotient past
    // u32::MAX is past every position, never its low bits.
    let len = 10u32;
    for q in [1u64 << 32, (1 << 32) + 3, (1 << 33) + 9, u64::MAX] {
        assert_eq!(clamp_to_len(q, len), len, "q = {q}");
    }
    assert_eq!(clamp_to_len(3, len), 3);
    assert_eq!(clamp_to_len(u64::from(u32::MAX), len), len);
    // The native width.
    assert_eq!(clamp_to_len(u64::MAX, 7usize), 7);
    assert_eq!(clamp_to_len(4, 7usize), 4);
}

/// A patch probe searches its indices only for a position between its
/// first and last patched ones: no patch sits outside them, which a
/// compare finds. A full leaf's run ends, as Vortex 0.99 writes them,
/// carry their last end as the only patch, so every run search reads
/// positions outside the range.
#[test]
fn patch_searches_happen_only_between_the_first_and_last_patched_positions() {
    // Stored positions 5 and 9 under offset 2: logical 3 and 7.
    let probe = PatchProbe::new(
        Node::Primitive(Words::U32(&[5, 9])),
        Node::Primitive(Words::U32(&[50, 90])),
        2,
    );
    for i in [0, 1, 2, 8, 9, 100] {
        let searches = patch_searches_by(|| assert_eq!(probe.lookup(i), None, "lookup({i})"));
        assert_eq!(searches, 0, "lookup({i})");
    }
    assert_eq!(probe.lookup(3), Some(50));
    assert_eq!(probe.lookup(7), Some(90));
    let searches = patch_searches_by(|| assert_eq!(probe.lookup(5), None));
    assert_eq!(searches, 1, "an unpatched position inside the range");

    // Bulk writes: a window wholly before the range (stored 2..5, ending
    // where the first patch sits) or after it (stored 10..14) searches
    // nothing; a window across it writes both patches.
    let mut before = [0u64; 3];
    assert_eq!(patch_searches_by(|| probe.overwrite(0, &mut before)), 0);
    assert_eq!(before, [0; 3]);
    let mut after = [0u64; 4];
    assert_eq!(patch_searches_by(|| probe.overwrite(8, &mut after)), 0);
    assert_eq!(after, [0; 4]);
    let mut across = [0u64; 8];
    probe.overwrite(1, &mut across);
    assert_eq!(across, [0, 0, 50, 0, 0, 0, 90, 0]);

    let mut out = [0u64; 2];
    assert_eq!(
        patch_searches_by(|| probe.overwrite_indices(&[0, 1], 0, &mut out)),
        0
    );
    assert_eq!(
        patch_searches_by(|| probe.overwrite_indices(&[8, 20], 0, &mut out)),
        0
    );
    assert_eq!(out, [0; 2]);
    let mut out = [0u64; 3];
    probe.overwrite_indices(&[3, 4, 7], 0, &mut out);
    assert_eq!(out, [50, 0, 90]);

    // No patches: no position is patched, none searched.
    let empty = PatchProbe::new(
        Node::Primitive(Words::U32(&[])),
        Node::Primitive(Words::U32(&[])),
        0,
    );
    assert_eq!(patch_searches_by(|| assert_eq!(empty.lookup(0), None)), 0);
}

/// A batched read merges its patches by reading each patched position in
/// its range once, however many indices lie between two patches: rereading
/// the current patch's position at every index cost one decode of the
/// patch positions an index (bit-packed here, one unpacked value a read).
#[test]
fn a_patch_merge_reads_each_patched_position_once() {
    use crate::bitpacked::{packed_16, unpacked_by};
    let mut words = Vec::new();
    // Positions 100, 900 and 5,000, the last past every index read.
    let probe = PatchProbe::new(
        Node::BitPacked(packed_16(&[100, 900, 5_000], &mut words)),
        Node::Primitive(Words::U32(&[1, 9, 50])),
        0,
    );
    let indices: Vec<usize> = (0..1_000).collect();
    let mut out = vec![0u64; indices.len()];
    let reads = unpacked_by(|| probe.overwrite_indices(&indices, 0, &mut out));
    let mut want = vec![0u64; indices.len()];
    (want[100], want[900]) = (1, 9);
    assert_eq!(out, want);
    // The search for the first patch in range reads at most two positions
    // of three, the merge each of the three once.
    assert!(
        reads <= 5,
        "{reads} patched positions read for 1,000 indices"
    );
}

/// The kinds `extend_into` appends as it reads, none zeroed first: plain
/// words, constants, sequences, bit-packed values and run ends, frames of
/// reference and windows over one of those, and dictionaries whose codes
/// append so. A sparse column reads into a zeroed tail, as does a window or
/// a dictionary over one. Chunks answer no without asking each chunk, even
/// where every chunk appends.
#[test]
fn extends_unzeroed_names_the_kinds_that_append_as_they_read() {
    let words = [1u32, 2, 3, 4];
    let plain = || Node::Primitive(Words::U32(&words));
    let dict = || {
        Node::Dict(DictNode::new(
            Node::Primitive(Words::U8(&[0, 1, 0, 2])),
            plain(),
        ))
    };
    // Codes 0, 2, 0, 0: the fill, patched at row 1.
    let sparse = || Node::Sparse {
        fill: 0,
        patches: PatchProbe::new(
            Node::Primitive(Words::U32(&[1])),
            Node::Primitive(Words::U32(&[2])),
            0,
        ),
        len: 4,
    };
    let values: Vec<u32> = (0..1_024).collect();
    let mut packed_words = Vec::new();
    crate::bitpacked::packed_16(&values, &mut packed_words);
    let packed = Node::BitPacked(
        crate::bitpacked::PackedNode::new(Words::U32(&packed_words), 16, 0, 1_024, None)
            .expect("16-bit words"),
    );
    let unzeroed = [
        ("plain words", plain()),
        ("a constant", Node::Constant { value: 9, len: 4 }),
        ("a sequence", seq(4, 4, 10)),
        ("bit-packed values", packed),
        (
            "run ends",
            Node::RunEnd(RunEndNode::new(plain(), plain(), 0, 4)),
        ),
        (
            "a frame over plain words",
            Node::FoR {
                reference: 100,
                child: Box::new(plain()),
            },
        ),
        (
            "a window over a frame over plain words",
            Node::Slice {
                child: Box::new(Node::FoR {
                    reference: 100,
                    child: Box::new(plain()),
                }),
                start: 1,
                len: 2,
            },
        ),
        ("a dictionary", dict()),
        (
            "a frame over a dictionary",
            Node::FoR {
                reference: 100,
                child: Box::new(dict()),
            },
        ),
        (
            "a window over a dictionary",
            Node::Slice {
                child: Box::new(dict()),
                start: 1,
                len: 2,
            },
        ),
    ];
    for (kind, node) in &unzeroed {
        assert!(node.extends_unzeroed(), "{kind} append as they read");
    }
    let zeroed = [
        ("a sparse column", sparse()),
        (
            "a window over a sparse column",
            Node::Slice {
                child: Box::new(sparse()),
                start: 1,
                len: 2,
            },
        ),
        (
            "a dictionary over sparse codes",
            Node::Dict(DictNode::new(sparse(), plain())),
        ),
    ];
    for (kind, node) in &zeroed {
        assert!(!node.extends_unzeroed(), "{kind} read into a zeroed tail");
    }
    let chunks = Node::Chunked {
        chunks: vec![Chunk::new(0, plain()), Chunk::new(4, dict())],
        len: 8,
    };
    assert!(
        !chunks.extends_unzeroed(),
        "chunks of plain words and a dictionary answer no"
    );
}

/// A range appended to a buffer ([`Node::extend_into`]) holds what a read
/// into a zeroed buffer holds, after what the buffer held: for plain words
/// of each width, a constant, a frame of reference, a window, bit-packed
/// values with patches, one by one and across chunks, run ends from inside
/// a run, a dictionary over run-end codes over bit-packed values, as an
/// object column holds them, a dictionary over chunked codes, as a column
/// read into memory from a file's chunks holds them, and chunks of several
/// kinds, within one and across their boundaries; and nothing, for a range
/// of no rows.
#[test]
fn extend_into_appends_what_read_into_reads() {
    let check = |node: &Node<'_>, start: usize, len: usize| {
        let mut want = vec![0u64; len];
        node.read_into(start, &mut want);
        let mut out = vec![7u64, 8];
        node.extend_into(start, len, &mut out);
        assert_eq!(out[..2], [7, 8], "start {start}, len {len}");
        assert_eq!(out[2..], want[..], "start {start}, len {len}");
    };
    let (u8s, u16s) = ([1u8, 2, 250, 4], [1u16, 600, 3, 4]);
    let (u32s, u64s) = ([1u32, 70_000, 3, 4], [1u64, u64::MAX, 3, 4]);
    check(&Node::Primitive(Words::U8(&u8s)), 1, 3);
    check(&Node::Primitive(Words::U16(&u16s)), 0, 4);
    check(&Node::Primitive(Words::U32(&u32s)), 1, 2);
    check(&Node::Primitive(Words::U64(&u64s)), 1, 3);
    check(&Node::Primitive(Words::U64(&u64s)), 2, 0);
    check(&Node::Constant { value: 9, len: 5 }, 1, 4);
    check(&seq(4, 4, 1_000), 3, 500);
    check(&seq(u64::MAX - 10, 2, 6), 1, 5);
    let for_ = Node::FoR {
        reference: 100,
        child: Box::new(Node::Primitive(Words::U32(&u32s))),
    };
    check(&for_, 0, 4);
    check(
        &Node::Slice {
            child: Box::new(for_),
            start: 1,
            len: 3,
        },
        1,
        2,
    );

    // 3,000 values over three FastLanes chunks, patched at three positions.
    let values: Vec<u32> = (0..3_000).collect();
    let mut words = Vec::new();
    crate::bitpacked::packed_16(&values, &mut words);
    let patches = PatchProbe::new(
        Node::Primitive(Words::U32(&[5, 1_500, 2_999])),
        Node::Primitive(Words::U64(&[100_000, 200_000, 300_000])),
        0,
    );
    let packed = Node::BitPacked(
        crate::bitpacked::PackedNode::new(Words::U32(&words), 16, 0, 3_000, Some(patches))
            .expect("16-bit words"),
    );
    for (start, len) in [(3, 2_997), (1_499, 3), (1_000, 100), (0, 1_024)] {
        check(&packed, start, len);
    }

    // Runs of rows 0..2, 2..6 and 6..9 under offset 1.
    let run_ends = Node::RunEnd(RunEndNode::new(
        Node::Primitive(Words::U32(&[3, 7, 10])),
        Node::Primitive(Words::U32(&[10, 20, 30])),
        1,
        9,
    ));
    for (start, len) in [(2, 6), (0, 9), (3, 1), (5, 4), (4, 0)] {
        check(&run_ends, start, len);
    }

    // Codes 7, 107, 207 and 307 over rows 0..2, 2..5, 5..9 and 9..12, into
    // 1,024 bit-packed values.
    let dict_values: Vec<u32> = (0..1_024).map(|i| i * 5).collect();
    let mut dict_words = Vec::new();
    crate::bitpacked::packed_16(&dict_values, &mut dict_words);
    let run_coded = Node::Dict(DictNode::new(
        Node::RunEnd(RunEndNode::new(
            Node::Primitive(Words::U32(&[2, 5, 9, 12])),
            seq(7, 100, 4),
            0,
            12,
        )),
        Node::BitPacked(
            crate::bitpacked::PackedNode::new(Words::U32(&dict_words), 16, 0, 1_024, None)
                .expect("16-bit words"),
        ),
    ));
    for (start, len) in [(0, 12), (3, 1), (4, 6), (11, 1), (6, 0)] {
        check(&run_coded, start, len);
    }

    // A frame over plain words, a dictionary, bit-packed values and a
    // constant, at rows 0, 4, 7 and 1,031.
    let mut chunk_words = Vec::new();
    crate::bitpacked::packed_16(&dict_values, &mut chunk_words);
    let mixed = Node::Chunked {
        chunks: vec![
            Chunk::new(
                0,
                Node::FoR {
                    reference: 100,
                    child: Box::new(Node::Primitive(Words::U32(&[1, 2, 3, 4]))),
                },
            ),
            Chunk::new(
                4,
                Node::Dict(DictNode::new(
                    Node::Primitive(Words::U8(&[1, 0, 1])),
                    Node::Primitive(Words::U32(&[50, 60])),
                )),
            ),
            Chunk::new(
                7,
                Node::BitPacked(
                    crate::bitpacked::PackedNode::new(Words::U32(&chunk_words), 16, 0, 1_024, None)
                        .expect("16-bit words"),
                ),
            ),
            Chunk::new(1_031, Node::Constant { value: 9, len: 3 }),
        ],
        len: 1_034,
    };
    for (start, len) in [(0, 1_034), (2, 4), (4, 3), (5, 1_000), (1_030, 4), (3, 0)] {
        check(&mixed, start, len);
    }

    // Codes 2, 0, 1 and 1, 2 in two chunks, into 50, 60 and 70.
    let chunk_coded = Node::Dict(DictNode::new(
        Node::Chunked {
            chunks: vec![
                Chunk::new(0, Node::Primitive(Words::U8(&[2, 0, 1]))),
                Chunk::new(3, Node::Primitive(Words::U8(&[1, 2]))),
            ],
            len: 5,
        },
        Node::Primitive(Words::U32(&[50, 60, 70])),
    ));
    for (start, len) in [(0, 5), (1, 3), (3, 2), (2, 0)] {
        check(&chunk_coded, start, len);
    }
    check(
        &Node::Chunked {
            chunks: vec![
                Chunk::new(0, Node::Primitive(Words::U32(&[1, 2, 3, 4]))),
                Chunk::new(4, Node::Primitive(Words::U32(&[50, 60, 70]))),
            ],
            len: 7,
        },
        2,
        4,
    );
}

/// A bit-packed node sliced past its first chunk appends, under a window
/// and a frame in either order, what the unsliced values hold: its offset
/// into its first chunk and the window's start add to each read's start,
/// and its patches, at their unsliced positions under their own offset,
/// land where they lie and nowhere outside the read.
#[test]
fn extend_into_reads_a_sliced_packed_node_under_a_window_and_a_frame() {
    // 5,120 values; sliced at 1,061, the array keeps its last four
    // FastLanes chunks from 37 values into the first, and its patches.
    let source: Vec<u32> = (0..5_120u32).map(|i| i * 7 % 60_000).collect();
    let patched = [1_070u32, 2_047, 2_048, 3_333, 5_000];
    let exceptions = [70_000u64, 80_000, 90_000, 100_000, 110_000];
    let mut words = Vec::new();
    crate::bitpacked::packed_16(&source[1_024..], &mut words);
    let packed = || {
        let patches = PatchProbe::new(
            Node::Primitive(Words::U32(&patched)),
            Node::Primitive(Words::U64(&exceptions)),
            1_061,
        );
        Node::BitPacked(
            crate::bitpacked::PackedNode::new(Words::U32(&words), 16, 37, 4_059, Some(patches))
                .expect("16-bit words"),
        )
    };
    // The sliced array's value at `i`.
    let sliced = |i: usize| {
        let at = 1_061 + i;
        patched
            .iter()
            .position(|&p| p as usize == at)
            .map_or(u64::from(source[at]), |k| exceptions[k])
    };
    let window_over_frame = Node::Slice {
        child: Box::new(Node::FoR {
            reference: 1_000,
            child: Box::new(packed()),
        }),
        start: 500,
        len: 3_000,
    };
    let frame_over_window = Node::FoR {
        reference: 1_000,
        child: Box::new(Node::Slice {
            child: Box::new(packed()),
            start: 500,
            len: 3_000,
        }),
    };
    for (shape, node) in [
        ("a window over a frame", &window_over_frame),
        ("a frame over a window", &frame_over_window),
    ] {
        // The patches at 2,047 and 2,048 lie at the window's 486 and 487,
        // astride a chunk boundary; those at 1,070 and 5,000 outside it.
        for (start, len) in [(0, 3_000), (13, 1_000), (480, 30), (486, 2), (2_990, 10)] {
            let want: Vec<u64> = (start..start + len)
                .map(|k| 1_000 + sliced(500 + k))
                .collect();
            let mut out = vec![7u64, 8];
            node.extend_into(start, len, &mut out);
            assert_eq!(out[..2], [7, 8], "{shape}: start {start}, len {len}");
            assert_eq!(out[2..], want[..], "{shape}: start {start}, len {len}");
            let mut read = vec![0u64; len];
            node.read_into(start, &mut read);
            assert_eq!(read, want, "{shape}: read_into at {start}, len {len}");
        }
    }
}

/// A bit-packed node of width zero holds zeros but for its patches, which
/// a read appends where they lie, alone and under a frame: no words to
/// unpack is no reason to skip them.
#[test]
fn extend_into_writes_a_zero_width_packed_nodes_patches() {
    // 2,000 zeros from 37 values into their first chunk, patched at 3,
    // 1,024 and 1,999 (stored at 40, 1,061 and 2,036 under offset 37).
    let patched = [40u32, 1_061, 2_036];
    let exceptions = [5u64, 6, 7];
    let packed = || {
        let patches = PatchProbe::new(
            Node::Primitive(Words::U32(&patched)),
            Node::Primitive(Words::U64(&exceptions)),
            37,
        );
        Node::BitPacked(
            crate::bitpacked::PackedNode::new(Words::U16(&[]), 0, 37, 2_000, Some(patches))
                .expect("no words at width zero"),
        )
    };
    let value = |i: usize| match i {
        3 => 5,
        1_024 => 6,
        1_999 => 7,
        _ => 0,
    };
    let framed = Node::FoR {
        reference: 10,
        child: Box::new(packed()),
    };
    for (shape, node, reference) in [("alone", &packed(), 0), ("under a frame", &framed, 10)] {
        for (start, len) in [(0, 2_000), (3, 1), (4, 1_020), (1_000, 1_000), (1_990, 10)] {
            let want: Vec<u64> = (start..start + len).map(|i| reference + value(i)).collect();
            let mut out = vec![7u64, 8];
            node.extend_into(start, len, &mut out);
            assert_eq!(out[..2], [7, 8], "{shape}: start {start}, len {len}");
            assert_eq!(out[2..], want[..], "{shape}: start {start}, len {len}");
        }
    }
}

/// A dictionary and a sparse column append their own values after what the
/// buffer held and touch nothing before: the codes resolved through the
/// values, the fill with the patches over it, alone and under a frame or a
/// window.
#[test]
fn extend_into_appends_dictionaries_and_sparse_columns_after_what_the_buffer_held() {
    let dict = || {
        Node::Dict(DictNode::new(
            Node::Primitive(Words::U8(&[0, 1, 0, 2, 2, 1])),
            Node::Primitive(Words::U32(&[10, 20, 30])),
        ))
    };
    // Patched at 1 and 4 (stored at 11 and 14 under offset 10).
    let sparse = || Node::Sparse {
        fill: 9,
        patches: PatchProbe::new(
            Node::Primitive(Words::U32(&[11, 14])),
            Node::Primitive(Words::U64(&[5, 6])),
            10,
        ),
        len: 6,
    };
    let cases = [
        ("a dictionary", dict(), vec![10u64, 20, 10, 30, 30, 20]),
        (
            "a frame over a dictionary",
            Node::FoR {
                reference: 100,
                child: Box::new(dict()),
            },
            vec![110, 120, 110, 130, 130, 120],
        ),
        ("a sparse column", sparse(), vec![9, 5, 9, 9, 6, 9]),
        (
            "a window over a sparse column",
            Node::Slice {
                child: Box::new(sparse()),
                start: 1,
                len: 4,
            },
            vec![5, 9, 9, 6],
        ),
    ];
    for (kind, node, values) in &cases {
        let n = values.len();
        for (start, len) in [(0, n), (1, n - 2), (n - 1, 1), (2, 0)] {
            let mut out = vec![7u64, 8];
            node.extend_into(start, len, &mut out);
            assert_eq!(out[..2], [7, 8], "{kind}: start {start}, len {len}");
            assert_eq!(
                out[2..],
                values[start..start + len],
                "{kind}: start {start}, len {len}"
            );
        }
    }
}

#[test]
fn sequence_value_at_wide_domain() {
    let n = seq(u64::MAX - 10, 2, 6);
    assert_eq!(n.value_at(5), u64::MAX);
}

#[test]
fn constant_bounds() {
    let n = Node::Constant { value: 7, len: 3 };
    assert_eq!((n.lower_bound(6), n.upper_bound(6)), (0, 0));
    assert_eq!((n.lower_bound(7), n.upper_bound(7)), (0, 3));
    assert_eq!((n.lower_bound(8), n.upper_bound(8)), (3, 3));
}

#[test]
fn for_underflow_guard() {
    // reference 100 over [0, 0, 2] -> logical [100, 100, 102]
    let child = Node::Primitive(Words::U64(&[0, 0, 2]));
    let n = Node::FoR {
        reference: 100,
        child: Box::new(child),
    };
    assert_eq!((n.lower_bound(50), n.upper_bound(50)), (0, 0));
    assert_eq!((n.lower_bound(100), n.upper_bound(100)), (0, 2));
    assert_eq!((n.lower_bound(101), n.upper_bound(101)), (2, 2));
    assert_eq!((n.lower_bound(102), n.upper_bound(102)), (2, 3));
    assert_eq!(n.value_at(2), 102);
}

/// Bulk reads add a frame's reference as a point read does, a dictionary's of
/// its values under one too: a sum past the widest value, which only a corrupt
/// file holds, stops at it. Beside values whose sums stay below it, alone,
/// twice, and where only the bits of all the values together would pass it.
#[test]
fn bulk_reads_of_a_frame_stop_at_the_widest_value() {
    let cases: [(u64, &[u64]); 6] = [
        (100, &[0, 3, 1, 2, 70_000]),
        (u64::MAX - 5, &[0, 1, 6, 5, u64::MAX, 2, 4]),
        (u64::MAX - 5, &[1, 2, 4]),
        (u64::MAX - 5, &[5, 5, 5, 5, 5]),
        (u64::MAX - 5, &[6, 6]),
        (u64::MAX, &[0, 1]),
    ];
    for (reference, values) in cases {
        let frame = Node::FoR {
            reference,
            child: Box::new(Node::Primitive(Words::U64(values))),
        };
        let want: Vec<u64> = values
            .iter()
            .map(|&value| reference.saturating_add(value))
            .collect();
        let points: Vec<u64> = (0..values.len()).map(|i| frame.value_at(i)).collect();
        assert_eq!(points, want, "points over {reference}");
        let mut read = vec![0; values.len()];
        frame.read_into(0, &mut read);
        assert_eq!(read, want, "read_into over {reference}");
        let mut appended = vec![u64::MAX, 8];
        frame.extend_into(0, values.len(), &mut appended);
        assert_eq!(appended[..2], [u64::MAX, 8], "what the buffer held");
        assert_eq!(appended[2..], want, "extend_into over {reference}");
        let indices: Vec<usize> = (0..values.len()).collect();
        frame.read_indices_into(&indices, 0, &mut read);
        assert_eq!(read, want, "read_indices_into over {reference}");
        let codes: Vec<u64> = (0..values.len() as u64).collect();
        let dict = DictNode::new(Node::Primitive(Words::U64(&codes)), frame);
        dict.read_into(0, &mut read);
        assert_eq!(read, want, "a dictionary's read over {reference}");
    }
}

#[test]
fn slice_clamp_rebase() {
    // child [1, 3, 3, 5, 7], window [1, 4) -> [3, 3, 5]
    let child = Node::Primitive(Words::U32(&[1, 3, 3, 5, 7]));
    let n = Node::Slice {
        child: Box::new(child),
        start: 1,
        len: 3,
    };
    assert_eq!((n.lower_bound(0), n.upper_bound(0)), (0, 0));
    assert_eq!((n.lower_bound(3), n.upper_bound(3)), (0, 2));
    assert_eq!((n.lower_bound(5), n.upper_bound(5)), (2, 3));
    assert_eq!((n.lower_bound(9), n.upper_bound(9)), (3, 3));
    assert_eq!(n.value_at(2), 5);
}

/// A window reads its child's rows from its start, as its own: a
/// run-end child takes it as its offset, any other child keeps a slice
/// over it, and a window past the child's rows resolves to nothing.
#[test]
fn windows_fold_into_run_ends_and_decline_past_the_child() {
    let runs = || {
        // ends [4, 8, 10] over values [2, 5, 9]: [2, 2, 2, 2, 5, 5, 5, 5, 9, 9]
        Node::RunEnd(RunEndNode::new(
            Node::Primitive(Words::U64(&[4, 8, 10])),
            Node::Primitive(Words::U64(&[2, 5, 9])),
            0,
            10,
        ))
    };
    let window = Node::window(runs(), 3, 6).expect("a window inside the runs");
    assert!(matches!(window, Node::RunEnd(_)));
    assert_eq!(window.len(), 6);
    let values: Vec<u64> = (0..6).map(|i| window.value_at(i)).collect();
    assert_eq!(values, [2, 5, 5, 5, 5, 9]);
    assert_eq!(window.bounds(5), (1, 5));
    let nested = Node::window(window, 1, 4).expect("a window inside the window");
    assert_eq!(nested.bounds(5), (0, 4));
    assert_eq!(nested.value_at(3), 5);

    let words = || Node::Primitive(Words::U32(&[1, 3, 5]));
    assert!(matches!(
        Node::window(words(), 1, 2),
        Some(Node::Slice {
            start: 1,
            len: 2,
            ..
        })
    ));
    for (start, len) in [(9, 2), (11, 0), (usize::MAX, 2)] {
        assert!(Node::window(runs(), start, len).is_none(), "{start}+{len}");
    }
    for (start, len) in [(2, 2), (4, 0), (usize::MAX, 2)] {
        assert!(Node::window(words(), start, len).is_none(), "{start}+{len}");
    }
}

#[test]
fn chunked_boundary_selection() {
    // chunks [1, 2, 2] and [2, 2, 3]: an equal run spans the boundary
    let a = Node::Primitive(Words::U32(&[1, 2, 2]));
    let b = Node::Primitive(Words::U32(&[2, 2, 3]));
    let n = Node::Chunked {
        chunks: vec![Chunk::new(0, a), Chunk::new(3, b)],
        len: 6,
    };
    assert_eq!((n.lower_bound(2), n.upper_bound(2)), (1, 5));
    assert_eq!((n.lower_bound(1), n.upper_bound(1)), (0, 1));
    assert_eq!((n.lower_bound(3), n.upper_bound(3)), (5, 6));
    assert_eq!((n.lower_bound(4), n.upper_bound(4)), (6, 6));
    assert_eq!(n.value_at(4), 2);
    assert_eq!(n.value_at(5), 3);
}

/// A chunked node's bounds are its lower and upper bounds: for a value
/// held in one chunk, one whose rows run on through a whole chunk into
/// the next, values below, between and past the chunks' own, and a node
/// of no chunks.
#[test]
fn chunked_bounds_match_the_bounds_taken_apart() {
    // chunks [1, 2, 2], [2, 2, 2] and [2, 3, 5]: the value 2 runs on
    // through the middle chunk.
    let chunks = vec![
        Chunk::new(0, Node::Primitive(Words::U32(&[1, 2, 2]))),
        Chunk::new(3, Node::Primitive(Words::U32(&[2, 2, 2]))),
        Chunk::new(6, Node::Primitive(Words::U32(&[2, 3, 5]))),
    ];
    let n = Node::Chunked { chunks, len: 9 };
    assert_eq!(n.bounds(2), (1, 7));
    for needle in (0..=6).chain([u64::MAX]) {
        let apart = (n.lower_bound(needle), n.upper_bound(needle));
        assert_eq!(n.bounds(needle), apart, "{needle}");
    }
    let none = Node::Chunked {
        chunks: Vec::new(),
        len: 0,
    };
    assert_eq!(none.bounds(0), (0, 0));
    assert_eq!(none.bounds(7), (0, 0));
}

/// A chunked column's bounds are searched in the chunks holding them,
/// found by the chunks' last values: one chunk holding both by its own
/// bounds, and a value whose rows run on into the next chunk by its first
/// chunk's lower bound and its last chunk's upper bound, as the column's
/// bounds taken apart search them. A needle past every value searches no
/// chunk.
#[test]
fn a_chunked_columns_bounds_search_the_chunks_holding_them() {
    use crate::bitpacked::{packed_16, unpacked_by};
    // Three chunks of 1,024 runs of three rows, each a dictionary over
    // run codes, as a column read into memory from a file of several
    // chunks holds them: chunk `c`'s run `j` holds `2 * (1,023c + j)` in
    // rows `3,072c + 3j..3,072c + 3j + 3`, so each chunk's first value
    // repeats the last of the chunk before it. The dictionaries hold
    // their values out of order: run `j` takes the code `7j mod 1,024`,
    // and code `k` names run `439k mod 1,024`'s value (439 is 7's
    // inverse mod 1,024).
    let value = |chunk: u32, run: u32| 2 * (1_023 * chunk + run);
    let ends: Vec<u32> = (1..=1_024).map(|run| 3 * run).collect();
    let codes: Vec<u64> = (0..1_024).map(|run| 7 * run % 1_024).collect();
    let dictionaries: Vec<Vec<u32>> = (0..3)
        .map(|chunk| {
            (0..1_024)
                .map(|code| value(chunk, 439 * code % 1_024))
                .collect()
        })
        .collect();
    let mut words: Vec<[Vec<u32>; 2]> = (0..3).map(|_| Default::default()).collect();
    let chunks = words
        .iter_mut()
        .zip(&dictionaries)
        .enumerate()
        .map(|(chunk, ([ends_words, values_words], dictionary))| {
            let codes = RunEndNode::new(
                Node::BitPacked(packed_16(&ends, ends_words)),
                Node::Primitive(Words::U64(&codes)),
                0,
                3_072,
            );
            let values = Node::BitPacked(packed_16(dictionary, values_words));
            let dictionary = DictNode::new(Node::RunEnd(codes), values);
            Chunk::new(3_072 * chunk, Node::Dict(dictionary))
        })
        .collect();
    let probe = crate::SortedProbe {
        root: Node::Chunked { chunks, len: 9_216 },
    };
    let Node::Chunked { chunks, .. } = &probe.root else {
        unreachable!("a chunked column");
    };
    let column: Vec<u64> = (0..3)
        .flat_map(|chunk| (0..1_024).flat_map(move |run| [u64::from(value(chunk, run)); 3]))
        .collect();
    // Each needle, with the chunks holding its lower and upper bounds
    // (none past every value).
    let cases: &[(u64, Option<(usize, usize)>)] = &[
        (0, Some((0, 0))),
        (1, Some((0, 0))),
        (1_000, Some((0, 0))),
        (2_046, Some((0, 1))),
        (2_047, Some((1, 1))),
        (3_001, Some((1, 1))),
        (4_092, Some((1, 2))),
        (5_000, Some((2, 2))),
        (6_138, Some((2, 2))),
        (6_139, None),
    ];
    let want = |needle: u64| {
        (
            column.partition_point(|&v| v < needle),
            column.partition_point(|&v| v <= needle),
        )
    };
    // Each chunk's last value is read once, then kept, as are its runs.
    for &(needle, _) in cases {
        probe.bounds(needle);
    }
    let reads: Vec<(u64, usize)> = cases
        .iter()
        .map(|&(needle, _)| {
            let reads = unpacked_by(|| assert_eq!(probe.bounds(needle), want(needle), "{needle}"));
            (needle, reads)
        })
        .collect();
    let searched: Vec<(u64, usize)> = cases
        .iter()
        .map(|&(needle, held)| {
            let reads = unpacked_by(|| match held {
                None => {}
                Some((low, high)) if low == high => {
                    chunks[low].node.bounds(needle);
                }
                Some((low, high)) => {
                    chunks[low].node.lower_bound(needle);
                    chunks[high].node.upper_bound(needle);
                }
            });
            (needle, reads)
        })
        .collect();
    assert_eq!(reads, searched, "reads of the column and of its chunks");
    // A search of a chunk's 1,024 runs reads at most 11 of their
    // dictionary values, its bounds two more to find the needle's last
    // run, and each bound one end.
    for (&(needle, held), &(_, reads)) in cases.iter().zip(&reads) {
        let most = match held {
            None => 0,
            Some((low, high)) if low == high => 11 + 2 + 2,
            Some(_) => 2 * (11 + 1),
        };
        assert!(reads <= most, "needle {needle}: {reads} reads");
        // The column's bounds taken apart search the same chunks, a bound
        // each.
        let apart = unpacked_by(|| {
            assert_eq!(probe.lower_bound(needle), want(needle).0, "{needle}");
            assert_eq!(probe.upper_bound(needle), want(needle).1, "{needle}");
        });
        let most = if held.is_some() { 2 * (11 + 1) } else { 0 };
        assert!(apart <= most, "needle {needle}: {apart} reads apart");
    }
}

#[test]
fn words_needle_above_width_max() {
    let n = Node::Primitive(Words::U8(&[1, 2, 3]));
    assert_eq!(n.lower_bound(300), 3);
    assert_eq!(n.upper_bound(300), 3);
}

#[test]
fn read_indices_matches_value_at_across_node_kinds() {
    let check = |node: &Node<'_>, indices: &[usize]| {
        let mut out = vec![0u64; indices.len()];
        node.read_indices_into(indices, 0, &mut out);
        let want: Vec<u64> = indices.iter().map(|&i| node.value_at(i)).collect();
        assert_eq!(out, want);
    };

    // RunEnd with offset
    let re = Node::RunEnd(RunEndNode::new(
        Node::Primitive(Words::U32(&[3, 7, 10])),
        Node::Primitive(Words::U32(&[10, 20, 30])),
        1,
        9,
    ));
    check(&re, &[0, 1, 2, 5, 5, 6, 8]);

    // Sparse with patches
    let sp = Node::Sparse {
        fill: 99,
        patches: PatchProbe::new(
            Node::Primitive(Words::U32(&[2, 5, 8])),
            Node::Primitive(Words::U32(&[11, 22, 33])),
            0,
        ),
        len: 10,
    };
    check(&sp, &[0, 2, 2, 4, 5, 7, 8, 9]);

    // FoR(Dict) + Slice + Chunked
    let dict = Node::FoR {
        reference: 100,
        child: Box::new(Node::Dict(DictNode::new(
            Node::Primitive(Words::U8(&[0, 2, 1, 2, 0, 1, 2, 0])),
            Node::FoR {
                reference: 5,
                child: Box::new(Node::Primitive(Words::U32(&[10, 20, 30]))),
            },
        ))),
    };
    check(&dict, &[0, 1, 3, 3, 6, 7]);
    let sliced = Node::Slice {
        child: Box::new(dict),
        start: 2,
        len: 6,
    };
    check(&sliced, &[0, 2, 4, 5]);
    let chunked = Node::Chunked {
        chunks: vec![
            Chunk::new(0, Node::Primitive(Words::U32(&[1, 2, 3, 4]))),
            Chunk::new(4, Node::Primitive(Words::U32(&[50, 60, 70]))),
        ],
        len: 7,
    };
    check(&chunked, &[0, 3, 4, 6]);
}
