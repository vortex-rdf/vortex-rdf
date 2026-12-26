use super::*;

/// 2,048 values `i % 100` packed at 7 bits into `u32` words: 224 words
/// per 1,024-value chunk.
fn packed_7() -> Vec<u32> {
    use fastlanes::BitPacking;
    let values: Vec<u32> = (0..2_048u32).map(|i| i % 100).collect();
    let mut words = vec![0u32; 448];
    let chunks = values.as_chunks::<1_024>().0;
    for (chunk, out) in chunks.iter().zip(words.as_chunks_mut::<224>().0) {
        u32::pack::<7, 224>(chunk, out);
    }
    words
}

/// A packed node checks its packing when built: its bit width fits the
/// word, and its buffer holds every chunk its rows reach, so no read of its
/// rows fails the bounds check every unpack takes its words through.
#[test]
fn new_checks_the_packing() {
    let words = packed_7();
    let new = |words: &[u32], bit_width, offset, len| {
        PackedNode::new(Words::U32(words), bit_width, offset, len, None).is_some()
    };
    assert!(new(&words, 7, 0, 2_048));
    assert!(!new(&words[..447], 7, 0, 2_048), "a word short");
    assert!(!new(&words, 33, 0, 2_048), "wider than the word");
    assert!(new(&words, 7, 1, 2_047));
    assert!(!new(&words, 7, 1, 2_048), "a third chunk");
    assert!(new(&[], 0, 0, 2_048), "a zero width packs no words");
    let node = PackedNode::new(Words::U32(&words), 7, 0, 2_048, None).unwrap();
    assert_eq!(node.value_at(1_500), 1_500 % 100);
}

/// Counts and finds take each chunk part as a read does, by the read
/// rule: a few values one by one, a part up to the crossover (96 values
/// of `u32` words) at its positions, and only a longer part as its whole
/// chunk. Each answers as a plain scan.
#[test]
fn counts_and_finds_unpack_as_reads_do() {
    use crate::search::{Count, Offsets};
    let words = packed_7();
    let node = PackedNode::new(Words::U32(&words), 7, 0, 2_048, None).unwrap();
    let at = |i: usize| (i % 100) as u64;
    let windows = [
        (5, 3, 3),
        (1_022, 3, 3),
        (100, 40, 40),
        (0, 100, 1_024),
        (0, 2_048, 2_048),
    ];
    for (start, len, unpacked) in windows {
        let needle = at(start + 1);
        let want: Vec<usize> = (0..len).filter(|&k| at(start + k) == needle).collect();
        let mut count = Count(0);
        let counted = unpacked_by(|| node.eq_into(start, len, needle, 0, &mut count));
        assert_eq!(counted, unpacked, "count {start}..+{len}");
        assert_eq!(count.0, want.len(), "count {start}..+{len}");
        let mut offsets = Vec::new();
        let found = unpacked_by(|| node.eq_into(start, len, needle, 0, &mut Offsets(&mut offsets)));
        assert_eq!(found, unpacked, "find {start}..+{len}");
        assert_eq!(offsets, want, "find {start}..+{len}");
        let mut out = vec![0; len];
        let read = unpacked_by(|| node.read_into(start, &mut out));
        assert_eq!(read, unpacked, "read {start}..+{len}");
        assert_eq!(out, (start..start + len).map(at).collect::<Vec<_>>());
    }
}

/// The shape Vortex 0.99 writes for a full leaf's run ends: ascending
/// values bit-packed at the width of all but the last, which is one bit
/// wider and rides as the only patch, its value a constant as Vortex
/// stores constant patch values. Reads before the last position, and a
/// search whose probes stay there, search no patches; every read and
/// bound is exact.
#[test]
fn a_patch_at_the_last_position_leaves_the_reads_before_it_unsearched() {
    use crate::node::{Node, PatchProbe, patch_searches_by};
    let mut values: Vec<u32> = (1..3_000u32).map(|i| 20 * i).collect();
    values.push(65_536);
    let last = values.len() - 1;
    // The packed words hold 0 at the patched position.
    let mut packed = values.clone();
    packed[last] = 0;
    let mut words = Vec::new();
    packed_16(&packed, &mut words);
    let patches = PatchProbe::new(
        Node::Primitive(Words::U16(&[2_999])),
        Node::Constant {
            value: 65_536,
            len: 1,
        },
        0,
    );
    let node = Node::BitPacked(
        PackedNode::new(Words::U32(&words), 16, 0, values.len(), Some(patches))
            .expect("16-bit words"),
    );

    let searches = patch_searches_by(|| {
        for (i, &v) in values[..last].iter().enumerate() {
            assert_eq!(node.value_at(i), u64::from(v), "value_at({i})");
        }
    });
    assert_eq!(searches, 0, "reads before the patched position");
    let searches = patch_searches_by(|| assert_eq!(node.value_at(last), 65_536));
    assert_eq!(searches, 1, "the patched position");

    for needle in [0u64, 20, 21, 59_980, 59_981, 65_536, 65_537] {
        let lo = values.partition_point(|&v| u64::from(v) < needle);
        let hi = values.partition_point(|&v| u64::from(v) <= needle);
        assert_eq!(node.bounds(needle), (lo, hi), "bounds({needle})");
    }
    let searches = patch_searches_by(|| assert_eq!(node.lower_bound(20), 0));
    assert_eq!(searches, 0, "a search that stays before the patch");
}

/// The read rule's tiers at their edges, per word width.
#[test]
fn the_read_rule_by_word_width() {
    assert_eq!(unpack_tier::<u32>(1), Tier::OneByOne);
    assert_eq!(unpack_tier::<u32>(6), Tier::OneByOne);
    assert_eq!(unpack_tier::<u32>(7), Tier::Positions);
    assert_eq!(unpack_tier::<u32>(96), Tier::Positions);
    assert_eq!(unpack_tier::<u32>(97), Tier::Chunk);
    assert_eq!(unpack_tier::<u8>(16), Tier::Positions);
    assert_eq!(unpack_tier::<u8>(17), Tier::Chunk);
    assert_eq!(unpack_tier::<u64>(128), Tier::Positions);
    assert_eq!(unpack_tier::<u64>(129), Tier::Chunk);
}

/// Non-consecutive ascending indices inside a FastLanes chunk follow the
/// same three-tier unpack rule and match `value_at` at every position
/// (including duplicates and across chunk boundaries).
#[test]
fn read_indices_batches_by_fastlanes_chunk() {
    let words = packed_7();
    let node = PackedNode::new(Words::U32(&words), 7, 0, 2_048, None).unwrap();
    let at = |i: usize| (i % 100) as u64;

    // 4 sparse hits in chunk 0 (OneByOne) + 40 strided hits in chunk 1 (Positions)
    let mut mixed: Vec<usize> = vec![3, 17, 400, 999];
    mixed.extend((0..40).map(|k| 1_024 + k * 25));
    let mut out = vec![0; mixed.len()];
    let unpacked = unpacked_by(|| node.read_indices_into(&mixed, 0, &mut out));
    assert_eq!(unpacked, 4 + 40);
    assert_eq!(out, mixed.iter().map(|&i| at(i)).collect::<Vec<_>>());

    // 120 strided hits in chunk 0 (above u32 crossover 96 -> whole 1024-value SIMD chunk)
    // plus duplicates and 2 hits in chunk 1 (OneByOne).
    let mut dense: Vec<usize> = (0..120).map(|k| k * 8).collect();
    dense.push(952); // duplicate of last in chunk 0
    dense.extend([1_030, 2_040]);
    let mut out = vec![0; dense.len()];
    let unpacked = unpacked_by(|| node.read_indices_into(&dense, 0, &mut out));
    assert_eq!(unpacked, 1_024 + 2);
    assert_eq!(out, dense.iter().map(|&i| at(i)).collect::<Vec<_>>());
}

/// A read past a node's words, at positions only a corrupt or crafted file
/// gives (a dictionary code past its values), panics at the bounds check
/// every unpack takes its chunk's words through, whichever way it unpacks
/// them (one value at a time, at their positions, or the whole chunk) and
/// whether the chunk starts past the words or inside them.
#[test]
fn reads_past_the_words_panic_at_their_bounds_check() {
    let mut words = Vec::new();
    let node = packed_16(&[1, 2, 3], &mut words);
    // Half a chunk more words than the node's rows reach.
    let mut longer = Vec::new();
    packed_16(&[1, 2, 3], &mut longer);
    longer.resize(longer.len() + 256, 0);
    let half_more = PackedNode::new(Words::U32(&longer), 16, 0, 3, None).unwrap();
    let tiers = [
        (1, Tier::OneByOne),
        (unpack_crossover::<u32>(), Tier::Positions),
        (FL_CHUNK, Tier::Chunk),
    ];
    // Chunk 2 lies past words that hold chunk 0 only; chunk 1 of the longer
    // words starts inside them and ends past them.
    for (node, c) in [(&node, 2), (&half_more, 1)] {
        for (n, tier) in tiers {
            assert_eq!(unpack_tier::<u32>(n), tier);
            let indices: Vec<usize> = (c * FL_CHUNK..c * FL_CHUNK + n).collect();
            let mut out = vec![0; n];
            let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                node.read_indices_into(&indices, 0, &mut out);
            }));
            let panic = read.expect_err("a read past the words panics");
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or_default();
            assert!(
                message.contains("bit-packed read past its words"),
                "chunk {c}, {tier:?}: {message}"
            );
        }
    }
}

/// The last position a read can name, past the words of a node at its
/// word's full width, panics at the bounds check too, not in the arithmetic
/// that finds its chunk.
#[test]
#[should_panic(expected = "bit-packed read past its words")]
fn the_last_position_panics_at_the_bounds_check() {
    // One chunk at 32 bits a value: 1,024 words.
    let words = vec![0u32; 1_024];
    let node = PackedNode::new(Words::U32(&words), 32, 0, FL_CHUNK, None).unwrap();
    let _ = node.value_at(usize::MAX);
}
