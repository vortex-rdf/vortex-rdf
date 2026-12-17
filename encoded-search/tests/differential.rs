//! Differential suite: probe bounds and point access against two oracles —
//! the canonical `partition_point` floor on every needle and vortex's generic
//! `search_sorted` kernel on a sample of them — over forced-encoding fixtures
//! and a randomized sweep through the default BtrBlocks cascade.
//!
//! Forced fixtures assert the resolved `node_kinds`, so a compressor change
//! that silently reroutes a fixture to a different encoding fails the test
//! instead of shrinking coverage.

mod common;

use common::{
    BITPACKING, FOR, assert_bulk_reads, canonical_index_bounds, compress_array_with,
    compress_default, compress_with, session,
};
use vortex_array::arrays::{ChunkedArray, ConstantArray, PrimitiveArray, SliceArray};
use vortex_array::scalar::Scalar;
use vortex_array::search_sorted::{SearchSorted, SearchSortedArray, SearchSortedSide};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_btrblocks::schemes::integer;
use vortex_rdf_encoded_search::{NodeKind, SortedProbe};
use vortex_sequence::Sequence;

/// Top-level encoding ids the probe resolves; a declined array with one of
/// these at its root is a resolver bug, not an unsupported shape. Every
/// frame-of-reference array reports `fastlanes.for.v2` in memory, and every
/// bit-packed array `fastlanes.bitpacked.v2`; the session's edition keeps the
/// compressor's on a single reference and a single bit width.
const SUPPORTED_ENCODINGS: &[&str] = &[
    "vortex.primitive",
    "vortex.constant",
    "vortex.sequence",
    "vortex.runend",
    "fastlanes.for.v2",
    "fastlanes.bitpacked.v2",
    "fastlanes.delta",
    "vortex.slice",
    "vortex.chunked",
    "vortex.dict",
    "vortex.shared",
    "vortex.sparse",
    "fastlanes.rle",
];

/// Most generic-oracle calls a single fixture makes. Fixtures with fewer
/// needles than this check every one of them; larger ones are stride-sampled.
const GENERIC_ORACLE_NEEDLES: usize = 256;

/// The generic-oracle budget per default-cascade fixture. The cascade picks
/// delta for most of them, and an encoding without a native `search_sorted`
/// kernel (delta) answers the generic oracle through per-element point reads
/// that each decode a block; every needle still meets the canonical oracle.
const CASCADE_ORACLE_NEEDLES: usize = 64;

fn ctx() -> ExecutionCtx {
    session().create_execution_ctx()
}

/// The delta scheme at a zero ratio, which makes the cascade pick Delta
/// whenever it applies.
static DELTA: integer::DeltaScheme = integer::DeltaScheme::new(0.0);

/// Needle set exercising every boundary of `data`: each distinct value and its
/// neighbors, domain extremes, and values beyond the array's ptype.
fn needles_for(data: &[u32]) -> Vec<u64> {
    let mut needles = vec![0, 1, u64::from(u32::MAX), u64::from(u32::MAX) + 1, u64::MAX];
    for &v in data {
        let v = u64::from(v);
        needles.extend([v.saturating_sub(1), v, v + 1]);
    }
    needles.sort_unstable();
    needles.dedup();
    needles
}

/// Sorted 11-row runs whose RunEnd children both land on Sequence.
fn runend_sequence_22k() -> (Vec<u32>, ArrayRef) {
    let data: Vec<u32> = (0..22_000u32).map(|i| i / 11).collect();
    let arr = compress_with(&[&integer::RunEndScheme, &integer::SequenceScheme], &data);
    (data, arr)
}

fn bitpacked_4k() -> (Vec<u32>, ArrayRef) {
    let data: Vec<u32> = (0..4096u32).map(|i| i / 7).collect();
    let arr = compress_with(&[&BITPACKING], &data);
    (data, arr)
}

fn for_bitpacked_4k() -> (Vec<u32>, ArrayRef) {
    let data: Vec<u32> = (0..4096u32).map(|i| 1_000_000_000 + i / 3).collect();
    let arr = compress_with(&[&FOR, &BITPACKING], &data);
    (data, arr)
}

/// A sorted column with uneven steps, delta-encoded over bit-packed deltas
/// — the shape the default cascade now gives a sorted code column — at a
/// length that pads the last 1024-value block.
fn delta_bitpacked_5k() -> (Vec<u32>, ArrayRef) {
    let data = sorted_random(11, 5_000, 40);
    let arr = compress_with(&[&DELTA, &BITPACKING], &data);
    (data, arr)
}

/// Asserts a default-cascade fixture either probes exactly, its probe holding
/// `expect_kinds`, or declined because its root encoding is outside the
/// supported set while no kinds are expected of it; returns whether it
/// resolved.
fn assert_probe_or_unsupported(arr: &ArrayRef, data: &[u32], expect_kinds: &[NodeKind]) -> bool {
    if SortedProbe::resolve(arr).is_some() {
        assert_probe_with_budget(arr, data, expect_kinds, CASCADE_ORACLE_NEEDLES);
        true
    } else {
        let id = arr.encoding_id();
        assert!(
            !SUPPORTED_ENCODINGS.contains(&id.as_str()),
            "a supported root encoding ({id}) declined"
        );
        assert!(
            expect_kinds.is_empty(),
            "declined ({id}), but its probe must hold {expect_kinds:?}"
        );
        false
    }
}

/// The generic kernel's bounds of `needle` in `arr`, the needle cast to the
/// array's type; `None` for a needle that type cannot hold.
fn generic_bounds(arr: &ArrayRef, needle: u32) -> Option<(usize, usize)> {
    let probe = Scalar::from(needle).cast(arr.dtype()).ok()?;
    let mut ctx = ctx();
    let sorted = SearchSortedArray::new(arr, &mut ctx);
    let lo = sorted
        .search_sorted(&probe, SearchSortedSide::Left)
        .unwrap()
        .to_index();
    let hi = sorted
        .search_sorted(&probe, SearchSortedSide::Right)
        .unwrap()
        .to_index();
    Some((lo, hi))
}

/// Three-way agreement on bounds plus exact point access, with an optional
/// coverage assertion on the resolved probe tree.
fn assert_probe(arr: &ArrayRef, data: &[u32], expect_kinds: &[NodeKind]) {
    assert_probe_with_budget(arr, data, expect_kinds, GENERIC_ORACLE_NEEDLES);
}

/// [`assert_probe`] with an explicit cap on generic-oracle calls.
fn assert_probe_with_budget(
    arr: &ArrayRef,
    data: &[u32],
    expect_kinds: &[NodeKind],
    generic_budget: usize,
) {
    let probe = SortedProbe::resolve(arr)
        .unwrap_or_else(|| panic!("resolve declined ({})", arr.encoding_id()));
    let kinds = probe.node_kinds();
    for expected in expect_kinds {
        assert!(
            kinds.contains(expected),
            "kinds {kinds:?} missing {expected:?}"
        );
    }
    assert_eq!(probe.len(), data.len());

    let needles = needles_for(data);
    let generic_stride = needles.len().div_ceil(generic_budget);
    for (i, needle) in needles.iter().copied().enumerate() {
        let got = probe.bounds(needle);
        assert_eq!(
            got,
            canonical_index_bounds(data, needle),
            "canonical oracle, needle {needle}"
        );
        // A generic `search_sorted` call costs orders of magnitude more than
        // the canonical floor, so a high-cardinality fixture is stride-sampled
        // down to `generic_budget` of them. Index 0 and the ptype's upper
        // edge are always taken, and every needle still meets the canonical
        // oracle above.
        if i % generic_stride != 0 && needle != u64::from(u32::MAX) {
            continue;
        }
        if let Ok(narrow) = u32::try_from(needle)
            && let Some(generic) = generic_bounds(arr, narrow)
        {
            assert_eq!(got, generic, "generic oracle, needle {needle}");
        }
    }

    let stride = (data.len() / 1000).max(1);
    for i in (0..data.len()).step_by(stride) {
        assert_eq!(probe.value_at(i), u64::from(data[i]), "value_at({i})");
    }
    if let Some(last) = data.len().checked_sub(1) {
        assert_eq!(probe.value_at(last), u64::from(data[last]));
    }
    assert_bulk_reads(&probe, data);
}

/// Deterministic generator for the randomized sweeps.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

fn sorted_random(seed: u64, len: usize, max_step: u64) -> Vec<u32> {
    let mut rng = Lcg(seed);
    let mut value = 0u64;
    (0..len)
        .map(|_| {
            value = (value + rng.next() % (max_step + 1)).min(u64::from(u32::MAX));
            value as u32
        })
        .collect()
}

#[test]
fn probes_bitpacked() {
    let (data, arr) = bitpacked_4k();
    assert_probe(&arr, &data, &[NodeKind::BitPacked]);
}

#[test]
fn probes_bitpacked_zero_width() {
    // An all-zero column packs to a zero bit width: no words to unpack.
    let data = vec![0u32; 2048];
    let packed = vortex_fastlanes::bitpack_compress::bitpack_encode(
        &PrimitiveArray::from_iter(data.iter().copied()),
        0,
        None,
        &mut ctx(),
    )
    .unwrap()
    .into_array();
    assert_probe(&packed, &data, &[NodeKind::BitPacked]);
}

/// Bit-packed columns of every stored word width, with values past the packed
/// width carried as patches: every bulk read (`read_into`, `read_at`,
/// `count_eq`, `eq_offsets`) answers as the values do, the patches written
/// over the values unpacked around them, whole and sliced to start inside a
/// chunk.
#[test]
fn bulk_reads_of_bitpacked_words_with_patches() {
    use vortex_array::arrays::slice::SliceKernel;

    fn check<T>(outliers: [u64; 3])
    where
        T: vortex_array::dtype::NativePType + Into<u64> + TryFrom<u64>,
        <T as TryFrom<u64>>::Error: std::fmt::Debug,
    {
        let mut data: Vec<T> = (0..5000u64)
            .map(|i| T::try_from(i % 100).unwrap())
            .collect();
        for (at, outlier) in [17, 1500, 4999].into_iter().zip(outliers) {
            data[at] = T::try_from(outlier).unwrap();
        }
        let canonical = PrimitiveArray::from_iter(data.iter().copied());
        let packed =
            vortex_fastlanes::bitpack_compress::bitpack_encode(&canonical, 7, None, &mut ctx())
                .unwrap()
                .into_array();
        let probe = SortedProbe::resolve(&packed).expect("a bit-packed column resolves");
        assert!(
            probe.node_kinds().contains(&NodeKind::Patches),
            "{:?}: the outliers are patches",
            T::PTYPE
        );
        common::assert_bulk_reads(&probe, &data);
        // Sliced, the node reads from an offset into its first chunk: one
        // inside the chunk, one across chunks into the patched tail, and a
        // single patched row.
        for range in [1..5000usize, 1000..4100, 3000..5000, 1500..1501] {
            let sliced = <vortex_fastlanes::BitPacked as SliceKernel>::slice(
                packed.as_::<vortex_fastlanes::BitPacked>(),
                range.clone(),
                &mut ctx(),
            )
            .unwrap()
            .unwrap();
            let probe = SortedProbe::resolve(&sliced).expect("a sliced bit-packed column resolves");
            common::assert_bulk_reads(&probe, &data[range]);
        }
    }
    check::<u8>([200, 255, 129]);
    check::<u16>([40_000, 65_535, 1_000]);
    check::<u32>([1 << 30, u32::MAX as u64, 5_000]);
    check::<u64>([1 << 40, u64::MAX, 12_345]);
}

#[test]
fn probes_bitpacked_with_patches() {
    use vortex_array::arrays::slice::SliceKernel;

    // Mostly narrow values with a sorted tail of outliers above the packed
    // width, so patches carry the tail.
    let mut data: Vec<u32> = (0..3000u32).map(|i| i % 500).collect();
    data.sort_unstable();
    data.extend([100_000, 100_001, 200_000, u32::MAX - 1, u32::MAX]);
    let parr = PrimitiveArray::from_iter(data.iter().copied());
    let packed = vortex_fastlanes::bitpack_compress::bitpack_encode(&parr, 9, None, &mut ctx())
        .unwrap()
        .into_array();
    assert_probe(&packed, &data, &[NodeKind::BitPacked, NodeKind::Patches]);

    // Slicing through the encoding keeps the patches and moves their offset:
    // windows starting inside a block, on a block boundary, inside the
    // patched tail, and a single patched row.
    for range in [1..3005usize, 1024..3005, 2990..3005, 3001..3002] {
        let sliced = <vortex_fastlanes::BitPacked as SliceKernel>::slice(
            packed.as_::<vortex_fastlanes::BitPacked>(),
            range.clone(),
            &mut ctx(),
        )
        .unwrap()
        .unwrap();
        assert!(sliced.is::<vortex_fastlanes::BitPacked>(), "{range:?}");
        assert_probe(
            &sliced,
            &data[range],
            &[NodeKind::BitPacked, NodeKind::Patches],
        );
    }
}

#[test]
fn probes_delta_bitpacked() {
    let (data, arr) = delta_bitpacked_5k();
    assert_probe(&arr, &data, &[NodeKind::Delta, NodeKind::BitPacked]);

    // The narrower lane widths, whose blocks carry more bases: u8 (128 lanes)
    // and u16 (64), each sorted and padding its last block. Every needle meets
    // the canonical oracle; the generic one, which delta answers by a block
    // decode per element, takes the cascade's sample.
    let bytes: Vec<u8> = (0..3_000u32).map(|i| (i * 255 / 2_999) as u8).collect();
    let words: Vec<u16> = sorted_random(13, 3_000, 20)
        .into_iter()
        .map(|v| u16::try_from(v).unwrap())
        .collect();
    for (data, canonical) in [
        (
            bytes.iter().map(|&v| u32::from(v)).collect::<Vec<_>>(),
            PrimitiveArray::from_iter(bytes.iter().copied()).into_array(),
        ),
        (
            words.iter().map(|&v| u32::from(v)).collect(),
            PrimitiveArray::from_iter(words.iter().copied()).into_array(),
        ),
    ] {
        let arr = compress_array_with(&[&DELTA, &BITPACKING], canonical);
        assert_probe_with_budget(&arr, &data, &[NodeKind::Delta], CASCADE_ORACLE_NEEDLES);
    }
}

/// A sliced delta array starts inside a block (a physical offset) and ends
/// inside another; every value and bound still comes from the right block.
#[test]
fn probes_delta_sliced_within_blocks() {
    let (data, arr) = delta_bitpacked_5k();
    let sliced = arr.slice(1_030..4_100).unwrap();
    assert_probe(&sliced, &data[1_030..4_100], &[NodeKind::Delta]);
    let probe = SortedProbe::resolve(&sliced).expect("a sliced delta array resolves");
    for (i, &v) in data[1_030..4_100].iter().enumerate().step_by(97) {
        assert_eq!(probe.value_at(i), u64::from(v), "value at {i}");
    }
}

#[test]
fn probes_for_bitpacked() {
    let (data, arr) = for_bitpacked_4k();
    assert_probe(&arr, &data, &[NodeKind::FoR, NodeKind::BitPacked]);
}

#[test]
fn probes_runend_uniform_runs() {
    let (data, arr) = runend_sequence_22k();
    assert_probe(&arr, &data, &[NodeKind::RunEnd, NodeKind::Sequence]);
}

#[test]
fn probes_runend_bitpacked_children() {
    // Zipf-ish run lengths with both RunEnd children bit-packed, the shape a
    // sorted subject column takes on disk. Built directly: the cascade's
    // cost model may keep small children canonical.
    let mut rng = Lcg(7);
    let mut data = Vec::new();
    let mut value = 0u32;
    while data.len() < 20_000 {
        let run = 1 + (rng.next() % 64) as usize * (rng.next().is_multiple_of(4) as usize * 40 + 1);
        data.extend(std::iter::repeat_n(value, run));
        value += 1 + (rng.next() % 3) as u32;
    }
    let arr = run_end_bitpacked(&data, 0);
    assert_probe(&arr, &data, &[NodeKind::RunEnd, NodeKind::BitPacked]);
}

#[test]
fn probes_runend_ends_with_the_last_end_patched() {
    // The shape Vortex 0.97 writes for a full leaf's run ends: bit-packed at
    // the width of all but the last end, which equals the row count and is
    // one bit wider, so it rides as the only patch. Run searches read ends
    // on both sides of the patched position.
    let mut rng = Lcg(7);
    let mut data = Vec::new();
    let mut value = 0u32;
    while data.len() < 32_768 {
        let run = 1 + (rng.next() % 64) as usize * (rng.next().is_multiple_of(4) as usize * 40 + 1);
        data.extend(std::iter::repeat_n(value, run));
        value += 1 + (rng.next() % 3) as u32;
    }
    data.truncate(32_768);
    let arr = run_end_bitpacked(&data, 1);
    assert_probe(
        &arr,
        &data,
        &[NodeKind::RunEnd, NodeKind::BitPacked, NodeKind::Patches],
    );
}

/// `data` as a RunEnd array over bit-packed ends and values, whatever their
/// order: one run per stretch of equal values. The ends are packed
/// `ends_bits_short` bits narrower than their widest, the wider ones patched.
fn run_end_bitpacked(data: &[u32], ends_bits_short: u8) -> ArrayRef {
    let mut ends = Vec::new();
    let mut values = Vec::new();
    for (i, &v) in data.iter().enumerate() {
        if i + 1 == data.len() || data[i + 1] != v {
            ends.push((i + 1) as u32);
            values.push(v);
        }
    }
    let width = |max: u32| u8::try_from(32 - max.leading_zeros()).unwrap();
    let mut exec = ctx();
    let packed_ends = vortex_fastlanes::bitpack_compress::bitpack_encode(
        &PrimitiveArray::from_iter(ends.iter().copied()),
        width(ends.iter().copied().max().unwrap_or(0)) - ends_bits_short,
        None,
        &mut exec,
    )
    .unwrap()
    .into_array();
    let packed_values = vortex_fastlanes::bitpack_compress::bitpack_encode(
        &PrimitiveArray::from_iter(values.iter().copied()),
        width(values.iter().copied().max().unwrap_or(0)),
        None,
        &mut exec,
    )
    .unwrap()
    .into_array();
    vortex_array::arrays::RunEnd::try_new(packed_ends, packed_values, &mut exec)
        .unwrap()
        .into_array()
}

#[test]
fn probes_sequence() {
    let data: Vec<u32> = (0..5000u32).map(|i| 40 + i * 3).collect();
    let arr = compress_with(&[&integer::SequenceScheme], &data);
    assert_probe(&arr, &data, &[NodeKind::Sequence]);

    let direct =
        Sequence::try_new_typed::<u32>(40, 3, vortex_array::dtype::Nullability::NonNullable, 5000)
            .unwrap()
            .into_array();
    assert_probe(&direct, &data, &[NodeKind::Sequence]);

    // A negative step (the multiplier is stored signed) makes the run
    // descend, which the sorted contract excludes: it declines.
    let descending = Sequence::try_new(
        vortex_array::scalar::PValue::U32(100),
        vortex_array::scalar::PValue::I64(-1),
        vortex_array::dtype::PType::U32,
        vortex_array::dtype::Nullability::NonNullable,
        10,
    )
    .unwrap()
    .into_array();
    assert!(SortedProbe::resolve(&descending).is_none());
}

#[test]
fn probes_sequence_zero_multiplier() {
    let data = vec![9u32; 64];
    let arr =
        Sequence::try_new_typed::<u32>(9, 0, vortex_array::dtype::Nullability::NonNullable, 64)
            .unwrap()
            .into_array();
    // A zero multiplier resolves to the constant node.
    assert_probe(&arr, &data, &[NodeKind::Constant]);
}

#[test]
fn probes_constant() {
    let data = vec![7u32; 100];
    let arr = ConstantArray::new(Scalar::from(7u32), 100).into_array();
    assert_probe(&arr, &data, &[NodeKind::Constant]);
}

/// Asserts `arr` resolves with no [`NodeKind::Slice`] node: its windows were
/// folded into the run-end nodes beneath them.
fn assert_windows_folded(arr: &ArrayRef) {
    let kinds = SortedProbe::resolve(arr).unwrap().node_kinds();
    assert!(
        !kinds.contains(&NodeKind::Slice),
        "a window over a run-end column kept its Slice node: {kinds:?}"
    );
}

#[test]
fn probes_sliced_runend() {
    let (data, arr) = runend_sequence_22k();
    // Run boundary, mid-run, single-row, empty, and non-1024-aligned windows,
    // each both as an explicit Slice wrapper, which resolves to a run-end
    // node reading the window (searched by its runs, not by position), and
    // as `ArrayRef::slice`, which may keep the wrapper or push the window
    // into the RunEnd's offset; then a wrapper over such a pushed window,
    // whose offsets add up.
    let mut nested_runs = 0;
    for range in [
        11..22_000usize,
        5..1000,
        1030..2050,
        21_990..22_000,
        0..0,
        3..15_000,
        11..22,
        12_345..12_346,
    ] {
        let wrapped = SliceArray::new(arr.clone(), range.clone()).into_array();
        assert_probe(&wrapped, &data[range.clone()], &[NodeKind::RunEnd]);
        assert_windows_folded(&wrapped);
        let pushed = arr.slice(range.clone()).unwrap();
        assert_probe(&pushed, &data[range.clone()], &[]);
        // A pushed window that stayed run-end (a short one may come back
        // decoded) reads a window of it as its own too.
        let runs = SortedProbe::resolve(&pushed).unwrap().node_kinds()[0] == NodeKind::RunEnd;
        let inner = range.start + range.len() / 3..range.end - range.len() / 4;
        let local = inner.start - range.start..inner.end - range.start;
        let nested = SliceArray::new(pushed, local).into_array();
        assert_probe(&nested, &data[inner], &[]);
        if runs {
            assert_windows_folded(&nested);
            nested_runs += 1;
        }
    }
    assert!(nested_runs >= 4, "{nested_runs} nested run-end windows");
}

#[test]
fn probes_optimizer_sliced() {
    let (data, arr) = for_bitpacked_4k();
    for range in [0..4096usize, 7..4000, 1024..2048, 100..101] {
        // `ArrayRef::slice` may keep a Slice wrapper or push the window into
        // the child; both shapes must probe identically, so no kind assert.
        let sliced = arr.slice(range.clone()).unwrap();
        assert_probe(&sliced, &data[range], &[]);
    }
}

#[test]
fn probes_chunked_of_contiguous_slices() {
    let data: Vec<u32> = (0..8000u32).map(|i| i / 11).collect();
    let parent = compress_with(&[&integer::RunEndScheme, &integer::SequenceScheme], &data);
    let dtype = parent.dtype().clone();
    let chunked = |ranges: &[std::ops::Range<usize>]| {
        let chunks: Vec<ArrayRef> = ranges
            .iter()
            .map(|r| SliceArray::new(parent.clone(), r.clone()).into_array())
            .collect();
        ChunkedArray::try_new(chunks, dtype.clone())
            .unwrap()
            .into_array()
    };

    // Contiguous slices of one parent coalesce into a single window over it,
    // which the parent's run-end node reads as its own.
    let arr = chunked(&[0..3000, 3000..5000, 5000..8000]);
    let kinds = SortedProbe::resolve(&arr).unwrap().node_kinds();
    assert!(
        kinds.starts_with(&[NodeKind::Chunked, NodeKind::RunEnd])
            && kinds.iter().filter(|k| **k == NodeKind::RunEnd).count() == 1,
        "expected one merged window, got {kinds:?}"
    );
    assert_windows_folded(&arr);
    assert_probe(&arr, &data, &[NodeKind::Chunked, NodeKind::RunEnd]);

    // A gap between the windows keeps them as separate chunks.
    let arr = chunked(&[0..3000, 3500..8000]);
    let probe = SortedProbe::resolve(&arr).unwrap();
    assert_eq!(
        probe
            .node_kinds()
            .iter()
            .filter(|k| **k == NodeKind::RunEnd)
            .count(),
        2
    );
    assert_windows_folded(&arr);
    let expected: Vec<u32> = data[0..3000]
        .iter()
        .chain(&data[3500..8000])
        .copied()
        .collect();
    assert_probe(&arr, &expected, &[NodeKind::Chunked, NodeKind::RunEnd]);
}

#[test]
fn probes_chunked_mixed_encodings() {
    // Differently-encoded uneven chunks, an empty chunk, and an equal run
    // spanning the second chunk boundary.
    let c1: Vec<u32> = (0..1500u32).map(|i| i / 4).collect(); // ends at 374
    let c2: Vec<u32> = std::iter::repeat_n(374u32, 300).chain(375..2000).collect();
    let c3: Vec<u32> = (0..900u32).map(|i| 2000 + i * 2).collect();
    let chunks: Vec<ArrayRef> = vec![
        compress_with(&[&integer::RunEndScheme, &integer::SequenceScheme], &c1),
        PrimitiveArray::from_iter(std::iter::empty::<u32>()).into_array(),
        compress_with(&[&BITPACKING], &c2),
        compress_with(&[&FOR, &integer::SequenceScheme], &c3),
    ];
    let dtype = chunks[0].dtype().clone();
    let arr = ChunkedArray::try_new(chunks, dtype).unwrap().into_array();
    let data: Vec<u32> = c1.into_iter().chain(c2).chain(c3).collect();
    assert_probe(
        &arr,
        &data,
        &[NodeKind::Chunked, NodeKind::RunEnd, NodeKind::BitPacked],
    );
}

/// A default-cascade shape: the seed base, length and largest step of its
/// sorted values, and the salts it runs, each beside the node kinds its probe
/// must hold.
type CascadeShape = (u64, usize, u64, &'static [(u64, &'static [NodeKind])]);

/// Each shape runs one salt per encoding tree the cascade picks for it: one
/// tree for every salt of a shape, but the u16-crossing steps, where salt 5's
/// step of 2^16 adds patches under the bit-packed deltas. That probe, the
/// suite's one patched delta, must hold both kinds, so a cascade that stops
/// picking the tree fails here instead of dropping the case.
#[test]
fn probes_default_cascade_random() {
    let shapes: &[CascadeShape] = &[
        (1, 5000, 0, &[(0, &[])]),      // constant
        (2, 5000, 1, &[(0, &[])]),      // slow ramp, long runs
        (3, 5000, 3, &[(0, &[])]),      // short runs
        (4, 5000, 1000, &[(0, &[])]),   // wide spread
        (5, 20_000, 7, &[(0, &[])]),    // longer, moderate runs
        (6, 333, 1 << 20, &[(0, &[])]), // short, huge steps
        // u16-crossing steps
        (
            7,
            5000,
            65_536,
            &[(0, &[]), (5, &[NodeKind::Delta, NodeKind::Patches])],
        ),
        (8, 1, 5, &[(0, &[])]), // single element
    ];
    let mut resolved = 0usize;
    let mut declined = Vec::new();
    for &(seed_base, len, max_step, salts) in shapes {
        for &(salt, kinds) in salts {
            let data = sorted_random(seed_base * 1000 + salt, len, max_step);
            let arr = compress_default(&data);
            if assert_probe_or_unsupported(&arr, &data, kinds) {
                resolved += 1;
            } else {
                declined.push(arr.encoding_id().to_string());
            }
        }
    }
    assert!(
        resolved > 0,
        "every cascade output declined; root encodings: {declined:?}"
    );
}

/// A nullable column, a signed dtype and a float dtype each decline.
#[test]
fn declines_unsupported_dtypes() {
    for (dtype, arr) in [
        (
            "nullable u32",
            PrimitiveArray::from_option_iter([Some(1u32), None, Some(3)]).into_array(),
        ),
        ("i32", PrimitiveArray::from_iter([1i32, 2, 3]).into_array()),
        ("f32", PrimitiveArray::from_iter([1.0f32, 2.0]).into_array()),
    ] {
        assert!(SortedProbe::resolve(&arr).is_none(), "{dtype}");
    }
}

#[test]
fn probes_per_chunk_for_references() {
    // One reference per 1,024-value chunk (the `fastlanes.for.v2` wire
    // form): searches probe the composed values, since a needle maps to a
    // different encoded value in every chunk.
    use vortex_fastlanes::{FoR, FoRArrayExt as _};
    let data: Vec<u32> = (0..4096u32).map(|i| 1_000_000_000 + i * 3).collect();
    let arr = FoR::encode_chunked(PrimitiveArray::from_iter(data.clone()), &mut ctx())
        .unwrap()
        .into_array();
    let view = arr.as_opt::<FoR>().unwrap();
    assert!(
        !view.references().is_global(),
        "fixture must carry per-chunk references"
    );
    assert_probe_with_budget(&arr, &data, &[NodeKind::FoR], GENERIC_ORACLE_NEEDLES);
}

#[test]
fn probes_fastlanes_run_length() {
    // Runs of 1 to 2,000 values, so runs cross 1,024-value chunk boundaries
    // and a chunk may hold a single run; slices start mid-chunk, which the
    // array keeps as an offset into its first chunk, and past the first, so
    // value offsets count from a base above zero.
    use vortex_array::arrays::slice::SliceKernel as _;
    use vortex_fastlanes::{RLE, RLEData};
    let mut rng = Lcg(7);
    let mut data: Vec<u32> = Vec::with_capacity(10_000);
    let mut value = 0u32;
    while data.len() < 10_000 {
        let run = [1, 3, 40, 2_000][rng.next() as usize % 4];
        data.extend(std::iter::repeat_n(value, run));
        value += 1 + (rng.next() % 5) as u32;
    }
    data.truncate(10_000);
    let arr = RLEData::encode(
        PrimitiveArray::from_iter(data.clone()).as_view(),
        &mut ctx(),
    )
    .unwrap()
    .into_array();
    assert_eq!(arr.encoding_id().as_str(), "fastlanes.rle");
    assert_probe(&arr, &data, &[NodeKind::Rle]);
    for range in [
        5..1000usize,
        1030..2050,
        1023..1025,
        3..9_999,
        4_096..10_000,
        777..777,
    ] {
        // `ArrayRef::slice` wraps; RLE's slice kernel, run when that wrapper
        // executes, pushes the window into the array.
        let wrapped = arr.slice(range.clone()).unwrap();
        assert_probe(&wrapped, &data[range.clone()], &[]);
        let pushed = RLE::slice(arr.as_opt::<RLE>().unwrap(), range.clone(), &mut ctx())
            .unwrap()
            .unwrap();
        assert_eq!(pushed.encoding_id().as_str(), "fastlanes.rle");
        assert_probe(&pushed, &data[range], &[NodeKind::Rle]);
    }
}

#[test]
fn declines_blocked_bit_widths() {
    // A bit width per 1,024-value block: each block's words sit at its own
    // stride.
    use vortex_fastlanes::{BitPacked, BitPackedArrayExt as _, BitPackedData};
    let data: Vec<u32> = (0..2048u32)
        .map(|i| if i < 1024 { i / 256 } else { 1000 + i })
        .collect();
    let canonical = PrimitiveArray::from_iter(data).into_array();
    let arr = BitPackedData::encode_blocked(&canonical, &[2, 12], &mut ctx())
        .unwrap()
        .into_array();
    let view = arr.as_opt::<BitPacked>().unwrap();
    assert!(
        !view.bit_widths().is_global(),
        "fixture must carry per-block widths"
    );
    assert!(SortedProbe::resolve(&arr).is_none());
}

#[test]
fn probes_dict_encoding() {
    let data: Vec<u32> = (0..10_000u32).map(|i| (i / 500) * 10).collect();
    let arr = compress_with(&[&integer::IntDictScheme], &data);
    assert_eq!(
        arr.encoding_id().as_str(),
        "vortex.dict",
        "fixture must produce a dict array"
    );
    assert_probe(&arr, &data, &[NodeKind::Dict]);
}

#[test]
fn probes_dict_permuted_values() {
    // Sorted logical sequence through an unsorted dictionary — the shape a
    // non-order-preserving dict encoder produces on a sorted column.
    let values: Vec<u32> = vec![50, 10, 70, 20, 40];
    let codes: Vec<u16> = vec![1, 1, 1, 3, 3, 4, 4, 4, 0, 2];
    let data: Vec<u32> = codes.iter().map(|&c| values[c as usize]).collect();
    let arr = vortex_array::arrays::DictArray::try_new(
        PrimitiveArray::from_iter(codes).into_array(),
        PrimitiveArray::from_iter(values).into_array(),
    )
    .unwrap()
    .into_array();
    assert_probe(&arr, &data, &[NodeKind::Dict, NodeKind::Primitive]);
}

/// A dictionary holding a value under two codes, as a dictionary array may:
/// `count_eq` and `eq_offsets` of that value read the values (one code's
/// scan would miss the other's rows), and of every other value scan its one
/// code, all answering as the values do.
#[test]
fn bulk_reads_of_a_dictionary_with_a_repeated_value() {
    let values: Vec<u32> = vec![10, 20, 20, 30];
    let codes: Vec<u16> = (0..5000usize)
        .map(|i| [0, 1, 2, 1, 3, 2, 2][i % 7])
        .collect();
    let data: Vec<u32> = codes.iter().map(|&c| values[usize::from(c)]).collect();
    let arr = vortex_array::arrays::DictArray::try_new(
        PrimitiveArray::from_iter(codes).into_array(),
        PrimitiveArray::from_iter(values).into_array(),
    )
    .unwrap()
    .into_array();
    let probe = SortedProbe::resolve(&arr).expect("a dictionary resolves");
    assert!(probe.node_kinds().contains(&NodeKind::Dict));
    common::assert_bulk_reads(&probe, &data);
}

#[test]
fn probes_through_shared_wrapper() {
    // The writer wraps a values child shared between chunks in a `Shared`
    // lazy wrapper; it is transparent, so the tree above it must still
    // resolve rather than declining wholesale.
    let values: Vec<u32> = vec![10, 20, 30, 40, 50];
    let codes: Vec<u16> = vec![0, 0, 1, 2, 2, 2, 3, 4];
    let data: Vec<u32> = codes.iter().map(|&c| values[c as usize]).collect();
    let shared =
        vortex_layout::arrays::shared::Shared::new(PrimitiveArray::from_iter(values).into_array())
            .into_array();
    assert_eq!(shared.encoding_id().as_str(), "vortex.shared");
    let arr = vortex_array::arrays::DictArray::try_new(
        PrimitiveArray::from_iter(codes).into_array(),
        shared,
    )
    .unwrap()
    .into_array();
    assert_probe(&arr, &data, &[NodeKind::Dict, NodeKind::Primitive]);
}

#[test]
fn bounds_on_empty_array() {
    let arr = PrimitiveArray::from_iter(std::iter::empty::<u32>()).into_array();
    let probe = SortedProbe::resolve(&arr).unwrap();
    assert!(probe.is_empty());
    assert_eq!(probe.bounds(0), (0, 0));
    assert_eq!(probe.bounds(u64::MAX), (0, 0));
}

#[test]
fn bounds_all_equal() {
    let data = vec![42u32; 9000];
    let arr = compress_default(&data);
    assert!(
        assert_probe_or_unsupported(&arr, &data, &[]),
        "an all-equal column must resolve; root encoding {}",
        arr.encoding_id()
    );
}

#[test]
fn bounds_domain_extremes() {
    let data = vec![0u32, 0, 5, u32::MAX, u32::MAX];
    let arr = PrimitiveArray::from_iter(data.iter().copied()).into_array();
    assert_probe(&arr, &data, &[NodeKind::Primitive]);
}

#[test]
fn probes_slice_of_piecewise_sorted() {
    // Sawtooth: each 1000-row run ascends, the column as a whole does not —
    // the shape a prefix probe slices when it searches a second key inside a
    // lead run. Only the window is sorted; the probe must never consult the
    // child's out-of-window order.
    let run_len = 1000usize;
    let mut data: Vec<u32> = Vec::new();
    for run in 0..24u32 {
        data.extend((0..run_len as u32).map(|i| i / 3 + (run % 5) * 40));
    }
    // A run-end column reads the window as its own runs, searching only
    // those; the others keep a Slice node, which reads through the window.
    let encodings = [
        (run_end_bitpacked(&data, 0), NodeKind::RunEnd),
        (compress_with(&[&BITPACKING], &data), NodeKind::Slice),
        (
            compress_with(&[&integer::IntDictScheme], &data),
            NodeKind::Slice,
        ),
    ];
    for (arr, window_kind) in &encodings {
        for wstart in [0usize, 1000, 5000, 23_000] {
            let window = wstart..wstart + run_len;
            let wdata = &data[window.clone()];
            let wrapper = SliceArray::new(arr.clone(), window.clone()).into_array();
            assert_probe(&wrapper, wdata, &[*window_kind]);
            if *window_kind == NodeKind::RunEnd {
                assert_windows_folded(&wrapper);
            }
            let pushed = arr.slice(window.clone()).unwrap();
            assert_probe(&pushed, wdata, &[]);

            // The windowed search over the WHOLE (unsorted) column must agree
            // with slicing the window out first — window-only reads.
            let probe = SortedProbe::resolve(arr).unwrap();
            for needle in needles_for(wdata) {
                let (lo, hi) = probe.bounds_in(window.clone(), needle);
                let (clo, chi) = canonical_index_bounds(wdata, needle);
                assert_eq!(
                    (lo - wstart, hi - wstart),
                    (clo, chi),
                    "bounds_in vs canonical, window {wstart}, needle {needle}"
                );
            }
        }
    }
}

#[test]
fn bounds_in_edge_windows() {
    let (data, arr) = bitpacked_4k();
    let probe = SortedProbe::resolve(&arr).unwrap();
    // Empty window, single-row window, and the full array.
    assert_eq!(probe.bounds_in(100..100, 5), (100, 100));
    assert_eq!(probe.bounds_in(70..71, 10), (70, 71));
    assert_eq!(probe.bounds_in(70..71, 11), (71, 71));
    assert_eq!(
        probe.bounds_in(0..data.len(), 100),
        probe.bounds(100),
        "full-window bounds_in must equal bounds"
    );
}

/// Dictionaries of 4, 2,000 and 10,000 values over bit-packed, run-end and
/// plain codes: reads, counts and finds over windows shorter and longer than
/// the dictionary answer as a plain scan.
#[test]
fn dictionary_counts_and_finds() {
    for distinct in [4u16, 2_000, 10_000] {
        let values: Vec<u32> = (0..u32::from(distinct)).map(|v| 1_000 + 7 * v).collect();
        let spread: Vec<u16> = (0..20_000u32)
            .map(|i| ((i * 7_919) % u32::from(distinct)) as u16)
            .collect();
        let runs: Vec<u16> = (0..20_000u32)
            .map(|i| ((i / 50) % u32::from(distinct)) as u16)
            .collect();
        let shapes = [
            (
                compress_with(&[&BITPACKING], &spread),
                &spread,
                NodeKind::BitPacked,
            ),
            (
                compress_with(&[&integer::RunEndScheme], &runs),
                &runs,
                NodeKind::RunEnd,
            ),
            (
                PrimitiveArray::from_iter(spread.clone()).into_array(),
                &spread,
                NodeKind::Primitive,
            ),
        ];
        for (codes, plain, kind) in shapes {
            let data: Vec<u32> = plain.iter().map(|&c| values[usize::from(c)]).collect();
            let arr = vortex_array::arrays::DictArray::try_new(
                codes,
                PrimitiveArray::from_iter(values.clone()).into_array(),
            )
            .unwrap()
            .into_array();
            let probe = SortedProbe::resolve(&arr).expect("a dictionary resolves");
            let kinds = probe.node_kinds();
            assert_eq!(
                kinds[..2],
                [NodeKind::Dict, kind],
                "{distinct} values: {kinds:?}"
            );
            common::assert_bulk_reads(&probe, &data);
        }
    }
}
