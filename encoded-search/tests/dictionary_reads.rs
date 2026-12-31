//! Batched reads of dictionary-encoded columns whose values are compressed
//! themselves (bit-packed, the largest values carried as patches), as a
//! sorted index column's dictionary is: every shape of codes a read meets
//! (a narrow range in any order, ascending codes over a wider range, with
//! and without gaps, and out-of-order codes over a wide range) reads as the
//! plain column does, and a read whose codes ascend, bit-packed or stored as
//! runs, allocates nothing.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use common::{BITPACKING, assert_bulk_reads, compress_with, session};
use vortex_array::arrays::{DictArray, PrimitiveArray};
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_btrblocks::schemes::integer;
use vortex_rdf_encoded_search::{NodeKind, SortedProbe};

/// The system allocator, counting the allocations each thread makes, so a
/// test can count its own while others run beside it.
struct CountingAllocator;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

fn count_one() {
    // During a thread's teardown its counter may be gone: nothing to count.
    let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
}

// SAFETY: every call is forwarded to `System` unchanged; counting touches a
// const-initialized thread-local, which never allocates.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_one();
        // SAFETY: forwarded with the caller's guarantees.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_one();
        // SAFETY: forwarded with the caller's guarantees.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_one();
        // SAFETY: forwarded with the caller's guarantees.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarded with the caller's guarantees.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// How many allocations `f` makes on this thread.
fn allocations_during(f: impl FnOnce()) -> usize {
    let before = ALLOCATIONS.with(Cell::get);
    f();
    ALLOCATIONS.with(Cell::get) - before
}

const ROWS: usize = 20_000;

/// `distinct` ascending values, as a sorted column's dictionary holds them:
/// evenly spaced, with the last three far above the rest, so that bit-packed
/// at the width the others need they are patches.
fn sorted_values(distinct: usize) -> Vec<u32> {
    let mut values: Vec<u32> = (0..distinct as u32).map(|k| 1_000 + 3 * k).collect();
    let n = values.len();
    for (k, value) in values[n - 3..].iter_mut().enumerate() {
        *value = (1 << 30) + k as u32;
    }
    values
}

/// A dictionary column over `values`, bit-packed at the width their
/// regular part needs (the outliers patched), with `codes` as they are.
fn dictionary(values: &[u32], codes: ArrayRef) -> ArrayRef {
    let regular = values[values.len() - 4];
    let width = u8::try_from(u32::BITS - regular.leading_zeros()).expect("a bit width");
    let values = vortex_fastlanes::bitpack_compress::bitpack_encode(
        &PrimitiveArray::from_iter(values.iter().copied()),
        width,
        None,
        &mut session().create_execution_ctx(),
    )
    .expect("bit-packs")
    .into_array();
    DictArray::try_new(codes, values)
        .expect("a dictionary")
        .into_array()
}

/// Codes ascending over `distinct` values across the rows: each code
/// repeats when there are fewer values than rows, and steps over values
/// when there are more.
fn ascending_codes(distinct: usize) -> Vec<u16> {
    (0..ROWS)
        .map(|row| u16::try_from(row * distinct / ROWS).expect("a code"))
        .collect()
}

/// Codes ascending over `distinct` values in `pieces` pieces of as many
/// rows, each piece over its own share of the values and below the piece
/// before it, as a read across runs of a sorted index meets them: the first
/// piece holds the highest codes (the patched values among them).
fn ascending_pieces_codes(distinct: usize, pieces: usize) -> Vec<u16> {
    let (rows, share) = (ROWS / pieces, distinct / pieces);
    (0..ROWS)
        .map(|row| {
            let (piece, at) = (row / rows, row % rows);
            let first = distinct - (piece + 1) * share;
            u16::try_from(first + at * share / rows).expect("a code")
        })
        .collect()
}

/// Codes in no order over `distinct` values.
fn scattered_codes(distinct: usize) -> Vec<u16> {
    (0..ROWS as u64)
        .map(|row| {
            let mut x = row.wrapping_add(0x9E37_79B9_7F4A_7C15);
            x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            u16::try_from((x ^ (x >> 31)) % distinct as u64).expect("a code")
        })
        .collect()
}

/// A dictionary column over `distinct` values, its codes bit-packed, and the
/// plain column it encodes.
fn probe_of(distinct: usize, codes: &[u16]) -> (ArrayRef, Vec<u32>) {
    let values = sorted_values(distinct);
    let plain = codes.iter().map(|&c| values[usize::from(c)]).collect();
    let codes = compress_with(&[&BITPACKING], codes);
    (dictionary(&values, codes), plain)
}

/// Reads, windows and index lists over every shape of codes: a dictionary
/// of 200 values read in any order (narrow windows span more than twice
/// their rows, wider ones fit one block); ascending codes over 3,000 values
/// (wider windows span more than a block) and over 65,535 values (codes
/// step over values, so wide windows span more than twice their rows);
/// codes ascending in four pieces over 65,535 values (windows across pieces
/// are walked a piece at a time, or have their range decoded); and codes in
/// no order over 3,000 values (wide windows span the whole dictionary) and
/// over 65,535 values (narrower windows group their codes by the chunk of
/// values they fall in, wider ones decode their range).
#[test]
fn reads_through_compressed_dictionary_values() {
    let shapes = [
        ("200 values in no order", 200, scattered_codes(200)),
        ("3,000 values ascending", 3_000, ascending_codes(3_000)),
        ("65,535 values ascending", 65_535, ascending_codes(65_535)),
        (
            "65,535 values ascending in four pieces",
            65_535,
            ascending_pieces_codes(65_535, 4),
        ),
        ("3,000 values in no order", 3_000, scattered_codes(3_000)),
        ("65,535 values in no order", 65_535, scattered_codes(65_535)),
    ];
    for (name, distinct, codes) in shapes {
        let (array, plain) = probe_of(distinct, &codes);
        let probe = SortedProbe::resolve(&array).expect("a dictionary resolves");
        let kinds = probe.node_kinds();
        assert_eq!(kinds[0], NodeKind::Dict, "{name}: {kinds:?}");
        assert!(
            kinds.contains(&NodeKind::Patches),
            "{name}: the values are bit-packed with patches: {kinds:?}"
        );
        assert_bulk_reads(&probe, &plain);
    }
}

/// A read whose codes ascend, as a sorted index column's do, allocates
/// nothing, whether it reads a range of rows or rows at ascending positions,
/// and however many values the dictionary holds against the rows read.
#[test]
fn ascending_dictionary_reads_allocate_nothing() {
    for distinct in [3_000, 65_535] {
        let (array, plain) = probe_of(distinct, &ascending_codes(distinct));
        let probe = SortedProbe::resolve(&array).expect("a dictionary resolves");
        for width in [16, 300, 4_096, 9_000] {
            let mut out = vec![0; width];
            let made = allocations_during(|| probe.read_into(5_000, &mut out));
            assert_eq!(made, 0, "{distinct} values, read_into of {width} rows");
            let want: Vec<u64> = plain[5_000..5_000 + width]
                .iter()
                .map(|&v| u64::from(v))
                .collect();
            assert_eq!(out, want, "{distinct} values, read_into of {width} rows");

            let positions: Vec<usize> = (0..width).map(|k| 2 * k + 1).collect();
            let mut out = vec![0; width];
            let made = allocations_during(|| probe.read_at(&positions, &mut out));
            assert_eq!(made, 0, "{distinct} values, read_at of {width} rows");
            let want: Vec<u64> = positions.iter().map(|&i| u64::from(plain[i])).collect();
            assert_eq!(out, want, "{distinct} values, read_at of {width} rows");
        }
    }
}

/// A window whose ascending codes are stored as runs allocates nothing either,
/// however many runs it reaches.
#[test]
fn windows_of_ascending_codes_stored_as_runs_allocate_nothing() {
    let (values, codes) = (sorted_values(3_000), ascending_codes(3_000));
    let runs = compress_with(&[&integer::RunEndScheme, &BITPACKING], &codes);
    let array = dictionary(&values, runs);
    let probe = SortedProbe::resolve(&array).expect("a dictionary resolves");
    let kinds = probe.node_kinds();
    assert_eq!(kinds[..2], [NodeKind::Dict, NodeKind::RunEnd], "{kinds:?}");
    for width in [16, 80, 300, 4_096, 9_000] {
        let mut out = vec![0; width];
        let made = allocations_during(|| probe.read_into(5_000, &mut out));
        assert_eq!(made, 0, "read_into of {width} rows");
        let want: Vec<u64> = codes[5_000..5_000 + width]
            .iter()
            .map(|&code| u64::from(values[usize::from(code)]))
            .collect();
        assert_eq!(out, want, "read_into of {width} rows");
    }
}
