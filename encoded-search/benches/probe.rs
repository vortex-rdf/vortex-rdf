//! Probe mechanism benchmarks: resolve cost, bounds vs Vortex's own sorted
//! search (typed and by `Scalar`) and the canonical floor, windowed bounds,
//! and point access.
//!
//! Deliberately outside the CodSpeed surface: CI uploads only core's
//! `benchmark` target, so these groups exist for local A/B runs. The
//! user-visible effect of encoded probing is measured end-to-end by core's
//! `benchmark` and `match_lazy` targets.

#[path = "../tests/common/mod.rs"]
mod common;

use std::sync::LazyLock;

use divan::Bencher;
use divan::counter::ItemsCount;
use vortex_array::arrays::{BoolArray, DictArray, PrimitiveArray};
use vortex_array::scalar::Scalar;
use vortex_array::search_sorted::{
    SearchSorted, SearchSortedArray, SearchSortedPrimitiveArray, SearchSortedSide,
};
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_btrblocks::schemes::integer;
use vortex_btrblocks::{BtrBlocksCompressor, BtrBlocksCompressorBuilder, Scheme, SchemeExt as _};
use vortex_expr::{ArrayExprExt as _, BoundExpression, eq, lit, root};
use vortex_rdf_encoded_search::{NodeKind, SortedProbe};

const N: usize = 2_097_152;
const REPEATS: usize = 11;
/// Run length of the dictionary fixture: few enough distinct values for the
/// dictionary scheme to accept the column.
const DICT_RUN: usize = 1024;
const SHAPES: [&str; 3] = ["runend_2m", "for_bitpacked_2m", "dict_2m"];

struct Fixture {
    name: &'static str,
    data: Vec<u32>,
    encoded: ArrayRef,
}

static FIXTURES: LazyLock<Vec<Fixture>> = LazyLock::new(|| {
    let session = common::session();
    let mut ctx = session.create_execution_ctx();
    let default = BtrBlocksCompressorBuilder::from_session(&session).build();
    let dict = BtrBlocksCompressorBuilder::empty()
        .with_new_scheme(&integer::IntDictScheme as &'static dyn Scheme)
        .build();
    let shapes: Vec<(&'static str, Vec<u32>, &BtrBlocksCompressor, NodeKind)> = vec![
        (
            "runend_2m",
            (0..N).map(|i| (i / REPEATS) as u32).collect(),
            &default,
            NodeKind::RunEnd,
        ),
        (
            "for_bitpacked_2m",
            (0..N).map(|i| 1_000_000_000 + (i / 3) as u32).collect(),
            &default,
            NodeKind::FoR,
        ),
        (
            "dict_2m",
            (0..N).map(|i| (i / DICT_RUN) as u32).collect(),
            &dict,
            NodeKind::Dict,
        ),
    ];
    shapes
        .into_iter()
        .map(|(name, data, compressor, kind)| {
            let canonical = PrimitiveArray::from_iter(data.iter().copied()).into_array();
            let encoded = compressor.compress(&canonical, &mut ctx).unwrap();
            let probe = SortedProbe::resolve(&encoded)
                .unwrap_or_else(|| panic!("{name}: resolve declined ({})", encoded.encoding_id()));
            assert!(
                probe.node_kinds().contains(&kind),
                "{name}: expected a {kind:?} node, got {:?}",
                probe.node_kinds()
            );
            Fixture {
                name,
                data,
                encoded,
            }
        })
        .collect()
});

fn fixture(shape: &str) -> &'static Fixture {
    FIXTURES.iter().find(|f| f.name == shape).unwrap()
}

/// Probe values drawn from the fixture's own domain, strided across it.
fn needles(data: &[u32]) -> Vec<u32> {
    (0..1000usize)
        .map(|i| data[(i * 2099) % data.len()])
        .collect()
}

fn main() {
    divan::main();
}

#[divan::bench(args = SHAPES)]
fn resolve(bencher: Bencher, shape: &str) {
    let fixture = fixture(shape);
    bencher.bench(|| SortedProbe::resolve(divan::black_box(&fixture.encoded)).is_some());
}

#[divan::bench(args = SHAPES)]
fn bounds_encoded(bencher: Bencher, shape: &str) {
    let fixture = fixture(shape);
    let probe = SortedProbe::resolve(&fixture.encoded).unwrap();
    let probes = needles(&fixture.data);
    bencher.counter(ItemsCount::new(probes.len())).bench(|| {
        probes
            .iter()
            .map(|&c| probe.bounds(u64::from(c)).1)
            .sum::<usize>()
    });
}

/// Vortex's typed sorted search over each fixture: one bisection of point
/// reads, each read as a `Scalar` through one repeated probe the searcher
/// keeps (a run-end array decodes its ends on its first read), its
/// comparisons typed.
#[divan::bench(args = SHAPES)]
fn bounds_vortex_typed(bencher: Bencher, shape: &str) {
    let fixture = fixture(shape);
    let probes: Vec<u32> = needles(&fixture.data).into_iter().take(20).collect();
    let session = common::session();
    bencher.counter(ItemsCount::new(probes.len())).bench(|| {
        let mut ctx = session.create_execution_ctx();
        let sorted = SearchSortedPrimitiveArray::<u32>::new(&fixture.encoded, &mut ctx);
        probes
            .iter()
            .map(|c| {
                let lo = sorted
                    .search_sorted(c, SearchSortedSide::Left)
                    .unwrap()
                    .to_index();
                let hi = sorted
                    .search_sorted(c, SearchSortedSide::Right)
                    .unwrap()
                    .to_index();
                hi - lo
            })
            .sum::<usize>()
    });
}

/// Vortex's sorted search by `Scalar` over each fixture: the same bisection,
/// its comparisons between scalars.
#[divan::bench(args = SHAPES)]
fn bounds_vortex_scalar(bencher: Bencher, shape: &str) {
    let fixture = fixture(shape);
    let probes: Vec<u32> = needles(&fixture.data).into_iter().take(20).collect();
    let session = common::session();
    bencher.counter(ItemsCount::new(probes.len())).bench(|| {
        let mut ctx = session.create_execution_ctx();
        let sorted = SearchSortedArray::new(&fixture.encoded, &mut ctx);
        probes
            .iter()
            .map(|&c| {
                let scalar = Scalar::from(c);
                let lo = sorted
                    .search_sorted(&scalar, SearchSortedSide::Left)
                    .unwrap()
                    .to_index();
                let hi = sorted
                    .search_sorted(&scalar, SearchSortedSide::Right)
                    .unwrap()
                    .to_index();
                hi - lo
            })
            .sum::<usize>()
    });
}

#[divan::bench(args = SHAPES)]
fn bounds_canonical_partition_point(bencher: Bencher, shape: &str) {
    let fixture = fixture(shape);
    let probes = needles(&fixture.data);
    bencher.counter(ItemsCount::new(probes.len())).bench(|| {
        probes
            .iter()
            .map(|&c| {
                let lo = fixture.data.partition_point(|&v| v < c);
                let hi = fixture.data.partition_point(|&v| v <= c);
                hi - lo
            })
            .sum::<usize>()
    });
}

/// Windowed bounds: 1000 windows of `1000 * REPEATS` rows strided across the
/// column, each probed for the value at its midpoint.
#[divan::bench(args = SHAPES)]
fn bounds_in(bencher: Bencher, shape: &str) {
    let fixture = fixture(shape);
    let probe = SortedProbe::resolve(&fixture.encoded).unwrap();
    let window_len = 1000 * REPEATS;
    let windows: Vec<(std::ops::Range<usize>, u64)> = (0..1000usize)
        .map(|i| {
            let start = (i * 2099 * REPEATS) % (N - window_len);
            let needle = u64::from(fixture.data[start + window_len / 2]);
            (start..start + window_len, needle)
        })
        .collect();
    bencher.counter(ItemsCount::new(windows.len())).bench(|| {
        windows
            .iter()
            .map(|(window, needle)| probe.bounds_in(window.clone(), *needle).1)
            .sum::<usize>()
    });
}

#[divan::bench(args = SHAPES)]
fn value_at(bencher: Bencher, shape: &str) {
    let fixture = fixture(shape);
    let probe = SortedProbe::resolve(&fixture.encoded).unwrap();
    let indices: Vec<usize> = (0..1000usize).map(|i| (i * 2099) % N).collect();
    bencher
        .counter(ItemsCount::new(indices.len()))
        .bench(|| indices.iter().map(|&i| probe.value_at(i)).sum::<u64>());
}

/// Values per window the equality counts take: a zone of a store's zone maps.
const COUNT_WINDOW: usize = 8_192;

/// The count benches' fixtures: dictionaries shaped like a store's graph
/// column (a layout dictionary of a few values, its codes compressed: run
/// ends for graphs in stretches, bit-packed for graphs row by row), one of
/// 256 values, and the probe benches' run-end and 2,048-value dictionary.
const COUNT_SHAPES: [&str; 5] = [
    "graphs_stretch_2m",
    "graphs_alternating_2m",
    "dict256_alternating_2m",
    "runend_2m",
    "dict_2m",
];

/// A dictionary fixture: its name, its number of values, and the code of
/// row `i`.
type DictShape = (&'static str, usize, fn(usize) -> usize);

static DICT_FIXTURES: LazyLock<Vec<Fixture>> = LazyLock::new(|| {
    let session = common::session();
    let mut ctx = session.create_execution_ctx();
    let codes_compressor = BtrBlocksCompressorBuilder::from_session(&session)
        .exclude_schemes([integer::IntDictScheme.id()])
        .build();
    let shapes: [DictShape; 3] = [
        ("graphs_stretch_2m", 4, |i| (i / 1000) % 4),
        ("graphs_alternating_2m", 4, |i| i % 4),
        ("dict256_alternating_2m", 256, |i| i % 256),
    ];
    shapes
        .into_iter()
        .map(|(name, distinct, code)| {
            let codes: Vec<u8> = (0..N).map(|i| code(i) as u8).collect();
            let values: Vec<u32> = (0..distinct as u32).map(|v| 1_000 + 7 * v).collect();
            let data: Vec<u32> = codes.iter().map(|&c| values[c as usize]).collect();
            let codes = codes_compressor
                .compress(&PrimitiveArray::from_iter(codes).into_array(), &mut ctx)
                .unwrap();
            let encoded = DictArray::try_new(codes, PrimitiveArray::from_iter(values).into_array())
                .unwrap()
                .into_array();
            let probe = SortedProbe::resolve(&encoded)
                .unwrap_or_else(|| panic!("{name}: resolve declined ({})", encoded.encoding_id()));
            assert_eq!(probe.node_kinds()[0], NodeKind::Dict, "{name}");
            Fixture {
                name,
                data,
                encoded,
            }
        })
        .collect()
});

fn count_fixture(shape: &str) -> &'static Fixture {
    DICT_FIXTURES
        .iter()
        .chain(FIXTURES.iter())
        .find(|f| f.name == shape)
        .unwrap()
}

/// Equality counts through the probe (`SortedProbe::count_eq`): 20 needles,
/// each counted in every `COUNT_WINDOW`-value window of the fixture.
#[divan::bench(args = COUNT_SHAPES)]
fn count_eq_probe(bencher: Bencher, shape: &str) {
    let fixture = count_fixture(shape);
    let probe = SortedProbe::resolve(&fixture.encoded).unwrap();
    let needles: Vec<u32> = needles(&fixture.data).into_iter().take(20).collect();
    let windows = fixture.data.len() / COUNT_WINDOW;
    bencher
        .counter(ItemsCount::new(needles.len() * windows))
        .bench(|| {
            let mut total = 0;
            for &needle in &needles {
                for w in 0..windows {
                    total += probe.count_eq(w * COUNT_WINDOW, COUNT_WINDOW, u64::from(needle));
                }
            }
            total
        });
}

/// The same needles' matches as bits, each needle's in every window by one
/// search (`SortedProbe::eq_search`).
#[divan::bench(args = COUNT_SHAPES)]
fn eq_search_probe(bencher: Bencher, shape: &str) {
    let fixture = count_fixture(shape);
    let probe = SortedProbe::resolve(&fixture.encoded).unwrap();
    let needles: Vec<u32> = needles(&fixture.data).into_iter().take(20).collect();
    let windows = fixture.data.len() / COUNT_WINDOW;
    bencher
        .counter(ItemsCount::new(needles.len() * windows))
        .bench(|| {
            let mut bits = [0; COUNT_WINDOW / 64];
            for &needle in &needles {
                let mut search = probe.eq_search(u64::from(needle));
                for w in 0..windows {
                    search.set_bits(w * COUNT_WINDOW, COUNT_WINDOW, &mut bits);
                }
            }
            bits
        });
}

/// The same counts through Vortex's own kernels: each window sliced, compared
/// to the needle (`eq(root(), lit(needle))`) and its true values counted.
#[divan::bench(args = COUNT_SHAPES)]
fn count_eq_vortex(bencher: Bencher, shape: &str) {
    let fixture = count_fixture(shape);
    let session = common::session();
    let needles: Vec<BoundExpression> = needles(&fixture.data)
        .into_iter()
        .take(20)
        .map(|c| eq(root(), lit(c)).bind(fixture.encoded.dtype()).unwrap())
        .collect();
    let windows = fixture.data.len() / COUNT_WINDOW;
    bencher
        .counter(ItemsCount::new(needles.len() * windows))
        .bench(|| {
            let mut ctx = session.create_execution_ctx();
            let mut total = 0;
            for needle in &needles {
                for w in 0..windows {
                    let window = fixture
                        .encoded
                        .slice(w * COUNT_WINDOW..(w + 1) * COUNT_WINDOW)
                        .unwrap();
                    total += window
                        .apply_bound(needle)
                        .unwrap()
                        .execute::<BoolArray>(&mut ctx)
                        .unwrap()
                        .into_bit_buffer()
                        .true_count();
                }
            }
            total
        });
}

/// The widths of the bulk reads timed per stored word.
const READ_WIDTHS: [usize; 13] = [2, 4, 8, 16, 32, 64, 96, 128, 160, 192, 256, 512, 1024];

/// Bit-packed columns of `N` values, one per stored word width, each packed
/// at a code-like width: 7 bits in `u8` words, 13 in `u16`, 20 in `u32` and
/// `u64` (the in-memory build's encoding of a code column).
static PACKED: LazyLock<Vec<(&'static str, ArrayRef)>> = LazyLock::new(|| {
    fn packed<T>(bits: u8) -> ArrayRef
    where
        T: vortex_array::dtype::NativePType + TryFrom<u64>,
        <T as TryFrom<u64>>::Error: std::fmt::Debug,
    {
        let mask = (1u64 << bits) - 1;
        let values =
            (0..N as u64).map(|i| T::try_from(i.wrapping_mul(2_654_435_761) & mask).unwrap());
        let canonical = PrimitiveArray::from_iter(values);
        let mut ctx = common::session().create_execution_ctx();
        vortex_fastlanes::bitpack_compress::bitpack_encode(&canonical, bits, None, &mut ctx)
            .unwrap()
            .into_array()
    }
    vec![
        ("u8", packed::<u8>(7)),
        ("u16", packed::<u16>(13)),
        ("u32", packed::<u32>(20)),
        ("u64", packed::<u64>(20)),
    ]
});

/// `read_into` of `width` values of the bit-packed column of `word`s, from
/// 1,000 strided starts: counted per value read.
fn read_into(bencher: Bencher, word: &str, width: usize) {
    let (_, packed) = PACKED.iter().find(|(name, _)| *name == word).unwrap();
    let probe = SortedProbe::resolve(packed).unwrap();
    assert!(probe.node_kinds().contains(&NodeKind::BitPacked));
    let starts: Vec<usize> = (0..1000).map(|i| (i * 2099) % (N - width)).collect();
    let mut out = vec![0u64; width];
    bencher
        .counter(ItemsCount::new(starts.len() * width))
        .bench_local(|| {
            for &start in &starts {
                probe.read_into(start, &mut out);
                divan::black_box(&out);
            }
        });
}

#[divan::bench(args = READ_WIDTHS)]
fn read_into_u8(bencher: Bencher, width: usize) {
    read_into(bencher, "u8", width);
}

#[divan::bench(args = READ_WIDTHS)]
fn read_into_u16(bencher: Bencher, width: usize) {
    read_into(bencher, "u16", width);
}

#[divan::bench(args = READ_WIDTHS)]
fn read_into_u32(bencher: Bencher, width: usize) {
    read_into(bencher, "u32", width);
}

#[divan::bench(args = READ_WIDTHS)]
fn read_into_u64(bencher: Bencher, width: usize) {
    read_into(bencher, "u64", width);
}

/// Rows one dictionary read takes: a batch of a file-backed served read.
const DICT_READ_ROWS: usize = 8_192;

/// Values in the dictionary read benches' dictionary: as many as a Vortex
/// dictionary holds.
const DICT_READ_VALUES: usize = 65_535;

/// The dictionary read benches' fixtures, named for the codes each
/// 8,192-row read meets: ascending over 3, 847 and 7,596 values (the median,
/// 90th-percentile and widest ranges BSBM Business Intelligence's reads span
/// in a sorted index's object column), in no order within 4,096 values, and
/// in no order over the whole dictionary.
const DICT_READ_SHAPES: [&str; 5] = [
    "ascending_3",
    "ascending_847",
    "ascending_7596",
    "scattered_4096",
    "scattered_65535",
];

/// A pseudo-random `u64` of `x` (splitmix64's finalizer).
fn mix(x: u64) -> u64 {
    let mut x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// One dictionary column of `N` rows per [`DICT_READ_SHAPES`] entry
/// ([`dict_read_column`]).
static DICT_READ_FIXTURES: LazyLock<Vec<(&'static str, ArrayRef)>> = LazyLock::new(|| {
    DICT_READ_SHAPES
        .into_iter()
        .map(|name| (name, dict_read_column(name, false)))
        .collect()
});

/// The dictionary column of `N` rows of the [`DICT_READ_SHAPES`] entry
/// `name`, over 65,535 ascending values bit-packed at the width all but the
/// largest three need (those three patched), as a sorted index's object
/// column stores them. Each 8,192-row read from a multiple of 8,192 starts at
/// its own code and spans its shape's range of values. `shared` puts the
/// values behind a `vortex.shared` wrapper, as a store read off a file into
/// memory holds a values child its chunks share.
fn dict_read_column(name: &str, shared: bool) -> ArrayRef {
    let mut values: Vec<u32> = (0..DICT_READ_VALUES as u32)
        .map(|k| 1_000 + 3 * k)
        .collect();
    for (k, value) in values[DICT_READ_VALUES - 3..].iter_mut().enumerate() {
        *value = (1 << 30) + k as u32;
    }
    let width = u8::try_from(u32::BITS - values[DICT_READ_VALUES - 4].leading_zeros()).unwrap();
    let mut ctx = common::session().create_execution_ctx();
    let mut packed = vortex_fastlanes::bitpack_compress::bitpack_encode(
        &PrimitiveArray::from_iter(values),
        width,
        None,
        &mut ctx,
    )
    .unwrap()
    .into_array();
    if shared {
        packed = vortex_layout::arrays::shared::Shared::new(packed).into_array();
    }
    let (order, span) = name.split_once('_').unwrap();
    let span: usize = span.parse().unwrap();
    let codes: Vec<u16> = (0..N)
        .map(|row| {
            let (read, at) = (row / DICT_READ_ROWS, row % DICT_READ_ROWS);
            let first = read * 7_919 % (DICT_READ_VALUES - span + 1);
            let offset = if order == "ascending" {
                at * span / DICT_READ_ROWS
            } else {
                (mix(row as u64) % span as u64) as usize
            };
            u16::try_from(first + offset).unwrap()
        })
        .collect();
    let codes = common::compress_with(&[&common::BITPACKING], &codes);
    DictArray::try_new(codes, packed).unwrap().into_array()
}

/// `read_into` of 8,192 rows of a dictionary column whose values are
/// compressed, from every multiple of 8,192: counted per row read.
#[divan::bench(args = DICT_READ_SHAPES)]
fn dict_read_into(bencher: Bencher, shape: &str) {
    let (_, array) = DICT_READ_FIXTURES
        .iter()
        .find(|(name, _)| *name == shape)
        .unwrap();
    let probe = SortedProbe::resolve(array).unwrap();
    let kinds = probe.node_kinds();
    assert!(
        kinds[0] == NodeKind::Dict && kinds.contains(&NodeKind::Patches),
        "{shape}: {kinds:?}"
    );
    let mut out = vec![0u64; DICT_READ_ROWS];
    bencher.counter(ItemsCount::new(N)).bench_local(|| {
        for start in (0..N).step_by(DICT_READ_ROWS) {
            probe.read_into(start, &mut out);
            divan::black_box(&out);
        }
    });
}

/// The widths of the reads timed against Vortex's own decode: a point-sized
/// read up to a stream's 8,192-row batch, and past it.
const DECODE_WIDTHS: [usize; 6] = [64, 256, 1024, 4096, 8192, 32768];

/// The fixtures whose reads are timed against Vortex's own decode, by name:
/// [`SHAPES`]' sorted run-end, frame-of-reference and small-dictionary
/// columns, and a 65,535-value dictionary read over 847 values a batch
/// ([`DICT_READ_FIXTURES`]), its values bare (every Vortex decode decodes
/// them all) and behind a `vortex.shared` wrapper (Vortex decodes them once,
/// into the wrapper's cache), as an in-memory store read off a file holds
/// them.
const DECODE_SHAPES: [&str; 5] = [
    "runend_2m",
    "for_bitpacked_2m",
    "dict_2m",
    "ascending_847",
    "ascending_847_shared",
];

/// The [`DECODE_SHAPES`] fixture `shape`.
fn decode_fixture(shape: &str) -> ArrayRef {
    if let Some(fixture) = FIXTURES.iter().find(|f| f.name == shape) {
        return fixture.encoded.clone();
    }
    match shape.strip_suffix("_shared") {
        Some(name) => dict_read_column(name, true),
        None => dict_read_column(shape, false),
    }
}

/// 64 starts strided over a column of `N` rows, each with `width` rows after
/// it, each a multiple of 8,192: a read of at most 8,192 rows of a
/// [`DICT_READ_FIXTURES`] column then meets its shape's codes.
fn decode_starts(width: usize) -> Vec<usize> {
    (0..64)
        .map(|i| (i * 3 * DICT_READ_ROWS) % (N - width) / DICT_READ_ROWS * DICT_READ_ROWS)
        .collect()
}

/// `width` ascending rows from `start`, every fourth: the rows a keep leaves
/// of a run.
fn decode_positions(start: usize, width: usize) -> Vec<usize> {
    (0..width).map(|k| start + 4 * k).collect()
}

/// `read_into` of `W` consecutive rows from 64 starts: counted per row read.
#[divan::bench(args = DECODE_SHAPES, consts = DECODE_WIDTHS)]
fn range_probe<const W: usize>(bencher: Bencher, shape: &str) {
    let array = decode_fixture(shape);
    let probe = SortedProbe::resolve(&array).unwrap();
    let starts = decode_starts(W);
    let mut out = vec![0u64; W];
    bencher
        .counter(ItemsCount::new(starts.len() * W))
        .bench_local(|| {
            for &start in &starts {
                probe.read_into(start, &mut out);
                divan::black_box(&out);
            }
        });
}

/// [`range_probe`]'s rows sliced off the column and decoded by Vortex.
#[divan::bench(args = DECODE_SHAPES, consts = DECODE_WIDTHS)]
fn range_vortex<const W: usize>(bencher: Bencher, shape: &str) {
    let array = decode_fixture(shape);
    let starts = decode_starts(W);
    let mut ctx = common::session().create_execution_ctx();
    bencher
        .counter(ItemsCount::new(starts.len() * W))
        .bench_local(|| {
            for &start in &starts {
                let rows = array
                    .slice(start..start + W)
                    .unwrap()
                    .execute::<PrimitiveArray>(&mut ctx)
                    .unwrap();
                divan::black_box(rows);
            }
        });
}

/// `read_at` of `W` rows, every fourth from each of 64 starts: counted per
/// row read.
#[divan::bench(args = DECODE_SHAPES, consts = DECODE_WIDTHS)]
fn positions_probe<const W: usize>(bencher: Bencher, shape: &str) {
    let array = decode_fixture(shape);
    let probe = SortedProbe::resolve(&array).unwrap();
    let reads: Vec<Vec<usize>> = decode_starts(4 * W)
        .into_iter()
        .map(|start| decode_positions(start, W))
        .collect();
    let mut out = vec![0u64; W];
    bencher
        .counter(ItemsCount::new(reads.len() * W))
        .bench_local(|| {
            for positions in &reads {
                probe.read_at(positions, &mut out);
                divan::black_box(&out);
            }
        });
}

/// [`positions_probe`]'s rows taken from the column and decoded by Vortex.
#[divan::bench(args = DECODE_SHAPES, consts = DECODE_WIDTHS)]
fn positions_vortex<const W: usize>(bencher: Bencher, shape: &str) {
    let array = decode_fixture(shape);
    let reads: Vec<ArrayRef> = decode_starts(4 * W)
        .into_iter()
        .map(|start| {
            PrimitiveArray::from_iter(decode_positions(start, W).into_iter().map(|p| p as u64))
                .into_array()
        })
        .collect();
    let mut ctx = common::session().create_execution_ctx();
    bencher
        .counter(ItemsCount::new(reads.len() * W))
        .bench_local(|| {
            for indices in &reads {
                let rows = array
                    .take(indices.clone())
                    .unwrap()
                    .execute::<PrimitiveArray>(&mut ctx)
                    .unwrap();
                divan::black_box(rows);
            }
        });
}
