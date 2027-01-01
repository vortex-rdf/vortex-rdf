//! Shared fixtures for the integration tests and the local bench.
#![allow(dead_code)]

use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::NativePType;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::{ArrayRef, IntoArray as _, VortexSessionExecute as _};
use vortex_btrblocks::schemes::integer;
use vortex_btrblocks::{BtrBlocksCompressorBuilder, CompressionSessionExt as _, Scheme, SchemeExt};
use vortex_io::session::RuntimeSession;
use vortex_layout::session::LayoutSession;
use vortex_layout::{LayoutRef, LayoutStrategy};
use vortex_session::VortexSession;

/// A session with every default encoding registered and, as vortex-rdf's
/// store session does, the frozen Vortex core edition 2026.08.3 enabled for
/// writing, plus a test edition adding FastLanes delta: the one wire form
/// outside core the probe reads, which the forced delta fixtures compress
/// to. The file writer refuses components outside an enabled edition, and a
/// compressor built `from_session` only produces the wire forms they allow,
/// so frame-of-reference keeps the single reference and bit-packing the single
/// width the probe reads in place (per-chunk references, `fastlanes.for.v2`,
/// and per-block widths, `fastlanes.bitpacked.v2`, are in no core edition).
pub fn session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<ArraySession>()
        .with::<LayoutSession>()
        .with::<ScalarFnSession>()
        .with::<RuntimeSession>();
    vortex_file::register_default_encodings(&session);
    enable_test_editions(&session);
    session
}

/// [`session`] with a tokio runtime, for the file writer.
pub fn writer_session() -> VortexSession {
    use vortex_io::session::RuntimeSessionExt as _;

    session().with_tokio()
}

fn enable_test_editions(session: &VortexSession) {
    use vortex_edition::declarations::core::CORE_2026_08_3;
    use vortex_edition::{
        EDITION_DECLARATIONS, EDITION_FAMILIES, Edition, EditionDeclaration, EditionFamily,
        EditionId, EditionMember, EditionSessionExt as _,
    };

    static TEST_FAMILY: EditionFamily = EditionFamily {
        name: "test",
        origin: "vortex-rdf-encoded-search",
        doc: "Wire forms the probe reads beyond Vortex's core edition.",
    };
    const TEST_EDITION: EditionId = EditionId::new("test", 2026, 7, 0);
    static TEST_DECLARATION: EditionDeclaration = EditionDeclaration {
        edition: Edition {
            id: TEST_EDITION,
            immutable: false,
            min_library_version: None,
        },
        added: &[EditionMember::array(&"fastlanes.delta")],
    };

    // Must equal `CORE_EDITION` in vortex-rdf-core's `session.rs`, the edition
    // the store writes with: the probes are tested against the wire forms it
    // admits. Moving that pin means moving this one by hand.
    for family in EDITION_FAMILIES.iter().copied().chain([&TEST_FAMILY]) {
        session.editions().declare_family(family).unwrap();
    }
    for declaration in EDITION_DECLARATIONS.iter().copied() {
        session.register_edition(declaration).unwrap();
    }
    session.register_edition(&TEST_DECLARATION).unwrap();
    session.enable_edition(CORE_2026_08_3).unwrap();
    session.enable_edition(TEST_EDITION).unwrap();
}

/// The frame-of-reference scheme; the session's edition refines it to a
/// single reference.
pub static FOR: integer::FoRScheme = integer::FoRScheme::v1();

/// The bit-packing scheme with one bit width per array (`fastlanes.bitpacked`).
pub static BITPACKING: integer::BitPackingScheme = integer::BitPackingScheme::v1();

/// `data` compressed through exactly `schemes`, with the wire forms the
/// session's edition allows.
pub fn compress_with<T: NativePType>(schemes: &[&'static dyn Scheme], data: &[T]) -> ArrayRef {
    compress_array_with(
        schemes,
        PrimitiveArray::from_iter(data.iter().copied()).into_array(),
    )
}

/// [`compress_with`] over a canonical array of any unsigned width.
pub fn compress_array_with(schemes: &[&'static dyn Scheme], canonical: ArrayRef) -> ArrayRef {
    let session = session();
    let stock: Vec<_> = session
        .compression()
        .schemes()
        .iter()
        .map(|s| s.id())
        .collect();
    let mut builder = BtrBlocksCompressorBuilder::from_session(&session).exclude_schemes(stock);
    for scheme in schemes {
        builder = builder.with_new_scheme(*scheme);
    }
    builder
        .build()
        .compress(&canonical, &mut session.create_execution_ctx())
        .unwrap()
}

/// `data` compressed by the session's default cascade.
pub fn compress_default<T: NativePType>(data: &[T]) -> ArrayRef {
    let session = session();
    let canonical = PrimitiveArray::from_iter(data.iter().copied()).into_array();
    BtrBlocksCompressorBuilder::from_session(&session)
        .build()
        .compress(&canonical, &mut session.create_execution_ctx())
        .unwrap()
}

/// The `partition_point` floor: the half-open run of `needle` in sorted
/// `data`.
pub fn canonical_bounds<T: Copy + Into<u64>>(data: &[T], needle: u64) -> Range<u64> {
    let lo = data.partition_point(|&v| v.into() < needle) as u64;
    let hi = data.partition_point(|&v| v.into() <= needle) as u64;
    lo..hi.max(lo)
}

/// [`canonical_bounds`] as the `(lo, hi)` index pair a `SortedProbe`
/// answers.
pub fn canonical_index_bounds<T: Copy + Into<u64>>(data: &[T], needle: u64) -> (usize, usize) {
    let range = canonical_bounds(data, needle);
    (range.start as usize, range.end as usize)
}

/// A struct chunk over the given arrays, all of one length.
pub fn struct_of(columns: Vec<(&str, ArrayRef)>) -> ArrayRef {
    use vortex_array::arrays::StructArray;
    use vortex_array::validity::Validity;

    let len = columns[0].1.len();
    let (names, arrays): (Vec<&str>, Vec<ArrayRef>) = columns.into_iter().unzip();
    StructArray::try_new(names.into(), arrays, len, Validity::NonNullable)
        .unwrap()
        .into_array()
}

/// A struct chunk over non-nullable `u32` columns.
pub fn struct_chunk(columns: &[(&str, &[u32])]) -> ArrayRef {
    use vortex_array::arrays::PrimitiveArray;

    struct_of(
        columns
            .iter()
            .map(|(name, data)| {
                (
                    *name,
                    PrimitiveArray::from_iter(data.iter().copied()).into_array(),
                )
            })
            .collect(),
    )
}

/// Writes `chunks` as one file (through `strategy` when given) and returns
/// the opened file.
pub async fn write_file(
    session: &VortexSession,
    chunks: Vec<ArrayRef>,
    strategy: Option<Arc<dyn LayoutStrategy>>,
) -> vortex_file::VortexFile {
    use vortex_array::stream::ArrayStreamAdapter;
    use vortex_file::{OpenOptionsSessionExt as _, WriteOptionsSessionExt as _};

    let dtype = chunks[0].dtype().clone();
    let mut options = session.write_options();
    if let Some(strategy) = strategy {
        options = options.with_strategy(strategy);
    }
    let mut bytes = Vec::new();
    options
        .write(
            &mut bytes,
            ArrayStreamAdapter::new(dtype, futures::stream::iter(chunks.into_iter().map(Ok))),
        )
        .await
        .unwrap();
    session.open_options().open_buffer(bytes).unwrap()
}

/// The `u32` values of a fetched or taken column array.
pub fn taken_u32(array: ArrayRef, session: &VortexSession) -> Vec<u32> {
    use vortex_array::VortexSessionExecute as _;
    use vortex_array::arrays::PrimitiveArray;

    array
        .execute::<PrimitiveArray>(&mut session.create_execution_ctx())
        .unwrap()
        .as_slice::<u32>()
        .to_vec()
}

/// A field's data node beneath its zoned wrappers, for shape assertions.
pub fn data_node(root: &LayoutRef, field: &str) -> LayoutRef {
    use vortex_layout::LayoutChildType;
    use vortex_layout::layouts::zoned::Zoned;

    let mut node = (0..root.nslots())
        .find_map(|i| {
            matches!(root.slot_type(i), Some(LayoutChildType::Field(ref name)) if name.as_ref() == field)
                .then(|| root.slot(i).ok().flatten())
                .flatten()
        })
        .expect("field present");
    while node.is::<Zoned>() {
        node = node.slot(0).unwrap().unwrap();
    }
    node
}

/// A probe's bulk reads against `data`: the whole array, windows of widths
/// that end inside, at and past a 1024-value block, from a spread of starts,
/// and index lists of runs and gaps, of a stride of two, and of repeats. Each
/// read into a buffer is appended too ([`SortedProbe::extend_into`],
/// [`SortedProbe::extend_runs`]), after a value the buffer held.
///
/// [`SortedProbe::extend_into`]: vortex_rdf_encoded_search::SortedProbe::extend_into
/// [`SortedProbe::extend_runs`]: vortex_rdf_encoded_search::SortedProbe::extend_runs
pub fn assert_bulk_reads<T: Copy + Into<u64>>(
    probe: &vortex_rdf_encoded_search::SortedProbe,
    data: &[T],
) {
    let at = |i: usize| -> u64 { data[i].into() };
    let mut whole = vec![0; data.len()];
    probe.read_into(0, &mut whole);
    assert_eq!(
        whole,
        (0..data.len()).map(at).collect::<Vec<_>>(),
        "read_into the whole array"
    );
    assert_appended(&whole, "extend_into the whole array", |out| {
        probe.extend_into(0, data.len(), out);
    });
    // Widths on both sides of each bit-packed read's limits: six values read
    // one by one, the chunk-unpack crossover (16, 32, 96 and 128 values for
    // 1-, 2-, 4- and 8-byte words) and a whole chunk, from starts strided
    // across the array and from starts that straddle the first FastLanes
    // chunk boundary (row 1,024) with each side short. Each window is read,
    // and counted and searched for needles drawn from the data and one past
    // it.
    let widths = [
        1, 2, 3, 6, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 95, 96, 97, 127, 128, 129, 159, 160,
        161, 255, 256, 257, 1023, 1024, 1025, 3000,
    ];
    let needles: Vec<u64> = (0..data.len())
        .step_by((data.len() / 5).max(1))
        .map(at)
        .chain([u64::MAX])
        .collect();
    let mut kept: Vec<_> = (needles.iter())
        .map(|&needle| (needle, probe.eq_search(needle)))
        .collect();
    for width in widths {
        let Some(last) = data.len().checked_sub(width) else {
            continue;
        };
        let straddling = [
            1023,
            1024usize.saturating_sub(width.div_ceil(2)),
            1025usize.saturating_sub(width),
        ];
        let strided = (0..=last).step_by((last / 7).max(1));
        for start in strided.chain(straddling.into_iter().filter(|&s| s <= last)) {
            let mut out = vec![0; width];
            probe.read_into(start, &mut out);
            let want: Vec<u64> = (start..start + width).map(at).collect();
            assert_eq!(out, want, "read_into({start}..+{width})");
            assert_appended(&want, &format!("extend_into({start}..+{width})"), |out| {
                probe.extend_into(start, width, out);
            });
            for (needle, kept) in &mut kept {
                assert_eq_search(probe, kept, &at, start, width, *needle);
            }
            if want.is_sorted() {
                assert_window_bounds(probe, start, &want, &needles);
            }
        }
    }
    for (needle, kept) in &mut kept {
        assert_eq_search(probe, kept, &at, 0, data.len(), *needle);
    }
    let lists: [Vec<usize>; 3] = [
        (0..data.len()).filter(|i| i % 5 < 3).collect(),
        (0..data.len()).step_by(2).collect(),
        (0..data.len()).flat_map(|i| [i, i]).collect(),
    ];
    for indices in lists {
        let mut out = vec![0; indices.len()];
        probe.read_at(&indices, &mut out);
        let want: Vec<u64> = indices.iter().map(|&i| at(i)).collect();
        assert_eq!(
            out,
            want,
            "read_at {:?}..",
            &indices[..indices.len().min(6)]
        );
    }
    // Runs read together as planned (`RunReads`): each of
    // `WHOLE_RUN_MIN_ROWS` rows or more whole, each stretch of shorter ones
    // in one batched read, an empty one reading nothing; short and long runs
    // side by side, across the first FastLanes chunk boundary, up to the
    // array's end and past it empty.
    let len = data.len();
    let run = |start: usize, end: usize| start.min(len)..end.min(len);
    let run_lists: [Vec<std::ops::Range<usize>>; 4] = [
        vec![
            run(0, 3),
            run(5, 5),
            run(10, 80),
            run(81, 82),
            run(90, 95),
            run(1_000, 1_100),
            run(len.saturating_sub(2), len),
        ],
        (0..len).step_by(9).map(|i| run(i, i + 4)).collect(),
        (0..len).step_by(200).map(|i| run(i, i + 150)).collect(),
        vec![run(0, 0), run(len, len)],
    ];
    for runs in run_lists {
        let want: Vec<u64> = runs.iter().flat_map(Clone::clone).map(at).collect();
        let mut out = vec![0; want.len()];
        let planned = vortex_rdf_encoded_search::RunReads::new(runs.iter().cloned());
        probe.read_runs(&planned, &mut out);
        let shown = &runs[..runs.len().min(4)];
        assert_eq!(out, want, "read_runs {shown:?}..");
        assert_appended(&want, &format!("extend_runs {shown:?}.."), |out| {
            probe.extend_runs(&planned, out);
        });
    }
}

/// What `append` adds to a buffer that held one value: `want`, after that
/// value, untouched.
fn assert_appended(want: &[u64], read: &str, append: impl FnOnce(&mut Vec<u64>)) {
    let mut out = vec![u64::MAX - 1];
    append(&mut out);
    assert_eq!(out[0], u64::MAX - 1, "{read}: the value held before");
    assert_eq!(out[1..], want[..], "{read}");
}

/// `bounds_in` over the ascending `window` read from `start` against its own
/// `partition_point`s, for `needles` and for needles inside the window: its
/// first, middle and last values, and one either side of them.
fn assert_window_bounds(
    probe: &vortex_rdf_encoded_search::SortedProbe,
    start: usize,
    window: &[u64],
    needles: &[u64],
) {
    let (first, middle, last) = (
        window[0],
        window[window.len() / 2],
        window[window.len() - 1],
    );
    let inside = [
        first.saturating_sub(1),
        first,
        middle,
        middle.saturating_add(1),
        last,
    ];
    for &needle in needles.iter().chain(&inside) {
        let (lo, hi) = canonical_index_bounds(window, needle);
        assert_eq!(
            probe.bounds_in(start..start + window.len(), needle),
            (start + lo, start + hi),
            "bounds_in({start}..+{}, {needle})",
            window.len()
        );
    }
}

/// `count_eq`, `eq_offsets` and an `eq_search`, one of its own and the one
/// `kept` from the windows before, over `start..start + width` against a
/// plain scan of `at`, the offsets appended after what the buffer already
/// holds and the bits set beside those already set.
fn assert_eq_search(
    probe: &vortex_rdf_encoded_search::SortedProbe,
    kept: &mut vortex_rdf_encoded_search::EqSearch<'_>,
    at: &impl Fn(usize) -> u64,
    start: usize,
    width: usize,
    needle: u64,
) {
    let want = (start..start + width).filter(|&i| at(i) == needle).count();
    assert_eq!(
        probe.count_eq(start, width, needle),
        want,
        "count_eq({start}..+{width}, {needle})"
    );
    let mut offsets = vec![usize::MAX];
    probe.eq_offsets(start, width, needle, &mut offsets);
    let want: Vec<usize> = std::iter::once(usize::MAX)
        .chain((0..width).filter(|&k| at(start + k) == needle))
        .collect();
    assert_eq!(offsets, want, "eq_offsets({start}..+{width}, {needle})");
    // A word more than the window fills, its last bit set.
    let mut before = vec![0; width.div_ceil(64) + 1];
    *before.last_mut().unwrap() = 1 << 63;
    let mut want = before.clone();
    for &k in &offsets[1..] {
        want[k / 64] |= 1 << (k % 64);
    }
    let finds = |search: &mut vortex_rdf_encoded_search::EqSearch<'_>, which: &str| {
        let mut bits = before.clone();
        search.set_bits(start, width, &mut bits);
        assert_eq!(bits, want, "{which} eq_search({start}..+{width}, {needle})");
    };
    finds(&mut probe.eq_search(needle), "new");
    finds(kept, "kept");
}
