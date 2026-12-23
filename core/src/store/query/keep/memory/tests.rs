//! The in-memory keep's tests: its binary search of a sorted base and its
//! pass a piece at a time, each against a per-row pass and brute force.

use super::*;

use std::sync::Arc;

use vortex::encodings::runend::RunEnd;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{IntoArray, VortexSessionExecute as _};

use crate::store::array::{chunked_or_single, stamp_is_sorted};
use crate::store::resident::{CodeTable, with_compressed_int_children};

/// A piece is decoded past sixteen selected rows, at one or more per
/// sixteen rows of its span, or per eight of a run-end piece's.
#[test]
fn dense_pieces_are_decoded() {
    let other = KEEP_DECODE_ROWS_PER_ID;
    assert!(!decodes_piece(16, 16, other));
    assert!(decodes_piece(17, 17, other));
    assert!(decodes_piece(17, 272, other));
    assert!(!decodes_piece(17, 273, other));
    assert!(decodes_piece(4_096, KEEP_PIECE_ROWS, other));
    assert!(!decodes_piece(4_095, KEEP_PIECE_ROWS, other));
    let run_end = RUN_END_DECODE_ROWS_PER_ID;
    assert!(!decodes_piece(16, 16, run_end));
    assert!(decodes_piece(17, 136, run_end));
    assert!(!decodes_piece(17, 137, run_end));
    assert!(decodes_piece(8_192, KEEP_PIECE_ROWS, run_end));
    assert!(!decodes_piece(8_191, KEEP_PIECE_ROWS, run_end));
}

/// The code columns of a `rows`-row base: `s` ascending in runs of four,
/// `p` cycling through thirteen codes, `o` through a thousand and `g`
/// through eight in ten-row blocks.
fn base_codes(rows: u64) -> [Vec<TermCode>; 4] {
    [
        (0..rows).map(|i| i / 4).collect(),
        (0..rows).map(|i| (i * 7) % 13).collect(),
        (0..rows).map(|i| (i * 31 + i / 3) % 1_000).collect(),
        (0..rows).map(|i| (i / 10) % 8).collect(),
    ]
}

/// `codes` as an in-memory base of `chunk_rows`-row chunks (one array
/// when that is every row) in the encodings a build and an adoption
/// leave: `s`, `p` and `o` compressed by the build's pass (`s`, stamped
/// sorted, run-end; `p` and `o` bit-packed) behind its shared wrapper,
/// and `g` run-end encoded chunk by chunk and left bare, as an adopted
/// file's column is; its probes warmed.
fn encoded_base(
    codes: &[Vec<TermCode>; 4],
    chunk_rows: usize,
) -> (StructArray, ArrayRef, Arc<StructProbes>) {
    let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let mut children = Vec::with_capacity(codes.len());
    for (index, values) in codes.iter().enumerate() {
        let mut chunks = Vec::new();
        for part in values.chunks(chunk_rows) {
            let chunk = PrimitiveArray::from_iter(part.iter().copied()).into_array();
            chunks.push(if index == QuadColumn::G.index() {
                RunEnd::encode(chunk, &mut ctx).unwrap().into_array()
            } else {
                chunk
            });
        }
        let child = chunked_or_single(chunks, dtype.clone()).unwrap();
        if index == QuadColumn::S.index() {
            stamp_is_sorted(&child);
        }
        children.push(child);
    }
    let rows = StructArray::try_new(
        ["s", "p", "o", "g"].into(),
        children,
        codes[0].len(),
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let base = with_compressed_int_children(rows, CodeTable::Base)
        .unwrap()
        .0;
    let probes = StructProbes::new();
    probes.warm(&base);
    (into_struct_array(base.clone()).unwrap(), base, probes)
}

/// The base rows `selection` covers out of `base_len`, ascending.
fn rows_of(selection: &RowSelection, base_len: usize) -> Vec<u64> {
    selection.filter_rows(base_len, |_| true)
}

/// The per-row pass's answer: the selected rows whose code in `column`,
/// read through the column's probe, `keep` admits, ascending.
fn per_row_pass(
    base: &ArrayRef,
    probes: &StructProbes,
    selection: &RowSelection,
    column: QuadColumn,
    keep: &Keep,
) -> Vec<u64> {
    let probe = probes
        .by_name(base, column.name())
        .flatten()
        .expect("the column has a probe")
        .probe();
    let test = keep.test(selection.len(base.len()));
    selection.filter_rows(base.len(), |row| test.admits(probe.value_at(row)))
}

/// The selections the pass is checked over, each beside its name, out of
/// 6,000 rows in 2,000-row chunks: every row, a range across two chunk
/// boundaries, a range holding a chunk's last ten rows (a piece too few
/// rows to decode, read through the probe), a small range, and id lists
/// dense (seven rows in eight), sparse (one in 23), clustered (each
/// chunk's first 300 rows amid one in 29) and few (one in 40).
fn pass_selections() -> Vec<(&'static str, RowSelection)> {
    let ids = |admit: &dyn Fn(u64) -> bool| {
        RowSelection::Ids(Buffer::from_iter((0..6_000u64).filter(|&i| admit(i))))
    };
    vec![
        ("every row", RowSelection::All),
        ("a range", RowSelection::Range(1_500..4_700)),
        (
            "a range from a chunk's last rows",
            RowSelection::Range(1_990..2_600),
        ),
        ("a small range", RowSelection::Range(1_990..2_100)),
        ("dense ids", ids(&|i: u64| !i.is_multiple_of(8))),
        ("sparse ids", ids(&|i: u64| i.is_multiple_of(23))),
        (
            "clustered ids",
            ids(&|i: u64| i % 2_000 < 300 || i.is_multiple_of(29)),
        ),
        ("few ids", ids(&|i: u64| i.is_multiple_of(40))),
    ]
}

/// Over every row of a base sorted by subject (an `All` selection), a
/// keep on `s` is a binary search, a range as one run of the column and a
/// small set as a run per code, each equal to the per-row pass; a set
/// with more searches than the base has rows, and a keep on `p`, which
/// the base's subjects do not hold constant, decline to the pass.
#[test]
fn subject_keep_over_every_row_is_a_search() {
    let codes = base_codes(6_000);
    let (struct_arr, base, probes) = encoded_base(&codes, 2_000);
    let all = RowSelection::All;
    let search = |column: QuadColumn, keep: &Keep| {
        futures::executor::block_on(VortexRdfStore::keep_sorted_run(
            &struct_arr,
            &base,
            &probes,
            &all,
            column,
            keep,
            Declined::Pass,
        ))
        .expect("an in-memory search does not fail")
    };
    let last = codes[0][5_999];
    for keep in [
        Keep::range(0..last + 1),
        Keep::range(10..900),
        Keep::range(700..701),
        Keep::range(last + 1..last + 9),
        Keep::set([0, 3, 499, 500, 1_001, last]),
    ] {
        let narrowed =
            search(QuadColumn::S, &keep).unwrap_or_else(|| panic!("{keep:?} is searched"));
        assert_eq!(
            rows_of(&narrowed, 6_000),
            per_row_pass(&base, &probes, &all, QuadColumn::S, &keep),
            "{keep:?}"
        );
    }
    assert!(matches!(
        search(QuadColumn::S, &Keep::range(10..900)),
        Some(RowSelection::Range(_))
    ));
    // A thousand codes take thirteen steps each, past what a pass costs.
    let wide = Keep::set((0..1_000).map(|i| i * 3 / 2));
    assert!(search(QuadColumn::S, &wide).is_none());
    assert!(search(QuadColumn::P, &Keep::range(0..5)).is_none());
}

/// The pass over columns read through their probes (bit-packed and
/// run-end chunks behind the build's shared wrapper, bare run-end
/// chunks, and each as one unchunked array) equals the per-row pass for
/// every keep over every selection of [`pass_selections`], with pieces
/// shorter than the chunks too, so a chunk is decoded in several; and no
/// decode fills a shared wrapper's cache.
#[test]
fn piecewise_pass_equals_the_per_row_pass() {
    const ROWS: usize = 6_000;
    let codes = base_codes(ROWS as u64);
    let selections = pass_selections();
    for chunk_rows in [2_000, ROWS] {
        let (struct_arr, base, probes) = encoded_base(&codes, chunk_rows);
        for column in QuadColumn::ALL {
            let values = &codes[column.index()];
            let col = struct_arr.unmasked_field_by_name(column.name()).unwrap();
            let probe = probes
                .by_name(&base, column.name())
                .flatten()
                .unwrap()
                .probe();
            let top = values.iter().max().unwrap() + 1;
            for keep in [
                Keep::range(0..top),
                Keep::range(0..top / 2),
                Keep::range(top / 3..top / 3 + 1),
                Keep::set((0..top).step_by(2)),
                Keep::set([1, top / 2, top - 1]),
                Keep::range(top..top + 5),
            ] {
                let test = keep.test(ROWS);
                let brute = |selection: &RowSelection| -> Vec<u64> {
                    rows_of(selection, ROWS)
                        .into_iter()
                        .filter(|&row| keep.admits(values[row as usize]))
                        .collect()
                };
                assert_eq!(
                    per_row_pass(&base, &probes, &RowSelection::All, column, &keep),
                    brute(&RowSelection::All),
                    "{chunk_rows}-row chunks, {column:?} {keep:?}: the per-row pass"
                );
                for (name, selection) in &selections {
                    let tag = format!("{chunk_rows}-row chunks, {column:?} {keep:?}, {name}");
                    let want = brute(selection);
                    let narrowed = VortexRdfStore::keep_by_pass(
                        &struct_arr,
                        &base,
                        &probes,
                        selection,
                        column,
                        &keep.test(selection.len(ROWS)),
                    )
                    .unwrap();
                    assert_eq!(rows_of(&narrowed, ROWS), want, "{tag}");
                    for piece_rows in [500, 96] {
                        let narrowed =
                            keep_by_pieces(col, probe, selection, &test, ROWS, piece_rows).unwrap();
                        assert_eq!(
                            rows_of(&narrowed, ROWS),
                            want,
                            "{tag}, {piece_rows}-row pieces"
                        );
                    }
                }
            }
        }
        // VORTEX_RDF_ENCODED_SEARCH=0 decodes searched columns into the cache by design.
        for column in ["s", "p", "o"] {
            let col = struct_arr.unmasked_field_by_name(column).unwrap();
            assert!(
                !vortex_rdf_encoded_search::encoded_search_enabled()
                    || cached_code_primitive(col).is_none(),
                "{chunk_rows}-row chunks, {column}: the shared cache stays empty"
            );
        }
    }
}

/// The gate: every row and a range are decoded a piece at a time, one
/// piece a chunk or several, with no row read through the probe; a sparse
/// id list (one row in 23), a small range, dense as it is, and a small id
/// set read every selected row through the probe and
/// decode nothing; a list dense in each chunk's first 300 rows and sparse
/// elsewhere decodes the first piece of each chunk and probes the rest.
/// The column's shared cache stays empty.
#[test]
fn the_pass_decodes_dense_pieces_and_probes_sparse_ones() {
    if !vortex_rdf_encoded_search::encoded_search_enabled() {
        return; // VORTEX_RDF_ENCODED_SEARCH=0 decodes every leaf whole: no pieces to count
    }
    use crate::observe::{Event, Recorder};
    const ROWS: usize = 6_000;
    let codes = base_codes(ROWS as u64);
    let (struct_arr, base, probes) = encoded_base(&codes, 2_000);
    let col = struct_arr.unmasked_field_by_name("p").unwrap();
    let probe = probes.by_name(&base, "p").flatten().unwrap().probe();
    let keep = Keep::range(0..7);
    let test = keep.test(ROWS);
    let run = |selection: &RowSelection, piece_rows: usize| {
        let rec = Recorder::start();
        keep_by_pieces(col, probe, selection, &test, ROWS, piece_rows).unwrap();
        let probed: usize = rec.rows(|e| match e {
            Event::KeepRowsProbed(rows) => Some(*rows),
            _ => None,
        });
        (rec.count(&Event::KeepPieceDecoded), probed)
    };
    let ids = |admit: &dyn Fn(u64) -> bool| -> Vec<u64> {
        (0..ROWS as u64).filter(|&i| admit(i)).collect()
    };
    assert_eq!(
        run(&RowSelection::All, KEEP_PIECE_ROWS),
        (3, 0),
        "a chunk a piece"
    );
    assert_eq!(run(&RowSelection::All, 500), (12, 0), "four pieces a chunk");
    assert_eq!(
        run(&RowSelection::Range(1_500..4_700), KEEP_PIECE_ROWS),
        (3, 0),
        "the chunks a range touches"
    );
    let sparse = ids(&|i: u64| i.is_multiple_of(23));
    assert_eq!(
        run(
            &RowSelection::Ids(Buffer::from(sparse.clone())),
            KEEP_PIECE_ROWS
        ),
        (0, sparse.len()),
        "sparse ids"
    );
    assert_eq!(
        run(&RowSelection::Range(2_000..2_200), KEEP_PIECE_ROWS),
        (0, 200),
        "a small range"
    );
    let point = ids(&|i: u64| i.is_multiple_of(40));
    assert_eq!(
        run(
            &RowSelection::Ids(Buffer::from(point.clone())),
            KEEP_PIECE_ROWS
        ),
        (0, point.len()),
        "a small id set"
    );
    let clustered = ids(&|i: u64| i % 2_000 < 300 || i.is_multiple_of(29));
    let in_first_pieces = clustered.iter().filter(|&&i| i % 2_000 < 500).count();
    assert_eq!(
        run(&RowSelection::Ids(Buffer::from(clustered.clone())), 500),
        (3, clustered.len() - in_first_pieces),
        "clustered ids"
    );
    assert!(
        cached_code_primitive(col).is_none(),
        "the shared cache stays empty"
    );
}

/// `keep_by_pieces` over one row in `every` of `col`, read through `probe`,
/// keeping the codes below seven: the rows kept, the pieces decoded and the
/// rows probed.
fn kept_one_in(col: &ArrayRef, probe: &SortedProbe, every: usize) -> (Vec<u64>, usize, usize) {
    use crate::observe::{Event, Recorder};
    let rows = col.len();
    let ids: Vec<u64> = (0..rows as u64).step_by(every).collect();
    let rec = Recorder::start();
    let kept = keep_by_pieces(
        col,
        probe,
        &RowSelection::Ids(Buffer::from(ids)),
        &Keep::range(0..7).test(rows),
        rows,
        KEEP_PIECE_ROWS,
    )
    .unwrap();
    let probed = rec.rows(|e| match e {
        Event::KeepRowsProbed(rows) => Some(*rows),
        _ => None,
    });
    (
        rows_of(&kept, rows),
        rec.count(&Event::KeepPieceDecoded),
        probed,
    )
}

/// `whole`'s rows as a column of 2,000-row chunks, each a window of it
/// `depth` windows deep: at depth two, a window of a window of all of it.
fn windows_of(whole: &ArrayRef, depth: usize) -> ArrayRef {
    use vortex_array::arrays::SliceArray;
    let window = |array: ArrayRef, rows: std::ops::Range<usize>| {
        SliceArray::try_new(array, rows).unwrap().into_array()
    };
    let all = (1..depth).fold(whole.clone(), |array, _| window(array, 0..whole.len()));
    let chunks = (0..whole.len())
        .step_by(2_000)
        .map(|start| window(all.clone(), start..start + 2_000))
        .collect();
    chunked_or_single(
        chunks,
        DType::Primitive(PType::U64, Nullability::NonNullable),
    )
    .unwrap()
}

/// A run-end piece is decoded only where its selected rows number one or
/// more per eight rows of its span, a bit-packed one down to one per
/// sixteen: at one id in twelve, the subject column's run-end pieces have
/// their selected rows read through the probe and the predicate column's
/// bit-packed pieces are decoded; at one id in six, both are decoded. A
/// window of a run-end array, however deep, as a file's run-end column
/// loads, is probed as a run-end piece, and a window of a bit-packed array
/// is decoded as a bit-packed piece, each keeping the rows brute force does.
#[test]
fn run_end_pieces_are_probed_where_bit_packed_ones_are_decoded() {
    if !vortex_rdf_encoded_search::encoded_search_enabled() {
        return; // VORTEX_RDF_ENCODED_SEARCH=0 decodes every leaf whole: no pieces to count
    }
    use vortex::encodings::fastlanes::BitPacked;
    use vortex_array::arrays::Slice;
    use vortex_array::arrays::slice::SliceSlots;
    const ROWS: usize = 6_000;
    let codes = base_codes(ROWS as u64);
    let (struct_arr, base, probes) = encoded_base(&codes, 2_000);
    let column = |name: &str| struct_arr.unmasked_field_by_name(name).unwrap();
    assert!(
        code_chunks(column("s"))
            .iter()
            .all(|(_, chunk)| chunk.is::<RunEnd>()),
        "the subject column's chunks are run-end"
    );
    assert!(
        code_chunks(column("p"))
            .iter()
            .all(|(_, chunk)| chunk.is::<BitPacked>()),
        "the predicate column's chunks are bit-packed"
    );
    let counts = |name: &str, every: usize| {
        let probe = probes.by_name(&base, name).flatten().unwrap().probe();
        let (_, decoded, probed) = kept_one_in(column(name), probe, every);
        (decoded, probed)
    };
    assert_eq!(
        counts("s", 12),
        (0, 500),
        "run-end pieces, one id in twelve"
    );
    assert_eq!(
        counts("p", 12),
        (3, 0),
        "bit-packed pieces, one id in twelve"
    );
    assert_eq!(counts("s", 6), (3, 0), "run-end pieces, one id in six");
    assert_eq!(counts("p", 6), (3, 0), "bit-packed pieces, one id in six");

    let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
    let subjects = PrimitiveArray::from_iter(codes[QuadColumn::S.index()].iter().copied());
    let run_end = RunEnd::encode(subjects.into_array(), &mut ctx)
        .unwrap()
        .into_array();
    let (whole, _, _) = encoded_base(&codes, ROWS);
    let (_, bit_packed) = code_chunks(whole.unmasked_field_by_name("p").unwrap())
        .into_iter()
        .next()
        .unwrap();
    assert!(
        bit_packed.is::<BitPacked>() && bit_packed.len() == ROWS,
        "the predicate column is one bit-packed array"
    );
    let depth = |chunk: &ArrayRef| {
        std::iter::successors(Some(chunk), |&array| {
            array
                .as_opt::<Slice>()?
                .slots()
                .get(SliceSlots::CHILD)?
                .as_ref()
        })
        .count()
            - 1
    };
    let brute = |column: QuadColumn| -> Vec<u64> {
        (0..ROWS as u64)
            .step_by(12)
            .filter(|&row| codes[column.index()][row as usize] < 7)
            .collect()
    };
    for (name, whole, deep, column, counts) in [
        (
            "windows of a run-end array",
            &run_end,
            1,
            QuadColumn::S,
            (0, 500),
        ),
        (
            "windows of a window of one",
            &run_end,
            2,
            QuadColumn::S,
            (0, 500),
        ),
        (
            "windows of a bit-packed array",
            &bit_packed,
            1,
            QuadColumn::P,
            (3, 0),
        ),
    ] {
        let windowed = windows_of(whole, deep);
        assert!(
            code_chunks(&windowed)
                .iter()
                .all(|(_, chunk)| depth(chunk) == deep),
            "{name}: chunks {deep} windows deep"
        );
        let probe = SortedProbe::resolve(&windowed).unwrap();
        let (kept, decoded, probed) = kept_one_in(&windowed, &probe, 12);
        assert_eq!(
            kept,
            brute(column),
            "{name}, one id in twelve: the rows kept"
        );
        assert_eq!(
            (decoded, probed),
            counts,
            "{name}, one id in twelve: the pieces decoded and the rows probed"
        );
    }
}

/// A store loaded from its file, adopted from the file's bytes or read
/// whole from it, its subjects in runs of sixteen, holds its subject column
/// in run-end chunks or windows of them, so the keep pass gives its pieces
/// the run-end cut-off.
#[cfg(feature = "file-io")]
#[tokio::test]
async fn a_loaded_stores_subject_pieces_take_the_run_end_cut_off() {
    use crate::store::view::Backend;
    use crate::{Indexes, LayoutStrategy, RawQuad};
    let quads: Vec<_> = (0..131_072)
        .map(|i| {
            RawQuad::canonical(
                &format!("<http://e/s{:05}>", i / 16),
                &format!("<http://e/p{}>", i % 16),
                &format!("\"o{i}\""),
                "",
            )
        })
        .collect();
    let store = VortexRdfStore::from_quads(
        futures::stream::iter(quads),
        LayoutStrategy::Dictionary,
        Indexes::default(),
    )
    .await
    .unwrap();
    let bytes = store.to_bytes().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.vortex");
    std::fs::write(&path, &bytes).unwrap();
    for (how, loaded) in [
        (
            "adopted",
            VortexRdfStore::from_bytes_owned(bytes).await.unwrap(),
        ),
        (
            "read whole",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ] {
        let Backend::InMemory(memory) = &loaded.quads.backend else {
            panic!("{how}: the base is in memory");
        };
        let rows = into_struct_array(memory.base.clone()).unwrap();
        let chunks = code_chunks(rows.unmasked_field_by_name("s").unwrap());
        for (start, chunk) in &chunks {
            assert_eq!(
                decode_rows_per_id(chunk),
                RUN_END_DECODE_ROWS_PER_ID,
                "{how}, the chunk from row {start}:\n{}",
                chunk.display_tree_encodings_only()
            );
        }
    }
}
