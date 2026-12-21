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
/// sixteen rows of its span.
#[test]
fn dense_pieces_are_decoded() {
    assert!(!decodes_piece(16, 16));
    assert!(decodes_piece(17, 17));
    assert!(decodes_piece(17, 272));
    assert!(!decodes_piece(17, 273));
    assert!(decodes_piece(4_096, KEEP_PIECE_ROWS));
    assert!(!decodes_piece(4_095, KEEP_PIECE_ROWS));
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
