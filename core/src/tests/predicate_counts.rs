//! A Dictionary-layout store's per-predicate counts travel with its file, in
//! its optional `stats:predicates` child: every open reads them back, an open
//! skips a child it cannot trust, and every write counts the rows it writes,
//! a narrowed view's and a store's opened without counts included.

use std::collections::HashSet;

use vortex_array::IntoArray;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::validity::Validity;

use super::*;
use crate::io::container::{self, StoreComponentDescriptor, StoreComponentRole};
use crate::store::{DistinctCountHint, RowCountHint};

/// 240 quads of 40 subjects, six each, alternating predicates `p0` and `p1`
/// three quads at a time and cycling 13 objects: each predicate holds 120
/// quads, all 40 subjects and all 13 objects, so each count tells apart
/// from the others.
fn repeating_quads() -> Vec<Quad> {
    (0..240)
        .map(|i| {
            Quad::new(
                subject_node(i / 6, 2),
                iri(&format!("p{}", (i / 3) % 2)),
                plain_literal(&format!("o{}", i % 13)),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// The rows, distinct subjects and distinct objects of the quads of `quads`
/// that hold `p`, counted term by term.
fn counted(quads: &[Quad], p: &NamedNode) -> (usize, usize, usize) {
    let holding: Vec<&Quad> = quads.iter().filter(|q| &q.predicate == p).collect();
    let distinct = |term: fn(&Quad) -> String| {
        holding
            .iter()
            .map(|q| term(q))
            .collect::<HashSet<_>>()
            .len()
    };
    (
        holding.len(),
        distinct(|q| q.subject.to_string()),
        distinct(|q| q.object.to_string()),
    )
}

/// `store`'s view of `p` reports the counts `want` holds (rows, subjects,
/// objects): exact when the view counts its rows exactly, else as bounds;
/// with no rows of `p`, no distinct count at all.
async fn assert_reports(
    store: &VortexRdfStore,
    p: &NamedNode,
    want: (usize, usize, usize),
    tag: &str,
) {
    let stats = matched_view(store, None, Some(p), None, None)
        .await
        .view_statistics();
    let (rows, subjects, objects) = want;
    if rows == 0 {
        assert_eq!(stats.distinct_counts, [None; 4], "{tag} {p}");
        return;
    }
    let (rows, s, o) = match stats.rows.exact {
        Some(_) => (
            RowCountHint::exact(rows),
            DistinctCountHint::exact(subjects),
            DistinctCountHint::exact(objects),
        ),
        None => (
            RowCountHint::at_most(rows),
            DistinctCountHint::at_most(subjects),
            DistinctCountHint::at_most(objects),
        ),
    };
    assert_eq!(
        (stats.rows, stats.distinct_counts),
        (rows, [Some(s), None, Some(o), None]),
        "{tag} {p}"
    );
}

/// `store`'s view of `p` reports no distinct count.
async fn assert_reports_none(store: &VortexRdfStore, p: &NamedNode, tag: &str) {
    let view = matched_view(store, None, Some(p), None, None).await;
    assert_eq!(
        view.view_statistics().distinct_counts,
        [None; 4],
        "{tag} {p}"
    );
}

/// A Dictionary-layout file of `quads` as every writer before the counts
/// wrote one: its rows, unstamped, and its dictionary, nothing else.
async fn file_without_counts(quads: &[Quad]) -> Vec<u8> {
    let parts = built_store(quads.to_vec(), LayoutStrategy::Dictionary, vec![])
        .await
        .to_serializable_parts()
        .await
        .unwrap();
    let dict = parts.dict.as_ref().unwrap().to_write().unwrap();
    unstamped_store_bytes(vec![parts.array], vec![dict]).await
}

/// A table of `u64` columns named `names`, one row per entry of `rows`.
fn u64_table(names: &[&str], rows: &[&[u64]]) -> vortex_array::ArrayRef {
    let column = |at: usize| {
        let values: Vec<u64> = rows.iter().map(|row| row[at]).collect();
        PrimitiveArray::new(vortex_buffer::Buffer::from(values), Validity::NonNullable).into_array()
    };
    StructArray::try_new(
        names.to_vec().into(),
        (0..names.len()).map(column).collect::<Vec<_>>(),
        rows.len(),
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

/// The write of a `stats:predicates` child holding `table`, at `version`,
/// required when `required`.
fn counts_child(
    table: vortex_array::ArrayRef,
    version: u32,
    required: bool,
) -> container::NativeComponentWrite {
    let descriptor = StoreComponentDescriptor {
        name: container::PREDICATE_COUNTS_NAME.into(),
        role: StoreComponentRole::Other,
        implementation: container::PREDICATE_COUNTS_IMPLEMENTATION.into(),
        version,
        required,
        sorted: true,
        bracketed_iris: false,
        dtype: table.dtype().clone(),
    };
    component_write(descriptor, vec![table], container::default_child_strategy())
}

/// The code `store`'s dictionary gives the IRI `<http://example.org/{name}>`.
async fn iri_code(store: &VortexRdfStore, name: &str) -> u64 {
    store
        .dict_reader()
        .unwrap()
        .encode(&format!("<http://example.org/{name}>"))
        .await
        .unwrap()
        .unwrap()
}

/// A file written without counts, as every file before them was, opens on
/// every path and reports no distinct count.
#[tokio::test]
async fn a_file_without_counts_reports_none() {
    let (_dir, path) = temp_store_file(&file_without_counts(&repeating_quads()).await);
    for (open, store) in reopened_stores(&path).await {
        assert_eq!(store.size().await.unwrap(), 240, "{open}");
        for p in [iri("p0"), iri("p1")] {
            assert_reports_none(&store, &p, &format!("{open}")).await;
        }
    }
}

/// Every open of a file with counts reports them, and writes them back with
/// its bytes: the mapped store copies its file, the others write their rows,
/// whatever index children sit beside them.
#[tokio::test]
async fn every_open_reads_its_counts_and_writes_them_back() {
    let quads = repeating_quads();
    for index in IndexConfig::ALL {
        let (_dir, path) =
            write_store_file(quads.clone(), LayoutStrategy::Dictionary, index.types()).await;
        for (open, store) in reopened_stores(&path).await {
            let written = VortexRdfStore::from_bytes(&store.to_bytes().await.unwrap())
                .await
                .unwrap();
            for p in [iri("p0"), iri("p1")] {
                let want = counted(&quads, &p);
                let tag = format!("{}/{open}", index.name());
                assert_reports(&store, &p, want, &tag).await;
                assert_reports(&written, &p, want, &format!("{tag}, written back")).await;
            }
        }
    }
}

/// An open skips a counts child it cannot trust and reports no distinct
/// count, as for a file without one: a child of another shape, of a newer
/// version, whose counts break a writer's invariants, or that counts other
/// rows than the file holds. A child at this version opens, required or
/// not. A newer child marked required is refused, as every required
/// component this version cannot interpret is.
#[tokio::test]
async fn an_open_skips_counts_it_cannot_trust() {
    let quads = repeating_quads();
    let store = built_store(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let parts = store.to_serializable_parts().await.unwrap();
    let (p0, p1) = (iri_code(&store, "p0").await, iri_code(&store, "p1").await);
    let columns = ["p", "rows", "subjects", "objects"];
    let table = |p0_counts: [u64; 3]| {
        let [rows, subjects, objects] = p0_counts;
        u64_table(
            &columns,
            &[&[p0, rows, subjects, objects], &[p1, 120, 40, 13]],
        )
    };
    let version = container::PREDICATE_COUNTS_VERSION;
    let file = |child: container::NativeComponentWrite| {
        let dict = parts.dict.as_ref().unwrap().to_write().unwrap();
        unstamped_store_bytes(vec![parts.array.clone()], vec![dict, child])
    };

    let trusted = [
        (
            "this version",
            counts_child(table([120, 40, 13]), version, false),
        ),
        (
            "required",
            counts_child(table([120, 40, 13]), version, true),
        ),
    ];
    for (case, child) in trusted {
        let (_dir, path) = temp_store_file(&file(child).await);
        for (open, store) in reopened_stores(&path).await {
            for p in [iri("p0"), iri("p1")] {
                let tag = format!("{case}, {open}");
                assert_reports(&store, &p, counted(&quads, &p), &tag).await;
            }
        }
    }

    let untrusted = [
        (
            "another shape",
            counts_child(
                u64_table(&columns[..3], &[&[p0, 120, 40], &[p1, 120, 40]]),
                version,
                false,
            ),
        ),
        (
            "a newer version",
            counts_child(table([120, 40, 13]), version + 1, false),
        ),
        (
            "subjects past their rows",
            counts_child(table([120, 121, 13]), version, false),
        ),
        (
            "other rows",
            counts_child(table([119, 40, 13]), version, false),
        ),
    ];
    for (case, child) in untrusted {
        let (_dir, path) = temp_store_file(&file(child).await);
        for (open, store) in reopened_stores(&path).await {
            assert_eq!(store.size().await.unwrap(), 240, "{case}, {open}");
            for p in [iri("p0"), iri("p1")] {
                assert_reports_none(&store, &p, &format!("{case}, {open}")).await;
            }
        }
    }

    let refused = file(counts_child(table([120, 40, 13]), version + 1, true)).await;
    let (_dir, path) = temp_store_file(&refused);
    for open in Open::FILE {
        let err = open.open(&path).await.err();
        assert!(
            err.as_ref().is_some_and(|err| err
                .to_string()
                .contains("required component this version cannot interpret")),
            "{open}: {err:?}"
        );
    }
}

/// The counts count codes, so only a Dictionary-layout file's roster reads
/// them: beside string columns, a counts child is left unread.
#[tokio::test]
async fn counts_beside_string_columns_are_left_unread() {
    let quads = repeating_quads();
    let raws: Vec<crate::store::RawQuad> =
        quads.iter().map(crate::store::RawQuad::from_quad).collect();
    let strings =
        crate::store::builders::build_struct_array(&raws, LayoutStrategy::Default, false).unwrap();
    let table = u64_table(&["p", "rows", "subjects", "objects"], &[&[1, 240, 40, 13]]);
    let child = || counts_child(table.clone(), container::PREDICATE_COUNTS_VERSION, false);

    let (_dir, path) = temp_store_file(&unstamped_store_bytes(vec![strings], vec![child()]).await);
    assert!(
        open_mapped(&path)
            .await
            .predicate_counts_reader()
            .unwrap()
            .is_none()
    );

    let (_codes_dir, codes_path) =
        write_store_file(quads, LayoutStrategy::Dictionary, vec![]).await;
    assert!(
        open_mapped(&codes_path)
            .await
            .predicate_counts_reader()
            .unwrap()
            .is_some(),
        "a Dictionary-layout file's counts are read"
    );
}

/// A narrowed view writes the counts of its own rows, which its file reads
/// back: a window, a predicate's view its index serves, an object's view,
/// and a store opened from a file without counts. A file written out of
/// subject order counts its predicates as a file in order does.
#[tokio::test]
async fn a_written_view_counts_its_own_rows() {
    let quads = repeating_quads();
    let store = built_store(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let copy = built_store(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let views = [
        ("a window", store.window(20, 70).await.unwrap()),
        (
            "a served predicate",
            matched_view(&copy, None, Some(&iri("p0")), None, None).await,
        ),
        (
            "an object",
            matched_view(&store, None, None, Some(&plain_literal("o3")), None).await,
        ),
        (
            "a store without counts",
            VortexRdfStore::from_bytes(&file_without_counts(&quads).await)
                .await
                .unwrap(),
        ),
    ];
    for (name, view) in views {
        let held = view.quads_vec().await.unwrap();
        let written = VortexRdfStore::from_bytes(&view.to_bytes().await.unwrap())
            .await
            .unwrap();
        for p in [iri("p0"), iri("p1")] {
            assert_reports(&written, &p, counted(&held, &p), name).await;
        }
    }

    let (_dir, path) = write_unsorted_store_file(&quads, 100).await;
    for (open, store) in reopened_stores(&path).await {
        for p in [iri("p0"), iri("p1")] {
            let tag = format!("out of subject order, {open}");
            assert_reports(&store, &p, counted(&quads, &p), &tag).await;
        }
    }
}

/// `n` quads in `(s, p, o, g)` order over few terms (a subject for each
/// hundred quads, a hundred objects, three predicates), so their codes, not
/// their dictionary, set a build's peak.
fn dense_raws(n: usize) -> Vec<crate::store::RawQuad> {
    let mut raws: Vec<_> = (0..n)
        .map(|i| {
            crate::store::RawQuad::from_quad(&Quad::new(
                iri(&format!("s{:06}", i / 100)),
                iri(&format!("p{}", i % 3)),
                iri(&format!("o{:03}", i % 100)),
                GraphName::DefaultGraph,
            ))
        })
        .collect();
    raws.sort();
    raws
}

#[test]
fn counting_raises_no_peak_of_an_in_memory_build() {
    use crate::store::builders::{build_components, build_parts_from_raws};
    use crate::store::indexes::IndexInput;
    use crate::store::layouts::dictionary::ingest::{InterningQuadBuilder, finish_interned};
    use crate::store::layouts::dictionary::{TermDictionary, build_code_chunk, encode_quads};
    use crate::tests::heap::peak_growth;

    let raws = dense_raws(60_000);
    // The predicate counts, a few dozen bytes, and the allocator's rounding.
    let slack = 64 * 1024;
    // The first build sets up what the process keeps (a pool's threads, a
    // table it fills once): build once before metering, so every metered
    // build starts from the same, settled process.
    build_parts_from_raws(&raws, LayoutStrategy::Dictionary, &[]).unwrap();

    // The sorted builder, against its stages without the count.
    let (_, built) =
        peak_growth(|| build_parts_from_raws(&raws, LayoutStrategy::Dictionary, &[]).unwrap());
    let (_, stages) = peak_growth(|| {
        let (dict, code_map) = TermDictionary::from_quads_with_map(&raws).unwrap();
        let codes = encode_quads(&raws, &code_map).unwrap();
        let array = build_code_chunk(&codes, 0..raws.len(), true).unwrap();
        let components = build_components(&[], IndexInput::Codes(&codes)).unwrap();
        (dict, array, components)
    });
    assert!(
        built <= stages + slack,
        "the sorted build peaked {built} bytes up, its stages {stages}"
    );

    // The interning builder, against its stages without the count.
    let interned = || {
        let mut interner = InterningQuadBuilder::new();
        for raw in &raws {
            interner.push(raw.clone());
        }
        interner
    };
    let interner = interned();
    let (_, built) = peak_growth(move || finish_interned(interner, &vec![]).unwrap());
    let interner = interned();
    let (_, stages) = peak_growth(move || {
        let (dict, codes) = interner.finish().unwrap();
        let array = build_code_chunk(&codes, 0..codes.s.len(), true).unwrap();
        let components = build_components(&[], IndexInput::Codes(&codes)).unwrap();
        (dict, array, components)
    });
    assert!(
        built <= stages + slack,
        "the interning build peaked {built} bytes up, its stages {stages}"
    );
}
