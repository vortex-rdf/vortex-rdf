//! The vortex-rdf.store.v2 wire contract. The round-trips assert it from
//! different starting states (narrowed, unstamped, file-backed, dictionary):
//! `to_bytes` / `from_bytes` must carry the store's index components and its
//! sortedness provenance faithfully — never silently dropped, never
//! over-claimed. Every writer stamps its index children with the version the
//! open-time ceiling check reads, and a Dictionary-layout primary streams only
//! beside its dictionary; what an open refuses is in `open_errors.rs`.

use super::*;
use crate::io::container;
use crate::store::schema;

// ─── Wire round-trips ──────────────────────────────────────────────────

/// A narrowed view serializes its rows alone: the round-tripped store holds
/// exactly the matched quads and declares no indexes, whatever the source
/// carried.
#[tokio::test]
async fn test_narrowed_view_serializes_rows_only() {
    let quads = modular_quads(12, 3, 4);
    let store = built_store(
        quads.clone(),
        LayoutStrategy::Default,
        ALL_INDEX_TYPES.to_vec(),
    )
    .await;
    let p1 = iri("p1");
    let view = matched_view(&store, None, Some(&p1), None, None).await;
    assert_eq!(view.size().await.unwrap(), 4);

    let reread = VortexRdfStore::from_bytes(&view.to_bytes().await.unwrap())
        .await
        .unwrap();
    assert!(
        reread.indexes().is_empty(),
        "a narrowed view's serialization carries no index components"
    );
    assert_eq!(reread.size().await.unwrap(), 4);
    assert_eq!(
        view_strings(&reread).await,
        expected_strings(&quads, |i| i % 3 == 1)
    );
}

/// An unstamped store passes its rows through in their own order, so the
/// wire records `quads_sorted == false` and a reader neither stamps the base
/// nor loses the rows to a subject-bound match.
#[tokio::test]
async fn test_unstamped_store_to_bytes_records_unsorted() {
    let mut quads = modular_quads(12, 3, 4);
    quads.reverse();
    let store = unstamped_store(&quads);

    let bytes = store.to_bytes().await.unwrap();
    let (quads_sorted, _) = container::store_metadata_of_bytes(&bytes);
    assert!(
        !quads_sorted,
        "an unstamped store's serialization must not claim sorted order"
    );

    let reread = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    assert_eq!(reread.view_statistics().sort_order, None);
    assert_eq!(reread.size().await.unwrap(), 12);
    let s07 = subject_node(7, 2);
    assert_eq!(
        view_strings(&matched_view(&reread, Some(&s07), None, None, None).await).await,
        expected_strings(&quads, |i| quads[i].subject == s07)
    );
}

/// An untouched file-backed store's `to_bytes` is its file, index children
/// and all, so the byte round-trip keeps the index set.
#[tokio::test]
async fn test_file_backed_to_bytes_keeps_indexes() {
    let (_dir, path) = write_store_file(
        modular_quads(12, 3, 4),
        LayoutStrategy::Default,
        vec![IndexType::SecondaryByCopy],
    )
    .await;

    let store = VortexRdfStore::from_file(&path).await.unwrap();
    assert_eq!(store.indexes(), &[IndexType::SecondaryByCopy]);
    let bytes = store.to_bytes().await.unwrap();
    let reread = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    assert_eq!(
        reread.indexes(),
        &[IndexType::SecondaryByCopy],
        "file → bytes must carry the index children across"
    );
    // And they route with correct results after the round-trip.
    let p1 = iri("p1");
    assert_eq!(matched_size(&reread, None, Some(&p1), None, None).await, 4);
}

/// A sorted store's `quads_sorted` provenance survives the file → bytes
/// round-trip: an untouched store's bytes are the file's, and a filtered
/// view that keeps every row is written again, its rows re-stamped from the
/// root metadata, never from stats a multi-chunk scan lost.
#[tokio::test]
async fn test_file_backed_to_bytes_keeps_quads_sorted() {
    let quads: Vec<Quad> = (0..500)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:05}", i),
                "http://example.org/p",
                &format!("o{}", i),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Default, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let every_row = matched_view(&store, None, Some(&iri("p")), None, None).await;
    assert_eq!(every_row.size().await.unwrap(), 500);
    for view in [&store, &every_row] {
        let bytes = view.to_bytes().await.unwrap();
        let (quads_sorted, _) = container::store_metadata_of_bytes(&bytes);
        assert!(
            quads_sorted,
            "file-backed to_bytes must carry the sorted provenance across"
        );
    }
}

/// Serialization is deterministic: two `to_bytes` of the same store are
/// byte-identical.
#[tokio::test]
async fn test_to_bytes_is_byte_stable() {
    let quads: Vec<Quad> = (0..500)
        .map(|i| {
            make_quad(
                &format!("http://example.org/subject/{i:04}"),
                &format!("http://example.org/predicate/{}", i % 8),
                &format!("object value {i:04}"),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let arr =
        build_array::<SortedStreamBuilder>(quad_stream(quads), LayoutStrategy::Dictionary, vec![])
            .await
            .unwrap();
    let store = VortexRdfStore::from_built(arr).unwrap();

    let bytes_a = store.to_bytes().await.unwrap();
    let bytes_b = store.to_bytes().await.unwrap();
    assert_eq!(bytes_a, bytes_b);
}

/// Index children are sorted by definition: a reader searches and serves
/// them whatever their descriptor's `sorted` says, and a store writes
/// `sorted: true` on every index child it writes, so the term resolvers of
/// 0.14 and earlier, which honor the flag, keep routing through them. The file here
/// claims `sorted: false` on children that are sorted. An untouched mapped
/// store hands back its file's bytes as they are, descriptors included.
#[tokio::test]
async fn index_children_are_read_sorted_whatever_their_descriptor_says() {
    use crate::SortOrder;
    use crate::io::container::{StoreComponentDescriptor, StoreComponentRole};
    use vortex_array::IntoArray as _;

    for layout in [LayoutStrategy::Dictionary, LayoutStrategy::Default] {
        let built = build_array::<SortedInMemoryBuilder>(
            quad_stream(modular_quads(12, 3, 4)),
            layout,
            vec![IndexType::SecondaryByCopy, IndexType::SecondaryByReference],
        )
        .await
        .unwrap();
        let mut components = Vec::new();
        if let Some(dict) = &built.dict {
            components.push(dict.to_write().unwrap());
        }
        for component in &built.components {
            let rows = component.rows().unwrap().clone().into_array();
            let dtype = rows.dtype().clone();
            components.push(component_write(
                StoreComponentDescriptor {
                    name: component.identity.name.into(),
                    role: StoreComponentRole::Index,
                    implementation: component.identity.slug.into(),
                    version: 1,
                    required: false,
                    sorted: false,
                    bracketed_iris: false,
                    sections: None,
                    dtype: dtype.clone(),
                    rules: Default::default(),
                },
                vec![rows],
                container::child_strategy(&dtype, None),
            ));
        }
        let bytes = unstamped_store_bytes(vec![built.array.clone()], components).await;
        let (_dir, path) = temp_store_file(&bytes);
        let p1 = iri("p1");
        for (open, store) in [
            (
                "from_bytes",
                VortexRdfStore::from_bytes(&bytes).await.unwrap(),
            ),
            ("from_file", VortexRdfStore::from_file(&path).await.unwrap()),
            (
                "from_file_in_memory",
                VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
            ),
        ] {
            let view = matched_view(&store, None, Some(&p1), None, None).await;
            let stats = view.view_statistics();
            assert_eq!(
                stats.served_component,
                Some("index:posg"),
                "{layout:?} {open}"
            );
            assert_eq!(stats.sort_order, Some(SortOrder::Posg), "{layout:?} {open}");
            assert_eq!(view.size().await.unwrap(), 4, "{layout:?} {open}");
            if layout == LayoutStrategy::Dictionary && open == "from_file" {
                assert!(
                    store
                        .debug_reference_index_located_run(Some(&p1), None)
                        .await
                        .unwrap()
                        .is_some(),
                    "{layout:?} {open}: the reference child is located"
                );
            }
            let written = store.to_bytes().await.unwrap();
            if open == "from_file" {
                assert_eq!(written, bytes, "{layout:?} {open}: the file's bytes");
                continue;
            }
            let (_, descriptors) = container::store_metadata_of_bytes(&written);
            assert!(
                descriptors
                    .iter()
                    .filter(|c| c.role == StoreComponentRole::Index)
                    .all(|c| c.sorted),
                "{layout:?} {open}: every index child written sorted"
            );
        }
    }
}

/// The file writer records its build's sortedness provenance on the wire:
/// the out-of-core sort it runs emits rows in global order, so `quads_sorted`
/// must come back true even for a stream fed in reverse — the stamp a
/// materialized read restores the subject binary search from.
#[tokio::test]
async fn test_writer_records_sortedness() {
    // Reverse subject order, so only a genuinely sorting build may claim it.
    let mut quads = modular_quads(10, 3, 4);
    quads.reverse();
    let mut bytes: Vec<u8> = Vec::new();
    crate::io::quads_stream_to_vortex_writer(
        quad_stream(quads),
        &mut bytes,
        LayoutStrategy::Default,
        vec![],
    )
    .await
    .unwrap();
    let (quads_sorted, _) = container::store_metadata_of_bytes(&bytes);
    assert!(quads_sorted);
}

/// `from_bytes` adopts index children *without* canonicalizing them: a
/// deferred component materializes on its first genuine use (here, an
/// index-routed probe) — and only the family the probe touches, so an
/// object family never queried stays un-executed. Serialization is such a
/// use too, and its output must not depend on the deferral state.
#[tokio::test]
async fn test_from_bytes_defers_index_child_materialization() {
    let bytes = built_store(
        modular_quads(12, 3, 4),
        LayoutStrategy::Default,
        ALL_INDEX_TYPES.to_vec(),
    )
    .await
    .to_bytes()
    .await
    .unwrap();

    let reread = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    for name in ["index:posg", "index:ospg", "index:ref-o", "index:ref-p"] {
        assert_eq!(
            reread.debug_index_component_materialized(name),
            Some(false),
            "{name}: from_bytes must not materialize index children"
        );
    }

    // Serializing the deferred store materializes for the write without
    // changing the bytes: the wire form is deferral-independent.
    let deferred_bytes = reread.to_bytes().await.unwrap();

    let reread = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    let p1 = iri("p1");
    let matched = matched_view(&reread, None, Some(&p1), None, None).await;
    // p1 is on rows 1, 4, 7, 10 — the probe answered through the index.
    assert_eq!(matched.size().await.unwrap(), 4);
    assert_eq!(
        reread.debug_index_component_materialized("index:posg"),
        Some(true),
        "the probed family materializes on first use"
    );
    for name in ["index:ospg", "index:ref-o", "index:ref-p"] {
        assert_eq!(
            reread.debug_index_component_materialized(name),
            Some(false),
            "{name}: an unprobed component stays deferred"
        );
    }
    assert_eq!(
        reread.to_bytes().await.unwrap(),
        deferred_bytes,
        "serialization output must not depend on the deferral state"
    );
}

/// `from_parts` adopts a wire-encoded base into searchable resident form —
/// every sorted column binds an encoded search probe, with children outside
/// the probe's set decoded — while carrying the subject sortedness
/// provenance honestly in both directions: a sorted build's stamp survives
/// the re-encoding, rows written without one gain none.
#[tokio::test]
async fn test_from_parts_adopts_searchable_children() {
    let quads = modular_quads(12, 3, 4);

    // Sorted Dictionary build: code columns arrive wire-encoded after a
    // bytes round-trip, and the s column carries the sorted stamp.
    let bytes = built_store(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await
    .to_bytes()
    .await
    .unwrap();
    let adopted = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    let parts = adopted.to_serializable_parts().await.unwrap();
    let store = VortexRdfStore::from_parts(parts, Default::default()).unwrap();
    assert!(
        store.debug_base_probe_resolvable(),
        "from_parts must leave every sorted column probe-bindable"
    );
    assert_eq!(
        store.view_statistics().sort_order,
        Some(SortOrder::Spog),
        "the sorted build's subject stamp must survive the re-encoding"
    );
    for name in ["index:posg", "index:ospg"] {
        assert_eq!(
            store.debug_index_component_materialized(name),
            Some(true),
            "{name}: from_parts must adopt components in resident form"
        );
    }

    // The canonical base answers a fully-bound pattern: s01 p1 "object 1"
    // is row 1 exactly.
    let s = iri_subject("s01");
    let p = iri("p1");
    let o = plain_literal("object 1");
    assert_eq!(
        matched_size(&store, Some(&s), Some(&p), Some(&o), None).await,
        1
    );

    // A sorted column in an encoding no probe reads (pcodec):
    // adoption decodes it and keeps its stamp, so a bound subject is still
    // one searched row range, answering as the built store does.
    let decoded =
        VortexRdfStore::from_parts(pco_coded_build("s").await, Default::default()).unwrap();
    assert!(decoded.debug_base_probe_resolvable());
    assert_eq!(decoded.debug_base_child_int_canonical("s"), Some(true));
    assert_eq!(decoded.view_statistics().sort_order, Some(SortOrder::Spog));
    let reference = built_store(fixture_quads(), LayoutStrategy::Dictionary, vec![]).await;
    for i in [0, 17, 2_999] {
        let subject = subject_node(i, 4);
        let got = matched_view(&decoded, Some(&subject), None, None, None).await;
        assert!(got.debug_selection_range().is_some(), "s{i}: searched");
        let want = matched_view(&reference, Some(&subject), None, None, None).await;
        assert_eq!(view_strings(&got).await, view_strings(&want).await, "s{i}");
    }
    // An unsorted column in such an encoding is decoded too: `from_parts`
    // leaves no integer column without a probe or a primitive.
    let decoded =
        VortexRdfStore::from_parts(pco_coded_build("o").await, Default::default()).unwrap();
    assert_eq!(decoded.debug_base_child_int_canonical("o"), Some(true));
    assert_eq!(view_strings(&decoded).await, view_strings(&reference).await);

    // Rows with no sorted provenance (reversed, rotated): adoption must not
    // invent a stamp they never earned.
    let quads_unsorted = {
        let mut v: Vec<Quad> = quads.iter().rev().cloned().collect();
        v.rotate_left(3);
        v
    };
    let adopted = unstamped_store(&quads_unsorted);
    assert_eq!(
        VortexRdfStore::from_parts(
            adopted.to_serializable_parts().await.unwrap(),
            Default::default()
        )
        .unwrap()
        .view_statistics()
        .sort_order,
        None,
        "rows with no sorted provenance must stay unstamped through adoption"
    );
}

/// A lean `from_bytes` store — wire-encoded base, deferred components — must
/// answer every pattern class exactly like the canonical `from_built` store
/// it was serialized from, with its sorted columns bound by encoded search
/// probes rather than the generic per-scalar kernel.
#[tokio::test]
async fn test_from_bytes_and_from_parts_answer_every_pattern_like_from_built() {
    // Repeated subjects (4 quads each) over enough rows that the sorted
    // subject column keeps a compressed wire form worth probing; object
    // cardinality high enough that code columns bit-pack rather than
    // dict-encode, so index prefix probes exercise encoded sliced searches.
    let quads: Vec<Quad> = (0..20_000)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:05}", i / 4),
                &format!("http://example.org/p{}", i % 7),
                &format!("object {}", i % 4001),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let canonical = built_store(quads, LayoutStrategy::Dictionary, ALL_INDEX_TYPES.to_vec()).await;
    let bytes = canonical.to_bytes().await.unwrap();
    let lean = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    let resident = VortexRdfStore::from_parts(
        lean.to_serializable_parts().await.unwrap(),
        Default::default(),
    )
    .unwrap();

    assert!(canonical.debug_base_probe_resolvable());
    assert!(
        lean.debug_base_probe_resolvable(),
        "the lean base's sorted columns must bind encoded probes"
    );
    assert!(
        !lean.debug_base_int_children_canonical(),
        "fixture must exercise a wire-encoded base"
    );
    assert!(
        resident.debug_base_probe_resolvable(),
        "resident adoption must stay probe-bindable"
    );
    assert!(
        !resident.debug_base_int_children_canonical(),
        "resident adoption must retain probeable children compressed"
    );

    let s = iri_subject("s02500");
    let s_absent = iri_subject("zz");
    let p = iri("p4");
    let o = plain_literal("object 7");
    let g = GraphName::DefaultGraph;

    let patterns: [Pattern<'_>; 10] = [
        ("S", Some(&s), None, None, None),
        ("S absent", Some(&s_absent), None, None, None),
        ("P", None, Some(&p), None, None),
        ("O", None, None, Some(&o), None),
        ("G", None, None, None, Some(&g)),
        ("SP", Some(&s), Some(&p), None, None),
        ("PO", None, Some(&p), Some(&o), None),
        ("SPO", Some(&s), Some(&p), Some(&o), None),
        ("SPOG", Some(&s), Some(&p), Some(&o), Some(&g)),
        ("full", None, None, None, None),
    ];
    assert_patterns_agree(
        &canonical,
        &[("lean", &lean), ("resident", &resident)],
        &patterns,
    )
    .await;

    // The subject run itself: 4 quads per subject by construction.
    let s_view = matched_view(&lean, Some(&s), None, None, None).await;
    assert_eq!(s_view.size().await.unwrap(), 4);
}

/// A low-cardinality object column dictionary-encodes on the wire; adoption
/// must retain that form (the probe's dict node binds it) and every pattern
/// over it must still answer exactly like the canonical store.
#[tokio::test]
async fn test_from_parts_retains_dict_children() {
    let quads: Vec<Quad> = (0..20_000)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:05}", i / 4),
                &format!("http://example.org/p{}", i % 7),
                &format!("object {}", i % 13),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let canonical = built_store(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let bytes = canonical.to_bytes().await.unwrap();
    let lean = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    let resident = VortexRdfStore::from_parts(
        lean.to_serializable_parts().await.unwrap(),
        Default::default(),
    )
    .unwrap();

    assert_eq!(
        resident.debug_base_child_int_canonical(schema::COL_O),
        Some(false),
        "the dictionary-encoded object column must stay compressed through adoption"
    );

    let s = iri_subject("s02500");
    let p = iri("p4");
    let o = plain_literal("object 7");
    let patterns: [Pattern<'_>; 4] = [
        ("O", None, None, Some(&o), None),
        ("PO", None, Some(&p), Some(&o), None),
        ("SPO", Some(&s), Some(&p), Some(&o), None),
        ("SO", Some(&s), None, Some(&o), None),
    ];
    assert_patterns_agree(
        &canonical,
        &[("lean", &lean), ("resident", &resident)],
        &patterns,
    )
    .await;
}

// ─── Writers and parts ─────────────────────────────────────────────────

/// Every writer stamps its index children with `INDEX_VERSION`, the number
/// the open-time ceiling check reads: the streaming file writer behind
/// `serialize_rdf`, the streaming writer into a sink, and `to_bytes`. Each
/// child carries its own stamp, so each layout writes the index set that
/// holds both families' children.
#[tokio::test]
async fn test_every_writer_stamps_index_children_with_the_index_version() {
    let index_versions = |bytes: &[u8]| -> Vec<(String, u32)> {
        let (_, components) = container::store_metadata_of_bytes(bytes);
        components
            .into_iter()
            .filter(|component| component.role == container::StoreComponentRole::Index)
            .map(|component| (component.name, component.version))
            .collect()
    };
    let indexes = ALL_INDEX_TYPES.to_vec();
    for layout in LAYOUTS {
        let label = format!("{layout:?}");
        let quads = modular_quads(12, 3, 4);

        let (_dir, path) = write_store_file(quads.clone(), layout, indexes.clone()).await;
        let written = std::fs::read(&path).unwrap();
        let mut sink: Vec<u8> = Vec::new();
        crate::io::quads_stream_to_vortex_writer(
            quad_stream(quads.clone()),
            &mut sink,
            layout,
            indexes.clone(),
        )
        .await
        .unwrap();
        let built = streamed_store(quads, layout, indexes.clone())
            .await
            .to_bytes()
            .await
            .unwrap();

        for (writer, bytes) in [
            ("quads_stream_to_vortex_file", written),
            ("quads_stream_to_vortex_writer", sink),
            ("to_bytes", built),
        ] {
            let versions = index_versions(&bytes);
            let mut names: Vec<&str> = versions.iter().map(|(name, _)| name.as_str()).collect();
            names.sort_unstable();
            assert_eq!(
                names,
                ["index:ospg", "index:posg", "index:ref-o", "index:ref-p"],
                "{label}: {writer} wrote both families' children"
            );
            for (name, version) in versions {
                assert_eq!(
                    version,
                    container::INDEX_VERSION,
                    "{label}: {writer} stamped {name}"
                );
            }
        }
    }
}

/// `BuiltArray::into_stream` requires a Dictionary-layout primary to come
/// with its dictionary; the precondition is a debug assertion, so it is
/// pinned in debug builds only.
#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "pairs a Dictionary primary with its dictionary")]
fn test_parts_stream_requires_dictionary_beside_code_rows() {
    let parts = crate::store::BuiltArray {
        array: bare_code_quad_array(&[1, 2, 3]),
        components: Vec::new(),
        dict: None,
        predicate_stats: None,
    };
    let _ = parts.into_stream();
}

/// A store opened from a file serializes as that file: its `to_bytes`, and
/// an unconstrained match's, is the file's bytes, copied with nothing read or
/// written, under every layout. A narrowed view holds other rows: its
/// `to_bytes` writes them again, and they read back as its own.
#[tokio::test]
async fn test_untouched_file_store_to_bytes_copies_its_file() {
    let quads = modular_quads(60, 3, 4);
    for layout in LAYOUTS {
        let (_dir, path) =
            write_store_file(quads.clone(), layout, vec![IndexType::SecondaryByCopy]).await;
        let file_bytes = std::fs::read(&path).unwrap();
        let store = VortexRdfStore::from_file(&path).await.unwrap();

        let rec = Recorder::start();
        let unconstrained = matched_view(&store, None, None, None, None).await;
        for view in [&store, &unconstrained] {
            assert_eq!(view.to_bytes().await.unwrap(), file_bytes, "{layout:?}");
        }
        assert_eq!(rec.count(&Event::BytesCopied), 2, "{layout:?}");

        let p1 = iri("p1");
        let narrowed = matched_view(&store, None, Some(&p1), None, None).await;
        let bytes = narrowed.to_bytes().await.unwrap();
        assert_ne!(bytes, file_bytes, "{layout:?}");
        let reread = VortexRdfStore::from_bytes(&bytes).await.unwrap();
        assert_eq!(reread.size().await.unwrap(), 20, "{layout:?}");
        assert_eq!(rec.count(&Event::BytesCopied), 2, "{layout:?}");
    }
}
