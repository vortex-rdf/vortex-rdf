//! Reading checked-in vortex-rdf.store.v2 fixtures through `from_bytes` —
//! the one open path every target has. The fixtures
//! hold [`dictionary_test_quads`]: `store-default.vortex` under the Default
//! layout with no indexes, `store-dictionary-both-indexes.vortex` under the
//! Dictionary layout with both index families, and
//! `store-dictionary-without-counts.vortex` under the Dictionary layout with
//! its rows and its dictionary alone, the optional per-predicate counts left
//! out: the file the bindings' tests open for a store that has none. Setting
//! `VORTEX_RDF_REGEN_FIXTURES` makes `test_fixtures_match_regenerated_stores`
//! rewrite the files from the current writer before comparing.

use super::*;

const DEFAULT_FIXTURE: &[u8] = include_bytes!("fixtures/store-default.vortex");
const DICTIONARY_FIXTURE: &[u8] = include_bytes!("fixtures/store-dictionary-both-indexes.vortex");
const UNCOUNTED_FIXTURE: &[u8] = include_bytes!("fixtures/store-dictionary-without-counts.vortex");

/// The Default fixture opens with its layout, empty index roster, row count
/// and quads, and answers a predicate match by scan.
#[tokio::test]
async fn test_default_fixture_adopts() {
    let quads = dictionary_test_quads();
    let store = VortexRdfStore::from_bytes(DEFAULT_FIXTURE).await.unwrap();
    assert_eq!(store.layout(), LayoutStrategy::Default);
    assert!(store.indexes().is_empty());
    assert_eq!(store.size().await.unwrap(), quads.len());
    assert_eq!(view_strings(&store).await, quad_strings(&quads));

    let p1 = iri("p1");
    let matched = matched_view(&store, None, Some(&p1), None, None).await;
    assert_eq!(
        view_strings(&matched).await,
        expected_strings(&quads, |i| i % 3 == 1)
    );
}

/// The Dictionary fixture opens with both index families, decodes to its
/// quads, serves a predicate match through its by-copy index, and hands out
/// a resident dictionary snapshot holding every distinct term. Its
/// components are adopted deferred, probes unresolved, until a match first
/// uses one, which then searches through the probes it resolved.
#[tokio::test]
async fn test_dictionary_fixture_adopts() {
    let quads = dictionary_test_quads();
    let store = VortexRdfStore::from_bytes(DICTIONARY_FIXTURE)
        .await
        .unwrap();
    let components = ["index:posg", "index:ospg", "index:ref-o", "index:ref-p"];
    for name in components {
        assert_eq!(
            store.debug_index_component_probes_resolved(name),
            Some(false),
            "{name}"
        );
    }
    assert_eq!(store.layout(), LayoutStrategy::Dictionary);
    assert_eq!(
        store.indexes(),
        &[IndexType::SecondaryByCopy, IndexType::SecondaryByReference]
    );
    assert_eq!(store.size().await.unwrap(), quads.len());
    assert_eq!(view_strings(&store).await, quad_strings(&quads));

    let p1 = iri("p1");
    let rec = Recorder::start();
    let served = matched_view(&store, None, Some(&p1), None, None).await;
    let (cached, resolved) = probe_binds(&rec);
    assert!(cached > 0 && resolved == 0, "({cached}, {resolved})");
    for name in components {
        assert_eq!(
            store.debug_index_component_probes_resolved(name),
            Some(name == "index:posg"),
            "{name}: resolved at its first use"
        );
    }
    assert_eq!(
        served_component(&served),
        Some("index:posg"),
        "a P match routes through the index"
    );
    assert_eq!(
        view_strings(&served).await,
        expected_strings(&quads, |i| i % 3 == 1)
    );

    let snapshot = store
        .dict_reader()
        .and_then(|reader| reader.snapshot())
        .expect("a resident, untailed Dictionary store hands out a snapshot");
    let terms: std::collections::BTreeSet<String> = tuple_rows(&quads)
        .into_iter()
        .flat_map(|(s, p, o, g)| [s, p, o, g])
        .collect();
    assert_eq!(snapshot.len(), terms.len());
    for (code, term) in terms.iter().enumerate() {
        assert_eq!(
            snapshot.encode(term).unwrap(),
            Some(code as TermCode),
            "{term}"
        );
        assert_eq!(
            snapshot.decode(code as TermCode).as_deref(),
            Some(term.as_str())
        );
    }
}

/// Threads whose matches are the first to use an adopted index child: one of
/// them scans it, the others wait for the rows it holds, and each match
/// answers as it does alone.
#[tokio::test]
async fn threads_that_use_an_adopted_index_first_scan_it_once() {
    const THREADS: usize = 4;
    let quads = graph_modular_quads(3_000, 4, 3, 7, &[GraphName::DefaultGraph]);
    let p1 = iri("p1");
    for index in ALL_INDEX_TYPES {
        let store = built_store(quads.clone(), LayoutStrategy::Dictionary, vec![index]).await;
        let bytes = store.to_bytes().await.unwrap();
        for _ in 0..10 {
            let store = VortexRdfStore::from_bytes(&bytes).await.unwrap();
            let start = std::sync::Barrier::new(THREADS);
            let scans = std::thread::scope(|scope| {
                let first_use = || {
                    let rec = Recorder::start();
                    start.wait();
                    let rows = futures::executor::block_on(async {
                        let matched = matched_view(&store, None, Some(&p1), None, None).await;
                        matched.size().await.unwrap()
                    });
                    assert_eq!(rows, 1_000);
                    rec.count(&Event::ComponentScanned)
                };
                let threads = [(); THREADS].map(|()| scope.spawn(first_use));
                threads.map(|thread| thread.join().expect("a match of its own"))
            });
            assert_eq!(scans.iter().sum::<usize>(), 1, "{index:?}: {scans:?}");
        }
    }
}

/// The fixture without counts opens under the Dictionary layout with its
/// quads, and a predicate's view of it has no distinct count.
#[tokio::test]
async fn test_fixture_without_counts_has_no_distinct_counts() {
    let quads = dictionary_test_quads();
    let store = VortexRdfStore::from_bytes(UNCOUNTED_FIXTURE).await.unwrap();
    assert_eq!(store.layout(), LayoutStrategy::Dictionary);
    assert!(store.indexes().is_empty());
    assert_eq!(store.size().await.unwrap(), quads.len());
    let p1 = iri("p1");
    let matched = matched_view(&store, None, Some(&p1), None, None).await;
    assert_eq!(matched.view_statistics().distinct_counts, [None; 4]);
    assert_eq!(
        view_strings(&matched).await,
        expected_strings(&quads, |i| i % 3 == 1)
    );
}

/// The fixtures are what the writer writes for their quads today, `to_bytes`
/// with the counts and [`file_without_counts`](predicate_counts::file_without_counts)
/// without: a regeneration opens to the same layout, index roster and quads.
#[tokio::test]
async fn test_fixtures_match_regenerated_stores() {
    let quads = dictionary_test_quads();
    let written = async |layout, indexes| {
        let regenerated = built_store(quads.clone(), layout, indexes).await;
        regenerated.to_bytes().await.unwrap()
    };
    for (fixture, name, layout, bytes) in [
        (
            DEFAULT_FIXTURE,
            "store-default.vortex",
            LayoutStrategy::Default,
            written(LayoutStrategy::Default, vec![]).await,
        ),
        (
            DICTIONARY_FIXTURE,
            "store-dictionary-both-indexes.vortex",
            LayoutStrategy::Dictionary,
            written(LayoutStrategy::Dictionary, ALL_INDEX_TYPES.to_vec()).await,
        ),
        (
            UNCOUNTED_FIXTURE,
            "store-dictionary-without-counts.vortex",
            LayoutStrategy::Dictionary,
            predicate_counts::file_without_counts(&quads).await,
        ),
    ] {
        if std::env::var_os("VORTEX_RDF_REGEN_FIXTURES").is_some() {
            let path =
                std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/src/tests/fixtures/"))
                    .join(name);
            std::fs::write(&path, &bytes).unwrap();
        }
        let reread = VortexRdfStore::from_bytes(&bytes).await.unwrap();
        let checked_in = VortexRdfStore::from_bytes(fixture).await.unwrap();
        assert_eq!(checked_in.layout(), layout, "{name}");
        assert_eq!(reread.layout(), layout, "{name}");
        assert_eq!(checked_in.indexes(), reread.indexes(), "{name}");
        assert_eq!(
            view_strings(&checked_in).await,
            view_strings(&reread).await,
            "{name}"
        );
    }
}
