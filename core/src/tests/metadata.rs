//! Planner-facing metadata: generations and dictionary identities across
//! builds, views and opens, view statistics against the views' reads, the
//! index child roster, and partitions that tile a view.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use super::*;
use crate::store::{
    DistinctCountHint, IndexComponentInfo, Keep, QuadColumn, RowCountHint, SelectionKind,
    SortOrder, TermCode,
};

/// Every view of `store` — the planner views, a match kept and windowed, a
/// partition and the empty view — carries its generation and reads its
/// dictionary, through the reader and, when it is resident, its snapshot.
async fn assert_views_share_identity(store: &VortexRdfStore, tag: &str) {
    let generation = store.generation();
    let dictionary = store.dict_reader().unwrap().dictionary_id();
    let p1 = iri("p1");
    let kept = matched_view(store, None, Some(&p1), None, None)
        .await
        .keep(QuadColumn::S, &Keep::range(0..TermCode::MAX))
        .await
        .unwrap();
    let mut views = views_of(store).await;
    views.push(("kept match, windowed", kept.window(3, 10).await.unwrap()));
    views.push(("kept match", kept));
    let mut parts = store
        .partitions(NonZeroUsize::new(3).unwrap())
        .await
        .unwrap();
    views.push(("partition", parts.swap_remove(1)));
    views.push(("empty view", store.empty_view()));
    for (name, view) in &views {
        assert_eq!(
            view.generation(),
            generation,
            "{tag} {name}: a view keeps the generation"
        );
        let reader = view.dict_reader().unwrap();
        assert_eq!(
            reader.dictionary_id(),
            dictionary,
            "{tag} {name}: one vocabulary"
        );
        assert_eq!(
            reader.snapshot().is_some(),
            !reader.is_file_backed(),
            "{tag} {name}"
        );
        if let Some(snapshot) = reader.snapshot() {
            assert_eq!(
                snapshot.dictionary_id(),
                dictionary,
                "{tag} {name}: its snapshot too"
            );
        }
    }
}

/// Views share their store's generation and dictionary. A build and an open
/// each make new data over a new dictionary.
#[tokio::test]
async fn test_generation_and_dictionary_identity() {
    let quads = fixture_quads();
    let store = built_store(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let other = built_store(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    assert_ne!(
        store.generation(),
        other.generation(),
        "two builds, two generations"
    );
    let dictionary = store.dict_reader().unwrap().dictionary_id();
    assert_ne!(
        dictionary,
        other.dict_reader().unwrap().dictionary_id(),
        "two builds, two dictionaries"
    );
    assert_ne!(
        built_store(Vec::new(), LayoutStrategy::Dictionary, vec![])
            .await
            .generation(),
        built_store(Vec::new(), LayoutStrategy::Dictionary, vec![])
            .await
            .generation(),
        "two empty stores, two generations"
    );
    assert_views_share_identity(&store, "built").await;

    {
        use std::collections::BTreeSet;

        // Every open of a file is new data over its own dictionary, which
        // the open's views share.
        let stores = file_stores().await;
        let generations: BTreeSet<u64> = stores.iter().map(|f| f.store.generation()).collect();
        let dictionaries: BTreeSet<u64> = stores
            .iter()
            .map(|f| f.store.dict_reader().unwrap().dictionary_id())
            .collect();
        assert_eq!(generations.len(), stores.len(), "every open is new data");
        assert_eq!(
            dictionaries.len(),
            stores.len(),
            "every open reads its own dictionary"
        );
        for fixture in &stores {
            assert_views_share_identity(&fixture.store, &fixture.tag()).await;
        }

        // The same file opened twice.
        let (_dir, path) =
            write_store_file(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
        let mapped = VortexRdfStore::from_file(&path).await.unwrap();
        let again = VortexRdfStore::from_file(&path).await.unwrap();
        let dictionary = mapped.dict_reader().unwrap().dictionary_id();
        assert_ne!(
            again.generation(),
            mapped.generation(),
            "a second open is new data"
        );
        assert_ne!(
            again.dict_reader().unwrap().dictionary_id(),
            dictionary,
            "a second open reads a second dictionary"
        );
    }
}

/// The order a view of [`views_of`] named `name` reads in: the `index:posg`
/// copy's for the `?p1??` match it serves, whose object is unbound; base
/// order for every other view (a served one's index order is base order).
fn read_order(name: &str, stats: &crate::store::ViewStatistics) -> SortOrder {
    if name == "predicate" && stats.served_component == Some("index:posg") {
        SortOrder::Posg
    } else {
        SortOrder::Spog
    }
}

/// `view`'s row count hint against its size: a bound the size stays within,
/// and the size itself wherever it is exact.
async fn assert_rows_bound(view: &VortexRdfStore, stats: &crate::store::ViewStatistics, tag: &str) {
    let size = view.size().await.unwrap();
    assert!(
        stats.rows.upper_bound >= size,
        "{tag}: {:?} bounds {size} rows",
        stats.rows
    );
    if stats.rows.exact.is_some() {
        assert_eq!(stats.rows, RowCountHint::exact(size), "{tag}");
    }
}

/// In memory every count is exact and every view keeps its store's order and
/// generation; a run of the sorted base is bounded by its subject codes, a
/// served match names the index child serving it, and a string layout has no
/// codes.
#[tokio::test]
async fn test_view_statistics_in_memory() {
    let quads = fixture_quads();
    let store = built_store(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    for (name, view) in views_of(&store).await {
        let stats = view.view_statistics();
        assert_eq!(
            stats.rows,
            RowCountHint::exact(view.size().await.unwrap()),
            "{name}"
        );
        assert_eq!(stats.sort_order, Some(read_order(name, &stats)), "{name}");
        assert!(!stats.pending_filter && !stats.file_backed, "{name}");
        assert_eq!(stats.generation, store.generation(), "{name}");
    }

    let views: BTreeMap<&str, VortexRdfStore> = views_of(&store).await.into_iter().collect();
    let stats_of = |name: &str| views[name].view_statistics();
    let whole = stats_of("whole");
    assert_eq!(whole.selection, SelectionKind::All);
    assert_eq!(whole.served_component, None);
    let all = base_ordered_codes(&store).await;
    assert_eq!(
        whole.code_bounds,
        [Some((all[0][0], all[all.len() - 1][0])), None, None, None],
        "the sorted subject column's extremes"
    );
    // A subject prefix search: one run, bounded by its one subject.
    let subject = stats_of("subject");
    let s_code = store
        .dict_reader()
        .unwrap()
        .encode("<http://example.org/s0017>")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(subject.selection, SelectionKind::Range);
    assert_eq!(subject.code_bounds[0], Some((s_code, s_code)));
    // Served matches: a pending run, the index child serving it named.
    let predicate = stats_of("predicate");
    assert_eq!(predicate.selection, SelectionKind::PendingIndexRun);
    assert_eq!(predicate.served_component, Some("index:posg"));
    assert_eq!(predicate.code_bounds, [None; 4]);
    assert_eq!(stats_of("object").served_component, Some("index:ospg"));
    // A match chained onto a served one reads its ids.
    let chained = stats_of("chained");
    assert_eq!(chained.selection, SelectionKind::Ids);
    assert_eq!(chained.served_component, None);

    // A string layout's sorted base keeps its order and has no codes, and so
    // does a match on it.
    let strings = built_store(quads.clone(), LayoutStrategy::Default, vec![]).await;
    let stats = strings.view_statistics();
    assert_eq!(stats.rows, RowCountHint::exact(quads.len()));
    assert_eq!(stats.sort_order, Some(SortOrder::Spog), "a sorted base");
    assert_eq!(
        stats.code_bounds, [None; 4],
        "no codes under a string layout"
    );
    let subject_stats = matched_view(&strings, Some(&subject_node(17, 4)), None, None, None)
        .await
        .view_statistics();
    assert_eq!(
        subject_stats.sort_order,
        Some(SortOrder::Spog),
        "a string layout's subject match"
    );
}

/// On file a count is exact unless a pushed-down filter has rows still to
/// test, when the selection's rows bound it; a pushed-down equality bounds
/// its column by its code, and a served match names the index child serving
/// it. Every open of a file describes its views as the file's own. Read under
/// a point-read cap of 256 rows, past which the fixture's 600-row predicate
/// runs are wide: their ids stay pending.
#[tokio::test]
async fn test_view_statistics_file_backed() {
    let _cap = crate::store::test_hooks::ForcedPointCap::set(256);
    let quads = fixture_quads();
    let stores = file_stores().await;
    for fixture in &stores {
        let (tag, store, mapped) = (fixture.tag(), &fixture.store, fixture.mapped());
        for (name, view) in views_of(store).await {
            let tag = format!("{tag} {name}");
            let stats = view.view_statistics();
            assert_rows_bound(&view, &stats, &tag).await;
            if !stats.pending_filter && stats.selection != SelectionKind::PendingIndexRun {
                assert!(
                    stats.rows.exact.is_some(),
                    "{tag}: an exact selection with no filter pending counts exactly"
                );
            }
            assert_eq!(stats.file_backed, mapped, "{tag}");
            assert_eq!(stats.sort_order, Some(read_order(name, &stats)), "{tag}");
            assert_eq!(stats.generation, store.generation(), "{tag}");
        }
    }

    // The mapped open of the file under an index configuration.
    let mapped_file = |index: IndexConfig| {
        stores
            .iter()
            .find(|f| f.index == index && f.mapped())
            .map(|f| f.store.clone())
            .unwrap()
    };
    let p1 = iri("p1");
    let store = mapped_file(IndexConfig::NoIndex);
    let whole = store.view_statistics();
    assert_eq!(whole.rows, RowCountHint::exact(quads.len()));
    assert!(whole.file_backed && !whole.pending_filter);
    assert_eq!(
        whole.code_bounds, [None; 4],
        "bounds that would need a read"
    );
    assert_eq!(whole.sort_order, Some(SortOrder::Spog), "a sorted file");
    // Unindexed, a predicate match pushes a filter down, which its reads
    // run, but it holds every quad with the predicate: their count, which
    // the file holds, is its own, and its code bounds the column.
    let by_p = matched_view(&store, None, Some(&p1), None, None).await;
    let stats = by_p.view_statistics();
    let p_code = store
        .dict_reader()
        .unwrap()
        .encode("<http://example.org/p1>")
        .await
        .unwrap()
        .unwrap();
    assert!(stats.pending_filter);
    assert_eq!(stats.rows, RowCountHint::exact(600));
    assert_eq!(
        stats.code_bounds,
        [None, Some((p_code, p_code)), None, None]
    );
    // A graph some quads are in leaves some of the predicate's quads, which
    // only the filter counts: the predicate's 600 bound them.
    let by_pg = matched_view(&store, None, Some(&p1), None, Some(&iri_graph("g1"))).await;
    let stats = by_pg.view_statistics();
    assert!(stats.pending_filter);
    assert_eq!(stats.rows, RowCountHint::at_most(600));
    assert_eq!(by_pg.size().await.unwrap(), 200);

    // Indexed, the match is served and its count exact.
    let copy = mapped_file(IndexConfig::Copy);
    let by_p = matched_view(&copy, None, Some(&p1), None, None).await;
    let stats = by_p.view_statistics();
    assert_eq!(stats.selection, SelectionKind::PendingIndexRun);
    assert_eq!(stats.served_component, Some("index:posg"));
    assert_eq!(stats.rows, RowCountHint::exact(by_p.size().await.unwrap()));
    assert!(!stats.pending_filter);
    // A bound graph rides the served run as a filter: the run's 600 rows
    // bound the count.
    let g1 = iri_graph("g1");
    let by_pg = matched_view(&copy, None, Some(&p1), None, Some(&g1)).await;
    let stats = by_pg.view_statistics();
    assert_eq!(stats.served_component, Some("index:posg"));
    assert!(stats.pending_filter);
    assert_eq!(stats.rows, RowCountHint::at_most(600));
    assert_eq!(by_pg.size().await.unwrap(), 200);
}

/// A probe's statistics describe its view as a caller chains it: matched,
/// then kept by [`keep_many`](VortexRdfStore::keep_many), then windowed.
/// With no index, a keep on the objects of a predicate's rows waits, no
/// lookup answering it: the predicate's 600 rows bound the 85 it keeps. A
/// window runs the waiting keep as far as it reaches, and a keep on the
/// subjects of the whole store is a search of the sorted base, run when
/// called: both count their rows exactly.
#[tokio::test]
async fn test_probe_statistics_leave_pass_keeps_waiting() {
    let memory = built_store(fixture_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let files = file_stores().await;
    let stores = std::iter::once(("memory/none".to_string(), memory)).chain(
        files
            .iter()
            .filter(|f| f.index == IndexConfig::NoIndex)
            .map(|f| (f.tag(), f.store.clone())),
    );
    let by_p = Probe::new(None, Some(iri("p1")), None, None);
    for (tag, store) in stores {
        let dict = store.dict_reader().unwrap();
        let o3 = dict.encode("\"o3\"").await.unwrap().unwrap();
        let s17 = dict
            .encode("<http://example.org/s0017>")
            .await
            .unwrap()
            .unwrap();

        let kept = by_p.clone().keep(QuadColumn::O, Keep::set([o3]));
        let stats = store.probe_statistics(&kept).await.unwrap();
        assert_eq!(stats.rows, RowCountHint::at_most(600), "{tag}: kept");
        assert!(stats.pending_filter, "{tag}: kept");
        assert_eq!(store.count_probe(&kept).await.unwrap(), 85, "{tag}");

        let windowed = kept.window(1, Some(3));
        let stats = store.probe_statistics(&windowed).await.unwrap();
        assert_eq!(stats.rows, RowCountHint::exact(3), "{tag}: windowed");

        let subject = Probe::default().keep(QuadColumn::S, Keep::set([s17]));
        let stats = store.probe_statistics(&subject).await.unwrap();
        assert_eq!(stats.rows, RowCountHint::exact(1), "{tag}: subject");

        assert_eq!(
            store.probe_statistics(&by_p).await.unwrap(),
            store.run_probe(&by_p).await.unwrap().view_statistics(),
            "{tag}: unnarrowed, the match's"
        );
    }
}

/// `view`'s distinct count hints against its rows' distinct subjects and
/// objects: bounds they stay within, and the counts themselves wherever they
/// are exact. Neither the predicate nor the graph is counted.
async fn assert_distinct_bounds(
    view: &VortexRdfStore,
    stats: &crate::store::ViewStatistics,
    tag: &str,
) {
    let columns = view.code_columns_gathered().await.unwrap();
    let distinct = |column: &[TermCode]| {
        column
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    };
    let [p, g] = [1, 3].map(|column| stats.distinct_counts[column]);
    assert_eq!((p, g), (None, None), "{tag}: no predicate or graph count");
    for (column, name) in [(0, "s"), (2, "o")] {
        let actual = distinct(&columns[column]);
        let hint = stats.distinct_counts[column].unwrap_or_else(|| panic!("{tag}: {name}"));
        assert!(
            hint.upper_bound >= actual,
            "{tag}: {hint:?} bounds {actual} {name}"
        );
        if let Some(exact) = hint.exact {
            assert_eq!(exact, actual, "{tag}: {name}");
            assert_eq!(hint.upper_bound, exact, "{tag}: {name}");
        }
    }
}

/// A view whose rows all hold one predicate — its match bound it, or a view
/// it narrows did — bounds its distinct subjects and objects by that
/// predicate's, exactly when its rows are known to be every quad with the
/// predicate, and its rows by the predicate's quads; any other view knows
/// no distinct count.
/// The fixture's `p1` has 600 quads, as many subjects and 7 objects.
#[tokio::test]
async fn test_view_statistics_distinct_counts_in_memory() {
    let quads = fixture_quads();
    for indexes in [vec![], vec![IndexType::SecondaryByCopy]] {
        let store = built_store(quads.clone(), LayoutStrategy::Dictionary, indexes.clone()).await;
        assert_distinct_counts(&store, &format!("memory/{indexes:?}")).await;
    }

    // A string layout has no codes, so no counts.
    let strings = built_store(quads.clone(), LayoutStrategy::Default, vec![]).await;
    let by_p = matched_view(&strings, None, Some(&iri("p1")), None, None).await;
    assert_eq!(by_p.view_statistics().distinct_counts, [None; 4]);
}

/// Every open of a store file reports the distinct counts its build wrote
/// beside its rows, as a store built in memory does.
#[tokio::test]
async fn test_view_statistics_distinct_counts_on_file() {
    for fixture in file_stores().await {
        assert_distinct_counts(&fixture.store, &fixture.tag()).await;
    }
}

/// The distinct counts of [`fixture_quads`]' views of `store`, a
/// Dictionary-layout store of them: see
/// [`test_view_statistics_distinct_counts_in_memory`].
async fn assert_distinct_counts(store: &VortexRdfStore, tag: &str) {
    let (p1, o3) = (iri("p1"), plain_literal("o3"));
    // The match holds every quad with `p1`, whatever answers it: its counts
    // are its own.
    let predicate = matched_view(store, None, Some(&p1), None, None).await;
    let stats = predicate.view_statistics();
    assert_eq!(stats.rows, RowCountHint::exact(600), "{tag} ?s p1 ?o");
    assert_eq!(
        stats.distinct_counts,
        [
            Some(DistinctCountHint::exact(600)),
            None,
            Some(DistinctCountHint::exact(7)),
            None
        ],
        "{tag} ?s p1 ?o"
    );

    // Narrowed or chained, a view's rows still hold `p1`: its counts bound
    // theirs, and its own rows bound both.
    let views = [
        ("window", predicate.window(5, 40).await.unwrap()),
        (
            "chained",
            matched_view(&predicate, None, None, Some(&o3), None).await,
        ),
        (
            "both bound",
            matched_view(store, None, Some(&p1), Some(&o3), None).await,
        ),
        (
            "kept",
            predicate
                .keep(QuadColumn::S, &Keep::range(0..TermCode::MAX))
                .await
                .unwrap(),
        ),
        (
            "chained window",
            matched_view(
                &predicate.window(0, 100).await.unwrap(),
                None,
                None,
                Some(&o3),
                None,
            )
            .await,
        ),
    ];
    for (name, view) in &views {
        let tag = format!("{tag} {name}");
        let stats = view.view_statistics();
        assert_rows_bound(view, &stats, &tag).await;
        assert!(stats.rows.upper_bound <= 600, "{tag}: {:?}", stats.rows);
        assert_distinct_bounds(view, &stats, &tag).await;
    }
    let window = views[0].1.view_statistics();
    assert_eq!(
        window.rows,
        RowCountHint::exact(40),
        "{tag}: a window counts exactly"
    );
    assert_eq!(
        window.distinct_counts[0],
        Some(DistinctCountHint::at_most(40)),
        "{tag}: its rows bound its subjects"
    );
    assert_eq!(
        window.distinct_counts[2],
        Some(DistinctCountHint::at_most(7)),
        "{tag}"
    );

    // A view no bound predicate narrowed knows no distinct count.
    let unbound = [
        ("whole", store.clone()),
        (
            "subject",
            matched_view(store, Some(&subject_node(17, 4)), None, None, None).await,
        ),
        (
            "object",
            matched_view(store, None, None, Some(&o3), None).await,
        ),
        ("window", store.window(100, 250).await.unwrap()),
    ];
    for (name, view) in unbound {
        assert_eq!(
            view.view_statistics().distinct_counts,
            [None; 4],
            "{tag} {name}"
        );
    }
}

/// The children each index set holds, in the order a build emits them.
fn roster(indexes: &[IndexType], rows: usize) -> Vec<IndexComponentInfo> {
    let child = |name, index, sort_order| IndexComponentInfo {
        name,
        index,
        sort_order,
        rows,
    };
    indexes
        .iter()
        .flat_map(|&index| match index {
            IndexType::SecondaryByCopy => [
                child("index:posg", index, Some(SortOrder::Posg)),
                child("index:ospg", index, Some(SortOrder::Ospg)),
            ],
            IndexType::SecondaryByReference => [
                child("index:ref-o", index, None),
                child("index:ref-p", index, None),
            ],
        })
        .collect()
}

/// The index roster lists every child a store holds, one row per quad each:
/// built under every index set, and every open of a file.
#[tokio::test]
async fn test_index_components() {
    let quads = fixture_quads();
    for indexes in index_sets() {
        let store = built_store(quads.clone(), LayoutStrategy::Dictionary, indexes.clone()).await;
        assert_eq!(
            store.index_components().unwrap(),
            roster(&indexes, quads.len()),
            "built {indexes:?}"
        );
    }
    for fixture in file_stores().await {
        assert_eq!(
            fixture.store.index_components().unwrap(),
            roster(&fixture.index.types(), quads.len()),
            "{}",
            fixture.tag()
        );
    }
}

/// A child under a known name but an implementation slug this version does
/// not know is no index child of it: every open lists only the children
/// whose slug it knows, and no match reaches the foreign one — a pattern only it would answer is scanned, while its known
/// sibling still serves.
#[tokio::test]
async fn test_index_components_classify_children_by_slug() {
    let quads = fixture_quads();
    let parts = built_store(
        quads.clone(),
        LayoutStrategy::Default,
        vec![IndexType::SecondaryByCopy],
    )
    .await
    .to_serializable_parts()
    .await
    .unwrap();
    let ospg = parts
        .components
        .iter()
        .find(|c| c.identity.name == "index:ospg")
        .unwrap()
        .to_write()
        .unwrap();
    let foreign = unknown_component("index:posg", "secondary-by-copy/posg-v2", false);
    let bytes = unstamped_store_bytes(vec![parts.array.clone()], vec![foreign, ospg]).await;
    let (_dir, path) = temp_store_file(&bytes);
    let want = roster(&[IndexType::SecondaryByCopy], quads.len())
        .into_iter()
        .filter(|child| child.name == "index:ospg")
        .collect::<Vec<_>>();
    // The copy index answers a bound predicate from `index:posg`, here the
    // foreign child, and a bound object from `index:ospg`.
    let p1 = iri("p1");
    let o3 = plain_literal("o3");
    for (open, store) in reopened_stores(&path).await {
        let open = open.tag();
        assert_eq!(store.index_components().unwrap(), want, "{open}");
        for (pattern, view, served, rows) in [
            (
                "predicate",
                matched_view(&store, None, Some(&p1), None, None).await,
                None,
                expected_strings(&quads, |i| i % 5 == 1),
            ),
            (
                "object",
                matched_view(&store, None, None, Some(&o3), None).await,
                Some("index:ospg"),
                expected_strings(&quads, |i| i % 7 == 3),
            ),
        ] {
            let stats = view.view_statistics();
            assert_eq!(stats.served_component, served, "{open} {pattern}");
            assert_eq!(view_strings(&view).await, rows, "{open} {pattern}");
        }
    }
}

/// The partition counts every view is cut into: one (the view itself) and a
/// few.
const PARTITION_COUNTS: [usize; 5] = [1, 2, 3, 7, 64];

/// A partition count past any view's rows, which cuts the rows a view
/// selects into one-row partitions — under a pending filter, mostly
/// partitions without a matching row: asked of the views of at most
/// [`PAST_THE_ROWS_VIEW_ROWS`] rows, which in [`views_of`] are the subject,
/// the window, the chained match and the empty window.
const PAST_THE_ROWS: usize = 100_000;

/// The most rows a view [`PAST_THE_ROWS`] is asked of has.
const PAST_THE_ROWS_VIEW_ROWS: usize = 256;

/// Partitions tile `view`: at each of [`PARTITION_COUNTS`], and at
/// [`PAST_THE_ROWS`] on a small view, at most that many and never none, served
/// as the view is when it has rows, each gathered in turn they give the view's
/// codes in the order its reads yield them ([`read_order_codes`]), and their
/// sizes add up to its size.
async fn assert_partitions_tile(view: &VortexRdfStore, tag: &str) {
    let served = served_component(view).is_some();
    let in_order = read_order_codes(view).await;
    let past_the_rows = (in_order.len() <= PAST_THE_ROWS_VIEW_ROWS).then_some(PAST_THE_ROWS);
    for n in PARTITION_COUNTS.into_iter().chain(past_the_rows) {
        let parts = view
            .partitions(NonZeroUsize::new(n).unwrap())
            .await
            .unwrap();
        assert!(
            !parts.is_empty() && parts.len() <= n,
            "{tag}: {n} -> {}",
            parts.len()
        );
        if !in_order.is_empty() {
            let parts_served = parts.iter().all(|part| served_component(part).is_some());
            assert_eq!(
                parts_served, served,
                "{tag}: partitions({n}) served as the view is"
            );
        }
        let mut got = Vec::new();
        let mut total = 0;
        for part in &parts {
            got.extend(row_list(part).await);
            total += part.size().await.unwrap();
        }
        assert_eq!(got, in_order, "{tag}: partitions({n}) tile the view");
        assert_eq!(total, in_order.len(), "{tag}: sizes add up");
    }
}

/// In memory, over every index set: partitions tile each planner view, and a
/// string layout's partitions tile its rows, each in the base's order.
#[tokio::test]
async fn test_partitions_in_memory() {
    let quads = fixture_quads();
    for indexes in IndexConfig::ALL.map(IndexConfig::types) {
        let store = built_store(quads.clone(), LayoutStrategy::Dictionary, indexes.clone()).await;
        for (name, view) in views_of(&store).await {
            assert_partitions_tile(&view, &format!("{indexes:?} {name}")).await;
        }
    }

    let strings = built_store(quads.clone(), LayoutStrategy::Default, vec![]).await;
    let parts = strings
        .partitions(NonZeroUsize::new(4).unwrap())
        .await
        .unwrap();
    assert_eq!(parts.len(), 4);
    let mut sizes = Vec::new();
    let mut subjects = Vec::new();
    for part in &parts {
        sizes.push(part.size().await.unwrap());
        subjects.extend(
            part.quads_vec()
                .await
                .unwrap()
                .into_iter()
                .map(|q| q.subject.to_string()),
        );
    }
    assert_eq!(sizes.iter().sum::<usize>(), quads.len());
    let orders: Vec<Option<SortOrder>> = parts
        .iter()
        .map(|p| p.view_statistics().sort_order)
        .collect();
    assert_eq!(orders, [Some(SortOrder::Spog); 4]);
    let expected: Vec<String> = strings
        .quads_vec()
        .await
        .unwrap()
        .iter()
        .map(|q| q.subject.to_string())
        .collect();
    assert_eq!(subjects, expected);
}

/// Every open of a file, under each index: partitions tile each planner view —
/// served runs, pushed-down filters and windows.
#[tokio::test]
async fn test_partitions_file_backed() {
    for fixture in file_stores().await {
        let (tag, store) = (fixture.tag(), &fixture.store);
        for (name, view) in views_of(store).await {
            assert_partitions_tile(&view, &format!("{tag} {name}")).await;
        }
    }
}
