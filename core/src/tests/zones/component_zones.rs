//! In-memory index components' zone maps: each code column of a
//! component keeps a zone map, its graph column's with its zones' recorded
//! graphs, as a file's index child does, taken while a build compresses
//! the component or read from the child's zone tables at load.

use super::*;
use crate::store::schema::{GRAPH_SLOT, PRIMARY_COLUMNS};

/// The components of an index configuration.
fn zone_components(index: IndexConfig) -> &'static [&'static str] {
    match index {
        IndexConfig::NoIndex => &[],
        IndexConfig::Copy => &["index:posg", "index:ospg"],
        IndexConfig::Reference => &["index:ref-p", "index:ref-o"],
    }
}

/// The code columns of component `name` that keep a zone map, by `(s, p,
/// o, g)` slot: a copy child's four, a reference child's graph.
fn zoned_slots(name: &str) -> &'static [usize] {
    match name {
        "index:posg" | "index:ospg" => &[0, 1, 2, 3],
        _ => &[3],
    }
}

/// Component `name`'s column at `slot` of `(s, p, o, g)` in the
/// component's row order, from the base rows `rows` in base order (row `i`
/// holding row id `i`): a copy child's rows sorted by its keys, a reference
/// child's by `(val, rid)`.
fn component_column(name: &str, rows: &[[TermCode; 4]], slot: usize) -> Vec<TermCode> {
    let mut order: Vec<usize> = (0..rows.len()).collect();
    match name {
        "index:posg" => order.sort_by_key(|&i| (rows[i][1], rows[i][2], rows[i][0], rows[i][3])),
        "index:ospg" => order.sort_by_key(|&i| (rows[i][2], rows[i][0], rows[i][1], rows[i][3])),
        "index:ref-p" => order.sort_by_key(|&i| (rows[i][1], i)),
        "index:ref-o" => order.sort_by_key(|&i| (rows[i][2], i)),
        other => panic!("no component {other}"),
    }
    order.into_iter().map(|i| rows[i][slot]).collect()
}

/// Each in-memory component's code columns carry its file's zone maps: the
/// bounds of the component's own rows zone by zone, and the graph column's
/// recorded graphs per zone, the same whether the store is built from the
/// quads, loaded from the file in memory, or adopted from its bytes. A zone
/// past 16 graphs records none.
#[tokio::test]
async fn component_zones_match_the_files() {
    for graphs in [Graphs::Stretches, Graphs::RecordedByTurns] {
        for index in [IndexConfig::Copy, IndexConfig::Reference] {
            let built = built_store(
                zone_quads(graphs),
                LayoutStrategy::Dictionary,
                index.types(),
            )
            .await;
            let (_dir, path) = zone_file(ZoneFile::new(graphs, index)).await;
            let loaded = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
            let bytes = std::fs::read(&path).unwrap();
            let adopted = VortexRdfStore::from_bytes(&bytes).await.unwrap();
            let rows = row_list(&built).await;
            for &name in zone_components(index) {
                for &slot in zoned_slots(name) {
                    let column = PRIMARY_COLUMNS[slot];
                    let tag = format!("{graphs:?} {name} {column}");
                    let want: Vec<(TermCode, TermCode)> = component_column(name, &rows, slot)
                        .chunks(ZONE_ROWS)
                        .map(|zone| (*zone.iter().min().unwrap(), *zone.iter().max().unwrap()))
                        .collect();
                    let bounds = built
                        .debug_component_zone_bounds(name, column)
                        .unwrap_or_else(|| panic!("{tag}: built zones"));
                    assert_eq!(bounds, want, "{tag}: the component's rows' bounds");
                    for (label, store) in [("loaded", &loaded), ("adopted", &adopted)] {
                        assert_eq!(
                            store.debug_component_zone_bounds(name, column).as_ref(),
                            Some(&bounds),
                            "{tag} {label}: bounds"
                        );
                    }
                }
                let tag = format!("{graphs:?} {name}");
                let column = component_column(name, &rows, GRAPH_SLOT);
                let records = built
                    .debug_component_zone_records(name)
                    .unwrap_or_else(|| panic!("{tag}: built records"));
                for (zone, recorded) in column.chunks(ZONE_ROWS).zip(&records) {
                    let Some(pairs) = recorded else { continue };
                    let mut counts = std::collections::BTreeMap::new();
                    for &g in zone {
                        *counts.entry(g).or_insert(0u32) += 1;
                    }
                    assert_eq!(
                        pairs,
                        &counts.into_iter().collect::<Vec<_>>(),
                        "{tag}: a zone's recorded graphs"
                    );
                }
                for (label, store) in [("loaded", &loaded), ("adopted", &adopted)] {
                    assert_eq!(
                        store.debug_component_zone_records(name).as_ref(),
                        Some(&records),
                        "{tag} {label}: records"
                    );
                }
                match graphs {
                    Graphs::RecordedByTurns => assert!(
                        records.iter().any(Option::is_none) && records.iter().any(Option::is_some),
                        "{tag}: zones past 16 graphs beside recorded ones"
                    ),
                    _ => assert!(
                        records.iter().all(Option::is_some),
                        "{tag}: every zone recorded"
                    ),
                }
            }
        }
    }
}

/// A `from_bytes` store adopts its components unread: each carries its code
/// columns' zone maps, read from the child's zone tables at adoption, while
/// its rows wait for their first use.
#[tokio::test]
async fn adopted_components_stay_deferred() {
    for index in [IndexConfig::Copy, IndexConfig::Reference] {
        let (_dir, path) = zone_file(ZoneFile::new(Graphs::Stretches, index)).await;
        let bytes = std::fs::read(&path).unwrap();
        let adopted = VortexRdfStore::from_bytes(&bytes).await.unwrap();
        for &name in zone_components(index) {
            for &slot in zoned_slots(name) {
                let column = PRIMARY_COLUMNS[slot];
                assert!(
                    adopted.debug_component_zone_bounds(name, column).is_some(),
                    "{name} {column}: a zone map at adoption"
                );
            }
            assert_eq!(
                adopted.debug_index_component_materialized(name),
                Some(false),
                "{name}: rows deferred"
            );
        }
        // A match through the index is a component's first use.
        let ty = NamedNode::new_unchecked("http://example.org/type");
        let view = adopted
            .match_pattern(None, Some(&ty), None, None)
            .await
            .unwrap();
        assert_eq!(view.size().await.unwrap(), RUN, "{}", index.name());
        assert!(
            zone_components(index)
                .iter()
                .any(|name| adopted.debug_index_component_materialized(name) == Some(true)),
            "{}: the probed component materializes on use",
            index.name()
        );
    }
}

/// String-valued components, the Default layout's, have no zone maps, built
/// or loaded: their graph column holds terms, not codes, and a reference
/// child there has none.
#[tokio::test]
async fn string_components_have_no_zone_maps() {
    for index in [IndexConfig::Copy, IndexConfig::Reference] {
        let built = built_store(
            zone_quads(Graphs::Stretches),
            LayoutStrategy::Default,
            index.types(),
        )
        .await;
        let (_dir, path) =
            zone_file(ZoneFile::new(Graphs::Stretches, index).layout(LayoutStrategy::Default))
                .await;
        let loaded = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let adopted = VortexRdfStore::from_bytes(&bytes).await.unwrap();
        for (label, store) in [
            ("built", &built),
            ("loaded", &loaded),
            ("adopted", &adopted),
        ] {
            for &name in zone_components(index) {
                assert!(
                    store.debug_index_component_materialized(name).is_some(),
                    "{label} {name}: the component exists"
                );
                for column in PRIMARY_COLUMNS {
                    assert!(
                        store.debug_component_zone_bounds(name, column).is_none(),
                        "{label} {name} {column}: no zone map"
                    );
                }
            }
        }
    }
}
