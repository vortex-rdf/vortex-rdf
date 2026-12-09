//! Small reads: matches whose graph is implied by every quad of the file, and
//! keeps whose answers are a few rows read point by point.

use super::*;
use crate::store::IndexType;

/// A graph that every quad of the file is in is no residual term of an index
/// lookup: the match is answered as without it, its rows those the in-memory
/// store matches with it. A graph that only some quads are in stays a term.
#[tokio::test]
async fn a_graph_every_quad_is_in_leaves_the_match() {
    let (p2, o3) = (iri("p2"), plain_literal("object 3"));
    let named = GraphName::NamedNode(NamedNode::new("http://example.org/g1").unwrap());
    let default_only = modular_quads(2_000, 7, 11);
    let mut two_graphs = default_only.clone();
    two_graphs.push(make_quad(
        "http://example.org/elsewhere",
        "http://example.org/p2",
        "object 3",
        named.clone(),
    ));
    for (name, quads, implied) in [
        ("default graph only", default_only, 1),
        ("two graphs", two_graphs, 0),
    ] {
        let (_dir, path) = write_store_file(
            quads.clone(),
            LayoutStrategy::Dictionary,
            vec![IndexType::SecondaryByCopy],
        )
        .await;
        let file = VortexRdfStore::from_file(&path).await.unwrap();
        let memory = built_store(quads, LayoutStrategy::Dictionary, vec![]).await;
        for graph in [GraphName::DefaultGraph, named.clone()] {
            let rec = Recorder::start();
            let view = matched_view(&file, None, Some(&p2), Some(&o3), Some(&graph)).await;
            let expected = graph == GraphName::DefaultGraph && implied == 1;
            assert_eq!(
                rec.count(&Event::GraphImplied),
                usize::from(expected),
                "{name}: {graph}"
            );
            let memory_view = matched_view(&memory, None, Some(&p2), Some(&o3), Some(&graph)).await;
            assert_eq!(
                sorted_rows(&view).await,
                sorted_rows(&memory_view).await,
                "{name}: {graph}"
            );
        }
    }
}

/// The codes of `terms` (N-Triples spellings) in `store`'s dictionary.
async fn codes(store: &VortexRdfStore, terms: &[String]) -> Vec<TermCode> {
    let dict = store.dict_reader().unwrap();
    let mut codes = Vec::new();
    for term in terms {
        codes.push(dict.encode(term).await.unwrap().expect(term));
    }
    codes
}

/// A keep after a keep of a few subjects, which a file sorted by subject
/// locates, reads the kept column at the located rows point by point rather
/// than evaluating every split they touch, and keeps what the in-memory store
/// keeps.
#[tokio::test]
async fn a_keep_of_a_few_located_rows_reads_points() {
    let quads = modular_quads(2_000, 7, 11);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let memory = built_store(quads, LayoutStrategy::Dictionary, vec![]).await;
    let subjects: Vec<String> = [5, 12, 901, 1_402, 1_999]
        .iter()
        .map(|i| format!("<http://example.org/s{i:02}>"))
        .collect();
    let predicates: Vec<String> = [2, 5]
        .iter()
        .map(|i| format!("<http://example.org/p{i}>"))
        .collect();
    for (name, store) in [("file", &file), ("memory", &memory)] {
        assert_eq!(
            codes(store, &subjects).await,
            codes(&file, &subjects).await,
            "{name}"
        );
    }
    let subject_keep = Keep::set(codes(&file, &subjects).await);
    let predicate_keep = Keep::set(codes(&file, &predicates).await);

    let rec = Recorder::start();
    let kept = file
        .keep(QuadColumn::S, &subject_keep)
        .await
        .unwrap()
        .keep(QuadColumn::P, &predicate_keep)
        .await
        .unwrap();
    assert_eq!(
        rec.picked(|event| match event {
            Event::KeepByPoints(rows) => Some(*rows),
            _ => None,
        }),
        vec![subjects.len()],
        "the predicate keep read one point per located row"
    );
    assert_eq!(rec.count(&Event::SplitSpawned), 0, "nothing spawned");
    let memory_kept = memory
        .keep(QuadColumn::S, &subject_keep)
        .await
        .unwrap()
        .keep(QuadColumn::P, &predicate_keep)
        .await
        .unwrap();
    let rows = sorted_rows(&kept).await;
    assert!(!rows.is_empty() && rows.len() < subjects.len() * 2);
    assert_eq!(rows, sorted_rows(&memory_kept).await);
}
