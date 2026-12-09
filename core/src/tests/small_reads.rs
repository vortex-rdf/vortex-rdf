//! Matches whose graph is implied by every quad of the file.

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
