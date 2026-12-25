//! The subject-range benches' store, one definition shared by the bench
//! that writes it (`subject_range_file` in `benchmark.rs`) and the core
//! tests that guard the paths its cells time, which include this file by
//! `#[path]` (`src/tests/located_keeps/subject_range_views.rs`), so the two
//! cannot drift apart.

use oxrdf::{GraphName, NamedNode, Quad};

/// Subjects of the subject-range store.
pub const RANGE_SUBJECTS: usize = 20_000;

/// The subject-range store's IRI named `name`.
pub fn range_iri(name: &str) -> NamedNode {
    NamedNode::new_unchecked(format!("http://example.org/range/{name}"))
}

/// [`RANGE_SUBJECTS`] subjects `s{i:05}`, each typed one of four classes in
/// turn and named `n{i:05}`, in the default graph, 40,000 quads: the view
/// `(? type ? ?)` is a whole run of 20,000 rows, which `index:posg` sorts by
/// class before subject.
pub fn quads() -> impl Iterator<Item = Quad> {
    (0..RANGE_SUBJECTS).flat_map(|i| {
        let subject = range_iri(&format!("s{i:05}"));
        let class = range_iri(&format!("class{}", i % 4));
        let name = range_iri(&format!("n{i:05}"));
        let typed = Quad::new(
            subject.clone(),
            range_iri("type"),
            class,
            GraphName::DefaultGraph,
        );
        let named = Quad::new(subject, range_iri("name"), name, GraphName::DefaultGraph);
        [typed, named]
    })
}
