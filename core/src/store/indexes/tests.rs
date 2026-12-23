use super::*;
use oxrdf::{GraphName, Literal, NamedNode, NamedOrBlankNode, Term};

#[test]
fn slug_registry_covers_every_identity() {
    // Every declared identity's slug resolves back to its own index and
    // component name — the mapping a persisted child is read through.
    for index in ALL_INDEX_TYPES {
        for identity in index.component_identities() {
            let known = known_component(identity.slug).expect("declared slug is known");
            assert_eq!(known.index, index);
            assert_eq!(known.name, identity.name);
        }
    }

    // A slug this version does not implement is skippable, not fatal.
    assert!(known_component("secondary-by-copy/spog").is_none());
    assert!(known_component("").is_none());
}

/// Each index child's table is found by the name its index gives the
/// child; the quad table, and any other name, by none.
#[test]
fn a_table_is_found_by_its_child_name() {
    for table in crate::zone_stats::file_maps::TABLES {
        match table.component() {
            Some(name) => assert_eq!(StoreTable::of_component(name), Some(table), "{name}"),
            None => assert_eq!(table, StoreTable::Quads),
        }
    }
    assert_eq!(StoreTable::of_component("quads"), None);
    assert_eq!(StoreTable::of_component(""), None);
}

#[test]
fn resolved_roles_clear() {
    let s = NamedOrBlankNode::NamedNode(NamedNode::new("http://example.org/s").unwrap());
    let p = NamedNode::new("http://example.org/p").unwrap();
    let o = Term::Literal(Literal::new_simple_literal("o"));
    let g = GraphName::NamedNode(NamedNode::new("http://example.org/g").unwrap());

    let bound = QuadPattern::new(Some(&s), Some(&p), Some(&o), Some(&g));

    let r = ResolvedRoles::OBJECT.clear(bound);
    assert!(
        r.subject.is_some() && r.predicate.is_some() && r.object.is_none() && r.graph.is_some()
    );

    let r = ResolvedRoles::PREDICATE.clear(bound);
    assert!(
        r.subject.is_some() && r.predicate.is_none() && r.object.is_some() && r.graph.is_some()
    );

    let r = ResolvedRoles::PREDICATE_OBJECT.clear(bound);
    assert!(
        r.subject.is_some() && r.predicate.is_none() && r.object.is_none() && r.graph.is_some()
    );

    // A run that checked the graph inside its component clears it too.
    let r = ResolvedRoles::PREDICATE.with_graph().clear(bound);
    assert!(
        r.subject.is_some() && r.predicate.is_none() && r.object.is_some() && r.graph.is_none()
    );
}
