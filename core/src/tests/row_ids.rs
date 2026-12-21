//! `row_ids` (and `quads_with_row_ids`, `match_pattern_with_row_ids`, which
//! pair it with the quads) ties every row a view reads back to its base row: in the order
//! the view's reads yield its rows, whether an index serves the view (its
//! index's order), a pending file filter or a residual narrows it, or a
//! window, keep or chained match cuts it. In memory and on file, on every
//! layout and index set.

use super::*;

/// `modular_quads(rows, 7, 11)` with every third quad in the named graph
/// `g1`, so a bound graph is a residual term a served run filters.
fn graphed(rows: usize) -> Vec<Quad> {
    modular_quads(rows, 7, 11)
        .into_iter()
        .enumerate()
        .map(|(i, mut quad)| {
            if i % 3 == 0 {
                quad.graph_name = iri_graph("g1");
            }
            quad
        })
        .collect()
}

/// Asserts that `view`'s row ids name, in order, the base rows its quads
/// are, `base` being the whole store's quads in base order; returns the ids.
async fn check(tag: &str, base: &[Quad], view: &VortexRdfStore) -> Vec<RowId> {
    let ids = view.row_ids().await.unwrap();
    let quads = view.quads_vec().await.unwrap();
    assert_eq!(ids.len(), quads.len(), "{tag}: one id a quad");
    assert_eq!(ids.len(), view.size().await.unwrap(), "{tag}: one id a row");
    for (i, (&id, quad)) in ids.iter().zip(&quads).enumerate() {
        assert_eq!(&base[id as usize], quad, "{tag}: row {i} is base row {id}");
    }
    let pairs = view.quads_with_row_ids().await.unwrap();
    assert!(
        pairs.iter().map(|(id, _)| *id).eq(ids.iter().copied()),
        "{tag}: quads_with_row_ids' ids are row_ids"
    );
    assert!(
        pairs.iter().map(|(_, quad)| quad).eq(&quads),
        "{tag}: quads_with_row_ids' quads are quads_vec"
    );
    let mut unique = ids.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), ids.len(), "{tag}: each base row once");
    ids
}

/// A whole store's row ids are `0..size`, and every match's name the base
/// rows of its quads, in the order its reads yield them: unbound, bound by
/// subject, predicate, object, graph (a residual term on a served run) and
/// combinations, and a pattern matching nothing. Every layout, index set and
/// residency.
#[tokio::test]
async fn row_ids_name_the_rows_read() {
    let quads = graphed(3_000);
    let (s, p, o, g) = (
        iri_subject("s42"),
        iri("p2"),
        plain_literal("object 3"),
        iri_graph("g1"),
    );
    let (default, absent) = (GraphName::DefaultGraph, iri("absent"));
    type Pattern<'a> = (
        Option<&'a NamedOrBlankNode>,
        Option<&'a NamedNode>,
        Option<&'a Term>,
        Option<&'a GraphName>,
    );
    let patterns: [(&str, Pattern); 9] = [
        ("????", (None, None, None, None)),
        ("s???", (Some(&s), None, None, None)),
        ("?p??", (None, Some(&p), None, None)),
        ("??o?", (None, None, Some(&o), None)),
        ("???g", (None, None, None, Some(&g))),
        ("?po?", (None, Some(&p), Some(&o), None)),
        ("?p?g", (None, Some(&p), None, Some(&g))),
        ("?p? default", (None, Some(&p), None, Some(&default))),
        ("absent", (None, Some(&absent), None, None)),
    ];
    for layout in LAYOUTS {
        for indexes in index_sets() {
            let (_dir, stores) = residencies(&quads, layout, indexes.clone()).await;
            for (residency, store) in &stores {
                let base = store.quads_vec().await.unwrap();
                let whole = store.row_ids().await.unwrap();
                assert_eq!(
                    whole,
                    (0..base.len() as RowId).collect::<Vec<_>>(),
                    "{layout:?} {indexes:?} {residency}: a whole store's ids are 0..size"
                );
                for (name, (bs, bp, bo, bg)) in patterns {
                    let tag = format!("{layout:?} {indexes:?} {residency} {name}");
                    let view = matched_view(store, bs, bp, bo, bg).await;
                    let ids = check(&tag, &base, &view).await;
                    assert_eq!(ids.is_empty(), name == "absent", "{tag}: matches");
                    let pairs = store
                        .match_pattern_with_row_ids(bs, bp, bo, bg)
                        .await
                        .unwrap();
                    assert!(
                        pairs.iter().map(|(id, _)| *id).eq(ids.iter().copied()),
                        "{tag}: match_pattern_with_row_ids' ids are the match's row_ids"
                    );
                    for (id, quad) in &pairs {
                        assert_eq!(&base[*id as usize], quad, "{tag}: quad of row {id}");
                    }
                }
            }
        }
    }
}

/// A served view's ids follow its index's order, not base order, and still
/// name the rows read: `?p2??` served by `index:posg` reads in (o, s) order.
/// In memory and on file.
#[tokio::test]
async fn served_ids_follow_index_order() {
    let quads = graphed(3_000);
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let base = store.quads_vec().await.unwrap();
        let view = matched_view(store, None, Some(&iri("p2")), None, None).await;
        assert_eq!(served_component(&view), Some("index:posg"), "{residency}");
        let ids = check(residency, &base, &view).await;
        assert!(
            ids.windows(2).any(|w| w[0] > w[1]),
            "{residency}: index order is not base order"
        );
    }
}

/// Views cut from a match name their rows too: windows (served and in base
/// order), keeps, a chained match, partitions, and a window over a file
/// view whose pending filter it evaluates. Every index set, in memory and on
/// file.
#[tokio::test]
async fn narrowed_views_name_their_rows() {
    let quads = graphed(3_000);
    let (p, o) = (iri("p2"), plain_literal("object 3"));
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let base = store.quads_vec().await.unwrap();
            let tag = format!("{indexes:?} {residency}");
            for (name, view) in [
                (
                    "?p??",
                    matched_view(store, None, Some(&p), None, None).await,
                ),
                (
                    "??o?",
                    matched_view(store, None, None, Some(&o), None).await,
                ),
                ("????", store.clone()),
            ] {
                let tag = format!("{tag} {name}");
                let all = check(&tag, &base, &view).await;

                let window = view.window(7, 50).await.unwrap();
                let ids = check(&format!("{tag} window(7, 50)"), &base, &window).await;
                assert_eq!(ids, all[7.min(all.len())..57.min(all.len())], "{tag}");

                let wide = view.window(0, usize::MAX).await.unwrap();
                assert_eq!(
                    check(&format!("{tag} window(0, max)"), &base, &wide).await,
                    all
                );

                let codes = view.code_columns_gathered().await.unwrap();
                let first_object = codes[QuadColumn::O.index()][0];
                let kept = view
                    .keep(QuadColumn::O, &Keep::set([first_object]))
                    .await
                    .unwrap();
                check(&format!("{tag} keep"), &base, &kept).await;

                let chained = matched_view(&view, None, None, None, Some(&iri_graph("g1"))).await;
                check(&format!("{tag} chained ???g"), &base, &chained).await;

                let parts = view
                    .partitions(std::num::NonZeroUsize::new(3).unwrap())
                    .await
                    .unwrap();
                let mut joined = Vec::new();
                for (i, part) in parts.iter().enumerate() {
                    joined.extend(check(&format!("{tag} partition {i}"), &base, part).await);
                }
                assert_eq!(joined, all, "{tag}: partitions cover the view in order");
            }
        }
    }
}

/// An empty view has no row ids.
#[tokio::test]
async fn empty_view_has_no_ids() {
    let (_dir, stores) = residencies(&graphed(500), LayoutStrategy::Dictionary, vec![]).await;
    for (residency, store) in &stores {
        let empty = store
            .keep(QuadColumn::O, &Keep::set(std::iter::empty()))
            .await
            .unwrap();
        assert!(empty.row_ids().await.unwrap().is_empty(), "{residency}");
    }
}
