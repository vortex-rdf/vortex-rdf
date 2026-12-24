//! A keep on a column a view's pattern binds, settled by the code the
//! match resolved for it when the keep is called: the view kept whole where
//! the keep holds the code, emptied where it does not, no row, id or run
//! read. A by-reference view's run names its pattern, as by copy's served
//! view pins its key.

use super::*;
use crate::observe::{Event, Recorder};
use crate::store::indexes::IndexType;
use crate::{Keep, QuadColumn};

/// 2,000 subjects of one `big` row each over 500 objects (four rows an
/// object), and `hub`'s 100 `hp` rows: `? big ?` is a run of 2,000 rows,
/// past the width at which a match names its pattern.
fn bound_quads() -> Vec<Quad> {
    let big = (0..2_000).map(|i| {
        Quad::new(
            iri_subject(&format!("s{i:04}")),
            iri("big"),
            Term::NamedNode(iri(&format!("o{:03}", i % 500))),
            GraphName::DefaultGraph,
        )
    });
    let hub = (0..100).map(|j| {
        Quad::new(
            iri_subject("hub"),
            iri("hp"),
            Term::NamedNode(iri(&format!("h{j:03}"))),
            GraphName::DefaultGraph,
        )
    });
    big.chain(hub).collect()
}

/// The three residencies of [`bound_quads`] by reference.
async fn bound_stores() -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 3]) {
    let indexes = vec![IndexType::SecondaryByReference];
    residencies(&bound_quads(), LayoutStrategy::Dictionary, indexes).await
}

/// The code of [`iri`] `name` in `store`'s dictionary.
async fn code(store: &VortexRdfStore, name: &str) -> TermCode {
    let dict = store.dict_reader().unwrap();
    let spelling = format!("<http://example.org/{name}>");
    dict.encode(&spelling)
        .await
        .unwrap()
        .expect("a term's code")
}

/// `store`'s `? big ?` view.
async fn big_view(store: &VortexRdfStore) -> VortexRdfStore {
    matched_view(store, None, Some(&iri("big")), None, None).await
}

/// How many `PendingKeepsLocated` events `rec` saw.
fn located(rec: &Recorder) -> usize {
    rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_)))
}

/// `? big ?` kept to `{big, hp}`, the store's two predicates: the keep
/// holds the code the pattern binds, so it is settled when called, and the
/// count reads no id.
#[tokio::test]
async fn a_keep_holding_the_bound_code_keeps_the_view() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let keep = Keep::set([code(store, "big").await, code(store, "hp").await]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        let size = kept.size().await.unwrap();
        let settled = rec.count(&Event::KeepSettled { none: false });
        assert_eq!(settled, 1, "{residency}: settled");
        assert_eq!(located(&rec), 0, "{residency}: no run located");
        drop(rec);
        assert_eq!(size, 2_000, "{residency}: size");
        assert_eq!(row_list(&kept).await, row_list(&view).await, "{residency}");
    }
}

/// `? big ?` kept to `{hp}`, a predicate inside the store's bounds that no
/// row of the view holds: settled when called, the view empty.
#[tokio::test]
async fn a_keep_without_the_bound_code_empties_the_view() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let keep = Keep::set([code(store, "hp").await]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        let size = kept.size().await.unwrap();
        let settled = rec.count(&Event::KeepSettled { none: true });
        assert_eq!(settled, 1, "{residency}: settled");
        assert_eq!(located(&rec), 0, "{residency}: no run located");
        assert_eq!(size, 0, "{residency}: size");
    }
}

/// A range from `big` up to `hp`, which holds the bound code and not the
/// store's other predicate, is settled as a set is.
#[tokio::test]
async fn a_range_holding_the_bound_code_keeps_the_view() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let (big, hp) = (code(store, "big").await, code(store, "hp").await);
        let keep = Keep::range(big..hp);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        let size = kept.size().await.unwrap();
        let settled = rec.count(&Event::KeepSettled { none: false });
        assert_eq!(settled, 1, "{residency}: settled");
        assert_eq!(located(&rec), 0, "{residency}: no run located");
        assert_eq!(size, 2_000, "{residency}: size");
    }
}

/// `keep_many` of the bound keep and three objects: the bound keep is
/// settled before the objects' keep runs, which keeps their 12 rows.
#[tokio::test]
async fn keep_many_settles_the_bound_keep_before_another() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let mut objects = Vec::new();
        for name in ["o000", "o007", "o123"] {
            objects.push(code(store, name).await);
        }
        let keeps = [
            (
                QuadColumn::P,
                Keep::set([code(store, "big").await, code(store, "hp").await]),
            ),
            (QuadColumn::O, Keep::set(objects)),
        ];
        let want = admitted(&row_list(&view).await, &keeps);
        let rec = Recorder::start();
        let kept = view.keep_many(&keeps).await.unwrap();
        let settled = rec.count(&Event::KeepSettled { none: false });
        assert_eq!(settled, 1, "{residency}: settled");
        drop(rec);
        assert_eq!(want.len(), 12, "{residency}: wanted rows");
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// A keep on the object, which the pattern leaves unbound, takes its own
/// path: nothing settles it.
#[tokio::test]
async fn a_keep_on_an_unbound_column_takes_its_path() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let mut objects = Vec::new();
        for name in ["o000", "o007", "o123"] {
            objects.push(code(store, name).await);
        }
        let keeps = [(QuadColumn::O, Keep::set(objects))];
        let want = admitted(&row_list(&view).await, &keeps);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keeps[0].1).await.unwrap();
        let settled = rec.count_where(|e| matches!(e, Event::KeepSettled { .. }));
        assert_eq!(settled, 0, "{residency}: not settled");
        drop(rec);
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// A view whose run names its pattern reports the code the pattern binds
/// as its bounds on that column.
#[tokio::test]
async fn a_named_run_reports_its_bound_code() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let big = code(store, "big").await;
        let bounds = view.view_statistics().code_bounds[QuadColumn::P.index()];
        assert_eq!(bounds, Some((big, big)), "{residency}");
    }
}

/// [`bound_quads`] with `big`'s rows in the graph `g1` and `hub`'s in `g2`:
/// `? big <g1>` binds a graph not every quad is in.
fn graphed_quads() -> Vec<Quad> {
    bound_quads()
        .into_iter()
        .map(|quad| {
            let graph = if quad.predicate == iri("big") {
                "g1"
            } else {
                "g2"
            };
            Quad::new(quad.subject, quad.predicate, quad.object, iri_graph(graph))
        })
        .collect()
}

/// The three residencies of [`graphed_quads`] by copy.
async fn copy_stores() -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 3]) {
    let indexes = vec![IndexType::SecondaryByCopy];
    residencies(&graphed_quads(), LayoutStrategy::Dictionary, indexes).await
}

/// By copy every view whose run names its pattern is served: a copy's
/// probe always offers its plan, and a match that drops the plan reads the
/// run's ids into an exact selection. `? big ?` and `? big <g1>`, whose
/// graph not every quad is in, alike: the serve plan settles a keep on the
/// predicate its run's key pins, and the named run's settle stays out of it.
#[tokio::test]
async fn a_served_copy_view_leaves_its_bound_keep_to_its_serve_plan() {
    let (_dir, stores) = copy_stores().await;
    let g1 = iri_graph("g1");
    for (residency, store) in &stores {
        for graph in [None, Some(&g1)] {
            let tag = format!("{residency}, graph bound: {}", graph.is_some());
            let view = matched_view(store, None, Some(&iri("big")), None, graph).await;
            let served = view.view_statistics().served_component;
            assert_eq!(served, Some("index:posg"), "{tag}: served");
            let keep = Keep::set([code(store, "big").await, code(store, "hp").await]);
            let rec = Recorder::start();
            let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
            let size = kept.size().await.unwrap();
            assert_eq!(rec.count(&Event::ServedKeepPinned), 1, "{tag}: pinned");
            let settled = rec.count_where(|e| matches!(e, Event::KeepSettled { .. }));
            assert_eq!(settled, 0, "{tag}: not settled");
            drop(rec);
            assert_eq!(size, 2_000, "{tag}: size");
        }
    }
}

/// `? big <g1>` on a store every quad of which is in `g1`: the match drops
/// the graph, which constrains nothing, yet the view's run still names it,
/// so the view reports `g1`'s code as its graph's bounds, and a keep on the
/// graph holding it is settled.
#[tokio::test]
async fn a_graph_the_match_drops_still_bounds_the_view() {
    let quads: Vec<Quad> = bound_quads()
        .into_iter()
        .map(|quad| Quad::new(quad.subject, quad.predicate, quad.object, iri_graph("g1")))
        .collect();
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let g1 = code(store, "g1").await;
        let rec = Recorder::start();
        let graph = iri_graph("g1");
        let view = matched_view(store, None, Some(&iri("big")), None, Some(&graph)).await;
        assert_eq!(rec.count(&Event::GraphImplied), 1, "{residency}: dropped");
        drop(rec);
        let bounds = view.view_statistics().code_bounds[QuadColumn::G.index()];
        assert_eq!(bounds, Some((g1, g1)), "{residency}: bounds");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::G, &Keep::set([g1])).await.unwrap();
        let settled = rec.count(&Event::KeepSettled { none: false });
        assert_eq!(settled, 1, "{residency}: settled");
        drop(rec);
        assert_eq!(kept.size().await.unwrap(), 2_000, "{residency}: size");
    }
}

/// A keep on the object waits on `? big ?` where its run's ids are unread;
/// a keep on the bound predicate called after it is settled and adds no
/// keep of its own, and the waiting keep still keeps the view's rows.
#[tokio::test]
async fn a_settled_keep_leaves_the_waiting_keeps_waiting() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let mut objects = Vec::new();
        for name in ["o000", "o007", "o123"] {
            objects.push(code(store, name).await);
        }
        let on_o = [(QuadColumn::O, Keep::set(objects))];
        let want = admitted(&row_list(&view).await, &on_o);
        let rec = Recorder::start();
        let waiting = view.keep(QuadColumn::O, &on_o[0].1).await.unwrap();
        assert_eq!(rec.count(&Event::KeepPending), 1, "{residency}: waits");
        drop(rec);
        let bound = Keep::set([code(store, "big").await, code(store, "hp").await]);
        let rec = Recorder::start();
        let kept = waiting.keep(QuadColumn::P, &bound).await.unwrap();
        let settled = rec.count(&Event::KeepSettled { none: false });
        assert_eq!(settled, 1, "{residency}: settled");
        let rows = row_list(&kept).await;
        let ran = rec.count(&Event::PendingKeepsRun(1));
        assert_eq!(ran, 1, "{residency}: the object keep alone ran waiting");
        drop(rec);
        assert_eq!(want.len(), 12, "{residency}: wanted rows");
        assert_eq!(rows, want, "{residency}: rows");
    }
}
