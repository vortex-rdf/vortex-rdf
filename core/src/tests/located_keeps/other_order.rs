//! A set or range keep on `p` or `o` that a run neither pins nor searches,
//! read from that slot's own index (a copy whose key leads with the slot,
//! else the slot's reference index), a range by its codes or, where they cost
//! more, as one slice, and merged by row id, wherever that costs less than
//! the test it replaces: its rows and count are the test's, in base order. A
//! run a search narrowed lists only within its rows, a dense set is tested,
//! and an `index:ospg` run over a base not in global order is tested, since
//! its order is not the row ids'.

use super::*;
use vortex_buffer::Buffer;

use crate::store::test_hooks::ForcedKeepsBound;
use crate::store::test_hooks::ForcedViewListingRows;

/// Four hubs, each linked and tagged to the same 3,000 nodes, both rows of
/// node `j` in graph `j % 2`; every node typed `Class` in its graph; and
/// each hub `h` liking `Class` in graph `h % 2`: 27,004 quads. A hub's
/// 6,001 rows pass the 4,096-row point-read cap on file and sort by
/// `(p, o)`, so `o` is not sorted across a hub's run; `Class` holds 3,004
/// rows, the four hubs' first.
fn hub_quads() -> Vec<Quad> {
    let node = |j: usize| format!("node{j:04}");
    let class = || Term::NamedNode(iri("Class"));
    let mut quads = Vec::with_capacity(27_004);
    for h in 0..4 {
        for j in 0..3_000 {
            for predicate in ["link", "tag"] {
                let object = Term::NamedNode(iri(&node(j)));
                let graph = numbered_graph(j % 2);
                quads.push(Quad::new(hub(h), iri(predicate), object, graph));
            }
        }
    }
    for j in 0..3_000 {
        let subject = iri_subject(&node(j));
        quads.push(Quad::new(
            subject,
            iri("type"),
            class(),
            numbered_graph(j % 2),
        ));
    }
    for h in 0..4 {
        quads.push(Quad::new(
            hub(h),
            iri("likes"),
            class(),
            numbered_graph(h % 2),
        ));
    }
    quads
}

/// Hub `h`, as a subject.
fn hub(h: usize) -> NamedOrBlankNode {
    iri_subject(&format!("hub{h}"))
}

/// The code of [`iri`] `name` in `store`'s dictionary.
async fn code(store: &VortexRdfStore, name: &str) -> TermCode {
    code_of(store, &format!("<http://example.org/{name}>")).await
}

/// The codes of the nodes numbered `nodes`, in their order.
async fn node_codes(
    store: &VortexRdfStore,
    nodes: impl IntoIterator<Item = usize>,
) -> Vec<TermCode> {
    let mut codes = Vec::new();
    for j in nodes {
        codes.push(code(store, &format!("node{j:04}")).await);
    }
    codes
}

/// The three residencies of [`hub_quads`] under `index`.
async fn hub_stores(index: IndexType) -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 3]) {
    residencies(&hub_quads(), LayoutStrategy::Dictionary, vec![index]).await
}

/// How many `LocatedKeepListed` and `LocatedKeepTested` events `rec` saw.
fn listed_and_tested(rec: &Recorder) -> (usize, usize) {
    (
        rec.count_where(|e| matches!(e, Event::LocatedKeepListed(_))),
        rec.count_where(|e| matches!(e, Event::LocatedKeepTested(_))),
    )
}

/// A subject's run over the quad table, sorted by `p`, lists a set of
/// three objects from `index:ospg` (each code's run narrowed to the
/// subject by binary search, no reference searched) or from `index:ref-o`
/// (each code searched once): its six rows, in base order, none tested.
#[tokio::test]
async fn a_subject_run_lists_an_object_set() {
    if !locate_enabled() {
        return;
    }
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let pattern = CodePattern::new(Some(code(store, "hub1").await), None, None, None);
            let nodes = node_codes(store, [5, 500, 2500]).await;
            let keeps = [(QuadColumn::O, Keep::set(nodes))];
            let probe = kept(pattern, &keeps);
            let want = brute(store, pattern, &keeps).await;
            assert_eq!(want.len(), 6, "{what}: the keep admits");
            let rec = Recorder::start();
            assert_eq!(store.count_probe(&probe).await.unwrap(), 6, "{what}: count");
            let searched = rec.count_where(|e| matches!(e, Event::ReferenceSearched { .. }));
            match index {
                IndexType::SecondaryByCopy => assert_eq!(searched, 0, "{what}: searched"),
                _ => assert_eq!(
                    rec.count(&Event::ReferenceSearched { slot: 2 }),
                    3,
                    "{what}: searched"
                ),
            }
            let (listed, tested) = listed_and_tested(&rec);
            assert!(listed >= 1, "{what}: the count lists");
            assert_eq!(tested, 0, "{what}: the count tests");
            let rec = Recorder::start();
            assert_eq!(probe_rows(store, &probe).await, want, "{what}: rows");
            let (listed, tested) = listed_and_tested(&rec);
            assert!(listed >= 1, "{what}: the rows list");
            assert_eq!(tested, 0, "{what}: the rows test");
        }
    }
}

/// A subject's run lists a range of four objects by their codes, as it
/// does a set: from `index:ospg` each code's run narrowed to the subject by
/// binary search, from `index:ref-o` each code searched and its run cut to
/// the subject's rows, 8 rows listed where the range's slice would list
/// every hub's 32. A window is the first rows the count's listing keeps.
#[tokio::test]
async fn a_subject_run_lists_an_object_range_by_its_codes() {
    if !locate_enabled() {
        return;
    }
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let pattern = CodePattern::new(Some(code(store, "hub1").await), None, None, None);
            let nodes = node_codes(store, [500, 504]).await;
            assert_eq!(nodes[1] - nodes[0], 4, "{what}: the range's codes");
            let keeps = [(QuadColumn::O, Keep::range(nodes[0]..nodes[1]))];
            let probe = kept(pattern, &keeps);
            let want = brute(store, pattern, &keeps).await;
            assert_eq!(want.len(), 8, "{what}: the keep admits");
            let rec = Recorder::start();
            assert_eq!(store.count_probe(&probe).await.unwrap(), 8, "{what}: count");
            assert_eq!(rec.count(&Event::LocatedKeepListed(8)), 1, "{what}: listed");
            assert_eq!(listed_and_tested(&rec), (1, 0), "{what}: listed, tested");
            let searched = rec.count_where(|e| matches!(e, Event::ReferenceSearched { .. }));
            match index {
                IndexType::SecondaryByCopy => assert_eq!(searched, 0, "{what}: searched"),
                _ => assert_eq!(
                    rec.count(&Event::ReferenceSearched { slot: 2 }),
                    4,
                    "{what}: searched"
                ),
            }
            let rec = Recorder::start();
            assert_eq!(probe_rows(store, &probe).await, want, "{what}: rows");
            let (listed, tested) = listed_and_tested(&rec);
            assert!(listed >= 1, "{what}: the rows list");
            assert_eq!(tested, 0, "{what}: the rows test");
            let windowed = probe.clone().window(0, Some(3));
            assert_eq!(
                probe_rows(store, &windowed).await,
                want[..3],
                "{what}: window"
            );
        }
    }
}

/// A subject's run lists a range of 200 objects as its slice: their codes'
/// 200 searches would cost 12,800 rows of the test, past the run's 6,001,
/// where the slice's two and the 1,600 rows it lists, every hub's, cost
/// 128 + 3,200. The rows outside the subject are dropped as read: 400 kept,
/// in base order, none tested.
#[tokio::test]
async fn a_subject_runs_wide_object_range_lists_its_slice() {
    if !locate_enabled() {
        return;
    }
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let pattern = CodePattern::new(Some(code(store, "hub1").await), None, None, None);
            let nodes = node_codes(store, [500, 700]).await;
            assert_eq!(nodes[1] - nodes[0], 200, "{what}: the range's codes");
            let keeps = [(QuadColumn::O, Keep::range(nodes[0]..nodes[1]))];
            let probe = kept(pattern, &keeps);
            let want = brute(store, pattern, &keeps).await;
            assert_eq!(want.len(), 400, "{what}: the keep admits");
            let rec = Recorder::start();
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                400,
                "{what}: count"
            );
            assert_eq!(
                rec.count(&Event::LocatedKeepListed(1_600)),
                1,
                "{what}: listed"
            );
            assert_eq!(listed_and_tested(&rec), (1, 0), "{what}: listed, tested");
            let searched = rec.count_where(|e| matches!(e, Event::ReferenceSearched { .. }));
            match index {
                IndexType::SecondaryByCopy => assert_eq!(searched, 0, "{what}: searched"),
                _ => assert_eq!(
                    rec.count(&Event::ReferenceSearched { slot: 2 }),
                    2,
                    "{what}: searched"
                ),
            }
            let rec = Recorder::start();
            assert_eq!(probe_rows(store, &probe).await, want, "{what}: rows");
            assert_eq!(listed_and_tested(&rec).1, 0, "{what}: the rows test");
        }
    }
}

/// A subject's run lists several ranges of objects as a slice each, two
/// searches a slice: of two ranges of 100 nodes, the slices list every
/// hub's 1,600 rows, which cost 256 + 3,200 rows of the test, under the
/// run's 6,001. The listing is weighed as of four searches, before the
/// first and after each slice. The rows outside the subject are dropped as
/// read: 400 kept, in base order, none tested.
#[tokio::test]
async fn a_subject_run_lists_several_object_ranges_a_slice_each() {
    use crate::store::query::planner::Question;

    if !locate_enabled() {
        return;
    }
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let pattern = CodePattern::new(Some(code(store, "hub1").await), None, None, None);
            let keeps = [(QuadColumn::O, two_node_ranges(store).await)];
            let probe = kept(pattern, &keeps);
            let want = brute(store, pattern, &keeps).await;
            assert_eq!(want.len(), 400, "{what}: the keep admits");
            let rec = Recorder::start();
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                400,
                "{what}: count"
            );
            assert_eq!(
                rec.count(&Event::LocatedKeepListed(1_600)),
                1,
                "{what}: listed"
            );
            assert_eq!(listed_and_tested(&rec), (1, 0), "{what}: listed, tested");
            let asked = rec.picked(|event| match event {
                Event::Planned {
                    question:
                        Question::Listing {
                            codes, searched, ..
                        },
                    ..
                } => Some((*codes, *searched)),
                _ => None,
            });
            assert_eq!(asked, [(4, 0), (4, 2), (4, 4)], "{what}: the question");
            let searched = rec.count_where(|e| matches!(e, Event::ReferenceSearched { .. }));
            match index {
                IndexType::SecondaryByCopy => assert_eq!(searched, 0, "{what}: searched"),
                _ => assert_eq!(
                    rec.count(&Event::ReferenceSearched { slot: 2 }),
                    4,
                    "{what}: searched"
                ),
            }
            let rec = Recorder::start();
            assert_eq!(probe_rows(store, &probe).await, want, "{what}: rows");
            assert_eq!(listed_and_tested(&rec).1, 0, "{what}: the rows test");
            let windowed = probe.clone().window(150, Some(100));
            assert_eq!(
                probe_rows(store, &windowed).await,
                want[150..250],
                "{what}: window"
            );
        }
    }
}

/// `Class`'s run over `index:ospg`, sorted by `s`, lists a set of one
/// predicate from `index:posg`, its code's run narrowed to `Class` by
/// binary search: the four hubs' rows, in base order.
#[tokio::test]
async fn an_object_run_lists_a_predicate_set_from_its_copy() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let pattern = CodePattern::new(None, None, Some(code(store, "Class").await), None);
        let keeps = [(QuadColumn::P, Keep::set([code(store, "likes").await]))];
        let probe = kept(pattern, &keeps);
        let want = brute(store, pattern, &keeps).await;
        assert_eq!(want.len(), 4, "{residency}: the keep admits");
        let rec = Recorder::start();
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            4,
            "{residency}: count"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(4)),
            1,
            "{residency}: listed"
        );
        assert_eq!(probe_rows(store, &probe).await, want, "{residency}: rows");
    }
}

/// `Class`'s run over `index:ospg` lists a range of six codes on `p` (the
/// four hubs, `likes` and `link`) from `index:posg`, each code's run
/// narrowed to `Class` by binary search: only `likes` holds rows there, the
/// four hubs', in base order.
#[tokio::test]
async fn an_object_run_lists_a_predicate_range_from_its_copy() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let pattern = CodePattern::new(None, None, Some(code(store, "Class").await), None);
        let (from, to) = (code(store, "hub0").await, code(store, "link").await + 1);
        assert_eq!(to - from, 6, "{residency}: the range's codes");
        let keeps = [(QuadColumn::P, Keep::range(from..to))];
        let probe = kept(pattern, &keeps);
        let want = brute(store, pattern, &keeps).await;
        assert_eq!(want.len(), 4, "{residency}: the keep admits");
        let rec = Recorder::start();
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            4,
            "{residency}: count"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(4)),
            1,
            "{residency}: listed"
        );
        assert_eq!(probe_rows(store, &probe).await, want, "{residency}: rows");
    }
}

/// A subject's run bound to a graph lists an object set within that graph
/// alone: of nodes 5, 500 and 2,500, only node 5's two rows lie in `g1`.
#[tokio::test]
async fn a_graph_bound_subject_run_lists_only_its_graph() {
    if !locate_enabled() {
        return;
    }
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let (s, g) = (code(store, "hub1").await, code(store, "g1").await);
            let pattern = CodePattern::new(Some(s), None, None, Some(g));
            let nodes = node_codes(store, [5, 500, 2500]).await;
            let keeps = [(QuadColumn::O, Keep::set(nodes))];
            let probe = kept(pattern, &keeps);
            let want = brute(store, pattern, &keeps).await;
            assert_eq!(want.len(), 2, "{what}: the keep admits");
            let rec = Recorder::start();
            assert_eq!(store.count_probe(&probe).await.unwrap(), 2, "{what}: count");
            assert_eq!(probe_rows(store, &probe).await, want, "{what}: rows");
            assert!(listed_and_tested(&rec).0 >= 1, "{what}: listed");
        }
    }
}

/// A subject's run narrowed to one predicate by the keep's search lists an
/// object set only within the rows that search left: three of the six
/// rows the objects hold in the subject's run.
#[tokio::test]
async fn a_subject_run_narrowed_to_a_predicate_lists_within_it() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    if !locate_enabled() {
        return;
    }
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let pattern = CodePattern::new(Some(code(store, "hub1").await), None, None, None);
            let nodes = node_codes(store, [5, 500, 2500]).await;
            let keeps = [
                (QuadColumn::P, Keep::set([code(store, "link").await])),
                (QuadColumn::O, Keep::set(nodes)),
            ];
            let probe = kept(pattern, &keeps);
            let want = brute(store, pattern, &keeps).await;
            assert_eq!(want.len(), 3, "{what}: the keeps admit");
            let rec = Recorder::start();
            assert_eq!(store.count_probe(&probe).await.unwrap(), 3, "{what}: count");
            assert_eq!(probe_rows(store, &probe).await, want, "{what}: rows");
            assert!(listed_and_tested(&rec).0 >= 1, "{what}: listed");
        }
    }
}

/// `Class`'s `index:ospg` run narrowed to two subjects by the keep's
/// search tests its predicate set: a copy's run of the predicate would
/// bring back rows outside the narrowed positions.
#[tokio::test]
async fn an_object_run_narrowed_by_subject_tests_its_predicate_set() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let pattern = CodePattern::new(None, None, Some(code(store, "Class").await), None);
        let (hub0, hub2) = (code(store, "hub0").await, code(store, "hub2").await);
        let keeps = [
            (QuadColumn::S, Keep::range(hub0..hub2)),
            (QuadColumn::P, Keep::set([code(store, "likes").await])),
        ];
        let probe = kept(pattern, &keeps);
        let want = brute(store, pattern, &keeps).await;
        assert_eq!(want.len(), 2, "{residency}: the keeps admit");
        let rec = Recorder::start();
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            2,
            "{residency}: count"
        );
        assert_eq!(probe_rows(store, &probe).await, want, "{residency}: rows");
        assert_eq!(listed_and_tested(&rec).0, 0, "{residency}: listed");
    }
}

/// A set of every node, 3,000 codes for a run of 6,001 rows, costs more
/// listed than tested: the run tests it.
#[tokio::test]
async fn a_dense_object_set_is_tested() {
    if !locate_enabled() {
        return;
    }
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let pattern = CodePattern::new(Some(code(store, "hub1").await), None, None, None);
            let nodes = node_codes(store, 0..3_000).await;
            let keeps = [(QuadColumn::O, Keep::set(nodes))];
            let probe = kept(pattern, &keeps);
            let rec = Recorder::start();
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                6_000,
                "{what}: count"
            );
            assert_eq!(listed_and_tested(&rec).0, 0, "{what}: listed");
            assert_eq!(
                rec.count(&Event::LocatedKeepTested(6_001)),
                1,
                "{what}: tested"
            );
        }
    }
}

/// Over a base not in global `(s, p, o, g)` order, `Class`'s `index:ospg`
/// run tests its predicate set: its order is not the row ids', which a
/// listing's rows follow.
#[tokio::test]
async fn a_predicate_set_on_an_unsorted_base_is_tested() {
    if !locate_enabled() {
        return;
    }
    let index = Some(IndexType::SecondaryByCopy);
    let (_dir, path) = write_unsorted_store(&hub_quads(), 7, index).await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    for (residency, store) in &stores {
        let pattern = CodePattern::new(None, None, Some(code(store, "Class").await), None);
        let keeps = [(QuadColumn::P, Keep::set([code(store, "likes").await]))];
        let probe = kept(pattern, &keeps);
        let want = brute(store, pattern, &keeps).await;
        let rec = Recorder::start();
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            4,
            "{residency}: count"
        );
        assert_eq!(probe_rows(store, &probe).await, want, "{residency}: rows");
        assert_eq!(listed_and_tested(&rec).0, 0, "{residency}: listed");
    }
}

/// A window of a subject's run kept to 40 objects is the first rows the
/// keep admits, whichever way the run reads them.
#[tokio::test]
async fn a_window_of_a_listed_subject_run_is_its_first_rows() {
    if !locate_enabled() {
        return;
    }
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let pattern = CodePattern::new(Some(code(store, "hub1").await), None, None, None);
            let nodes = node_codes(store, 0..40).await;
            let keeps = [(QuadColumn::O, Keep::set(nodes))];
            let window = kept(pattern, &keeps).window(0, Some(10));
            let want = brute(store, pattern, &keeps).await;
            assert_eq!(probe_rows(store, &window).await, want[..10], "{what}");
        }
    }
}

/// `Class`'s view, served by `index:ospg` (sorted by `s`, `p` behind it),
/// kept to one predicate: listed from `index:posg`, its code's run narrowed
/// to `Class`, the kept view the four rows' view on the base, in base
/// order, unserved.
#[tokio::test]
async fn a_served_object_view_lists_a_predicate_set() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    let class = Term::NamedNode(iri("Class"));
    for (residency, store) in &stores {
        let view = matched_view(store, None, None, Some(&class), None).await;
        assert!(served_component(&view).is_some(), "{residency}: served");
        let keep = Keep::set([code(store, "likes").await]);
        let want = admitted(&row_list(&view).await, &[(QuadColumn::P, keep.clone())]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(4)),
            1,
            "{residency}: listed"
        );
        assert_eq!(served_component(&kept), None, "{residency}: unserved");
        assert_eq!(kept.size().await.unwrap(), 4, "{residency}: size");
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// `Class`'s view, served by `index:ospg`, kept to a range of six codes on
/// `p` (the four hubs, `likes` and `link`): listed by its codes from
/// `index:posg`, each code's run narrowed to `Class`, as a set is; the kept
/// view the four rows' view on the base, in base order, unserved.
#[tokio::test]
async fn a_served_object_view_lists_a_predicate_range() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    let class = Term::NamedNode(iri("Class"));
    for (residency, store) in &stores {
        let view = matched_view(store, None, None, Some(&class), None).await;
        assert!(served_component(&view).is_some(), "{residency}: served");
        let keep = Keep::range(code(store, "hub0").await..code(store, "link").await + 1);
        let want = admitted(&row_list(&view).await, &[(QuadColumn::P, keep.clone())]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(4)),
            1,
            "{residency}: listed"
        );
        assert_eq!(served_component(&kept), None, "{residency}: unserved");
        assert_eq!(kept.size().await.unwrap(), 4, "{residency}: size");
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// The same view and range, a code's search forced to cost 2,000 rows: the
/// six codes cost 12,000, past the view's 3,004 rows and a served pass's
/// 8,192 more, so the range lists as its slice of `index:posg`, two
/// searches, its 12,004 rows (`likes`' 4, `link`'s 12,000) checked in place
/// for `Class`, the pin the served view's listing must still cover.
#[tokio::test]
async fn a_served_views_wide_range_lists_its_slice_checking_its_pins() {
    if !locate_enabled() {
        return;
    }
    let _costs = ForcedViewListingRows::set((2_000, 0));
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    let class = Term::NamedNode(iri("Class"));
    for (residency, store) in &stores {
        let view = matched_view(store, None, None, Some(&class), None).await;
        assert!(served_component(&view).is_some(), "{residency}: served");
        let keep = Keep::range(code(store, "hub0").await..code(store, "link").await + 1);
        let want = admitted(&row_list(&view).await, &[(QuadColumn::P, keep.clone())]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(12_004)),
            1,
            "{residency}: the slice listed"
        );
        assert_eq!(served_component(&kept), None, "{residency}: unserved");
        assert_eq!(kept.size().await.unwrap(), 4, "{residency}: size");
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// The same view kept to several ranges of predicates, the hubs' first
/// three codes and `likes` to `link`, a code's search forced to cost 2,000
/// rows: listed as a slice each of `index:posg`, four searches, the second
/// slice's 12,004 rows checked in place for `Class`, the four hubs' kept.
#[tokio::test]
async fn a_served_object_view_lists_several_predicate_ranges() {
    if !locate_enabled() {
        return;
    }
    let _costs = ForcedViewListingRows::set((2_000, 0));
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    let class = Term::NamedNode(iri("Class"));
    for (residency, store) in &stores {
        let view = matched_view(store, None, None, Some(&class), None).await;
        assert!(served_component(&view).is_some(), "{residency}: served");
        let (hub0, likes) = (code(store, "hub0").await, code(store, "likes").await);
        let keep = Keep::ranges([hub0..hub0 + 3, likes..code(store, "link").await + 1]);
        assert!(matches!(keep, Keep::Ranges(_)), "{residency}: {keep:?}");
        let want = admitted(&row_list(&view).await, &[(QuadColumn::P, keep.clone())]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(12_004)),
            1,
            "{residency}: the slices listed"
        );
        assert_eq!(served_component(&kept), None, "{residency}: unserved");
        assert_eq!(kept.size().await.unwrap(), 4, "{residency}: size");
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// `Class`'s view in the default graph, served by `index:ospg` with its
/// graph checked, kept to one predicate: listed from `index:posg`, the
/// four hubs' rows checked in place there for the graph, so only hub 0's
/// and hub 2's are kept.
#[tokio::test]
async fn a_graph_bound_served_object_view_lists_only_its_graph() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    let (class, graph) = (Term::NamedNode(iri("Class")), numbered_graph(0));
    for (residency, store) in &stores {
        let view = matched_view(store, None, None, Some(&class), Some(&graph)).await;
        assert!(served_component(&view).is_some(), "{residency}: served");
        let keep = Keep::set([code(store, "likes").await]);
        let want = admitted(&row_list(&view).await, &[(QuadColumn::P, keep.clone())]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        assert_eq!(listed_and_tested(&rec).0, 1, "{residency}: listed");
        assert_eq!(kept.size().await.unwrap(), 2, "{residency}: size");
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// A window of a served view covers part of the index's run, which the
/// listing does not know: its predicate set is passed over the window.
#[tokio::test]
async fn a_window_of_a_served_view_passes_its_predicate_set() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    let class = Term::NamedNode(iri("Class"));
    for (residency, store) in &stores {
        let view = matched_view(store, None, None, Some(&class), None).await;
        let window = view.window(0, 100).await.unwrap();
        let keep = Keep::set([code(store, "likes").await]);
        let want = admitted(&row_list(&window).await, &[(QuadColumn::P, keep.clone())]);
        let rec = Recorder::start();
        let kept = window.keep(QuadColumn::P, &keep).await.unwrap();
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
        assert_eq!(listed_and_tested(&rec).0, 0, "{residency}: listed");
    }
}

/// Over a base not in global `(s, p, o, g)` order, a served view's order is
/// not the row ids': its predicate set is passed.
#[tokio::test]
async fn a_served_view_on_an_unsorted_base_passes() {
    if !locate_enabled() {
        return;
    }
    let index = Some(IndexType::SecondaryByCopy);
    let (_dir, path) = write_unsorted_store(&hub_quads(), 7, index).await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    let class = Term::NamedNode(iri("Class"));
    for (residency, store) in &stores {
        let view = matched_view(store, None, None, Some(&class), None).await;
        let keep = Keep::set([code(store, "likes").await]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        assert_eq!(kept.size().await.unwrap(), 4, "{residency}: size");
        assert_eq!(listed_and_tested(&rec).0, 0, "{residency}: listed");
    }
}

/// A served view whose listing declines once its codes' runs are searched
/// (each row listed forced to cost more than any pass) reads none of the
/// view's rows first: the keep waits for a pass, the graph-bound run
/// neither graph checked nor located.
#[tokio::test]
async fn a_served_view_whose_listing_declines_reads_none_of_its_rows() {
    if !locate_enabled() {
        return;
    }
    // Zone maps on: an in-memory run bound to a graph is served only so.
    let _zones = crate::store::test_hooks::ForcedZones::set(true);
    let _costs = ForcedViewListingRows::set((0, u64::MAX));
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    let (class, graph) = (Term::NamedNode(iri("Class")), numbered_graph(0));
    for (residency, store) in &stores {
        let view = matched_view(store, None, None, Some(&class), Some(&graph)).await;
        assert!(served_component(&view).is_some(), "{residency}: served");
        let keep = Keep::set([code(store, "likes").await]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        assert_eq!(rec.count(&Event::KeepPending), 1, "{residency}: waits");
        let read = rec.count_where(|event| {
            matches!(
                event,
                Event::ComponentChecked(_) | Event::ServedRunLocated | Event::ServedRunPiece(_)
            )
        });
        assert_eq!(read, 0, "{residency}: no row read");
        let fresh = matched_view(store, None, None, Some(&class), Some(&graph)).await;
        let want = admitted(&row_list(&fresh).await, &[(QuadColumn::P, keep.clone())]);
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// The index kinds an unserved view's listing reads: copies and references.
const INDEXES: [IndexType; 2] = [IndexType::SecondaryByCopy, IndexType::SecondaryByReference];

/// `view` kept by `keeps` in order: the kept view, the unkept view's rows
/// `keeps` admit, and how many listings keeping it saw.
async fn kept_view(
    view: &VortexRdfStore,
    keeps: &[(QuadColumn, Keep)],
) -> (VortexRdfStore, Vec<[TermCode; 4]>, usize) {
    let want = admitted(&row_list(view).await, keeps);
    let rec = Recorder::start();
    let kept = view.keep_many(keeps).await.unwrap();
    (kept, want, listed_and_tested(&rec).0)
}

/// Nodes 500 to 599 and 800 to 899 kept as objects, as two ranges of their
/// codes.
async fn two_node_ranges(store: &VortexRdfStore) -> Keep {
    let nodes = node_codes(store, [500, 600, 800, 900]).await;
    assert_eq!(nodes[3] - nodes[0], 400, "the nodes' codes");
    let keep = Keep::ranges([nodes[0]..nodes[1], nodes[2]..nodes[3]]);
    assert!(matches!(keep, Keep::Ranges(_)), "{keep:?}");
    keep
}

/// Nodes 5, 500 and 2,500 kept as objects.
async fn three_nodes(store: &VortexRdfStore) -> [(QuadColumn, Keep); 1] {
    [(
        QuadColumn::O,
        Keep::set(node_codes(store, [5, 500, 2_500]).await),
    )]
}

/// `<hub1>`'s view, a run of the base sorted by `p`, kept to three nodes as
/// objects: listed from `index:ospg` or `index:ref-o`, each node's run cut
/// to the hub's rows, merged by row id.
#[tokio::test]
async fn a_subject_view_lists_an_object_set() {
    if !locate_enabled() {
        return;
    }
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, Some(&hub(1)), None, None, None).await;
            let (kept, want, listed) = kept_view(&view, &three_nodes(store).await).await;
            assert_eq!(listed, 1, "{what}: listed");
            assert_eq!(kept.size().await.unwrap(), 6, "{what}: size");
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
        }
    }
}

/// `<hub1>`'s view kept to a range of four nodes as objects: listed by its
/// codes from `index:ospg` or `index:ref-o`, each node's run cut to the
/// hub's rows, as a set is.
#[tokio::test]
async fn a_subject_view_lists_an_object_range() {
    if !locate_enabled() {
        return;
    }
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, Some(&hub(1)), None, None, None).await;
            let nodes = node_codes(store, [500, 504]).await;
            let keeps = [(QuadColumn::O, Keep::range(nodes[0]..nodes[1]))];
            let (kept, want, listed) = kept_view(&view, &keeps).await;
            assert_eq!(listed, 1, "{what}: listed");
            assert_eq!(kept.size().await.unwrap(), 8, "{what}: size");
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
        }
    }
}

/// `<hub1>`'s view kept to a range of 200 nodes as objects, a code's search
/// forced to cost 100 rows and a row listed one: the codes cost 20,000,
/// past the view's 6,001 rows and an unserved pass's fixed rows, the slice
/// 200 + 1,600 (every hub's rows of the nodes), its rows outside the view
/// dropped as read: 400 kept.
#[tokio::test]
async fn a_subject_views_wide_range_lists_its_slice() {
    if !locate_enabled() {
        return;
    }
    let _costs = ForcedViewListingRows::set((100, 1));
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, Some(&hub(1)), None, None, None).await;
            let nodes = node_codes(store, [500, 700]).await;
            let keeps = [(QuadColumn::O, Keep::range(nodes[0]..nodes[1]))];
            let want = admitted(&row_list(&view).await, &keeps);
            let rec = Recorder::start();
            let kept = view.keep_many(&keeps).await.unwrap();
            assert_eq!(
                rec.count(&Event::LocatedKeepListed(1_600)),
                1,
                "{what}: the slice listed"
            );
            assert_eq!(kept.size().await.unwrap(), 400, "{what}: size");
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
        }
    }
}

/// `<hub1>`'s view kept to two ranges of 100 nodes as objects: listed as a
/// slice each, two searches a slice, every hub's 1,600 rows of the nodes,
/// those outside the view dropped as read: 400 kept. A code's search is
/// forced to cost 100 rows and a row listed one, so the slices cost 400 +
/// 1,600, under the view's 6,001 rows: weighed as of four searches, before
/// the first and after each slice.
#[tokio::test]
async fn a_subject_view_lists_several_object_ranges_a_slice_each() {
    use crate::store::query::planner::Question;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedViewListingRows::set((100, 1));
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, Some(&hub(1)), None, None, None).await;
            let keeps = [(QuadColumn::O, two_node_ranges(store).await)];
            let want = admitted(&row_list(&view).await, &keeps);
            let rec = Recorder::start();
            let kept = view.keep_many(&keeps).await.unwrap();
            assert_eq!(
                rec.count(&Event::LocatedKeepListed(1_600)),
                1,
                "{what}: the slices listed"
            );
            let asked = rec.picked(|event| match event {
                Event::Planned {
                    question:
                        Question::ViewListing {
                            codes, searched, ..
                        },
                    ..
                } => Some((*codes, *searched)),
                _ => None,
            });
            assert_eq!(asked, [(4, 0), (4, 2), (4, 4)], "{what}: the question");
            assert_eq!(kept.size().await.unwrap(), 400, "{what}: size");
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
        }
    }
}

/// The whole store kept to three nodes as objects: their runs listed whole,
/// there being no rows outside the view to cut them to. A store without
/// indexes passes.
#[tokio::test]
async fn a_whole_store_view_lists_an_object_set() {
    if !locate_enabled() {
        return;
    }
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, None, None, None, None).await;
            let (kept, want, listed) = kept_view(&view, &three_nodes(store).await).await;
            assert_eq!(listed, 1, "{what}: listed");
            assert_eq!(kept.size().await.unwrap(), 24, "{what}: size");
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
        }
    }
    let (_dir, stores) = residencies(&hub_quads(), LayoutStrategy::Dictionary, vec![]).await;
    for (residency, store) in &stores {
        let view = matched_view(store, None, None, None, None).await;
        let (kept, want, listed) = kept_view(&view, &three_nodes(store).await).await;
        assert_eq!(listed, 0, "no index, {residency}: listed");
        assert_eq!(
            kept.size().await.unwrap(),
            24,
            "no index, {residency}: size"
        );
        assert_eq!(row_list(&kept).await, want, "no index, {residency}: rows");
    }
}

/// Graph `g1`'s view kept to three nodes as objects: listed, the view's
/// graph test run over the listed rows, so only node 5's eight rows (node
/// `j`'s rows lie in graph `j % 2`) are kept.
#[tokio::test]
async fn a_graph_view_lists_an_object_set() {
    if !locate_enabled() {
        return;
    }
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, None, None, None, Some(&numbered_graph(1))).await;
            let (kept, want, listed) = kept_view(&view, &three_nodes(store).await).await;
            assert_eq!(listed, 1, "{what}: listed");
            assert_eq!(kept.size().await.unwrap(), 8, "{what}: size");
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
        }
    }
}

/// The whole store kept to all 3,000 nodes, 24,000 of its 27,004 rows:
/// searching 3,000 runs costs more than the pass, which tests them.
#[tokio::test]
async fn a_large_object_set_passes() {
    if !locate_enabled() {
        return;
    }
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, None, None, None, None).await;
            let keeps = [(QuadColumn::O, Keep::set(node_codes(store, 0..3_000).await))];
            let (kept, want, listed) = kept_view(&view, &keeps).await;
            assert_eq!(listed, 0, "{what}: listed");
            assert_eq!(kept.size().await.unwrap(), 24_000, "{what}: size");
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
        }
    }
}

/// A subject's view of 20 rows, held in memory, under two predicates, so
/// its objects are in no order over its run and no search of the run
/// answers. Kept to 30 nodes as objects, its 20 among them, 30 searches
/// cost more than the pass over its rows, whose fixed cost, an unserved
/// pass's, is under a served pass's, so it passes; kept to 4 of its nodes,
/// it lists them. (On file, its 20 rows are read point by point before
/// either.)
#[tokio::test]
async fn a_small_views_large_set_passes() {
    if !locate_enabled() {
        return;
    }
    let small = iri_subject("small");
    let mut quads = hub_quads();
    for j in 0..20 {
        let object = Term::NamedNode(iri(&format!("node{j:04}")));
        let predicate = if j % 2 == 0 { "link" } else { "tag" };
        quads.push(Quad::new(
            small.clone(),
            iri(predicate),
            object,
            numbered_graph(0),
        ));
    }
    for index in INDEXES {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![index]).await;
        for (residency, store) in &stores[..2] {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, Some(&small), None, None, None).await;
            let thirty = [(QuadColumn::O, Keep::set(node_codes(store, 0..30).await))];
            let (kept, want, listed) = kept_view(&view, &thirty).await;
            assert_eq!(listed, 0, "{what}: 30 listed");
            assert_eq!(kept.size().await.unwrap(), 20, "{what}: 30 size");
            assert_eq!(row_list(&kept).await, want, "{what}: 30 rows");
            let four = [(
                QuadColumn::O,
                Keep::set(node_codes(store, [0, 5, 10, 15]).await),
            )];
            let (kept, want, listed) = kept_view(&view, &four).await;
            assert_eq!(listed, 1, "{what}: 4 listed");
            assert_eq!(kept.size().await.unwrap(), 4, "{what}: 4 size");
            assert_eq!(row_list(&kept).await, want, "{what}: 4 rows");
        }
    }
}

/// `link`'s view of a by-reference store, a run of `index:ref-p` whose ids
/// the match leaves unread, kept on `o`: the keep waits, unlisted, for a
/// read to run it on the pattern's located run (#304).
#[tokio::test]
async fn a_by_reference_view_keeps_its_runs_path() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = hub_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let view = matched_view(store, None, Some(&iri("link")), None, None).await;
        let keeps = three_nodes(store).await;
        let want = admitted(&row_list(&view).await, &keeps);
        let rec = Recorder::start();
        let kept = view.keep_many(&keeps).await.unwrap();
        assert_eq!(rec.count(&Event::KeepPending), 1, "{residency}: waits");
        assert_eq!(listed_and_tested(&rec).0, 0, "{residency}: listed");
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// The whole store kept to hubs 0 and 2, located in the base, then to three
/// nodes as objects: listed within the first to the last of the two hubs'
/// rows, which hold hub 1's between them, and intersected with the two
/// hubs' rows, which leaves out hub 1's six.
#[tokio::test]
async fn a_listed_keep_follows_a_located_subject_keep() {
    if !locate_enabled() {
        return;
    }
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, None, None, None, None).await;
            let hubs = Keep::set([code(store, "hub0").await, code(store, "hub2").await]);
            let [nodes] = three_nodes(store).await;
            let keeps = [(QuadColumn::S, hubs), nodes];
            let (kept, want, listed) = kept_view(&view, &keeps).await;
            assert_eq!(listed, 1, "{what}: listed");
            assert_eq!(kept.size().await.unwrap(), 12, "{what}: size");
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
        }
    }
}

/// `<hub1>`'s view, past the 4,096 rows a file view reads point by point,
/// kept to `likes`: the view is a run of the base that `p` orders, so the
/// keep is a binary search inside it, on file as in memory, and nothing is
/// listed: it keeps hub 1's row alone, the first of its run.
#[tokio::test]
async fn a_predicate_set_on_a_subject_view_is_searched_within_its_run() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let view = matched_view(store, Some(&hub(1)), None, None, None).await;
        let likes = [(QuadColumn::P, Keep::set([code(store, "likes").await]))];
        let want = admitted(&row_list(&view).await, &likes);
        let rec = Recorder::start();
        let kept = view.keep_many(&likes).await.unwrap();
        assert_eq!(rec.count(&Event::SortedRunKeep), 1, "{residency}: searched");
        assert_eq!(listed_and_tested(&rec).0, 0, "{residency}: listed");
        drop(rec);
        assert_eq!(kept.size().await.unwrap(), 1, "{residency}: size");
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// A window of every row over hub 0's last 3,000 rows and hub 1's first
/// 3,001, past the 4,096 rows a file view reads point by point, kept to
/// `likes`: two subjects' rows are no run that `p` orders, so the keep is
/// listed from `index:posg`, whose run of `likes` (one row per hub) does not
/// ascend by row id past the predicate, so each of its rows is checked
/// against the window's first to last row, which keeps hub 1's alone, the
/// first row of its run.
#[tokio::test]
async fn a_predicate_set_on_a_window_of_two_subjects_lists_within_it() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = hub_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let view = matched_view(store, None, None, None, None).await;
        let window = view.window(3_000, 6_001).await.unwrap();
        let likes = [(QuadColumn::P, Keep::set([code(store, "likes").await]))];
        let (kept, want, listed) = kept_view(&window, &likes).await;
        assert_eq!(listed, 1, "{residency}: listed");
        assert_eq!(kept.size().await.unwrap(), 1, "{residency}: size");
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// A window of `<hub1>`'s view, rows 10 to 5,010 of its run (more than the
/// 4,096 a file view reads point by point), kept to three nodes: listed
/// within the window, which leaves out node 5's `link` row (run row 6) and
/// node 2,500's `tag` row (run row 5,501).
#[tokio::test]
async fn a_window_of_a_subject_view_lists_within_it() {
    if !locate_enabled() {
        return;
    }
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, Some(&hub(1)), None, None, None).await;
            let window = view.window(10, 5_000).await.unwrap();
            let (kept, want, listed) = kept_view(&window, &three_nodes(store).await).await;
            assert_eq!(listed, 1, "{what}: listed");
            assert_eq!(kept.size().await.unwrap(), 4, "{what}: size");
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
        }
    }
}

/// A set built as `Keep::Set` straight from a buffer that repeats a code
/// (`Keep::from` folds repeats) lists each row once.
#[tokio::test]
async fn a_repeated_code_lists_its_rows_once() {
    if !locate_enabled() {
        return;
    }
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let view = matched_view(store, None, None, None, None).await;
            let codes = node_codes(store, [5, 5, 500]).await;
            let keeps = [(QuadColumn::O, Keep::Set(Buffer::from(codes)))];
            let (kept, want, listed) = kept_view(&view, &keeps).await;
            assert_eq!(listed, 1, "{what}: listed");
            assert_eq!(kept.size().await.unwrap(), 16, "{what}: size");
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
        }
    }
}

/// A set built as `Keep::Set` straight from a buffer that repeats each of
/// its 20 nodes projects the rows its listing lists, from the 16th of its
/// codes searched, as the set without the repeats does: priced at 160 rows
/// a row listed and nothing a code, both project their 20 nodes' 160 rows,
/// 25,600 rows, within the whole view's 27,004 and the pass's fixed cost,
/// and list. Its 16 nodes searched taken for 16 of its 40 codes would
/// project 320 rows, 51,200, and pass.
#[tokio::test]
async fn a_set_with_repeats_projects_its_listing_as_without_them() {
    if !locate_enabled() {
        return;
    }
    let _costs = ForcedViewListingRows::set((0, 160));
    for index in INDEXES {
        let (_dir, stores) = hub_stores(index).await;
        for (residency, store) in &stores {
            let view = matched_view(store, None, None, None, None).await;
            let codes = node_codes(store, 0..20).await;
            let twice: Vec<TermCode> = codes.iter().flat_map(|&code| [code, code]).collect();
            let sets = [
                ("unique", Keep::set(codes)),
                ("repeated", Keep::Set(Buffer::from(twice))),
            ];
            for (set, keep) in sets {
                let what = format!("{index:?}, {residency}, {set}");
                let (kept, want, listed) = kept_view(&view, &[(QuadColumn::O, keep)]).await;
                assert_eq!(listed, 1, "{what}: listed");
                assert_eq!(kept.size().await.unwrap(), 160, "{what}: size");
                assert_eq!(row_list(&kept).await, want, "{what}: rows");
            }
        }
    }
}

/// The hub benches' store (`hub_file` in `benches/benchmark.rs`): 16 hubs,
/// each linking and tagging the same 4,000 objects, 128,000 quads, a hub's
/// 8,000 rows in the base sorted by predicate, then object.
pub(super) fn bench_hub_quads() -> Vec<Quad> {
    let mut quads = Vec::with_capacity(128_000);
    for h in 0..16 {
        for predicate in ["hubs/link", "hubs/tag"] {
            for j in 0..4_000 {
                quads.push(Quad::new(
                    iri_subject(&format!("hubs/hub{h:02}")),
                    iri(predicate),
                    Term::NamedNode(iri(&format!("hubs/o{j:04}"))),
                    GraphName::DefaultGraph,
                ));
            }
        }
    }
    quads
}

/// The other-order benches' keep in `store`: eight of the 4,000 objects,
/// spread over them (`o{j * 500}`).
async fn bench_objects(store: &VortexRdfStore) -> Keep {
    let mut codes = Vec::new();
    for j in 0..8 {
        codes.push(code(store, &format!("hubs/o{:04}", j * 500)).await);
    }
    Keep::set(codes)
}

/// The other-order benches' reads (`probe_keep_other_order_count`,
/// `view_keep_other_order_count` and `view_keep_every_row_listed_count` in
/// `benches/benchmark.rs`) list their set under the measured costs, the
/// path the benches mean to time, which they cannot see: over 16 hubs each
/// linking and tagging the same 4,000 objects, `<hub03> ? ? ?` kept to eight
/// of them, probed and as a view, lists their 16 rows from `index:ospg`
/// rather than testing the hub's 8,000, as the range of eight consecutive
/// ones does for `probe_keep_range_other_order_count`, by their codes, and
/// every row kept to them lists their 256 rows from `index:ref-o` rather
/// than passing over 128,000.
#[tokio::test]
async fn the_other_order_benches_list() {
    if !locate_enabled() {
        return;
    }
    let quads = bench_hub_quads();
    let copy = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, copy).await;
    for (residency, store) in &stores {
        let keep = bench_objects(store).await;
        let hub = code(store, "hubs/hub03").await;
        let probe = Probe::from(CodePattern::new(Some(hub), None, None, None))
            .keep(QuadColumn::O, keep.clone());
        let rec = Recorder::start();
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            16,
            "{residency}: the probe's count"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(16)),
            1,
            "{residency}: the probe lists"
        );
        drop(rec);
        let hub = iri_subject("hubs/hub03");
        let view = store
            .match_pattern(Some(&hub), None, None, None)
            .await
            .unwrap();
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(
            kept.size().await.unwrap(),
            16,
            "{residency}: the view's count"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(16)),
            1,
            "{residency}: the view lists"
        );
        drop(rec);
        let lo = code(store, "hubs/o0000").await;
        let hi = code(store, "hubs/o0008").await;
        assert_eq!(hi - lo, 8, "{residency}: eight objects' codes");
        let hub = code(store, "hubs/hub03").await;
        let probe = Probe::from(CodePattern::new(Some(hub), None, None, None))
            .keep(QuadColumn::O, Keep::range(lo..hi));
        let rec = Recorder::start();
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            16,
            "{residency}: the range's count"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(16)),
            1,
            "{residency}: the range lists by its codes, not its slice's 256 rows"
        );
    }
    let reference = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, reference).await;
    for (residency, store) in &stores {
        let keep = bench_objects(store).await;
        let every = store.match_pattern(None, None, None, None).await.unwrap();
        let rec = Recorder::start();
        let kept = every.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(
            kept.size().await.unwrap(),
            256,
            "{residency}: every row's count"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(256)),
            1,
            "{residency}: every row lists"
        );
    }
}
