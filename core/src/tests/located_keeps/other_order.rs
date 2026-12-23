//! A set keep on `p` or `o` that a run neither pins nor searches, read from
//! that slot's own index (a copy whose key leads with the slot, else the
//! slot's reference index) and merged by row id, wherever that costs less
//! than the test it replaces: its rows and count are the test's, in base
//! order. A run a search narrowed lists only within its rows, a dense set
//! is tested, and an `index:ospg` run over a base not in global order is
//! tested, since its order is not the row ids'.

use super::*;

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

/// `pattern`'s probe with `keeps`.
fn kept(pattern: CodePattern, keeps: &[(QuadColumn, Keep)]) -> Probe {
    keeps
        .iter()
        .fold(Probe::from(pattern), |probe, (column, keep)| {
            probe.keep(*column, keep.clone())
        })
}

/// The rows of `pattern`'s unkept probe that `keeps` admit, in their order.
async fn brute(
    store: &VortexRdfStore,
    pattern: CodePattern,
    keeps: &[(QuadColumn, Keep)],
) -> Vec<[TermCode; 4]> {
    admitted(&probe_rows(store, &Probe::from(pattern)).await, keeps)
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

/// `Class`'s run over `index:ospg`, sorted by `s`, lists a set of one
/// predicate from `index:posg`, its code's run narrowed to `Class` by
/// binary search: the four hubs' rows, in base order.
#[tokio::test]
async fn an_object_run_lists_a_predicate_set_from_its_copy() {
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
