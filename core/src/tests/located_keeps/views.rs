//! A by-reference view's keeps read through the located run of its pattern,
//! as a probe's are: a keep on a slot the pattern binds is decided by the
//! bound code when called; one on another of `p`, `o` or `g` waits, its run's
//! ids unread, but on a file run few enough rows to read point by point; a
//! read of every row lists a set on the other reference slot from that slot's
//! own index and keeps the pass over the run's ids where the run would test a
//! keep at every row.

use super::*;

/// The tree's `(? sub ?)` view of `store`, a by-reference run whose ids the
/// match left unread, beside `sub`'s code.
async fn sub_view(store: &VortexRdfStore, residency: &str) -> (VortexRdfStore, TermCode) {
    let view = matched_view(store, None, Some(&iri("sub")), None, None).await;
    assert!(
        selection_pending(&view),
        "{residency}: the run's ids unread"
    );
    assert_eq!(served_component(&view), None, "{residency}: unserved");
    (view, code_of(store, "<http://example.org/sub>").await)
}

/// The pending ids `rec` saw read: the rows of every `IdsSorted`.
fn ids_read(rec: &Recorder) -> usize {
    rec.rows(|e| match e {
        Event::IdsSorted(rows) => Some(*rows),
        _ => None,
    })
}

/// The rows of the located run's blocks `rec` saw read.
fn blocks_read(rec: &Recorder) -> u64 {
    rec.rows(|e| match e {
        Event::LocatedBlock(rows) => Some(*rows),
        _ => None,
    })
}

/// A range on the object, the parents `n0000` to `n0099`, whose 500
/// children are one slice of `index:ref-o`: two searches list them where
/// that costs less than the run's test.
async fn children_range(store: &VortexRdfStore) -> Keep {
    let lo = code_of(store, "<http://example.org/n0000>").await;
    let hi = code_of(store, "<http://example.org/n0100>").await;
    Keep::range(lo..hi)
}

/// The eight parents spread over the tree (`n{i * 500}`) whose 40 children
/// the listed-keep benches keep.
async fn parents(store: &VortexRdfStore) -> Keep {
    let mut codes = Vec::new();
    for i in 0..8 {
        let spelling = format!("<http://example.org/n{:04}>", i * 500);
        codes.push(code_of(store, &spelling).await);
    }
    Keep::set(codes)
}

/// `store`'s rows of `sub` that `keeps` admit, in base order: read off the
/// base, never off the view, whose ids the read would leave read.
async fn kept_sub_rows(
    store: &VortexRdfStore,
    sub: TermCode,
    keeps: &[(QuadColumn, Keep)],
) -> Vec<[TermCode; 4]> {
    let mut all = vec![(QuadColumn::P, Keep::set([sub]))];
    all.extend(keeps.iter().cloned());
    admitted(&row_list(store).await, &all)
}

/// The listed-keep view benches' read (`view_keep_listed_*` in
/// `benches/benchmark.rs`) lists its set, as the probe's does
/// (`the_listed_keep_benches_list`): `(? sub ?)` over a tree of 20,000
/// nodes by reference, kept to the 40 children of eight parents, waits with
/// none of its run's 19,999 ids read, and its count and rows search the
/// eight codes in `index:ref-o` and list their 40 rows, once for both.
#[tokio::test]
async fn the_listed_keep_view_benches_list() {
    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let (view, sub) = sub_view(store, residency).await;
        let keep = parents(store).await;
        let want = kept_sub_rows(store, sub, &[(QuadColumn::O, keep.clone())]).await;
        assert_eq!(want.len(), 40, "{residency}: five children a parent");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(
            (ids_read(&rec), rec.count(&Event::KeepPending)),
            (0, 1),
            "{residency}: the keep waits, no id read"
        );
        assert_eq!(kept.size().await.unwrap(), 40, "{residency}: count");
        assert_eq!(row_list(&kept).await, want, "{residency}: base order");
        assert_eq!(
            rec.count(&Event::PendingKeepsLocated(40)),
            1,
            "{residency}: one located run, cached"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(40)),
            1,
            "{residency}: listed"
        );
        assert_eq!(
            rec.count(&Event::ReferenceSearched { slot: 2 }),
            8,
            "{residency}: eight searches of index:ref-o"
        );
        assert_eq!(
            ids_read(&rec),
            0,
            "{residency}: none of the run's 19,999 ids read"
        );
        drop(rec);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        let window = kept.window(0, 64).await.unwrap();
        assert_eq!(row_list(&window).await, want, "{residency}: window");
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(40)),
            1,
            "{residency}: the window listed"
        );
        assert_eq!(
            rec.count(&Event::ReferenceSearched { slot: 2 }),
            8,
            "{residency}: the window's eight searches"
        );
        assert_eq!(ids_read(&rec), 0, "{residency}: the window read no id");
    }
}

/// The listed-range view bench's read (`view_keep_range_listed_count` in
/// `benches/benchmark.rs`) lists its range, as the probe's does
/// (`the_listed_range_benches_list`): `(? sub ?)` over a tree of 20,000
/// nodes by reference, kept to the 40 children of the parents `n0000` to
/// `n0007`, waits with none of its run's 19,999 ids read, and its count and
/// rows search the range's slice of `index:ref-o` and list its 40 rows,
/// once for both; a window lists them too.
#[tokio::test]
async fn the_listed_range_view_bench_lists() {
    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let (view, sub) = sub_view(store, residency).await;
        let lo = code_of(store, "<http://example.org/n0000>").await;
        let hi = code_of(store, "<http://example.org/n0008>").await;
        let keep = Keep::range(lo..hi);
        let want = kept_sub_rows(store, sub, &[(QuadColumn::O, keep.clone())]).await;
        assert_eq!(want.len(), 40, "{residency}: five children a parent");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(
            (ids_read(&rec), rec.count(&Event::KeepPending)),
            (0, 1),
            "{residency}: the keep waits, no id read"
        );
        assert_eq!(kept.size().await.unwrap(), 40, "{residency}: count");
        assert_eq!(row_list(&kept).await, want, "{residency}: base order");
        assert_eq!(
            rec.count(&Event::PendingKeepsLocated(40)),
            1,
            "{residency}: one located run, cached"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(40)),
            1,
            "{residency}: listed"
        );
        assert_eq!(
            rec.count(&Event::ReferenceSearched { slot: 2 }),
            2,
            "{residency}: the slice's two searches of index:ref-o"
        );
        assert_eq!(
            ids_read(&rec),
            0,
            "{residency}: none of the run's 19,999 ids read"
        );
        drop(rec);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        let window = kept.window(0, 64).await.unwrap();
        assert_eq!(row_list(&window).await, want, "{residency}: window");
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(40)),
            1,
            "{residency}: the window listed"
        );
        assert_eq!(
            rec.count(&Event::ReferenceSearched { slot: 2 }),
            2,
            "{residency}: the window's two searches"
        );
        assert_eq!(ids_read(&rec), 0, "{residency}: the window read no id");
    }
}

/// A range on the object (parents `n0000` to `n0099`, their 500 children)
/// is one slice of `index:ref-o`, so a read of every row locates the run,
/// whose two searches and 500 rows cost less than its test: the keep waits
/// with none of the run's ids read, and the read lists the slice, none
/// tested.
#[tokio::test]
async fn a_by_reference_views_whole_read_lists_an_object_range() {
    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let (view, sub) = sub_view(store, residency).await;
        let keep = children_range(store).await;
        let want = kept_sub_rows(store, sub, &[(QuadColumn::O, keep.clone())]).await;
        assert_eq!(want.len(), 500, "{residency}: five children a parent");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(
            (ids_read(&rec), rec.count(&Event::KeepPending)),
            (0, 1),
            "{residency}: the keep waits, no id read"
        );
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
        assert_eq!(
            rec.count(&Event::PendingKeepsLocated(500)),
            1,
            "{residency}: the run located"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(500)),
            1,
            "{residency}: the slice listed"
        );
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::LocatedKeepTested(_))),
            0,
            "{residency}: none tested"
        );
        assert_eq!(
            ids_read(&rec),
            0,
            "{residency}: none of the run's 19,999 ids read"
        );
    }
}

/// A keep on the graph has no index of its own to list it from, so a read
/// of every row would test it at every row of the run: the read keeps the
/// pass over the run's ids, which it reads once, without locating the run
/// or arming its test, and the keep still waits with none read. `(? p1 ?)`
/// by reference over 40,000 quads in two graphs, `p1`'s 8,000 rows (past
/// what a file run reads point by point), kept to `g1`'s 4,000. (A keep on
/// `p` or `o` the run may list; one on `s` reads the run's ids when kept.)
#[tokio::test]
async fn a_by_reference_views_unlisted_whole_read_keeps_the_pass() {
    if !locate_enabled() {
        return;
    }
    let graphs = [GraphName::DefaultGraph, iri_graph("g1")];
    let quads = graph_modular_quads(40_000, 5, 5, 7, &graphs);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let view = matched_view(store, None, Some(&iri("p1")), None, None).await;
        assert!(
            selection_pending(&view),
            "{residency}: the run's ids unread"
        );
        let p1 = code_of(store, "<http://example.org/p1>").await;
        let keep = Keep::set([code_of(store, "<http://example.org/g1>").await]);
        let matches = [
            (QuadColumn::P, Keep::set([p1])),
            (QuadColumn::G, keep.clone()),
        ];
        let want = admitted(&row_list(store).await, &matches);
        assert_eq!(want.len(), 4_000, "{residency}: half of p1's rows");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::G, &keep).await.unwrap();
        assert_eq!(
            (ids_read(&rec), rec.count(&Event::KeepPending)),
            (0, 1),
            "{residency}: the keep waits, no id read"
        );
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
        assert_eq!(
            ids_read(&rec),
            8_000,
            "{residency}: the pass read the run's ids once"
        );
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_))),
            0,
            "{residency}: the run declined"
        );
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::LocatedKeepTested(_))),
            0,
            "{residency}: before its test was armed"
        );
    }
}

/// A set on the object that the run weighs and does not list, its code's
/// rows more than the run's test reads, would be tested at every row of the
/// run: a read of every row keeps the pass over the run's ids, before the
/// run's test of the set is set up. `(? p1 ?)` by reference over 40,000
/// quads, `p1`'s 1,600 rows (a run wide enough to name its pattern) kept to
/// "object 1", whose 20,000 rows no listing for 1,600 takes. Catches the
/// run building its test for a read it passes.
#[tokio::test]
async fn a_whole_read_the_run_does_not_list_passes_before_its_test() {
    if !locate_enabled() {
        return;
    }
    let quads = modular_quads(40_000, 25, 2);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let p1 = code_of(store, "<http://example.org/p1>").await;
        let keep = Keep::set([code_of(store, "\"object 1\"").await]);
        let all = [
            (QuadColumn::P, Keep::set([p1])),
            (QuadColumn::O, keep.clone()),
        ];
        let want = admitted(&row_list(store).await, &all);
        assert_eq!(want.len(), 800, "{residency}: half of p1's rows");
        let view = matched_view(store, None, Some(&iri("p1")), None, None).await;
        assert!(
            selection_pending(&view),
            "{residency}: the run's ids unread"
        );
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(
            rec.count(&Event::KeepPending),
            1,
            "{residency}: the keep waits"
        );
        assert_eq!(kept.size().await.unwrap(), 800, "{residency}: size");
        let declined = rec.count(&Event::LocatedKeepDeclined);
        let listed = rec.count_where(|e| matches!(e, Event::LocatedKeepListed(_)));
        let located = rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_)));
        assert_eq!(
            (declined, listed, located),
            (0, 0, 0),
            "{residency}: the run takes the keep, lists none, and the read passes"
        );
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::LocatedKeepTested(_))),
            0,
            "{residency}: before the run's test was set up"
        );
        assert_eq!(
            ids_read(&rec),
            1_600,
            "{residency}: the pass read the run's ids once"
        );
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// A keep on the predicate the view's pattern binds is decided by the bound
/// code when called, as a probe's is on its run: `sub` keeps the view
/// whole, its 19,999 rows, and `label` empties it, neither locating the
/// run, testing a row nor reading the view's ids.
#[tokio::test]
async fn a_keep_on_a_by_reference_views_predicate_is_decided_by_its_code() {
    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    let located = |rec: &Recorder| rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_)));
    for (residency, store) in &stores {
        let (view, sub) = sub_view(store, residency).await;
        let label = code_of(store, "<http://example.org/label>").await;
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &Keep::set([sub])).await.unwrap();
        assert_eq!(kept.size().await.unwrap(), 19_999, "{residency}: sub");
        assert_eq!(
            rec.count(&Event::KeepSettled { none: false }),
            1,
            "{residency}: sub decided by the code"
        );
        assert_eq!(located(&rec), 0, "{residency}: sub locates no run");
        assert_eq!(ids_read(&rec), 0, "{residency}: sub reads no id");
        drop(rec);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &Keep::set([label])).await.unwrap();
        assert_eq!(kept.size().await.unwrap(), 0, "{residency}: label");
        assert_eq!(
            rec.count(&Event::KeepSettled { none: true }),
            1,
            "{residency}: label decided by the code"
        );
        assert_eq!(located(&rec), 0, "{residency}: label locates no run");
        assert_eq!(ids_read(&rec), 0, "{residency}: label reads no id");
    }
}

/// Asserts that the read `rec` saw walked the run only to its 64th kept
/// row: one located run of 64 rows, its keep tested and nothing listed,
/// none of the run's ids read, and fewer rows of its blocks read than the
/// run's 19,999.
fn assert_walked_to_64(rec: &Recorder, what: &str) {
    assert_eq!(ids_read(rec), 0, "{what}: no id read");
    assert!(
        blocks_read(rec) < 19_999,
        "{what}: {} rows read",
        blocks_read(rec)
    );
    assert_eq!(
        (
            rec.count_where(|e| matches!(e, Event::LocatedKeepListed(_))),
            rec.count_where(|e| matches!(e, Event::LocatedKeepTested(_))) > 0,
        ),
        (0, true),
        "{what}: tested, nothing listed"
    );
    assert_eq!(
        rec.count(&Event::PendingKeepsLocated(64)),
        1,
        "{what}: one located run"
    );
}

/// A window or capped count of the range on the object, its listing forced
/// to cost more than the run's test, walks the run's blocks from its start
/// only until it has its rows, as a probe's window does: the first 64 of
/// the 500 children, each read on a fresh keep.
#[tokio::test]
async fn a_by_reference_views_window_walks_its_run_only_to_its_last_row() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((1 << 32, 0));
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let (view, sub) = sub_view(store, residency).await;
        let keep = children_range(store).await;
        let want = kept_sub_rows(store, sub, &[(QuadColumn::O, keep.clone())]).await;
        assert_eq!(want.len(), 500, "{residency}: five children a parent");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        let window = kept.window(0, 64).await.unwrap();
        assert_eq!(row_list(&window).await, want[..64], "{residency}: window");
        assert_walked_to_64(&rec, &format!("{residency}: window"));
        drop(rec);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(
            kept.size_capped(64).await.unwrap(),
            64,
            "{residency}: capped count"
        );
        assert_walked_to_64(&rec, &format!("{residency}: capped count"));
    }
}

/// Waiting keeps run once for the view and its clones, a capped count that
/// keeps fewer rows than its cap included: its walk went through the whole
/// run, so the 40 children it lists are the keeps' run, which a clone's
/// count and rows read.
#[tokio::test]
async fn a_capped_count_past_its_rows_runs_the_keeps_once_for_clones() {
    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let (view, sub) = sub_view(store, residency).await;
        let keep = parents(store).await;
        let want = kept_sub_rows(store, sub, &[(QuadColumn::O, keep.clone())]).await;
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(
            kept.size_capped(100).await.unwrap(),
            40,
            "{residency}: capped count"
        );
        assert_eq!(
            kept.clone().size().await.unwrap(),
            40,
            "{residency}: a clone's count"
        );
        assert_eq!(row_list(&kept.clone()).await, want, "{residency}: rows");
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_))),
            1,
            "{residency}: one located run"
        );
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::LocatedKeepListed(_))),
            1,
            "{residency}: one listing"
        );
        assert_eq!(ids_read(&rec), 0, "{residency}: no id read");
    }
}

/// A window reaching past the rows its keeps keep walks the whole run, so
/// its rows are the keeps' run, which the view's count and a clone's rows
/// read without walking it again: the range on the object, its listing
/// forced to cost more, tested at the run's rows (500 children in a window
/// of 600), and the parents' set, listed (40 children in a window of 64).
/// Catches a whole walk not kept for the view and its clones, which would
/// walk the run a second time.
#[tokio::test]
async fn a_window_past_its_rows_runs_the_keeps_once_for_clones() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let (view, sub) = sub_view(store, residency).await;
        let cases = [
            ("tested", children_range(store).await, 600),
            ("listed", parents(store).await, 64),
        ];
        for (how, keep, reach) in cases {
            let _costs = (how == "tested").then(|| ForcedListingTestRows::set((1 << 32, 0)));
            let what = format!("{residency}, {how}");
            let want = kept_sub_rows(store, sub, &[(QuadColumn::O, keep.clone())]).await;
            assert!(want.len() < reach, "{what}: the window reaches past");
            let rec = Recorder::start();
            let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
            let window = kept.window(0, reach).await.unwrap();
            assert_eq!(row_list(&window).await, want, "{what}: window");
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert_eq!(row_list(&kept.clone()).await, want, "{what}: clone");
            assert_eq!(
                rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_))),
                1,
                "{what}: one walk"
            );
            let (tested, listed) = (
                rec.count_where(|e| matches!(e, Event::LocatedKeepTested(_))),
                rec.count_where(|e| matches!(e, Event::LocatedKeepListed(_))),
            );
            if how == "tested" {
                assert!(tested >= 1, "{what}: tested at the run's rows");
            } else {
                assert_eq!(listed, 1, "{what}: listed once");
            }
            assert_eq!(ids_read(&rec), 0, "{what}: no id read");
        }
    }
}

/// `view` with each of `keeps` called on it, in order.
async fn kept_view(view: &VortexRdfStore, keeps: &[(QuadColumn, Keep)]) -> VortexRdfStore {
    let mut kept = view.clone();
    for (column, keep) in keeps {
        kept = kept.keep(*column, keep).await.unwrap();
    }
    kept
}

/// The cases of [`by_reference_view_keeps_answer_as_the_probe`] over
/// `store`'s tree of 3,000 nodes, each named beside its keeps, in the order
/// they are called on `(? sub ?)`: eight parents spread over the tree
/// (`n{i * 70}`), a range of parents, the predicate the pattern binds and
/// another, a set and a range together, three children located in the
/// base behind the parents, and a set holding the bound predicate.
async fn tree_cases(store: &VortexRdfStore) -> Vec<(&'static str, Vec<(QuadColumn, Keep)>)> {
    let node = |i: usize| format!("<http://example.org/n{i:04}>");
    let mut parents = Vec::new();
    for i in 0..8 {
        parents.push(code_of(store, &node(i * 70)).await);
    }
    let parents = Keep::set(parents);
    let mut children = Vec::new();
    for i in [1, 352, 499] {
        children.push(code_of(store, &node(i)).await);
    }
    let range = children_range(store).await;
    let sub = code_of(store, "<http://example.org/sub>").await;
    let label = code_of(store, "<http://example.org/label>").await;
    let node_type = code_of(store, "<http://example.org/type>").await;
    vec![
        ("eight parents", vec![(QuadColumn::O, parents.clone())]),
        ("a range of parents", vec![(QuadColumn::O, range.clone())]),
        ("p sub", vec![(QuadColumn::P, Keep::set([sub]))]),
        ("p label", vec![(QuadColumn::P, Keep::set([label]))]),
        (
            "a set and a range",
            vec![(QuadColumn::O, parents.clone()), (QuadColumn::O, range)],
        ),
        (
            "parents, then children located",
            vec![
                (QuadColumn::O, parents),
                (QuadColumn::S, Keep::set(children)),
            ],
        ),
        (
            "p sub or type",
            vec![(QuadColumn::P, Keep::set([sub, node_type]))],
        ),
    ]
}

/// Over `sub`'s 2,999 rows of a tree of 3,000 nodes by reference, every
/// case of [`tree_cases`], under measured costs and with listing forced,
/// answers brute force's rows, which the probe of the same keeps answers
/// too: the kept view's rows, count, window of rows 5 to 15 and count
/// capped at 7, each read on a fresh keep, and the rows of a keep of the
/// first parent called once a count has run the waiting keeps. Catches
/// rows out of base order, a lost keep, and a window cut from the wrong
/// rows.
#[tokio::test]
async fn by_reference_view_keeps_answer_as_the_probe() {
    use crate::store::test_hooks::ForcedListingTestRows;

    let quads = tree_quads(3_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let (view, sub) = sub_view(store, residency).await;
        let first = Keep::set([code_of(store, "<http://example.org/n0000>").await]);
        for (case, keeps) in tree_cases(store).await {
            let want = kept_sub_rows(store, sub, &keeps).await;
            let cut =
                |from: usize, to: usize| want[from.min(want.len())..to.min(want.len())].to_vec();
            let again = admitted(&want, &[(QuadColumn::O, first.clone())]);
            for forced in [false, true] {
                let _costs = forced.then(|| ForcedListingTestRows::set((0, 0)));
                let what = format!("{residency}, {case}, listing forced {forced}");
                let mut probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
                for (column, keep) in &keeps {
                    probe = probe.keep(*column, keep.clone());
                }
                assert_eq!(probe_rows(store, &probe).await, want, "{what}: probe");
                let kept = kept_view(&view, &keeps).await;
                assert_eq!(row_list(&kept).await, want, "{what}: rows");
                let kept = kept_view(&view, &keeps).await;
                assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: size");
                let kept = kept_view(&view, &keeps).await;
                let window = kept.window(5, 10).await.unwrap();
                assert_eq!(row_list(&window).await, cut(5, 15), "{what}: window");
                let kept = kept_view(&view, &keeps).await;
                assert_eq!(
                    kept.size_capped(7).await.unwrap(),
                    want.len().min(7),
                    "{what}: capped count"
                );
                let kept = kept_view(&view, &keeps).await;
                kept.size().await.unwrap();
                let kept = kept.keep(QuadColumn::O, &first).await.unwrap();
                assert_eq!(row_list(&kept).await, again, "{what}: a keep after");
            }
        }
    }
}

/// `(? p1 ? g1)`, a by-reference run of `p1`'s 4,000 rows whose match left
/// its graph beside its unread ids (2,000 of them in `g1`), kept to the
/// objects `o1` and `o3`, answers brute force's 572 rows of `p1` in `g1`,
/// read whole and windowed to its first 64, under measured costs and with
/// listing forced; the window walks the pattern's located run. Catches a
/// graph check lost from the pattern's codes, and a filter left unresolved
/// on the kept view.
#[tokio::test]
async fn a_graph_bound_by_reference_views_keeps_keep_its_matches() {
    use crate::store::test_hooks::ForcedListingTestRows;

    let graphs = [GraphName::DefaultGraph, iri_graph("g1")];
    let quads = graph_modular_quads(20_000, 5, 5, 7, &graphs);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let view = matched_view(store, None, Some(&iri("p1")), None, Some(&graphs[1])).await;
        assert!(
            selection_pending(&view),
            "{residency}: the run's ids unread"
        );
        let p1 = code_of(store, "<http://example.org/p1>").await;
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let o1 = code_of(store, "\"o1\"").await;
        let o3 = code_of(store, "\"o3\"").await;
        let keep = Keep::set([o1, o3]);
        let matches = [
            (QuadColumn::P, Keep::set([p1])),
            (QuadColumn::G, Keep::set([g1])),
            (QuadColumn::O, keep.clone()),
        ];
        let want = admitted(&row_list(store).await, &matches);
        assert_eq!(want.len(), 572, "{residency}: i % 70 of 1 or 31");
        for forced in [false, true] {
            let _costs = forced.then(|| ForcedListingTestRows::set((0, 0)));
            let what = format!("{residency}, listing forced {forced}");
            let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
            assert_eq!(row_list(&kept).await, want, "{what}: rows");
            let rec = Recorder::start();
            let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
            let window = kept.window(0, 64).await.unwrap();
            assert_eq!(row_list(&window).await, want[..64], "{what}: window");
            if locate_enabled() {
                assert_eq!(
                    rec.count(&Event::PendingKeepsLocated(64)),
                    1,
                    "{what}: the window walked the located run"
                );
            }
        }
    }
}

/// On file, a by-reference run few enough to read point by point, as a
/// keep reads any small selection, has a keep on `p`, `o` or `g` read so
/// when called, where a waiting keep would walk the run again for every
/// window; in memory, where no lookup answers that keep, it waits and a
/// window walks the run. `(? p1 ?)` over 310,000 quads of 300 predicates,
/// `p1`'s 1,034 rows one in 300, kept to the objects from `o1` up to `o3`,
/// read capped, page by page and whole. Catches a small file run's keep
/// left waiting, a capped count past its cap, and reads that look the keep
/// up again.
#[tokio::test]
async fn a_small_by_reference_file_runs_keep_is_read_point_by_point_when_kept() {
    let quads = graph_modular_quads(310_000, 6, 300, 7, &[GraphName::DefaultGraph]);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, indexes).await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    let points = |rec: &Recorder| rec.count_where(|e| matches!(e, Event::KeepByPoints(_)));
    let walks = |rec: &Recorder| rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_)));
    for (residency, store) in &stores {
        let on_file = *residency == "on file";
        let view = matched_view(store, None, Some(&iri("p1")), None, None).await;
        assert!(
            selection_pending(&view),
            "{residency}: the run's ids unread"
        );
        let o1 = code_of(store, "\"o1\"").await;
        let o3 = code_of(store, "\"o3\"").await;
        let keep = Keep::range(o1..o3);
        let p1 = code_of(store, "<http://example.org/p1>").await;
        let matches = [
            (QuadColumn::P, Keep::set([p1])),
            (QuadColumn::O, keep.clone()),
        ];
        let want = admitted(&row_list(store).await, &matches);
        assert_eq!(want.len(), 295, "{residency}: p1's rows of o1 or o2");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        let read = (rec.count(&Event::KeepPending), points(&rec));
        let when_kept = if on_file { (0, 1) } else { (1, 0) };
        assert_eq!(
            read, when_kept,
            "{residency}: (waited, read point by point)"
        );
        let rec = Recorder::start();
        assert_eq!(
            kept.size_capped(10).await.unwrap(),
            10,
            "{residency}: capped"
        );
        let mut pages = Vec::new();
        for page in 0..5 {
            let window = kept.window(page * 64, 64).await.unwrap();
            pages.extend(row_list(&window).await);
        }
        assert_eq!(pages, want, "{residency}: every page");
        assert_eq!(
            kept.size().await.unwrap(),
            want.len(),
            "{residency}: every row"
        );
        assert_eq!(points(&rec), 0, "{residency}: read point by point once");
        if on_file {
            assert_eq!(walks(&rec), 0, "{residency}: no walk");
        } else if locate_enabled() {
            assert!(walks(&rec) >= 1, "{residency}: the run walked");
        }
    }
}

/// On file, a by-reference run few enough rows to read point by point
/// whose ids are too dense for them (more than one per 256 rows of the
/// splits holding them) has its ids read when kept, for the point reads
/// that decline, and its keep, a range of graphs the run would test at
/// every row, waits, its reads passing over those ids as a small
/// selection's keeps pass: no read walks the run, nor reads its ids again.
/// `(? p1 ?)` over 25,000 quads of 10 predicates in three graphs (`p1`'s
/// 2,500 rows, one in ten, a third of them in `g1`), kept to `g1`, read
/// capped, page by page and whole. Catches a keep whose point reads
/// declined walking the run all the same, its ids read in vain.
#[tokio::test]
async fn a_dense_small_file_runs_keep_waits_on_its_read_ids() {
    let graphs = [GraphName::DefaultGraph, iri_graph("g1"), iri_graph("g2")];
    let quads = graph_modular_quads(25_000, 5, 10, 7, &graphs);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, indexes).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let points = |rec: &Recorder| rec.count_where(|e| matches!(e, Event::KeepByPoints(_)));
    let walks = |rec: &Recorder| rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_)));
    let view = matched_view(&store, None, Some(&iri("p1")), None, None).await;
    assert!(selection_pending(&view), "the run's ids unread");
    let g1 = code_of(&store, "<http://example.org/g1>").await;
    let keep = Keep::range(g1..g1 + 1);
    let p1 = code_of(&store, "<http://example.org/p1>").await;
    let matches = [
        (QuadColumn::P, Keep::set([p1])),
        (QuadColumn::G, keep.clone()),
    ];
    let want = admitted(&row_list(&store).await, &matches);
    assert_eq!(want.len(), 834, "p1's rows in g1");
    let rec = Recorder::start();
    let kept = view.keep(QuadColumn::G, &keep).await.unwrap();
    assert_eq!(
        (ids_read(&rec), points(&rec), rec.count(&Event::KeepPending)),
        (2_500, 0, 1),
        "(ids read, read point by point, waited)"
    );
    let rec = Recorder::start();
    assert_eq!(kept.size_capped(10).await.unwrap(), 10, "capped");
    let mut pages = Vec::new();
    for page in 0..14 {
        let window = kept.window(page * 64, 64).await.unwrap();
        pages.extend(row_list(&window).await);
    }
    assert_eq!(pages, want, "every page");
    assert_eq!(kept.size().await.unwrap(), want.len(), "every row");
    assert_eq!(walks(&rec), 0, "no read walked the run");
    assert_eq!(ids_read(&rec), 0, "nor read its ids again");
}

/// On file, a dense by-reference run few enough rows to read point by
/// point, whose point reads declined when kept, kept to a set or range on
/// its other reference slot that its run may list but here does not: its
/// capped count and windows walk the run to their last row, as a set's
/// always have, and its read of every row passes over the ids read. The
/// walk costs less than a pass over those ids: on these reads of the set,
/// 3.3M instructions against 4.4M under callgrind. `(? p1 ?)` over 25,000
/// quads of 10 predicates (`p1`'s 2,500 rows, one in ten), kept to `o1`
/// and `o2` as a set or as the range from `o1` up to `o3` (their 7,143
/// rows listed would cost more than testing the run's), read capped, page
/// by page and whole; with locating off nothing walks, and the pages are
/// the same. Catches such a read passed over the ids where its walk costs
/// less.
#[tokio::test]
async fn a_dense_small_file_runs_listable_keep_walks_its_windows() {
    let quads = graph_modular_quads(25_000, 5, 10, 7, &[GraphName::DefaultGraph]);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, indexes).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let walks = |rec: &Recorder| rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_)));
    let o1 = code_of(&store, "\"o1\"").await;
    let o2 = code_of(&store, "\"o2\"").await;
    let o3 = code_of(&store, "\"o3\"").await;
    let p1 = code_of(&store, "<http://example.org/p1>").await;
    for (name, keep) in [("set", Keep::set([o1, o2])), ("range", Keep::range(o1..o3))] {
        let view = matched_view(&store, None, Some(&iri("p1")), None, None).await;
        let matches = [
            (QuadColumn::P, Keep::set([p1])),
            (QuadColumn::O, keep.clone()),
        ];
        let want = admitted(&row_list(&store).await, &matches);
        assert_eq!(want.len(), 715, "{name}: p1's rows of o1 or o2");
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        let rec = Recorder::start();
        assert_eq!(kept.size_capped(10).await.unwrap(), 10, "{name}: capped");
        let mut pages = Vec::new();
        for page in 0..12 {
            let window = kept.window(page * 64, 64).await.unwrap();
            pages.extend(row_list(&window).await);
        }
        assert_eq!(pages, want, "{name}: every page");
        assert_eq!(
            walks(&rec),
            13 * usize::from(locate_enabled()),
            "{name}: the capped count and each window walked"
        );
        let rec = Recorder::start();
        assert_eq!(kept.size().await.unwrap(), want.len(), "{name}: every row");
        assert_eq!(walks(&rec), 0, "{name}: the read of every row passed");
    }
}

/// On file, a dense by-reference run few enough rows to read point by
/// point, whose point reads declined when kept, still lists a selective
/// set or range on its other reference slot from that slot's own index
/// when read, where a pass over the ids read would test every row.
/// `(? p1 ?)` over 25,000 quads of 10 predicates and 1,000 objects (`p1`'s
/// 2,500 rows, one in ten), kept to `o1`'s 25 rows, all `p1`'s, and to
/// the 11 objects from `o1` up to `o109`, whose 275 rows hold 50 of `p1`'s
/// (`o1`'s and `o101`'s), and counted. Catches a small run passed whatever
/// its keeps, where its run lists them.
#[tokio::test]
async fn a_dense_small_file_runs_selective_set_is_listed() {
    let quads = graph_modular_quads(25_000, 5, 10, 1_000, &[GraphName::DefaultGraph]);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, indexes).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let o1 = code_of(&store, "\"o1\"").await;
    let p1 = code_of(&store, "<http://example.org/p1>").await;
    for (name, keep, len) in [
        ("set", Keep::set([o1]), 25),
        ("range", Keep::range(o1..o1 + 11), 50),
    ] {
        let view = matched_view(&store, None, Some(&iri("p1")), None, None).await;
        assert!(selection_pending(&view), "{name}: the run's ids unread");
        let matches = [
            (QuadColumn::P, Keep::set([p1])),
            (QuadColumn::O, keep.clone()),
        ];
        let want = admitted(&row_list(&store).await, &matches);
        assert_eq!(want.len(), len, "{name}: p1's rows of its objects");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        let points = rec.count_where(|e| matches!(e, Event::KeepByPoints(_)));
        assert_eq!(
            (points, rec.count(&Event::KeepPending)),
            (0, 1),
            "{name}: (read point by point, waited)"
        );
        if locate_enabled() {
            let rec = Recorder::start();
            assert_eq!(kept.size().await.unwrap(), len, "{name}: count");
            assert_eq!(
                rec.count(&Event::PendingKeepsLocated(len)),
                1,
                "{name}: the run listed it"
            );
        }
        assert_eq!(row_list(&kept).await, want, "{name}: rows");
    }
}

/// A subject set waiting on a by-reference view of a base not sorted by
/// subject, which no base search locates, before a keep on the object: the
/// pattern's located run declines the subjects for the general match, so
/// windows and a count take the keeps' pass, on file and in memory, the run
/// asked once for the view and its clones: its decline holds for any read.
/// `(? p1 ?)` over 25,000 quads written rotated (`p1`'s 5,000 rows, more
/// than point reads take on file), subjects 1, 2, 1,501 and 2,996 (2 not of
/// `p1`), then the objects `o1` and `o3` (2,996's is `o0`): brute force's
/// first row, a clone's second, and both. Catches a run declined for the
/// general match answering wrongly, or nothing, and a decline asked again
/// by every read.
#[tokio::test]
async fn a_waiting_subject_keep_the_run_declines_keeps_the_pass() {
    let quads = graph_modular_quads(25_000, 5, 5, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_unsorted_reference_store_file(&quads, 7).await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    for (residency, store) in &stores {
        let view = matched_view(store, None, Some(&iri("p1")), None, None).await;
        assert!(
            selection_pending(&view),
            "{residency}: the run's ids unread"
        );
        let mut subjects = Vec::new();
        for i in [1, 2, 1_501, 2_996] {
            let spelling = format!("<http://example.org/s{i:05}>");
            subjects.push(code_of(store, &spelling).await);
        }
        let subjects = Keep::set(subjects);
        let objects = Keep::set([
            code_of(store, "\"o1\"").await,
            code_of(store, "\"o3\"").await,
        ]);
        let p1 = code_of(store, "<http://example.org/p1>").await;
        let keeps = [
            (QuadColumn::S, subjects.clone()),
            (QuadColumn::O, objects.clone()),
        ];
        let mut matches = vec![(QuadColumn::P, Keep::set([p1]))];
        matches.extend(keeps.iter().cloned());
        let want = admitted(&row_list(store).await, &matches);
        assert_eq!(want.len(), 2, "{residency}: subjects 1 and 1,501");
        let rec = Recorder::start();
        let kept = kept_view(&view, &keeps).await;
        assert_eq!(
            rec.count(&Event::KeepPending),
            2,
            "{residency}: both keeps wait"
        );
        let window = kept.window(0, 1).await.unwrap();
        assert_eq!(
            row_list(&window).await,
            want[..1],
            "{residency}: the first row"
        );
        let window = kept.clone().window(1, 1).await.unwrap();
        assert_eq!(
            row_list(&window).await,
            want[1..],
            "{residency}: a clone's second row"
        );
        assert_eq!(kept.size().await.unwrap(), 2, "{residency}: count");
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_))),
            0,
            "{residency}: the run answered no read"
        );
        if locate_enabled() {
            assert_eq!(
                rec.count(&Event::LocatedKeepDeclined),
                1,
                "{residency}: the run declined once, for every read"
            );
        }
    }
}

/// `(? sub ?)`'s probe over the 20,000-node tree by reference, kept to the
/// eight parents' 40 children, through `run_probe`, which asks no located
/// run: its view leaves the keep waiting, none of the run's 19,999 ids
/// read, for its read to list the set through the pattern's located run,
/// as the view's keep does (`the_listed_keep_view_benches_list`). Read
/// whole, as `run_probe_keep_listed` in `benches/benchmark.rs` reads it, it
/// lists the 40 rows, in base order; windowed to 16 of them, it walks the
/// run to the window's last row; neither reads an id.
#[tokio::test]
async fn a_by_reference_runs_probe_lists_its_set_through_its_run() {
    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let keep = parents(store).await;
        let want = kept_sub_rows(store, sub, &[(QuadColumn::O, keep.clone())]).await;
        let probe =
            Probe::from(CodePattern::new(None, Some(sub), None, None)).keep(QuadColumn::O, keep);
        let rec = Recorder::start();
        let view = store.run_probe(&probe).await.unwrap();
        assert_eq!(
            (ids_read(&rec), rec.count(&Event::KeepPending)),
            (0, 1),
            "{residency}: the keep waits, no id read"
        );
        assert_eq!(row_list(&view).await, want, "{residency}: base order");
        assert_eq!(
            rec.count(&Event::LocatedKeepListed(40)),
            1,
            "{residency}: listed through the run"
        );
        assert_eq!(ids_read(&rec), 0, "{residency}: no id read");
        drop(rec);
        let rec = Recorder::start();
        let windowed = probe.clone().window(0, Some(16));
        let window = store.run_probe(&windowed).await.unwrap();
        assert_eq!(row_list(&window).await, want[..16], "{residency}: window");
        assert_eq!(
            rec.count(&Event::PendingKeepsLocated(16)),
            1,
            "{residency}: the window walked the run"
        );
        assert_eq!(ids_read(&rec), 0, "{residency}: the window read no id");
    }
}

/// The same probe where its located run declines the keep (a run longer
/// than one read row by row, the gap forced to 1,000 rows): `probe_codes`,
/// `probe_code_chunks` and `count_probe` read it through the general match,
/// which passes over the run's ids, the run asked once, not again for the
/// match's keep.
#[tokio::test]
async fn a_declined_probes_general_match_asks_its_run_once() {
    use crate::store::test_hooks::ForcedGapRows;

    if !locate_enabled() {
        return;
    }
    let _gap = ForcedGapRows::set(1_000);
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let keep = parents(store).await;
        let want = kept_sub_rows(store, sub, &[(QuadColumn::O, keep.clone())]).await;
        let probe =
            Probe::from(CodePattern::new(None, Some(sub), None, None)).keep(QuadColumn::O, keep);
        let rec = Recorder::start();
        assert_eq!(probe_rows(store, &probe).await, want, "{residency}: rows");
        assert_eq!(
            rec.count(&Event::LocatedKeepDeclined),
            1,
            "{residency}: the run asked once"
        );
        drop(rec);
        let rec = Recorder::start();
        assert_eq!(
            chunked_rows(store, &probe, 16).await,
            want,
            "{residency}: chunks"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepDeclined),
            1,
            "{residency}: the chunks' run asked once"
        );
        drop(rec);
        let rec = Recorder::start();
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            40,
            "{residency}: count"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepDeclined),
            1,
            "{residency}: the count's run asked once"
        );
    }
}
