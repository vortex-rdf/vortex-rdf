//! A by-reference view's keeps read through the located run of its pattern,
//! as a probe's are: a keep on `p`, `o` or `g` of the view waits, its run's
//! ids unread; a read of every row lists a set on the other reference slot
//! from that slot's own index, decides a keep on a slot the pattern binds
//! by its code, and keeps the pass over the run's ids where the run would
//! test a keep at every row.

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
/// children no listing reads: a listing takes a set.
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

/// A range on the object (parents `n0000` to `n0099`, their 500 children)
/// is never listed, so a read of every row would test it at every row of
/// the run: the read keeps the pass over the run's ids, which it reads
/// once, and the keep still waits with none read.
#[tokio::test]
async fn a_by_reference_views_unlisted_whole_read_keeps_the_pass() {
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
            ids_read(&rec),
            19_999,
            "{residency}: the pass read the run's ids once"
        );
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_))),
            0,
            "{residency}: the run declined"
        );
    }
}

/// A keep on the predicate the view's pattern binds is decided on the run
/// by the bound code, as a probe's is: `sub` keeps the run's 19,999 rows,
/// read through it, and `label` none, neither testing a row nor reading
/// the view's ids.
#[tokio::test]
async fn a_keep_on_a_by_reference_views_predicate_is_decided_by_its_code() {
    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let (view, sub) = sub_view(store, residency).await;
        let label = code_of(store, "<http://example.org/label>").await;
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &Keep::set([sub])).await.unwrap();
        assert_eq!(kept.size().await.unwrap(), 19_999, "{residency}: sub");
        assert!(
            rec.count(&Event::LocatedKeepPinned) >= 1,
            "{residency}: sub decided by the code"
        );
        assert_eq!(
            rec.count(&Event::PendingKeepsLocated(19_999)),
            1,
            "{residency}: the run read whole"
        );
        assert_eq!(ids_read(&rec), 0, "{residency}: sub reads no id");
        drop(rec);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &Keep::set([label])).await.unwrap();
        assert_eq!(kept.size().await.unwrap(), 0, "{residency}: label");
        assert!(
            rec.count(&Event::LocatedKeepPinned) >= 1,
            "{residency}: label decided by the code"
        );
        assert_eq!(ids_read(&rec), 0, "{residency}: label reads no id");
    }
}

/// Asserts that the read `rec` saw walked the run only to its 64th kept
/// row: one located run of 64 rows, none of the run's ids read, and fewer
/// rows of its blocks read than the run's 19,999.
fn assert_walked_to_64(rec: &Recorder, what: &str) {
    assert_eq!(ids_read(rec), 0, "{what}: no id read");
    assert!(
        blocks_read(rec) < 19_999,
        "{what}: {} rows read",
        blocks_read(rec)
    );
    assert_eq!(
        rec.count(&Event::PendingKeepsLocated(64)),
        1,
        "{what}: one located run"
    );
}

/// A window or capped count of the range on the object, which no listing
/// reads, walks the run's blocks from its start only until it has its
/// rows, as a probe's window does: the first 64 of the 500 children, each
/// read on a fresh keep.
#[tokio::test]
async fn a_by_reference_views_window_walks_its_run_only_to_its_last_row() {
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

/// Where the pattern's run declines a view's waiting keeps and lookups
/// answer each of them, a capped count stops at its cap, and the rows the
/// lookups leave, every kept row, serve the reads after it: on file,
/// `(? p1 ?)` over 310,000 quads of 300 predicates, `p1`'s 1,034 rows one
/// in 300, kept to the objects from `o1` up to `o3`, a range no listing
/// takes, its run longer than a gap forced to 1,000 rows, so its ids are
/// read point by point. Catches a capped count of every row the lookups
/// kept, and lookups run again by each read.
#[tokio::test]
async fn a_declined_views_lookups_cap_its_count_and_serve_later_reads() {
    use crate::store::test_hooks::ForcedGapRows;

    let _gap = ForcedGapRows::set(1_000);
    let quads = graph_modular_quads(310_000, 6, 300, 7, &[GraphName::DefaultGraph]);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, indexes).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let view = matched_view(&store, None, Some(&iri("p1")), None, None).await;
    assert!(selection_pending(&view), "the run's ids unread");
    let o1 = code_of(&store, "\"o1\"").await;
    let o3 = code_of(&store, "\"o3\"").await;
    let keep = Keep::range(o1..o3);
    let p1 = code_of(&store, "<http://example.org/p1>").await;
    let matches = [
        (QuadColumn::P, Keep::set([p1])),
        (QuadColumn::O, keep.clone()),
    ];
    let want = admitted(&row_list(&store).await, &matches);
    assert_eq!(want.len(), 295, "p1's rows of o1 or o2");
    let points = |rec: &Recorder| rec.count_where(|e| matches!(e, Event::KeepByPoints(_)));
    let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
    let rec = Recorder::start();
    assert_eq!(kept.size_capped(10).await.unwrap(), 10, "capped");
    if locate_enabled() {
        assert!(
            rec.count_where(|e| matches!(e, Event::LocatedKeepDeclined)) >= 1,
            "the run declined"
        );
        assert_eq!(points(&rec), 1, "read point by point");
    }
    let rec = Recorder::start();
    assert_eq!(kept.size().await.unwrap(), want.len(), "every row");
    let window = kept.clone().window(0, 64).await.unwrap();
    assert_eq!(row_list(&window).await, want[..64], "window");
    assert_eq!(points(&rec), 0, "looked up once");
}

/// A subject set waiting on a by-reference view of a base not sorted by
/// subject, which no base search locates, before a keep on the object: the
/// pattern's located run declines the subjects for the general match, so a
/// window and a count take the keeps' pass. In memory, `(? p1 ?)` over
/// 10,000 quads written rotated, subjects 1, 2, 1,501 and 2,996 (2 not of
/// `p1`), then the objects `o1` and `o3` (2,996's is `o2`): the first of
/// brute force's rows, and 2 of them. Catches a run declined for the
/// general match answering wrongly, or nothing.
#[tokio::test]
async fn a_waiting_subject_keep_the_run_declines_keeps_the_pass() {
    let quads = graph_modular_quads(10_000, 5, 5, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_unsorted_reference_store_file(&quads, 7).await;
    let store = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let view = matched_view(&store, None, Some(&iri("p1")), None, None).await;
    assert!(selection_pending(&view), "the run's ids unread");
    let mut subjects = Vec::new();
    for i in [1, 2, 1_501, 2_996] {
        let spelling = format!("<http://example.org/s{i:05}>");
        subjects.push(code_of(&store, &spelling).await);
    }
    let subjects = Keep::set(subjects);
    let objects = Keep::set([
        code_of(&store, "\"o1\"").await,
        code_of(&store, "\"o3\"").await,
    ]);
    let p1 = code_of(&store, "<http://example.org/p1>").await;
    let keeps = [
        (QuadColumn::S, subjects.clone()),
        (QuadColumn::O, objects.clone()),
    ];
    let mut matches = vec![(QuadColumn::P, Keep::set([p1]))];
    matches.extend(keeps.iter().cloned());
    let want = admitted(&row_list(&store).await, &matches);
    assert_eq!(want.len(), 2, "subjects 1 and 1,501");
    let rec = Recorder::start();
    let kept = kept_view(&view, &keeps).await;
    assert_eq!(rec.count(&Event::KeepPending), 2, "both keeps wait");
    let window = kept.window(0, 1).await.unwrap();
    assert_eq!(row_list(&window).await, want[..1], "the first row");
    assert_eq!(kept.size().await.unwrap(), 2, "count");
    assert_eq!(
        rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_))),
        0,
        "the run answered no read"
    );
    if locate_enabled() {
        assert!(
            rec.count(&Event::LocatedKeepDeclined) >= 2,
            "the run declined both reads"
        );
    }
}
