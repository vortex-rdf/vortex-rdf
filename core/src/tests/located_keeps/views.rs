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
