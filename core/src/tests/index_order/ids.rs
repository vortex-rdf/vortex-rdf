//! The lazy id caches a served view carries: ids handed over unsorted
//! count and narrow without a sort into base order, a run's ids decode once
//! for both orders and every clone, a narrowed residual file view counts
//! without a sort, and a located run's ids decline what they cannot answer by
//! position.

use std::sync::Arc;

use super::*;
use crate::store::indexes::{ComponentRun, LazyRowIds};
use vortex_buffer::Buffer;

/// Ids handed over unsorted know their length unsorted, and sort into base
/// order only when first asked, once.
#[tokio::test]
async fn unsorted_ids_sort_only_when_asked() {
    let ids = LazyRowIds::from_unsorted_ids(Buffer::from(vec![5u64, 1, 3]));
    let rec = Recorder::start();
    assert_eq!(ids.len_if_known(), Some(3));
    assert_eq!(ids_sorted(&rec), 0);
    assert_eq!(ids.materialized().unwrap().as_slice(), &[1, 3, 5]);
    ids.materialized().unwrap();
    assert_eq!(rec.count(&Event::IdsSorted(3)), 1, "sorted once");
}

/// An in-memory run's ids decode once, in the component's order, however
/// many clones ask; sorting them into base order afterwards sorts that
/// decode rather than decoding the rids again.
#[tokio::test]
async fn a_run_decodes_once_for_both_orders() {
    use vortex_array::IntoArray;
    use vortex_array::arrays::PrimitiveArray;

    let rids = PrimitiveArray::from_iter([5u64, 1, 3]).into_array();
    let ids = LazyRowIds::Component(Arc::new(ComponentRun::new(rids, false)));
    let rec = Recorder::start();
    let run_order = |ids: &LazyRowIds| match ids {
        LazyRowIds::Component(run) => run.run_order().unwrap(),
        _ => unreachable!("an in-memory run"),
    };
    assert_eq!(run_order(&ids).as_slice(), &[5, 1, 3]);
    assert_eq!(run_order(&ids.clone()).as_slice(), &[5, 1, 3]);
    assert_eq!(ids.materialized().unwrap().as_slice(), &[1, 3, 5]);
    assert_eq!(rids_decoded(&rec), 3, "one decode of the run's three rids");
    assert_eq!(ids_sorted(&rec), 1);
}

/// A run whose rids ascend (a reference component's, within one value) is
/// in base order as it decodes: its ids in base order are its run order's
/// own, one decode serving both, neither copied nor sorted.
#[tokio::test]
async fn an_ascending_run_is_in_base_order_as_decoded() {
    use vortex_array::IntoArray;
    use vortex_array::arrays::PrimitiveArray;

    let rids = PrimitiveArray::from_iter([1u64, 3, 5]).into_array();
    let run = Arc::new(ComponentRun::new(rids, true));
    let ids = LazyRowIds::Component(Arc::clone(&run));
    let rec = Recorder::start();
    let sorted = ids.materialized().unwrap();
    assert_eq!(sorted.as_slice(), &[1, 3, 5]);
    assert_eq!(
        run.run_order().unwrap().as_ptr(),
        sorted.as_ptr(),
        "the run order's own ids"
    );
    assert_eq!(rids_decoded(&rec), 3, "one decode of the run's three rids");
}

/// A served view's run ids decode once however many clones stream it (every
/// chunk stream reads a clone of its view), and no stream sorts them: on a
/// built store, whose streams gather the base at the ids. A store read off a
/// file streams off the component and decodes them never.
#[tokio::test]
async fn run_ids_decode_once_across_clones() {
    let built = built_store(
        modular_quads(20_000, 7, 11),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let (_dir, read) = memory_store(LayoutStrategy::Dictionary).await;
    for (tag, store, decodes) in [("built", built, 1), ("read off a file", read, 0)] {
        let p = matched_view(&store, None, Some(&iri("p2")), None, None).await;
        let rec = Recorder::start();
        for _ in 0..2 {
            collect_code_chunks(&p.clone(), &QuadColumn::ALL, 64).await;
            collect_row_chunks(&p.clone(), 64).await;
        }
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::RidsDecoded(_))),
            decodes,
            "{tag}"
        );
        assert_eq!(ids_sorted(&rec), 0, "{tag}");
    }
}

/// A served file view that keeps a residual term as a filter beside its plan
/// (`?p2?g`, the graph a residual) narrows to rows that all pass it, so its
/// window, keep, partition and chained match carry it resolved: their counts
/// take the narrowed rows' width, sorting no ids, and their statistics are
/// exact, with no filter pending.
#[tokio::test]
async fn narrowed_residual_file_views_count_without_sorting() {
    // The default graph is a residual that keeps rows of the predicate's
    // run, not all of them.
    let quads = graphed_quads(5_000);
    let (_dir, path) = write_store_file(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let (p2, default) = (iri("p2"), GraphName::DefaultGraph);
    let view = matched_view(&store, None, Some(&p2), None, Some(&default)).await;
    assert!(served_component(&view).is_some(), "served");
    let rows = row_list(&view).await;
    let n = rows.len();
    assert!(n > 100, "a run to narrow");
    let window = view.window(10, 100).await.unwrap();
    let kept = view
        .keep(
            QuadColumn::O,
            &Keep::set(objects_of(&rows).into_iter().step_by(2)),
        )
        .await
        .unwrap();
    let part = view
        .partitions(std::num::NonZeroUsize::new(3).unwrap())
        .await
        .unwrap()
        .swap_remove(1);
    // An object the window holds.
    let object = window.quads_vec().await.unwrap()[50].object.clone();
    let chained = window
        .match_pattern(None, None, Some(&object), None)
        .await
        .unwrap();
    for (tag, narrowed) in [
        ("window", window),
        ("keep", kept),
        ("partition", part),
        ("chain", chained),
    ] {
        assert!(served_component(&narrowed).is_some(), "{tag}: served");
        let want = row_list(&narrowed).await.len();
        assert!(want > 0, "{tag}: rows to count");
        let stats = narrowed.view_statistics();
        assert!(!stats.pending_filter, "{tag}: no filter pending");
        assert_eq!(stats.rows.exact, Some(want), "{tag}: an exact count");
        let rec = Recorder::start();
        assert_eq!(narrowed.size().await.unwrap(), want, "{tag}: size");
        assert_eq!(
            narrowed.size_capped(want / 2).await.unwrap(),
            want / 2,
            "{tag}: size_capped"
        );
        assert!(narrowed.exists().await.unwrap(), "{tag}: exists");
        assert_eq!(ids_sorted(&rec), 0, "{tag}: the counts sort no ids");
    }
}

/// The lazy ids of a served file window over a located range read the copy
/// child's rid column on first need. Its rids follow the index's order, not
/// row order, so the ids decline a window by position (which reads a run's
/// rids as already in row order): a window of the window cuts the ids it
/// holds instead.
#[tokio::test]
async fn served_located_ids_decline_a_window_by_position() {
    let (_dir, store) = file_store().await;
    let (p, want) = p2_view(&store).await;
    let w = p.window(10, 100).await.unwrap();
    assert_eq!(w.debug_pending_window(0, 10).await.unwrap(), None);
    assert_eq!(
        row_list(&w.window(5, 50).await.unwrap()).await,
        want[15..65]
    );
}

/// The quads of a `big` predicate whose run holds four objects past the
/// point-read cap but one: `o0` in 500 rows, `o1` and `o2` in 2,000 each and
/// `o3` in 3,500; beside 1,000 rows of `small`, so the run is a part of its
/// component.
fn big_run_quads() -> Vec<Quad> {
    let big = (0..8_000).map(|i| {
        let object = match i {
            0..500 => 0,
            500..2_500 => 1,
            2_500..4_500 => 2,
            _ => 3,
        };
        (i, "big", object)
    });
    let small = (0..1_000).map(|i| (i, "small", 0));
    big.chain(small)
        .map(|(i, p, object)| {
            make_quad(
                &format!("http://example.org/s{i:05}"),
                &format!("http://example.org/{p}"),
                &format!("o{object}"),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// An in-memory narrowing of a served view lists the ids of the rows it
/// keeps alone, read off its component's rid column at those rows, and
/// decodes none of its run's: a searched keep of one run within the
/// point-read cap and of one past it, of several runs and of a range, a
/// window, and a pass over a window, each of a view matched afresh. Built in
/// memory and read into memory, each holds the rows brute force keeps.
#[tokio::test]
async fn in_memory_narrowings_read_only_their_rows_ids() {
    let quads = big_run_quads();
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in stores.iter().filter(|(name, _)| *name != "on file") {
        // A view matched afresh, whose run's ids no read has decoded.
        let big = iri("big");
        let view = || matched_view(store, None, Some(&big), None, None);
        let want = posg(base_ordered_codes(&view().await).await);
        assert_eq!(want.len(), 8_000, "{residency}");
        let objects = objects_of(&want);
        let rows_of = |code: TermCode| want.iter().filter(|r| r[2] == code).count();
        let within = objects.iter().copied().find(|&o| rows_of(o) == 500);
        let past: Vec<TermCode> = objects
            .iter()
            .copied()
            .filter(|&o| rows_of(o) > 1_024)
            .collect();
        let (Some(within), [one, two, ..]) = (within, past.as_slice()) else {
            panic!("{residency}: one object within the cap, three past it");
        };
        let window = || async { view().await.window(600, 3_000).await.unwrap() };
        let cases = [
            (
                "one run within the cap",
                view().await,
                Keep::set([within]),
                want.clone(),
            ),
            (
                "one run past the cap",
                view().await,
                Keep::set([*one]),
                want.clone(),
            ),
            (
                "two runs",
                view().await,
                Keep::set([within, *two]),
                want.clone(),
            ),
            (
                "a range",
                view().await,
                Keep::range(*one..*two + 1),
                want.clone(),
            ),
            (
                "a window's run",
                window().await,
                Keep::set([*one]),
                want[600..3_600].to_vec(),
            ),
        ];
        for (shape, narrowed, keep, rows) in cases {
            let tag = format!("{residency}, {shape}");
            let expected: Vec<_> = rows.iter().copied().filter(|r| keep.admits(r[2])).collect();
            let rec = Recorder::start();
            let kept = narrowed.keep(QuadColumn::O, &keep).await.unwrap();
            assert_eq!(rids_decoded(&rec), 0, "{tag}: no run decoded");
            assert_eq!(rids_read(&rec), expected.len(), "{tag}: the kept rows' ids");
            assert_eq!(kept.size().await.unwrap(), expected.len(), "{tag}: size");
            assert_eq!(row_list(&kept).await, expected, "{tag}: rows");
        }
        let view = view().await;
        let rec = Recorder::start();
        let cut = view.window(600, 3_000).await.unwrap();
        assert_eq!(
            rids_decoded(&rec),
            0,
            "{residency}, a window: no run decoded"
        );
        assert_eq!(
            rids_read(&rec),
            3_000,
            "{residency}, a window: its rows' ids"
        );
        assert_eq!(
            row_list(&cut).await,
            want[600..3_600],
            "{residency}, a window"
        );
        // A subject keep of a window tests the window's rows, reading their
        // ids rather than the run's.
        let subjects = Keep::set(want[600..3_600].iter().map(|r| r[0]).step_by(3));
        let cut = window().await;
        let rec = Recorder::start();
        let passed = cut.keep(QuadColumn::S, &subjects).await.unwrap();
        assert_eq!(rids_decoded(&rec), 0, "{residency}, a pass: no run decoded");
        assert!(
            rids_read(&rec) <= 3_000,
            "{residency}, a pass: the window's ids at most"
        );
        let expected: Vec<_> = want[600..3_600]
            .iter()
            .copied()
            .filter(|r| subjects.admits(r[0]))
            .collect();
        assert_eq!(row_list(&passed).await, expected, "{residency}, a pass");
    }
}
