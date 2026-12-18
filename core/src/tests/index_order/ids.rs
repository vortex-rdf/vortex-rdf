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
/// `o3` in 15,500, so a quarter of the run is 5,000 rows; beside 1,000 rows
/// of `small`, so the run is a part of its component.
fn big_run_quads() -> Vec<Quad> {
    let big = (0..20_000).map(|i| {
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

/// A narrowing of a built store's served view that takes a quarter of its
/// run or more (a deep window, each of four partitions) decodes the run's
/// ids whole, once, on its first read; a smaller one reads its own rows'
/// ids alone. Every later narrowing of the view, a few rows too, cuts its
/// ids from that decode, reading none: a view paged or partitioned again
/// decodes its run once.
#[tokio::test]
async fn a_quarter_of_a_run_decodes_its_ids_once_for_later_narrowings() {
    let store = built_store(
        big_run_quads(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let big = iri("big");
    let view = matched_view(&store, None, Some(&big), None, None).await;
    let want = posg(base_ordered_codes(&view).await);
    let (run, quarter) = (want.len(), want.len() / 4);
    let ids = |rec: &Recorder| (rids_read(rec), rids_decoded(rec));

    let rec = Recorder::start();
    let small = view.window(10, quarter - 1).await.unwrap();
    assert_eq!(row_list(&small).await, want[10..9 + quarter]);
    assert_eq!(
        ids(&rec),
        (quarter - 1, 0),
        "under a quarter: its rows' ids"
    );

    let rec = Recorder::start();
    let deep = view.window(run / 2, quarter).await.unwrap();
    assert_eq!(row_list(&deep).await, want[run / 2..run / 2 + quarter]);
    assert_eq!(ids(&rec), (0, run), "a quarter: the run's, decoded once");

    let rec = Recorder::start();
    let four = std::num::NonZeroUsize::new(4).unwrap();
    let mut parts = Vec::new();
    for part in view.partitions(four).await.unwrap() {
        parts.extend(row_list(&part).await);
    }
    assert_eq!(parts, want, "the partitions");
    let few = view.window(3, 5).await.unwrap();
    assert_eq!(row_list(&few).await, want[3..8]);
    assert_eq!(ids(&rec), (0, 0), "later narrowings: cut, none read");
}

/// A narrowing of a served view under a quarter of its run (a keep of one
/// run within the point-read cap or past it, of several runs or of a range,
/// a window, a window or keep of those) reads none of its rows' ids: its
/// count is its runs' rows, its ids read only when a read asks for them, at
/// those rows alone, never its run's whole; a pass over a window reads the
/// window's ids at most. Each of a view matched afresh, whose run no read
/// has decoded; in memory and on file, each holds the rows brute force
/// keeps.
#[tokio::test]
async fn narrowings_read_their_rows_ids_only_when_read() {
    let quads = big_run_quads();
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let big = iri("big");
        let view = || matched_view(store, None, Some(&big), None, None);
        let want = posg(base_ordered_codes(&view().await).await);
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
        let kept = |rows: &[[TermCode; 4]], keep: &Keep| -> Vec<[TermCode; 4]> {
            rows.iter().copied().filter(|r| keep.admits(r[2])).collect()
        };
        let (pair, three) = (Keep::set([within, *two]), Keep::set([within, *one, *two]));
        let narrowings: Vec<(&str, Vec<[TermCode; 4]>)> = vec![
            ("one run within the cap", kept(&want, &Keep::set([within]))),
            ("one run past the cap", kept(&want, &Keep::set([*one]))),
            ("two runs", kept(&want, &pair)),
            ("a range", kept(&want, &Keep::range(*one..*two + 1))),
            ("a window", want[600..3_600].to_vec()),
            (
                "a window's run",
                kept(&want[600..3_600], &Keep::set([*one])),
            ),
            (
                "a window of two runs",
                kept(&want, &pair)[100..2_100].to_vec(),
            ),
            ("a keep of three runs", kept(&kept(&want, &three), &pair)),
        ];
        for (shape, expected) in narrowings {
            let tag = format!("{residency}, {shape}");
            let view = view().await;
            let located = view.debug_located_rid_reads();
            let rec = Recorder::start();
            let narrowed = match shape {
                "one run within the cap" => view.keep(QuadColumn::O, &Keep::set([within])).await,
                "one run past the cap" => view.keep(QuadColumn::O, &Keep::set([*one])).await,
                "two runs" => view.keep(QuadColumn::O, &pair).await,
                "a range" => view.keep(QuadColumn::O, &Keep::range(*one..*two + 1)).await,
                "a window" => view.window(600, 3_000).await,
                "a window's run" => {
                    let cut = view.window(600, 3_000).await.unwrap();
                    cut.keep(QuadColumn::O, &Keep::set([*one])).await
                }
                "a window of two runs" => {
                    let kept = view.keep(QuadColumn::O, &pair).await.unwrap();
                    kept.window(100, 2_000).await
                }
                _ => {
                    let kept = view.keep(QuadColumn::O, &three).await.unwrap();
                    kept.keep(QuadColumn::O, &pair).await
                }
            }
            .unwrap();
            assert_eq!(
                narrowed.size().await.unwrap(),
                expected.len(),
                "{tag}: size"
            );
            assert_eq!(rids_read(&rec), 0, "{tag}: no row id read");
            assert_eq!(rids_decoded(&rec), 0, "{tag}: no run decoded");
            assert_eq!(
                narrowed.debug_located_rid_reads(),
                located,
                "{tag}: no located run's ids read"
            );
            assert_eq!(row_list(&narrowed).await, expected, "{tag}: rows");
            assert_eq!(rids_decoded(&rec), 0, "{tag}: no run decoded by a read");
            assert!(
                rids_read(&rec) <= expected.len(),
                "{tag}: a read reads its rows' ids at most"
            );
        }
        // A subject keep of a window tests the window's rows, reading their
        // ids rather than the run's.
        let subjects = Keep::set(want[600..3_600].iter().map(|r| r[0]).step_by(3));
        let cut = view().await.window(600, 3_000).await.unwrap();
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
