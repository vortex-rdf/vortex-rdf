//! A probe's window, or capped count, over a served view whose last keep a
//! lookup answers: the lookup stops once it has found the rows the read
//! reaches where those are the first of the whole kept match (the search of
//! the view's whole run, its subjects located with nothing pinned past the
//! base's prefix), and finds every one where they may not be (a later keep
//! or a pass narrows them, an earlier keep's runs hold only part of them, a
//! bound graph drops some). Either way the read holds the slice of the
//! whole kept match. A view kept to enough codes its run is sorted by
//! waits for its read too: its window or capped count stops the search the
//! same way, any other read runs it whole, and a keep after it runs it
//! first, as when it was called. The fixtures are too small for the planner
//! to search as many codes as wait in production, so these tests force the
//! fewest that wait down to six ([`ForcedWaitingSearchMin`]).

use super::*;
use crate::store::test_hooks::ForcedWaitingSearchMin;

/// The probe of `?p??`, `p` its predicate's code, with `keeps` added in
/// order.
fn kept_probe(p: TermCode, keeps: &[(QuadColumn, Keep)]) -> Probe {
    keeps.iter().fold(
        Probe::from(CodePattern::new(None, Some(p), None, None)),
        |probe, (column, keep)| probe.keep(*column, keep.clone()),
    )
}

/// The rows a set's searches find for a read that reaches `reach` rows:
/// those of its codes, `rows` each in order, until they hold `reach`.
fn found(rows: &[usize], reach: usize) -> usize {
    let mut held = 0;
    for &n in rows {
        if held >= reach {
            break;
        }
        held += n;
    }
    held
}

/// A probe of `?p2??` kept to six objects, which `index:posg` sorts the
/// run by: a window searches its codes in order only until their runs hold
/// the rows it reaches, as does a capped count, and holds the slice of the
/// whole kept match; a count of every row searches every code. In memory
/// and on file.
#[tokio::test]
async fn a_probe_window_stops_its_object_search_at_its_reach() {
    for (residency, _dir, store) in served_stores().await {
        let (_, want) = p2_view(&store).await;
        let objects = objects_of(&want);
        let keep = Keep::set(objects[1..7].iter().copied());
        let whole = kept_of(&want, QuadColumn::O, &keep);
        let rows: Vec<usize> = objects[1..7]
            .iter()
            .map(|&o| whole.iter().filter(|r| r[2] == o).count())
            .collect();
        assert!(
            rows.iter().all(|&n| n > 20),
            "{residency}: every run is wide"
        );
        let probe = kept_probe(want[0][1], &[(QuadColumn::O, keep)]);
        for (offset, limit) in [
            (0, 10),
            (rows[0] - 5, 10),
            (rows[0] + rows[1], 1),
            (0, whole.len() + 1),
        ] {
            let tag = format!("{residency}: window {offset}, {limit}");
            let rec = Recorder::start();
            let read = probe_rows(&store, &probe.clone().window(offset, Some(limit))).await;
            assert_eq!(read, slice_of(&whole, offset, limit), "{tag}: the rows");
            let searched = KeepPaths::searched(found(&rows, offset + limit));
            assert_eq!(keep_paths(&rec), searched, "{tag}: the search");
        }
        let rec = Recorder::start();
        let capped = probe.clone().window(0, Some(10));
        assert_eq!(store.count_probe(&capped).await.unwrap(), 10, "{residency}");
        let searched = KeepPaths::searched(rows[0]);
        assert_eq!(keep_paths(&rec), searched, "{residency}: a capped count");
        let rec = Recorder::start();
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            whole.len(),
            "{residency}"
        );
        let searched = KeepPaths::searched(whole.len());
        assert_eq!(keep_paths(&rec), searched, "{residency}: a count");
    }
}

/// A probe of `?p2??` kept to forty of its subjects, one row each, which
/// `index:posg` sorts behind the object: located in the subject-sorted base,
/// a window locates them in order only until they hold the rows it reaches,
/// as does a capped count, and holds the slice of the whole kept match in
/// base order; a count of every row locates every one. In memory and on
/// file.
#[tokio::test]
async fn a_probe_window_stops_its_located_subjects_at_its_reach() {
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let keep = Keep::set(subject_codes(&want).into_iter().step_by(50).take(40));
        let whole = kept_of(&base_ordered_codes(&p).await, QuadColumn::S, &keep);
        assert_eq!(whole.len(), 40, "{residency}: one row a subject");
        let probe = kept_probe(want[0][1], &[(QuadColumn::S, keep)]);
        for (offset, limit) in [(0, 5), (10, 3), (0, 41)] {
            let tag = format!("{residency}: window {offset}, {limit}");
            let rec = Recorder::start();
            let read = probe_rows(&store, &probe.clone().window(offset, Some(limit))).await;
            assert_eq!(read, slice_of(&whole, offset, limit), "{tag}: the rows");
            let located = KeepPaths::located((offset + limit).min(40));
            assert_eq!(keep_paths(&rec), located, "{tag}: the location");
        }
        let rec = Recorder::start();
        let capped = probe.clone().window(0, Some(5));
        assert_eq!(store.count_probe(&capped).await.unwrap(), 5, "{residency}");
        let located = KeepPaths::located(5);
        assert_eq!(keep_paths(&rec), located, "{residency}: a capped count");
        let rec = Recorder::start();
        assert_eq!(store.count_probe(&probe).await.unwrap(), 40, "{residency}");
        let located = KeepPaths::located(40);
        assert_eq!(keep_paths(&rec), located, "{residency}: a count");
    }
}

/// A probe of `?p2??` kept to forty of its subjects on a file whose base's
/// last subject chunk has no probe: a window's location finds its first
/// subjects before that chunk, and a wider read's gives up at the first
/// subject the chunk holds, so every row is passed once and read off the
/// base. Every window and the whole read come in base order, slices of one
/// kept match, as a keep of the view does.
#[tokio::test]
async fn a_probe_whose_subject_location_gives_up_keeps_base_order() {
    let (_dir, path) = write_chunked_store(
        &modular_quads(20_000, 7, 11),
        5_000,
        Some(IndexType::SecondaryByCopy),
        false,
        Some(Unprobed::LastChunk("s")),
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    assert_eq!(store.debug_quad_column_chunks("s"), Some((20_000, 4)));
    let (p, want) = p2_view(&store).await;
    assert_eq!(served_component(&p), Some("index:posg"));
    let keep = Keep::set(subject_codes(&want).into_iter().step_by(71).take(40));
    let whole = kept_of(&base_ordered_codes(&p).await, QuadColumn::S, &keep);
    assert_eq!(whole.len(), 40, "one row a subject");
    assert_ne!(posg(whole.clone()), whole, "the index's order differs");
    let probe = kept_probe(want[0][1], &[(QuadColumn::S, keep.clone())]);
    let rec = Recorder::start();
    let first = probe_rows(&store, &probe.clone().window(0, Some(5))).await;
    assert_eq!(first, whole[..5], "a first window");
    assert_eq!(keep_paths(&rec), KeepPaths::located(5), "its location");
    for (offset, limit) in [(10, 3), (25, 10), (0, 41)] {
        let read = probe_rows(&store, &probe.clone().window(offset, Some(limit))).await;
        let tag = format!("window {offset}, {limit}");
        assert_eq!(read, slice_of(&whole, offset, limit), "{tag}");
    }
    let rec = Recorder::start();
    assert_eq!(probe_rows(&store, &probe).await, whole, "the whole read");
    assert_eq!(keep_paths(&rec), KeepPaths::passed(want.len()), "one pass");
    let kept = p.keep(QuadColumn::S, &keep).await.unwrap();
    assert_eq!(window_rows(&kept).await, whole, "a keep of the view");
    assert_eq!(served_component(&kept), None, "read off the base");
}

/// A probe of `?p2? <default>` kept to thirty of its subjects on a file whose
/// base's last subject chunk has no probe: the graph, bound past the
/// predicate, has every read locate every subject, so every read gives up
/// at that chunk alike and passes in the index's order, as a keep of the
/// view does.
#[tokio::test]
async fn a_bound_graph_probe_whose_location_gives_up_keeps_the_index_order() {
    let (_dir, path) = write_chunked_store(
        &graphed_quads(20_000),
        5_000,
        Some(IndexType::SecondaryByCopy),
        false,
        Some(Unprobed::LastChunk("s")),
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let default = GraphName::DefaultGraph;
    let view = matched_view(&store, None, Some(&iri("p2")), None, Some(&default)).await;
    assert_eq!(served_component(&view), Some("index:posg"));
    let want = posg(base_ordered_codes(&view).await);
    let keep = Keep::set(subject_codes(&want).into_iter().step_by(61).take(30));
    let whole = kept_of(&want, QuadColumn::S, &keep);
    assert_eq!(whole.len(), 30, "one row a subject");
    let [_, p, _, graph] = want[0];
    let probe = Probe::from(CodePattern::new(None, Some(p), None, Some(graph)))
        .keep(QuadColumn::S, keep.clone());
    for (offset, limit) in [(0, 5), (20, 10), (0, 31)] {
        let read = probe_rows(&store, &probe.clone().window(offset, Some(limit))).await;
        let tag = format!("window {offset}, {limit}");
        assert_eq!(read, slice_of(&whole, offset, limit), "{tag}");
    }
    assert_eq!(probe_rows(&store, &probe).await, whole, "the whole read");
    let kept = view.keep(QuadColumn::S, &keep).await.unwrap();
    assert_eq!(window_rows(&kept).await, whole, "a keep of the view");
    assert_eq!(served_component(&kept), Some("index:posg"), "served");
}

/// A window of a probe of `?p2??` whose object search may not find its
/// first rows: behind a subject keep its pass answers after it, beside an
/// object keep a pass answers (too many codes to search), and inside the
/// runs an earlier object keep found, where its searches may find rows the
/// view does not hold. Each finds every code's rows, and the window holds
/// the slice of the whole kept match. In memory and on file.
#[tokio::test]
async fn a_probe_window_searches_every_code_where_its_rows_may_not_be_first() {
    for (residency, _dir, store) in served_stores().await {
        let (_, want) = p2_view(&store).await;
        let objects = objects_of(&want);
        let six = Keep::set(objects[1..7].iter().copied());
        // The subjects of the last two objects' rows, which the first
        // objects' rows lack.
        let late = Keep::set(
            kept_of(&want, QuadColumn::O, &Keep::set([objects[5], objects[6]]))
                .iter()
                .map(|r| r[0]),
        );
        // The last two objects, beside subjects (no object's code): too many
        // codes to search (102 cost more than a pass over the view's 2,857
        // rows), so a pass answers it.
        let padded = Keep::set(
            [objects[5], objects[6]]
                .into_iter()
                .chain(subject_codes(&want).into_iter().take(100)),
        );
        let apart = Keep::set([objects[1], objects[4]]);
        let between = Keep::set([objects[2], objects[4]]);
        let cases = [
            (
                "a pass behind",
                vec![(QuadColumn::O, six.clone()), (QuadColumn::S, late)],
            ),
            (
                "a pass before",
                vec![(QuadColumn::O, padded), (QuadColumn::O, six.clone())],
            ),
            (
                "runs apart",
                vec![(QuadColumn::O, apart.clone()), (QuadColumn::O, between)],
            ),
        ];
        for (case, keeps) in cases {
            let tag = format!("{residency}, {case}");
            let whole = keeps.iter().fold(want.clone(), |rows, (column, keep)| {
                kept_of(&rows, *column, keep)
            });
            assert!(whole.len() > 10, "{tag}: rows past the window");
            let rec = Recorder::start();
            let probe = kept_probe(want[0][1], &keeps).window(0, Some(10));
            assert_eq!(
                probe_rows(&store, &probe).await,
                whole[..10],
                "{tag}: the rows"
            );
            let searched = keep_paths(&rec).searched;
            let every = match case {
                "runs apart" => vec![kept_of(&want, QuadColumn::O, &apart).len(), whole.len()],
                _ => vec![kept_of(&want, QuadColumn::O, &six).len()],
            };
            assert_eq!(searched, every, "{tag}: every code searched");
        }
    }
}

/// A window of a probe of `?p2? <default>`, which a graph binds past the
/// predicate, kept to subjects located in the base: each located row's graph
/// is read there and another graph's left out, so it locates every subject,
/// and holds the slice of the whole kept match. On file (in memory the
/// probe's match runs its graph check, and a pass answers the subjects of
/// the rows it leaves).
#[tokio::test]
async fn a_probe_window_locates_every_subject_a_bound_graph_narrows() {
    let (_dir, path) = write_store_file(
        graphed_quads(5_000),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let default = GraphName::DefaultGraph;
    let view = matched_view(&store, None, Some(&iri("p2")), None, Some(&default)).await;
    let in_base = base_ordered_codes(&view).await;
    // Subjects of the predicate, one row each: row 9's quad in `g1`, the
    // others' in the default graph.
    let mut codes: Vec<TermCode> = vec![];
    for row in [2, 9, 16, 23] {
        codes.push(code_of(&store, &format!("<http://example.org/s{row:02}>")).await);
    }
    let keep = Keep::set(codes);
    let whole = kept_of(&in_base, QuadColumn::S, &keep);
    assert_eq!(whole.len(), 3, "one subject in another graph");
    let [_, p, _, graph] = in_base[0];
    let probe = Probe::from(CodePattern::new(None, Some(p), None, Some(graph)))
        .keep(QuadColumn::S, keep)
        .window(0, Some(2));
    let rec = Recorder::start();
    assert_eq!(probe_rows(&store, &probe).await, whole[..2], "the rows");
    assert_eq!(keep_paths(&rec), KeepPaths::located(4), "the location");
}

/// A view of `?p2??` kept to six objects, which `index:posg` sorts the run
/// by, six codes waiting: the keep waits for the view's read, none of its
/// codes searched when called, the view counting the rows before it, with a filter pending, in
/// the index's order. A window searches its codes in order only until their
/// runs hold the rows it reaches, as does a capped count, and holds the
/// slice of the whole kept match; a count searches every code. In memory
/// and on file.
#[tokio::test]
async fn a_view_window_stops_its_object_search_at_its_reach() {
    let _min = ForcedWaitingSearchMin::set(6);
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let objects = objects_of(&want);
        let keep = Keep::set(objects[1..7].iter().copied());
        let whole = kept_of(&want, QuadColumn::O, &keep);
        let rows: Vec<usize> = objects[1..7]
            .iter()
            .map(|&o| whole.iter().filter(|r| r[2] == o).count())
            .collect();
        assert!(
            rows.iter().all(|&n| n > 20),
            "{residency}: every run is wide"
        );
        let rec = Recorder::start();
        let kept = p.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(keep_paths(&rec), KeepPaths::default(), "{residency}: waits");
        let stats = kept.view_statistics();
        assert!(stats.pending_filter, "{residency}: a filter pending");
        assert_eq!(stats.rows.exact, None, "{residency}: a bound");
        assert!(stats.rows.upper_bound >= whole.len(), "{residency}: bounds");
        assert_eq!(
            stats.sort_order,
            Some(crate::store::SortOrder::Posg),
            "{residency}: the index's order"
        );
        for (offset, limit) in [
            (0, 10),
            (rows[0] - 5, 10),
            (rows[0] + rows[1], 1),
            (0, whole.len() + 1),
        ] {
            let tag = format!("{residency}: window {offset}, {limit}");
            let kept = p.keep(QuadColumn::O, &keep).await.unwrap();
            let rec = Recorder::start();
            let windowed = kept.window(offset, limit).await.unwrap();
            let searched = KeepPaths::searched(found(&rows, offset + limit));
            assert_eq!(keep_paths(&rec), searched, "{tag}: the search");
            let read = window_rows(&windowed).await;
            assert_eq!(read, slice_of(&whole, offset, limit), "{tag}: the rows");
        }
        let rec = Recorder::start();
        assert_eq!(kept.size_capped(10).await.unwrap(), 10, "{residency}");
        let searched = KeepPaths::searched(rows[0]);
        assert_eq!(keep_paths(&rec), searched, "{residency}: a capped count");
        let rec = Recorder::start();
        assert_eq!(kept.size().await.unwrap(), whole.len(), "{residency}");
        let searched = KeepPaths::searched(whole.len());
        assert_eq!(keep_paths(&rec), searched, "{residency}: a count");
        assert_eq!(window_rows(&kept).await, whole, "{residency}: every row");
    }
}

/// A keep of a view whose search waits runs that search first, as it ran
/// when called: kept to six objects of `?p2??`, six codes waiting, then to
/// half their rows' subjects, the objects are searched, every code, when the subjects are
/// kept, and the subjects, of a view the search narrowed, wait for a pass.
/// A window holds the slice of the whole kept match. In memory and on file.
#[tokio::test]
async fn a_keep_after_a_waiting_search_runs_it_first() {
    let _min = ForcedWaitingSearchMin::set(6);
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let objects = objects_of(&want);
        let six = Keep::set(objects[1..7].iter().copied());
        let searched = kept_of(&want, QuadColumn::O, &six);
        let subjects = Keep::set(subject_codes(&searched).into_iter().step_by(2));
        let whole = kept_of(&searched, QuadColumn::S, &subjects);
        assert!(whole.len() > 10, "{residency}: rows past the window");
        let rec = Recorder::start();
        let kept = p.keep(QuadColumn::O, &six).await.unwrap();
        assert_eq!(rec.count(&Event::SearchWaiting), 1, "{residency}: waits");
        let kept = kept.keep(QuadColumn::S, &subjects).await.unwrap();
        let paths = KeepPaths::searched(searched.len());
        assert_eq!(keep_paths(&rec), paths, "{residency}: the objects searched");
        assert_eq!(
            rec.count(&Event::KeepPending),
            1,
            "{residency}: a pass waits"
        );
        let windowed = kept.window(0, 10).await.unwrap();
        assert_eq!(window_rows(&windowed).await, whole[..10], "{residency}");
    }
}

/// A view's set of the column its run is sorted by waits only from the
/// fewest codes whose searches pay for waiting, past six in production:
/// six objects of `?p2??` are searched when called. Forced to six, five
/// still are, no filter pending, the kept view served by the same index;
/// six wait, a filter pending until a read runs them, after which the view
/// is served by that index too and holds the kept rows. In memory and on
/// file.
#[tokio::test]
async fn a_view_set_waits_from_the_fewest_codes() {
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let objects = objects_of(&want);
        let component = p.view_statistics().served_component;
        assert!(component.is_some(), "{residency}: served");
        let five = Keep::set(objects[1..6].iter().copied());
        let six = Keep::set(objects[1..7].iter().copied());
        let rows = |keep: &Keep| kept_of(&want, QuadColumn::O, keep);
        let rec = Recorder::start();
        p.keep(QuadColumn::O, &six).await.unwrap();
        let searched = KeepPaths::searched(rows(&six).len());
        assert_eq!(
            keep_paths(&rec),
            searched,
            "{residency}: six, in production"
        );
        let _min = ForcedWaitingSearchMin::set(6);
        let rec = Recorder::start();
        let kept = p.keep(QuadColumn::O, &five).await.unwrap();
        let searched = KeepPaths::searched(rows(&five).len());
        assert_eq!(keep_paths(&rec), searched, "{residency}: five");
        assert_eq!(rec.count(&Event::SearchWaiting), 0, "{residency}: five");
        let stats = kept.view_statistics();
        assert!(!stats.pending_filter, "{residency}: five run");
        assert_eq!(stats.served_component, component, "{residency}: five");
        let rec = Recorder::start();
        let kept = p.keep(QuadColumn::O, &six).await.unwrap();
        assert_eq!(keep_paths(&rec), KeepPaths::default(), "{residency}: six");
        assert_eq!(rec.count(&Event::SearchWaiting), 1, "{residency}: six");
        assert!(
            kept.view_statistics().pending_filter,
            "{residency}: pending"
        );
        assert_eq!(window_rows(&kept).await, rows(&six), "{residency}: rows");
        let stats = kept.view_statistics();
        assert!(!stats.pending_filter, "{residency}: run by the read");
        assert_eq!(stats.served_component, component, "{residency}: six");
    }
}

/// A view's lookup that no read of the kept view's first rows may stop, or
/// that changes how its rows are read, runs when called, as before: a
/// search of a window of `?p2??` (the runs of its codes hold rows the window
/// lacks), a range's (found at once), a pinned code's, a subject set of the
/// whole view located in the base (which its statistics then read off the
/// base, counted exactly, in base order), and one of the base's unserved
/// view, which a reader may count exactly before any read. In memory and on
/// file.
#[tokio::test]
async fn a_view_lookup_no_read_can_stop_runs_when_called() {
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let objects = objects_of(&want);
        let window = p.window(5, 300).await.unwrap();
        let set = Keep::set([objects[1], objects[4]]);
        let rec = Recorder::start();
        window.keep(QuadColumn::O, &set).await.unwrap();
        let rows = kept_of(&want[5..305], QuadColumn::O, &set).len();
        let searched = KeepPaths::searched(rows);
        assert_eq!(keep_paths(&rec), searched, "{residency}: a window's");
        let range = Keep::range(objects[2]..objects[5]);
        let rec = Recorder::start();
        p.keep(QuadColumn::O, &range).await.unwrap();
        let searched = KeepPaths::searched(kept_of(&want, QuadColumn::O, &range).len());
        assert_eq!(keep_paths(&rec), searched, "{residency}: a range's");
        let rec = Recorder::start();
        p.keep(QuadColumn::P, &Keep::set([want[0][1]]))
            .await
            .unwrap();
        assert_eq!(keep_paths(&rec), KeepPaths::pinned(), "{residency}: pinned");
        let subjects = Keep::set(subject_codes(&want).into_iter().step_by(50).take(40));
        let rec = Recorder::start();
        let located = p.keep(QuadColumn::S, &subjects).await.unwrap();
        assert_eq!(
            keep_paths(&rec),
            KeepPaths::located(40),
            "{residency}: located"
        );
        let stats = located.view_statistics();
        assert_eq!(stats.rows.exact, Some(40), "{residency}: counted");
        assert_eq!(stats.served_component, None, "{residency}: off the base");
        assert_eq!(
            stats.sort_order,
            Some(crate::store::SortOrder::Spog),
            "{residency}: base order"
        );
        let base = matched_view(&store, None, None, None, None).await;
        let located = base.keep(QuadColumn::S, &subjects).await.unwrap();
        let stats = located.view_statistics();
        let rows = kept_of(&base_ordered_codes(&base).await, QuadColumn::S, &subjects).len();
        assert_eq!(
            stats.rows.exact,
            Some(rows),
            "{residency}: the base's, counted"
        );
        assert!(!stats.pending_filter, "{residency}: none pending");
    }
}
