//! Keeps of a served view filter its rows in the index's order and stay
//! served, and compose with windows, partitions and each other; a subject
//! set kept of a view's whole run whose sort keys put the subject behind
//! the object is located in the base instead, and reads in base order, as
//! is one kept of a by-reference index's whole run, whose ids stay unread
//! (`reference.rs`).

mod one_order;
mod pieces;
mod reaching;
mod reference;

use super::*;
use crate::store::query::planner::{Question, decide};

/// A keep of a served view filters its rows in the index's order and stays
/// served: its count sorts no ids, its streams and quads read the kept rows
/// in order, a window of it slices them and a keep of a window filters the
/// window. In memory and on file.
#[tokio::test]
async fn keeps_filter_index_order() {
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let sparse = Keep::set(objects_of(&want).into_iter().step_by(3));
        let filtered: Vec<_> = want
            .iter()
            .copied()
            .filter(|r| sparse.admits(r[2]))
            .collect();
        assert!(
            !filtered.is_empty() && filtered.len() < want.len(),
            "{residency}"
        );
        let kept = p.keep(QuadColumn::O, &sparse).await.unwrap();
        assert_eq!(row_list(&kept).await, filtered, "{residency}");
        assert_eq!(served_component(&kept), Some("index:posg"), "{residency}");
        let rec = Recorder::start();
        assert_eq!(kept.size().await.unwrap(), filtered.len(), "{residency}");
        assert_eq!(
            ids_sorted(&rec),
            0,
            "{residency}: a kept view counts without a sort"
        );
        assert_eq!(
            collect_code_chunks(&kept, &QuadColumn::ALL, 64).await.0,
            filtered,
            "{residency}: chunks"
        );
        let window = kept.window(2, 7).await.unwrap();
        assert_eq!(row_list(&window).await, filtered[2..9], "{residency}");
        assert_eq!(served_component(&window), Some("index:posg"), "{residency}");
        let window_then_keep = p
            .window(5, 300)
            .await
            .unwrap()
            .keep(QuadColumn::O, &sparse)
            .await
            .unwrap();
        let want_window: Vec<_> = want[5..305]
            .iter()
            .copied()
            .filter(|r| sparse.admits(r[2]))
            .collect();
        assert_eq!(
            row_list(&window_then_keep).await,
            want_window,
            "{residency}: a keep of a window"
        );
        // The view's quads are in its rows' order, so the kept quads are the
        // ones at the kept rows' places.
        let quads = p.quads_vec().await.unwrap();
        let want_quads: Vec<Quad> = want
            .iter()
            .zip(&quads)
            .filter(|(row, _)| sparse.admits(row[2]))
            .map(|(_, quad)| quad.clone())
            .collect();
        assert_eq!(
            kept.quads_vec().await.unwrap(),
            want_quads,
            "{residency}: the kept quads, in order"
        );
    }
}

/// Keeps compose: `keep_many`, partitions of a kept view, its code chunks
/// and decoded quads all follow the filtered index order, and a keep that
/// admits none of the view's rows is empty.
#[tokio::test]
async fn memory_keeps_compose() {
    let (_dir, store) = memory_store(LayoutStrategy::Dictionary).await;
    let (p, want) = p2_view(&store).await;
    let objects = objects_of(&want);
    let sparse = Keep::set(objects.iter().step_by(2).copied());
    let subjects: Vec<TermCode> = want
        .iter()
        .map(|r| r[0])
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let lower = Keep::range(subjects[0]..subjects[subjects.len() / 2]);
    let both = p
        .keep_many(&[
            (QuadColumn::O, sparse.clone()),
            (QuadColumn::S, lower.clone()),
        ])
        .await
        .unwrap();
    let filtered: Vec<_> = want
        .iter()
        .copied()
        .filter(|r| sparse.admits(r[2]) && lower.admits(r[0]))
        .collect();
    assert!(!filtered.is_empty());
    assert_eq!(row_list(&both).await, filtered);
    assert_eq!(served_component(&both), Some("index:posg"));
    assert_eq!(
        collect_code_chunks(&both, &QuadColumn::ALL, 64).await.0,
        filtered
    );
    assert_eq!(partition_rows(&both, 3).await.1, filtered);
    let dict = both.dict_reader().unwrap();
    let codes: [vortex_buffer::Buffer<TermCode>; 4] =
        std::array::from_fn(|c| filtered.iter().map(|r| r[c]).collect());
    let rows: Vec<Row> = decoded_rows(&codes, &dict).await;
    let quads = tuple_rows(&both.quads_vec().await.unwrap());
    assert_eq!(quads, rows, "the decoded quads, in order");
    // A window of the kept rows small enough to read point by point.
    let small = tuple_rows(&both.window(3, 10).await.unwrap().quads_vec().await.unwrap());
    assert_eq!(small, rows[3..13], "a small kept window's quads, in order");

    let outside = Keep::set([objects[0] + 1_000_000]);
    let none = p.keep(QuadColumn::O, &outside).await.unwrap();
    assert_eq!(none.size().await.unwrap(), 0);
}

/// The code of the N-Triples spelling `term` in `store`'s dictionary.
async fn code_of(store: &VortexRdfStore, term: &str) -> TermCode {
    let dict = store.dict_reader().unwrap();
    dict.encode(term).await.unwrap().expect(term)
}

/// How the keeps of served views answered while `rec` recorded: how many
/// were answered by a pinned code, the rows each search kept, the base rows
/// each location found, and the rows each pass tested.
#[derive(Debug, Default, PartialEq, Eq)]
struct KeepPaths {
    pinned: usize,
    searched: Vec<usize>,
    located: Vec<usize>,
    passed: Vec<usize>,
}

impl KeepPaths {
    /// One keep, answered by the pinned code.
    fn pinned() -> Self {
        Self {
            pinned: 1,
            ..Self::default()
        }
    }

    /// One keep, which searched and kept `rows` rows.
    fn searched(rows: usize) -> Self {
        Self {
            searched: vec![rows],
            ..Self::default()
        }
    }

    /// One keep, which located `rows` base rows.
    fn located(rows: usize) -> Self {
        Self {
            located: vec![rows],
            ..Self::default()
        }
    }

    /// One keep, which tested `rows` rows.
    fn passed(rows: usize) -> Self {
        Self {
            passed: vec![rows],
            ..Self::default()
        }
    }
}

fn keep_paths(rec: &Recorder) -> KeepPaths {
    KeepPaths {
        pinned: rec.count(&Event::ServedKeepPinned),
        searched: rec.picked(|e| match e {
            Event::ServedKeepSearched(rows) => Some(*rows),
            _ => None,
        }),
        located: rec.picked(|e| match e {
            Event::SubjectsLocated(rows) => Some(*rows),
            _ => None,
        }),
        passed: rec.picked(|e| match e {
            Event::ServedKeepPass(rows) => Some(*rows),
            _ => None,
        }),
    }
}

/// `view` kept to the codes of `column` that `keep` admits, the keep run: a
/// pass keep waits for a read, and the kept view's count runs it.
async fn kept_now(view: &VortexRdfStore, column: QuadColumn, keep: &Keep) -> VortexRdfStore {
    let kept = view.keep(column, keep).await.unwrap();
    kept.size().await.unwrap();
    kept
}

/// `view` kept to the codes of `column` that `keep` admits and the keep run
/// ([`kept_now`]), beside how the keep answered ([`keep_paths`]).
async fn keep_recorded(
    view: &VortexRdfStore,
    column: QuadColumn,
    keep: &Keep,
) -> (VortexRdfStore, KeepPaths) {
    let rec = Recorder::start();
    let kept = kept_now(view, column, keep).await;
    (kept, keep_paths(&rec))
}

/// That a keep of a served view answered as `want` says (`paths`, from
/// [`keep_recorded`]) and `kept` holds `expected`, the rows brute force
/// keeps, in the view's order: read, counted, and served by `component`
/// when it kept any.
async fn assert_kept(
    kept: &VortexRdfStore,
    paths: KeepPaths,
    want: KeepPaths,
    expected: &[[TermCode; 4]],
    component: &str,
    tag: &str,
) {
    assert_eq!(paths, want, "{tag}: the access path");
    assert_eq!(window_rows(kept).await, expected, "{tag}: the rows");
    if !expected.is_empty() {
        assert_eq!(served_component(kept), Some(component), "{tag}: served");
        assert_eq!(kept.size().await.unwrap(), expected.len(), "{tag}: size");
    }
}

/// That a keep of a served view's whole run was located in the base as
/// `want` says (`paths`, from [`keep_recorded`]) and `kept` holds
/// `expected`, the rows brute force keeps, in base order, as a view on the
/// base when it kept any: unserved, read in `Spog` order, no filter left
/// pending, and counted.
async fn assert_located(
    kept: &VortexRdfStore,
    paths: KeepPaths,
    want: KeepPaths,
    expected: &[[TermCode; 4]],
    tag: &str,
) {
    assert_eq!(paths, want, "{tag}: the access path");
    assert_eq!(window_rows(kept).await, expected, "{tag}: the rows");
    if !expected.is_empty() {
        let stats = kept.view_statistics();
        assert_eq!(stats.served_component, None, "{tag}: unserved");
        assert_eq!(
            stats.sort_order,
            Some(crate::store::SortOrder::Spog),
            "{tag}: base order"
        );
        assert!(!stats.pending_filter, "{tag}: no filter pending");
        assert_eq!(kept.size().await.unwrap(), expected.len(), "{tag}: size");
    }
}

/// That a keep of a served view tested the rows the view covers, once
/// (`paths`, from [`keep_recorded`]), and `kept` holds `expected`, the rows
/// brute force keeps, in the view's order: read, counted, and served by
/// `component` when it kept any.
async fn assert_passed_once(
    kept: &VortexRdfStore,
    paths: KeepPaths,
    expected: &[[TermCode; 4]],
    component: &str,
    tag: &str,
) {
    assert!(
        paths.pinned == 0
            && paths.searched.is_empty()
            && paths.located.is_empty()
            && paths.passed.len() == 1,
        "{tag}: one pass, {paths:?}"
    );
    assert_eq!(window_rows(kept).await, expected, "{tag}: the rows");
    if !expected.is_empty() {
        assert_eq!(served_component(kept), Some(component), "{tag}: served");
        assert_eq!(kept.size().await.unwrap(), expected.len(), "{tag}: size");
    }
}

/// An object keep of a predicate's served view (`?p2??`, which `index:posg`
/// serves in (p, o, s, g) order, so the object is the sort key after its
/// predicate) keeps the runs of its codes inside the view's run, found by
/// binary search, and tests none of the view's rows: it keeps the rows brute
/// force keeps, in the index's order, and stays served. A code no row holds
/// keeps nothing: searched for beside held codes, and, alone and outside the
/// column's bounds, settled by them unsearched. So too over a window of the
/// view and over a view a subject keep narrowed to rows scattered over the
/// run. In memory and on file.
#[tokio::test]
async fn object_keeps_search_the_predicate_run() {
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let objects = objects_of(&want);
        // The predicate's code: the object of no row.
        let absent = want[0][1];
        let subjects = Keep::set(subject_codes(&want).into_iter().step_by(3));
        let views = [
            ("view", p.clone(), want.clone()),
            (
                "window",
                p.window(5, 300).await.unwrap(),
                want[5..305].to_vec(),
            ),
            (
                "subject-kept",
                kept_now(&p, QuadColumn::S, &subjects).await,
                brute_keep(&want, QuadColumn::S, &subjects),
            ),
        ];
        for (shape, view, rows) in views {
            for keep in [
                Keep::set([objects[1], objects[4]]),
                Keep::set([objects[0], objects[objects.len() - 1], absent]),
                Keep::range(objects[2]..objects[5]),
            ] {
                let tag = format!("{residency}, {shape}: {keep:?}");
                let (kept, paths) = keep_recorded(&view, QuadColumn::O, &keep).await;
                let expected = brute_keep(&rows, QuadColumn::O, &keep);
                let searched = KeepPaths::searched(expected.len());
                assert_kept(&kept, paths, searched, &expected, "index:posg", &tag).await;
            }
            let tag = format!("{residency}, {shape}: absent");
            let (kept, paths) = keep_recorded(&view, QuadColumn::O, &Keep::set([absent])).await;
            assert_kept(&kept, paths, KeepPaths::default(), &[], "index:posg", &tag).await;
        }
    }
}

/// An object keep of a predicate's served view (`?p2??`, sorted by object
/// inside its run) that is a set of consecutive codes is searched as the
/// range it fills, at its two ends, however many codes it holds: unpriced
/// by its codes, it keeps the rows brute force keeps, in the index's order,
/// and stays served. As many codes with gaps between them cost more to
/// search than testing the view's rows, which a pass does. Over the view
/// and a window of it, in memory and on file.
#[tokio::test]
async fn a_set_of_consecutive_objects_is_searched_as_the_range_it_fills() {
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        // A thousand codes from the second object's, most no row's object.
        let from = objects_of(&want)[1];
        let consecutive = Keep::set(from..from + 1_000);
        let gapped = Keep::set((from..from + 2_000).step_by(2));
        let window = p.window(5, 300).await.unwrap();
        for (shape, view, rows) in [("view", &p, &want[..]), ("window", &window, &want[5..305])] {
            let tag = format!("{residency}, {shape}");
            let rec = Recorder::start();
            let (kept, paths) = keep_recorded(view, QuadColumn::O, &consecutive).await;
            let expected = brute_keep(rows, QuadColumn::O, &consecutive);
            let searched = KeepPaths::searched(expected.len());
            assert_kept(&kept, paths, searched, &expected, "index:posg", &tag).await;
            let priced = rec.count_where(|e| {
                matches!(
                    e,
                    Event::Planned {
                        question: Question::ServedSearch { .. },
                        ..
                    }
                )
            });
            assert_eq!(priced, 0, "{tag}: priced as a range");
            drop(rec);
            let (kept, paths) = keep_recorded(view, QuadColumn::O, &gapped).await;
            let expected = brute_keep(rows, QuadColumn::O, &gapped);
            assert_passed_once(&kept, paths, &expected, "index:posg", &tag).await;
        }
    }
}

/// A small subject keep of a predicate's whole served view (`?p2??`, whose
/// run is sorted by object before subject) is located in the subject-sorted
/// base: each subject's run found by binary search, narrowed to the view's
/// predicate the same way. It keeps the rows brute force keeps, in base
/// order, as a view on the base (unserved, read in `Spog` order), and tests
/// none of the view's rows; a subject of another predicate, and a code no
/// subject has, keep nothing. A window of the view, and a view an object
/// keep narrowed, test their rows instead, in the index's order, and stay
/// served. In memory and on file.
#[tokio::test]
async fn subject_keeps_of_a_predicate_view_locate_in_the_base() {
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let subjects = subject_codes(&want);
        // A subject of `p3` (row 3): in the base, not in the view.
        let other = code_of(&store, "<http://example.org/s03>").await;
        // A subject of `p2` (row 51).
        let s51 = code_of(&store, "<http://example.org/s51>").await;
        // The predicate's code: no subject.
        let absent = want[0][1];
        let in_base = base_ordered_codes(&p).await;
        let objects = objects_of(&want);
        let object_keep = Keep::set([objects[2], objects[6]]);
        let views = [
            ("view", p.clone(), want.clone()),
            (
                "window",
                p.window(100, 1_000).await.unwrap(),
                want[100..1_100].to_vec(),
            ),
            (
                "object-kept",
                p.keep(QuadColumn::O, &object_keep).await.unwrap(),
                brute_keep(&want, QuadColumn::O, &object_keep),
            ),
        ];
        for (shape, view, rows) in views {
            // A few of the predicate's subjects, one of the narrowed view's
            // own, another predicate's subject and a code no subject has:
            // the whole view locates them, a narrowed one tests its rows.
            let sets = [
                vec![subjects[0], s51, subjects[500], other],
                vec![
                    subjects[subjects.len() - 1],
                    rows[rows.len() / 2][0],
                    absent,
                ],
            ];
            for codes in sets {
                let tag = format!("{residency}, {shape}: {codes:?}");
                let keep = Keep::set(codes.iter().copied());
                let (kept, paths) = keep_recorded(&view, QuadColumn::S, &keep).await;
                if shape == "view" {
                    // Every row of the predicate's subjects among the
                    // codes is located.
                    let located = KeepPaths::located(keep.set_len_in(&subjects));
                    let expected = brute_keep(&in_base, QuadColumn::S, &keep);
                    assert_located(&kept, paths, located, &expected, &tag).await;
                } else {
                    let expected = brute_keep(&rows, QuadColumn::S, &keep);
                    assert_passed_once(&kept, paths, &expected, "index:posg", &tag).await;
                }
            }
        }
        // Subjects without a row in the view, none of the predicate's:
        // located all the same, they keep nothing, the empty view.
        let codes = [other, absent];
        let tag = format!("{residency}: {codes:?}, none in the view");
        let keep = Keep::set(codes);
        let (kept, paths) = keep_recorded(&p, QuadColumn::S, &keep).await;
        assert_located(&kept, paths, KeepPaths::located(0), &[], &tag).await;
        assert_eq!(kept.size().await.unwrap(), 0, "{tag}: size");
        assert_eq!(
            kept.view_statistics(),
            p.empty_view().view_statistics(),
            "{tag}: the empty view"
        );
        // More codes than cost less to locate than testing the view's
        // rows: every row of the predicate's run is tested.
        let many = Keep::set(subject_codes(&want).into_iter().step_by(2));
        let (kept, paths) = keep_recorded(&p, QuadColumn::S, &many).await;
        let tag = format!("{residency}: a dense set, tested row by row");
        let expected = brute_keep(&want, QuadColumn::S, &many);
        let passed = KeepPaths::passed(subjects.len());
        assert_kept(&kept, paths, passed, &expected, "index:posg", &tag).await;
    }
}

/// A subject keep of a view a graph bound beside its predicate leaves
/// scattered over the predicate's run (`?p2? <default>` of
/// [`graphed_quads`], whose every third quad is in `g1`) is located in the
/// base as well: each located row's graph is read there, and the rows of
/// another graph left out. The view is served in memory as on file; the
/// kept rows are the ones brute force keeps, in base order, as a view on
/// the base with no filter left pending, none tested.
#[tokio::test]
async fn subject_keeps_of_a_graph_bound_view_locate_in_the_base() {
    let quads = graphed_quads(5_000);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let memory = built_store(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let default = GraphName::DefaultGraph;
    for (residency, store) in [("file", file), ("memory", memory)] {
        let view = matched_view(&store, None, Some(&iri("p2")), None, Some(&default)).await;
        assert_eq!(served_component(&view), Some("index:posg"), "{residency}");
        let in_base = base_ordered_codes(&view).await;
        let (_, every_graph) = p2_view(&store).await;
        // Subjects of the predicate (rows 7k + 2), one row each: row 9's
        // quad in `g1` (every third row), the others' in the default graph.
        let mut codes: Vec<TermCode> = vec![];
        for row in [2, 9, 16, 23] {
            codes.push(code_of(&store, &format!("<http://example.org/s{row:02}>")).await);
        }
        let keep = Keep::set(codes);
        let (kept, paths) = keep_recorded(&view, QuadColumn::S, &keep).await;
        let expected = brute_keep(&in_base, QuadColumn::S, &keep);
        assert!(
            !expected.is_empty() && expected.len() < keep.set_len_in(&subject_codes(&every_graph)),
            "{residency}: some located rows are in another graph"
        );
        assert_located(&kept, paths, KeepPaths::located(4), &expected, residency).await;
    }
}

/// The quads of `hub`: `view` subjects with one row each in the default
/// graph, and 32 hubs (`h00` to `h31`) with one row there, their objects
/// running against their subjects' order, and `spread` rows each in `g1`.
fn hub_quads(view: usize, spread: usize) -> Vec<Quad> {
    let hub = "http://example.org/hub";
    let mut quads: Vec<Quad> = (0..view)
        .map(|i| {
            let subject = format!("http://example.org/a{i:04}");
            make_quad(
                &subject,
                hub,
                &format!("object {i}"),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    for h in 0..32 {
        let subject = format!("http://example.org/h{h:02}");
        let home = format!("home {:02}", 31 - h);
        quads.push(make_quad(&subject, hub, &home, GraphName::DefaultGraph));
        for i in 0..spread {
            quads.push(make_quad(
                &subject,
                hub,
                &format!("object {i}"),
                iri_graph("g1"),
            ));
        }
    }
    quads
}

/// A subject keep of a graph-bound view (`?hub? <default>`, 132 rows) is
/// located while the subjects' rows of the predicate in every graph, whose
/// graphs it reads at 3 rows of the pass a row, cost no more than testing
/// the view's rows: 8 hubs hold 2,408 rows (301 each), 7,224 rows of the
/// pass, within the view's 132 and the pass's 8,192 more. All 32 hubs hold
/// 9,632, past them: the view's rows are tested, served, in the index's
/// order, which runs the hubs in reverse. In memory and on file.
#[tokio::test]
async fn graph_bound_locations_weigh_the_rows_they_read() {
    let quads = hub_quads(100, 300);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let memory = built_store(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let default = GraphName::DefaultGraph;
    for (residency, store) in [("file", file), ("memory", memory)] {
        let view = matched_view(&store, None, Some(&iri("hub")), None, Some(&default)).await;
        assert_eq!(served_component(&view), Some("index:posg"), "{residency}");
        assert_eq!(view.size().await.unwrap(), 132, "{residency}");
        let mut hubs: Vec<TermCode> = vec![];
        for h in 0..32 {
            hubs.push(code_of(&store, &format!("<http://example.org/h{h:02}>")).await);
        }

        let few = Keep::set(hubs[..8].iter().copied());
        let (kept, paths) = keep_recorded(&view, QuadColumn::S, &few).await;
        let expected = brute_keep(&base_ordered_codes(&view).await, QuadColumn::S, &few);
        assert_eq!(expected.len(), 8, "{residency}: one row a hub in the view");
        let tag = format!("{residency}: 8 hubs");
        assert_located(&kept, paths, KeepPaths::located(8 * 301), &expected, &tag).await;

        let all = Keep::set(hubs.iter().copied());
        let (kept, paths) = keep_recorded(&view, QuadColumn::S, &all).await;
        let expected = brute_keep(&window_rows(&view).await, QuadColumn::S, &all);
        assert_ne!(
            expected,
            brute_keep(&base_ordered_codes(&view).await, QuadColumn::S, &all)
        );
        let tag = format!("{residency}: 32 hubs");
        assert_passed_once(&kept, paths, &expected, "index:posg", &tag).await;
    }
}

/// A located subject keep reads its rows in one order, base order, through
/// every read: its code rows, code chunks, partitions, a window, decoded
/// quads, a second keep alike, and a keep of its rows. The subjects chosen
/// (rows 2 to 51 of `p2`, one row each) hold their objects out of subject
/// order, so the index's order would differ. In memory and on file.
#[tokio::test]
async fn located_subject_keeps_read_in_one_order() {
    for (residency, _dir, store) in served_stores().await {
        let tag = residency.to_string();
        let (p, _) = p2_view(&store).await;
        let mut codes: Vec<TermCode> = vec![];
        for row in [2, 9, 16, 23, 30, 37, 44, 51] {
            codes.push(code_of(&store, &format!("<http://example.org/s{row:02}>")).await);
        }
        let keep = Keep::set(codes);
        let (kept, paths) = keep_recorded(&p, QuadColumn::S, &keep).await;
        let expected = brute_keep(&base_ordered_codes(&p).await, QuadColumn::S, &keep);
        assert_ne!(expected, posg(expected.clone()), "{tag}: the orders differ");
        assert_located(&kept, paths, KeepPaths::located(8), &expected, &tag).await;
        assert_eq!(row_list(&kept).await, expected, "{tag}: code rows");
        assert_eq!(
            collect_code_chunks(&kept, &QuadColumn::ALL, 3).await.0,
            expected,
            "{tag}: chunks"
        );
        assert_eq!(
            partition_rows(&kept, 3).await.1,
            expected,
            "{tag}: partitions"
        );
        assert_eq!(
            row_list(&kept.window(1, 4).await.unwrap()).await,
            expected[1..5],
            "{tag}: a window"
        );
        let dict = kept.dict_reader().unwrap();
        let columns: [vortex_buffer::Buffer<TermCode>; 4] =
            std::array::from_fn(|c| expected.iter().map(|r| r[c]).collect());
        assert_eq!(
            tuple_rows(&kept.quads_vec().await.unwrap()),
            decoded_rows(&columns, &dict).await,
            "{tag}: the decoded quads"
        );
        let again = p.keep(QuadColumn::S, &keep).await.unwrap();
        assert_eq!(row_list(&again).await, expected, "{tag}: a second keep");
        let objects = Keep::set([expected[0][2], expected[expected.len() - 1][2]]);
        let both = p
            .keep_many(&[
                (QuadColumn::S, keep.clone()),
                (QuadColumn::O, objects.clone()),
            ])
            .await
            .unwrap();
        assert_eq!(
            row_list(&both).await,
            brute_keep(&expected, QuadColumn::O, &objects),
            "{tag}: a keep of the located rows"
        );
    }
}

/// A subject keep of a view whose run is sorted by subject after its bound
/// terms (`?s p2 "object 3"`, which `index:posg` serves, and
/// `?s ?p "object 3"`, which `index:ospg` serves) is searched inside the
/// view's run, as an object keep of a predicate's view is: the rows brute
/// force keeps, in the view's order, served, none tested; a code outside the
/// column's bounds alone is settled by them unsearched. In memory and on
/// file.
#[tokio::test]
async fn subject_keeps_search_runs_sorted_by_subject() {
    let (p2, o3) = (iri("p2"), plain_literal("object 3"));
    for (residency, _dir, store) in served_stores().await {
        let views = [
            (
                "?s p2 o3",
                matched_view(&store, None, Some(&p2), Some(&o3), None).await,
                "index:posg",
            ),
            (
                "?s ?p o3",
                matched_view(&store, None, None, Some(&o3), None).await,
                "index:ospg",
            ),
        ];
        for (shape, view, component) in views {
            assert_eq!(
                served_component(&view),
                Some(component),
                "{residency}, {shape}"
            );
            let rows = row_list(&view).await;
            let subjects = subject_codes(&rows);
            let absent = code_of(&store, "<http://example.org/p2>").await;
            for keep in [
                Keep::set(
                    subjects
                        .iter()
                        .copied()
                        .step_by(subjects.len().div_ceil(16)),
                ),
                Keep::set([subjects[1], absent]),
                Keep::range(subjects[3]..subjects[40]),
            ] {
                let tag = format!("{residency}, {shape}: {keep:?}");
                let (kept, paths) = keep_recorded(&view, QuadColumn::S, &keep).await;
                let expected = brute_keep(&rows, QuadColumn::S, &keep);
                let searched = KeepPaths::searched(expected.len());
                assert_kept(&kept, paths, searched, &expected, component, &tag).await;
            }
            let tag = format!("{residency}, {shape}: absent");
            let (kept, paths) = keep_recorded(&view, QuadColumn::S, &Keep::set([absent])).await;
            assert_kept(&kept, paths, KeepPaths::default(), &[], component, &tag).await;
        }
    }
}

/// A keep on a column the view's terms pin (the predicate of `?p2??`) is
/// answered by the pinned code: the view as it is when the keep admits it,
/// else the empty view, with no row tested. In memory and on file.
#[tokio::test]
async fn keeps_on_a_pinned_column_take_the_view_or_nothing() {
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let p2 = want[0][1];
        for (keep, expected) in [
            (Keep::set([p2.saturating_sub(1), p2]), want.clone()),
            (Keep::range(p2..p2 + 1), want.clone()),
            (Keep::set([p2 + 1]), vec![]),
        ] {
            let tag = format!("{residency}: {keep:?}");
            let (kept, paths) = keep_recorded(&p, QuadColumn::P, &keep).await;
            assert_kept(
                &kept,
                paths,
                KeepPaths::pinned(),
                &expected,
                "index:posg",
                &tag,
            )
            .await;
        }
    }
}

/// How many of the codes a set keep admits `codes` (ascending) holds.
trait SetLen {
    fn set_len_in(&self, codes: &[TermCode]) -> usize;
}

impl SetLen for Keep {
    fn set_len_in(&self, codes: &[TermCode]) -> usize {
        codes.iter().filter(|&&code| self.admits(code)).count()
    }
}

/// `products` products of a catalogue, BSBM-shaped: each a label, a
/// producer, one to four features of forty and two types, so a subject has
/// many rows, and a predicate one to four objects a subject.
fn catalogue_quads(products: usize) -> Vec<Quad> {
    let mut quads = Vec::new();
    for k in 0..products {
        let s = format!("http://example.org/product{k:05}");
        let mut add = |p: &str, o: String| {
            quads.push(make_quad(
                &s,
                &format!("http://example.org/{p}"),
                &o,
                GraphName::DefaultGraph,
            ));
        };
        add("label", format!("product {k}"));
        add("producer", format!("producer {}", k % 13));
        for j in 0..=(k % 4) {
            add("feature", format!("feature {:02}", (k * 7 + j * 11) % 40));
        }
        add("type", "Product".to_string());
        add("type", format!("type {}", k % 5));
    }
    quads
}

/// Over a BSBM-shaped catalogue ([`catalogue_quads`]) built in memory, read
/// into memory and on file, a keep of each served view the explore queries
/// match keeps the rows brute force keeps, in the view's order, through one
/// access path: a subject keep of `?s feature ?o` and `?s type ?o` (several
/// rows a subject) is located while the set is small, its rows read in base
/// order off the base, a subject keep of `?s feature "feature 03"` and `?s ?p
/// "feature 03"` and an object keep of `?s feature ?o` searched, an object
/// keep of a view binding the object answered by its code, and each is tested
/// row by row once its lookups would not cost less: past 64 codes plus one
/// per 128 rows, searched or located.
#[tokio::test]
async fn keeps_of_a_catalogue_follow_brute_force() {
    let quads = catalogue_quads(3_000);
    let (_dir, stores) = residencies(
        &quads,
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    )
    .await;
    let (feature, kind) = (iri("feature"), iri("type"));
    let f03 = plain_literal("feature 03");
    for (residency, store) in stores {
        let views = [
            ("?s feature ?o", Some(&feature), None),
            ("?s type ?o", Some(&kind), None),
            ("?s feature f03", Some(&feature), Some(&f03)),
            ("?s ?p f03", None, Some(&f03)),
        ];
        for (shape, p, o) in views {
            let view = matched_view(&store, None, p, o, None).await;
            let component = served_component(&view);
            assert!(component.is_some(), "{residency}, {shape}: served");
            let rows = read_order_codes(&view).await;
            let in_base = base_ordered_codes(&view).await;
            // The rows the view's run covers, which the rules weigh a keep's
            // lookups against.
            let size = rows.len();
            let subjects = subject_codes(&rows);
            let objects = objects_of(&rows);
            let mut keeps = vec![];
            for n in [1, 3, 10, 40, 400] {
                let step = (subjects.len() / n).max(1);
                keeps.push((
                    QuadColumn::S,
                    Keep::set(subjects.iter().copied().step_by(step)),
                ));
                let step = (objects.len() / n).max(1);
                keeps.push((
                    QuadColumn::O,
                    Keep::set(objects.iter().copied().step_by(step)),
                ));
            }
            keeps.push((
                QuadColumn::S,
                Keep::range(subjects[1]..subjects[subjects.len() / 3]),
            ));
            keeps.push((
                QuadColumn::O,
                Keep::range(objects[0]..objects[objects.len() / 2]),
            ));
            // Several ranges: of the subjects, and about the first and the
            // last object, which are one range where the view holds one
            // object.
            let (third, half) = (subjects.len() / 3, subjects.len() / 2);
            keeps.push((
                QuadColumn::S,
                Keep::ranges([
                    subjects[1]..subjects[third],
                    subjects[half]..subjects[half + third / 2],
                ]),
            ));
            let (first, last) = (objects[0], objects[objects.len() - 1]);
            keeps.push((
                QuadColumn::O,
                Keep::ranges([first..first + 3, last - 1..last + 2]),
            ));
            for (column, keep) in keeps {
                let tag = format!("{residency}, {shape}: {column:?} {keep:?}");
                let (kept, paths) = keep_recorded(&view, column, &keep).await;
                // The searches a set or several ranges are priced at: one a
                // code, two a range of several.
                let codes = match &keep {
                    Keep::Set(codes) => codes.len(),
                    Keep::Range(..) => 0,
                    Keep::Ranges(ranges) => 2 * ranges.iter().len(),
                };
                let searchable = decide(Question::ServedSearch {
                    codes,
                    rows: size,
                    pending: false,
                })
                .is_lookup();
                let sorted = matches!(
                    (shape, column),
                    ("?s feature ?o", QuadColumn::O)
                        | ("?s type ?o", QuadColumn::O)
                        | ("?s feature f03", QuadColumn::S)
                        | ("?s ?p f03", QuadColumn::S)
                );
                let pinned = column == QuadColumn::O && shape.ends_with("f03");
                // A subject set of a view whose run sorts the subject
                // behind the object is located while it is small, and
                // read in base order off the base.
                let located = column == QuadColumn::S
                    && !sorted
                    && matches!(keep, Keep::Set(_))
                    && codes > 0
                    && decide(Question::ServedLocate {
                        subjects: codes,
                        rows: size,
                    })
                    .is_lookup();
                let expected = brute_keep(if located { &in_base } else { &rows }, column, &keep);
                assert_eq!(window_rows(&kept).await, expected, "{tag}");
                if !expected.is_empty() {
                    let served = if located { None } else { component };
                    assert_eq!(served_component(&kept), served, "{tag}");
                }
                // An empty keep is the empty view, with no path asked.
                if keep.is_empty() {
                    assert_eq!(paths, KeepPaths::default(), "{tag}");
                    continue;
                }
                let answered =
                    paths.pinned + paths.searched.len() + paths.located.len() + paths.passed.len();
                assert_eq!(answered, 1, "{tag}: one access path, {paths:?}");
                if pinned {
                    assert_eq!(paths.pinned, 1, "{tag}: pinned");
                } else if sorted && (searchable || codes == 0) {
                    assert_eq!(paths.searched, vec![expected.len()], "{tag}: searched");
                } else if located {
                    assert_eq!(paths.located.len(), 1, "{tag}: located");
                } else if !sorted {
                    assert_eq!(paths.passed.len(), 1, "{tag}: tested");
                }
            }
        }
    }
}

/// A served view searches several ranges of the column its run sorts while
/// their searches, two a range, cost less than its pass: over `?s feature
/// "feature 03"`'s rows, fewer than 256, 32 ranges of subjects (64 searches,
/// the pass's fixed cost) are searched, and 33 tested row by row. Either way
/// the rows are brute force's, in the view's order.
#[tokio::test]
async fn a_served_view_searches_several_ranges_at_two_codes_a_range() {
    let quads = catalogue_quads(3_000);
    let (_dir, stores) = residencies(
        &quads,
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    )
    .await;
    let (feature, f03) = (iri("feature"), plain_literal("feature 03"));
    for (residency, store) in stores {
        let view = matched_view(&store, None, Some(&feature), Some(&f03), None).await;
        assert!(served_component(&view).is_some(), "{residency}: served");
        let rows = read_order_codes(&view).await;
        assert!(rows.len() < 256, "{residency}: {} rows", rows.len());
        // Ranges of three codes from subjects four codes apart at least, so
        // no two of them touch.
        let mut starts: Vec<TermCode> = Vec::new();
        for subject in subject_codes(&rows) {
            if starts.last().is_none_or(|last| subject >= last + 4) {
                starts.push(subject);
            }
        }
        assert!(starts.len() >= 33, "{residency}: {} ranges", starts.len());
        for (ranges, searched) in [(32, true), (33, false)] {
            let keep = Keep::ranges(starts[..ranges].iter().map(|&s| s..s + 3));
            let tag = format!("{residency}: {ranges} ranges");
            assert!(matches!(keep, Keep::Ranges(_)), "{tag}");
            let (kept, paths) = keep_recorded(&view, QuadColumn::S, &keep).await;
            let expected = brute_keep(&rows, QuadColumn::S, &keep);
            assert_eq!(expected.len(), ranges, "{tag}: a row a range");
            let want = if searched {
                KeepPaths::searched(expected.len())
            } else {
                KeepPaths::passed(rows.len())
            };
            assert_eq!(paths, want, "{tag}: the access path");
            assert_eq!(window_rows(&kept).await, expected, "{tag}: the rows");
        }
    }
}

/// A served keep's pass in memory, on a store built there (its code
/// columns resident) or read from a file (encoded), reads the kept column
/// off the index component a piece of the view's rows at a time, every row
/// once, and reads the ids of the rows it keeps alone: no run's ids decoded,
/// and none read where the view's rows carry theirs. Over a view's whole
/// run, the runs an object keep searched and the rows a pass kept, it keeps
/// what brute force keeps, in the index's order.
#[tokio::test]
async fn an_in_memory_pass_reads_its_column_in_pieces_and_its_kept_rows_ids() {
    for (residency, _dir, store) in memory_stores().await {
        let (_, want) = p2_view(&store).await;
        let subjects = subject_codes(&want);
        let objects = objects_of(&want);
        // Every other subject: more than a location of them costs less than
        // testing the rows, so a view of any shape tests every row it covers.
        let half = Keep::set(subjects.iter().copied().step_by(2));
        let third = Keep::set(subjects.iter().copied().step_by(3));
        let object_keep = Keep::set([objects[2], objects[6]]);
        for (shape, narrowing, carries_ids) in [
            ("the view's run", None, false),
            (
                "two searched runs",
                Some((QuadColumn::O, &object_keep)),
                false,
            ),
            ("a pass's kept rows", Some((QuadColumn::S, &third)), true),
        ] {
            let tag = format!("{residency}, {shape}");
            // A view of its own each, so no shape reads ids another decoded.
            let (p, _) = p2_view(&store).await;
            let (view, rows) = match narrowing {
                None => (p, want.clone()),
                Some((column, keep)) => (
                    kept_now(&p, column, keep).await,
                    brute_keep(&want, column, keep),
                ),
            };
            let rec = Recorder::start();
            let (kept, paths) = keep_recorded(&view, QuadColumn::S, &half).await;
            let expected = brute_keep(&rows, QuadColumn::S, &half);
            let pieces = rec.picked(|e| match e {
                Event::ServedPassRead(rows) => Some(*rows),
                _ => None,
            });
            assert_eq!(
                pieces.iter().sum::<usize>(),
                rows.len(),
                "{tag}: the column read a piece at a time, every row once"
            );
            assert_eq!(rids_decoded(&rec), 0, "{tag}: no run's ids decoded");
            let read = if carries_ids { 0 } else { expected.len() };
            assert_eq!(rids_read(&rec), read, "{tag}: the kept rows' ids alone");
            let passed = KeepPaths::passed(rows.len());
            assert_kept(&kept, paths, passed, &expected, "index:posg", &tag).await;
        }
    }
}
