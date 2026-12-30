//! A served view's keep that only a pass over its rows answers: on a view a
//! by-copy index serves, a keep on a column its run sorts behind another
//! (the graph or the subject of `?p??` on `index:posg`), or a set too large
//! for a lookup to cost less than the pass. The keep waits on the view, as
//! an unserved view's does (`pending_keeps.rs`), and a window or capped
//! count runs it in the index's order only as far as it reaches; a lookup
//! runs when called. Every read gives the rows the keeps admit, in the
//! index's order, in every residency, over runs of `index:posg` and
//! `index:ospg`, whole and bound to a graph.

use super::*;
use crate::store::scan::pieces::FIRST_PIECE_ROWS;
use crate::store::test_hooks::ForcedWaitingLookupMin;
use crate::zone_stats::zone_map::ZONE_ROWS;
use crate::{Keep, Probe, QuadColumn};

/// The rows of the `p0` run: four zones and a half.
const RUN: usize = 4 * ZONE_ROWS + ZONE_ROWS / 2;

/// The graphs the quads cycle through: the default graph and `g1` to `g3`.
fn graphs() -> Vec<GraphName> {
    let mut graphs = vec![GraphName::DefaultGraph];
    graphs.extend((1..=3).map(|k| GraphName::NamedNode(iri(&format!("g{k}")))));
    graphs
}

/// `3 * RUN` quads `s{i:06} p{i % 3} "o{i % 11}"` cycling through
/// [`graphs`]: `p0` holds every third row, in all four graphs, its eleven
/// objects in turn, so `index:posg` orders its run by object first, not by
/// subject as the base does.
fn served_quads() -> Vec<Quad> {
    graph_modular_quads(3 * RUN, 6, 3, 11, &graphs())
}

/// [`served_quads`]' by-copy Dictionary stores, beside their names: built
/// in memory, and its file read into memory and read off the file. The file
/// is written once per process. Keep the `TempDir` alive while the stores
/// are used.
async fn served_keep_stores() -> (tempfile::TempDir, Vec<(&'static str, VortexRdfStore)>) {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    let bytes = cached_store_bytes(&BYTES, || async {
        let (_dir, path) = write_store_file(
            served_quads(),
            LayoutStrategy::Dictionary,
            IndexConfig::Copy.types(),
        )
        .await;
        std::fs::read(&path).unwrap()
    })
    .await;
    let (dir, path) = temp_store_file(bytes);
    let built = built_store(
        served_quads(),
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    )
    .await;
    let stores = vec![
        ("built in memory", built),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
    ];
    (dir, stores)
}

/// The views the cases keep, each matched afresh so nothing is checked,
/// located or read before it.
#[derive(Clone, Copy, Debug)]
enum Run {
    /// `(? p0 ? ?)`: the whole run.
    Whole,
    /// `(? p0 ? g1)`: the run's rows in `g1`, its graph checked (in memory)
    /// or filtered (on file) only as a read needs.
    InG1,
    /// `(? p0 "o0" ?)`: the run's rows of one object, which `index:posg`
    /// sorts by subject.
    P0O0,
    /// `(? p0 "o0" g1)`: those rows in `g1`.
    P0O0InG1,
    /// `(? ? "o0" ?)`: every predicate's rows of one object, which
    /// `index:ospg` serves sorted by subject.
    O0,
    /// `(? ? "o0" g1)`: those rows in `g1`.
    O0InG1,
}

impl Run {
    /// The runs of `p0`, each longer than a pass's first piece.
    const P0: [Run; 2] = [Run::Whole, Run::InG1];
    /// Every run: those of `p0`, and of one object on either index, each
    /// whole and in `g1`.
    const ALL: [Run; 6] = [
        Run::Whole,
        Run::InG1,
        Run::P0O0,
        Run::P0O0InG1,
        Run::O0,
        Run::O0InG1,
    ];

    /// The index that serves this run.
    fn component(self) -> &'static str {
        match self {
            Run::O0 | Run::O0InG1 => "index:ospg",
            _ => "index:posg",
        }
    }

    /// This run of `store`, matched afresh.
    async fn view(self, store: &VortexRdfStore) -> VortexRdfStore {
        let p0 = iri("p0");
        let o0 = plain_literal("o0");
        let g1 = GraphName::NamedNode(iri("g1"));
        let (predicate, object, graph) = match self {
            Run::Whole => (Some(&p0), None, None),
            Run::InG1 => (Some(&p0), None, Some(&g1)),
            Run::P0O0 => (Some(&p0), Some(&o0), None),
            Run::P0O0InG1 => (Some(&p0), Some(&o0), Some(&g1)),
            Run::O0 => (None, Some(&o0), None),
            Run::O0InG1 => (None, Some(&o0), Some(&g1)),
        };
        matched_view(store, None, predicate, object, graph).await
    }

    /// This run's rows in `store`, in the index's order: those of a view
    /// matched for them alone.
    async fn rows(self, store: &VortexRdfStore) -> Vec<[TermCode; 4]> {
        row_list(&self.view(store).await).await
    }
}

/// The objects of `rows`, each once, ascending.
fn objects_of(rows: &[[TermCode; 4]]) -> Vec<TermCode> {
    let objects: std::collections::BTreeSet<TermCode> = rows.iter().map(|r| r[2]).collect();
    objects.into_iter().collect()
}

/// The keeps of `run`'s `rows` (in the index's order) that only a pass
/// answers, each beside its name. A run of `p0` is sorted by object first: a
/// subject range is passed on it, as several are, and on the whole run
/// graphs, kept once or twice (two keeps waiting on one column), and graphs,
/// a range and 400 subjects together (three passes). A run of one object is
/// sorted by subject, which a range is searched on: graphs are passed on it
/// while its graph is free, kept once or twice, and one predicate where
/// `index:ospg` serves it. 400 subjects are passed on every run: more than a
/// lookup of a run's rows costs less than the pass for (400 × 128 > RUN +
/// 8,192).
fn pass_cases(run: Run, rows: &[[TermCode; 4]]) -> Vec<(&'static str, Vec<(QuadColumn, Keep)>)> {
    let subjects = subject_codes(rows);
    let range = (
        QuadColumn::S,
        Keep::range(subjects[subjects.len() / 8]..subjects[subjects.len() * 5 / 8]),
    );
    let many = (
        QuadColumn::S,
        Keep::set(
            subjects
                .iter()
                .step_by(subjects.len() / 400)
                .take(400)
                .copied(),
        ),
    );
    let graphs = (QuadColumn::G, Keep::set([rows[0][3], rows[1][3]]));
    let other_graphs = (QuadColumn::G, Keep::set([rows[1][3], rows[2][3]]));
    let predicate = (QuadColumn::P, Keep::set([rows[1][1]]));
    let at = |eighths: usize| subjects[subjects.len() * eighths / 8];
    let ranges = Keep::ranges([at(1)..at(2), at(4)..at(5)]);
    assert!(matches!(ranges, Keep::Ranges(_)), "{ranges:?}");
    let ranges = (QuadColumn::S, ranges);
    match run {
        Run::Whole => vec![
            ("two graphs", vec![graphs.clone()]),
            ("two graph keeps", vec![graphs.clone(), other_graphs]),
            ("a subject range", vec![range.clone()]),
            ("several subject ranges", vec![ranges.clone()]),
            ("400 subjects", vec![many.clone()]),
            ("two passes", vec![graphs.clone(), range.clone()]),
            (
                "two passes, of several ranges",
                vec![graphs.clone(), ranges],
            ),
            ("three passes", vec![graphs, range, many]),
        ],
        Run::InG1 => vec![
            ("a subject range", vec![range.clone()]),
            ("several subject ranges", vec![ranges]),
            ("400 subjects", vec![many.clone()]),
            ("two passes", vec![range, many]),
        ],
        Run::P0O0 => vec![
            ("two graphs", vec![graphs.clone()]),
            ("two graph keeps", vec![graphs, other_graphs]),
            ("400 subjects", vec![many]),
        ],
        Run::P0O0InG1 => vec![("400 subjects", vec![many])],
        Run::O0 => vec![
            ("two graphs", vec![graphs.clone()]),
            ("two graph keeps", vec![graphs.clone(), other_graphs]),
            ("one predicate", vec![predicate.clone()]),
            ("400 subjects", vec![many]),
            ("two passes", vec![graphs, predicate]),
        ],
        Run::O0InG1 => vec![
            ("one predicate", vec![predicate.clone()]),
            ("400 subjects", vec![many.clone()]),
            ("two passes", vec![predicate, many]),
        ],
    }
}

/// Whether `event` is work on a view's rows: a keep's pass, whole or
/// bounded, a waiting keep run, an unlocated file run located or read, or
/// an in-memory run's graph checked.
fn reads_rows(event: &Event) -> bool {
    matches!(
        event,
        Event::ServedKeepPass(_)
            | Event::ServedKeepReached { .. }
            | Event::ServedPassRead(_)
            | Event::PendingKeepsRun(_)
            | Event::ServedRunLocated
            | Event::ServedRunPiece(_)
            | Event::ComponentChecked(_)
    )
}

/// Rows `offset..offset + limit` of `rows`, clamped to them.
fn slice_of(rows: &[[TermCode; 4]], offset: usize, limit: usize) -> Vec<[TermCode; 4]> {
    let start = offset.min(rows.len());
    rows[start..offset.saturating_add(limit).min(rows.len())].to_vec()
}

/// A served view's keep that only a pass answers waits: none of the view's
/// rows is tested, its graph checked or its run located, and the view
/// stays served, by either index; its rows, once read, are those the keeps
/// admit, in the index's order.
#[tokio::test]
async fn a_served_pass_keep_waits() {
    // Zone maps on: an in-memory run bound to a graph is served only so.
    let _zones = crate::store::test_hooks::ForcedZones::set(true);
    // A predicate set behind the run's key, listed where that costs less,
    // priced past any pass: it waits for one.
    let _listing = crate::store::test_hooks::ForcedViewListingRows::set((u64::MAX, 0));
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        for run in Run::ALL {
            let rows = run.rows(store).await;
            for (case, keeps) in pass_cases(run, &rows) {
                let what = format!("{residency}, {run:?}, {case}");
                let view = run.view(store).await;
                assert_eq!(served_component(&view), Some(run.component()), "{what}");
                let rec = Recorder::start();
                let kept = view.keep_many(&keeps).await.unwrap();
                assert_eq!(rec.count(&Event::KeepPending), keeps.len(), "{what}");
                assert_eq!(rec.count_where(reads_rows), 0, "{what}: no row read");
                assert_eq!(served_component(&kept), Some(run.component()), "{what}");
                assert_eq!(row_list(&kept).await, admitted(&rows, &keeps), "{what}");
            }
        }
    }
}

/// A served view's keep a lookup answers runs when called: a pinned code,
/// a search of the column the run is sorted by, and a few subjects located
/// in the base, which reads them in base order.
#[tokio::test]
async fn served_lookups_run_when_called() {
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let base_rows = base_ordered_codes(&Run::Whole.view(store).await).await;

        let rec = Recorder::start();
        let pinned = Run::Whole
            .view(store)
            .await
            .keep(QuadColumn::P, &Keep::set([rows[0][1]]))
            .await
            .unwrap();
        assert_eq!(rec.count(&Event::ServedKeepPinned), 1, "{residency}");
        assert_eq!(rec.count(&Event::KeepPending), 0, "{residency}");
        assert_eq!(row_list(&pinned).await, rows, "{residency}: pinned");

        let objects = vec![(
            QuadColumn::O,
            Keep::set([rows[0][2], rows[rows.len() - 1][2]]),
        )];
        let rec = Recorder::start();
        let searched = Run::Whole
            .view(store)
            .await
            .keep_many(&objects)
            .await
            .unwrap();
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::ServedKeepSearched(_))),
            1,
            "{residency}"
        );
        assert_eq!(rec.count(&Event::KeepPending), 0, "{residency}");
        assert_eq!(
            row_list(&searched).await,
            admitted(&rows, &objects),
            "{residency}: searched"
        );

        let subjects = subject_codes(&rows);
        let few = vec![(
            QuadColumn::S,
            Keep::set([subjects[3], subjects[500], subjects[9_000]]),
        )];
        let rec = Recorder::start();
        let located = Run::Whole.view(store).await.keep_many(&few).await.unwrap();
        assert_eq!(rec.count(&Event::KeepPending), 0, "{residency}");
        assert_eq!(served_component(&located), None, "{residency}: located");
        assert_eq!(
            row_list(&located).await,
            admitted(&base_rows, &few),
            "{residency}: located, in base order"
        );
    }
}

/// On a run of one object, which either index sorts by subject, a keep a
/// lookup answers runs when called, the view staying served: a subject
/// range is searched, whole or in one graph, and the pinned object keeps
/// the view as it is.
#[tokio::test]
async fn lookups_on_runs_of_one_object_run_when_called() {
    // Zone maps on: an in-memory run bound to a graph is served only so.
    let _zones = crate::store::test_hooks::ForcedZones::set(true);
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        for run in [Run::P0O0, Run::P0O0InG1, Run::O0, Run::O0InG1] {
            let what = format!("{residency}, {run:?}");
            let rows = run.rows(store).await;
            let subjects = subject_codes(&rows);
            let at = |eighths: usize| subjects[subjects.len() * eighths / 8];
            let range = vec![(QuadColumn::S, Keep::range(at(1)..at(5)))];
            let rec = Recorder::start();
            let searched = run.view(store).await.keep_many(&range).await.unwrap();
            let searches = rec.count_where(|e| matches!(e, Event::ServedKeepSearched(_)));
            assert_eq!(searches, 1, "{what}: searched");
            assert_eq!(rec.count(&Event::KeepPending), 0, "{what}");
            assert_eq!(served_component(&searched), Some(run.component()), "{what}");
            assert_eq!(row_list(&searched).await, admitted(&rows, &range), "{what}");

            let object = vec![(QuadColumn::O, Keep::set([rows[0][2]]))];
            let rec = Recorder::start();
            let pinned = run.view(store).await.keep_many(&object).await.unwrap();
            assert_eq!(rec.count(&Event::ServedKeepPinned), 1, "{what}: pinned");
            assert_eq!(rec.count(&Event::KeepPending), 0, "{what}: pinned");
            assert_eq!(row_list(&pinned).await, rows, "{what}: pinned");
        }
    }
}

/// A subject set kept behind a waiting pass, one keep at a time, is planned
/// with it, as `keep_many` plans the two
/// (`planned_keeps::a_subject_set_listed_after_a_pass_is_located_first`):
/// located in the base first, though the pass waits before it, the pass
/// testing only the subjects' rows, which come in base order.
#[tokio::test]
async fn a_subject_set_kept_behind_a_waiting_pass_is_planned_with_it() {
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let base_rows = base_ordered_codes(&Run::Whole.view(store).await).await;
        // Two of the four graphs, so the graph keep is passed: one of every
        // graph would be settled by the column's bounds, no pass waiting.
        let graphs = (QuadColumn::G, Keep::set([rows[0][3], rows[1][3]]));
        let in_graphs = admitted(&rows, std::slice::from_ref(&graphs));
        let keeps = vec![graphs, (QuadColumn::S, three_subjects(&in_graphs))];
        let want = admitted(&base_rows, &keeps);
        assert_ne!(
            want,
            admitted(&rows, &keeps),
            "{residency}: the index's order is not base order"
        );
        let view = Run::Whole.view(store).await;
        let rec = Recorder::start();
        let mut kept = view.clone();
        for (column, keep) in &keeps {
            kept = kept.keep(*column, keep).await.unwrap();
        }
        let located = rec.count_where(|e| matches!(e, Event::SubjectsLocated(_)));
        assert_eq!(located, 1, "{residency}: the subjects located");
        assert_eq!(served_component(&kept), None, "{residency}: on the base");
        assert_eq!(row_list(&kept).await, want, "{residency}");
        let planned = view.keep_many(&keeps).await.unwrap();
        assert_eq!(row_list(&planned).await, want, "{residency}: keep_many's");
    }
}

/// Three subjects of `rows`, rows of a served run in the index's order
/// (object first): the first row's, the last of its object's and the
/// first of the last object's, which come in another order by the base
/// (subject first).
fn three_subjects(rows: &[[TermCode; 4]]) -> Keep {
    let last_object = rows[rows.len() - 1][2];
    let first_of_last = rows.iter().position(|r| r[2] == last_object).unwrap();
    let first_object_end = rows.iter().position(|r| r[2] != rows[0][2]).unwrap();
    Keep::set([
        rows[0][0],
        rows[first_object_end - 1][0],
        rows[first_of_last][0],
    ])
}

/// The keep of the run `rows`' first, third and fifth objects, which are
/// not consecutive, so no range: with [`ForcedWaitingLookupMin`] at 3 a
/// lookup of the whole run, which waits (`served_lookup_waits`). Beside it,
/// [`three_subjects`] of the rows it admits.
fn object_lookup_and_subjects(rows: &[[TermCode; 4]]) -> [(QuadColumn, Keep); 2] {
    let o = objects_of(rows);
    let objects = (QuadColumn::O, Keep::set([o[0], o[2], o[4]]));
    let in_objects = admitted(rows, std::slice::from_ref(&objects));
    [objects, (QuadColumn::S, three_subjects(&in_objects))]
}

/// A subject set kept behind two waiting passes, one keep at a time, is
/// planned with both, as `keep_many` plans the three, whether or not a read
/// ran them: three of the four graphs, then two of them, then three
/// subjects of rows both admit, located in the base first, the passes
/// testing their rows, which come in base order.
#[tokio::test]
async fn a_subject_set_kept_behind_two_waiting_passes_is_planned_with_them() {
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let base_rows = base_ordered_codes(&Run::Whole.view(store).await).await;
        let three = (
            QuadColumn::G,
            Keep::set([rows[0][3], rows[1][3], rows[2][3]]),
        );
        let two = (QuadColumn::G, Keep::set([rows[0][3], rows[1][3]]));
        let in_graphs = admitted(&rows, &[three.clone(), two.clone()]);
        let keeps = vec![three, two, (QuadColumn::S, three_subjects(&in_graphs))];
        let want = admitted(&base_rows, &keeps);
        assert_ne!(want, admitted(&rows, &keeps), "{residency}: not base order");
        let view = Run::Whole.view(store).await;
        let planned = view.keep_many(&keeps).await.unwrap();
        assert_eq!(row_list(&planned).await, want, "{residency}: keep_many's");
        for read in [false, true] {
            let what = format!("{residency}, read {read}");
            let rec = Recorder::start();
            let mut kept = view.clone();
            for (at, (column, keep)) in keeps.iter().enumerate() {
                kept = kept.keep(*column, keep).await.unwrap();
                if at == 1 {
                    let waiting = rec.count(&Event::KeepPending);
                    assert_eq!(waiting, 2, "{what}: both graph keeps wait");
                    if read {
                        kept.size().await.unwrap();
                    }
                }
            }
            let located = rec.count_where(|e| matches!(e, Event::SubjectsLocated(_)));
            assert_eq!(located, 1, "{what}: the subjects located");
            assert_eq!(row_list(&kept).await, want, "{what}");
        }
    }
}

/// A subject set kept after a served view's object lookup that waits is
/// planned with it, as `keep_many` plans the two: the subjects located in
/// the base first, the objects tested at their rows, which come in base
/// order, none of the run's other rows read.
#[tokio::test]
async fn a_subject_set_kept_after_a_waiting_lookup_is_planned_with_it() {
    let _min = ForcedWaitingLookupMin::set(3);
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let base_rows = base_ordered_codes(&Run::Whole.view(store).await).await;
        let keeps = object_lookup_and_subjects(&rows);
        let want = admitted(&base_rows, &keeps);
        assert_ne!(
            want,
            admitted(&rows, &keeps),
            "{residency}: the index's order is not base order"
        );
        let view = Run::Whole.view(store).await;
        let rec = Recorder::start();
        let objects = view.keep(keeps[0].0, &keeps[0].1).await.unwrap();
        assert_eq!(rec.count(&Event::LookupWaiting), 1, "{residency}: waits");
        let kept = objects.keep(keeps[1].0, &keeps[1].1).await.unwrap();
        let located = rec.count_where(|e| matches!(e, Event::SubjectsLocated(_)));
        assert_eq!(located, 1, "{residency}: the subjects located");
        assert_eq!(served_component(&kept), None, "{residency}: on the base");
        assert_eq!(row_list(&kept).await, want, "{residency}");
        let planned = view.keep_many(&keeps).await.unwrap();
        assert_eq!(row_list(&planned).await, want, "{residency}: keep_many's");
    }
}

/// A read of a view whose lookup waits runs it, and a subject set kept
/// after the read still plans the two together, as one kept before it
/// does: the kept rows and their order never depend on whether the view
/// or a clone of it was read first.
#[tokio::test]
async fn a_view_read_before_its_subject_set_still_plans_it() {
    let _min = ForcedWaitingLookupMin::set(3);
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let base_rows = base_ordered_codes(&Run::Whole.view(store).await).await;
        let keeps = object_lookup_and_subjects(&rows);
        let view = Run::Whole.view(store).await;
        let objects = view.keep(keeps[0].0, &keeps[0].1).await.unwrap();
        let in_objects = admitted(&rows, &keeps[..1]).len();
        assert_eq!(objects.size().await.unwrap(), in_objects, "{residency}");
        let rec = Recorder::start();
        let kept = objects.keep(keeps[1].0, &keeps[1].1).await.unwrap();
        let located = rec.count_where(|e| matches!(e, Event::SubjectsLocated(_)));
        assert_eq!(located, 1, "{residency}: the subjects located");
        assert_eq!(served_component(&kept), None, "{residency}: on the base");
        let want = admitted(&base_rows, &keeps);
        assert_eq!(row_list(&kept).await, want, "{residency}");
    }
}

/// A keep planned again with a served view's waiting lookup returns a new
/// view and leaves the one it was called on as it was. Unread, that view's
/// lookup still waits, and its own read runs it over the run, none of its
/// rows narrowed to the subjects. Read, the run the read cached stays, and
/// a later read takes it with no keep run again.
#[tokio::test]
async fn a_view_planned_again_keeps_its_waiting_keeps_and_its_run() {
    let _min = ForcedWaitingLookupMin::set(3);
    let (_dir, stores) = served_keep_stores().await;
    let keeps_run = |rec: &Recorder| rec.count_where(|e| matches!(e, Event::PendingKeepsRun(_)));
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let keeps = object_lookup_and_subjects(&rows);
        let want = admitted(&rows, &keeps[..1]);
        let objects = Run::Whole.view(store).await;
        let objects = objects.keep(keeps[0].0, &keeps[0].1).await.unwrap();
        for read in [false, true] {
            let what = format!("{residency}, read {read}");
            let planned = objects.keep(keeps[1].0, &keeps[1].1).await.unwrap();
            assert_eq!(served_component(&planned), None, "{what}: planned");
            let rec = Recorder::start();
            assert_eq!(row_list(&objects).await, want, "{what}: its rows");
            let ran = usize::from(!read);
            assert_eq!(keeps_run(&rec), ran, "{what}: its keeps run");
        }
    }
}

/// A subject range kept after a served view's object lookup that waits
/// reads as `keep_many` keeps the two: the same rows, in the same order.
#[tokio::test]
async fn a_subject_range_kept_after_a_waiting_lookup_reads_as_keep_many() {
    let _min = ForcedWaitingLookupMin::set(3);
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let base_rows = base_ordered_codes(&Run::Whole.view(store).await).await;
        let [objects, _] = object_lookup_and_subjects(&rows);
        let subjects = subject_codes(&rows);
        let (low, high) = (
            subjects[subjects.len() / 4],
            subjects[subjects.len() * 3 / 4],
        );
        let keeps = vec![objects, (QuadColumn::S, Keep::range(low..high))];
        let view = Run::Whole.view(store).await;
        let planned = view.keep_many(&keeps).await.unwrap();
        let want = row_list(&planned).await;
        let order = if served_component(&planned).is_some() {
            &rows
        } else {
            &base_rows
        };
        assert_eq!(want, admitted(order, &keeps), "{residency}: admitted");
        let mut kept = view;
        for (column, keep) in &keeps {
            kept = kept.keep(*column, keep).await.unwrap();
        }
        assert_eq!(
            served_component(&kept),
            served_component(&planned),
            "{residency}"
        );
        assert_eq!(row_list(&kept).await, want, "{residency}");
    }
}

/// A keep of the column a lookup waits on runs the lookup first, as it ran
/// when called, and narrows the rows it found: `keep_many` runs one
/// column's keeps in the order given, so nothing is planned again, and the
/// rows come in the index's order.
#[tokio::test]
async fn a_keep_of_the_waiting_lookups_column_is_not_planned_again() {
    let _min = ForcedWaitingLookupMin::set(3);
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let o = objects_of(&rows);
        let keeps = vec![
            (QuadColumn::O, Keep::set([o[0], o[2], o[4]])),
            (QuadColumn::O, Keep::set([o[2], o[4]])),
        ];
        let view = Run::Whole.view(store).await;
        let rec = Recorder::start();
        let mut kept = view;
        for (column, keep) in &keeps {
            kept = kept.keep(*column, keep).await.unwrap();
        }
        assert_eq!(rec.count(&Event::LookupWaiting), 1, "{residency}: waits");
        let located = rec.count_where(|e| matches!(e, Event::SubjectsLocated(_)));
        assert_eq!(located, 0, "{residency}: no subject located");
        assert_eq!(
            served_component(&kept),
            Some("index:posg"),
            "{residency}: served"
        );
        assert_eq!(
            row_list(&kept).await,
            admitted(&rows, &keeps),
            "{residency}"
        );
    }
}

/// A search kept behind a waiting pass runs when called, over the view's
/// whole run, and the pass waits on over the rows it kept: a read tests
/// those alone, and gives the rows the keeps admit, in the index's order.
#[tokio::test]
async fn a_search_kept_behind_a_waiting_pass_runs_when_called() {
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let object = rows[0][2];
        let keeps = vec![
            (QuadColumn::G, Keep::set([rows[0][3], rows[1][3]])),
            (QuadColumn::O, Keep::set([object])),
        ];
        let searched = rows.iter().filter(|r| r[2] == object).count();
        assert!(searched < rows.len(), "{residency}: one object's rows");
        let rec = Recorder::start();
        let kept = Run::Whole
            .view(store)
            .await
            .keep_many(&keeps)
            .await
            .unwrap();
        let searches = rec.picked(|e| match e {
            Event::ServedKeepSearched(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(searches, vec![searched], "{residency}: searched the run");
        assert_eq!(rec.count(&Event::KeepPending), 1, "{residency}");
        assert_eq!(served_component(&kept), Some("index:posg"), "{residency}");
        let rec = Recorder::start();
        assert_eq!(
            row_list(&kept).await,
            admitted(&rows, &keeps),
            "{residency}"
        );
        let passes = rec.picked(|e| match e {
            Event::ServedKeepPass(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(passes, vec![searched], "{residency}: the searched rows");
    }
}

/// `6,000` quads of [`served_quads`]' shape built in memory by copy, the
/// `column` of `index:posg` recoded in an encoding no probe reads (pcodec,
/// [`with_pco_component_column`]): neither a search nor a pass over the
/// `p0` run's `column` has a probe to read it through.
async fn unprobed_posg_store(column: QuadColumn) -> VortexRdfStore {
    let mut built = build_array::<SortedInMemoryBuilder>(
        quad_stream(graph_modular_quads(6_000, 6, 3, 11, &graphs())),
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    )
    .await
    .unwrap();
    with_pco_component_column(&mut built, "index:posg", column);
    VortexRdfStore::from_built(built).unwrap()
}

/// A keep on a column no probe of the serving component reads (the graphs
/// of [`unprobed_posg_store`]'s `index:posg`) runs when called, the keeps
/// waiting before it with it: no pass could read that column, so it is kept
/// as an unserved view's keep is, in base order. A keep on another column
/// still waits, and a probe's window over the view keeps the graphs the
/// same way.
#[tokio::test]
async fn a_keep_on_a_column_no_probe_reads_runs_when_called() {
    let store = unprobed_posg_store(QuadColumn::G).await;
    let view = Run::Whole.view(&store).await;
    assert_eq!(served_component(&view), Some("index:posg"));
    let rows = row_list(&view).await;
    let base_rows = base_ordered_codes(&view).await;
    let graphs = (QuadColumn::G, Keep::set([rows[0][3], rows[1][3]]));
    let subjects = subject_codes(&rows);
    let range = (QuadColumn::S, Keep::range(subjects[10]..subjects[1_000]));
    for (shape, keeps) in [
        ("the graphs", vec![graphs.clone()]),
        (
            "the graphs behind a waiting range",
            vec![range.clone(), graphs.clone()],
        ),
    ] {
        let rec = Recorder::start();
        let kept = Run::Whole
            .view(&store)
            .await
            .keep_many(&keeps)
            .await
            .unwrap();
        assert_eq!(rec.count(&Event::KeepPending), keeps.len() - 1, "{shape}");
        assert_eq!(served_component(&kept), None, "{shape}: unserved");
        let rec = Recorder::start();
        assert_eq!(
            row_list(&kept).await,
            admitted(&base_rows, &keeps),
            "{shape}"
        );
        let runs = rec.count_where(|e| matches!(e, Event::PendingKeepsRun(_)));
        assert_eq!(runs, 0, "{shape}: none waits");
    }
    let rec = Recorder::start();
    let range = vec![range];
    let waiting = view.keep_many(&range).await.unwrap();
    assert_eq!(rec.count(&Event::KeepPending), 1, "a subject range waits");
    assert_eq!(row_list(&waiting).await, admitted(&rows, &range));
    let probe = Probe::new(None, None, None, None)
        .keep(graphs.0, graphs.1.clone())
        .window(0, Some(10));
    let expected = admitted(&base_rows, &[graphs]);
    assert_eq!(probe_rows(&view, &probe).await, expected[..10], "a probe");
}

/// A served view's set of the column its run is sorted by waits for its
/// read only where a pass reads that column in the index's order: six of
/// the objects no probe of [`unprobed_posg_store`]'s `index:posg` reads,
/// six codes waiting, are kept when called, as an unserved view keeps them,
/// and the view's statistics give that view's base order before any read,
/// the order its rows and windows come in.
#[tokio::test]
async fn a_set_of_a_column_no_probe_reads_runs_when_called() {
    let _min = ForcedWaitingLookupMin::set(6);
    let store = unprobed_posg_store(QuadColumn::O).await;
    let view = Run::Whole.view(&store).await;
    assert_eq!(served_component(&view), Some("index:posg"));
    let base_rows = base_ordered_codes(&view).await;
    let objects: std::collections::BTreeSet<TermCode> =
        base_rows.iter().map(|row| row[2]).collect();
    let keeps = vec![(QuadColumn::O, Keep::set(objects.into_iter().take(6)))];
    let rec = Recorder::start();
    let kept = view.keep_many(&keeps).await.unwrap();
    assert_eq!(rec.count(&Event::LookupWaiting), 0, "runs when called");
    let stats = kept.view_statistics();
    assert_eq!(stats.served_component, None, "unserved");
    assert_eq!(
        stats.sort_order,
        Some(crate::store::SortOrder::Spog),
        "base order"
    );
    let expected = admitted(&base_rows, &keeps);
    assert!(expected.len() > 10, "rows past the window");
    assert_eq!(row_list(&kept).await, expected, "in base order");
    let windowed = kept.window(0, 10).await.unwrap();
    assert_eq!(row_list(&windowed).await, expected[..10], "a window");
}

/// A set of a column no probe of the serving component reads, kept after a
/// read ran a keep of a later column waiting on the view, is kept now on
/// that keep's run: of [`unprobed_posg_store`]'s `index:posg`, six objects
/// after graph 1's rows were read pass those rows alone, not the run's
/// every row again, and read as `keep_many` keeps the two.
#[tokio::test]
async fn a_set_no_probe_reads_after_a_read_keeps_its_run() {
    let store = unprobed_posg_store(QuadColumn::O).await;
    let view = Run::Whole.view(&store).await;
    let rows = row_list(&view).await;
    let graphs = (QuadColumn::G, Keep::set([rows[0][3]]));
    let objects: std::collections::BTreeSet<TermCode> = rows.iter().map(|r| r[2]).collect();
    let objects = (QuadColumn::O, Keep::set(objects.into_iter().take(6)));
    let keeps = [graphs.clone(), objects.clone()];
    let want = row_list(&view.keep_many(&keeps).await.unwrap()).await;
    let by_graph = view.keep(graphs.0, &graphs.1).await.unwrap();
    let in_graph = by_graph.size().await.unwrap();
    assert!(in_graph < rows.len(), "{in_graph} of {} rows", rows.len());
    let rec = Recorder::start();
    let kept = by_graph.keep(objects.0, &objects.1).await.unwrap();
    let passed = rec.picked(|e| match e {
        Event::KeepPassed { rows, .. } => Some(*rows),
        _ => None,
    });
    assert_eq!(passed, [in_graph], "the read's rows passed alone");
    assert_eq!(
        row_list(&kept).await,
        want,
        "keep_many's rows, in its order"
    );
}

/// A window of a served view a pass keep waits on tests the view's rows in
/// the index's order only up to its last row: ten rows, in its first piece.
/// A window past the kept rows tests every row, and its rows are the keeps'
/// run, which no later read runs again.
#[tokio::test]
async fn a_window_of_a_kept_served_view_tests_only_its_first_piece() {
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let keeps = vec![(QuadColumn::G, Keep::set([rows[0][3], rows[1][3]]))];
        let expected = admitted(&rows, &keeps);
        let n = expected.len();
        assert!(n > FIRST_PIECE_ROWS, "{residency}: {n} kept rows");

        let kept = Run::Whole
            .view(store)
            .await
            .keep_many(&keeps)
            .await
            .unwrap();
        let rec = Recorder::start();
        let window = kept.window(0, 10).await.unwrap();
        let passes = reached(&rec);
        assert_eq!(passes.len(), 1, "{residency}: {passes:?}");
        let (tested, kept_rows) = passes[0];
        assert!(
            tested <= FIRST_PIECE_ROWS,
            "{residency}: {tested} rows tested"
        );
        assert_eq!(kept_rows, 10, "{residency}");
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::PendingKeepsRun(_) | Event::ServedKeepPass(_))),
            0,
            "{residency}: the keeps not run whole"
        );
        assert_eq!(served_component(&window), Some("index:posg"), "{residency}");
        assert_eq!(row_list(&window).await, expected[..10], "{residency}");

        let kept = Run::Whole
            .view(store)
            .await
            .keep_many(&keeps)
            .await
            .unwrap();
        let window = kept.window(30, 10).await.unwrap();
        assert_eq!(row_list(&window).await, expected[30..40], "{residency}");

        let kept = Run::Whole
            .view(store)
            .await
            .keep_many(&keeps)
            .await
            .unwrap();
        let window = kept.window(n - 5, 10).await.unwrap();
        assert_eq!(row_list(&window).await, expected[n - 5..], "{residency}");
        let rec = Recorder::start();
        assert_eq!(kept.size().await.unwrap(), n, "{residency}");
        assert_eq!(
            rec.count_where(reads_rows),
            0,
            "{residency}: the pass that tested every row is the keeps' run"
        );
    }
}

/// A window of a graph-bound served view a pass keep waits on (`p0` in
/// `g1`, kept to a subject range) reads the run only as far as its rows
/// reach: in memory the graph is checked over the run's first zone alone,
/// the run never checked whole; on file the run's first pieces alone are
/// read, the run never located. Its rows are the keeps' first, served.
#[tokio::test]
async fn a_window_of_a_kept_graph_bound_view_reads_only_its_first_rows() {
    let _zones = crate::store::test_hooks::ForcedZones::set(true);
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::InG1.rows(store).await;
        // A subject range: only a pass answers it.
        let (_, keeps) = pass_cases(Run::InG1, &rows).remove(0);
        let expected = admitted(&rows, &keeps);
        let kept = Run::InG1.view(store).await.keep_many(&keeps).await.unwrap();
        let rec = Recorder::start();
        let window = kept.window(0, 10).await.unwrap();
        let checked: u64 = rec
            .picked(|e| match e {
                Event::ComponentChecked(rows) => Some(*rows),
                _ => None,
            })
            .iter()
            .sum();
        assert!(
            checked <= FIRST_PIECE_ROWS as u64,
            "{residency}: {checked} rows checked"
        );
        let pieces = rec.count_where(|e| matches!(e, Event::ServedRunPiece(_)));
        assert!(pieces <= 2, "{residency}: {pieces} pieces read");
        assert_eq!(rec.count(&Event::ServedRunLocated), 0, "{residency}");
        let whole = rec.count_where(|e| matches!(e, Event::ServedKeepPass(_)));
        assert_eq!(whole, 0, "{residency}: no whole pass");
        assert_eq!(served_component(&window), Some("index:posg"), "{residency}");
        assert_eq!(row_list(&window).await, expected[..10], "{residency}");
    }
}

/// A window past the rows of a graph-bound served view a pass keep waits
/// on reads its run on file to the end: every kept row, the run located
/// once and kept for the plan, so a window of the view kept afresh reads
/// none of the run's pieces again.
#[tokio::test]
async fn a_window_past_a_kept_graph_bound_view_locates_its_run_once() {
    let (_dir, stores) = served_keep_stores().await;
    let (_, store) = stores
        .iter()
        .find(|(residency, _)| *residency == "on file")
        .unwrap();
    let rows = Run::InG1.rows(store).await;
    let (_, keeps) = pass_cases(Run::InG1, &rows).remove(0);
    let expected = admitted(&rows, &keeps);
    let view = Run::InG1.view(store).await;
    let kept = view.keep_many(&keeps).await.unwrap();
    let rec = Recorder::start();
    let window = kept.window(0, expected.len() + 1).await.unwrap();
    assert_eq!(row_list(&window).await, expected);
    assert_eq!(rec.count(&Event::ServedRunLocated), 1, "located once");
    let again = view.keep_many(&keeps).await.unwrap();
    let rec = Recorder::start();
    let first = again.window(0, 10).await.unwrap();
    let pieces = rec.count_where(|e| matches!(e, Event::ServedRunPiece(_)));
    assert_eq!(pieces, 0, "the located run kept");
    assert_eq!(row_list(&first).await, expected[..10]);
}

/// A capped count of a served view a pass keep waits on tests its rows only
/// until it reaches its cap; a cap past the kept rows counts them all.
#[tokio::test]
async fn a_capped_count_of_a_kept_served_view_stops_at_its_cap() {
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let keeps = vec![(QuadColumn::G, Keep::set([rows[0][3], rows[1][3]]))];
        let n = admitted(&rows, &keeps).len();

        let kept = Run::Whole
            .view(store)
            .await
            .keep_many(&keeps)
            .await
            .unwrap();
        let rec = Recorder::start();
        assert_eq!(kept.size_capped(10).await.unwrap(), 10, "{residency}");
        let passes = reached(&rec);
        assert_eq!(passes.len(), 1, "{residency}: {passes:?}");
        assert!(passes[0].0 <= FIRST_PIECE_ROWS, "{residency}: {passes:?}");

        let kept = Run::Whole
            .view(store)
            .await
            .keep_many(&keeps)
            .await
            .unwrap();
        assert_eq!(kept.size_capped(n + 1).await.unwrap(), n, "{residency}");
    }
}

/// Windows and capped counts of a served view pass keeps wait on answer as
/// slices and counts of its kept rows, each read a fresh kept view's first:
/// in every residency, over every run, whole and in one graph (in memory
/// its graph check's matches walked as far as a read reaches), for every
/// pass case, with zone maps on and off.
#[tokio::test]
async fn windows_and_counts_of_kept_served_views_answer_as_slices() {
    // A predicate set behind the run's key, listed where that costs less,
    // priced past any pass: it waits for one.
    let _listing = crate::store::test_hooks::ForcedViewListingRows::set((u64::MAX, 0));
    // With zone maps off an in-memory run bound to a graph is not served
    // (its graph check reads them): its windows and counts are the
    // unserved pass's, over the same rows.
    for zones in [true, false] {
        let _zones = crate::store::test_hooks::ForcedZones::set(zones);
        let (_dir, stores) = served_keep_stores().await;
        for (residency, store) in &stores {
            let residency = format!("{residency}, zones {zones}");
            for run in Run::ALL {
                let rows = run.rows(store).await;
                let served = served_component(&run.view(store).await);
                for (case, keeps) in pass_cases(run, &rows) {
                    let what = format!("{residency}, {run:?}, {case}");
                    let expected = admitted(&rows, &keeps);
                    let n = expected.len();
                    let windows = [
                        (0, 10),
                        (25, 40),
                        (n.saturating_sub(3), 10),
                        (0, usize::MAX),
                    ];
                    for (offset, limit) in windows {
                        let kept = run.view(store).await.keep_many(&keeps).await.unwrap();
                        let window = kept.window(offset, limit).await.unwrap();
                        let want = slice_of(&expected, offset, limit);
                        let got = if window.size().await.unwrap() == 0 {
                            vec![]
                        } else {
                            assert_eq!(
                                served_component(&window),
                                served,
                                "{what}: window({offset}, {limit})"
                            );
                            row_list(&window).await
                        };
                        assert_eq!(got, want, "{what}: window({offset}, {limit})");
                    }
                    for (cap, want) in [(7, n.min(7)), (n + 1, n)] {
                        let kept = run.view(store).await.keep_many(&keeps).await.unwrap();
                        assert_eq!(
                            kept.size_capped(cap).await.unwrap(),
                            want,
                            "{what}: size_capped({cap})"
                        );
                    }
                    let kept = run.view(store).await.keep_many(&keeps).await.unwrap();
                    assert_eq!(kept.size().await.unwrap(), n, "{what}: size");
                }
            }
        }
    }
}

/// How a narrowed case cuts its run's view before keeping it: not at all,
/// by a window (a range of the run), or by a window of it kept by a pass
/// (rows listed beside their ids), each cut wider than a pass's first
/// piece, so a bounded pass over it reads past that piece.
#[derive(Clone, Copy, Debug)]
enum Cut {
    Uncut,
    Window,
    KeptWindow,
}

impl Cut {
    const ALL: [Cut; 3] = [Cut::Uncut, Cut::Window, Cut::KeptWindow];

    /// The pass a kept window keeps before its window: every subject of
    /// `rows` but the first and the last.
    fn first_keep(rows: &[[TermCode; 4]]) -> Vec<(QuadColumn, Keep)> {
        let subjects = subject_codes(rows);
        let inner = subjects[1]..subjects[subjects.len() - 1];
        vec![(QuadColumn::S, Keep::range(inner))]
    }

    /// `run`'s view of `store`, matched afresh and cut; `rows` its rows.
    async fn view(
        self,
        store: &VortexRdfStore,
        run: Run,
        rows: &[[TermCode; 4]],
    ) -> VortexRdfStore {
        let view = run.view(store).await;
        match self {
            Cut::Uncut => view,
            Cut::Window => view.window(7, 20_000).await.unwrap(),
            Cut::KeptWindow => {
                let kept = view.keep_many(&Self::first_keep(rows)).await.unwrap();
                kept.window(5, 20_000).await.unwrap()
            }
        }
    }

    /// The cut view's rows, of its run's `rows`.
    fn rows(self, rows: &[[TermCode; 4]]) -> Vec<[TermCode; 4]> {
        match self {
            Cut::Uncut => rows.to_vec(),
            Cut::Window => slice_of(rows, 7, 20_000),
            Cut::KeptWindow => slice_of(&admitted(rows, &Self::first_keep(rows)), 5, 20_000),
        }
    }

    /// The keeps of a view so cut, of `rows` its rows, each beside its
    /// name: on a cut view [`pass_cases`]; on an uncut one an object set
    /// (the runs a search finds) under a subject range waiting, an
    /// object set searched behind one waiting and before another, and
    /// several object ranges (the runs their searches find) under one
    /// waiting.
    fn cases(
        self,
        run: Run,
        rows: &[[TermCode; 4]],
    ) -> Vec<(&'static str, Vec<(QuadColumn, Keep)>)> {
        if !matches!(self, Cut::Uncut) {
            return pass_cases(run, rows);
        }
        let objects: std::collections::BTreeSet<TermCode> = rows.iter().map(|r| r[2]).collect();
        let objects: Vec<TermCode> = objects.into_iter().collect();
        let some_objects = (
            QuadColumn::O,
            Keep::set([
                objects[0],
                objects[objects.len() / 2],
                objects[objects.len() - 1],
            ]),
        );
        let subjects = subject_codes(rows);
        let at = |eighths: usize| subjects[subjects.len() * eighths / 8];
        let range = (QuadColumn::S, Keep::range(at(1)..at(5)));
        let wider = (QuadColumn::S, Keep::range(at(0)..at(7)));
        let object_ranges = Keep::ranges([objects[0]..objects[2] + 1, objects[5]..objects[6] + 1]);
        assert!(
            matches!(object_ranges, Keep::Ranges(_)),
            "{object_ranges:?}"
        );
        vec![
            (
                "an object set, a subject range",
                vec![some_objects.clone(), range.clone()],
            ),
            (
                "a subject range, an object set, a subject range",
                vec![wider, some_objects, range.clone()],
            ),
            (
                "several object ranges, a subject range",
                vec![(QuadColumn::O, object_ranges), range],
            ),
        ]
    }
}

/// Windows and capped counts of a served view cut before its pass keeps
/// wait answer as slices and counts of its kept rows, and a window's base
/// row ids name those rows: in every residency, over the runs of `p0`, a
/// window, a kept window (its rows listed) and an object set's runs, each
/// wider than a pass's first piece, with zone maps on and off.
#[tokio::test]
async fn windows_and_counts_of_cut_kept_served_views_answer_as_slices() {
    // With zone maps off an in-memory run bound to a graph is not served,
    // as in the sweep above.
    for zones in [true, false] {
        let _zones = crate::store::test_hooks::ForcedZones::set(zones);
        let (_dir, stores) = served_keep_stores().await;
        for (residency, store) in &stores {
            let residency = format!("{residency}, zones {zones}");
            for run in Run::P0 {
                let rows = run.rows(store).await;
                let served = served_component(&run.view(store).await);
                for cut in Cut::ALL {
                    let cut_rows = cut.rows(&rows);
                    assert!(cut_rows.len() > FIRST_PIECE_ROWS, "{run:?}, {cut:?}");
                    for (case, keeps) in cut.cases(run, &cut_rows) {
                        let what = format!("{residency}, {run:?}, {cut:?}, {case}");
                        let expected = admitted(&cut_rows, &keeps);
                        let n = expected.len();
                        let windows = [
                            (0, 10),
                            (25, 40),
                            (n.saturating_sub(3), 10),
                            (0, usize::MAX),
                        ];
                        for (offset, limit) in windows {
                            let view = cut.view(store, run, &rows).await;
                            let kept = view.keep_many(&keeps).await.unwrap();
                            let window = kept.window(offset, limit).await.unwrap();
                            let mut want = slice_of(&expected, offset, limit);
                            let what = format!("{what}: window({offset}, {limit})");
                            if want.is_empty() {
                                assert_eq!(window.size().await.unwrap(), 0, "{what}");
                                continue;
                            }
                            assert_eq!(served_component(&window), served, "{what}");
                            assert_eq!(row_list(&window).await, want, "{what}");
                            let mut named = base_ordered_codes(&window).await;
                            named.sort_unstable();
                            want.sort_unstable();
                            assert_eq!(named, want, "{what}: the rows its ids name");
                        }
                        for (cap, want) in [(7, n.min(7)), (n + 1, n)] {
                            let view = cut.view(store, run, &rows).await;
                            let kept = view.keep_many(&keeps).await.unwrap();
                            let got = kept.size_capped(cap).await.unwrap();
                            assert_eq!(got, want, "{what}: size_capped({cap})");
                        }
                    }
                }
            }
        }
    }
}

/// A probe over a served view whose keeps only a pass answers tests the
/// view's rows only up to its window's last row, as a window of the kept
/// view does.
#[tokio::test]
async fn a_probe_over_a_served_view_stops_its_keep_pass() {
    let (_dir, stores) = served_keep_stores().await;
    for (residency, store) in &stores {
        let rows = Run::Whole.rows(store).await;
        let graphs = Keep::set([rows[0][3], rows[1][3]]);
        let expected = admitted(&rows, &[(QuadColumn::G, graphs.clone())]);
        let probe = Probe::new(None, None, None, None)
            .keep(QuadColumn::G, graphs)
            .window(0, Some(10));
        let view = Run::Whole.view(store).await;
        let rec = Recorder::start();
        let got = probe_rows(&view, &probe).await;
        let passes = reached(&rec);
        assert_eq!(passes.len(), 1, "{residency}: {passes:?}");
        assert!(passes[0].0 <= FIRST_PIECE_ROWS, "{residency}: {passes:?}");
        assert_eq!(got, expected[..10], "{residency}");
    }
}

mod graph_apart;
