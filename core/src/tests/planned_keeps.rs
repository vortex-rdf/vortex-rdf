//! A list of keeps, `keep_many`'s or a probe's, is planned together before
//! any keep runs: a keep that the view's bounds or its column's whole
//! bounds hold none of answers the empty view, and one they hold whole is
//! dropped; the rest run in column order, the subject first, then the
//! predicate, the object and the graph, whatever the order given. So every
//! order of a list keeping each column once reads alike, through
//! `keep_many` and through a probe's reads: the same rows, in the same
//! order, the planner asked the same questions, in every residency, served
//! by either index or by none. Two keeps of one column run in the order
//! given, keeping the same rows in either order.

use std::collections::BTreeSet;

use super::*;
use crate::store::query::planner::Pick;
use crate::store::test_hooks::ForcedZones;
use crate::{Keep, Probe, QuadColumn};

/// [`fixture_quads`]' Dictionary stores under each index set, beside its
/// name and the residency's: by copy (`index:posg` serves `?p??`), by
/// reference and with none, each built in memory, read into memory and
/// read off its file. Keep the `TempDir`s alive while the stores are used.
async fn stores() -> (Vec<tempfile::TempDir>, Vec<(String, VortexRdfStore)>) {
    let mut dirs = Vec::new();
    let mut stores = Vec::new();
    for config in IndexConfig::ALL {
        let (dir, residencies) =
            residencies(&fixture_quads(), LayoutStrategy::Dictionary, config.types()).await;
        dirs.push(dir);
        for (residency, store) in residencies {
            stores.push((format!("{} {residency}", config.name()), store));
        }
    }
    (dirs, stores)
}

/// `store`'s view `(? p0 ? ?)`, matched afresh, so nothing is kept, located
/// or read before it.
async fn p0(store: &VortexRdfStore) -> VortexRdfStore {
    matched_view(store, None, Some(&iri("p0")), None, None).await
}

/// The distinct codes of `column` in `rows`, ascending.
fn codes_of(rows: &[[TermCode; 4]], column: QuadColumn) -> Vec<TermCode> {
    let codes: BTreeSet<TermCode> = rows.iter().map(|row| row[column.index()]).collect();
    codes.into_iter().collect()
}

/// Keeps of the run `rows` of `(? p0 ? ?)`: three of its subjects, its two
/// smallest objects and its two smallest graphs, each a set, so `index:posg`
/// searches the objects, may locate the subjects in the base and passes the
/// graphs. The subjects are of rows both other keeps admit: the last of the
/// smaller object, the first of the larger and one between them, so the
/// three rows come in another order by the index (object first) than by the
/// base (subject first).
fn keeps_of(rows: &[[TermCode; 4]]) -> [(QuadColumn, Keep); 3] {
    let (o, g) = (codes_of(rows, QuadColumn::O), codes_of(rows, QuadColumn::G));
    let objects = Keep::set(o[..2].iter().copied());
    let graphs = Keep::set(g[..2].iter().copied());
    let mut admitted: Vec<[TermCode; 4]> = rows
        .iter()
        .filter(|row| objects.admits(row[2]) && graphs.admits(row[3]))
        .copied()
        .collect();
    admitted.sort_unstable();
    let subjects_of = |object: TermCode| {
        admitted
            .iter()
            .filter(move |row| row[2] == object)
            .map(|row| row[0])
    };
    let last_of_smaller = subjects_of(o[0])
        .next_back()
        .expect("a row of the smaller object");
    let first_of_larger = subjects_of(o[1])
        .next()
        .expect("a row of the larger object");
    let between = admitted[admitted.len() / 2][0];
    [
        (
            QuadColumn::S,
            Keep::set([last_of_smaller, first_of_larger, between]),
        ),
        (QuadColumn::O, objects),
        (QuadColumn::G, graphs),
    ]
}

/// The lists of keeps of `rows` the cases order every way: the three keeps
/// of [`keeps_of`], its subjects and graphs (the subjects behind a keep only
/// a pass answers, in one order), a range of the middle half of the run's
/// subjects with its objects (a range `index:posg` passes, objects it
/// searches), two ranges of its subjects with its objects (several ranges
/// `index:posg` passes too), and its subjects and graphs with two ranges of
/// its objects, the three smallest and the fifth and sixth (which
/// `index:posg` searches).
fn lists(rows: &[[TermCode; 4]]) -> Vec<Vec<(QuadColumn, Keep)>> {
    let [subjects, objects, graphs] = keeps_of(rows);
    let all_subjects = codes_of(rows, QuadColumn::S);
    let subject = |part: usize| all_subjects[all_subjects.len() * part / 8];
    let range = Keep::range(subject(2)..subject(6));
    let subject_ranges = Keep::ranges([subject(1)..subject(2), subject(4)..subject(6)]);
    let o = codes_of(rows, QuadColumn::O);
    let object_ranges = Keep::ranges([o[0]..o[2] + 1, o[4]..o[5] + 1]);
    for keep in [&subject_ranges, &object_ranges] {
        assert!(matches!(keep, Keep::Ranges(_)), "{keep:?}");
    }
    vec![
        vec![subjects.clone(), objects.clone(), graphs.clone()],
        vec![subjects.clone(), graphs.clone()],
        vec![(QuadColumn::S, range), objects.clone()],
        vec![(QuadColumn::S, subject_ranges), objects],
        vec![subjects, (QuadColumn::O, object_ranges), graphs],
    ]
}

/// Every order of `items`.
fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut every = Vec::new();
    for (at, item) in items.iter().enumerate() {
        let mut rest = items.to_vec();
        rest.remove(at);
        for mut order in orders(&rest) {
            order.insert(0, item.clone());
            every.push(order);
        }
    }
    every
}

/// The questions a read asked the planner, each kind with each pick it got.
type Asked = BTreeSet<(&'static str, Pick)>;

/// What each read of `(? p0 ? ?)` kept by one list of keeps gives, beside
/// the questions it asked: the view `keep_many` keeps, read whole; and a
/// probe of the pattern and the keeps counted, read whole and windowed to
/// its first two rows.
#[derive(Debug, PartialEq)]
struct Reads {
    kept: (Vec<[TermCode; 4]>, Asked),
    counted: (usize, Asked),
    probed: (Vec<[TermCode; 4]>, Asked),
    windowed: (Vec<[TermCode; 4]>, Asked),
}

/// [`Reads`] of `store`'s `(? p0 ? ?)` kept by `keeps`, in their order.
async fn reads(store: &VortexRdfStore, keeps: &[(QuadColumn, Keep)]) -> Reads {
    let view = p0(store).await;
    let rec = Recorder::start();
    let kept = view.keep_many(keeps).await.unwrap();
    let kept = (row_list(&kept).await, rec.planned());
    let probe = keeps.iter().fold(
        Probe::new(None, Some(iri("p0")), None, None),
        |probe, (column, keep)| probe.keep(*column, keep.clone()),
    );
    let rec = Recorder::start();
    let counted = (store.count_probe(&probe).await.unwrap(), rec.planned());
    let rec = Recorder::start();
    let probed = (probe_rows(store, &probe).await, rec.planned());
    let rec = Recorder::start();
    let windowed = probe_rows(store, &probe.clone().window(0, Some(2))).await;
    let windowed = (windowed, rec.planned());
    Reads {
        kept,
        counted,
        probed,
        windowed,
    }
}

/// `rows`, sorted.
fn sorted(mut rows: Vec<[TermCode; 4]>) -> Vec<[TermCode; 4]> {
    rows.sort_unstable();
    rows
}

/// Every order of a list of keeps reads alike, through `keep_many` and a
/// probe's reads, in every residency of every index set: the rows the keeps
/// admit, in one order, the planner asked the same questions.
#[tokio::test]
async fn every_order_of_a_list_of_keeps_reads_alike() {
    let (_dirs, stores) = stores().await;
    for (name, store) in &stores {
        let rows = row_list(&p0(store).await).await;
        for list in lists(&rows) {
            let want = sorted(admitted(&rows, &list));
            assert!(!want.is_empty(), "{name}: the keeps admit rows");
            let mut first: Option<Reads> = None;
            for order in orders(&list) {
                let what = format!("{name}: {order:?}");
                let read = reads(store, &order).await;
                assert_eq!(sorted(read.kept.0.clone()), want, "{what}");
                assert_eq!(read.counted.0, want.len(), "{what}");
                assert_eq!(sorted(read.probed.0.clone()), want, "{what}");
                let first_two: Vec<_> = read.probed.0.iter().take(2).copied().collect();
                assert_eq!(read.windowed.0, first_two, "{what}: the window");
                match &first {
                    None => first = Some(read),
                    Some(first) => assert_eq!(&read, first, "{what}"),
                }
            }
        }
    }
}

/// Two keeps of one column, a set and a range of the subject, keep the same
/// rows in either order and beside a keep of another column, through
/// `keep_many` and a probe's reads, in every residency of every index set:
/// a column's keeps run in the order given, which may leave the rows in
/// another order.
#[tokio::test]
async fn two_keeps_of_one_column_keep_the_same_rows_in_either_order() {
    let (_dirs, stores) = stores().await;
    for (name, store) in &stores {
        let rows = row_list(&p0(store).await).await;
        let [subjects, objects, _] = keeps_of(&rows);
        let Keep::Set(three) = &subjects.1 else {
            unreachable!("a set of subjects")
        };
        let below_last = (QuadColumn::S, Keep::range(three[0]..three[three.len() - 1]));
        let list = [subjects, below_last, objects];
        let want = sorted(admitted(&rows, &list));
        assert!(!want.is_empty(), "{name}: the keeps admit rows");
        assert!(
            want.len() < admitted(&rows, &[list[0].clone(), list[2].clone()]).len(),
            "{name}: the range narrows the set"
        );
        for order in orders(&list) {
            let what = format!("{name}: {order:?}");
            let read = reads(store, &order).await;
            assert_eq!(sorted(read.kept.0), want, "{what}");
            assert_eq!(read.counted.0, want.len(), "{what}");
            assert_eq!(sorted(read.probed.0), want, "{what}");
        }
    }
}

/// A set built as `Keep::Set` straight from codes out of order, one of them
/// repeated, keeps the rows its codes admit, as the set `Keep::set` builds
/// of them does, through `keep`, `keep_many` and a probe's reads, in every
/// residency of every index set: the reads take its codes sorted. Its first
/// code is past the view's in the column, so it admits only the rows of the
/// column's first code.
#[tokio::test]
async fn a_set_built_out_of_order_keeps_the_rows_its_codes_admit() {
    let (_dirs, stores) = stores().await;
    for (name, store) in &stores {
        let rows = row_list(&p0(store).await).await;
        for column in [QuadColumn::S, QuadColumn::O, QuadColumn::G] {
            let codes = codes_of(&rows, column);
            let (first, past) = (codes[0], codes[codes.len() - 1] + 1);
            let backwards = vec![past, first, first];
            let what = format!("{name}: {column:?} {backwards:?}");
            let set = Keep::Set(vortex_buffer::Buffer::from(backwards));
            let want = sorted(admitted(&rows, &[(column, Keep::set([first, past]))]));
            assert!(
                !want.is_empty() && want.len() < rows.len(),
                "{what}: the set narrows"
            );
            let kept = p0(store).await.keep(column, &set).await.unwrap();
            assert_eq!(sorted(row_list(&kept).await), want, "{what}: keep");
            let read = reads(store, &[(column, set)]).await;
            assert_eq!(sorted(read.kept.0), want, "{what}: keep_many");
            assert_eq!(read.counted.0, want.len(), "{what}: count");
            assert_eq!(sorted(read.probed.0), want, "{what}: probe");
        }
    }
}

/// A list kept of a view whose own keep waits runs after that keep, and a
/// window of the view it leaves is cut from its whole read, in every
/// residency of every index set; some of those views' keeps of the graphs
/// do wait.
#[tokio::test]
async fn a_list_kept_after_a_waiting_keep_windows_as_its_whole_reads() {
    let (_dirs, stores) = stores().await;
    let mut waited = 0;
    for (name, store) in &stores {
        let rows = row_list(&p0(store).await).await;
        let [subjects, objects, graphs] = keeps_of(&rows);
        let view = p0(store).await;
        let rec = Recorder::start();
        let view = view.keep(graphs.0, &graphs.1).await.unwrap();
        waited += rec.count(&Event::KeepPending);
        let kept = view
            .keep_many(&[objects.clone(), subjects.clone()])
            .await
            .unwrap();
        let whole = row_list(&kept).await;
        let want = admitted(&rows, &[graphs, objects, subjects]);
        assert_eq!(sorted(whole.clone()), sorted(want), "{name}");
        for (offset, limit) in [(0, 2), (1, 2), (0, whole.len() + 1)] {
            let window = row_list(&kept.window(offset, limit).await.unwrap()).await;
            let cut: Vec<_> = whole.iter().skip(offset).take(limit).copied().collect();
            assert_eq!(window, cut, "{name}: {offset}, {limit}");
        }
    }
    assert!(waited > 0, "some view's keep of the graphs waits");
}

/// A subject set listed after a keep only a pass answers, on the view
/// `index:posg` serves by copy, is located in the base before that keep
/// waits: the pass then tests only the subjects' rows, which come in base
/// order, not the index's.
#[tokio::test]
async fn a_subject_set_listed_after_a_pass_is_located_first() {
    let (_dir, stores) = residencies(
        &fixture_quads(),
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    )
    .await;
    for (residency, store) in &stores {
        let view = p0(store).await;
        assert_eq!(served_component(&view), Some("index:posg"), "{residency}");
        let rows = row_list(&view).await;
        let [subjects, _, graphs] = keeps_of(&rows);
        let keeps = [graphs, subjects];
        let want = admitted(&base_ordered_codes(&view).await, &keeps);
        assert_ne!(
            want,
            admitted(&rows, &keeps),
            "{residency}: the index's order is not base order"
        );
        let rec = Recorder::start();
        let kept = view.keep_many(&keeps).await.unwrap();
        let located = rec.count_where(|e| matches!(e, Event::SubjectsLocated(_)));
        assert_eq!(located, 1, "{residency}: the subjects located");
        assert_eq!(
            served_component(&kept),
            None,
            "{residency}: a view on the base"
        );
        assert_eq!(row_list(&kept).await, want, "{residency}");
    }
}

/// Keeps called one at a time keep the rows `keep_many` keeps, in every
/// order of every list, whether or not a read runs each keep before the
/// next, in every residency of every index set; and in its order wherever
/// the subjects are kept before the objects, which `index:posg` searches
/// when called, so no keep that ran is behind a keep of an earlier column
/// (one that waits is planned again with it). Keeps waiting before one
/// `keep_many` runs first, the graphs (a pass on the view `index:posg`
/// serves) before the subjects or the objects, are planned again with it,
/// and a read's run is narrowed only where they would all wait again as
/// passes: the rows and their order are `keep_many`'s either way.
#[tokio::test]
async fn keeps_called_one_at_a_time_read_as_keep_many_in_every_order() {
    let (_dirs, stores) = stores().await;
    for (name, store) in &stores {
        let rows = row_list(&p0(store).await).await;
        for list in lists(&rows) {
            let want = row_list(&p0(store).await.keep_many(&list).await.unwrap()).await;
            assert_eq!(
                sorted(want.clone()),
                sorted(admitted(&rows, &list)),
                "{name}"
            );
            for order in orders(&list) {
                let at = |column| order.iter().position(|(c, _)| *c == column);
                let planned = at(QuadColumn::S)
                    .zip(at(QuadColumn::O))
                    .is_none_or(|(s, o)| s < o);
                for read in [false, true] {
                    let kept = one_at_a_time(p0(store).await, &order, read).await;
                    let what = format!("{name}: {order:?}, read {read}");
                    if planned {
                        assert_eq!(kept, want, "{what}");
                    } else {
                        assert_eq!(sorted(kept), sorted(want.clone()), "{what}");
                    }
                }
            }
        }
    }
}

/// The rows of `view` kept by each keep of `keeps` in turn, one call at a
/// time, the view read after each where `read` is set.
async fn one_at_a_time(
    view: VortexRdfStore,
    keeps: &[(QuadColumn, Keep)],
    read: bool,
) -> Vec<[TermCode; 4]> {
    let mut kept = view;
    for (column, keep) in keeps {
        kept = kept.keep(*column, keep).await.unwrap();
        if read {
            kept.size().await.unwrap();
        }
    }
    row_list(&kept).await
}

/// Only a served view plans a keep again with the keeps waiting on it:
/// there a subject set is located only as the view's first keep, so one
/// kept after waiting graphs is located in the base, the graphs planned
/// again over its rows, a view on the base. By reference and with no index,
/// a subject set is located or searched beneath waiting keeps, so planning
/// the graphs again would build the view the subject keep builds: they wait
/// as they did, and no keep waits again.
#[tokio::test]
async fn only_a_served_view_plans_a_keep_again_with_the_waiting_ones() {
    let (_dirs, stores) = stores().await;
    let (mut served, mut unserved) = (0, 0);
    for (name, store) in &stores {
        let view = p0(store).await;
        let rows = row_list(&view).await;
        let [subjects, _, graphs] = keeps_of(&rows);
        let rec = Recorder::start();
        let waiting = view.keep(graphs.0, &graphs.1).await.unwrap();
        let waited = rec.count_where(|e| matches!(e, Event::KeepPending));
        let kept = waiting.keep(subjects.0, &subjects.1).await.unwrap();
        if waited == 1 && served_component(&view).is_some() {
            assert_eq!(served_component(&kept), None, "{name}: on the base");
            served += 1;
        } else if waited == 1 {
            let again = rec.count_where(|e| matches!(e, Event::KeepPending));
            assert_eq!(again, 1, "{name}: no keep waits again");
            unserved += 1;
        }
        let want = sorted(admitted(&rows, &[graphs, subjects]));
        assert_eq!(sorted(row_list(&kept).await), want, "{name}");
    }
    assert!(
        served > 0 && unserved > 0,
        "graphs wait on either kind of view"
    );
}

/// A list holding a keep that settles the view empty, one holding no code
/// or one past every code of its column, reads as that keep alone does in
/// every residency of every index set: no keep before it is looked up or
/// passed, and none of the list's reads asks the planner more.
#[tokio::test]
async fn a_list_a_keep_settles_empty_reads_as_that_keep_alone() {
    let (_dirs, stores) = stores().await;
    for (name, store) in &stores {
        let rows = row_list(&p0(store).await).await;
        let [subjects, objects, _] = keeps_of(&rows);
        let every_object = codes_of(&row_list(store).await, QuadColumn::O);
        let past = every_object[every_object.len() - 1] + 1;
        for empty in [
            (QuadColumn::G, Keep::set([])),
            (QuadColumn::O, Keep::set([past])),
        ] {
            let what = format!("{name}: {empty:?}");
            let alone = reads(store, std::slice::from_ref(&empty)).await;
            assert_eq!(alone.counted.0, 0, "{what}");
            let listed = reads(store, &[subjects.clone(), objects.clone(), empty]).await;
            assert_eq!(listed, alone, "{what}");
        }
    }
}

/// The keeps `rec` saw settled by bounds: whether each held none of the
/// codes, in order.
fn settled(rec: &Recorder) -> Vec<bool> {
    rec.picked(|e| match e {
        Event::KeepSettled { none } => Some(*none),
        _ => None,
    })
}

/// In memory, a subject-bound match is a run of the subject-sorted base,
/// whose statistics bound its subjects to the one code: a keep of the
/// subject that holds that code settles the view whole and one that misses
/// it settles it empty, no row read and the planner asked nothing, with
/// zones on or off, under every index set.
#[tokio::test]
async fn a_subject_run_settles_a_keep_of_its_subject() {
    let (_dirs, stores) = stores().await;
    for (name, store) in stores.iter().filter(|(name, _)| !name.ends_with("on file")) {
        let subject = iri_subject("s0005");
        let view = matched_view(store, Some(&subject), None, None, None).await;
        let s = view.view_statistics().code_bounds[QuadColumn::S.index()]
            .unwrap_or_else(|| panic!("{name}: a subject run's bounds"))
            .0;
        let rows = row_list(&view).await;
        assert!(!rows.is_empty(), "{name}: the subject's rows");
        for zones in [true, false] {
            let _zones = ForcedZones::set(zones);
            let what = format!("{name}, zones {zones}");
            for (keep, kept) in [
                (Keep::range(s..s + 1), rows.clone()),
                (Keep::set([s]), rows.clone()),
                (Keep::range(s + 1..s + 5), vec![]),
                (Keep::set([s - 1, s + 1]), vec![]),
            ] {
                let view = matched_view(store, Some(&subject), None, None, None).await;
                let rec = Recorder::start();
                let got = view
                    .keep_many(&[(QuadColumn::S, keep.clone())])
                    .await
                    .unwrap();
                assert_eq!(settled(&rec), vec![kept.is_empty()], "{what}: {keep:?}");
                assert_eq!(rec.planned(), Asked::new(), "{what}: {keep:?}");
                assert_eq!(row_list(&got).await, kept, "{what}: {keep:?}");
            }
        }
    }
}

/// The store of `stores` read off its file.
fn on_file<'s>(stores: &'s [(&'static str, VortexRdfStore); 3]) -> &'s VortexRdfStore {
    let on_file = stores.iter().find(|(residency, _)| *residency == "on file");
    &on_file.expect("a store read off its file").1
}

/// `rows`' predicate, beside another predicate of `store`.
async fn predicate_and_another(
    store: &VortexRdfStore,
    rows: &[[TermCode; 4]],
) -> (TermCode, TermCode) {
    let [p] = codes_of(rows, QuadColumn::P)[..] else {
        panic!("one predicate")
    };
    let every = codes_of(&row_list(store).await, QuadColumn::P);
    (p, every.into_iter().find(|&code| code != p).unwrap())
}

/// On file, a predicate-bound match of a store without an index carries its
/// equality on the predicate, whose statistics bound the predicate to the
/// one code: a keep of the predicate holding that code settles the view
/// whole and one missing it settles it empty, no row read and the planner
/// asked nothing, with zones on or off; a keep of another column, the
/// subject, it does not settle.
#[tokio::test]
async fn a_pushed_equality_settles_a_keep_of_its_column() {
    let (_dir, stores) = residencies(
        &fixture_quads(),
        LayoutStrategy::Dictionary,
        IndexConfig::NoIndex.types(),
    )
    .await;
    let store = on_file(&stores);
    let view = p0(store).await;
    let rows = row_list(&view).await;
    let (p, other) = predicate_and_another(store, &rows).await;
    assert_eq!(
        view.view_statistics().code_bounds[QuadColumn::P.index()],
        Some((p, p)),
        "the pushed equality's bounds"
    );
    for zones in [true, false] {
        let _zones = ForcedZones::set(zones);
        for (keep, kept) in [
            (Keep::set([p]), rows.clone()),
            (Keep::set([p, other]), rows.clone()),
            (Keep::set([other]), vec![]),
        ] {
            let what = format!("zones {zones}: {keep:?}");
            let view = p0(store).await;
            let rec = Recorder::start();
            let got = view
                .keep_many(&[(QuadColumn::P, keep.clone())])
                .await
                .unwrap();
            assert_eq!(settled(&rec), vec![kept.is_empty()], "{what}");
            assert_eq!(rec.planned(), Asked::new(), "{what}");
            assert_eq!(row_list(&got).await, kept, "{what}");
        }
        let [subjects, _, _] = keeps_of(&rows);
        let rec = Recorder::start();
        let got = p0(store)
            .await
            .keep_many(std::slice::from_ref(&subjects))
            .await
            .unwrap();
        assert_eq!(settled(&rec), Vec::<bool>::new(), "zones {zones}: subjects");
        assert_eq!(
            row_list(&got).await,
            admitted(&rows, &[subjects]),
            "zones {zones}: subjects"
        );
    }
}

/// On file, under every index set, a keep of the column a match binds
/// keeps the rows it admits, settled or not, through `keep_many` and a
/// probe; and a view whose two equalities bind one column to two codes
/// keeps none, whichever code its keeps hold.
#[tokio::test]
async fn a_file_view_keeps_the_rows_a_keep_of_its_bound_column_admits() {
    for config in IndexConfig::ALL {
        let (_dir, stores) =
            residencies(&fixture_quads(), LayoutStrategy::Dictionary, config.types()).await;
        let store = on_file(&stores);
        let rows = row_list(&p0(store).await).await;
        let (p, other) = predicate_and_another(store, &rows).await;
        let p1 = iri("p1");
        let twice = p0(store)
            .await
            .match_pattern(None, Some(&p1), None, None)
            .await
            .unwrap();
        for keep in [Keep::set([p]), Keep::set([p, other]), Keep::set([other])] {
            let what = format!("{}: {keep:?}", config.name());
            let keeps = [(QuadColumn::P, keep.clone())];
            let want = admitted(&rows, &keeps);
            let got = p0(store).await.keep_many(&keeps).await.unwrap();
            assert_eq!(row_list(&got).await, want, "{what}");
            let probe =
                Probe::new(None, Some(iri("p0")), None, None).keep(QuadColumn::P, keep.clone());
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                want.len(),
                "{what}"
            );
            let got = twice.keep_many(&keeps).await.unwrap();
            assert!(row_list(&got).await.is_empty(), "{what}: two equalities");
        }
    }
}
