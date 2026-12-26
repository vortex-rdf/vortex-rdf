//! A view's subject range on a pattern that binds no subject, read through
//! the pattern's located run as a probe's is (`subject_range.rs`): by
//! reference the range waits on the view, as a keep on `p`, `o` or `g`
//! does, and a read cuts the run to the positions listing the range's rows,
//! two searches of the quad table's subjects and two of the run's row ids,
//! reading only the ids kept. By copy a served view whose index sorts the
//! subject behind its key (`?p??`, `?p?g` on `index:posg`) asks when kept
//! whether the run moves to the quad table's rows of the range
//! (`RunToBase`): if so the range waits as a lookup each read answers from
//! those rows, else the served pass waits, as before. The kept rows are a
//! view on the base, in base order, which a window or capped count reads
//! only to its last row, and they are brute force's.

use super::subject_range::{
    big_patterns, patterns, range_cases, range_quads, range_stores, subjects, tested,
};
use super::*;
use crate::store::query::planner::Pick;
use crate::store::test_hooks::ForcedKeepsBound;

/// The view of `store` that `name` (of [`patterns`]) matches: `big`'s
/// rows, those in `g1`, `"v1"`'s, or `big`'s with `"v1"`.
async fn pattern_view(store: &VortexRdfStore, name: &str) -> VortexRdfStore {
    let big = iri("big");
    let v1 = Term::Literal(Literal::new_simple_literal("v1"));
    let g1 = numbered_graph(1);
    match name {
        "?p??" => matched_view(store, None, Some(&big), None, None).await,
        "?p?g" => matched_view(store, None, Some(&big), None, Some(&g1)).await,
        "??o?" => matched_view(store, None, None, Some(&v1), None).await,
        "?po?" => matched_view(store, None, Some(&big), Some(&v1), None).await,
        _ => unreachable!("no view named {name}"),
    }
}

/// `pattern`'s code pattern among [`patterns`].
async fn named_pattern(store: &VortexRdfStore, name: &str) -> CodePattern {
    let found = patterns(store).await.into_iter().find(|(n, _)| *n == name);
    found.expect("a named pattern").1
}

/// `view` with each of `keeps` called on it, in order.
async fn keep_each(view: &VortexRdfStore, keeps: &[(QuadColumn, Keep)]) -> VortexRdfStore {
    let mut kept = view.clone();
    for (column, keep) in keeps {
        kept = kept.keep(*column, keep).await.unwrap();
    }
    kept
}

/// The pending ids `rec` saw read: the rows of every `IdsSorted`.
fn ids_read(rec: &Recorder) -> usize {
    rec.rows(|e| match e {
        Event::IdsSorted(rows) => Some(*rows),
        _ => None,
    })
}

/// Whether `rec` saw keeps waiting on a by-reference view read through the
/// located run of its pattern.
fn read_through_the_run(rec: &Recorder) -> bool {
    rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_))) > 0
}

/// By reference, `big`'s view, its 8,000 row ids unread, kept to 50
/// subjects: the range waits on the view, and a read cuts the pattern's
/// located run to the positions listing the range's 200 rows of `big`, by
/// searches alone, reading no other id and testing nothing. The rows, in
/// base order, their count and a window of them are brute force's, in
/// every residency.
#[tokio::test]
async fn a_by_reference_views_subject_range_is_cut_from_its_run() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let what = format!("{residency}: {name}");
        let view = pattern_view(store, name).await;
        assert!(selection_pending(&view), "{what}: the run's ids unread");
        let range = subjects(store, 100, 150).await;
        let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        assert_eq!(want.len(), 200, "{what}: four rows of big a subject");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        assert_eq!(rec.count(&Event::KeepPending), 1, "{what}: the range waits");
        assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
        assert_eq!(row_list(&kept).await, want, "{what}: rows, in base order");
        let window = kept.window(5, 20).await.unwrap();
        assert_eq!(row_list(&window).await, want[5..25], "{what}: window");
        assert!(read_through_the_run(&rec), "{what}: read through the run");
        assert_eq!(ids_read(&rec), 0, "{what}: no id read");
        assert_eq!(tested(&rec), 0, "{what}: nothing tested");
    }
}

/// By reference, `big`'s view kept to 1,000 subjects, whose 4,000 rows of
/// `big` the run is cut to: a window of 10 rows walks the cut run only to
/// its tenth row, and a count capped at 10 is the cut's length capped,
/// neither reading an id, and the window's rows are brute force's first,
/// in base order, in every residency.
#[tokio::test]
async fn a_by_reference_views_subject_range_window_walks_to_its_last_row() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let what = format!("{residency}: {name}");
        let range = subjects(store, 0, 1_000).await;
        let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        let view = pattern_view(store, name).await;
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        let rec = Recorder::start();
        let window = kept.window(0, 10).await.unwrap();
        assert_eq!(row_list(&window).await, want[..10], "{what}: window");
        assert_eq!(
            rec.count(&Event::PendingKeepsLocated(10)),
            1,
            "{what}: the window walked to its tenth row"
        );
        assert_eq!(
            kept.clone().size_capped(10).await.unwrap(),
            10,
            "{what}: capped count"
        );
        assert_eq!(
            rec.count(&Event::PendingKeepsLocated(10)),
            1,
            "{what}: the capped count walked no row"
        );
        assert_eq!(
            rec.count(&Event::PendingKeepsCounted(4_000)),
            1,
            "{what}: the capped count counted the cut"
        );
        assert_eq!(ids_read(&rec), 0, "{what}: no id read");
    }
}

/// By reference, `big`'s view kept to 50 subjects, and apart to a set of
/// two located in the base: the range's count, rows and a window, and the
/// set's location, pin the codes the view's match resolved, no term of
/// its pattern looked up in the dictionary again, and keep brute force's
/// rows, in every residency.
#[tokio::test]
async fn a_by_reference_views_waiting_keeps_look_no_term_up_again() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let what = format!("{residency}: {name}");
        let view = pattern_view(store, name).await;
        let range = subjects(store, 100, 150).await;
        let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        let s7 = code_of(store, "<http://example.org/s0007>").await;
        let s9 = code_of(store, "<http://example.org/s0009>").await;
        let set = Keep::set([s7, s9]);
        let mut want_set = brute(store, pattern, &[(QuadColumn::S, set.clone())]).await;
        want_set.sort_unstable();
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
        assert_eq!(row_list(&kept).await, want, "{what}: rows");
        let window = kept.window(5, 20).await.unwrap();
        assert_eq!(row_list(&window).await, want[5..25], "{what}: window");
        let located = view.keep(QuadColumn::S, &set).await.unwrap();
        assert_eq!(row_list(&located).await, want_set, "{what}: the set's rows");
        let located = rec.count_where(|e| matches!(e, Event::SubjectsLocated(_)));
        assert_eq!(located, 1, "{what}: the set located in the base");
        assert_eq!(
            rec.count(&Event::PatternPrepared),
            0,
            "{what}: no term looked up again"
        );
    }
}

/// By reference, `big`'s view kept to 50 subjects and to 1,000: its count,
/// capped or not, is the length of the run the range cuts, which leaves
/// nothing there to test, no id of the run read and no view of its rows
/// built, and is cached for the view's clones; the rows, read after, are
/// brute force's, in every residency.
#[tokio::test]
async fn a_by_reference_views_subject_range_is_counted_unread() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        for (from, to) in [(100, 150), (0, 1_000)] {
            let what = format!("{residency}: {name} kept to s{from}..s{to}");
            let range = subjects(store, from, to).await;
            let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            want.sort_unstable();
            let view = pattern_view(store, name).await;
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            let rec = Recorder::start();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert_eq!(kept.size_capped(10).await.unwrap(), 10, "{what}: capped");
            let every = kept.size_capped(usize::MAX).await.unwrap();
            assert_eq!(every, want.len(), "{what}: capped at every row");
            let clone = kept.clone();
            assert_eq!(clone.size().await.unwrap(), want.len(), "{what}: a clone");
            assert_eq!(
                rec.count(&Event::PendingKeepsCounted(want.len())),
                1,
                "{what}: counted once, for the view and its clones"
            );
            assert!(!read_through_the_run(&rec), "{what}: no view of the rows");
            let rids = rec.count_where(|e| matches!(e, Event::RidsRead(_)));
            assert_eq!(rids, 0, "{what}: no row id of the run read");
            assert_eq!(ids_read(&rec), 0, "{what}: no id sorted");
            assert_eq!(row_list(&kept).await, want, "{what}: rows, in base order");
        }
    }
}

/// By reference, `big`'s view kept to 50 subjects and counted: a clone's
/// window, then a read of every row, start from the cut the count found,
/// the pattern's run neither located nor cut again, each reading the ids it
/// returns; their rows are brute force's, in every residency.
#[tokio::test]
async fn a_by_reference_views_reads_after_its_count_cut_no_run_again() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let what = format!("{residency}: {name} kept to s100..s150");
        let range = subjects(store, 100, 150).await;
        let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        let view = pattern_view(store, name).await;
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        let clone = kept.clone();
        let located = |rec: &Recorder| {
            let found = rec.count_where(|e| matches!(e, Event::ReferenceSearched { .. }));
            (found, rec.count(&Event::LocatedKeepSearched))
        };
        let rec = Recorder::start();
        assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
        assert_eq!(located(&rec), (1, 1), "{what}: the count locates and cuts");
        let rec = Recorder::start();
        let window = clone.window(5, 20).await.unwrap();
        assert_eq!(
            row_list(&window).await,
            want[5..25],
            "{what}: a clone's window"
        );
        assert_eq!(row_list(&kept).await, want, "{what}: every row");
        assert_eq!(located(&rec), (0, 0), "{what}: no read locates or cuts");
        let walked = rec.count(&Event::PendingKeepsLocated(25));
        assert_eq!(walked, 1, "{what}: the window walks the cut");
        let taken = rec.count(&Event::PendingKeepsLocated(want.len()));
        assert_eq!(taken, 1, "{what}: the read takes it");
    }
}

/// By reference, `big`'s view kept to 1,000 subjects and counted, its cut
/// kept with its waiting keeps, then kept again: to 50 of those subjects,
/// to the object `"v1"`, or to two subjects. The view each keep after the
/// count leaves holds waiting keeps of its own, no cut counted, so its
/// count, rows and window are those of both keeps, brute force's, never
/// the first cut's; the narrower range's count is its own cut's length.
/// In every residency.
#[tokio::test]
async fn a_keep_after_a_by_reference_views_count_counts_its_own_keeps() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let name = "?p??";
        let view = pattern_view(store, name).await;
        let pattern = named_pattern(store, name).await;
        let wide = (QuadColumn::S, subjects(store, 0, 1_000).await);
        let first = brute(store, pattern, std::slice::from_ref(&wide)).await;
        let s7 = code_of(store, "<http://example.org/s0007>").await;
        let s9 = code_of(store, "<http://example.org/s0009>").await;
        let v1 = code_of(store, "\"v1\"").await;
        let then = [
            (QuadColumn::S, subjects(store, 100, 150).await),
            (QuadColumn::O, Keep::set([v1])),
            (QuadColumn::S, Keep::set([s7, s9])),
        ];
        for second in then {
            let what = format!("{residency}: {name} counted, then kept to {second:?}");
            let kept = view.keep(wide.0, &wide.1).await.unwrap();
            assert_eq!(kept.size().await.unwrap(), first.len(), "{what}: first");
            let keeps = [wide.clone(), second.clone()];
            let mut want = brute(store, pattern, &keeps).await;
            want.sort_unstable();
            let again = kept.keep(second.0, &second.1).await.unwrap();
            let rec = Recorder::start();
            assert_eq!(again.size().await.unwrap(), want.len(), "{what}: count");
            if matches!(second.1, Keep::Range(..)) {
                let cut = rec.count(&Event::PendingKeepsCounted(want.len()));
                assert_eq!(cut, 1, "{what}: counted by its own cut");
            }
            let window = again.window(5, 20).await.unwrap();
            let end = want.len().min(25);
            assert_eq!(row_list(&window).await, want[5..end], "{what}: window");
            assert_eq!(row_list(&again).await, want, "{what}: rows");
        }
    }
}

/// By reference, a cut run left with a keep to test, `big`'s rows in `g1`
/// checked by graph, or a set of two objects tested at the slice: its
/// count is that of the view a read of its keeps leaves, as before, and
/// brute force's, in every residency. On file `g1`'s 4,000 rows of `big`
/// are few enough to read point by point, so their range is kept when
/// called, no keep left waiting.
#[tokio::test]
async fn a_by_reference_views_cut_run_left_to_test_resolves_to_count() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let v1 = code_of(store, "\"v1\"").await;
        let v3 = code_of(store, "\"v3\"").await;
        let range = (QuadColumn::S, subjects(store, 100, 400).await);
        let objects = (QuadColumn::O, Keep::set([v1, v3]));
        for (name, keeps) in [
            ("?p?g", vec![range.clone()]),
            ("?p??", vec![range.clone(), objects]),
        ] {
            let what = format!("{residency}: {name} kept to {keeps:?}");
            let view = pattern_view(store, name).await;
            let pattern = named_pattern(store, name).await;
            let want = brute(store, pattern, &keeps).await;
            let rec = Recorder::start();
            let kept = keep_each(&view, &keeps).await;
            let waits = name == "?p??" || *residency != "on file";
            let waited = rec.count(&Event::KeepPending) > 0;
            assert_eq!(waited, waits, "{what}: waits");
            let rec = Recorder::start();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            let counted = rec.count_where(|e| matches!(e, Event::PendingKeepsCounted(_)));
            assert_eq!(counted, 0, "{what}: not counted by the run");
            let read = read_through_the_run(&rec);
            assert_eq!(read, waits, "{what}: read through the run");
        }
    }
}

/// By reference, `big`'s rows in `g1` kept to 300 subjects: the run checks
/// the graph at its rows, so no cut of it counts. In memory the range
/// waits, and a count, capped or not, locates the run once, for the read
/// of the keeps, not first for a cut it cannot take; on file the run's
/// 4,000 rows are few enough to read point by point, so the range is kept
/// when called and a count locates nothing. The counts are brute force's.
#[tokio::test]
async fn a_by_reference_views_checked_run_is_located_once_for_its_count() {
    if !locate_enabled() {
        return;
    }
    let located =
        |rec: &Recorder| rec.count_where(|e| matches!(e, Event::ReferenceSearched { .. }));
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let what = format!("{residency}: ?p?g");
        let waits = usize::from(*residency != "on file");
        let range = (QuadColumn::S, subjects(store, 100, 400).await);
        let view = pattern_view(store, "?p?g").await;
        let pattern = named_pattern(store, "?p?g").await;
        let want = brute(store, pattern, std::slice::from_ref(&range)).await;
        let rec = Recorder::start();
        let kept = view.keep(range.0, &range.1).await.unwrap();
        assert_eq!(rec.count(&Event::KeepPending), waits, "{what}: waits");
        let rec = Recorder::start();
        assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
        assert_eq!(located(&rec), waits, "{what}: the run located once");
        assert_eq!(read_through_the_run(&rec), waits == 1, "{what}: read");
        let kept = view.keep(range.0, &range.1).await.unwrap();
        let rec = Recorder::start();
        for _ in 0..2 {
            let capped = kept.size_capped(10).await.unwrap();
            assert_eq!(capped, want.len().min(10), "{what}: capped");
        }
        assert_eq!(located(&rec), 2 * waits, "{what}: once a capped count");
    }
}

/// By reference, `big`'s view kept to 50 subjects and read: a count after
/// the read, capped or not, is that of the rows the read left, cached for
/// the view and its clones, the run neither read nor counted again, in
/// every residency.
#[tokio::test]
async fn a_read_by_reference_views_count_is_its_run() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let what = format!("{residency}: {name}");
        let range = subjects(store, 100, 150).await;
        let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        let view = pattern_view(store, name).await;
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        assert_eq!(row_list(&kept).await, want, "{what}: rows");
        let rec = Recorder::start();
        assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
        assert_eq!(kept.size_capped(10).await.unwrap(), 10, "{what}: capped");
        assert!(!read_through_the_run(&rec), "{what}: the run read once");
        let counted = rec.count_where(|e| matches!(e, Event::PendingKeepsCounted(_)));
        assert_eq!(counted, 0, "{what}: not counted again");
    }
}

/// By reference, `big`'s view read whole, its 8,000 ids sorted into base
/// order, and a clone of it made before the read, which shares them: a
/// range of 50 subjects kept on either runs when called, by a binary
/// search of the ids read (in memory) or the range's rows of the base
/// intersected with them (on file), nothing left to wait and no id read
/// again; its count, rows and a window are brute force's, in every
/// residency.
#[tokio::test]
async fn a_read_by_reference_views_subject_range_is_searched_in_its_ids() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let range = subjects(store, 100, 150).await;
        let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        let view = pattern_view(store, name).await;
        let clone = view.clone();
        assert_eq!(row_list(&view).await.len(), 8_000, "{residency}: read");
        assert_eq!(
            view.debug_row_ids_materialized(),
            Some(true),
            "{residency}: the view's ids read"
        );
        for (which, unkept) in [("the view", &view), ("its clone", &clone)] {
            let what = format!("{residency}: {name}, {which}");
            let rec = Recorder::start();
            let kept = unkept.keep(QuadColumn::S, &range).await.unwrap();
            assert_eq!(rec.count(&Event::KeepPending), 0, "{what}: kept now");
            if *residency != "on file" {
                assert_eq!(rec.count(&Event::SortedRunKeep), 1, "{what}: searched");
            }
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert_eq!(row_list(&kept).await, want, "{what}: rows, in base order");
            let window = kept.window(5, 20).await.unwrap();
            assert_eq!(row_list(&window).await, want[5..25], "{what}: window");
            assert!(!read_through_the_run(&rec), "{what}: no run read");
            assert_eq!(ids_read(&rec), 0, "{what}: no id read again");
        }
    }
}

/// By reference, a range of 300 subjects beside a set of two objects on
/// `big`'s view, called in either order: a read of every row cuts the run
/// to the range's 1,200 rows and tests the set at those rows alone, where a
/// pass would read every id of the run first. The rows, in base order, are
/// brute force's, in every residency (on file, the run's 8,000 rows are too
/// many to read point by point).
#[tokio::test]
async fn a_by_reference_views_cut_run_tests_its_other_keeps_at_the_slice() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let v1 = code_of(store, "\"v1\"").await;
        let v3 = code_of(store, "\"v3\"").await;
        let range = (QuadColumn::S, subjects(store, 100, 400).await);
        let objects = (QuadColumn::O, Keep::set([v1, v3]));
        for keeps in [
            vec![range.clone(), objects.clone()],
            vec![objects, range.clone()],
        ] {
            let name = "?p??";
            let what = format!("{residency}: {name} kept to {keeps:?}");
            let view = pattern_view(store, name).await;
            assert!(selection_pending(&view), "{what}: the run's ids unread");
            let pattern = named_pattern(store, name).await;
            let mut want = brute(store, pattern, &keeps).await;
            want.sort_unstable();
            let rec = Recorder::start();
            let mut kept = view.clone();
            for (column, keep) in &keeps {
                // Each keep waits when called: a subject range kept after the
                // objects plans the two together, both waiting again.
                let waited = rec.count(&Event::KeepPending);
                kept = kept.keep(*column, keep).await.unwrap();
                let waiting = rec.count(&Event::KeepPending);
                assert!(waiting > waited, "{what}: {column:?} waits");
            }
            assert_eq!(ids_read(&rec), 0, "{what}: no keep read an id");
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert_eq!(row_list(&kept).await, want, "{what}: rows, in base order");
            assert!(read_through_the_run(&rec), "{what}: read through the run");
            assert_eq!(ids_read(&rec), 0, "{what}: no id read");
        }
    }
}

/// By reference, a range of 300 subjects beside a set of `g1` on `big`'s
/// view, called in either order: a read of every row cuts the run to the
/// range's 1,200 positions and tests the graph there alone, reading its
/// column at no more of the run's rows, none of the run's ids read. The
/// rows, in base order, are brute force's, in every residency.
#[tokio::test]
async fn a_by_reference_views_cut_run_tests_a_graph_set_at_the_slice() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let range = (QuadColumn::S, subjects(store, 100, 400).await);
        let graphs = (QuadColumn::G, Keep::set([g1]));
        for keeps in [
            vec![range.clone(), graphs.clone()],
            vec![graphs, range.clone()],
        ] {
            let what = format!("{residency}: ?p?? kept to {keeps:?}");
            let view = pattern_view(store, "?p??").await;
            let pattern = named_pattern(store, "?p??").await;
            let mut want = brute(store, pattern, &keeps).await;
            want.sort_unstable();
            let rec = Recorder::start();
            let kept = keep_each(&view, &keeps).await;
            assert_eq!(row_list(&kept).await, want, "{what}: rows, in base order");
            assert!(read_through_the_run(&rec), "{what}: read through the run");
            let tested_at: Vec<u64> = rec
                .events()
                .into_iter()
                .filter_map(|e| match e {
                    Event::LocatedKeepTested(positions) => Some(positions),
                    _ => None,
                })
                .collect();
            assert_eq!(tested_at, [1_200], "{what}: the graph tested at the slice");
            let read = rec.rows(|e| match e {
                Event::LocatedKeepRead(rows) => Some(*rows as usize),
                _ => None,
            });
            assert!(read <= 1_200, "{what}: the graph read at {read} rows");
            assert_eq!(ids_read(&rec), 0, "{what}: no id read");
        }
    }
}

/// By reference, in every residency, each view of [`patterns`] kept to each
/// of [`range_cases`], and to two ranges beside a set or range on another
/// column, or a set or second range of subjects, called in either order,
/// keeps brute force's rows, its count theirs and its windows its own rows
/// from the offset, whichever way it reads them.
#[tokio::test]
async fn by_reference_view_subject_ranges_answer_as_brute_force() {
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let first = code_of(store, "<http://example.org/s0000>").await;
        let gap = code_of(store, "<http://example.org/s1000x>").await;
        let last = code_of(store, "<http://example.org/s1999>").await;
        let v0 = code_of(store, "\"v0\"").await;
        let v1 = code_of(store, "\"v1\"").await;
        let w0 = code_of(store, "\"w0\"").await;
        let rare = code_of(store, "<http://example.org/rare>").await;
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let mut five = Vec::new();
        for i in [3, 120, 700, 1_400, 1_800] {
            five.push(code_of(store, &format!("<http://example.org/s{i:04}>")).await);
        }
        let mut cases: Vec<Vec<(QuadColumn, Keep)>> = range_cases(first, gap, last)
            .into_iter()
            .map(|(lo, hi)| vec![(QuadColumn::S, Keep::range(lo..hi))])
            .collect();
        let beside = [
            (QuadColumn::O, Keep::set([v1])),
            (QuadColumn::O, Keep::range(v0..w0)),
            (QuadColumn::P, Keep::set([rare])),
            (QuadColumn::G, Keep::set([g1])),
            (QuadColumn::S, Keep::set(five)),
            (QuadColumn::S, subjects(store, 200, 1_700).await),
        ];
        for range in [
            subjects(store, 0, 1_500).await,
            subjects(store, 100, 150).await,
        ] {
            for other in &beside {
                let range = (QuadColumn::S, range.clone());
                cases.push(vec![range.clone(), other.clone()]);
                cases.push(vec![other.clone(), range]);
            }
        }
        for (name, pattern) in patterns(store).await {
            let view = pattern_view(store, name).await;
            let all = probe_rows(store, &Probe::from(pattern)).await;
            for keeps in &cases {
                let what = format!("{residency}: {name} kept to {keeps:?}");
                let mut want = admitted(&all, keeps);
                want.sort_unstable();
                let kept = keep_each(&view, keeps).await;
                assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
                let rows = row_list(&kept).await;
                let mut sorted = rows.clone();
                sorted.sort_unstable();
                assert_eq!(sorted, want, "{what}: rows");
                for (offset, limit) in [(0, 7), (13, 40), (rows.len().saturating_sub(3), 9)] {
                    let fresh = keep_each(&view, keeps).await;
                    let window = fresh.window(offset, limit).await.unwrap();
                    let (from, to) = (offset.min(rows.len()), (offset + limit).min(rows.len()));
                    assert_eq!(
                        row_list(&window).await,
                        rows[from..to],
                        "{what}: window {offset}, {limit}"
                    );
                }
            }
        }
    }
}

/// The planner's picks of `question` `rec` saw.
fn picks(rec: &Recorder, question: &str) -> Vec<Pick> {
    rec.planned()
        .into_iter()
        .filter(|&(asked, _)| asked == question)
        .map(|(_, pick)| pick)
        .collect()
}

/// Each pick of `question` `rec` saw, in order, as many times as it was
/// asked ([`picks`] names each pick once).
fn asked(rec: &Recorder, question: &str) -> Vec<Pick> {
    rec.picked(|e| match e {
        Event::Planned {
            question: asked,
            pick,
        } if asked.kind() == question => Some(*pick),
        _ => None,
    })
}

/// The served moves `rec` saw read rows: each `ServedRangeMoved`.
fn moves_read(rec: &Recorder) -> Vec<usize> {
    rec.events()
        .into_iter()
        .filter_map(|e| match e {
            Event::ServedRangeMoved(rows) => Some(rows),
            _ => None,
        })
        .collect()
}

/// The served passes `rec` saw: each `ServedKeepPass` or
/// `ServedKeepReached`.
fn served_passes(rec: &Recorder) -> usize {
    rec.count_where(|e| {
        matches!(
            e,
            Event::ServedKeepPass(_) | Event::ServedKeepReached { .. }
        )
    })
}

/// By copy, `big`'s served views (`?p??`, and `?p?g`, whose graph is pinned
/// past the object) kept to 50 subjects: the keep asks whether the run
/// moves to the quad table's 305 rows of the range (`RunToBase`), where
/// checking the bound slots costs less than testing the range at the run's
/// 8,000 rows, or `g1`'s 4,000, and it does: the range waits as a lookup,
/// each read takes the quad table's rows, and no row of the view is
/// passed or tested. The rows, in base order, their count and a window of
/// them are brute force's, in every residency.
#[tokio::test]
async fn a_served_views_subject_range_moves_to_the_base() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let view = pattern_view(store, name).await;
            assert!(served_component(&view).is_some(), "{what}: served");
            let range = subjects(store, 100, 150).await;
            let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            want.sort_unstable();
            let rec = Recorder::start();
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            assert_eq!(
                rec.count(&Event::LookupWaiting),
                1,
                "{what}: the move waits"
            );
            assert_eq!(picks(&rec, "RunToBase"), [Pick::Lookup], "{what}: moved");
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert_eq!(row_list(&kept).await, want, "{what}: rows, in base order");
            let window = kept.window(5, 20).await.unwrap();
            assert_eq!(row_list(&window).await, want[5..25], "{what}: window");
            assert!(!moves_read(&rec).is_empty(), "{what}: the moved rows read");
            assert_eq!(served_passes(&rec), 0, "{what}: no pass");
            assert_eq!(tested(&rec), 0, "{what}: nothing tested");
        }
    }
}

/// By copy, `big`'s served views kept to 50 subjects, whose run moves to
/// the quad table's rows of the range: each read that runs the waiting
/// lookup asks the move again (`RunToBase`) and moves. Each window of the
/// kept view asks once, as each runs it only to its last row; the count
/// asks once, counting the moved run, which it keeps no row of; the reads
/// of every row ask once, as they share the view's run, which a later
/// window cuts, asking nothing.
#[tokio::test]
async fn a_moved_views_reads_each_ask_the_move_again() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let view = pattern_view(store, name).await;
            let range = subjects(store, 100, 150).await;
            let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            want.sort_unstable();
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            let rec = Recorder::start();
            for offset in [0, 5, 40] {
                let window = kept.window(offset, 10).await.unwrap();
                let rows = &want[offset..(offset + 10).min(want.len())];
                assert_eq!(row_list(&window).await, rows, "{what}: window at {offset}");
            }
            assert_eq!(
                asked(&rec, "RunToBase"),
                [Pick::Lookup; 3],
                "{what}: each window asks"
            );
            assert_eq!(served_passes(&rec), 0, "{what}: no pass");
            let rec = Recorder::start();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert_eq!(
                asked(&rec, "RunToBase"),
                [Pick::Lookup],
                "{what}: the count asks once"
            );
            let rec = Recorder::start();
            assert_eq!(row_list(&kept).await, want, "{what}: rows, in base order");
            assert_eq!(row_list(&kept).await, want, "{what}: the rows again");
            assert_eq!(
                asked(&rec, "RunToBase"),
                [Pick::Lookup],
                "{what}: the reads of every row ask once"
            );
            let rec = Recorder::start();
            let window = kept.window(5, 10).await.unwrap();
            assert_eq!(
                row_list(&window).await,
                want[5..15],
                "{what}: window of the run"
            );
            assert_eq!(
                asked(&rec, "RunToBase"),
                [],
                "{what}: the run's window asks nothing"
            );
        }
    }
}

/// By copy, `big`'s served view kept to 200 subjects, whose 1,220 rows of
/// the quad table its run moves to: a window of 10 rows, and a count capped
/// at 10, each read the moved run only to its tenth row, and `exists` only
/// to its first, none counting every row; the window's rows are brute
/// force's first, in base order, in every residency.
#[tokio::test]
async fn a_served_views_moved_range_window_walks_to_its_last_row() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let what = format!("{residency}: {name}");
        let range = subjects(store, 0, 200).await;
        let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        let view = pattern_view(store, name).await;
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        let rec = Recorder::start();
        let window = kept.window(0, 10).await.unwrap();
        assert_eq!(row_list(&window).await, want[..10], "{what}: window");
        assert_eq!(
            kept.clone().size_capped(10).await.unwrap(),
            10,
            "{what}: capped count"
        );
        assert_eq!(
            moves_read(&rec),
            [10, 10],
            "{what}: each read to its tenth row"
        );
        assert!(
            kept.clone().exists().await.unwrap(),
            "{what}: the range holds a row"
        );
        assert_eq!(
            moves_read(&rec)[2..],
            [1],
            "{what}: exists to its first row"
        );
        assert!(
            moves_counted(&rec).is_empty(),
            "{what}: no count of every row"
        );
        assert_eq!(served_passes(&rec), 0, "{what}: no pass");
    }
}

/// The served moves `rec` saw counted: each `ServedRangeCounted`.
fn moves_counted(rec: &Recorder) -> Vec<usize> {
    rec.events()
        .into_iter()
        .filter_map(|e| match e {
            Event::ServedRangeCounted(rows) => Some(rows),
            _ => None,
        })
        .collect()
}

/// By copy, `big`'s served views kept to 50 subjects, whose run moves to
/// the quad table's 305 rows of the range: the view's count counts the
/// moved run as a probe's count counts it, asking the move once, and reads
/// none of its rows, no row of the view passed or tested. It is brute
/// force's, in every residency.
#[tokio::test]
async fn a_moved_views_count_counts_its_run_unread() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let view = pattern_view(store, name).await;
            let range = subjects(store, 100, 150).await;
            let want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            let rec = Recorder::start();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert_eq!(
                moves_counted(&rec),
                [want.len()],
                "{what}: the moved run counted"
            );
            assert!(moves_read(&rec).is_empty(), "{what}: no moved row read");
            assert_eq!(
                asked(&rec, "RunToBase"),
                [Pick::Lookup],
                "{what}: the move asked once"
            );
            assert_eq!(served_passes(&rec), 0, "{what}: no pass");
            assert_eq!(tested(&rec), 0, "{what}: nothing tested");
        }
    }
}

/// By copy, `big`'s served views kept to 50 subjects, counted: the count is
/// kept with the waiting range, so the view's later counts and its clone's,
/// capped or of every row, are it, the move not asked again and no row
/// read, in every residency.
#[tokio::test]
async fn a_moved_views_count_is_kept_for_its_clones() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let view = pattern_view(store, name).await;
            let range = subjects(store, 100, 150).await;
            let want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            let rec = Recorder::start();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert_eq!(moves_counted(&rec), [want.len()], "{what}: counted");
            let rec = Recorder::start();
            let clone = kept.clone();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: again");
            assert_eq!(clone.size().await.unwrap(), want.len(), "{what}: clone");
            assert_eq!(clone.size_capped(10).await.unwrap(), 10, "{what}: capped");
            assert_eq!(
                kept.size_capped(usize::MAX).await.unwrap(),
                want.len(),
                "{what}: capped at every row"
            );
            assert!(moves_counted(&rec).is_empty(), "{what}: counted once");
            assert!(moves_read(&rec).is_empty(), "{what}: no moved row read");
            assert_eq!(asked(&rec, "RunToBase"), [], "{what}: no move asked");
        }
    }
}

/// By copy, `big`'s served views kept to 50 subjects: a count capped at
/// every row counts the moved run as the view's count does, no row read,
/// in every residency.
#[tokio::test]
async fn a_moved_views_count_of_every_row_counts_its_run() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let view = pattern_view(store, name).await;
            let range = subjects(store, 100, 150).await;
            let want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            let rec = Recorder::start();
            assert_eq!(
                kept.size_capped(usize::MAX).await.unwrap(),
                want.len(),
                "{what}: capped at every row"
            );
            assert_eq!(
                moves_counted(&rec),
                [want.len()],
                "{what}: the moved run counted"
            );
            assert!(moves_read(&rec).is_empty(), "{what}: no moved row read");
        }
    }
}

/// By copy, `big`'s served views kept to 50 subjects, counted first: a read
/// of every row and a window still read the moved rows, brute force's, in
/// base order, in every residency.
#[tokio::test]
async fn a_moved_views_reads_after_its_count_read_the_moved_rows() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let view = pattern_view(store, name).await;
            let range = subjects(store, 100, 150).await;
            let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            want.sort_unstable();
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            let rec = Recorder::start();
            assert_eq!(row_list(&kept).await, want, "{what}: rows, in base order");
            let window = kept.window(5, 20).await.unwrap();
            assert_eq!(row_list(&window).await, want[5..25], "{what}: window");
            assert!(!moves_read(&rec).is_empty(), "{what}: the moved rows read");
            assert_eq!(served_passes(&rec), 0, "{what}: no pass");
        }
    }
}

/// By copy, `big`'s served views kept to 50 subjects and counted: a first
/// page reads the moved run only to its last row, and the pages after it,
/// past the first row, read the run whole once, as the count read it before
/// it counted the run, each later page a cut of it, the move asked once;
/// every page is brute force's, in base order, in every residency.
#[tokio::test]
async fn a_moved_views_pages_after_its_count_read_its_run_once() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let view = pattern_view(store, name).await;
            let range = subjects(store, 100, 150).await;
            let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            want.sort_unstable();
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            let rec = Recorder::start();
            let first = kept.window(0, 10).await.unwrap();
            assert_eq!(row_list(&first).await, want[..10], "{what}: first page");
            assert_eq!(moves_read(&rec), [10], "{what}: to its last row");
            let rec = Recorder::start();
            for page in 1..4 {
                let rows = kept.window(page * 10, 10).await.unwrap();
                let at = page * 10..page * 10 + 10;
                assert_eq!(row_list(&rows).await, want[at], "{what}: page {page}");
            }
            assert_eq!(moves_read(&rec), [want.len()], "{what}: read whole once");
            assert_eq!(
                asked(&rec, "RunToBase"),
                [Pick::Lookup],
                "{what}: the move asked once"
            );
        }
    }
}

/// By copy, `big`'s served views kept to 50 subjects and read whole: the
/// read ran the range, so a count is the read's run's, nothing moved or
/// counted again, in every residency.
#[tokio::test]
async fn a_moved_views_count_after_its_read_is_the_reads() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let view = pattern_view(store, name).await;
            let range = subjects(store, 100, 150).await;
            let want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            assert_eq!(row_list(&kept).await.len(), want.len(), "{what}: read");
            let rec = Recorder::start();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert!(moves_counted(&rec).is_empty(), "{what}: nothing counted");
            assert!(moves_read(&rec).is_empty(), "{what}: nothing moved");
            assert_eq!(asked(&rec, "RunToBase"), [], "{what}: no move asked");
        }
    }
}

/// By copy, `big`'s served views kept to 50 subjects and counted, then kept
/// to 10 of them: the later view counts its own rows, brute force's for
/// both ranges, not the first view's count, in every residency.
#[tokio::test]
async fn a_moved_views_later_keep_counts_its_own_rows() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let view = pattern_view(store, name).await;
            let keeps = [
                (QuadColumn::S, subjects(store, 100, 150).await),
                (QuadColumn::S, subjects(store, 120, 130).await),
            ];
            let wide = brute(store, pattern, &keeps[..1]).await;
            let narrow = brute(store, pattern, &keeps).await;
            assert!(narrow.len() < wide.len(), "{what}: a narrower range");
            let kept = view.keep(QuadColumn::S, &keeps[0].1).await.unwrap();
            assert_eq!(kept.size().await.unwrap(), wide.len(), "{what}: count");
            let again = kept.keep(QuadColumn::S, &keeps[1].1).await.unwrap();
            assert_eq!(
                again.size().await.unwrap(),
                narrow.len(),
                "{what}: kept again"
            );
            assert_eq!(kept.size().await.unwrap(), wide.len(), "{what}: the first");
        }
    }
}

/// By copy, `big`'s served views kept to 50 subjects, whose run moves when
/// kept, counted once the moved run may no longer be admitted (no zone
/// maps, a gap of one row): the count declines to the read's, which passes
/// over the view's rows, brute force's, nothing counted on the run, in
/// every residency.
#[tokio::test]
async fn a_moved_views_count_falls_back_to_its_read() {
    use crate::store::test_hooks::{ForcedGapRows, ForcedZones};

    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let view = pattern_view(store, name).await;
            let range = subjects(store, 100, 150).await;
            let want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            let _zones = ForcedZones::set(false);
            let _gap = ForcedGapRows::set(1);
            let rec = Recorder::start();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert!(moves_counted(&rec).is_empty(), "{what}: nothing counted");
            assert_eq!(served_passes(&rec), 1, "{what}: the read's pass");
        }
    }
}

/// By copy, `big`'s served view kept to 250 subjects, whose 1,525 rows of
/// the quad table cost more to check than testing the range at the run's
/// 8,000 rows: the keep asks the move once and it declines, so the served
/// pass waits, as before the move was asked; a window of 10 rows stops the
/// pass at its tenth kept row (once the piece holding it is tested), in the
/// index's order, the move not asked again, and every row the view keeps
/// is brute force's, in every residency.
#[tokio::test]
async fn a_wide_subject_range_stays_on_the_served_pass() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let what = format!("{residency}: {name}");
        let range = subjects(store, 0, 250).await;
        let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        let view = pattern_view(store, name).await;
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        assert_eq!(picks(&rec, "RunToBase"), [Pick::Pass], "{what}: not moved");
        assert_eq!(rec.count(&Event::LookupWaiting), 0, "{what}: no lookup");
        assert_eq!(rec.count(&Event::KeepPending), 1, "{what}: the pass waits");
        let rec = Recorder::start();
        let window = kept.window(0, 10).await.unwrap();
        let first = row_list(&window).await;
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::ServedKeepReached { kept: 10, .. })),
            1,
            "{what}: the pass stopped at its tenth kept row"
        );
        assert!(
            picks(&rec, "RunToBase").is_empty(),
            "{what}: not asked again"
        );
        assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
        let rows = row_list(&kept).await;
        assert_eq!(first, rows[..10], "{what}: the window's rows come first");
        let mut sorted = rows;
        sorted.sort_unstable();
        assert_eq!(sorted, want, "{what}: rows");
    }
}

/// By copy, a served run too short to move to any of the quad table's rows,
/// `p0`'s 160 rows of `index:posg` in [`keep_quads`]: a subject range of it
/// asks no move, and the served pass waits, as before; its rows are brute
/// force's, in every residency.
#[tokio::test]
async fn a_short_served_runs_subject_range_asks_no_move() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = residencies(
        &keep_quads(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    for (residency, store) in &stores {
        let p0 = code_of(store, "<http://example.org/p0>").await;
        let from = code_of(store, "<http://example.org/s05>").await;
        let to = code_of(store, "<http://example.org/s06>").await;
        let pattern = CodePattern::new(None, Some(p0), None, None);
        let range = Keep::range(from..to);
        let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        let view = matched_view(store, None, Some(&iri("p0")), None, None).await;
        assert!(served_component(&view).is_some(), "{residency}: served");
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        let mut rows = row_list(&kept).await;
        rows.sort_unstable();
        assert_eq!(rows, want, "{residency}: rows");
        assert!(picks(&rec, "RunToBase").is_empty(), "{residency}: no move");
        assert_eq!(
            rec.count(&Event::KeepPending),
            1,
            "{residency}: the pass waits"
        );
    }
}

/// By copy, a served view narrowed by a window of 7,000 rows kept to 50
/// subjects: the rows it covers are a part of the run the quad table does
/// not know, so no move is asked and the served pass tests them, as before.
/// One with a keep of the graph `g1` waiting plans the range with it, as
/// `keep_many` plans the two: the move asked as `keep_many` asks it, and
/// the same rows in the same order, brute force's. In every residency.
#[tokio::test]
async fn a_narrowed_served_views_subject_range_is_passed() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let range = (QuadColumn::S, subjects(store, 100, 150).await);
        let g1 = (
            QuadColumn::G,
            Keep::set([code_of(store, "<http://example.org/g1>").await]),
        );
        let view = pattern_view(store, name).await;
        let what = format!("{residency}: {name}, a window of 7,000 rows");
        let narrowed = view.window(0, 7_000).await.unwrap();
        let mut want = admitted(&row_list(&narrowed).await, std::slice::from_ref(&range));
        want.sort_unstable();
        let rec = Recorder::start();
        let kept = narrowed.keep(range.0, &range.1).await.unwrap();
        let mut rows = row_list(&kept).await;
        rows.sort_unstable();
        assert_eq!(rows, want, "{what}: rows");
        assert!(picks(&rec, "RunToBase").is_empty(), "{what}: no move");
        assert_eq!(rec.count(&Event::LookupWaiting), 0, "{what}: no lookup");
        assert!(moves_read(&rec).is_empty(), "{what}: no moved rows");
        drop(rec);
        let what = format!("{residency}: {name}, g1 waiting");
        let keeps = [g1.clone(), range.clone()];
        let rec = Recorder::start();
        let planned = view.keep_many(&keeps).await.unwrap();
        let moved = picks(&rec, "RunToBase");
        drop(rec);
        let rec = Recorder::start();
        let kept = view.keep(g1.0, &g1.1).await.unwrap();
        let kept = kept.keep(range.0, &range.1).await.unwrap();
        assert_eq!(picks(&rec, "RunToBase"), moved, "{what}: keep_many's move");
        drop(rec);
        let rows = row_list(&kept).await;
        assert_eq!(rows, row_list(&planned).await, "{what}: keep_many's rows");
        let mut rows = rows;
        rows.sort_unstable();
        let mut want = brute(store, pattern, &keeps).await;
        want.sort_unstable();
        assert_eq!(rows, want, "{what}: brute force's rows");
    }
}

/// By copy, in every residency, each served view of [`patterns`] kept to
/// each of [`range_cases`], and to two ranges beside a set or range on
/// another column, or a set or second range of subjects, called in either
/// order, keeps brute force's rows, its count theirs and its windows its
/// own rows from the offset, whichever way it reads them.
#[tokio::test]
async fn served_view_subject_ranges_answer_as_brute_force() {
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let first = code_of(store, "<http://example.org/s0000>").await;
        let gap = code_of(store, "<http://example.org/s1000x>").await;
        let last = code_of(store, "<http://example.org/s1999>").await;
        let v0 = code_of(store, "\"v0\"").await;
        let v1 = code_of(store, "\"v1\"").await;
        let w0 = code_of(store, "\"w0\"").await;
        let rare = code_of(store, "<http://example.org/rare>").await;
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let mut five = Vec::new();
        for i in [3, 120, 700, 1_400, 1_800] {
            five.push(code_of(store, &format!("<http://example.org/s{i:04}>")).await);
        }
        let mut cases: Vec<Vec<(QuadColumn, Keep)>> = range_cases(first, gap, last)
            .into_iter()
            .map(|(lo, hi)| vec![(QuadColumn::S, Keep::range(lo..hi))])
            .collect();
        let beside = [
            (QuadColumn::O, Keep::set([v1])),
            (QuadColumn::O, Keep::range(v0..w0)),
            (QuadColumn::P, Keep::set([rare])),
            (QuadColumn::G, Keep::set([g1])),
            (QuadColumn::S, Keep::set(five)),
            (QuadColumn::S, subjects(store, 200, 1_700).await),
        ];
        for range in [
            subjects(store, 0, 1_500).await,
            subjects(store, 100, 150).await,
        ] {
            for other in &beside {
                let range = (QuadColumn::S, range.clone());
                cases.push(vec![range.clone(), other.clone()]);
                cases.push(vec![other.clone(), range]);
            }
        }
        for (name, pattern) in patterns(store).await {
            let view = pattern_view(store, name).await;
            let all = probe_rows(store, &Probe::from(pattern)).await;
            for keeps in &cases {
                let what = format!("{residency}: {name} kept to {keeps:?}");
                let mut want = admitted(&all, keeps);
                want.sort_unstable();
                let kept = keep_each(&view, keeps).await;
                assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
                let rows = row_list(&kept).await;
                let mut sorted = rows.clone();
                sorted.sort_unstable();
                assert_eq!(sorted, want, "{what}: rows");
                for (offset, limit) in [(0, 7), (13, 40), (rows.len().saturating_sub(3), 9)] {
                    let fresh = keep_each(&view, keeps).await;
                    let window = fresh.window(offset, limit).await.unwrap();
                    let (from, to) = (offset.min(rows.len()), (offset + limit).min(rows.len()));
                    assert_eq!(
                        row_list(&window).await,
                        rows[from..to],
                        "{what}: window {offset}, {limit}"
                    );
                }
            }
        }
    }
}

/// By copy, over a quad table not in subject order, a served view's subject
/// range asks no move and is passed, as before; its rows are brute force's,
/// on file and read into memory.
#[tokio::test]
async fn a_served_subject_range_over_an_unsorted_quad_table_is_passed() {
    if !locate_enabled() {
        return;
    }
    let index = IndexType::SecondaryByCopy;
    let (_dir, path) = write_unsorted_store(&range_quads(), 7, Some(index)).await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let what = format!("{residency}: {name}");
        let range = subjects(store, 100, 150).await;
        let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        let view = pattern_view(store, name).await;
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        let mut rows = row_list(&kept).await;
        rows.sort_unstable();
        assert_eq!(rows, want, "{what}: rows");
        assert!(picks(&rec, "RunToBase").is_empty(), "{what}: no move");
        assert!(moves_read(&rec).is_empty(), "{what}: no moved rows");
    }
}

/// By reference, over a quad table not in subject order, a view's subject
/// range does not cut the run, which a search of the base's subjects cannot
/// narrow: nothing is searched, the run's ids are passed, and the rows, the
/// count and a window's rows are brute force's, on file and read into
/// memory.
#[tokio::test]
async fn a_by_reference_views_subject_range_over_an_unsorted_quad_table_is_passed() {
    if !locate_enabled() {
        return;
    }
    let index = IndexType::SecondaryByReference;
    let (_dir, path) = write_unsorted_store(&range_quads(), 7, Some(index)).await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    for (residency, store) in &stores {
        for name in ["?p??", "?p?g"] {
            let what = format!("{residency}: {name}");
            let pattern = named_pattern(store, name).await;
            let range = subjects(store, 100, 150).await;
            let mut want = brute(store, pattern, &[(QuadColumn::S, range.clone())]).await;
            want.sort_unstable();
            let view = pattern_view(store, name).await;
            let rec = Recorder::start();
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            let all = row_list(&kept).await;
            let mut rows = all.clone();
            rows.sort_unstable();
            assert_eq!(rows, want, "{what}: rows");
            let window = kept.window(5, 20).await.unwrap();
            assert_eq!(row_list(&window).await, all[5..25], "{what}: window");
            assert_eq!(
                rec.count(&Event::LocatedKeepSearched),
                0,
                "{what}: nothing searched"
            );
            assert!(!read_through_the_run(&rec), "{what}: no cut run read");
            assert!(ids_read(&rec) > 0, "{what}: the run's ids passed");
        }
    }
}

/// The subject-range benches' store, as `subject_range_file` in
/// `benches/benchmark.rs` writes it: 20,000 subjects, each typed one of
/// four classes in turn and named, 40,000 quads.
#[path = "../../../benches/support/subject_range.rs"]
#[allow(dead_code)]
mod range_bench_store;

/// The dataset every bench of `benches/benchmark.rs` reads.
#[path = "../../../benches/support/dataset.rs"]
#[allow(dead_code)]
mod bench_dataset;

/// The pass-to-the-end benches (`served_view_kept_pass_to_the_end` and
/// `served_window_kept_pass_to_the_end` in `benches/benchmark.rs`) time
/// the path their docs give, which they cannot see. On the benches' by-copy
/// Dictionary store of 32,768 rows, written as `cached_file` writes it, the
/// predicate-bound view kept to five of its subjects (picked as
/// `five_subjects` picks them) asks whether its run moves to the base's
/// rows of them (`RunToBase`) and stays, so a window of 10 rows passes over
/// every row of the run; narrowed first to all its rows but the last, the
/// view asks no move and the pass tests every row it covers. In both of the
/// benches' residencies.
#[tokio::test]
async fn the_pass_to_the_end_benches_pass_every_row() {
    if !locate_enabled() {
        return;
    }
    // `bench_size()`'s default, the size the CodSpeed suite reads.
    let size = 32_768;
    let moduli = bench_dataset::moduli(size, bench_dataset::WANT_GRAPHS);
    let quads = (0..size)
        .map(|i| bench_dataset::dataset_quad(i, moduli))
        .collect();
    let indexes = vec![IndexType::SecondaryByCopy];
    let built = streamed_store(quads, LayoutStrategy::Dictionary, indexes).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bench.vortex");
    std::fs::write(&path, built.to_bytes().await.unwrap()).unwrap();
    let stores = [
        (
            "resident",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
        (
            "file_backed",
            VortexRdfStore::from_file(&path).await.unwrap(),
        ),
    ];
    let (_, p, ..) = bench_dataset::terms_for(bench_dataset::Pattern::P);
    let p = p.expect("a bound predicate");
    for (residency, store) in &stores {
        let view = matched_view(store, None, Some(&p), None, None).await;
        let rows = view.size().await.unwrap();
        let columns = view.code_columns_gathered().await.unwrap();
        let mut subjects: Vec<TermCode> = columns[0].iter().copied().collect();
        subjects.sort_unstable();
        subjects.dedup();
        let at = subjects.len() / 2;
        let keeps = [(QuadColumn::S, Keep::range(subjects[at]..subjects[at + 5]))];
        let rec = Recorder::start();
        let kept = matched_view(store, None, Some(&p), None, None)
            .await
            .keep_many(&keeps)
            .await
            .unwrap();
        let window = kept.window(0, 10).await.unwrap();
        let read = window.code_columns_gathered().await.unwrap()[0].len();
        let what = format!("{residency}: kept whole");
        assert!(0 < read && read < 10, "{what}: fewer rows than the window");
        assert_eq!(asked(&rec, "RunToBase"), [Pick::Pass], "{what}: stays");
        assert!(moves_read(&rec).is_empty(), "{what}: no moved rows");
        let to_the_end = Event::ServedKeepReached {
            tested: rows,
            kept: read,
        };
        assert_eq!(rec.count(&to_the_end), 1, "{what}: every row tested");
        let rec = Recorder::start();
        let narrowed = matched_view(store, None, Some(&p), None, None)
            .await
            .window(0, rows - 1)
            .await
            .unwrap()
            .keep_many(&keeps)
            .await
            .unwrap();
        let window = narrowed.window(0, 10).await.unwrap();
        let read = window.code_columns_gathered().await.unwrap()[0].len();
        let what = format!("{residency}: narrowed");
        assert!(0 < read && read < 10, "{what}: fewer rows than the window");
        assert_eq!(asked(&rec, "RunToBase"), [], "{what}: no move asked");
        let to_the_end = Event::ServedKeepReached {
            tested: rows - 1,
            kept: read,
        };
        assert_eq!(rec.count(&to_the_end), 1, "{what}: every row tested");
    }
}

/// The subject-range benches' reads (`view_keep_subject_range_count` and
/// `view_keep_subject_range_window` in `benches/benchmark.rs`, and their
/// `view_rekeep_subject_range_*` twins, which keep one view again and
/// again) read only the range's rows, the path the benches mean to time,
/// which they cannot see: `(? type ? ?)` kept to 200 of its 20,000 subjects
/// moves its run, by copy, to their 400 rows of the quad table
/// (`RunToBase`) and waits as a lookup each read answers from them, the
/// count counting the moved run, none of its rows gathered into a view,
/// and by reference waits for each read to cut the run to them, none of
/// its ids read and no term looked up again, the count the cut's length; a
/// view
/// read whole keeps the range, by reference, by a binary search of the ids
/// read, nothing waiting. Counted, and read to its tenth row, in every
/// residency.
#[tokio::test]
async fn the_subject_range_view_benches_read_the_range() {
    if !locate_enabled() {
        return;
    }
    let quads: Vec<Quad> = range_bench_store::quads().collect();
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let layout = LayoutStrategy::Dictionary;
        let (_dir, stores) = residencies(&quads, layout, vec![index]).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let lo = code_of(store, "<http://example.org/range/s10000>").await;
            let hi = code_of(store, "<http://example.org/range/s10200>").await;
            let range = Keep::range(lo..hi);
            let kind = iri("range/type");
            let view = matched_view(store, None, Some(&kind), None, None).await;
            let rec = Recorder::start();
            let kept = view.keep(QuadColumn::S, &range).await.unwrap();
            match index {
                IndexType::SecondaryByCopy => {
                    assert_eq!(picks(&rec, "RunToBase"), [Pick::Lookup], "{what}: moved");
                    assert_eq!(rec.count(&Event::LookupWaiting), 1, "{what}: waits");
                }
                _ => assert_eq!(rec.count(&Event::KeepPending), 1, "{what}: waits"),
            }
            drop(rec);
            // Each bench keeps afresh: a read runs a fresh view's keep, not
            // the run an earlier read kept for the view and its clones.
            let rec = Recorder::start();
            assert_eq!(kept.size().await.unwrap(), 200, "{what}: count");
            let fresh = view.keep(QuadColumn::S, &range).await.unwrap();
            let window = fresh.window(0, 10).await.unwrap();
            assert_eq!(row_list(&window).await.len(), 10, "{what}: window");
            match index {
                IndexType::SecondaryByCopy => {
                    assert_eq!(moves_counted(&rec), [200], "{what}: the moved run counted");
                    assert_eq!(
                        moves_read(&rec),
                        [10],
                        "{what}: the window's moved rows read"
                    );
                    assert_eq!(served_passes(&rec), 0, "{what}: no pass");
                }
                _ => {
                    assert_eq!(
                        rec.count(&Event::PendingKeepsCounted(200)),
                        1,
                        "{what}: the count cut the run"
                    );
                    assert_eq!(
                        rec.count(&Event::PendingKeepsLocated(10)),
                        1,
                        "{what}: the window walked to its tenth row"
                    );
                    assert_eq!(ids_read(&rec), 0, "{what}: no id read");
                }
            }
            assert_eq!(tested(&rec), 0, "{what}: nothing tested");
            drop(rec);
            let rec = Recorder::start();
            for _ in 0..2 {
                let again = view.keep(QuadColumn::S, &range).await.unwrap();
                assert_eq!(again.size().await.unwrap(), 200, "{what}: kept again");
                let again = view.keep(QuadColumn::S, &range).await.unwrap();
                let window = again.window(0, 10).await.unwrap();
                assert_eq!(row_list(&window).await.len(), 10, "{what}: its window");
            }
            match index {
                IndexType::SecondaryByCopy => {
                    let counted = moves_counted(&rec);
                    assert_eq!(counted, [200, 200], "{what}: each count counted the move");
                    let moved = moves_read(&rec);
                    assert_eq!(moved, [10, 10], "{what}: each window read the move");
                }
                _ => {
                    let counted = rec.count(&Event::PendingKeepsCounted(200));
                    assert_eq!(counted, 2, "{what}: each count cut the run");
                    let walked = rec.count(&Event::PendingKeepsLocated(10));
                    assert_eq!(walked, 2, "{what}: each window walked the cut");
                    assert_eq!(ids_read(&rec), 0, "{what}: no id read again");
                }
            }
            assert_eq!(
                rec.count(&Event::PatternPrepared),
                0,
                "{what}: no term looked up"
            );
            drop(rec);
            let read = matched_view(store, None, Some(&kind), None, None).await;
            assert_eq!(row_list(&read).await.len(), 20_000, "{what}: read whole");
            let rec = Recorder::start();
            let again = read.keep(QuadColumn::S, &range).await.unwrap();
            assert_eq!(again.size().await.unwrap(), 200, "{what}: a read view kept");
            match index {
                IndexType::SecondaryByCopy => {
                    assert_eq!(moves_counted(&rec), [200], "{what}: counted as before");
                }
                _ => {
                    assert_eq!(rec.count(&Event::KeepPending), 0, "{what}: kept now");
                    let searched = rec.count(&Event::SortedRunKeep);
                    let want = usize::from(*residency != "on file");
                    assert_eq!(searched, want, "{what}: the ids read searched");
                    assert!(!read_through_the_run(&rec), "{what}: no run walked");
                }
            }
        }
    }
}

/// The codes of the subject-range benches' names, every `every`th
/// (`n00000`, then `n{every:05}`, ...), and of the first 100 of their
/// subjects, as the object-then-subject benches keep them.
async fn every_names_and_subjects(store: &VortexRdfStore, every: usize) -> (Keep, Keep) {
    let named: Vec<usize> = (0..range_bench_store::RANGE_SUBJECTS)
        .step_by(every)
        .collect();
    let mut codes = Vec::with_capacity(named.len() + 100);
    for (prefix, i) in named
        .iter()
        .map(|i| ("n", i))
        .chain(named[..100].iter().map(|i| ("s", i)))
    {
        let term = range_bench_store::range_iri(&format!("{prefix}{i:05}"));
        codes.push(code_of(store, &format!("<{}>", term.as_str())).await);
    }
    let subjects = codes.split_off(named.len());
    (Keep::set(codes), Keep::set(subjects))
}

/// The view `view_keep_object_then_subject` benches: `(? range/name ? ?)`
/// kept to 400 names, every 50th, then to the first 100 of their subjects,
/// one keep at a time. The names wait as a pass over the view's 20,000
/// rows (more codes than the 220 a search of them answers), by copy and by
/// reference; either way the subjects are planned with them, located in
/// the base first, so the view is one on the base holding the 100
/// subjects' rows and the names are tested at those rows alone.
#[tokio::test]
async fn the_object_then_subject_benches_locate_the_subjects() {
    if !locate_enabled() {
        return;
    }
    let quads: Vec<Quad> = range_bench_store::quads().collect();
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let layout = LayoutStrategy::Dictionary;
        let (_dir, stores) = residencies(&quads, layout, vec![index]).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let (names, subjects) = every_names_and_subjects(store, 50).await;
            let name = iri("range/name");
            let view = matched_view(store, None, Some(&name), None, None).await;
            let rec = Recorder::start();
            let by_name = view.keep(QuadColumn::O, &names).await.unwrap();
            assert_eq!(rec.count(&Event::KeepPending), 1, "{what}: the names wait");
            let kept = by_name.keep(QuadColumn::S, &subjects).await.unwrap();
            let located = rec.count_where(|e| matches!(e, Event::SubjectsLocated(_)));
            assert_eq!(located, 1, "{what}: the subjects located");
            assert_eq!(served_component(&kept), None, "{what}: on the base");
            drop(rec);
            assert_eq!(kept.size().await.unwrap(), 100, "{what}: count");
        }
    }
}

/// The view `view_keep_searched_object_then_subject` benches, by copy:
/// `(? range/name ? ?)` kept to 200 names, every 100th, then to the first
/// 100 of their subjects, one keep at a time. The names wait as a lookup of
/// the served run (at least the 128 codes a lookup needs to wait, at most
/// the 220 a search of the view's 20,000 rows answers); the subjects are
/// planned with it, located in the base first, so the view is one on the
/// base holding the 100 subjects' rows, and the lookup never runs.
#[tokio::test]
async fn the_searched_object_then_subject_benches_locate_the_subjects() {
    if !locate_enabled() {
        return;
    }
    let quads: Vec<Quad> = range_bench_store::quads().collect();
    let layout = LayoutStrategy::Dictionary;
    let index = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, layout, index).await;
    for (residency, store) in &stores {
        let (names, subjects) = every_names_and_subjects(store, 100).await;
        let name = iri("range/name");
        let view = matched_view(store, None, Some(&name), None, None).await;
        let rec = Recorder::start();
        let by_name = view.keep(QuadColumn::O, &names).await.unwrap();
        let waits = rec.count(&Event::LookupWaiting);
        assert_eq!(waits, 1, "{residency}: the names' lookup waits");
        let kept = by_name.keep(QuadColumn::S, &subjects).await.unwrap();
        let located = rec.count_where(|e| matches!(e, Event::SubjectsLocated(_)));
        assert_eq!(located, 1, "{residency}: the subjects located");
        assert_eq!(served_component(&kept), None, "{residency}: on the base");
        assert_eq!(kept.size().await.unwrap(), 100, "{residency}: count");
        let searched = rec.count_where(|e| matches!(e, Event::ServedKeepSearched(_)));
        assert_eq!(searched, 0, "{residency}: the lookup never runs");
    }
}

/// By copy, `big`'s served view kept to 50 subjects and to `"v1"`, the
/// object its run is sorted by, whose 2,000 rows a search of the run finds:
/// the search narrows the run first, as a probe's located run narrows by
/// the slot it sorts before weighing a move, and the range is passed over
/// the rows it leaves, in the index's order, none of the range's rows of
/// the quad table read. Kept in one list, the range is not weighed for the
/// move at all; kept in two calls, the range waiting to move gives way to
/// the search. The rows, their count and a window of them are brute
/// force's, in every residency.
#[tokio::test]
async fn a_served_views_subject_range_gives_way_to_a_searched_object() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let range = subjects(store, 100, 150).await;
        let objects = Keep::set([code_of(store, "\"v1\"").await]);
        let keeps = [
            (QuadColumn::S, range.clone()),
            (QuadColumn::O, objects.clone()),
        ];
        let mut want = brute(store, pattern, &keeps).await;
        want.sort_unstable();
        let view = pattern_view(store, name).await;
        let rec = Recorder::start();
        let listed = view.keep_many(&keeps).await.unwrap();
        assert!(
            picks(&rec, "RunToBase").is_empty(),
            "{residency}: one list weighs no move"
        );
        drop(rec);
        let rec = Recorder::start();
        let called = view.keep(QuadColumn::S, &range).await.unwrap();
        let called = called.keep(QuadColumn::O, &objects).await.unwrap();
        for (how, kept) in [("one list", &listed), ("two calls", &called)] {
            let what = format!("{residency}: {how}");
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            let rows = row_list(kept).await;
            let mut sorted = rows.clone();
            sorted.sort_unstable();
            assert_eq!(sorted, want, "{what}: rows");
            let window = kept.window(0, 10).await.unwrap();
            assert_eq!(row_list(&window).await, rows[..10], "{what}: window");
        }
        assert!(
            moves_read(&rec).is_empty(),
            "{residency}: none of the range's rows moved"
        );
        assert!(served_passes(&rec) > 0, "{residency}: the range passed");
    }
}

/// The subject-range-and-name bench's read
/// (`view_keep_subject_range_and_name` in `benches/benchmark.rs`) takes the
/// path it means to time, which it cannot see: by copy, `(? name ? ?)` kept
/// in one list to 200 of its 20,000 subjects and to the name `n10100` asks
/// no move, searches the name in its run, which `index:posg` sorts by it,
/// and passes the range over the one row that leaves, none of the range's
/// rows of the quad table read. Read to its tenth row, in every residency.
#[tokio::test]
async fn the_subject_range_and_name_bench_searches_the_name() {
    if !locate_enabled() {
        return;
    }
    let quads: Vec<Quad> = range_bench_store::quads().collect();
    let layout = LayoutStrategy::Dictionary;
    let (_dir, stores) = residencies(&quads, layout, vec![IndexType::SecondaryByCopy]).await;
    for (residency, store) in &stores {
        let lo = code_of(store, "<http://example.org/range/s10000>").await;
        let hi = code_of(store, "<http://example.org/range/s10200>").await;
        let name = code_of(store, "<http://example.org/range/n10100>").await;
        let keeps = [
            (QuadColumn::S, Keep::range(lo..hi)),
            (QuadColumn::O, Keep::set([name])),
        ];
        let predicate = iri("range/name");
        let view = matched_view(store, None, Some(&predicate), None, None).await;
        let rec = Recorder::start();
        let kept = view.keep_many(&keeps).await.unwrap();
        let window = kept.window(0, 10).await.unwrap();
        assert_eq!(row_list(&window).await.len(), 1, "{residency}: one row");
        assert!(
            picks(&rec, "RunToBase").is_empty(),
            "{residency}: no move asked"
        );
        assert!(moves_read(&rec).is_empty(), "{residency}: no row moved");
        assert_eq!(
            rec.count(&Event::ServedKeepSearched(1)),
            1,
            "{residency}: the name searched to its row"
        );
        assert_eq!(
            rec.count(&Event::ServedKeepPass(1)),
            1,
            "{residency}: the range passed over it"
        );
    }
}

/// By copy, `big`'s served view kept in one list to 50 subjects and to
/// `g1`, a graph its run, sorted by object, does not search: the range is
/// asked whether its run moves, which it does, and a read takes its rows of
/// the quad table, the graph tested there, brute force's rows, in every
/// residency.
#[tokio::test]
async fn a_served_views_subject_range_moves_before_a_graph_keep() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let keeps = [
            (QuadColumn::S, subjects(store, 100, 150).await),
            (
                QuadColumn::G,
                Keep::set([code_of(store, "<http://example.org/g1>").await]),
            ),
        ];
        let mut want = brute(store, pattern, &keeps).await;
        want.sort_unstable();
        let view = pattern_view(store, name).await;
        let rec = Recorder::start();
        let kept = view.keep_many(&keeps).await.unwrap();
        assert_eq!(
            picks(&rec, "RunToBase"),
            [Pick::Lookup],
            "{residency}: the move asked"
        );
        assert_eq!(
            row_list(&kept).await,
            want,
            "{residency}: rows, in base order"
        );
        assert_eq!(
            moves_read(&rec),
            [200],
            "{residency}: the range's rows moved"
        );
    }
}

/// A store in memory of [`range_quads`] that also holds `index:ref-p`
/// written without its own `g`, as a foreign writer's file may, and an
/// `index:posg` whose `p` no probe reads: the located run of `big`'s
/// patterns is `index:ref-p`'s, `?p?g`'s checking the graph by row id.
async fn ref_p_without_g_store() -> VortexRdfStore {
    use crate::store::indexes::ALL_INDEX_TYPES;

    let mut built = build_array::<SortedInMemoryBuilder>(
        quad_stream(range_quads()),
        LayoutStrategy::Dictionary,
        ALL_INDEX_TYPES.to_vec(),
    )
    .await
    .unwrap();
    with_pco_component_column(&mut built, "index:posg", QuadColumn::P);
    without_component_column(&mut built, "index:ref-p", "g");
    VortexRdfStore::from_built(built).unwrap()
}

/// By copy, in memory, `big`'s served views over [`ref_p_without_g_store`],
/// kept to 50 subjects: the count counts the `index:ref-p` run the range
/// cuts, as the reads take it, building no view of its rows, and is brute
/// force's.
#[tokio::test]
async fn a_served_range_over_a_run_checking_by_id_counts_its_cut() {
    if !locate_enabled() {
        return;
    }
    let store = ref_p_without_g_store().await;
    for (name, pattern) in big_patterns(&store).await {
        let view = pattern_view(&store, name).await;
        let range = subjects(&store, 100, 150).await;
        let want = brute(&store, pattern, &[(QuadColumn::S, range.clone())]).await;
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        let rec = Recorder::start();
        assert_eq!(kept.size().await.unwrap(), want.len(), "{name}: count");
        assert_eq!(moves_counted(&rec), [want.len()], "{name}: the cut counted");
        assert!(moves_read(&rec).is_empty(), "{name}: no view of its rows");
        assert_eq!(served_passes(&rec), 0, "{name}: no pass");
    }
}

/// By copy, in memory, `big`'s served views over a store that also holds
/// `index:ref-p` written without its own `g`, as a foreign writer's file
/// may, and an `index:posg` whose `p` no probe reads: the located run of
/// `?p?g` is `index:ref-p`'s, checking the graph by row id. A range of 50
/// subjects cuts it to the range's rows, and every read takes them from
/// the cut run, the read of every row too, which reads the range's rows
/// alone where a pass would test every row of the view: a window read
/// first holds the rows the whole read then gives there, in base order,
/// and the rows are brute force's.
#[tokio::test]
async fn a_served_range_over_a_run_checking_by_id_moves_every_read() {
    if !locate_enabled() {
        return;
    }
    let store = ref_p_without_g_store().await;
    for (name, pattern) in big_patterns(&store).await {
        let view = pattern_view(&store, name).await;
        assert!(served_component(&view).is_some(), "{name}: served");
        let range = subjects(&store, 100, 150).await;
        let mut want = brute(&store, pattern, &[(QuadColumn::S, range.clone())]).await;
        want.sort_unstable();
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        let window = row_list(&kept.window(5, 20).await.unwrap()).await;
        let rec = Recorder::start();
        let whole = row_list(&kept).await;
        assert_eq!(moves_read(&rec), [want.len()], "{name}: the cut read");
        assert_eq!(served_passes(&rec), 0, "{name}: no pass");
        assert_eq!(window, whole[5..25], "{name}: the window's rows");
        assert_eq!(whole, want, "{name}: rows, in base order");
    }
}

/// By copy, in memory, `big`'s served views over an `index:posg` whose `p`
/// no probe reads (pcodec): the match finds `big`'s run by a search of its
/// own, but no located run reads `index:posg` through its probes, so a
/// keep of 50 subjects asks no move, as a probe of the pattern asks none,
/// and the pass answers it with brute force's rows.
#[tokio::test]
async fn a_served_run_no_probe_locates_asks_no_move() {
    if !locate_enabled() {
        return;
    }
    let mut built = build_array::<SortedInMemoryBuilder>(
        quad_stream(range_quads()),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await
    .unwrap();
    with_pco_component_column(&mut built, "index:posg", QuadColumn::P);
    let store = VortexRdfStore::from_built(built).unwrap();
    for (name, pattern) in big_patterns(&store).await {
        let view = pattern_view(&store, name).await;
        assert!(served_component(&view).is_some(), "{name}: served");
        let keeps = [(QuadColumn::S, subjects(&store, 100, 150).await)];
        let mut want = brute(&store, pattern, &keeps).await;
        want.sort_unstable();
        let rec = Recorder::start();
        let kept_view = view.keep(QuadColumn::S, &keeps[0].1).await.unwrap();
        let mut rows = row_list(&kept_view).await;
        rows.sort_unstable();
        assert_eq!(rows, want, "{name}: the view's rows");
        assert!(
            picks(&rec, "RunToBase").is_empty(),
            "{name}: the view asks no move"
        );
        assert!(moves_read(&rec).is_empty(), "{name}: no moved rows");
        let rec = Recorder::start();
        let mut rows = probe_rows(&store, &kept(pattern, &keeps)).await;
        rows.sort_unstable();
        assert_eq!(rows, want, "{name}: the probe's rows");
        assert!(
            picks(&rec, "RunToBase").is_empty(),
            "{name}: the probe asks no move"
        );
    }
}

/// By copy, `big`'s served `?p??` view kept to a subject range holding
/// every subject, with zone maps on and off: its 8,000 rows, brute force's,
/// whatever path answers it, in every residency.
#[tokio::test]
async fn a_served_subject_range_of_every_subject_keeps_every_row() {
    use crate::store::test_hooks::ForcedZones;

    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for zones in [true, false] {
        let _zones = ForcedZones::set(zones);
        for (residency, store) in &stores {
            let what = format!("{residency}, zones {zones}");
            let [(name, pattern), _] = big_patterns(store).await;
            let first = code_of(store, "<http://example.org/s0000>").await;
            let last = code_of(store, "<http://example.org/s1999>").await;
            let keeps = [(QuadColumn::S, Keep::range(first..last + 1))];
            let mut want = brute(store, pattern, &keeps).await;
            want.sort_unstable();
            assert_eq!(want.len(), 8_000, "{what}: brute force");
            let view = pattern_view(store, name).await;
            let kept = view.keep(QuadColumn::S, &keeps[0].1).await.unwrap();
            assert_eq!(kept.size().await.unwrap(), 8_000, "{what}: count");
            let mut rows = row_list(&kept).await;
            rows.sort_unstable();
            assert_eq!(rows, want, "{what}: rows");
        }
    }
}

/// By copy, `big`'s probe kept to 50 subjects and to `"v1"`, with zones
/// off and the gap rows forced to 1,000: its run, narrowed to `"v1"`'s
/// 2,000 rows, does not move to the range's rows there and declines for
/// the general match, whose window then searches the object before the
/// range, which it passes over the rows the search leaves, as a view's
/// keeps take them, none of the range's rows of the quad table read. Its
/// window is the first ten of its rows, which are brute force's, in every
/// residency.
#[tokio::test]
async fn a_probes_general_match_searches_the_object_before_the_range() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    use crate::store::test_hooks::{ForcedGapRows, ForcedZones};

    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    let _zones = ForcedZones::set(false);
    let _gap = ForcedGapRows::set(1_000);
    for (residency, store) in &stores {
        let [(name, pattern), _] = big_patterns(store).await;
        let what = format!("{residency}: {name}");
        let keeps = [
            (QuadColumn::S, subjects(store, 100, 150).await),
            (QuadColumn::O, Keep::set([code_of(store, "\"v1\"").await])),
        ];
        let mut want = brute(store, pattern, &keeps).await;
        want.sort_unstable();
        let probe = kept(pattern, &keeps);
        let rec = Recorder::start();
        let window = probe_rows(store, &probe.clone().window(0, Some(10))).await;
        assert_eq!(
            rec.count(&Event::LocatedKeepDeclined),
            1,
            "{what}: the run declined"
        );
        assert!(
            moves_read(&rec).is_empty(),
            "{what}: none of the range's rows moved"
        );
        assert!(served_passes(&rec) > 0, "{what}: the range passed");
        drop(rec);
        let mut rows = probe_rows(store, &probe).await;
        assert_eq!(window, rows[..10], "{what}: window");
        rows.sort_unstable();
        assert_eq!(rows, want, "{what}: rows");
    }
}
