//! A view's subject range on a pattern that binds no subject, read through
//! the pattern's located run as a probe's is (`subject_range.rs`): by
//! reference the range waits on the view, as a keep on `p`, `o` or `g`
//! does, and a read cuts the run to the positions listing the range's rows,
//! two searches of the quad table's subjects and two of the run's row ids,
//! reading only the ids kept. The kept rows are a view on the base, in base
//! order, which a window or capped count reads only to its last row, and
//! they are brute force's.

use super::subject_range::{big_patterns, patterns, range_cases, range_stores, subjects, tested};
use super::*;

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
/// `big` the run is cut to: a window of 10 rows, and a count capped at 10,
/// each walk the cut run only to its tenth row, reading no id, and the
/// window's rows are brute force's first, in base order, in every
/// residency.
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
            2,
            "{what}: the capped count walked to its tenth row"
        );
        assert_eq!(ids_read(&rec), 0, "{what}: no id read");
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
            let kept = keep_each(&view, &keeps).await;
            assert_eq!(
                rec.count(&Event::KeepPending),
                keeps.len(),
                "{what}: every keep waits"
            );
            assert_eq!(kept.size().await.unwrap(), want.len(), "{what}: count");
            assert_eq!(row_list(&kept).await, want, "{what}: rows, in base order");
            assert!(read_through_the_run(&rec), "{what}: read through the run");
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
