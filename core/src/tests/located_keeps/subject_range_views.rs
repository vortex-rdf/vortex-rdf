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

/// The planner's picks of `question` `rec` saw.
fn picks(rec: &Recorder, question: &str) -> Vec<Pick> {
    rec.planned()
        .into_iter()
        .filter(|&(asked, _)| asked == question)
        .map(|(_, pick)| pick)
        .collect()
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

/// By copy, `big`'s served view kept to 200 subjects, whose 1,220 rows of
/// the quad table its run moves to: a window of 10 rows, and a count capped
/// at 10, each read the moved run only to its tenth row, and the window's
/// rows are brute force's first, in base order, in every residency.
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
        assert_eq!(served_passes(&rec), 0, "{what}: no pass");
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

/// By copy, a served view narrowed by a window of 7,000 rows, and one with
/// a keep of the graph `g1` waiting, kept to 50 subjects: the rows each
/// covers are a part of the run the quad table does not know, so no move
/// is asked and the served pass tests them, as before. The rows are those
/// of the narrowed view the range admits, or brute force's, in every
/// residency.
#[tokio::test]
async fn a_narrowed_or_waiting_served_views_subject_range_is_passed() {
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
        let narrowed = view.window(0, 7_000).await.unwrap();
        let mut want_narrowed = admitted(&row_list(&narrowed).await, std::slice::from_ref(&range));
        want_narrowed.sort_unstable();
        let mut want_waiting = brute(store, pattern, &[g1.clone(), range.clone()]).await;
        want_waiting.sort_unstable();
        for (what, before, want) in [
            ("a window of 7,000 rows", narrowed, want_narrowed),
            (
                "g1 waiting",
                view.keep(g1.0, &g1.1).await.unwrap(),
                want_waiting,
            ),
        ] {
            let what = format!("{residency}: {name}, {what}");
            let rec = Recorder::start();
            let kept = before.keep(range.0, &range.1).await.unwrap();
            let mut rows = row_list(&kept).await;
            rows.sort_unstable();
            assert_eq!(rows, want, "{what}: rows");
            assert!(picks(&rec, "RunToBase").is_empty(), "{what}: no move");
            assert_eq!(rec.count(&Event::LookupWaiting), 0, "{what}: no lookup");
            assert!(moves_read(&rec).is_empty(), "{what}: no moved rows");
        }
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

/// The subject-range benches' store (`subject_range_file` in
/// `benches/benchmark.rs`): 20,000 subjects, each typed one of four
/// classes in turn and named, 40,000 quads.
fn bench_range_quads() -> Vec<Quad> {
    (0..20_000)
        .flat_map(|i| {
            let subject = iri_subject(&format!("range/s{i:05}"));
            let class = iri(&format!("range/class{}", i % 4));
            let name = iri(&format!("range/n{i:05}"));
            [
                Quad::new(
                    subject.clone(),
                    iri("range/type"),
                    Term::NamedNode(class),
                    GraphName::DefaultGraph,
                ),
                Quad::new(
                    subject,
                    iri("range/name"),
                    Term::NamedNode(name),
                    GraphName::DefaultGraph,
                ),
            ]
        })
        .collect()
}

/// The subject-range benches' reads (`view_keep_subject_range_count` and
/// `view_keep_subject_range_window` in `benches/benchmark.rs`) read only
/// the range's rows, the path the benches mean to time, which they cannot
/// see: `(? type ? ?)` kept to 200 of its 20,000 subjects moves its run, by
/// copy, to their 400 rows of the quad table (`RunToBase`) and waits as a
/// lookup each read answers from them, and by reference waits for each
/// read to cut the run to them, none of its ids read. Counted, and read to
/// its tenth row, in every residency.
#[tokio::test]
async fn the_subject_range_view_benches_read_the_range() {
    if !locate_enabled() {
        return;
    }
    let quads = bench_range_quads();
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
                    assert_eq!(moves_read(&rec), [200, 10], "{what}: the moved rows read");
                    assert_eq!(served_passes(&rec), 0, "{what}: no pass");
                }
                _ => {
                    assert_eq!(
                        rec.count(&Event::PendingKeepsLocated(200)),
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
        }
    }
}
