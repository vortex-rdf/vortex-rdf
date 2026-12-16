//! A probe's keeps on the located run of its pattern: a keep on a slot the
//! pattern binds keeps the run or nothing, by the bound code alone; one on
//! the slot the run sorts narrows it by binary search; any other is tested
//! on a short run's rows, and a longer run takes the general match; a term
//! probe with keeps reads the run its codes would; and every probe with
//! keeps answers the rows and count the general match answers for it, in
//! every residency and under every index set.

use std::collections::BTreeSet;

use super::*;
use crate::observe::Event;
use crate::store::indexes::IndexType;
use crate::store::query::located::locate_enabled;
use crate::{CodePattern, Keep, Probe, QuadColumn};

/// 480 quads `s{i % 40} p{i % 3} "o{i % 7}"` in graph `(i / 40) % 4` (the
/// default graph, then `g1` to `g3`): a subject's 12 rows hold every
/// predicate, several objects and every graph, so a keep on any slot past a
/// bound prefix keeps some of a run's rows and leaves others.
fn keep_quads() -> Vec<Quad> {
    (0..480)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:02}", i % 40),
                &format!("http://example.org/p{}", i % 3),
                &format!("o{}", i % 7),
                numbered_graph((i / 40) % 4),
            )
        })
        .collect()
}

/// A probe's rows as the general match answers them: its view's gathered
/// code rows, in no particular order.
async fn general_rows(store: &VortexRdfStore, probe: &Probe) -> BTreeSet<[TermCode; 4]> {
    row_list(&store.run_probe(probe).await.unwrap())
        .await
        .into_iter()
        .collect()
}

/// `rows`, those every one of `keeps` admits, in order.
fn admitted(rows: &[[TermCode; 4]], keeps: &[(QuadColumn, Keep)]) -> Vec<[TermCode; 4]> {
    rows.iter()
        .filter(|row| {
            keeps
                .iter()
                .all(|(column, keep)| keep.admits(row[column.index()]))
        })
        .copied()
        .collect()
}

/// A keep on a slot the pattern binds holds one code over the run: it keeps
/// the run's rows as they are, or none, decided by the code alone.
#[tokio::test]
async fn pinned_keeps_keep_the_run_or_nothing() {
    if !locate_enabled() {
        return;
    }
    let quads = keep_quads();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![]).await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let [s, p, ..] = all[all.len() / 2];
        let probe = Probe::from(CodePattern::new(Some(s), Some(p), None, None));
        let unkept = probe_rows(store, &probe).await;
        assert!(unkept.len() > 1, "{residency}: a run of several rows");
        for (keep, admits) in [
            (Keep::set([p]), true),
            (Keep::range(p..p + 1), true),
            (Keep::range(0..p), false),
            (Keep::set([p + 1]), false),
        ] {
            let what = format!("{residency}: keep {keep:?} on the bound p");
            let kept = probe.clone().keep(QuadColumn::P, keep);
            let want = if admits { unkept.clone() } else { Vec::new() };
            let rec = Recorder::start();
            assert_eq!(probe_rows(store, &kept).await, want, "{what}: rows");
            assert_eq!(
                store.count_probe(&kept).await.unwrap(),
                want.len(),
                "{what}: count"
            );
            assert_eq!(rec.count(&Event::ProbeLocated), 2, "{what}: the run");
            assert_eq!(
                rec.count(&Event::LocatedKeepPinned),
                2,
                "{what}: decided by the code"
            );
        }
    }
}

/// A keep on the slot the run sorts (the key after its bound prefix)
/// narrows the run by binary search: a range, or a set of one code, is
/// applied whole, so a count reads no row; the rows are the unkept probe's
/// rows it admits, in their order, window for window.
#[tokio::test]
async fn sorted_keeps_narrow_the_run_by_search() {
    if !locate_enabled() {
        return;
    }
    let quads = keep_quads();
    for indexes in [vec![], vec![IndexType::SecondaryByCopy]] {
        let copy = !indexes.is_empty();
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
        for (residency, store) in &stores {
            let past = store.dict_reader().unwrap().len() as TermCode + 3;
            let all = row_list(store).await;
            let [s, p, o, _] = all[all.len() / 2];
            let first_p = all.iter().map(|row| row[1]).min().unwrap();
            let subject = CodePattern::new(Some(s), None, None, None);
            let mut cases = vec![
                // The quad table's run of `s`, sorted by `p`.
                (subject, QuadColumn::P, Keep::range(p..p + 1)),
                (subject, QuadColumn::P, Keep::range(first_p + 1..past)),
                (subject, QuadColumn::P, Keep::set([p])),
                // Its run of `(s, p)`, sorted by `o`.
                (
                    CodePattern::new(Some(s), Some(p), None, None),
                    QuadColumn::O,
                    Keep::set([o]),
                ),
            ];
            if copy {
                // `index:posg`'s run of `(p, o)` and `index:ospg`'s of `o`,
                // each sorted by `s`.
                cases.push((
                    CodePattern::new(None, Some(p), Some(o), None),
                    QuadColumn::S,
                    Keep::range(s..past),
                ));
                cases.push((
                    CodePattern::new(None, None, Some(o), None),
                    QuadColumn::S,
                    Keep::set([s]),
                ));
            }
            for (pattern, column, keep) in cases {
                let what = format!("{residency}: {pattern:?}, keep {keep:?} on {column:?}");
                let probe = Probe::from(pattern);
                let unkept = probe_rows(store, &probe).await;
                let kept = probe.keep(column, keep);
                let want = admitted(&unkept, &kept.keeps);
                assert!(
                    !want.is_empty() && want.len() < unkept.len(),
                    "{what}: the keep keeps some of the run's {} rows",
                    unkept.len()
                );
                let rec = Recorder::start();
                assert_eq!(probe_rows(store, &kept).await, want, "{what}: rows");
                assert_eq!(rec.count(&Event::ProbeLocated), 1, "{what}: the run");
                assert_eq!(
                    rec.count(&Event::LocatedKeepSearched),
                    1,
                    "{what}: searched"
                );
                let rec = Recorder::start();
                assert_eq!(
                    store.count_probe(&kept).await.unwrap(),
                    want.len(),
                    "{what}: count"
                );
                assert_eq!(
                    rec.count_where(|event| matches!(event, Event::LocatedBlock(_))),
                    0,
                    "{what}: the count reads no row"
                );
                for (offset, limit) in [(0, Some(1)), (1, Some(2)), (1, None)] {
                    let window = kept.clone().window(offset, limit);
                    let end = limit.map_or(want.len(), |l| (offset + l).min(want.len()));
                    let cut = want.get(offset..end).unwrap_or_default();
                    assert_eq!(
                        probe_rows(store, &window).await,
                        cut,
                        "{what}: window {offset}, {limit:?}"
                    );
                }
            }
        }
    }
}

/// A probe binding terms, with keeps, reads the located run its codes
/// would, each term looked up once a read: its rows and count are the probe
/// of codes'.
#[tokio::test]
async fn term_probes_with_keeps_read_the_run() {
    if !locate_enabled() {
        return;
    }
    let quads = keep_quads();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![]).await;
    // A file-backed dictionary resolves its terms in one batch, unobserved.
    for (residency, store) in &stores[..2] {
        let all = row_list(store).await;
        let [s, p, o, _] = all[all.len() / 2];
        let dict = store.dict_reader().unwrap();
        let (s_term, p_term) = (
            dict.decode(s).await.unwrap().unwrap(),
            dict.decode(p).await.unwrap().unwrap(),
        );
        let keep = Keep::set([o]);
        let codes = Probe::from(CodePattern::new(Some(s), Some(p), None, None))
            .keep(QuadColumn::O, keep.clone());
        let want = probe_rows(store, &codes).await;
        assert!(!want.is_empty(), "{residency}: the keep keeps a row");
        let terms = Probe::parse(Some(&s_term), Some(&p_term), None, None)
            .unwrap()
            .keep(QuadColumn::O, keep);
        let rec = Recorder::start();
        assert_eq!(probe_rows(store, &terms).await, want, "{residency}: rows");
        assert_eq!(
            store.count_probe(&terms).await.unwrap(),
            want.len(),
            "{residency}: count"
        );
        assert_eq!(rec.count(&Event::TermResolved), 4, "{residency}: lookups");
        assert_eq!(rec.count(&Event::ProbeLocated), 2, "{residency}: the run");
        // A term the dictionary lacks matches nothing, whatever the keeps.
        let absent = Probe::parse(
            Some("<http://example.org/absent>"),
            Some(&p_term),
            None,
            None,
        )
        .unwrap()
        .keep(QuadColumn::O, Keep::set([o]));
        assert!(probe_rows(store, &absent).await.is_empty(), "{residency}");
        assert_eq!(store.count_probe(&absent).await.unwrap(), 0, "{residency}");
    }
}

/// The distinct codes `rows` hold at `slot`, ascending.
fn slot_codes(rows: &[[TermCode; 4]], slot: usize) -> Vec<TermCode> {
    let codes: BTreeSet<TermCode> = rows.iter().map(|row| row[slot]).collect();
    codes.into_iter().collect()
}

/// A probe's rows, count, windows and chunks, against `want`, the unkept
/// rows its keeps admit in their order; the events of its first read, of
/// its rows.
async fn assert_kept_reads(
    store: &VortexRdfStore,
    kept: &Probe,
    want: &[[TermCode; 4]],
    what: &str,
) -> Vec<Event> {
    let mut rec = Recorder::start();
    assert_eq!(probe_rows(store, kept).await, want, "{what}: rows");
    let first = rec.take();
    assert_eq!(
        store.count_probe(kept).await.unwrap(),
        want.len(),
        "{what}: count"
    );
    for (offset, limit) in [(0, Some(1)), (1, Some(2)), (1, None)] {
        let window = kept.clone().window(offset, limit);
        let end = limit.map_or(want.len(), |l| (offset + l).min(want.len()));
        let cut = want.get(offset..end).unwrap_or_default();
        assert_eq!(
            probe_rows(store, &window).await,
            cut,
            "{what}: window {offset}, {limit:?}"
        );
        assert_eq!(
            store.count_probe(&window).await.unwrap(),
            cut.len(),
            "{what}: count of window {offset}, {limit:?}"
        );
    }
    assert_eq!(chunked_rows(store, kept, 2).await, want, "{what}: chunks");
    first
}

/// A keep neither on a bound slot nor applied whole by a search of the slot
/// the run sorts is tested on the run's rows, a block at a time after its
/// checks: on a sorted run, after a wider set narrows it, beside a sorted
/// keep, on a gap run checked on `g` and on reference runs, two on one
/// slot, and beside a pinned one. Its rows are the unkept probe's rows it
/// admits, in their order, window for window and chunk for chunk, and its
/// count counts them; an empty keep beside it leaves no row.
#[tokio::test]
async fn tested_keeps_filter_the_run_rows() {
    if !locate_enabled() {
        return;
    }
    let quads = keep_quads();
    for indexes in [vec![], vec![IndexType::SecondaryByReference]] {
        let reference = !indexes.is_empty();
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
        for (residency, store) in &stores {
            let past = store.dict_reader().unwrap().len() as TermCode + 3;
            let all = row_list(store).await;
            let [s, p, o, g] = all[all.len() / 2];
            let (preds, objects, graphs) = (
                slot_codes(&all, 1),
                slot_codes(&all, 2),
                slot_codes(&all, 3),
            );
            // The middle two of the four graphs, and two objects of seven.
            let middle_graphs = Keep::range(graphs[1]..graphs[3]);
            let two_objects = Keep::set([objects[1], objects[4]]);
            let subject = CodePattern::new(Some(s), None, None, None);
            let s_p = CodePattern::new(Some(s), Some(p), None, None);
            let mut cases = vec![
                // The quad table's run of `(s, p)`, sorted by `o`.
                (s_p, vec![(QuadColumn::G, middle_graphs.clone())]),
                (s_p, vec![(QuadColumn::G, Keep::set([g]))]),
                // The run of `s`, sorted by `p`: a set of two predicates
                // narrows it to their span, then is tested.
                (subject, vec![(QuadColumn::O, two_objects.clone())]),
                (
                    subject,
                    vec![(QuadColumn::P, Keep::set([preds[0], preds[2]]))],
                ),
                // A sorted keep and a tested one.
                (
                    subject,
                    vec![
                        (QuadColumn::G, middle_graphs.clone()),
                        (QuadColumn::P, Keep::range(p..p + 1)),
                    ],
                ),
                // Two on one slot, and a pinned one beside a tested one.
                (
                    subject,
                    vec![
                        (QuadColumn::O, two_objects.clone()),
                        (QuadColumn::O, Keep::range(objects[1]..objects[2])),
                    ],
                ),
                (
                    s_p,
                    vec![
                        (QuadColumn::P, Keep::set([p])),
                        (QuadColumn::G, middle_graphs.clone()),
                    ],
                ),
                // The gap run `(s ? ? g)`, checked on `g`.
                (
                    CodePattern::new(Some(s), None, None, Some(g)),
                    vec![(QuadColumn::O, Keep::set([o]))],
                ),
            ];
            if reference {
                // `index:ref-p`'s run of `p`, alone and checked on `g`, and
                // `index:ref-o`'s of `o`.
                let later_subjects = Keep::range(s..past);
                cases.push((
                    CodePattern::new(None, Some(p), None, None),
                    vec![(QuadColumn::S, later_subjects.clone())],
                ));
                cases.push((
                    CodePattern::new(None, Some(p), None, Some(g)),
                    vec![(QuadColumn::S, later_subjects)],
                ));
                cases.push((
                    CodePattern::new(None, None, Some(o), None),
                    vec![(QuadColumn::G, middle_graphs.clone())],
                ));
            }
            for (pattern, keeps) in cases {
                let what = format!("{residency}: {pattern:?}, keeps {keeps:?}");
                let probe = Probe::from(pattern);
                let unkept = probe_rows(store, &probe).await;
                let kept = Probe { keeps, ..probe };
                let want = admitted(&unkept, &kept.keeps);
                assert!(
                    !want.is_empty() && want.len() < unkept.len(),
                    "{what}: the keeps keep some of the run's {} rows",
                    unkept.len()
                );
                let first = assert_kept_reads(store, &kept, &want, &what).await;
                let count = |pick: fn(&Event) -> bool| first.iter().filter(|e| pick(e)).count();
                assert_eq!(
                    count(|event| *event == Event::ProbeLocated),
                    1,
                    "{what}: the run"
                );
                assert_eq!(
                    count(|event| matches!(event, Event::LocatedKeepTested(_))),
                    1,
                    "{what}: tested"
                );
                let empty = kept.keep(QuadColumn::S, Keep::set([]));
                assert!(probe_rows(store, &empty).await.is_empty(), "{what}");
                assert_eq!(store.count_probe(&empty).await.unwrap(), 0, "{what}");
            }
        }
    }
}

/// A keep left to test on a run longer than a run tests row by row declines
/// the probe to the general match, which answers it; a run no longer than
/// that, at its narrowest, tests it. With the cap at 8 rows: `s`'s 12 rows
/// decline, the span of two of its predicates' 8 rows is tested, and so are
/// `(s, p)`'s 4, and `s`'s narrowed to one predicate's.
#[tokio::test]
async fn long_runs_with_tested_keeps_take_the_general_match() {
    use crate::store::test_hooks::ForcedLocatedKeepRows;

    if !locate_enabled() {
        return;
    }
    let _cap = ForcedLocatedKeepRows::set(8);
    let quads = keep_quads();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![]).await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let [s, p, _, g] = all[all.len() / 2];
        let preds = slot_codes(&all, 1);
        let subject = CodePattern::new(Some(s), None, None, None);
        let on_g = (QuadColumn::G, Keep::set([g]));
        for (pattern, keeps, tested) in [
            (subject, vec![on_g.clone()], false),
            (
                subject,
                vec![(QuadColumn::P, Keep::set([preds[0], preds[2]]))],
                false,
            ),
            (
                subject,
                vec![(QuadColumn::P, Keep::set([preds[0], preds[1]]))],
                true,
            ),
            (
                CodePattern::new(Some(s), Some(p), None, None),
                vec![on_g.clone()],
                true,
            ),
            (
                subject,
                vec![on_g.clone(), (QuadColumn::P, Keep::range(p..p + 1))],
                true,
            ),
        ] {
            let what = format!("{residency}: {pattern:?}, keeps {keeps:?}");
            let probe = Probe {
                keeps,
                ..Probe::from(pattern)
            };
            let want = general_rows(store, &probe).await;
            assert!(!want.is_empty(), "{what}: the keeps keep a row");
            let rec = Recorder::start();
            let got = probe_rows(store, &probe).await;
            assert_eq!(got.len(), want.len(), "{what}: rows");
            assert_eq!(got.into_iter().collect::<BTreeSet<_>>(), want, "{what}");
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                want.len(),
                "{what}: count"
            );
            let located = rec.count(&Event::ProbeLocated);
            let declined = rec.count(&Event::LocatedKeepDeclined);
            match tested {
                true => assert_eq!((located, declined), (2, 0), "{what}: tested"),
                false => assert_eq!((located, declined), (0, 2), "{what}: declined"),
            }
        }
    }
}

/// The keeps a probe of `row`'s slots may carry, for the general match to
/// answer alike: on each slot, bound or free, a range of the row's own
/// code, one of every code past it, a set of its code alone and one of it
/// and `other`'s, and the empty set; and two at once, on the first and last
/// slots.
fn keep_cases(
    row: [TermCode; 4],
    other: [TermCode; 4],
    past: TermCode,
) -> Vec<Vec<(QuadColumn, Keep)>> {
    let mut cases: Vec<Vec<(QuadColumn, Keep)>> = Vec::new();
    for (slot, column) in QuadColumn::ALL.into_iter().enumerate() {
        let code = row[slot];
        for keep in [
            Keep::range(code..code + 1),
            Keep::range(code + 1..past),
            Keep::set([code]),
            Keep::set([code, other[slot]]),
            Keep::set([]),
        ] {
            cases.push(vec![(column, keep)]);
        }
    }
    cases.push(vec![
        (QuadColumn::S, Keep::range(row[0]..past)),
        (QuadColumn::G, Keep::range(0..row[3] + 1)),
    ]);
    cases
}

/// Every probe with keeps answers the rows and count the general match
/// answers for it, in every residency and under every index set: keeps
/// empty, on a bound slot, on the slot a run sorts and on any other, alone
/// and two at once. Its chunks are its rows; a window holds as many of its
/// rows as the window reaches, and where the located run answers both, the
/// probe's rows from the offset, in their order (the general match cuts a
/// window in the match's order, which an unwindowed read need not keep).
#[tokio::test]
async fn keeps_answer_as_the_general_match() {
    let quads = keep_quads();
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
        for (residency, store) in &stores {
            let past = store.dict_reader().unwrap().len() as TermCode + 3;
            let all = row_list(store).await;
            let other = all[all.len() / 3];
            for row in all.iter().step_by(161) {
                for mask in 1..16u8 {
                    let slot = |i: usize| (mask & (1 << i) != 0).then_some(row[i]);
                    let pattern = CodePattern::new(slot(0), slot(1), slot(2), slot(3));
                    for keeps in keep_cases(*row, other, past) {
                        let what = format!("{residency}: {pattern:?}, keeps {keeps:?}");
                        let probe = Probe {
                            keeps,
                            ..Probe::from(pattern)
                        };
                        let want = general_rows(store, &probe).await;
                        let rec = Recorder::start();
                        let got = probe_rows(store, &probe).await;
                        assert_eq!(got.len(), want.len(), "{what}: rows");
                        assert_eq!(got.iter().copied().collect::<BTreeSet<_>>(), want, "{what}");
                        assert_eq!(
                            store.count_probe(&probe).await.unwrap(),
                            want.len(),
                            "{what}: count"
                        );
                        let window = probe.clone().window(1, Some(2));
                        let cut = got.get(1..3.min(got.len())).unwrap_or_default();
                        let windowed = probe_rows(store, &window).await;
                        // Which path answers is the probe's, whatever its
                        // window.
                        let located = rec.count(&Event::ProbeLocated);
                        assert!(
                            located == 0 || located == 3,
                            "{what}: {located} located reads"
                        );
                        if located == 3 {
                            assert_eq!(windowed, cut, "{what}: window");
                        } else {
                            assert_eq!(windowed.len(), cut.len(), "{what}: window");
                            assert!(
                                windowed.iter().all(|row| want.contains(row)),
                                "{what}: window"
                            );
                        }
                        assert_eq!(
                            store.count_probe(&window).await.unwrap(),
                            cut.len(),
                            "{what}: windowed count"
                        );
                        assert_eq!(chunked_rows(store, &probe, 3).await, got, "{what}: chunks");
                    }
                }
            }
        }
    }
}
