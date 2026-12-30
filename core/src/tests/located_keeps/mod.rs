//! A probe's keeps on the located run of its pattern: a keep on a slot the
//! pattern binds keeps the run or nothing, by the bound code alone; one on
//! the slot the run sorts narrows it by binary search, and a subject range
//! on another run, over a quad table sorted by subject, is searched there
//! (`subject_range`); a set on the other reference slot of a reference run
//! is read from its codes' own runs in that slot's index, where they cost
//! less than the test (`listed`); any other is tested on the run's rows,
//! unless the general match looks a set up for less, or the run is longer
//! than one read row by row, where the general match takes the probe; a
//! term probe with keeps reads the run its codes would; and every probe
//! with keeps answers the rows and count the general match answers for it,
//! in every residency and under every index set.

use std::collections::BTreeSet;

use super::*;
use crate::observe::Event;
use crate::store::indexes::IndexType;
use crate::store::query::located::locate_enabled;
use crate::store::test_hooks::ForcedKeepsBound;
use crate::{CodePattern, Keep, Probe, QuadColumn};

mod gap;
mod listed;
mod other_order;
mod subject_range;
mod subject_range_views;
mod views;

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

/// A probe's rows as the general match answers them, worked out apart
/// from every read path: the store's rows its bound codes and its keeps
/// admit, in no particular order. A probe of codes, unwindowed.
async fn general_rows(store: &VortexRdfStore, probe: &Probe) -> BTreeSet<[TermCode; 4]> {
    let pattern = probe.code_pattern().expect("a probe of codes");
    assert!(
        probe.offset == 0 && probe.limit.is_none(),
        "an unwindowed probe"
    );
    let bound = [
        (QuadColumn::S, pattern.subject),
        (QuadColumn::P, pattern.predicate),
        (QuadColumn::O, pattern.object),
        (QuadColumn::G, pattern.graph),
    ];
    let mut keeps: Vec<(QuadColumn, Keep)> = bound
        .into_iter()
        .filter_map(|(column, code)| Some((column, Keep::set([code?]))))
        .collect();
    keeps.extend(probe.keeps.iter().cloned());
    admitted(&row_list(store).await, &keeps)
        .into_iter()
        .collect()
}

/// A keep on a slot the pattern binds holds one code over the run: it keeps
/// the run's rows as they are, or none, decided by the code alone. Every
/// keep holds a predicate and leaves one out, so the column's bounds settle
/// none of them first.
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
        let other = all.iter().map(|row| row[1]).find(|&q| q != p).unwrap();
        let probe = Probe::from(CodePattern::new(Some(s), Some(p), None, None));
        let unkept = probe_rows(store, &probe).await;
        assert!(unkept.len() > 1, "{residency}: a run of several rows");
        for (keep, admits) in [
            (Keep::set([p]), true),
            (Keep::range(p..p + 1), true),
            (Keep::range(other..other + 1), false),
            (Keep::set([other]), false),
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
/// narrows the run by binary search: a range, a set of one code, or a set
/// of consecutive codes (the range it fills), is applied whole, so a count
/// reads no row; the rows are the unkept probe's rows it admits, in their
/// order, window for window.
#[tokio::test]
async fn sorted_keeps_narrow_the_run_by_search() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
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
            // Two consecutive predicate codes, and two consecutive subjects'.
            let (preds, subjects) = (slot_codes(&all, 1), slot_codes(&all, 0));
            let mid = subjects.len() / 2;
            assert_eq!(preds[2], preds[1] + 1, "{residency}: predicates");
            assert_eq!(
                subjects[mid + 1],
                subjects[mid] + 1,
                "{residency}: subjects"
            );
            let subject = CodePattern::new(Some(s), None, None, None);
            let mut cases = vec![
                // The quad table's run of `s`, sorted by `p`.
                (subject, QuadColumn::P, Keep::range(p..p + 1)),
                (subject, QuadColumn::P, Keep::range(first_p + 1..past)),
                (subject, QuadColumn::P, Keep::set([p])),
                (subject, QuadColumn::P, Keep::set([preds[2], preds[1]])),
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
                cases.push((
                    CodePattern::new(None, None, Some(o), None),
                    QuadColumn::S,
                    Keep::set([subjects[mid], subjects[mid + 1]]),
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

/// The consecutive-set bench's read (`probe_keep_consecutive_count` in
/// `benches/benchmark.rs`) reads no row, the path the bench means to time,
/// which it cannot see: over the hub benches' store by copy, `? <link> ? ?`
/// kept to the set of 100 consecutive objects counts its 1,600 rows from
/// the predicate's run in `index:posg` by the two searches of the range the
/// set fills, where as many objects with gaps between them are tested on
/// the rows between their ends.
#[tokio::test]
async fn the_consecutive_set_bench_reads_no_row() {
    if !locate_enabled() {
        return;
    }
    let quads = other_order::bench_hub_quads();
    let copy = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, copy).await;
    for (residency, store) in &stores {
        let link = code_of(store, "<http://example.org/hubs/link>").await;
        let lo = code_of(store, "<http://example.org/hubs/o1000>").await;
        let hi = code_of(store, "<http://example.org/hubs/o1100>").await;
        assert_eq!(hi - lo, 100, "{residency}: 100 objects' codes");
        let probe = Probe::from(CodePattern::new(None, Some(link), None, None));
        for (shape, keep, reads) in [
            ("consecutive", Keep::set(lo..hi), false),
            ("gapped", Keep::set((lo..lo + 200).step_by(2)), true),
        ] {
            let what = format!("{residency}, {shape}");
            let kept = probe.clone().keep(QuadColumn::O, keep);
            let rec = Recorder::start();
            assert_eq!(
                store.count_probe(&kept).await.unwrap(),
                1_600,
                "{what}: count"
            );
            assert_eq!(rec.count(&Event::ProbeLocated), 1, "{what}: the run");
            let read = rec.count_where(|event| matches!(event, Event::LocatedBlock(_)));
            assert_eq!(read > 0, reads, "{what}: rows read");
        }
    }
}

/// Several ranges on the slot a located run sorts narrow the run to their
/// span, from the first range's first code to the last one's end, by two
/// searches, and are tested on its rows; past the rows the general match's
/// searches cost, two a range at 64 rows of the test each, the run declines
/// them for that match, which finds each range's rows. Over the hub
/// benches' store, two ranges of three objects cost 256 rows: on `<hub03>
/// <link> ? ?`'s run of the quad table, a row an object, a span of 256
/// objects is tested and one of 257 declined; on `? <link> ? ?`'s run of
/// `index:posg`, 16 rows an object, a span of 16 objects is tested and one
/// of 17 declined.
#[tokio::test]
async fn several_ranges_narrow_a_sorted_run_to_their_span_or_decline_it() {
    if !locate_enabled() {
        return;
    }
    let quads = other_order::bench_hub_quads();
    let copy = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, copy).await;
    for (residency, store) in &stores {
        let link = code_of(store, "<http://example.org/hubs/link>").await;
        let hub = code_of(store, "<http://example.org/hubs/hub03>").await;
        let lo = code_of(store, "<http://example.org/hubs/o1000>").await;
        let hi = code_of(store, "<http://example.org/hubs/o1300>").await;
        assert_eq!(hi - lo, 300, "{residency}: the objects' codes");
        // (the pattern, the rows it holds an object, the widest span tested)
        let runs = [
            (CodePattern::new(Some(hub), Some(link), None, None), 1, 256),
            (CodePattern::new(None, Some(link), None, None), 16, 16),
        ];
        for (pattern, rows, widest) in runs {
            for (span, located) in [(widest, true), (widest + 1, false)] {
                let what = format!("{residency}: {pattern:?}, a span of {span} objects");
                let keep = Keep::ranges([lo..lo + 3, lo + span - 3..lo + span]);
                assert!(matches!(keep, Keep::Ranges(_)), "{what}: {keep:?}");
                let kept = Probe::from(pattern).keep(QuadColumn::O, keep);
                assert_located_or_declined(store, &kept, located, &what).await;
                if !located {
                    continue;
                }
                let rec = Recorder::start();
                assert_eq!(
                    probe_rows(store, &kept).await.len() as u64,
                    6 * rows,
                    "{what}: rows"
                );
                assert_eq!(
                    rec.count(&Event::LocatedKeepSearched),
                    1,
                    "{what}: searched"
                );
                assert_eq!(
                    rec.count(&Event::LocatedKeepTested(span * rows)),
                    1,
                    "{what}: the span's rows tested"
                );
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
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    if !locate_enabled() {
        return;
    }
    let quads = keep_quads();
    for indexes in [vec![], vec![IndexType::SecondaryByReference]] {
        let reference = !indexes.is_empty();
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
        for (residency, store) in &stores {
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
                // `index:ref-o`'s of `o`: keeps off the subject, which the
                // general match searches in a reference run's quad-table
                // order and the run declines past a few rows a search.
                cases.push((
                    CodePattern::new(None, Some(p), None, None),
                    vec![(QuadColumn::O, two_objects.clone())],
                ));
                cases.push((
                    CodePattern::new(None, Some(p), None, Some(g)),
                    vec![(QuadColumn::O, Keep::range(objects[1]..objects[4]))],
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

/// A tree of `nodes` nodes, five children a node, in the default graph:
/// node `i` past the root is `<n{i}> <sub> <n{(i - 1) / 5}>`, and every node
/// has a label (a literal) and the type `<Node>`. On a store indexed by
/// reference, `sub`'s run in `index:ref-p` holds every child; in
/// `index:ref-o`, a parent's run holds its children's rows of `sub` alone,
/// `<Node>`'s a row per node, and a label's its node's one row of `label`.
fn tree_quads(nodes: usize) -> Vec<Quad> {
    let node = |i: usize| iri(&format!("n{i:04}"));
    let mut quads = Vec::with_capacity(3 * nodes);
    for i in 0..nodes {
        let subject = NamedOrBlankNode::NamedNode(node(i));
        if i > 0 {
            let parent = Term::NamedNode(node((i - 1) / 5));
            quads.push(Quad::new(
                subject.clone(),
                iri("sub"),
                parent,
                GraphName::DefaultGraph,
            ));
        }
        let label = plain_literal(&format!("n{i}"));
        quads.push(Quad::new(
            subject.clone(),
            iri("label"),
            label,
            GraphName::DefaultGraph,
        ));
        let node_type = Term::NamedNode(iri("Node"));
        quads.push(Quad::new(
            subject,
            iri("type"),
            node_type,
            GraphName::DefaultGraph,
        ));
    }
    quads
}

/// The code of the term spelled `spelling` in `store`'s dictionary.
async fn code_of(store: &VortexRdfStore, spelling: &str) -> TermCode {
    let dict = store.dict_reader().unwrap();
    dict.encode(spelling).await.unwrap().expect(spelling)
}

/// `pattern`'s probe with `keeps`.
fn kept(pattern: CodePattern, keeps: &[(QuadColumn, Keep)]) -> Probe {
    keeps
        .iter()
        .fold(Probe::from(pattern), |probe, (column, keep)| {
            probe.keep(*column, keep.clone())
        })
}

/// The rows of `pattern`'s unkept probe that `keeps` admit, in their order.
async fn brute(
    store: &VortexRdfStore,
    pattern: CodePattern,
    keeps: &[(QuadColumn, Keep)],
) -> Vec<[TermCode; 4]> {
    admitted(&probe_rows(store, &Probe::from(pattern)).await, keeps)
}

/// A probe's rows and count, against the general match's, and that the
/// located run answered both (`located`) or declined both for the general
/// match.
async fn assert_located_or_declined(
    store: &VortexRdfStore,
    probe: &Probe,
    located: bool,
    what: &str,
) {
    let want = general_rows(store, probe).await;
    assert!(!want.is_empty(), "{what}: the keeps keep a row");
    let rec = Recorder::start();
    let got = probe_rows(store, probe).await;
    assert_eq!(got.len(), want.len(), "{what}: rows");
    assert_eq!(got.into_iter().collect::<BTreeSet<_>>(), want, "{what}");
    assert_eq!(
        store.count_probe(probe).await.unwrap(),
        want.len(),
        "{what}: count"
    );
    let runs = rec.count(&Event::ProbeLocated);
    let declined = rec.count(&Event::LocatedKeepDeclined);
    match located {
        true => assert_eq!((runs, declined), (2, 0), "{what}: located"),
        false => assert_eq!((runs, declined), (0, 2), "{what}: declined"),
    }
}

/// A keep the general match looks up declines the run for it while the
/// lookups cost less than the run's test, here each costing 4 of its rows
/// (`SEARCHED_TEST_ROWS` and `LOCATED_TEST_ROWS` forced): one on the slot
/// the run sorts, searched (a set code by code, a range by its bounds), and
/// a set of subjects, located in the subject-sorted base. A keep with no
/// more rows per lookup, and any other keep, is tested on the run. Over the
/// quad table, `s`'s 12 rows, sorted by `p`, decline the span of its first
/// and last predicates (two codes, all 12 rows) and test that of its first
/// two (8 rows), and test a graph or an object set of one code. Over `p`'s
/// 160 rows, a set of 39 of its 40 subjects declines while all 40 are
/// tested, in the reference index's `ref-p` run (in the quad table's order,
/// sorted by `s`, where a subject is searched) and in the copy index's
/// `posg` run (sorted by `o`, where a subject is located, 39 for less than
/// the general match's pass over its view). A range of subjects declines
/// neither run: it is tested on the `posg` run, which the general match
/// does not look up, too short to move to the quad table's rows of it, and
/// the `ref-p` run is cut to the positions listing those rows; an object
/// set of one code is searched whole on the `posg` run and tested on the
/// `ref-p` run.
#[tokio::test]
async fn keeps_the_general_match_looks_up_decline_the_run() {
    use crate::store::test_hooks::ForcedLookupTestRows;

    if !locate_enabled() {
        return;
    }
    let _lookup = ForcedLookupTestRows::set(4);
    let quads = keep_quads();
    for indexes in [
        vec![],
        vec![IndexType::SecondaryByCopy],
        vec![IndexType::SecondaryByReference],
    ] {
        let indexed = !indexes.is_empty();
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
        for (residency, store) in &stores {
            let all = row_list(store).await;
            let [s, p, o, g] = all[all.len() / 2];
            let (subjects, preds) = (slot_codes(&all, 0), slot_codes(&all, 1));
            let subject = CodePattern::new(Some(s), None, None, None);
            let mut cases = vec![
                (
                    subject,
                    (QuadColumn::P, Keep::set([preds[0], preds[2]])),
                    false,
                ),
                (
                    subject,
                    (QuadColumn::P, Keep::set([preds[0], preds[1]])),
                    true,
                ),
                (subject, (QuadColumn::G, Keep::set([g])), true),
                (subject, (QuadColumn::O, Keep::set([o])), true),
            ];
            if indexed {
                let predicate = CodePattern::new(None, Some(p), None, None);
                let some = Keep::set(subjects[1..].iter().copied());
                let every = Keep::set(subjects.iter().copied());
                let between = Keep::range(subjects[1]..subjects[39]);
                cases.push((predicate, (QuadColumn::S, some), false));
                cases.push((predicate, (QuadColumn::S, every), true));
                cases.push((predicate, (QuadColumn::S, between), true));
                cases.push((predicate, (QuadColumn::O, Keep::set([o])), true));
            }
            for (pattern, keep, located) in cases {
                let what = format!("{residency}: {pattern:?}, keep {keep:?}");
                let probe = Probe {
                    keeps: vec![keep],
                    ..Probe::from(pattern)
                };
                assert_located_or_declined(store, &probe, located, &what).await;
            }
        }
    }
}

/// Several ranges of subjects decline a reference run as a set of subjects
/// does, weighed as the codes the general match searches them by in the
/// base, two a range: over `p`'s 160 rows in `index:ref-p`, a search forced
/// to cost 16 rows of the run's test, four ranges cost 128 and decline, and
/// five cost 160 and are tested. On the copy index's `posg` run, where the
/// general match passes several ranges of subjects, both are tested.
#[tokio::test]
async fn several_subject_ranges_decline_a_reference_run_as_their_searches_cost() {
    use crate::store::test_hooks::ForcedLookupTestRows;

    if !locate_enabled() {
        return;
    }
    let _lookup = ForcedLookupTestRows::set(16);
    let quads = keep_quads();
    for (index, declines) in [
        (IndexType::SecondaryByReference, true),
        (IndexType::SecondaryByCopy, false),
    ] {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![index]).await;
        for (residency, store) in &stores {
            let all = row_list(store).await;
            let p = all[all.len() / 2][1];
            let first = slot_codes(&all, 0)[0];
            let predicate = CodePattern::new(None, Some(p), None, None);
            for (ranges, located) in [(4, !declines), (5, true)] {
                let what = format!("{index:?}, {residency}: {ranges} ranges of subjects");
                // One range of three subjects, then one of each third subject.
                let codes = (1..ranges).map(|i| first + 3 * i + 2..first + 3 * i + 3);
                let keep = Keep::ranges(std::iter::once(first..first + 3).chain(codes));
                let Keep::Ranges(kept) = &keep else {
                    panic!("{what}: {keep:?}");
                };
                assert_eq!(kept.iter().len(), ranges as usize, "{what}: {keep:?}");
                let probe = Probe::from(predicate).keep(QuadColumn::S, keep);
                assert_located_or_declined(store, &probe, located, &what).await;
            }
        }
    }
}

/// On a copy index's run, whose view the general match serves, a keep
/// declines only while that match looks it up rather than passing over the
/// view (`cheaper_than_pass`), which costs more than the run's test. Over
/// `sub`'s 9,999 rows in `index:posg`, sorted by parent, it searches 142
/// parents spread over the run, or locates 142 subjects, but passes over
/// 143 (128 rows of the pass a code or a subject, against the view's rows
/// and 8,192 more); the run declines the first of each and tests the
/// second. A lookup is forced to cost one row of the run's
/// test (`SEARCHED_TEST_ROWS` and `LOCATED_TEST_ROWS`), so that rule alone
/// decides.
#[tokio::test]
async fn keeps_the_general_match_passes_stay_on_a_copy_run() {
    use crate::store::test_hooks::ForcedLookupTestRows;

    if !locate_enabled() {
        return;
    }
    let _lookup = ForcedLookupTestRows::set(1);
    let quads = tree_quads(10_000);
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let mut nodes = Vec::new();
        for i in 0..2_000 {
            nodes.push(code_of(store, &format!("<http://example.org/n{i:04}>")).await);
        }
        let parents = |count: usize| {
            (0..count)
                .map(|i| nodes[i * 2_000 / count])
                .collect::<Vec<_>>()
        };
        let probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
        for (column, codes, located) in [
            (QuadColumn::O, parents(142), false),
            (QuadColumn::O, parents(143), true),
            (QuadColumn::S, nodes[1..143].to_vec(), false),
            (QuadColumn::S, nodes[1..144].to_vec(), true),
        ] {
            let what = format!("{residency}: {} codes on {column:?}", codes.len());
            let kept = probe.clone().keep(column, Keep::set(codes));
            assert_located_or_declined(store, &kept, located, &what).await;
        }
    }
}

/// A subject set a probe's copy run declines for the general match is
/// located there in the subject-sorted base, and read in base order, the
/// same on every call. Over `p2`'s 2,857 rows of `modular_quads(20_000, 7,
/// 11)` in `index:posg`, sorted by object, 4 subjects cost 256 rows of the
/// run's test (64 a subject): the run declines them, the general match
/// locates their 4 rows, whose objects run against their subjects' order,
/// and reads them in base order.
#[tokio::test]
async fn declined_subject_sets_read_in_base_order() {
    if !locate_enabled() {
        return;
    }
    let quads = modular_quads(20_000, 7, 11);
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let p2 = code_of(store, "<http://example.org/p2>").await;
        let mut subjects = Vec::new();
        for row in [2, 9, 16, 23] {
            subjects.push(code_of(store, &format!("<http://example.org/s{row:02}>")).await);
        }
        let keep = Keep::set(subjects);
        let probe = Probe::from(CodePattern::new(None, Some(p2), None, None))
            .keep(QuadColumn::S, keep.clone());
        let keeps = [(QuadColumn::P, Keep::set([p2])), (QuadColumn::S, keep)];
        let want = admitted(&row_list(store).await, &keeps);
        assert_eq!(want.len(), 4, "{residency}: one row a subject");
        assert_ne!(want, posg(want.clone()), "{residency}: the orders differ");
        let rec = Recorder::start();
        assert_eq!(
            probe_rows(store, &probe).await,
            want,
            "{residency}: base order"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepDeclined),
            1,
            "{residency}: declined"
        );
        let located = rec.picked(|e| match e {
            Event::SubjectsLocated(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(located, vec![4], "{residency}: located");
        assert_eq!(probe_rows(store, &probe).await, want, "{residency}: again");
    }
}

/// A keep left to test declines a run longer than a checked run is read
/// row by row (`GAP_ROWS`, here forced to 8), as a run whose keeps are
/// tested reads every row its checks keep to count them: `s`'s 12 rows
/// decline a graph keep, while `(s, p)`'s 4 test it, and so do `s`'s
/// narrowed to one predicate's 4 by a keep beside it.
#[tokio::test]
async fn runs_longer_than_the_gap_rows_decline_tested_keeps() {
    use crate::store::test_hooks::ForcedGapRows;

    if !locate_enabled() {
        return;
    }
    let _gap = ForcedGapRows::set(8);
    let quads = keep_quads();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![]).await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let [s, p, _, g] = all[all.len() / 2];
        let subject = CodePattern::new(Some(s), None, None, None);
        let on_g = (QuadColumn::G, Keep::set([g]));
        for (pattern, keeps, tested) in [
            (subject, vec![on_g.clone()], false),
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
            assert_located_or_declined(store, &probe, tested, &what).await;
        }
    }
}

/// A run longer than a checked run is read row by row declines before its
/// keeps' lookups are weighed: `s`'s 12 rows, sorted by `p`, narrowed to the
/// span of their first and last predicates and left to test that set, ask
/// the planner the run's length and then the decline, both answered by the
/// pass, within the gap rows; past them (forced to 8), only the length,
/// which declines, and the general match counts the same rows.
#[tokio::test]
async fn a_run_past_the_gap_rows_asks_no_decline_question() {
    use crate::store::query::planner::Pick;
    use crate::store::test_hooks::ForcedGapRows;

    if !locate_enabled() {
        return;
    }
    let quads = keep_quads();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![]).await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let s = all[all.len() / 2][0];
        let predicates: Vec<TermCode> = all
            .iter()
            .filter(|row| row[0] == s)
            .map(|row| row[1])
            .collect();
        assert_eq!(predicates.len(), 12, "{residency}: s's rows");
        let first = *predicates.iter().min().unwrap();
        let last = *predicates.iter().max().unwrap();
        let probe = Probe::from(CodePattern::new(Some(s), None, None, None))
            .keep(QuadColumn::P, Keep::set([first, last]));
        let rec = Recorder::start();
        let count = store.count_probe(&probe).await.unwrap();
        let planned = rec.planned();
        assert!(
            planned.contains(&("RunLength", Pick::Pass)),
            "{residency}: within the gap rows: {planned:?}"
        );
        assert!(
            planned.contains(&("RunDecline", Pick::Pass)),
            "{residency}: tested: {planned:?}"
        );
        drop(rec);
        let _gap = ForcedGapRows::set(8);
        let rec = Recorder::start();
        let past = store.count_probe(&probe).await.unwrap();
        let planned = rec.planned();
        assert!(
            planned.contains(&("RunLength", Pick::Lookup)),
            "{residency}: past the gap rows: {planned:?}"
        );
        assert!(
            !planned.iter().any(|(kind, _)| *kind == "RunDecline"),
            "{residency}: no decline asked: {planned:?}"
        );
        assert_eq!(past, count, "{residency}: count");
        assert_eq!(
            past,
            general_rows(store, &probe).await.len(),
            "{residency}: the general match's count"
        );
    }
}

/// The keeps a probe of `row`'s slots may carry, for the general match to
/// answer alike: on each slot, bound or free, a range of the row's own
/// code, one of every code past it, a set of its code alone and one of it
/// and `other`'s, the empty set, and several ranges, holding the row's code
/// and around it; and two at once, on the first and last slots.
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
            Keep::ranges([code..code + 3, code + 5..past]),
            Keep::ranges([0..code, code + 1..code + 4]),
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
    for indexes in index_sets() {
        assert_keeps_answer_as_the_general_match(indexes).await;
    }
}

/// [`keeps_answer_as_the_general_match`] under `indexes`: the number of
/// reads that listed a keep.
async fn assert_keeps_answer_as_the_general_match(indexes: Indexes) -> usize {
    let quads = keep_quads();
    let mut listed = 0;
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
                    listed += rec.count_where(|event| matches!(event, Event::LocatedKeepListed(_)));
                }
            }
        }
    }
    listed
}
