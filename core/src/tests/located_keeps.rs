//! A probe's keeps on the located run of its pattern: a keep on a slot the
//! pattern binds keeps the run or nothing, by the bound code alone; one on
//! the slot the run sorts narrows it by binary search; a set on the other
//! reference slot of a reference run is read from its codes' own runs in
//! that slot's index, where they cost less than the test; any other is
//! tested on the run's rows, unless the general match looks a set up for
//! less, or the run is longer than one read row by row, where the general
//! match takes the probe; a term probe with keeps reads the run its codes
//! would; and every probe with keeps answers the rows and count the general
//! match answers for it, in every residency and under every index set.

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

/// A set keep on the other reference slot of a reference run (`o` of
/// `index:ref-p`'s run, `p` of `index:ref-o`'s) is read from its codes' own
/// runs in that slot's index, merged by row id and checked by id against
/// the pattern, wherever they answer (their costs forced to nothing): its
/// rows are the unkept probe's rows it admits, in their order, window for
/// window and chunk for chunk, and its count counts them. A keep beside it
/// is tested on the rows it lists, a second set on its slot too, a pinned
/// one leaves it to list, and an empty one leaves no row, listing nothing;
/// a code no row holds lists none.
#[tokio::test]
async fn set_keeps_on_reference_runs_list_their_codes() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    let quads = keep_quads();
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let past = store.dict_reader().unwrap().len() as TermCode + 3;
        let all = row_list(store).await;
        let [_, p, o, g] = all[all.len() / 2];
        let (preds, objects, graphs) = (
            slot_codes(&all, 1),
            slot_codes(&all, 2),
            slot_codes(&all, 3),
        );
        let two_objects = (QuadColumn::O, Keep::set([objects[1], objects[4]]));
        let predicate = CodePattern::new(None, Some(p), None, None);
        let cases = [
            // `index:ref-p`'s run of `p`, alone and checked on `g`.
            (predicate, vec![two_objects.clone()], false),
            (
                CodePattern::new(None, Some(p), None, Some(g)),
                vec![two_objects.clone()],
                false,
            ),
            // `index:ref-o`'s run of `o`, two predicates kept.
            (
                CodePattern::new(None, None, Some(o), None),
                vec![(QuadColumn::P, Keep::set([preds[0], preds[2]]))],
                false,
            ),
            // A keep left to test beside the listed one.
            (
                predicate,
                vec![
                    (QuadColumn::G, Keep::range(graphs[1]..graphs[3])),
                    two_objects.clone(),
                ],
                true,
            ),
            // Two sets on one slot: the first listed, the second tested on
            // the rows it lists.
            (
                predicate,
                vec![
                    two_objects.clone(),
                    (QuadColumn::O, Keep::set([objects[4], objects[5]])),
                ],
                true,
            ),
            // A pinned keep beside the listed one.
            (
                predicate,
                vec![(QuadColumn::P, Keep::set([p])), two_objects.clone()],
                false,
            ),
            // A code past the dictionary beside one the run holds.
            (
                predicate,
                vec![(QuadColumn::O, Keep::set([objects[1], past]))],
                false,
            ),
        ];
        for (pattern, keeps, tested) in cases {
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
                count(|event| matches!(event, Event::LocatedKeepListed(_))),
                1,
                "{what}: listed"
            );
            assert_eq!(
                count(|event| matches!(event, Event::LocatedKeepTested(_))),
                usize::from(tested),
                "{what}: tested"
            );
            let empty = kept.keep(QuadColumn::O, Keep::set([]));
            let mut rec = Recorder::start();
            assert!(probe_rows(store, &empty).await.is_empty(), "{what}: empty");
            assert!(
                !rec.take()
                    .iter()
                    .any(|event| matches!(event, Event::LocatedKeepListed(_))),
                "{what}: an empty keep lists nothing"
            );
            assert_eq!(store.count_probe(&empty).await.unwrap(), 0, "{what}");
        }
    }
}

/// A hub subject `<h>` with 101 quads, `<h> <q{i}> "x"` for `i` below 5,
/// `<h> <q{i}> "y{i}"` past them and `<h> <q0> "z"`, beside `<a> <q0> "x"`,
/// `<a> <q2> "x"` and `<b> <q2> "x"`, in the default graph: `"x"`'s run in
/// `index:ref-o` (8 rows) is shorter than `<h>`'s, and `<q0>`'s and
/// `<q2>`'s runs in `index:ref-p` list rows of other subjects and of
/// another object.
fn hub_quads() -> Vec<Quad> {
    let ex = |name: &str| format!("http://example.org/{name}");
    let mut quads: Vec<Quad> = (0..100)
        .map(|i| {
            let object = if i < 5 {
                "x".to_owned()
            } else {
                format!("y{i}")
            };
            make_quad(
                &ex("h"),
                &ex(&format!("q{i}")),
                &object,
                GraphName::DefaultGraph,
            )
        })
        .collect();
    for (s, p, o) in [
        ("h", "q0", "z"),
        ("a", "q0", "x"),
        ("a", "q2", "x"),
        ("b", "q2", "x"),
    ] {
        quads.push(make_quad(&ex(s), &ex(p), o, GraphName::DefaultGraph));
    }
    quads
}

/// A listed run checks every slot its pattern binds by id: on
/// `(<h> ? "x" ?)`, `"x"`'s run in `index:ref-o` answers in place of the
/// hub's 101 rows, its subject checked by id, and a set of `<q0>` and
/// `<q2>` listed from `index:ref-p` (its costs forced to nothing) keeps the
/// hub's two rows of them with `"x"`: not the other subjects' (the
/// subject's check) nor the hub's of `"z"` (the key's, against the run's
/// own rows).
#[tokio::test]
async fn listed_runs_check_every_bound_slot_by_id() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    let quads = hub_quads();
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let hub = code_of(store, "<http://example.org/h>").await;
        let x = code_of(store, "\"x\"").await;
        let q0 = code_of(store, "<http://example.org/q0>").await;
        let q2 = code_of(store, "<http://example.org/q2>").await;
        let probe = Probe::from(CodePattern::new(Some(hub), None, Some(x), None));
        let unkept = probe_rows(store, &probe).await;
        assert_eq!(unkept.len(), 5, "{residency}: the hub's rows of \"x\"");
        let kept = probe.keep(QuadColumn::P, Keep::set([q0, q2]));
        let want = admitted(&unkept, &kept.keeps);
        assert_eq!(want.len(), 2, "{residency}: the hub's rows of q0 and q2");
        let what = format!("{residency}: (h ? x ?) kept to q0 and q2");
        let first = assert_kept_reads(store, &kept, &want, &what).await;
        assert_eq!(
            first
                .iter()
                .filter(|event| matches!(event, Event::LocatedKeepListed(6)))
                .count(),
            1,
            "{what}: the six rows q0 and q2 list, listed: {first:?}"
        );
    }
}

/// Asserts that `kept`'s rows and count are `want`, the unkept probe's
/// rows it admits in their order, and that each read listed its set
/// (`listed`) or tested it after `searches` searches of `index:ref-o`.
async fn assert_listing(
    store: &VortexRdfStore,
    kept: &Probe,
    want: &[[TermCode; 4]],
    (listed, searches): (bool, usize),
    what: &str,
) {
    let rec = Recorder::start();
    assert_eq!(probe_rows(store, kept).await, want, "{what}: rows");
    assert_eq!(
        store.count_probe(kept).await.unwrap(),
        want.len(),
        "{what}: count"
    );
    let (lists, tests) = (
        rec.count_where(|event| matches!(event, Event::LocatedKeepListed(_))),
        rec.count_where(|event| matches!(event, Event::LocatedKeepTested(_))),
    );
    match listed {
        true => assert_eq!((lists, tests), (2, 0), "{what}: listed"),
        false => assert_eq!((lists, tests), (0, 2), "{what}: tested"),
    }
    assert_eq!(
        rec.count(&Event::ReferenceSearched { slot: 2 }),
        2 * searches,
        "{what}: searches, two reads"
    );
}

/// A listing is weighed against the run's test, its costs forced as
/// `(per code, per row listed)`, before any search and after each: on the
/// tree's run of `sub` (399 rows), parents' runs of five rows list while
/// their codes and rows cost less than the run's rows, and are tested past
/// that; `<Node>`'s run (a row per node) stops the listing at its search,
/// whatever the code beside it; a label's run (one row, of `label`) lists a
/// row the run's pattern leaves out.
#[tokio::test]
async fn listing_weighs_its_codes_and_rows_against_the_test() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(400);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let mut parents = Vec::new();
        for i in 1..=4 {
            parents.push(code_of(store, &format!("<http://example.org/n{i:04}>")).await);
        }
        let node = code_of(store, "<http://example.org/Node>").await;
        let label = code_of(store, "\"n3\"").await;
        let probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
        let unkept = probe_rows(store, &probe).await;
        assert_eq!(unkept.len(), 399, "{residency}: sub's run");
        for (costs, objects, outcome) in [
            // 2 × 100 + 10 × 1 = 210 rows of the test, against 399.
            ((100, 1), parents[..2].to_vec(), (true, 2)),
            // 4 × 100 = 400, before any search.
            ((100, 1), parents.clone(), (false, 0)),
            // 4 × 60 + 20 × 8 = 400, at the fourth parent's search.
            ((60, 8), parents.clone(), (false, 4)),
            // 400 rows listed for `<Node>` alone.
            ((0, 1), vec![node], (false, 1)),
            // `<Node>` ranks first, and its search ends the listing.
            ((0, 1), vec![parents[0], node], (false, 1)),
            ((0, 1), vec![label], (true, 1)),
        ] {
            let what = format!("{residency}: costs {costs:?}, objects {objects:?}");
            let _costs = ForcedListingTestRows::set(costs);
            let kept = probe.clone().keep(QuadColumn::O, Keep::set(objects));
            let want = admitted(&unkept, &kept.keeps);
            assert_listing(store, &kept, &want, outcome, &what).await;
        }
    }
}

/// `<p>`'s run of 1,000 quads: 50 of object `<a>`, one each of `<b00>` to
/// `<b31>`, and 918 of `<z>`, every subject its own.
fn projection_quads() -> Vec<Quad> {
    let objects = std::iter::repeat_n("a".to_owned(), 50)
        .chain((0..32).map(|j| format!("b{j:02}")))
        .chain(std::iter::repeat_n("z".to_owned(), 918));
    objects
        .enumerate()
        .map(|(i, object)| {
            Quad::new(
                NamedOrBlankNode::NamedNode(iri(&format!("s{i:04}"))),
                iri("p"),
                Term::NamedNode(iri(&object)),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// From its sixteenth search on, a listing takes the codes not yet searched
/// to list as many rows each as those searched did. Before it, a long run
/// among the first codes leaves the listing to the rows every code lists:
/// `<a>`'s fifty rows beside nine one-row codes, 59 × 4 = 236 rows of the
/// test against `<p>`'s 1,000 ([`projection_quads`]), list. From it, a set
/// too long to list ends at that search: 32 one-row codes at 40 rows a row,
/// 1,280, end at the sixteenth, not the twenty-fifth, where the rows listed
/// alone would.
#[tokio::test]
async fn listing_projects_its_rows_from_the_sixteenth_search() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let quads = projection_quads();
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let p = code_of(store, "<http://example.org/p>").await;
        let a = code_of(store, "<http://example.org/a>").await;
        let mut ones = Vec::new();
        for j in 0..32 {
            ones.push(code_of(store, &format!("<http://example.org/b{j:02}>")).await);
        }
        assert!(a < ones[0], "{residency}: `<a>` is searched first");
        let probe = Probe::from(CodePattern::new(None, Some(p), None, None));
        let unkept = probe_rows(store, &probe).await;
        assert_eq!(unkept.len(), 1_000, "{residency}: `<p>`'s run");
        let first = std::iter::once(a)
            .chain(ones[..9].iter().copied())
            .collect();
        for (costs, objects, outcome) in [
            ((0, 4), first, (true, 10)),
            ((0, 40), ones.clone(), (false, 16)),
        ] {
            let what = format!("{residency}: costs {costs:?}, objects {objects:?}");
            let _costs = ForcedListingTestRows::set(costs);
            let kept = probe.clone().keep(QuadColumn::O, Keep::set(objects));
            let want = admitted(&unkept, &kept.keeps);
            assert_listing(store, &kept, &want, outcome, &what).await;
        }
    }
}

/// A window weighs the listing against the test of the rows it reaches:
/// the test stops at the window's last kept row, having read at least the
/// run's first block (4,096 rows). 48 parents of `sub`'s 9,999 rows, 240
/// rows between them, list for 48 × 100 + 240 × 1 = 5,040 rows of the
/// test: a read of every kept row takes the listing, windowed or not; a
/// window of one row, which the first block holds, is tested before any
/// search, and one of 60 rows at the sixteenth search, whose 80 rows show
/// the 240 the codes list, which put the window's last near row 2,500.
#[tokio::test]
async fn listing_weighs_the_rows_a_window_reaches() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((100, 1));
    let quads = tree_quads(10_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let mut parents = Vec::new();
        for i in 0..48 {
            let spelling = format!("<http://example.org/n{:04}>", i * 41);
            parents.push(code_of(store, &spelling).await);
        }
        let probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
        let unkept = probe_rows(store, &probe).await;
        assert_eq!(unkept.len(), 9_999, "{residency}: sub's run");
        let kept = probe.keep(QuadColumn::O, Keep::set(parents));
        let every = admitted(&unkept, &kept.keeps);
        assert_eq!(every.len(), 240, "{residency}: five children a parent");
        for (limit, outcome) in [
            (None, (true, 48)),
            (Some(240), (true, 48)),
            (Some(1), (false, 0)),
            (Some(60), (false, 16)),
        ] {
            let what = format!("{residency}: limit {limit:?}");
            let windowed = kept.clone().window(0, limit);
            let want = &every[..limit.unwrap_or(every.len())];
            assert_listing(store, &windowed, want, outcome, &what).await;
        }
    }
}

/// Which path answers a probe never depends on its window, so every window
/// of it comes in the same order: a run the general match takes unlisted
/// declines for a short window, which passes the listing up, and so for
/// the whole read, which would list. Over `sub`'s 9,999 rows, kept to the
/// 48 parents' 240, the run declines past 1,000 gap rows, and beside a set
/// of 100 subjects, which the general match searches for less than the
/// run's test.
#[tokio::test]
async fn the_window_never_chooses_the_path() {
    use crate::store::test_hooks::{ForcedGapRows, ForcedListingTestRows};

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((100, 1));
    let quads = tree_quads(10_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let (mut parents, mut subjects) = (Vec::new(), Vec::new());
        for i in 0..48 {
            let spelling = format!("<http://example.org/n{:04}>", i * 41);
            parents.push(code_of(store, &spelling).await);
        }
        for i in 1..=100 {
            let spelling = format!("<http://example.org/n{i:04}>");
            subjects.push(code_of(store, &spelling).await);
        }
        let kept = Probe::from(CodePattern::new(None, Some(sub), None, None))
            .keep(QuadColumn::O, Keep::set(parents));
        let beside = kept.clone().keep(QuadColumn::S, Keep::set(subjects));
        for (probe, gap, rows) in [(kept, Some(1_000), 240), (beside, None, 5)] {
            let _gap = gap.map(ForcedGapRows::set);
            for limit in [None, Some(1)] {
                let what = format!("{residency}: {:?}, limit {limit:?}", probe.keeps);
                let rec = Recorder::start();
                let got = probe_rows(store, &probe.clone().window(0, limit)).await;
                assert_eq!(got.len(), limit.unwrap_or(rows), "{what}: rows");
                let runs = rec.count(&Event::ProbeLocated);
                let declined = rec.count(&Event::LocatedKeepDeclined);
                assert_eq!((runs, declined), (0, 1), "{what}: declined");
            }
        }
    }
}

/// A set built as `Keep::Set` with a code twice lists each of its rows
/// once: the rows and count are the set of the code once's.
#[tokio::test]
async fn a_repeated_code_lists_its_rows_once() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    let quads = tree_quads(400);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let parent = code_of(store, "<http://example.org/n0002>").await;
        let probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
        let once = probe.clone().keep(QuadColumn::O, Keep::set([parent]));
        let twice = probe.keep(
            QuadColumn::O,
            Keep::Set(vortex_buffer::Buffer::from(vec![parent, parent])),
        );
        let want = probe_rows(store, &once).await;
        assert_eq!(want.len(), 5, "{residency}: a parent's children");
        let rec = Recorder::start();
        assert_eq!(probe_rows(store, &twice).await, want, "{residency}: rows");
        assert_eq!(
            store.count_probe(&twice).await.unwrap(),
            5,
            "{residency}: count"
        );
        assert_eq!(
            rec.count_where(|event| matches!(event, Event::LocatedKeepListed(_))),
            2,
            "{residency}: listed"
        );
    }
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
/// tested in the reference index's `ref-p` run (in the quad table's order,
/// sorted by `s`, where a subject is searched); the copy index's `posg` run
/// (sorted by `o`, where a subject is located) tests both, the general
/// match passing over its view rather than locating 39 subjects. A range of
/// subjects is tested on the `posg` run, which the general match does not
/// look up, and declines the `ref-p` run; an object set of one code is
/// searched whole on the `posg` run and tested on the `ref-p` run.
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
        let reference = indexes == [IndexType::SecondaryByReference];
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
                cases.push((predicate, (QuadColumn::S, some), !reference));
                cases.push((predicate, (QuadColumn::S, every), true));
                cases.push((predicate, (QuadColumn::S, between), !reference));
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

/// On a copy index's run, whose view the general match serves, a keep
/// declines only while that match looks it up rather than passing over the
/// view (`cheaper_than_pass`), which costs more than the run's test. Over
/// `sub`'s 9,999 rows in `index:posg`, sorted by parent, it searches 35
/// parents spread over the run but passes over 36 (512 rows of the pass a
/// code, against the view's rows and 8,192 more), and locates 8 subjects but
/// passes over 9 (2,048 a subject); the run declines the first of each
/// and tests the second.
#[tokio::test]
async fn keeps_the_general_match_passes_stay_on_a_copy_run() {
    if !locate_enabled() {
        return;
    }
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
            (QuadColumn::O, parents(35), false),
            (QuadColumn::O, parents(36), true),
            (QuadColumn::S, nodes[1..9].to_vec(), false),
            (QuadColumn::S, nodes[1..10].to_vec(), true),
        ] {
            let what = format!("{residency}: {} codes on {column:?}", codes.len());
            let kept = probe.clone().keep(column, Keep::set(codes));
            assert_located_or_declined(store, &kept, located, &what).await;
        }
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
    for indexes in index_sets() {
        assert_keeps_answer_as_the_general_match(indexes).await;
    }
}

/// So do the keeps a reference run reads from their codes' own runs,
/// wherever those answer (their costs forced to nothing).
#[tokio::test]
async fn listed_keeps_answer_as_the_general_match() {
    use crate::store::test_hooks::ForcedListingTestRows;

    let _costs = ForcedListingTestRows::set((0, 0));
    let indexes = vec![IndexType::SecondaryByReference];
    let listed = assert_keeps_answer_as_the_general_match(indexes).await;
    assert!(!locate_enabled() || listed > 0, "a keep listed");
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
