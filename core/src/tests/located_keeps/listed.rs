//! A set keep on the other reference slot of a reference run, read from
//! its codes' own runs in that slot's index where they cost less than the
//! test: its rows, count, windows and chunks are the test's, every slot its
//! pattern binds checked by id; the listing is weighed against the test of
//! the rows a window reaches, before any search and after each; and the
//! window never chooses between the run and the general match.

use super::*;
use crate::store::test_hooks::ForcedKeepsBound;

mod counts;
mod statistics;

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

/// A set keep's listing merges its codes' runs into row id order by the
/// store's row id sort (`sort_unique_ids`, whose bitmap takes rows spread
/// densely over the base): the first read sorts the rows it lists once, and
/// the keep's rows, windows, chunks and count are the probe's.
#[tokio::test]
async fn a_listings_rows_are_merged_by_the_row_id_sort() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    let quads = keep_quads();
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let (preds, objects) = (slot_codes(&all, 1), slot_codes(&all, 2));
        // `index:ref-p`'s run of `p1`, kept to three objects with gaps
        // between them: their runs list rows spread over the whole base.
        let probe = Probe::from(CodePattern::new(None, Some(preds[1]), None, None));
        let unkept = probe_rows(store, &probe).await;
        let three = Keep::set([objects[0], objects[3], objects[6]]);
        let kept = probe.keep(QuadColumn::O, three);
        let want = admitted(&unkept, &kept.keeps);
        let what = residency.to_string();
        assert!(
            !want.is_empty() && want.len() < unkept.len(),
            "{what}: the keep narrows the run"
        );
        let first = assert_kept_reads(store, &kept, &want, &what).await;
        let listed: Vec<u64> = first
            .iter()
            .filter_map(|event| match event {
                Event::LocatedKeepListed(listed) => Some(*listed),
                _ => None,
            })
            .collect();
        assert_eq!(listed.len(), 1, "{what}: listed");
        let sorted: Vec<u64> = first
            .iter()
            .filter_map(|event| match event {
                Event::RidsSorted(ids) => Some(*ids as u64),
                _ => None,
            })
            .collect();
        assert_eq!(sorted, listed, "{what}: the listed rows, sorted once");
    }
}

/// A range keep on the other reference slot of a reference run is read
/// from that slot's index as a set is, wherever it answers (its costs
/// forced to nothing): as the index's one slice from the range's first code
/// to its end, found by two searches, or, a range of one code, by that
/// code's search. Its rows are the unkept probe's rows it admits, in their
/// order, window for window and chunk for chunk, and its count counts them.
/// A keep beside it is tested on the rows it lists, a second range on its
/// slot too, a pinned one leaves it to list, a range running past the
/// dictionary lists to the index's end, several ranges list a slice each,
/// and an empty or inverted range leaves no row, listing nothing.
#[tokio::test]
async fn range_keeps_on_reference_runs_list_their_slice() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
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
        let four_objects = (QuadColumn::O, Keep::range(objects[1]..objects[5]));
        let predicate = CodePattern::new(None, Some(p), None, None);
        // (pattern, keeps, tested, the listed slot, its index's searches)
        let cases = [
            // `index:ref-p`'s run of `p`, alone and checked on `g`.
            (predicate, vec![four_objects.clone()], false, 2, 2),
            (
                CodePattern::new(None, Some(p), None, Some(g)),
                vec![four_objects.clone()],
                false,
                2,
                2,
            ),
            // `index:ref-o`'s run of `o`, its last two predicates kept by a
            // range running past the dictionary.
            (
                CodePattern::new(None, None, Some(o), None),
                vec![(QuadColumn::P, Keep::range(preds[1]..past))],
                false,
                1,
                2,
            ),
            // A keep left to test beside the listed one.
            (
                predicate,
                vec![
                    (QuadColumn::G, Keep::range(graphs[1]..graphs[3])),
                    four_objects.clone(),
                ],
                true,
                2,
                2,
            ),
            // Two ranges on one slot: the first listed, the second tested
            // on the rows it lists.
            (
                predicate,
                vec![
                    four_objects.clone(),
                    (QuadColumn::O, Keep::range(objects[4]..objects[6])),
                ],
                true,
                2,
                2,
            ),
            // A pinned keep beside the listed one.
            (
                predicate,
                vec![(QuadColumn::P, Keep::range(p..p + 1)), four_objects.clone()],
                false,
                2,
                2,
            ),
            // A range of one code is that code: one search.
            (
                predicate,
                vec![(QuadColumn::O, Keep::range(objects[1]..objects[1] + 1))],
                false,
                2,
                1,
            ),
            // A range running past the dictionary.
            (
                predicate,
                vec![(QuadColumn::O, Keep::range(objects[1]..past))],
                false,
                2,
                2,
            ),
            // Several ranges: a slice each, two searches a slice.
            (
                predicate,
                vec![(
                    QuadColumn::O,
                    Keep::ranges([objects[0]..objects[3], objects[4]..past]),
                )],
                false,
                2,
                4,
            ),
            (
                CodePattern::new(None, Some(p), None, Some(g)),
                vec![(
                    QuadColumn::O,
                    Keep::ranges([objects[0]..objects[3], objects[4]..objects[6]]),
                )],
                false,
                2,
                4,
            ),
        ];
        for (pattern, keeps, tested, slot, searches) in cases {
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
            let count = |pick: &dyn Fn(&Event) -> bool| first.iter().filter(|e| pick(e)).count();
            assert_eq!(
                count(&|event| *event == Event::ProbeLocated),
                1,
                "{what}: the run"
            );
            assert_eq!(
                count(&|event| matches!(event, Event::LocatedKeepListed(_))),
                1,
                "{what}: listed"
            );
            assert_eq!(
                count(&|event| matches!(event, Event::LocatedKeepTested(_))),
                usize::from(tested),
                "{what}: tested"
            );
            assert_eq!(
                count(&|event| *event == Event::ReferenceSearched { slot }),
                searches,
                "{what}: searches"
            );
            for empty in [Keep::set([]), Keep::Range(objects[5], objects[1])] {
                let what = format!("{what}, beside {empty:?}");
                let empty = kept.clone().keep(QuadColumn::O, empty);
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
/// row the run's pattern leaves out. The parents are every other node, as
/// a set of consecutive codes is weighed as the range they fill.
#[tokio::test]
async fn listing_weighs_its_codes_and_rows_against_the_test() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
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
        for i in [1, 3, 5, 7] {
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

/// A range's slice is weighed as a set's codes are, its two searches taken
/// for its codes: on the tree's run of `sub` (399 rows), the range from
/// `n0001` up to `n0005` (four parents, a set of whom costs 400 rows before
/// any search at 100 rows a code) lists its 20 children while its two
/// searches and their rows cost less than the run's rows, and is tested
/// past that, before any search or after both; a range of one code is
/// weighed as that code alone.
#[tokio::test]
async fn a_ranges_slice_weighs_two_searches_and_its_rows() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(400);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let first = code_of(store, "<http://example.org/n0001>").await;
        let second = code_of(store, "<http://example.org/n0002>").await;
        let fifth = code_of(store, "<http://example.org/n0005>").await;
        let probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
        let unkept = probe_rows(store, &probe).await;
        assert_eq!(unkept.len(), 399, "{residency}: sub's run");
        let range = Keep::range(first..fifth);
        for (costs, keep, outcome, children) in [
            // 2 × 100 + 20 × 1 = 220 rows of the test, against 399.
            ((100, 1), range.clone(), (true, 2), 20),
            // 2 × 100 + 20 × 10 = 400, once both searches show its rows.
            ((100, 10), range.clone(), (false, 2), 20),
            // 2 × 200 = 400, before any search.
            ((200, 1), range.clone(), (false, 0), 20),
            // 100 + 5 × 1 = 105 rows, after its one search.
            ((100, 1), Keep::range(first..second), (true, 1), 5),
        ] {
            let what = format!("{residency}: costs {costs:?}, {keep:?}");
            let _costs = ForcedListingTestRows::set(costs);
            let kept = probe.clone().keep(QuadColumn::O, keep);
            let want = admitted(&unkept, &kept.keeps);
            assert_eq!(want.len(), children, "{what}: the parents' children");
            assert_listing(store, &kept, &want, outcome, &what).await;
        }
    }
}

/// `<p>`'s run of 1,000 quads: 50 of object `<a>`, one each of `<b00>` to
/// `<b63>`, and 886 of `<z>`, every subject its own.
fn projection_quads() -> Vec<Quad> {
    let objects = std::iter::repeat_n("a".to_owned(), 50)
        .chain((0..64).map(|j| format!("b{j:02}")))
        .chain(std::iter::repeat_n("z".to_owned(), 886));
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
/// alone would. The one-row codes are every other `<b..>`, as a set of
/// consecutive codes is listed as the range they fill.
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
        for j in (0..64).step_by(2) {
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

/// `<p>`'s run of 1,000 quads: 300 of object `<a>`, 600 of `<b>` and 100
/// of `<c>`, every subject its own.
fn share_quads() -> Vec<Quad> {
    let objects = std::iter::repeat_n("a", 300)
        .chain(std::iter::repeat_n("b", 600))
        .chain(std::iter::repeat_n("c", 100));
    objects
        .enumerate()
        .map(|(i, object)| {
            Quad::new(
                NamedOrBlankNode::NamedNode(iri(&format!("s{i:04}"))),
                iri("p"),
                Term::NamedNode(iri(object)),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// At the measured costs, 64 rows of the test a code and 2 a row listed, a
/// code lists while its rows are fewer than about half its run's: on
/// `<p>`'s run of 1,000 rows ([`share_quads`]), `<a>`'s 300 rows list for
/// 64 + 300 × 2 = 664 rows of the test, and `<b>`'s 600, at 1,264, are
/// tested, each after its search.
#[tokio::test]
async fn a_code_lists_under_half_its_run() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    if !locate_enabled() {
        return;
    }
    let quads = share_quads();
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let p = code_of(store, "<http://example.org/p>").await;
        let probe = Probe::from(CodePattern::new(None, Some(p), None, None));
        let unkept = probe_rows(store, &probe).await;
        assert_eq!(unkept.len(), 1_000, "{residency}: `<p>`'s run");
        for (object, listed) in [("a", true), ("b", false)] {
            let code = code_of(store, &format!("<http://example.org/{object}>")).await;
            let kept = probe.clone().keep(QuadColumn::O, Keep::set([code]));
            let want = admitted(&unkept, &kept.keeps);
            let what = format!("{residency}: `<{object}>`");
            assert_listing(store, &kept, &want, (listed, 1), &what).await;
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

/// Of a read's `events`, the rows its run's blocks read before it listed a
/// set, and the rows it listed (`None`: it listed none).
fn tested_then_listed(events: &[Event]) -> (u64, Option<u64>) {
    let listing = events
        .iter()
        .position(|event| matches!(event, Event::LocatedKeepListed(_)));
    let tested = events[..listing.unwrap_or(events.len())]
        .iter()
        .map(|event| match event {
            Event::LocatedBlock(rows) => *rows,
            _ => 0,
        })
        .sum();
    let listed = listing.map(|at| match events[at] {
        Event::LocatedKeepListed(rows) => rows,
        _ => unreachable!("a listing's event"),
    });
    (tested, listed)
}

/// A window the listing's estimate leaves to the test, which takes the rows
/// the codes list as all in the run, lists the rest of the run once its test
/// has read as many rows as the listing costs, having searched the codes
/// once it read as many as their searches cost: the window then costs about
/// twice the cheaper way at most, where its test could read the whole run.
/// Over `sub`'s 19,999 rows in a tree of 20,000 nodes, the labels of 60
/// nodes (each a `label` row's object, none a `sub` row's) and `n1998`, the
/// parent of five of the run's last rows (`n9991` to `n9995`), list 65 rows
/// for 61 × 100 + 65 = 6,165 rows of the test, where a window of one row or
/// of three estimates the test at the first block's 4,096 and passes the
/// listing up: its test finds no kept row in its first two blocks (12,288
/// rows), then searches the 61 codes and lists the rest of the run. Its
/// rows, count and chunks are the test's. Beside `n0001`, the parent of
/// five of the run's first rows, the window fills in the first block,
/// which searches nothing; beside `<Node>`, every node's type, the codes
/// list more rows than the rest of the run costs tested, which the search
/// of `<Node>` shows, and the window is tested to the run's end. All of it
/// holds with zones off too, where the run asks no statistics and the run
/// it lists has none to keep.
#[tokio::test]
async fn a_window_lists_the_rest_once_its_test_costs_the_listing() {
    use crate::store::test_hooks::{ForcedListingTestRows, ForcedZones};

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((100, 1));
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for ((residency, store), zones) in stores.iter().flat_map(|s| [(s, true), (s, false)]) {
        let _zones = ForcedZones::set(zones);
        let residency = format!("{residency}, zones {}", if zones { "on" } else { "off" });
        let sub = code_of(store, "<http://example.org/sub>").await;
        let mut labels = Vec::new();
        for i in 0..60 {
            labels.push(code_of(store, &format!("\"n{}\"", i * 300)).await);
        }
        let late = code_of(store, "<http://example.org/n1998>").await;
        let early = code_of(store, "<http://example.org/n0001>").await;
        let node = code_of(store, "<http://example.org/Node>").await;
        let probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
        let unkept = probe_rows(store, &probe).await;
        assert_eq!(unkept.len(), 19_999, "{residency}: sub's run");
        for other in [late, early, node] {
            let objects = Keep::set(labels.iter().copied().chain([other]));
            let Keep::Set(codes) = &objects else {
                unreachable!("a set")
            };
            // `<Node>`'s search, which ends the listing, is the last made.
            let searched = codes.iter().position(|&code| code == node).map(|at| at + 1);
            let (tested, listed, searches) = match other {
                _ if other == late => (12_288, Some(65), 61),
                _ if other == early => (4_096, None, 0),
                _ => (19_999, None, searched.unwrap()),
            };
            let kept = probe.clone().keep(QuadColumn::O, objects.clone());
            let every = admitted(&unkept, &kept.keeps);
            assert_eq!(
                every.len(),
                usize::from(other != node) * 5,
                "{residency}: the parent's children"
            );
            for (offset, limit) in [(0, 1), (1, 2)] {
                let what = format!("{residency}: beside {other}, window {offset}, {limit}");
                let windowed = kept.clone().window(offset, Some(limit));
                let want = every.get(offset..offset + limit).unwrap_or_default();
                let mut rec = Recorder::start();
                assert_eq!(probe_rows(store, &windowed).await, want, "{what}: rows");
                let events = rec.take();
                assert_eq!(
                    tested_then_listed(&events),
                    (tested, listed),
                    "{what}: rows tested, then listed"
                );
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| **event == Event::ReferenceSearched { slot: 2 })
                        .count(),
                    searches,
                    "{what}: searches"
                );
                assert_eq!(
                    store.count_probe(&windowed).await.unwrap(),
                    want.len(),
                    "{what}: count"
                );
                assert_eq!(
                    chunked_rows(store, &windowed, 2).await,
                    want,
                    "{what}: chunks"
                );
            }
        }
    }
}

/// A window that lists the rest of its run goes on from the rows its test
/// kept: beside the 60 labels of
/// [`a_window_lists_the_rest_once_its_test_costs_the_listing`], `n0001`,
/// the parent of five of `sub`'s first rows, and `n1998`, of five of its
/// last, list 70 rows for 62 × 100 + 70 = 6,270 rows of the test, which a
/// window of up to ten rows estimates at the first block's 4,096. A window
/// reaching past the first five kept rows takes them from its test, finds
/// no other in its first two blocks (12,288 rows), and takes the rest from
/// the listing, which lists the first five too, cut at the row the test
/// stopped at: its rows, count and chunks are the test's, each row once. A
/// range kept before the set, short of `n1998`, is searched first, its slice
/// of `index:ref-o` too long for even a read of every row to list, so the
/// window leaves its relisting to the set; it is still tested on the rows
/// listed, which it leaves none of.
#[tokio::test]
async fn a_window_goes_on_from_its_test_to_its_listing() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((100, 1));
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let mut objects = Vec::new();
        for i in 0..60 {
            objects.push(code_of(store, &format!("\"n{}\"", i * 300)).await);
        }
        objects.push(code_of(store, "<http://example.org/n0001>").await);
        let late = code_of(store, "<http://example.org/n1998>").await;
        objects.push(late);
        let probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
        let unkept = probe_rows(store, &probe).await;
        let set = (QuadColumn::O, Keep::set(objects));
        let kept = probe.clone().keep(set.0, set.1.clone());
        let ranged = Probe {
            keeps: vec![(QuadColumn::O, Keep::range(0..late)), set],
            ..probe
        };
        for (kept, rows) in [(kept, 10), (ranged, 5)] {
            let every = admitted(&unkept, &kept.keeps);
            assert_eq!(every.len(), rows, "{residency}: the parents' children");
            for (offset, limit) in [(0, 7), (3, 4), (5, 5)] {
                let what = format!("{residency}: {:?}, window {offset}, {limit}", kept.keeps);
                let windowed = kept.clone().window(offset, Some(limit));
                let past = every.get(offset..).unwrap_or_default();
                let want = &past[..limit.min(past.len())];
                let mut rec = Recorder::start();
                assert_eq!(probe_rows(store, &windowed).await, want, "{what}: rows");
                assert_eq!(
                    tested_then_listed(&rec.take()),
                    (12_288, Some(70)),
                    "{what}: rows tested, then listed"
                );
                assert_eq!(
                    store.count_probe(&windowed).await.unwrap(),
                    want.len(),
                    "{what}: count"
                );
                for batch in [2, 4_096] {
                    assert_eq!(
                        chunked_rows(store, &windowed, batch).await,
                        want,
                        "{what}: chunks of {batch}"
                    );
                }
            }
        }
    }
}

/// A window relists a range's slice as it does a set's codes. Over `sub`'s
/// 19,999 rows in a tree of 20,000 nodes, the range from `n1990` up to
/// `n1998` holds 88 codes (`n1990` to `n1997`, and the 80 nodes `n19900` to
/// `n19979` spelled between them), and its slice of `index:ref-o` the 40
/// children of `n1990` to `n1997` (`n9951` to `n9990`), every one past the
/// run's first two blocks. At 2,040 rows a search and one a row listed, a
/// window of one row or of three takes the slice's two searches, 4,080
/// rows, to cost less than its test, searches it, and passes it up at
/// 4,120 rows against the first block's 4,096, keeping the slice it found.
/// Its test reads that block and lists the rest of the run from that slice,
/// searching it no more, once it has read two blocks (12,288 rows), past the
/// slice's 4,120. Its rows, count and chunks are the test's.
#[tokio::test]
async fn a_window_relists_a_ranges_slice() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((2_040, 1));
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let from = code_of(store, "<http://example.org/n1990>").await;
        let to = code_of(store, "<http://example.org/n1998>").await;
        assert_eq!(to - from, 88, "{residency}: the range's codes");
        let probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
        let unkept = probe_rows(store, &probe).await;
        assert_eq!(unkept.len(), 19_999, "{residency}: sub's run");
        let kept = probe.keep(QuadColumn::O, Keep::range(from..to));
        let every = admitted(&unkept, &kept.keeps);
        assert_eq!(every.len(), 40, "{residency}: the parents' children");
        for (offset, limit) in [(0, 1), (1, 2)] {
            let what = format!("{residency}: window {offset}, {limit}");
            let windowed = kept.clone().window(offset, Some(limit));
            let want = &every[offset..offset + limit];
            let mut rec = Recorder::start();
            assert_eq!(probe_rows(store, &windowed).await, want, "{what}: rows");
            let events = rec.take();
            assert_eq!(
                tested_then_listed(&events),
                (12_288, Some(40)),
                "{what}: rows tested, then listed"
            );
            assert_eq!(
                events
                    .iter()
                    .filter(|event| **event == Event::ReferenceSearched { slot: 2 })
                    .count(),
                2,
                "{what}: the slice's two searches, at the start alone"
            );
            assert_eq!(
                store.count_probe(&windowed).await.unwrap(),
                want.len(),
                "{what}: count"
            );
            assert_eq!(
                chunked_rows(store, &windowed, 2).await,
                want,
                "{what}: chunks"
            );
        }
    }
}

/// The listed-keep benches' probe (`listed_keep_probe` in
/// `benches/benchmark.rs`) lists its set under the measured costs, the
/// path the benches mean to time, which they cannot see: `(? sub ?)` over
/// a tree of 20,000 nodes by reference, its 19,999 rows kept to the 40
/// children of eight parents spread over the tree (`n{i * 500}`), counted
/// and read to 64 rows, searches eight codes and lists their 40 rows.
#[tokio::test]
async fn the_listed_keep_benches_list() {
    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let mut parents = Vec::new();
        for i in 0..8 {
            let spelling = format!("<http://example.org/n{:04}>", i * 500);
            parents.push(code_of(store, &spelling).await);
        }
        let probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
        let unkept = probe_rows(store, &probe).await;
        assert_eq!(unkept.len(), 19_999, "{residency}: sub's run");
        let kept = probe.keep(QuadColumn::O, Keep::set(parents));
        let want = admitted(&unkept, &kept.keeps);
        assert_eq!(want.len(), 40, "{residency}: five children a parent");
        for limit in [None, Some(64)] {
            let what = format!("{residency}: limit {limit:?}");
            let windowed = kept.clone().window(0, limit);
            assert_listing(store, &windowed, &want, (true, 8), &what).await;
        }
    }
}

/// The listed-range bench's probe (`probe_keep_range_listed_count` in
/// `benches/benchmark.rs`) lists its range under the measured costs, the
/// path the bench means to time, which it cannot see: `(? sub ?)` over a
/// tree of 20,000 nodes by reference, its 19,999 rows kept to the 40
/// children of the parents `n0000` to `n0007`, counted and read to 64
/// rows, searches the range's slice of `index:ref-o` (two searches) and
/// lists its 40 rows.
#[tokio::test]
async fn the_listed_range_benches_list() {
    if !locate_enabled() {
        return;
    }
    let quads = tree_quads(20_000);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let sub = code_of(store, "<http://example.org/sub>").await;
        let lo = code_of(store, "<http://example.org/n0000>").await;
        let hi = code_of(store, "<http://example.org/n0008>").await;
        assert_eq!(hi - lo, 8, "{residency}: eight parents' codes");
        let probe = Probe::from(CodePattern::new(None, Some(sub), None, None));
        let unkept = probe_rows(store, &probe).await;
        let kept = probe.keep(QuadColumn::O, Keep::range(lo..hi));
        let want = admitted(&unkept, &kept.keeps);
        assert_eq!(want.len(), 40, "{residency}: five children a parent");
        for limit in [None, Some(64)] {
            let what = format!("{residency}: limit {limit:?}");
            let windowed = kept.clone().window(0, limit);
            assert_listing(store, &windowed, &want, (true, 2), &what).await;
        }
    }
}

/// A window that takes no row reads none of the run, which no listing
/// beats: with the listing's costs forced to nothing, a parent's children
/// windowed to no row, from the run's first row or past it, search no code
/// and list nothing, and answer no row.
#[tokio::test]
async fn a_window_taking_no_row_lists_nothing() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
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
        let kept = Probe::from(CodePattern::new(None, Some(sub), None, None))
            .keep(QuadColumn::O, Keep::set([parent]));
        for offset in [0, 3] {
            let what = format!("{residency}: offset {offset}");
            let windowed = kept.clone().window(offset, Some(0));
            assert_listing(store, &windowed, &[], (false, 0), &what).await;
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

/// A set built as `Keep::Set` with a code twice searches the code once and
/// lists each of its rows once: the rows and count are the set of the code
/// once's, and each read lists the code's five rows.
#[tokio::test]
async fn a_repeated_code_lists_its_rows_once() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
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
            rec.count(&Event::LocatedKeepListed(5)),
            2,
            "{residency}: each read lists the code's rows once"
        );
        assert_eq!(
            rec.count(&Event::ReferenceSearched { slot: 2 }),
            2,
            "{residency}: each read searches the code once"
        );
    }
}

/// The listing question counts a set's codes as its searches take them: a
/// set built as `Keep::Set` with a code twice is read as the set of that
/// code, which asks it with the one code it searches, and a set of three
/// consecutive codes asks it with two, the ends of the range they fill.
#[tokio::test]
async fn the_listing_question_counts_a_sets_codes_as_its_searches_take_them() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    use crate::store::query::planner::Question;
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
        let third = code_of(store, "<http://example.org/n0004>").await;
        assert_eq!(third, parent + 2, "{residency}: consecutive codes");
        let twice = Keep::Set(vortex_buffer::Buffer::from(vec![parent, parent]));
        // Five children a parent.
        for (keep, children, asked) in [(twice, 5, 1), (Keep::set(parent..=third), 15, 2)] {
            let probe = Probe::from(CodePattern::new(None, Some(sub), None, None))
                .keep(QuadColumn::O, keep.clone());
            let rec = Recorder::start();
            let tag = format!("{residency}: {keep:?}");
            assert_eq!(store.count_probe(&probe).await.unwrap(), children, "{tag}");
            let codes = rec.picked(|event| match event {
                Event::Planned {
                    question: Question::Listing { codes, .. },
                    ..
                } => Some(*codes),
                _ => None,
            });
            assert!(!codes.is_empty(), "{tag}: the listing was asked");
            assert!(codes.iter().all(|&n| n == asked), "{tag}: {codes:?}");
        }
    }
}

/// The listing question counts several ranges as two searches a range, the
/// two ends of each one's slice: it is asked with that count before the
/// listing is built, and again after each slice is found, with the searches
/// made so far.
#[tokio::test]
async fn the_listing_question_counts_two_searches_a_range() {
    use crate::store::query::planner::Question;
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
        let first = code_of(store, "<http://example.org/n0002>").await;
        let second = code_of(store, "<http://example.org/n0010>").await;
        assert_eq!(second, first + 8, "{residency}: consecutive codes");
        // Three parents a range, five children a parent.
        let keep = Keep::ranges([first..first + 3, second..second + 3]);
        assert!(matches!(keep, Keep::Ranges(_)), "{residency}: {keep:?}");
        let probe =
            Probe::from(CodePattern::new(None, Some(sub), None, None)).keep(QuadColumn::O, keep);
        let rec = Recorder::start();
        assert_eq!(store.count_probe(&probe).await.unwrap(), 30, "{residency}");
        let asked = rec.picked(|event| match event {
            Event::Planned {
                question:
                    Question::Listing {
                        codes, searched, ..
                    },
                ..
            } => Some((*codes, *searched)),
            _ => None,
        });
        assert!(
            asked.iter().all(|&(codes, _)| codes == 4),
            "{residency}: two searches a range: {asked:?}"
        );
        let mut searched: Vec<usize> = asked.iter().map(|&(_, searched)| searched).collect();
        searched.dedup();
        assert_eq!(
            searched,
            [0, 2, 4],
            "{residency}: asked before the listing and after each slice: {asked:?}"
        );
    }
}

/// The keeps a reference run reads from their codes' own runs answer
/// the rows and count the general match answers too
/// (`keeps_answer_as_the_general_match`), wherever those answer (their
/// costs forced to nothing).
#[tokio::test]
async fn listed_keeps_answer_as_the_general_match() {
    use crate::store::test_hooks::ForcedListingTestRows;

    let _costs = ForcedListingTestRows::set((0, 0));
    let indexes = vec![IndexType::SecondaryByReference];
    let listed = assert_keeps_answer_as_the_general_match(indexes).await;
    assert!(!locate_enabled() || listed > 0, "a keep listed");
}
