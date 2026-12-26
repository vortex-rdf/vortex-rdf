//! A count over a set's listing, which keeps no row: its codes' runs
//! counted unread where nothing is left to check, else walked a run at a
//! time where each is long enough for how close its rows lie and they come
//! out of row-id order, merged first where they are short, on average over
//! the runs its checks in place leave rows of, and walked as one where
//! they come in order. Runs the listing checks nothing in place are read
//! in place, building no list of their row ids, where counted unread or
//! where they hold 512 rows or more on average, walked a run at a time
//! whatever their order; shorter ones are read into one list first. A
//! range's one slice of a reference index, its codes' runs one after
//! another, is split into those runs, a search a run, and walked in place
//! so by a count in memory where the range's codes hold 512 rows or more
//! on average; on file, or shorter, it is read into one list and merged
//! first.

use super::*;

/// Three kept objects, `o0`, `o2` and `o4`, each held under `p1` by `rows`
/// subjects and by `s000` under `rows` predicates, every subject holding
/// all three; `o1` and `o3`, which `s999` holds, sort between them, so the
/// three are no range. In `index:ref-p`'s run of `p1`, in `s000`'s run and
/// in an object's own index, each kept object's rows lie between the
/// others', so their runs there come out of row-id order: a kept object's
/// run in its own index holds `2 * rows` rows, `rows + 1` of them
/// `s000`'s.
fn interleaved_quads(rows: usize) -> Vec<Quad> {
    let quad = |s: &str, p: &str, o: &str| {
        let at = |name: &str| format!("http://example.org/{name}");
        make_quad(&at(s), &at(p), o, GraphName::DefaultGraph)
    };
    let mut quads = Vec::with_capacity(6 * rows + 2);
    for i in 0..rows {
        for object in ["o0", "o2", "o4"] {
            quads.push(quad(&format!("s{i:03}"), "p1", object));
            quads.push(quad("s000", &format!("q{i:03}"), object));
        }
    }
    quads.extend(["o1", "o3"].map(|object| quad("s999", "p9", object)));
    quads
}

/// `interleaved_quads(rows)`, each of its `rows` subjects also holding 500
/// filler rows after its `p1` ones, so the kept objects' rows lie more than
/// 64 rows of span apart on average: merged, they are compared, not set as
/// a bitmap's bits.
fn spread_quads(rows: usize) -> Vec<Quad> {
    let at = |name: &str| format!("http://example.org/{name}");
    let mut quads = interleaved_quads(rows);
    for i in 0..rows {
        let s = at(&format!("s{i:03}"));
        for filler in 0..500 {
            let p = at(&format!("pz{filler:03}"));
            quads.push(make_quad(&s, &p, "f", GraphName::DefaultGraph));
        }
    }
    quads
}

/// The row ids `events` record sorted, each sort's count.
fn sorted_rows(events: &[Event]) -> Vec<u64> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::RidsSorted(ids) => Some(*ids as u64),
            _ => None,
        })
        .collect()
}

/// The row ids `events` record read into one list off a listing's codes'
/// runs, each list's count.
fn lists_read(events: &[Event]) -> Vec<u64> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::LocatedListRead(ids) => Some(*ids),
            _ => None,
        })
        .collect()
}

/// The set of `objects`' codes in `store`.
async fn object_set(store: &VortexRdfStore, objects: [&str; 3]) -> Keep {
    let mut codes = Vec::new();
    for object in objects {
        codes.push(code_of(store, &format!("\"{object}\"")).await);
    }
    Keep::set(codes)
}

/// `store`'s count of `probe`, checked against `want`, and the events of
/// it: the rows its keep listed, the blocks it read, the row ids it sorted
/// and the lists of row ids it read.
async fn counted_listing(
    store: &VortexRdfStore,
    probe: &Probe,
    want: usize,
    what: &str,
) -> [Vec<u64>; 4] {
    listing_counts(&count_events(store, probe, want, what).await)
}

/// The events of `store`'s count of `probe`, checked against `want`.
async fn count_events(
    store: &VortexRdfStore,
    probe: &Probe,
    want: usize,
    what: &str,
) -> Vec<Event> {
    let mut rec = Recorder::start();
    assert_eq!(
        store.count_probe(probe).await.unwrap(),
        want,
        "{what}: count"
    );
    rec.take()
}

/// Of a count's `events`, the rows its keep listed, the blocks it read, the
/// row ids it sorted and the lists of row ids it read.
fn listing_counts(events: &[Event]) -> [Vec<u64>; 4] {
    let of = |pick: fn(&Event) -> Option<u64>| events.iter().filter_map(pick).collect();
    [
        of(|event| match event {
            Event::LocatedKeepListed(rows) => Some(*rows),
            _ => None,
        }),
        of(|event| match event {
            Event::LocatedBlock(rows) => Some(*rows),
            _ => None,
        }),
        sorted_rows(events),
        lists_read(events),
    ]
}

/// A count keeps no row, so where a listing's codes' runs each ascend and
/// come out of row-id order, it counts them unmerged, none of their row
/// ids sorted: a run that checks a slot by id walks them a run at a time,
/// a block each, where they are long enough (here 200 and 512 rows each),
/// and one that checks none counts them unread, reading none. Runs of 512
/// rows or more on average are walked in place, building no list of their
/// row ids; shorter ones are read into one first. A read of the rows lists
/// and merges them first, once: its rows, windows and chunks are the
/// unkept probe's rows the keep admits, in their order. Over `o` of
/// `index:ref-p`'s run of `p1`, `p` checked by id, and of `s000`'s run,
/// listed from `index:ref-o` and from `index:ospg`.
#[tokio::test]
async fn a_count_walks_a_listings_runs_unmerged() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    for rows in [100, 256] {
        let quads = interleaved_quads(rows);
        for index in [IndexType::SecondaryByReference, IndexType::SecondaryByCopy] {
            let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![index]).await;
            for (residency, store) in &stores {
                let objects = object_set(store, ["o0", "o2", "o4"]).await;
                let s000 = code_of(store, "<http://example.org/s000>").await;
                let p1 = code_of(store, "<http://example.org/p1>").await;
                // `s000`'s run, its rows all listed, none read; `p1`'s, each
                // code's `2 * rows` rows listed and walked, half of them
                // `p1`'s, read in place where they are 512 or more.
                let s000_run = CodePattern::new(Some(s000), None, None, None);
                let mut cases = vec![(s000_run, vec![], false)];
                if index == IndexType::SecondaryByReference {
                    let p1_run = CodePattern::new(None, Some(p1), None, None);
                    cases.push((p1_run, vec![2 * rows as u64; 3], 2 * rows < 512));
                }
                for (pattern, walked, read) in cases {
                    let what = format!("{index:?}, {residency}, {rows} rows, {pattern:?}");
                    let probe = Probe::from(pattern);
                    let kept = probe.clone().keep(QuadColumn::O, objects.clone());
                    let want = admitted(&probe_rows(store, &probe).await, &kept.keeps);
                    let [listed, blocks, sorted, lists] =
                        counted_listing(store, &kept, want.len(), &what).await;
                    assert_eq!(listed.len(), 1, "{what}: listed once");
                    assert_eq!(blocks, walked, "{what}: the count's blocks");
                    assert_eq!(sorted, Vec::<u64>::new(), "{what}: none sorted");
                    let want_lists = if read { listed.clone() } else { vec![] };
                    assert_eq!(lists, want_lists, "{what}: the lists read");
                    let first = assert_kept_reads(store, &kept, &want, &what).await;
                    assert_eq!(lists_read(&first), listed, "{what}: the rows read once");
                    assert_eq!(sorted_rows(&first), listed, "{what}: the rows merged once");
                }
            }
        }
    }
}

/// A count that reads no row, its listing leaving nothing to check,
/// merges none of the codes' runs, however short, nor reads their row ids:
/// over `s000`'s run, three objects' runs of 21 rows each, which a count
/// checking rows would merge first, are counted unread and unsorted,
/// listed from `index:ref-o` and from `index:ospg`. A read of the rows
/// lists and merges them first, once.
#[tokio::test]
async fn a_count_reading_no_row_merges_none() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    let quads = interleaved_quads(20);
    for index in [IndexType::SecondaryByReference, IndexType::SecondaryByCopy] {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![index]).await;
        for (residency, store) in &stores {
            let objects = object_set(store, ["o0", "o2", "o4"]).await;
            let s000 = code_of(store, "<http://example.org/s000>").await;
            let probe = Probe::from(CodePattern::new(Some(s000), None, None, None));
            let kept = probe.clone().keep(QuadColumn::O, objects);
            let want = admitted(&probe_rows(store, &probe).await, &kept.keeps);
            let what = format!("{index:?}, {residency}");
            let [listed, blocks, sorted, lists] =
                counted_listing(store, &kept, want.len(), &what).await;
            assert_eq!(listed, vec![63], "{what}: listed");
            assert_eq!(blocks, Vec::<u64>::new(), "{what}: counted unread");
            assert_eq!(sorted, Vec::<u64>::new(), "{what}: none sorted");
            assert_eq!(lists, Vec::<u64>::new(), "{what}: no list read");
            let first = assert_kept_reads(store, &kept, &want, &what).await;
            assert_eq!(lists_read(&first), listed, "{what}: the rows read once");
            assert_eq!(sorted_rows(&first), listed, "{what}: the rows merged once");
        }
    }
}

/// A count that checks rows walks a listing's codes' runs unmerged only
/// where they hold enough rows on average: a block for each shorter run
/// would cost more than its share of the merge, so they are merged into
/// row-id order first, as a read of the rows merges them. Rows under 64
/// rows of span apart on average merge as a bitmap's bits, cheaper a row
/// than compared, so their runs walk from 128 rows on average, and runs of
/// rows spread wider from 64. Over `index:ref-p`'s run of `p1`, three
/// objects' runs of close rows, 126 rows each, are merged and read as one
/// block, and of 128 rows each read as a block of its own, none of them
/// sorted; of rows spread wider, so are runs of 62 and of 64 rows. Runs
/// under 512 rows on average, as all of these, are read into one list
/// first, to merge, or to tell how close their rows lie and whether they
/// come in row-id order.
#[tokio::test]
async fn a_count_merges_runs_too_short_to_walk() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    let cases = [
        (interleaved_quads(63), 63, true),
        (interleaved_quads(64), 64, false),
        (spread_quads(31), 31, true),
        (spread_quads(32), 32, false),
    ];
    for (quads, rows, merged) in cases {
        let indexes = vec![IndexType::SecondaryByReference];
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
        for (residency, store) in &stores {
            let objects = object_set(store, ["o0", "o2", "o4"]).await;
            let p1 = code_of(store, "<http://example.org/p1>").await;
            let probe = Probe::from(CodePattern::new(None, Some(p1), None, None));
            let kept = probe.clone().keep(QuadColumn::O, objects);
            let want = admitted(&probe_rows(store, &probe).await, &kept.keeps);
            let what = format!("runs of {} of {} rows, {residency}", 2 * rows, quads.len());
            let [listed, blocks, sorted, lists] =
                counted_listing(store, &kept, want.len(), &what).await;
            assert_eq!(listed, vec![6 * rows as u64], "{what}: listed");
            if merged {
                assert_eq!(blocks, listed, "{what}: the count's one block");
                assert_eq!(sorted, listed, "{what}: merged once");
            } else {
                assert_eq!(blocks, vec![2 * rows as u64; 3], "{what}: a block a run");
                assert_eq!(sorted, Vec::<u64>::new(), "{what}: none sorted");
            }
            assert_eq!(lists, listed, "{what}: read into one list");
        }
    }
}

/// Runs a listing's checks in place leave no row of cost a count's walk
/// no block, so they weigh nothing against the merge: `s000`'s rows of
/// three kept objects in `g1`, 139 each where the predicates kept span
/// them, are walked a run at a time for the predicates' test, though two
/// more kept objects' rows, all in `g2`, make five runs of 84 rows on
/// average before `g1` is checked in place. A read of the rows merges the
/// three first, once. Their rows lie close enough for a bitmap, so the gate
/// is 128 rows a run: between the 84 and the 139, as it must stay for the
/// test to tell the emptied runs weighed from not. A listing that checks
/// rows in place reads them into one list as it lists them, the count's
/// too.
#[tokio::test]
async fn a_count_weighs_only_the_runs_its_checks_leave() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    let at = |name: &str| format!("http://example.org/{name}");
    let graph = |name: &str| GraphName::NamedNode(NamedNode::new(at(name)).unwrap());
    let mut quads = Vec::new();
    for i in 0..140 {
        let p = at(&format!("q{i:03}"));
        for object in ["o0", "o4", "o8"] {
            quads.push(make_quad(&at("s000"), &p, object, graph("g1")));
        }
        if i < 2 {
            for object in ["o2", "o6"] {
                quads.push(make_quad(&at("s000"), &p, object, graph("g2")));
            }
        }
    }
    // Objects between the kept ones, so the five are no range.
    for object in ["o1", "o3", "o5", "o7"] {
        quads.push(make_quad(&at("s999"), &at("p9"), object, graph("g1")));
    }
    for index in [IndexType::SecondaryByReference, IndexType::SecondaryByCopy] {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![index]).await;
        for (residency, store) in &stores {
            let mut objects = Vec::new();
            for object in ["o0", "o2", "o4", "o6", "o8"] {
                objects.push(code_of(store, &format!("\"{object}\"")).await);
            }
            // Every other predicate, no run of consecutive codes: `s000`'s
            // run is cut to their span and tests them at its rows.
            let mut predicates = Vec::new();
            for i in (0..140).step_by(2) {
                let spelling = format!("<{}>", at(&format!("q{i:03}")));
                predicates.push(code_of(store, &spelling).await);
            }
            let s000 = code_of(store, "<http://example.org/s000>").await;
            let g1 = code_of(store, "<http://example.org/g1>").await;
            let probe = Probe::from(CodePattern::new(Some(s000), None, None, Some(g1)));
            let kept = probe
                .clone()
                .keep(QuadColumn::P, Keep::set(predicates))
                .keep(QuadColumn::O, Keep::set(objects));
            let want = admitted(&probe_rows(store, &probe).await, &kept.keeps);
            let what = format!("{index:?}, {residency}");
            let [listed, blocks, sorted, lists] =
                counted_listing(store, &kept, want.len(), &what).await;
            assert_eq!(listed, vec![421], "{what}: listed");
            assert_eq!(blocks, vec![139; 3], "{what}: a block a run");
            assert_eq!(sorted, Vec::<u64>::new(), "{what}: none sorted");
            assert_eq!(lists, vec![417], "{what}: read as listed");
            let first = assert_kept_reads(store, &kept, &want, &what).await;
            assert_eq!(
                sorted_rows(&first),
                vec![417],
                "{what}: the rows merged once"
            );
        }
    }
}

/// Three kept objects, `o0`, `o2` and `o4`, held under `p1` by `rows`
/// subjects each, every object by the subjects after the one before's, so
/// their runs come in row-id order; `o1` and `o3`, which `s9999` holds,
/// sort between them, so the three are no range.
fn ordered_quads(rows: usize) -> Vec<Quad> {
    let quad = |s: &str, p: &str, o: &str| {
        let at = |name: &str| format!("http://example.org/{name}");
        make_quad(&at(s), &at(p), o, GraphName::DefaultGraph)
    };
    let mut quads: Vec<Quad> = (0..3 * rows)
        .map(|i| quad(&format!("s{i:04}"), "p1", &format!("o{}", i / rows * 2)))
        .collect();
    quads.extend(["o1", "o3"].map(|object| quad("s9999", "p9", object)));
    quads
}

/// The listing, blocks, sorted rows and lists of a count of `ordered_quads`
/// kept to its three objects, by reference, in each residency.
async fn counted_in_order(rows: usize) -> Vec<(String, [Vec<u64>; 4])> {
    let quads = ordered_quads(rows);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    let mut counted = Vec::new();
    for (residency, store) in &stores {
        let objects = object_set(store, ["o0", "o2", "o4"]).await;
        let p1 = code_of(store, "<http://example.org/p1>").await;
        let probe = Probe::from(CodePattern::new(None, Some(p1), None, None));
        let kept = probe.clone().keep(QuadColumn::O, objects);
        let want = admitted(&probe_rows(store, &probe).await, &kept.keeps);
        let what = format!("runs of {rows} rows, {residency}");
        let found = counted_listing(store, &kept, want.len(), &what).await;
        counted.push((what, found));
    }
    counted
}

/// A listing whose codes' runs come in row-id order is one ascending run:
/// a count of runs averaging fewer than 512 rows reads them into one list,
/// which tells, and walks it as one block, none of it sorted, runs of 100
/// rows as runs of 511, which out of row-id order would be walked a run at
/// a time.
#[tokio::test]
async fn a_count_walks_runs_in_row_order_as_one() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    for rows in [100, 511] {
        for (what, [listed, blocks, sorted, lists]) in counted_in_order(rows).await {
            assert_eq!(listed, vec![3 * rows as u64], "{what}: listed");
            assert_eq!(blocks, listed, "{what}: the count's one block");
            assert_eq!(sorted, Vec::<u64>::new(), "{what}: none sorted");
            assert_eq!(lists, listed, "{what}: read as one list");
        }
    }
}

/// Runs of 512 rows or more on average are walked in place, a run at a
/// time, in row-id order or not: a block a run read in place costs a count
/// less than reading their list to tell their order and walking it as one.
/// Over three objects' runs of 512 rows in row-id order.
#[tokio::test]
async fn a_count_walks_long_runs_in_place_whatever_their_order() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    for (what, [listed, blocks, sorted, lists]) in counted_in_order(512).await {
        assert_eq!(listed, vec![1_536], "{what}: listed");
        assert_eq!(blocks, vec![512; 3], "{what}: a block a run");
        assert_eq!(sorted, Vec::<u64>::new(), "{what}: none sorted");
        assert_eq!(lists, Vec::<u64>::new(), "{what}: no list read");
    }
}

/// A range of more than two codes, or a set of as many consecutive codes,
/// on the other reference slot of a run no subject range cut is listed as
/// the one slice of the index its bounds' two searches find: its codes'
/// runs one after another, each ascending, out of row-id order between
/// them. A count in memory that checks rows splits the slice into those
/// runs, a search a code, where they hold 512 rows or more on average,
/// and walks them in place, a block a run, none of their row ids read into
/// one list or sorted. On file, where the runs, each spread over the base,
/// would each read the leaves of the columns checked, and in memory where
/// they are shorter, the count reads the slice into one list and merges it
/// first, as a read of the rows reads and merges it, once. The index is
/// searched for the slice's two bounds, then once a run where it is split.
/// Over `o0` to
/// `o4` of `index:ref-p`'s run of `p1`, `p` checked by id: three objects'
/// runs of `2 * rows` rows, and `o1`'s and `o3`'s of one row each, which
/// `p1` holds none of; `p1` also holds `o9`, past the range, so the keep
/// is no whole run's and is tested.
#[tokio::test]
async fn a_count_walks_a_reference_slices_runs_in_memory() {
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    let at = |name: &str| format!("http://example.org/{name}");
    for rows in [100, 512] {
        let mut quads = interleaved_quads(rows);
        quads.push(make_quad(
            &at("s999"),
            &at("p1"),
            "o9",
            GraphName::DefaultGraph,
        ));
        let indexes = vec![IndexType::SecondaryByReference];
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
        for (residency, store) in &stores {
            let mut objects = Vec::new();
            for object in ["o0", "o1", "o2", "o3", "o4"] {
                objects.push(code_of(store, &format!("\"{object}\"")).await);
            }
            assert!(
                objects.windows(2).all(|pair| pair[1] == pair[0] + 1),
                "{residency}: the objects' codes consecutive"
            );
            let p1 = code_of(store, "<http://example.org/p1>").await;
            let probe = Probe::from(CodePattern::new(None, Some(p1), None, None));
            let keeps = [
                ("range", Keep::range(objects[0]..objects[4] + 1)),
                ("consecutive set", Keep::set(objects.clone())),
            ];
            for (shape, keep) in keeps {
                let what = format!("{shape}, runs of {} rows, {residency}", 2 * rows);
                let kept = probe.clone().keep(QuadColumn::O, keep);
                let want = admitted(&probe_rows(store, &probe).await, &kept.keeps);
                let events = count_events(store, &kept, want.len(), &what).await;
                let [listed, blocks, sorted, lists] = listing_counts(&events);
                let searched = events
                    .iter()
                    .filter(|event| matches!(event, Event::ReferenceSearched { slot: 2 }))
                    .count();
                let run = 2 * rows as u64;
                assert_eq!(listed, vec![3 * run + 2], "{what}: listed");
                if rows == 512 && residency != &"on file" {
                    assert_eq!(searched, 2 + 5, "{what}: the bounds, then a search a run");
                    assert_eq!(blocks, vec![run, 1, run, 1, run], "{what}: a block a run");
                    assert_eq!(sorted, Vec::<u64>::new(), "{what}: none sorted");
                    assert_eq!(lists, Vec::<u64>::new(), "{what}: no list read");
                } else {
                    assert_eq!(searched, 2, "{what}: the slice's bounds alone");
                    assert_eq!(blocks, listed, "{what}: the count's one block");
                    assert_eq!(sorted, listed, "{what}: merged once");
                    assert_eq!(lists, listed, "{what}: read into one list");
                }
                let first = assert_kept_reads(store, &kept, &want, &what).await;
                assert_eq!(lists_read(&first), listed, "{what}: the rows read once");
                assert_eq!(sorted_rows(&first), listed, "{what}: the rows merged once");
            }
        }
    }
}
