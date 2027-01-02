//! A probe's subject range on a run that neither binds nor sorts the
//! subject, over a quad table sorted by subject, whose rows of the range
//! are one run of it, found by two searches: a reference run, whose row
//! ids ascend, is cut to the positions holding those rows, none tested; a
//! copy index's run moves to the quad table's rows of the range, its bound
//! slots checked there, where checking them costs less than the run's test
//! (`RunToBase`), and its rows then come in base order. Elsewhere the range
//! is tested as before. Either way it answers brute force's rows.

use super::*;
use crate::store::query::planner::Pick;
use crate::store::test_hooks::ForcedKeepsBound;

/// Subjects `s0000` to `s1999`, each with four rows of `big` (objects
/// `"v0"` to `"v3"`, the even ones in the default graph and the odd in
/// `g1`) and two of `small` (`"w0"` and `"w1"`, in the default graph),
/// every tenth with one of `rare` (`"v1"`, in the default graph), and
/// `s1000` with one more of `small`, whose object `s1000x` sorts between
/// the subjects `s1000` and `s1001`: 12,201 quads. `big`'s 8,000 rows sort
/// by object on `index:posg`, so a subject range is no one span of its run
/// there, but is one run of the quad table, where each subject's rows sit
/// together, and by reference one span of `big`'s row ids.
pub(super) fn range_quads() -> Vec<Quad> {
    let mut quads = Vec::with_capacity(12_201);
    for i in 0..2_000 {
        let subject = format!("http://example.org/s{i:04}");
        for k in 0..4 {
            let object = format!("v{k}");
            let graph = numbered_graph(k % 2);
            quads.push(make_quad(
                &subject,
                "http://example.org/big",
                &object,
                graph,
            ));
        }
        for k in 0..2 {
            let object = format!("w{k}");
            let graph = numbered_graph(0);
            quads.push(make_quad(
                &subject,
                "http://example.org/small",
                &object,
                graph,
            ));
        }
        if i % 10 == 0 {
            let graph = numbered_graph(0);
            quads.push(make_quad(&subject, "http://example.org/rare", "v1", graph));
        }
    }
    quads.push(Quad::new(
        iri_subject("s1000"),
        iri("small"),
        Term::NamedNode(iri("s1000x")),
        GraphName::DefaultGraph,
    ));
    quads
}

/// The three residencies of [`range_quads`] under `index`.
pub(super) async fn range_stores(
    index: IndexType,
) -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 3]) {
    residencies(&range_quads(), LayoutStrategy::Dictionary, vec![index]).await
}

/// The range of subjects `s{from}` to `s{to - 1}`.
pub(super) async fn subjects(store: &VortexRdfStore, from: usize, to: usize) -> Keep {
    let spelling = |i: usize| format!("<http://example.org/s{i:04}>");
    let from = code_of(store, &spelling(from)).await;
    Keep::range(from..code_of(store, &spelling(to)).await)
}

/// `big`'s run, as `(? big ? ?)`, and its rows in `g1`, `(? big ? g1)`,
/// beside their names: by copy, `index:posg` runs, which sort by object.
pub(super) async fn big_patterns(store: &VortexRdfStore) -> [(&'static str, CodePattern); 2] {
    let big = code_of(store, "<http://example.org/big>").await;
    let g1 = code_of(store, "<http://example.org/g1>").await;
    [
        ("?p??", CodePattern::new(None, Some(big), None, None)),
        ("?p?g", CodePattern::new(None, Some(big), None, Some(g1))),
    ]
}

/// [`big_patterns`], `"v1"`'s run and `big`'s rows of `"v1"`, beside their
/// names: by copy, the last two are runs the subject orders, which search
/// a range; by reference, all four are reference runs.
pub(super) async fn patterns(store: &VortexRdfStore) -> Vec<(&'static str, CodePattern)> {
    let big = code_of(store, "<http://example.org/big>").await;
    let v1 = code_of(store, "\"v1\"").await;
    let mut patterns = big_patterns(store).await.to_vec();
    patterns.push(("??o?", CodePattern::new(None, None, Some(v1), None)));
    patterns.push(("?po?", CodePattern::new(None, Some(big), Some(v1), None)));
    patterns
}

/// How many keeps `rec` saw a run set up to test, or read a column to test.
pub(super) fn tested(rec: &Recorder) -> usize {
    rec.count_where(|e| matches!(e, Event::LocatedKeepTested(_) | Event::LocatedKeepRead(_)))
}

/// By reference, a range of 50 subjects is cut out of each pattern's run by
/// searches alone: the quad table's rows of the range, two searches of its
/// subjects, then the run's positions holding them, two searches of its
/// row ids, which ascend. No row is tested and nothing is declined to the
/// general match; the rows, in base order, their count and a window of
/// them are brute force's, in every residency.
#[tokio::test]
async fn a_reference_runs_subject_range_is_searched() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let keeps = [(QuadColumn::S, subjects(store, 100, 150).await)];
        for (name, pattern) in patterns(store).await {
            let what = format!("{residency}: {name}");
            let want = brute(store, pattern, &keeps).await;
            let probe = kept(pattern, &keeps);
            let rec = Recorder::start();
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                want.len(),
                "{what}: count"
            );
            assert_eq!(probe_rows(store, &probe).await, want, "{what}: rows");
            let window = probe.clone().window(5, Some(20));
            assert_eq!(
                probe_rows(store, &window).await,
                want[5..25],
                "{what}: window"
            );
            assert_eq!(
                rec.count(&Event::LocatedKeepSearched),
                3,
                "{what}: searched by each read"
            );
            assert_eq!(
                rec.count(&Event::LocatedKeepDeclined),
                0,
                "{what}: declined"
            );
            assert_eq!(tested(&rec), 0, "{what}: tested");
        }
    }
}

/// By copy, `big`'s `index:posg` run of 8,000 rows does not order the
/// subject: a range of 50 subjects moves it to the quad table's 305 rows of
/// them, which cost less to check than the run's test (`RunToBase`),
/// its predicate (and graph) checked there, and the range is then searched,
/// no row tested. The rows come in base order; they, their count and a
/// window of them are brute force's, in every residency.
#[tokio::test]
async fn a_copy_runs_subject_range_moves_to_the_quad_table() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let keeps = [(QuadColumn::S, subjects(store, 100, 150).await)];
        for (name, pattern) in big_patterns(store).await {
            let what = format!("{residency}: {name}");
            let mut want = brute(store, pattern, &keeps).await;
            want.sort_unstable();
            let probe = kept(pattern, &keeps);
            let rec = Recorder::start();
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                want.len(),
                "{what}: count"
            );
            assert_eq!(probe_rows(store, &probe).await, want, "{what}: rows");
            let window = probe.clone().window(5, Some(20));
            assert_eq!(
                probe_rows(store, &window).await,
                want[5..25],
                "{what}: window"
            );
            assert!(
                rec.planned().contains(&("RunToBase", Pick::Lookup)),
                "{what}: moved"
            );
            assert_eq!(
                rec.count(&Event::LocatedKeepDeclined),
                0,
                "{what}: declined"
            );
            assert_eq!(tested(&rec), 0, "{what}: tested");
        }
    }
}

/// A range of 250 subjects, whose 1,525 rows of the quad table cost more to
/// check, at 6 rows of the run's test each and 512 more, than `big`'s
/// `index:posg` run of 8,000 rows costs to test (`RunToBase`), stays on
/// that run and is tested there, its rows in the run's order, brute
/// force's, in every residency.
#[tokio::test]
async fn a_wide_subject_range_stays_on_the_copy_run() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let [(_, pattern), _] = big_patterns(store).await;
        let keeps = [(QuadColumn::S, subjects(store, 0, 250).await)];
        let want = brute(store, pattern, &keeps).await;
        let probe = kept(pattern, &keeps);
        let rec = Recorder::start();
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            1_000,
            "{residency}: count"
        );
        assert_eq!(probe_rows(store, &probe).await, want, "{residency}: rows");
        assert!(
            rec.planned().contains(&("RunToBase", Pick::Pass)),
            "{residency}: weighed"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepTested(8_000)),
            2,
            "{residency}: tested on the run by each read"
        );
    }
}

/// A copy index's run too short to move to any of the quad table's rows,
/// `p0`'s `index:posg` run of 160 rows in [`keep_quads`]: at 6 rows of the
/// run's test each and 512 more, even none of them cost less than its test
/// (`RunToBase`), so no range's rows are searched for and no move is
/// weighed; the range stays on the run and is tested there, its rows brute
/// force's, in every residency.
#[tokio::test]
async fn a_short_copy_runs_subject_range_stays_on_it() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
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
        let keeps = [(QuadColumn::S, Keep::range(from..to))];
        let want = brute(store, pattern, &keeps).await;
        let probe = kept(pattern, &keeps);
        let rec = Recorder::start();
        assert_eq!(probe_rows(store, &probe).await, want, "{residency}: rows");
        assert!(
            !rec.planned()
                .iter()
                .any(|&(question, _)| question == "RunToBase"),
            "{residency}: no move weighed"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepTested(160)),
            1,
            "{residency}: tested on the run"
        );
    }
}

/// Over a quad table not in subject order, a subject range is neither
/// searched by reference nor moved by copy: no move is weighed and nothing
/// is searched, and the rows are brute force's.
#[tokio::test]
async fn a_subject_range_over_an_unsorted_quad_table_is_not_searched() {
    if !locate_enabled() {
        return;
    }
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, path) = write_unsorted_store(&range_quads(), 7, Some(index)).await;
        let stores = [
            ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
            (
                "read into memory",
                VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
            ),
        ];
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let [(_, pattern), _] = big_patterns(store).await;
            let keeps = [(QuadColumn::S, subjects(store, 100, 150).await)];
            let mut want = brute(store, pattern, &keeps).await;
            want.sort_unstable();
            let probe = kept(pattern, &keeps);
            let rec = Recorder::start();
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                want.len(),
                "{what}: count"
            );
            let mut rows = probe_rows(store, &probe).await;
            rows.sort_unstable();
            assert_eq!(rows, want, "{what}: rows");
            assert!(
                !rec.planned()
                    .iter()
                    .any(|&(question, _)| question == "RunToBase"),
                "{what}: no move weighed"
            );
            assert_eq!(
                rec.count(&Event::LocatedKeepSearched),
                0,
                "{what}: searched"
            );
        }
    }
}

/// Subject ranges over the subjects' codes, from `first` (`s0000`'s) to
/// `last` (`s1999`'s), among which `gap` (`s1000x`'s) is no subject's: an
/// empty one, one of the codes before every subject, one past them and
/// every subject, which the store's bounds settle before any run, then
/// one from before every subject into them, the last alone, the gap alone
/// and 12 more of 1 to 400 codes from pseudo-random starts.
pub(super) fn range_cases(
    first: TermCode,
    gap: TermCode,
    last: TermCode,
) -> Vec<(TermCode, TermCode)> {
    let mut cases = vec![
        (first + 10, first + 10),
        (0, first),
        (last + 1, last + 101),
        (first, last + 1),
        (0, first + 5),
        (last, last + 1),
        (gap, gap + 1),
    ];
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    for _ in 0..12 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let lo = first + state % 2_000;
        cases.push((lo, lo + 1 + (state >> 32) % 400));
    }
    cases
}

/// Under either index family, in every residency, every pattern of
/// [`patterns`] kept to each of [`range_cases`] answers brute force's rows
/// and count, and each of its windows is its rows from the offset, in the
/// probe's own order, whichever way its run answers.
#[tokio::test]
async fn subject_ranges_answer_as_brute_force() {
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = range_stores(index).await;
        for (residency, store) in &stores {
            let first = code_of(store, "<http://example.org/s0000>").await;
            let gap = code_of(store, "<http://example.org/s1000x>").await;
            let last = code_of(store, "<http://example.org/s1999>").await;
            for (name, pattern) in patterns(store).await {
                let all = probe_rows(store, &Probe::from(pattern)).await;
                for (lo, hi) in range_cases(first, gap, last) {
                    let what = format!("{index:?}, {residency}: {name} kept to {lo}..{hi}");
                    let keeps = [(QuadColumn::S, Keep::range(lo..hi))];
                    let mut want = admitted(&all, &keeps);
                    want.sort_unstable();
                    let probe = kept(pattern, &keeps);
                    assert_eq!(
                        store.count_probe(&probe).await.unwrap(),
                        want.len(),
                        "{what}: count"
                    );
                    let rows = probe_rows(store, &probe).await;
                    let mut sorted = rows.clone();
                    sorted.sort_unstable();
                    assert_eq!(sorted, want, "{what}: rows");
                    for (offset, limit) in [(0, 7), (13, 40), (190, 50)] {
                        let window = probe.clone().window(offset, Some(limit));
                        let (from, to) = (offset.min(rows.len()), (offset + limit).min(rows.len()));
                        assert_eq!(
                            probe_rows(store, &window).await,
                            rows[from..to],
                            "{what}: window {offset}, {limit}"
                        );
                    }
                }
            }
        }
    }
}

/// By reference, a set on the run's other reference slot, listed from that
/// slot's reference index, lists only the rows of the subject range the run
/// is cut to: `big`'s run cut to the 6,000 rows of 1,500 subjects lists
/// `"v1"`, and `"v1"`'s cut to their 1,650 lists `rare`, each code's run
/// cut to the range's quad-table rows by two searches, as the quad table's
/// other rows of the code, though they hold the run's own bound code, are
/// none of the run's. A run cut by two ranges lists the rows both hold:
/// `big`'s kept to `s0..s1500` and `s200..s1700` lists `"v1"` in its 1,300
/// subjects'. The rows, their count and windows of them, one ending past
/// the last, are brute force's, in every residency.
#[tokio::test]
async fn a_cut_reference_runs_set_lists_only_the_ranges_rows() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let range = (QuadColumn::S, subjects(store, 0, 1_500).await);
        let v1 = code_of(store, "\"v1\"").await;
        let rare = code_of(store, "<http://example.org/rare>").await;
        let [big, big_in_g1] = big_patterns(store).await;
        let v1_run = ("??o?", CodePattern::new(None, None, Some(v1), None));
        let second = (QuadColumn::S, subjects(store, 200, 1_700).await);
        let v1_set = (QuadColumn::O, Keep::set([v1]));
        for ((name, pattern), keeps) in [
            (big, vec![range.clone(), v1_set.clone()]),
            (big_in_g1, vec![range.clone(), v1_set.clone()]),
            (
                v1_run,
                vec![range.clone(), (QuadColumn::P, Keep::set([rare]))],
            ),
            (big, vec![range.clone(), second, v1_set]),
        ] {
            let what = format!("{residency}: {name} kept to {keeps:?}");
            let want = brute(store, pattern, &keeps).await;
            let probe = kept(pattern, &keeps);
            let rec = Recorder::start();
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                want.len(),
                "{what}: count"
            );
            assert_eq!(probe_rows(store, &probe).await, want, "{what}: rows");
            assert!(
                rec.planned().contains(&("Listing", Pick::Lookup)),
                "{what}: listed"
            );
            for (offset, limit) in [(5, 20), (want.len() - 10, 50)] {
                let window = probe.clone().window(offset, Some(limit));
                let to = (offset + limit).min(want.len());
                assert_eq!(
                    probe_rows(store, &window).await,
                    want[offset..to],
                    "{what}: window {offset}, {limit}"
                );
            }
        }
    }
}

/// By reference, a set of consecutive codes on the run's other reference
/// slot lists, within the subject range the run is cut to, each code's run
/// cut to the range's quad-table rows by two searches, as any set's: `big`'s
/// run cut to the 6,000 rows of 1,500 subjects and kept to `"v0"`, `"v1"`
/// and `"v2"` lists 4,650 rows, `rare`'s 150 of `"v1"` among them, where
/// the slice of the codes' runs reads 6,200 and drops those outside the
/// range. Forced to weigh a code searched and a row listed at a row of the
/// test each, the cut runs pay (3 + 4,650 rows below 6,000), the slice does
/// not (2 + 6,200). The rows and their count are brute force's, in every
/// residency.
#[tokio::test]
async fn a_cut_reference_runs_consecutive_set_lists_each_codes_cut_run() {
    use crate::store::test_hooks::ForcedListingTestRows;
    if !locate_enabled() {
        return;
    }
    let _rates = ForcedListingTestRows::set((1, 1));
    let (_dir, stores) = range_stores(IndexType::SecondaryByReference).await;
    for (residency, store) in &stores {
        let mut objects = Vec::new();
        for k in 0..4 {
            objects.push(code_of(store, &format!("\"v{k}\"")).await);
        }
        assert_eq!(objects[3] - objects[0], 3, "{residency}: consecutive");
        let [(_, big), _] = big_patterns(store).await;
        let keeps = [
            (QuadColumn::S, subjects(store, 0, 1_500).await),
            (QuadColumn::O, Keep::set(objects[..3].iter().copied())),
        ];
        let want = brute(store, big, &keeps).await;
        assert_eq!(want.len(), 4_500, "{residency}: three rows a subject");
        let probe = kept(big, &keeps);
        let rec = Recorder::start();
        let count = store.count_probe(&probe).await.unwrap();
        assert_eq!(count, want.len(), "{residency}: count");
        let listed = rec.count(&Event::LocatedKeepListed(4_650));
        assert_eq!(listed, 1, "{residency}: each code's cut run listed");
        assert_eq!(probe_rows(store, &probe).await, want, "{residency}: rows");
    }
}

/// Under either index family, in every residency, every pattern of
/// [`patterns`] kept to a subject range beside another keep answers brute
/// force's rows and count, and each of its windows is its rows from the
/// offset, in the order they come in, whether its run answers, whichever
/// way it reads them, or declines for the general match: the range of 1,500
/// subjects, of 50 or of the last 1,700, beside a set of one object or two,
/// of `rare`, of `g1` or of five subjects, a range of `"v1"` or of the four
/// objects of `big`, of `rare` and the code after it, or of every code from
/// `rare` up to `small`, which a reference run of `"v1"` lists as its slice,
/// its rows outside the subject range dropped as read, or a second range of
/// subjects.
#[tokio::test]
async fn subject_ranges_beside_other_keeps_answer_as_brute_force() {
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = range_stores(index).await;
        for (residency, store) in &stores {
            let v1 = code_of(store, "\"v1\"").await;
            let v2 = code_of(store, "\"v2\"").await;
            let v0 = code_of(store, "\"v0\"").await;
            let w0 = code_of(store, "\"w0\"").await;
            assert_eq!(w0 - v0, 4, "{index:?}, {residency}: big's four objects");
            let rare = code_of(store, "<http://example.org/rare>").await;
            let small = code_of(store, "<http://example.org/small>").await;
            assert!(small - rare > 2, "{index:?}, {residency}: rare's slice");
            let g1 = code_of(store, "<http://example.org/g1>").await;
            let last = code_of(store, "<http://example.org/s1999>").await;
            let mut five = Vec::new();
            for i in [3, 120, 700, 1_400, 1_800] {
                five.push(code_of(store, &format!("<http://example.org/s{i:04}>")).await);
            }
            let from_300 = code_of(store, "<http://example.org/s0300>").await;
            let ranges = [
                subjects(store, 0, 1_500).await,
                subjects(store, 100, 150).await,
                Keep::range(from_300..last + 1),
            ];
            let beside = [
                (QuadColumn::O, Keep::set([v1])),
                (QuadColumn::O, Keep::set([v1, v2])),
                (QuadColumn::P, Keep::set([rare])),
                (QuadColumn::G, Keep::set([g1])),
                (QuadColumn::S, Keep::set(five)),
                (QuadColumn::O, Keep::range(v1..v1 + 1)),
                (QuadColumn::O, Keep::range(v0..w0)),
                (QuadColumn::P, Keep::range(rare..rare + 2)),
                (QuadColumn::P, Keep::range(rare..small)),
                (QuadColumn::S, subjects(store, 200, 1_700).await),
            ];
            for (name, pattern) in patterns(store).await {
                let all = probe_rows(store, &Probe::from(pattern)).await;
                for range in &ranges {
                    for other in &beside {
                        let keeps = [(QuadColumn::S, range.clone()), other.clone()];
                        let what = format!("{index:?}, {residency}: {name} kept to {keeps:?}");
                        let mut want = admitted(&all, &keeps);
                        want.sort_unstable();
                        let probe = kept(pattern, &keeps);
                        assert_eq!(
                            store.count_probe(&probe).await.unwrap(),
                            want.len(),
                            "{what}: count"
                        );
                        let rows = probe_rows(store, &probe).await;
                        let mut sorted = rows.clone();
                        sorted.sort_unstable();
                        assert_eq!(sorted, want, "{what}: rows");
                        for (offset, limit) in
                            [(0, 7), (13, 40), (rows.len().saturating_sub(10), 50)]
                        {
                            let window = probe.clone().window(offset, Some(limit));
                            let (from, to) =
                                (offset.min(rows.len()), (offset + limit).min(rows.len()));
                            assert_eq!(
                                probe_rows(store, &window).await,
                                rows[from..to],
                                "{what}: window {offset}, {limit}"
                            );
                        }
                    }
                }
            }
        }
    }
}

/// A subject range within the subjects' bounds that holds no subject, the
/// code of `s1000x` alone, reaches the run, as the store's bounds settle
/// only a range holding none of their codes or all of them: by reference
/// it cuts `big`'s run to no position, by copy it moves the run to the quad
/// table's no rows of it (`RunToBase`), and no row is kept, in every
/// residency.
#[tokio::test]
async fn a_subject_range_of_no_subject_within_their_bounds_keeps_no_row() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    if !locate_enabled() {
        return;
    }
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = range_stores(index).await;
        for (residency, store) in &stores {
            let what = format!("{index:?}, {residency}");
            let gap = code_of(store, "<http://example.org/s1000x>").await;
            let [(_, pattern), _] = big_patterns(store).await;
            let probe = kept(pattern, &[(QuadColumn::S, Keep::range(gap..gap + 1))]);
            let rec = Recorder::start();
            assert_eq!(store.count_probe(&probe).await.unwrap(), 0, "{what}: count");
            assert!(probe_rows(store, &probe).await.is_empty(), "{what}: rows");
            if index == IndexType::SecondaryByCopy {
                assert!(
                    rec.planned().contains(&("RunToBase", Pick::Lookup)),
                    "{what}: moved"
                );
            } else {
                assert_eq!(
                    rec.count(&Event::LocatedKeepSearched),
                    2,
                    "{what}: cut by each read"
                );
            }
        }
    }
}

/// A copy index's run moves to the quad table's rows of a subject range
/// only where the moved run answers as a planned run does: with zones off
/// and the gap rows forced to 100, `big`'s run would check `big` row by row
/// at the 305 rows of 50 subjects, past the gap rows, so it stays, and,
/// past them too, declines the range for the general match, whose count is
/// brute force's, in every residency.
#[tokio::test]
async fn a_move_past_the_gap_rows_is_not_taken() {
    use crate::store::test_hooks::{ForcedGapRows, ForcedZones};

    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    let _zones = ForcedZones::set(false);
    let _gap = ForcedGapRows::set(100);
    for (residency, store) in &stores {
        let [(_, pattern), _] = big_patterns(store).await;
        let keeps = [(QuadColumn::S, subjects(store, 100, 150).await)];
        let want = brute(store, pattern, &keeps).await;
        let probe = kept(pattern, &keeps);
        let rec = Recorder::start();
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            want.len(),
            "{residency}: count"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepDeclined),
            1,
            "{residency}: declined"
        );
    }
}

/// A keep on a bound slot is checked against the run's code once, though
/// a copy index's run then moves to the quad table's rows of a subject
/// range: the moved run binds the same codes, which the keep admitted, so
/// only the keeps on its free slots apply again there. The rows are brute
/// force's, in every residency.
#[tokio::test]
async fn a_moved_runs_keep_on_a_bound_slot_is_checked_once() {
    if !locate_enabled() {
        return;
    }
    let (_dir, stores) = range_stores(IndexType::SecondaryByCopy).await;
    for (residency, store) in &stores {
        let big = code_of(store, "<http://example.org/big>").await;
        let [(_, pattern), _] = big_patterns(store).await;
        let keeps = [
            (QuadColumn::S, subjects(store, 100, 150).await),
            (QuadColumn::P, Keep::set([big])),
        ];
        let mut want = brute(store, pattern, &keeps).await;
        want.sort_unstable();
        let probe = kept(pattern, &keeps);
        let rec = Recorder::start();
        assert_eq!(probe_rows(store, &probe).await, want, "{residency}: rows");
        assert!(
            rec.planned().contains(&("RunToBase", Pick::Lookup)),
            "{residency}: moved"
        );
        assert_eq!(
            rec.count(&Event::LocatedKeepPinned),
            1,
            "{residency}: checked once"
        );
    }
}

/// `big`'s two patterns kept to a range of subjects beside two of its four
/// objects, each beside its keeps and a name. By copy the range alone would
/// move to the quad table, and the objects' search of the run leaves it
/// behind: the ranges stand on both sides of what that move costs.
async fn ranges_beside_a_set(
    store: &VortexRdfStore,
) -> Vec<(String, CodePattern, [(QuadColumn, Keep); 2])> {
    let objects = [
        code_of(store, "\"v1\"").await,
        code_of(store, "\"v3\"").await,
    ];
    let mut cases = Vec::new();
    for (name, pattern) in big_patterns(store).await {
        for (from, to) in [(100, 120), (100, 200), (100, 252), (100, 306), (0, 1_500)] {
            let keeps = [
                (QuadColumn::S, subjects(store, from, to).await),
                (QuadColumn::O, Keep::set(objects)),
            ];
            cases.push((format!("{name}, s{from} to s{to}"), pattern, keeps));
        }
    }
    cases
}

/// The first ten rows of a probe's read and the rest are its whole read,
/// row for row, for a range of subjects beside a set of objects: what a
/// read takes never picks the order its rows come in. The rows are brute
/// force's, in every residency and by either index.
#[tokio::test]
async fn the_pages_of_a_range_beside_a_set_make_up_the_whole_read() {
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = range_stores(index).await;
        for (residency, store) in &stores {
            for (name, pattern, keeps) in ranges_beside_a_set(store).await {
                let what = format!("{index:?}, {residency}: {name}");
                let probe = kept(pattern, &keeps);
                let mut whole = probe_rows(store, &probe).await;
                let mut pages = probe_rows(store, &probe.clone().window(0, Some(10))).await;
                pages.extend(probe_rows(store, &probe.window(10, None)).await);
                assert_eq!(pages, whole, "{what}: pages");
                let mut want = brute(store, pattern, &keeps).await;
                whole.sort_unstable();
                want.sort_unstable();
                assert_eq!(whole, want, "{what}: rows");
            }
        }
    }
}

/// [`the_pages_of_a_range_beside_a_set_make_up_the_whole_read`], for the
/// views [`run_probe`](VortexRdfStore::run_probe) gives.
#[tokio::test]
async fn the_page_views_of_a_range_beside_a_set_make_up_the_whole_view() {
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = range_stores(index).await;
        for (residency, store) in &stores {
            let rows = async |probe: Probe| row_list(&store.run_probe(&probe).await.unwrap()).await;
            for (name, pattern, keeps) in ranges_beside_a_set(store).await {
                let probe = kept(pattern, &keeps);
                let mut pages = rows(probe.clone().window(0, Some(10))).await;
                pages.extend(rows(probe.clone().window(10, None)).await);
                assert_eq!(
                    pages,
                    rows(probe).await,
                    "{index:?}, {residency}: {name}: pages"
                );
            }
        }
    }
}
