//! Aggregates of one column of a probe's rows:
//! [`probe_code_bounds`](VortexRdfStore::probe_code_bounds) answers, for
//! every pattern, keep, window and column, the least and the greatest code
//! of the rows [`probe_codes`](VortexRdfStore::probe_codes) reads whole, on
//! every index set and residency, and reads a sorted run at its two ends
//! alone, any other probe's rows by a pass over the column.
//! [`probe_value_counts`](VortexRdfStore::probe_value_counts) answers the
//! distinct codes of the same column with the rows of each, and reads a
//! sorted run of many rows a code at its boundaries, any other by a pass.

use std::num::NonZeroUsize;

use super::*;
use crate::store::query::located::locate_enabled;
use crate::store::schema::Slot;
use crate::store::test_hooks::{ForcedRowsPerSearchedCode, ForcedYieldRows, ForcedZones};
use crate::{CodePattern, Keep, Probe, QuadColumn, columns};

/// The codes of [`aggregate_quads`]' predicates `p0` and `p1`, and of its
/// first subject, `s000`.
const P0: TermCode = 107;
const P1: TermCode = 108;
const S000: TermCode = 109;

/// 2,300 distinct quads in three graphs ([`numbered_graph`]): `p0` over
/// `i` in `0..2000`, subject `s{i % 500:03}`, object
/// `"a{(i % 500 + i / 500) % 4}"`, graph `i % 3`; and `p1` over `i` in
/// `0..300`, subject `s{i:03}`, object `"b{(299 - i) % 100:02}"`, graph
/// `i % 2`. Their codes: 0 the default graph, 1..=4 `a0`..`a3`, 5..=104
/// `b00`..`b99`, 105 `g1`, 106 `g2`, 107 `p0`, 108 `p1` and 109..=608
/// `s000`..`s499`. Objects do not ascend with subjects.
fn aggregate_quads() -> Vec<Quad> {
    let quad = |s: usize, p: &str, o: String, g: usize| {
        let s = format!("http://example.org/s{s:03}");
        make_quad(
            &s,
            &format!("http://example.org/{p}"),
            &o,
            numbered_graph(g),
        )
    };
    let p0 = (0..2000).map(|i| {
        quad(
            i % 500,
            "p0",
            format!("a{}", (i % 500 + i / 500) % 4),
            i % 3,
        )
    });
    let p1 = (0..300).map(|i| quad(i, "p1", format!("b{:02}", (299 - i) % 100), i % 2));
    p0.chain(p1).collect()
}

/// The probe of the codes `(s, p, o, g)`.
fn probe_of([s, p, o, g]: [Option<TermCode>; 4]) -> Probe {
    Probe::from(CodePattern::new(s, p, o, g))
}

/// The probe of predicate code `p` alone.
fn of_predicate(p: TermCode) -> Probe {
    probe_of([None, Some(p), None, None])
}

/// `store`'s bounds of `column` over `probe`'s rows.
async fn code_bounds(
    store: &VortexRdfStore,
    probe: &Probe,
    column: QuadColumn,
) -> Option<(TermCode, TermCode)> {
    store.probe_code_bounds(probe, column).await.unwrap()
}

/// Every column's bounds over `probe` on `store` are the least and the
/// greatest code of that column of the rows read whole, `None` without a
/// row.
pub(super) async fn assert_bounds_of_rows(store: &VortexRdfStore, probe: &Probe, tag: &str) {
    let rows = probe_rows(store, probe).await;
    for column in QuadColumn::ALL {
        let codes = || rows.iter().map(|row| row[column.index()]);
        let want = codes().min().zip(codes().max());
        let got = code_bounds(store, probe, column).await;
        assert_eq!(got, want, "{tag}: {column:?} of {probe:?}");
    }
}

/// `store`'s distinct codes of `column` over `probe`'s rows, each beside its
/// rows, in the order answered.
pub(super) async fn code_counts(
    store: &VortexRdfStore,
    probe: &Probe,
    column: QuadColumn,
) -> Vec<(TermCode, u64)> {
    let (codes, counts) = store.probe_value_counts(probe, column).await.unwrap();
    assert_eq!(codes.len(), counts.len(), "{column:?} of {probe:?}");
    codes.iter().copied().zip(counts.iter().copied()).collect()
}

/// Every column's value counts over `probe` on `store` are
/// [`columns::value_counts`] of that column of the rows read whole, sorted
/// by code, whether a sorted run is searched for its codes wherever its rows
/// are as many as they (`ROWS_PER_SEARCHED_CODE` forced to 1) or as the
/// constant itself decides.
pub(super) async fn assert_counts_of_rows(store: &VortexRdfStore, probe: &Probe, tag: &str) {
    let rows = probe_rows(store, probe).await;
    for column in QuadColumn::ALL {
        let codes: Vec<TermCode> = rows.iter().map(|row| row[column.index()]).collect();
        let (codes, counts) = columns::value_counts(&codes);
        let mut want: Vec<_> = codes.iter().copied().zip(counts.iter().copied()).collect();
        want.sort_unstable();
        for rows_a_code in [None, Some(1)] {
            let _forced = rows_a_code.map(ForcedRowsPerSearchedCode::set);
            let got = code_counts(store, probe, column).await;
            assert_eq!(
                got, want,
                "{tag}: {column:?} of {probe:?}, {rows_a_code:?} rows a code"
            );
        }
    }
}

/// A receiver of the reads, what it is, and the probes asked of it.
type Asked = (String, VortexRdfStore, Vec<Probe>);

/// What the differential tests ask over [`aggregate_quads`] under `indexes`,
/// each residency's store and two views of it as the receivers. Of a store:
/// patterns binding no slot, each slot, five sets of them and a code past
/// the dictionary; as they are, windowed (inside the match, to no row and
/// past its end), kept on `o` and `s`, and both. Of the views, a predicate's
/// match and that match kept to a range of objects, which no located run
/// answers: probes of codes, of a keep and of terms of every column, one
/// beside a code and two windowed. Keep the `TempDir` alive while the stores
/// are used.
async fn asked_under(indexes: Indexes) -> (tempfile::TempDir, Vec<Asked>) {
    const MASKS: [u8; 10] = [
        0b0000, 0b0001, 0b0010, 0b0100, 0b1000, 0b0011, 0b0110, 0b1010, 0b0101, 0b1111,
    ];
    let (dir, stores) = residencies(
        &aggregate_quads(),
        LayoutStrategy::Dictionary,
        indexes.clone(),
    )
    .await;
    let mut asked = Vec::new();
    for (residency, store) in stores {
        let tag = format!("{indexes:?}, {residency}");
        let all = row_list(&store).await;
        let past = store.dict_reader().unwrap().len() as TermCode + 7;
        let mut patterns = vec![[None, None, Some(past), None]];
        for quad in [all[0], all[2 * all.len() / 3]] {
            patterns
                .extend(MASKS.map(|mask| {
                    std::array::from_fn(|i| (mask & (1 << i) != 0).then_some(quad[i]))
                }));
        }
        let probes = patterns.into_iter().flat_map(narrowings).collect();
        let matched = matched_view(&store, None, Some(&iri("p0")), None, None).await;
        let kept = matched
            .keep(QuadColumn::O, &Keep::range(1..3))
            .await
            .unwrap();
        asked.push((tag.clone(), store, probes));
        for (view, what) in [(matched, "a match"), (kept, "a kept match")] {
            let first = row_list(&view).await[0][0];
            let graph = |g| Probe::new(None, None, None, Some(g));
            let probes = vec![
                Probe::default(),
                probe_of([Some(first), None, None, None]),
                Probe::new(Some(iri_subject("s000")), None, None, None),
                Probe::default().keep(QuadColumn::S, Keep::range(150..400)),
                of_term("p0"),
                of_term("p1"),
                Probe::new(None, None, Some(plain_literal("a1")), None),
                graph(GraphName::DefaultGraph),
                graph(numbered_graph(1)),
                Probe {
                    subject: Some(Slot::Term(iri_subject("s000"))),
                    predicate: Some(Slot::Code(P0)),
                    ..Probe::default()
                },
                of_term("p0").window(3, Some(100)),
                of_term("p0").window(5_000, None),
            ];
            asked.push((format!("{tag}, {what}"), view, probes));
        }
    }
    (dir, asked)
}

/// The probe of `pattern` as it is, windowed, kept, and both.
fn narrowings(pattern: [Option<TermCode>; 4]) -> [Probe; 10] {
    let probe = || probe_of(pattern);
    [
        probe(),
        probe().window(3, Some(100)),
        probe().window(0, Some(0)),
        probe().window(5_000, None),
        probe().window(usize::MAX, Some(1)),
        probe().keep(QuadColumn::O, Keep::ranges([1..3, 60..70])),
        probe().keep(QuadColumn::O, Keep::set([2])),
        probe().keep(QuadColumn::S, Keep::range(150..400)),
        probe()
            .keep(QuadColumn::O, Keep::range(2..4))
            .window(3, Some(100)),
        probe()
            .keep(QuadColumn::S, Keep::range(150..400))
            .window(2, Some(5)),
    ]
}

/// A column of a probe's rows with its bounds and its value counts, written
/// by hand.
struct Written {
    probe: Probe,
    column: QuadColumn,
    bounds: (TermCode, TermCode),
    counts: Vec<(TermCode, u64)>,
}

/// The answers worked out by hand from [`aggregate_quads`].
fn written() -> Vec<Written> {
    let each = |codes: std::ops::RangeInclusive<TermCode>, rows: u64| -> Vec<(TermCode, u64)> {
        codes.map(|code| (code, rows)).collect()
    };
    let of = |probe, column, bounds, counts| Written {
        probe,
        column,
        bounds,
        counts,
    };
    let of_s000 = probe_of([Some(S000), None, None, None]);
    let of_pair = probe_of([Some(S000), Some(P0), None, None]);
    let (p0, p1) = (of_predicate(P0), of_predicate(P1));
    vec![
        of(p0.clone(), QuadColumn::O, (1, 4), each(1..=4, 500)),
        of(p0.clone(), QuadColumn::S, (109, 608), each(109..=608, 4)),
        of(
            p0.clone(),
            QuadColumn::G,
            (0, 106),
            vec![(0, 667), (105, 667), (106, 666)],
        ),
        of(p1, QuadColumn::O, (5, 104), each(5..=104, 3)),
        of(of_s000, QuadColumn::P, (107, 108), vec![(107, 4), (108, 1)]),
        of(of_pair, QuadColumn::O, (1, 4), each(1..=4, 1)),
        of(
            Probe::default(),
            QuadColumn::G,
            (0, 106),
            vec![(0, 817), (105, 817), (106, 666)],
        ),
        of(p0, QuadColumn::P, (107, 107), vec![(107, 2000)]),
    ]
}

/// A by-reference store of [`aggregate_quads`] over a base not sorted by
/// subject, on file and read into memory: an unstamped file of the quads
/// rotated by 7 rows, so that a predicate's first row and its last hold
/// neither its least nor its greatest subject. Keep the `TempDir` alive
/// while the stores are used.
async fn unsorted_reference_stores() -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 2]) {
    let (dir, path) = write_unsorted_reference_store_file(&aggregate_quads(), 7).await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    (dir, stores)
}

/// The probe of predicate `p0`, whole and in two windows.
fn windows_of_p0() -> [Probe; 3] {
    let whole = of_predicate(P0);
    [
        whole.clone(),
        whole.clone().window(3, Some(100)),
        whole.window(450, Some(900)),
    ]
}

/// The probe of the predicate term `p` alone.
fn of_term(p: &str) -> Probe {
    Probe::new(None, Some(iri(p)), None, None)
}

/// The ends each `RunEndsRead` of `rec` names, in order.
fn ends_read(rec: &Recorder) -> Vec<(u64, u64)> {
    rec.picked(|event| match event {
        Event::RunEndsRead { first, last } => Some((*first, *last)),
        _ => None,
    })
}

/// The `hashed` of each `ColumnPassed` of `rec`, in order.
fn passes(rec: &Recorder) -> Vec<bool> {
    rec.picked(|event| match event {
        Event::ColumnPassed { hashed } => Some(*hashed),
        _ => None,
    })
}

/// The codes each `RunCodesSearched` of `rec` counts, in order.
fn codes_searched(rec: &Recorder) -> Vec<u64> {
    rec.picked(|event| match event {
        Event::RunCodesSearched(codes) => Some(*codes),
        _ => None,
    })
}

/// The events of `rec` that read more of a store's rows than a sorted run's
/// two ends.
fn rows_read(rec: &Recorder) -> Vec<Event> {
    rec.picked(|event| {
        matches!(
            event,
            Event::LocatedBlock(_)
                | Event::LocatedVortexRead(_)
                | Event::LocatedIdsTaken(_)
                | Event::LocatedKeepRead(_)
                | Event::CheckRead(_)
                | Event::CheckTaken { .. }
                | Event::ReferenceGraphRead(_)
                | Event::ChunkStream
                | Event::CodesDecoded(_)
                | Event::PointCodesRead(_)
                | Event::ListedColumnRead { .. }
                | Event::Gather { .. }
                | Event::ViewLocated
                | Event::RowScan
                | Event::FilteredScan
                | Event::ColumnPassed { .. }
        )
        .then(|| event.clone())
    })
}

/// The bounds of every column are those of the rows read whole, for every
/// probe and receiver of [`asked_under`] each index set.
#[tokio::test]
async fn test_code_bounds_equal_the_rows_read_whole() {
    for indexes in index_sets() {
        let (_dir, asked) = asked_under(indexes).await;
        for (tag, store, probes) in &asked {
            for probe in probes {
                assert_bounds_of_rows(store, probe, tag).await;
            }
        }
    }
}

/// The bounds worked out by hand from the quads, on each index set and
/// residency.
#[tokio::test]
async fn test_code_bounds_are_those_written() {
    let quads = aggregate_quads();
    let written = written();
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            for case in &written {
                assert_eq!(
                    code_bounds(store, &case.probe, case.column).await,
                    Some(case.bounds),
                    "{indexes:?}, {residency}: {:?} of {:?}",
                    case.column,
                    case.probe
                );
            }
        }
    }
}

/// A run with nothing left to check is read, for the column its table
/// sorts, at the two ends of the probe's window and nowhere else: a
/// predicate's objects by copy, whole, windowed and kept to a range, and a
/// subject's predicates and a pair's objects in the quad table under every
/// index set.
#[tokio::test]
async fn test_the_ends_of_a_sorted_run_are_all_that_is_read() {
    if !locate_enabled() {
        return;
    }
    let quads = aggregate_quads();
    let objects = of_predicate(P0);
    let by_copy = [
        (objects.clone(), QuadColumn::O, (0, 1999), (1, 4)),
        (
            objects.clone().window(450, Some(100)),
            QuadColumn::O,
            (450, 549),
            (1, 2),
        ),
        (
            objects.keep(QuadColumn::O, Keep::range(2..4)),
            QuadColumn::O,
            (500, 1499),
            (2, 3),
        ),
    ];
    let in_every_store = [
        (
            probe_of([Some(S000), Some(P0), None, None]),
            QuadColumn::O,
            (0, 3),
            (1, 4),
        ),
        (
            probe_of([Some(S000), None, None, None]),
            QuadColumn::P,
            (0, 4),
            (107, 108),
        ),
    ];
    for indexes in index_sets() {
        let copied = indexes.contains(&IndexType::SecondaryByCopy);
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let cases = by_copy.iter().filter(|_| copied).chain(&in_every_store);
            for (probe, column, ends, want) in cases {
                let tag = format!("{indexes:?}, {residency}: {column:?} of {probe:?}");
                let rec = Recorder::start();
                assert_eq!(
                    code_bounds(store, probe, *column).await,
                    Some(*want),
                    "{tag}"
                );
                assert_eq!(ends_read(&rec), [*ends], "{tag}");
                assert_eq!(rows_read(&rec), Vec::<Event>::new(), "{tag}");
            }
        }
    }
}

/// A predicate's run by reference lists its rows in base order, sorted by
/// subject and by nothing else: its two ends bound the subjects, one end a
/// window of one row, while the objects take a pass.
#[tokio::test]
async fn test_a_reference_run_ends_only_its_subjects() {
    if !locate_enabled() {
        return;
    }
    let quads = aggregate_quads();
    let reference = IndexConfig::Reference.types();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, reference).await;
    let whole = of_predicate(P0);
    let row = whole.clone().window(7, Some(1));
    for (residency, store) in &stores {
        for (probe, column, want, ends, passed) in [
            (&whole, QuadColumn::S, (109, 608), vec![(0, 1999)], vec![]),
            (&whole, QuadColumn::O, (1, 4), vec![], vec![false]),
            (&row, QuadColumn::S, (110, 110), vec![(7, 7)], vec![]),
        ] {
            let tag = format!("{residency}: {column:?} of {probe:?}");
            let rec = Recorder::start();
            assert_eq!(code_bounds(store, probe, column).await, Some(want), "{tag}");
            assert_eq!(ends_read(&rec), ends, "{tag}");
            assert_eq!(passes(&rec), passed, "{tag}");
        }
    }
}

/// A by-reference run over a base not sorted by subject
/// ([`unsorted_reference_stores`]) has no ends, not even for its subjects:
/// they take a pass, and every column's bounds are those of the rows read
/// whole.
#[tokio::test]
async fn test_a_reference_run_over_an_unsorted_base_has_no_ends() {
    let (_dir, stores) = unsorted_reference_stores().await;
    for (residency, store) in &stores {
        for probe in windows_of_p0() {
            assert_bounds_of_rows(store, &probe, residency).await;
            let rec = Recorder::start();
            code_bounds(store, &probe, QuadColumn::S).await.unwrap();
            assert!(ends_read(&rec).is_empty(), "{residency}: {probe:?}");
            assert_eq!(passes(&rec), [false], "{residency}: {probe:?}");
        }
        assert_eq!(
            code_bounds(store, &of_predicate(P0), QuadColumn::S).await,
            Some((109, 608)),
            "{residency}"
        );
    }
}

/// A probe of terms is answered as the probe of their codes: every column's
/// bounds on each index set and residency, a predicate's objects by copy at
/// the run's two ends alone. A term the dictionary lacks has no bounds in
/// any column, and no run or pass is read for it.
#[tokio::test]
async fn test_a_probe_of_terms_is_read_as_its_codes_are() {
    let quads = aggregate_quads();
    let (terms, lacking) = (of_term("p0"), of_term("p9"));
    for indexes in index_sets() {
        let copied = indexes.contains(&IndexType::SecondaryByCopy);
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let tag = format!("{indexes:?}, {residency}");
            assert_bounds_of_rows(store, &terms, &tag).await;
            for column in QuadColumn::ALL {
                let of_codes = code_bounds(store, &of_predicate(P0), column).await;
                let rec = Recorder::start();
                let bounds = code_bounds(store, &terms, column).await;
                assert!(bounds.is_some(), "{tag}: {column:?}");
                assert_eq!(bounds, of_codes, "{tag}: {column:?}");
                if copied && column == QuadColumn::O && locate_enabled() {
                    assert_eq!(ends_read(&rec), [(0, 1999)], "{tag}");
                    assert_eq!(rows_read(&rec), Vec::<Event>::new(), "{tag}");
                }
                drop(rec);
                let rec = Recorder::start();
                let bounds = code_bounds(store, &lacking, column).await;
                assert_eq!(bounds, None, "{tag}: {column:?} of a term it lacks");
                if locate_enabled() {
                    assert!(ends_read(&rec).is_empty(), "{tag}: a run's ends read");
                    assert!(passes(&rec).is_empty(), "{tag}: a pass");
                }
            }
        }
    }
}

/// 9,000 quads `s{i:04} p0 "a{i % 9}"`, each in the default graph, whose
/// code every row of the graph column so holds: a zone's rows and more, so a
/// run of them checked against the graph asks the statistics.
fn one_graph_quads() -> Vec<Quad> {
    (0..9_000)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:04}"),
                "http://example.org/p0",
                &format!("a{}", i % 9),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// A check the statistics settle for every row leaves a run its ends: a
/// predicate's objects by copy, bound to the default graph, which holds
/// every one of the 9,000 quads.
#[tokio::test]
async fn test_a_graph_every_quad_is_in_leaves_the_ends() {
    if !locate_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let quads = one_graph_quads();
    let copy = IndexConfig::Copy.types();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, copy).await;
    for (residency, store) in &stores {
        let [_, p, _, g] = row_list(store).await[0];
        let probe = probe_of([None, Some(p), None, Some(g)]);
        let rec = Recorder::start();
        assert_eq!(
            code_bounds(store, &probe, QuadColumn::O).await,
            Some((1, 9)),
            "{residency}"
        );
        assert_eq!(ends_read(&rec), [(0, 8_999)], "{residency}");
        let blocks = rec.count_where(|event| matches!(event, Event::LocatedBlock(_)));
        assert_eq!(blocks, 0, "{residency}");
    }
}

/// The statistics are asked only where a run's ends could answer: the
/// subjects of a predicate's run by copy, which sorts the objects, are read
/// from its first rows without them, where the objects' bounds ask them once
/// for the ends. A window of no row asks and reads nothing at all, not the
/// code of its term.
#[tokio::test]
async fn test_statistics_are_asked_only_for_a_columns_ends() {
    if !locate_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let copy = IndexConfig::Copy.types();
    let (_dir, stores) = residencies(&one_graph_quads(), LayoutStrategy::Dictionary, copy).await;
    for (residency, store) in &stores {
        let [_, p, _, g] = row_list(store).await[0];
        let window = probe_of([None, Some(p), None, Some(g)]).window(0, Some(100));
        assert_bounds_of_rows(store, &window, residency).await;
        for (column, asked) in [(QuadColumn::S, 0), (QuadColumn::O, 1)] {
            let tag = format!("{residency}: {column:?}");
            let rec = Recorder::start();
            code_bounds(store, &window, column).await.unwrap();
            assert_eq!(rec.count(&Event::StatisticsAsked), asked, "{tag}");
            let ends = vec![(0, 99); asked];
            assert_eq!(ends_read(&rec), ends, "{tag}");
            if asked == 0 {
                let read = rec.count_where(|event| {
                    matches!(event, Event::FooterBounds(_) | Event::ZoneMapRead)
                });
                assert_eq!(read, 0, "{tag}: statistics read");
            }
        }
        let term = Probe::new(None, Some(iri("p0")), None, None);
        for none in [window.window(0, Some(0)), term.window(3, Some(0))] {
            for column in QuadColumn::ALL {
                let rec = Recorder::start();
                assert_eq!(code_bounds(store, &none, column).await, None);
                assert_eq!(rec.events(), [], "{residency}: {column:?} of {none:?}");
            }
        }
    }
}

/// A column the pattern binds has its bounds from the match holding a row,
/// the bound code twice, or `None`, and its value counts from the count of
/// the match, the bound code beside its rows, or nothing: for either, no
/// run's ends are read, no code is searched and no pass is made. A code the
/// probe gives is looked up nowhere: each read prepares the patterns its
/// count does, and no other.
#[tokio::test]
async fn test_a_bound_columns_aggregates_read_no_run() {
    let quads = aggregate_quads();
    // `s400` has no quad of `p1`.
    let unmatched = probe_of([Some(S000 + 400), Some(P1), None, None]);
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            for (probe, want, want_counts) in [
                (&of_predicate(P0), Some((P0, P0)), vec![(P0, 2000)]),
                (&of_predicate(P0).window(0, Some(0)), None, vec![]),
                (&unmatched, None, vec![]),
            ] {
                let tag = format!("{indexes:?}, {residency}: {probe:?}");
                let rec = Recorder::start();
                assert_eq!(
                    code_bounds(store, probe, QuadColumn::P).await,
                    want,
                    "{tag}"
                );
                assert_eq!(
                    code_counts(store, probe, QuadColumn::P).await,
                    want_counts,
                    "{tag}"
                );
                assert!(ends_read(&rec).is_empty(), "{tag}: a run's ends read");
                assert!(codes_searched(&rec).is_empty(), "{tag}: codes searched");
                assert!(passes(&rec).is_empty(), "{tag}: a pass");
            }
            let probe = of_predicate(P0);
            let rec = Recorder::start();
            assert_eq!(store.count_probe(&probe).await.unwrap(), 2000);
            let counted = rec.count(&Event::PatternPrepared);
            drop(rec);
            let rec = Recorder::start();
            code_bounds(store, &probe, QuadColumn::P).await;
            code_counts(store, &probe, QuadColumn::P).await;
            assert_eq!(
                rec.count(&Event::PatternPrepared),
                2 * counted,
                "{indexes:?}, {residency}: patterns prepared"
            );
        }
    }
}

/// On a view narrowed to some rows, as on the store itself, a column the
/// probe binds, to a term or a code, has its bounds and its value counts from
/// the count of the match: no run's ends are read, no code is searched and no
/// pass is made.
#[tokio::test]
async fn test_a_bound_column_of_a_narrowed_view_is_only_counted() {
    let quads = aggregate_quads();
    let graph = |g: GraphName| Probe::new(None, None, None, Some(g));
    let pair = Probe {
        subject: Some(Slot::Term(iri_subject("s000"))),
        predicate: Some(Slot::Code(P0)),
        ..Probe::default()
    };
    let probes = [
        (of_term("p0"), QuadColumn::P),
        (
            Probe::new(Some(iri_subject("s000")), None, None, None),
            QuadColumn::S,
        ),
        (
            Probe::new(None, None, Some(plain_literal("a1")), None),
            QuadColumn::O,
        ),
        (graph(GraphName::DefaultGraph), QuadColumn::G),
        (graph(numbered_graph(1)), QuadColumn::G),
        (pair.clone(), QuadColumn::S),
        (pair, QuadColumn::P),
        (of_term("p0").window(3, Some(10)), QuadColumn::P),
        (
            of_term("p0").keep(QuadColumn::S, Keep::range(150..400)),
            QuadColumn::P,
        ),
        (of_term("p9"), QuadColumn::P),
    ];
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let matched = matched_view(store, None, Some(&iri("p0")), None, None).await;
            let kept = matched
                .keep(QuadColumn::O, &Keep::range(1..3))
                .await
                .unwrap();
            let window = store.window(100, 1_000).await.unwrap();
            let thirds = NonZeroUsize::new(3).unwrap();
            let part = store.partitions(thirds).await.unwrap().swap_remove(1);
            assert_eq!(
                code_counts(&matched, &of_term("p0"), QuadColumn::P).await,
                [(P0, 2000)],
                "{indexes:?}, {residency}"
            );
            let narrowed = [
                ("a match", matched),
                ("a kept match", kept),
                ("a window", window),
                ("a partition", part),
            ];
            let mut found = vec![false; probes.len()];
            let receivers = std::iter::once(("the store", store))
                .chain(narrowed.iter().map(|(what, view)| (*what, view)));
            for (what, view) in receivers {
                for (at, (probe, column)) in probes.iter().enumerate() {
                    let tag = format!("{indexes:?}, {residency}, {what}: {column:?} of {probe:?}");
                    let rows = probe_rows(view, probe).await;
                    let code = rows.first().map(|row| row[column.index()]);
                    assert!(
                        rows.iter().all(|row| Some(row[column.index()]) == code),
                        "{tag}: one code"
                    );
                    found[at] |= what != "the store" && code.is_some();
                    let want: Vec<_> = code
                        .map(|code| (code, rows.len() as u64))
                        .into_iter()
                        .collect();
                    let rec = Recorder::start();
                    assert_eq!(
                        code_bounds(view, probe, *column).await,
                        code.map(|code| (code, code)),
                        "{tag}"
                    );
                    assert_eq!(code_counts(view, probe, *column).await, want, "{tag}");
                    assert!(passes(&rec).is_empty(), "{tag}: a pass");
                    assert!(ends_read(&rec).is_empty(), "{tag}: a run's ends read");
                    assert!(codes_searched(&rec).is_empty(), "{tag}: codes searched");
                }
            }
            // Every probe but the last, of a term the dictionary lacks, has a
            // row on a narrowed view.
            let mut want = vec![true; probes.len()];
            want[probes.len() - 1] = false;
            assert_eq!(found, want, "{indexes:?}, {residency}");
        }
    }
}

/// A store whose terms are no codes refuses the read, naming it.
#[tokio::test]
async fn test_code_bounds_need_a_dictionary() {
    let store = built_store(aggregate_quads(), LayoutStrategy::Default, vec![]).await;
    let refused = store
        .probe_code_bounds(&Probe::default(), QuadColumn::O)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("probe_code_bounds needs the Dictionary layout"),
        "{refused}"
    );
}

/// The value counts of every column are those of the rows read whole, a
/// sorted run searched for its codes or passed over: for every probe and
/// receiver of [`asked_under`] each index set, for a by-reference run over a
/// base not sorted by subject, whole and windowed, and for a probe of a term
/// the dictionary holds and of one it lacks, which has no code.
#[tokio::test]
async fn test_value_counts_equal_the_rows_read_whole() {
    for indexes in index_sets() {
        let (_dir, asked) = asked_under(indexes).await;
        for (tag, store, probes) in &asked {
            for probe in probes.iter().chain(&[of_term("p0"), of_term("p9")]) {
                assert_counts_of_rows(store, probe, tag).await;
            }
            for column in QuadColumn::ALL {
                let lacking = code_counts(store, &of_term("p9"), column).await;
                assert_eq!(lacking, [], "{tag}: {column:?} of a term it lacks");
            }
        }
    }
    let (_dir, stores) = unsorted_reference_stores().await;
    for (residency, store) in &stores {
        for probe in windows_of_p0() {
            assert_counts_of_rows(store, &probe, residency).await;
        }
    }
}

/// The value counts worked out by hand from the quads, on each index set and
/// residency.
#[tokio::test]
async fn test_value_counts_are_those_written() {
    let quads = aggregate_quads();
    let written = written();
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            for case in &written {
                assert_eq!(
                    code_counts(store, &case.probe, case.column).await,
                    case.counts,
                    "{indexes:?}, {residency}: {:?} of {:?}",
                    case.column,
                    case.probe
                );
            }
        }
    }
}

/// The rows a run has for each code it may hold choose how its codes are
/// counted: 2,000 rows of 4 objects by copy at the boundaries, up to 500
/// rows a searched code, and by a pass past it, as by the constant itself;
/// 300 rows of 100 objects, fewer than one searched code is worth, by a pass
/// with no end read. A column no two ends bound takes a pass without them,
/// hashed where its codes descend: by copy the subjects, which start again
/// with each object, by reference the objects, which start again with each
/// subject. A reference run's subjects ascend, so their pass hashes nothing.
#[tokio::test]
async fn test_the_rows_a_code_choose_boundaries_or_a_pass() {
    if !locate_enabled() {
        return;
    }
    let quads = aggregate_quads();
    let (p0, p1) = (of_predicate(P0), of_predicate(P1));
    // What is forced, the probe and its column, and the ends read, the codes
    // searched and the passes made.
    let by_copy = [
        (
            None,
            &p0,
            QuadColumn::O,
            vec![(0, 1999)],
            vec![],
            vec![false],
        ),
        (
            Some(500),
            &p0,
            QuadColumn::O,
            vec![(0, 1999)],
            vec![4],
            vec![],
        ),
        (
            Some(501),
            &p0,
            QuadColumn::O,
            vec![(0, 1999)],
            vec![],
            vec![false],
        ),
        (None, &p1, QuadColumn::O, vec![], vec![], vec![false]),
        (None, &p0, QuadColumn::S, vec![], vec![], vec![true]),
    ];
    let by_reference = [
        (None, &p0, QuadColumn::S, vec![], vec![], vec![false]),
        (None, &p0, QuadColumn::O, vec![], vec![], vec![true]),
    ];
    for (config, cases) in [
        (IndexConfig::Copy, &by_copy[..]),
        (IndexConfig::Reference, &by_reference[..]),
    ] {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, config.types()).await;
        for (residency, store) in &stores {
            for (rows_a_code, probe, column, ends, searched, passed) in cases {
                let name = config.name();
                let tag = format!("{name}, {residency}: {column:?} of {probe:?}, {rows_a_code:?}");
                let _forced = rows_a_code.map(ForcedRowsPerSearchedCode::set);
                let rec = Recorder::start();
                code_counts(store, probe, *column).await;
                assert_eq!(ends_read(&rec), *ends, "{tag}");
                assert_eq!(codes_searched(&rec), *searched, "{tag}");
                assert_eq!(passes(&rec), *passed, "{tag}");
                if !searched.is_empty() {
                    assert_eq!(rows_read(&rec), Vec::<Event>::new(), "{tag}");
                }
            }
        }
    }
}

/// The codes a run may hold are at most the objects its predicate is counted
/// to have, however far apart their codes: 1,500 rows of `"a"` and `"z"`,
/// between whose codes lie the 100 objects of another predicate, are counted
/// at their two boundaries.
#[tokio::test]
async fn test_a_predicates_counted_objects_bound_its_codes() {
    if !locate_enabled() {
        return;
    }
    let quad = |i: usize, p: &str, o: &str| {
        let s = format!("http://example.org/s{i:03}");
        let p = format!("http://example.org/{p}");
        make_quad(&s, &p, o, GraphName::DefaultGraph)
    };
    let ends = (0..750).flat_map(|i| ["a", "z"].map(|o| quad(i, "p0", o)));
    let between = (0..100).map(|i| quad(i, "p1", &format!("b{i:02}")));
    let quads: Vec<Quad> = ends.chain(between).collect();
    let copy = IndexConfig::Copy.types();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, copy).await;
    for (residency, store) in &stores {
        let rec = Recorder::start();
        let counts = code_counts(store, &of_term("p0"), QuadColumn::O).await;
        assert_eq!(counts, [(1, 750), (102, 750)], "{residency}");
        assert_eq!(codes_searched(&rec), [2], "{residency}");
        assert!(passes(&rec).is_empty(), "{residency}: a pass");
    }
}

/// A window cuts the first and the last code's rows of a run read at its
/// boundaries; one that keeps no row, by its limit or past the run's end,
/// has no code and reads no end.
#[tokio::test]
async fn test_a_window_cuts_the_runs_boundaries() {
    let _forced = ForcedRowsPerSearchedCode::set(1);
    let copy = IndexConfig::Copy.types();
    let (_dir, stores) = residencies(&aggregate_quads(), LayoutStrategy::Dictionary, copy).await;
    let whole = of_predicate(P0);
    for (residency, store) in &stores {
        for (offset, limit, want, searched) in [
            (450, Some(100), vec![(1, 50), (2, 50)], vec![2]),
            (0, Some(0), vec![], vec![]),
            (2_000, None, vec![], vec![]),
        ] {
            let tag = format!("{residency}: {offset}, {limit:?}");
            let window = whole.clone().window(offset, limit);
            let rec = Recorder::start();
            let counts = code_counts(store, &window, QuadColumn::O).await;
            assert_eq!(counts, want, "{tag}");
            if locate_enabled() {
                assert_eq!(codes_searched(&rec), searched, "{tag}");
                assert_eq!(ends_read(&rec).len(), searched.len(), "{tag}");
            }
        }
    }
}

/// A search that reaches a leaf without a probe leaves the run to a pass,
/// what the searches before it found dropped: a pair's 12 rows of 4 objects,
/// the last 6 in such a leaf.
#[tokio::test]
async fn test_a_leaf_that_declines_a_search_leaves_the_pass() {
    let _forced = ForcedRowsPerSearchedCode::set(1);
    let mut quads = Vec::new();
    for s in ["s0", "s1"] {
        for o in 0..4 {
            quads.extend((0..3).map(|g| {
                make_quad(
                    &format!("http://example.org/{s}"),
                    "http://example.org/p0",
                    &format!("a{o}"),
                    numbered_graph(g),
                )
            }));
        }
    }
    let unprobed = Some(Unprobed::LastChunk("o"));
    let (_dir, path) = write_chunked_store(&quads, 6, None, false, unprobed).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let pair = Probe::new(Some(iri_subject("s1")), Some(iri("p0")), None, None);
    let rec = Recorder::start();
    let counts = code_counts(&store, &pair, QuadColumn::O).await;
    assert_eq!(counts, [(1, 3), (2, 3), (3, 3), (4, 3)]);
    if !locate_enabled() {
        return;
    }
    // Its ends read, the run was to be searched: only a search turned it to
    // the pass.
    assert_eq!(ends_read(&rec), [(12, 23)]);
    assert_eq!(passes(&rec), [false]);
    assert_eq!(codes_searched(&rec), Vec::<u64>::new());
}

/// The statistics are asked only where a run's rows are enough for its
/// boundaries: 100 of a checked run are passed over without them, where all
/// 9,000, of 9 objects, ask them once, which settles the check and leaves
/// the boundaries. A window of no row asks and reads nothing at all, not the
/// code of its term.
#[tokio::test]
async fn test_statistics_are_asked_only_for_a_runs_boundaries() {
    if !locate_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let copy = IndexConfig::Copy.types();
    let (_dir, stores) = residencies(&one_graph_quads(), LayoutStrategy::Dictionary, copy).await;
    for (residency, store) in &stores {
        let [_, p, _, g] = row_list(store).await[0];
        let whole = probe_of([None, Some(p), None, Some(g)]);
        let few = whole.clone().window(0, Some(100));
        for (probe, asked, searched, passed) in
            [(&few, 0, vec![], vec![false]), (&whole, 1, vec![9], vec![])]
        {
            let tag = format!("{residency}: {probe:?}");
            let rec = Recorder::start();
            code_counts(store, probe, QuadColumn::O).await;
            assert_eq!(rec.count(&Event::StatisticsAsked), asked, "{tag}");
            assert_eq!(ends_read(&rec).len(), asked, "{tag}");
            assert_eq!(codes_searched(&rec), searched, "{tag}");
            assert_eq!(passes(&rec), passed, "{tag}");
        }
        for none in [whole.window(0, Some(0)), of_term("p0").window(3, Some(0))] {
            for column in QuadColumn::ALL {
                let rec = Recorder::start();
                assert_eq!(code_counts(store, &none, column).await, []);
                assert_eq!(rec.events(), [], "{residency}: {column:?} of {none:?}");
            }
        }
    }
}

/// Both reads on file yield to the runtime between the blocks of their work
/// (forced here to 100 rows), so a cancel raced with one lands mid-read and
/// its worker is not held throughout, once a block past the first: 2,000
/// rows of a located run passed over, ascending or hashed, 19 times, and by
/// reference 19 more, in the one read of their row ids; the 2,300 the
/// general match reads, 22; and 100 codes searched at the boundaries, 3 rows
/// each, twice, after the 34th and the 68th. A narrowed view's 2,000 rows,
/// which no located run reads, yield 19 times at least. A read of a block or
/// less, two codes searched for the cost of less than one among them, returns
/// on its first poll, and so does every read in memory. Each answers what it
/// answers without the hook.
#[tokio::test]
async fn test_a_long_read_on_file_yields_between_blocks() {
    if !locate_enabled() {
        return;
    }
    let quads = aggregate_quads();
    let (p0, p1) = (of_predicate(P0), of_predicate(P1));
    let all = Probe::default();
    // Of two objects each, `a0` up to row 500 of the run by copy and `a1`
    // after it.
    let (block, less) = (
        p0.clone().window(450, Some(100)),
        p0.clone().window(475, Some(50)),
    );
    // The probe, its column, the rows a searched code is forced to, and the
    // yields of its counts and, where they pass over the column, its bounds.
    let by_copy = [
        (&p1, QuadColumn::O, 3, 2, 0),
        (&p0, QuadColumn::S, 3, 19, 19),
        (&all, QuadColumn::G, 3, 22, 22),
        (&block, QuadColumn::O, 40, 0, 0),
        (&block, QuadColumn::S, 3, 0, 0),
        (&less, QuadColumn::O, 20, 0, 0),
        (&less, QuadColumn::S, 3, 0, 0),
    ];
    let by_reference = [
        (&p0, QuadColumn::S, 3, 38, 0),
        (&p0, QuadColumn::O, 3, 38, 38),
        (&all, QuadColumn::S, 3, 22, 22),
        (&less, QuadColumn::O, 3, 0, 0),
    ];
    let mut wrong = Vec::new();
    for (config, cases) in [
        (IndexConfig::Copy, &by_copy[..]),
        (IndexConfig::Reference, &by_reference[..]),
    ] {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, config.types()).await;
        for (residency, store) in &stores {
            for &(probe, column, rows_a_code, counts_yield, bounds_yield) in cases {
                let name = config.name();
                let tag = format!("{name}, {residency}: {column:?} of {probe:?}");
                let _rows_a_code = ForcedRowsPerSearchedCode::set(rows_a_code);
                let counts = code_counts(store, probe, column).await;
                let bounds = code_bounds(store, probe, column).await;
                let _every = ForcedYieldRows::set(100);
                let (got, counts_pending) = polled(code_counts(store, probe, column));
                assert_eq!(got, counts, "{tag}");
                let (got, bounds_pending) = polled(code_bounds(store, probe, column));
                assert_eq!(got, bounds, "{tag}");
                let want = match *residency {
                    "on file" => (counts_yield, bounds_yield),
                    _ => (0, 0),
                };
                if (counts_pending, bounds_pending) != want {
                    wrong.push(format!(
                        "{tag}: {counts_pending} and {bounds_pending} yields, not {want:?}"
                    ));
                }
            }
            let view = matched_view(store, None, Some(&iri("p0")), None, None).await;
            for column in [QuadColumn::S, QuadColumn::O] {
                let counts = code_counts(&view, &all, column).await;
                let bounds = code_bounds(&view, &all, column).await;
                let _every = ForcedYieldRows::set(100);
                let (got, counts_pending) = polled(code_counts(&view, &all, column));
                assert_eq!(got, counts, "{residency}: {column:?} of a view");
                let (got, bounds_pending) = polled(code_bounds(&view, &all, column));
                assert_eq!(got, bounds, "{residency}: {column:?} of a view");
                let fewest = counts_pending.min(bounds_pending);
                let most = counts_pending.max(bounds_pending);
                if *residency == "on file" && fewest < 19 || *residency != "on file" && most > 0 {
                    wrong.push(format!(
                        "{}, {residency}: {column:?} of a view: {fewest} to {most} yields",
                        config.name()
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Unforced, a pass on file yields once a block of 65,536 rows past the
/// first: twice over 160,000 rows, for the counts and for the bounds. The
/// same rows read into memory are passed over on the first poll.
#[tokio::test]
async fn test_a_pass_on_file_yields_between_its_chunks() {
    if !locate_enabled() {
        return;
    }
    let (_dir, path) = multi_window_dictionary_file().await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let memory = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let all = Probe::default();
    let (counts, pending) = polled(code_counts(&file, &all, QuadColumn::P));
    let rows: Vec<u64> = counts.iter().map(|&(_, rows)| rows).collect();
    assert_eq!(rows, [53_334, 53_333, 53_333]);
    assert_eq!(pending, 2, "the counts");
    let (bounds, pending) = polled(code_bounds(&file, &all, QuadColumn::P));
    assert_eq!(bounds, Some((counts[0].0, counts[2].0)));
    assert_eq!(pending, 2, "the bounds");
    assert_eq!(
        polled(code_counts(&memory, &all, QuadColumn::P)),
        (counts, 0)
    );
    assert_eq!(
        polled(code_bounds(&memory, &all, QuadColumn::P)),
        (bounds, 0)
    );
}

/// A store whose terms are no codes refuses the read, naming it.
#[tokio::test]
async fn test_value_counts_need_a_dictionary() {
    let store = built_store(aggregate_quads(), LayoutStrategy::Default, vec![]).await;
    let refused = store
        .probe_value_counts(&Probe::default(), QuadColumn::O)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("probe_value_counts needs the Dictionary layout"),
        "{refused}"
    );
}
