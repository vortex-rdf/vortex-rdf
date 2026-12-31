//! Aggregates of one column of a probe's rows:
//! [`probe_code_bounds`](VortexRdfStore::probe_code_bounds) answers, for
//! every pattern, keep, window and column, the least and the greatest code
//! of the rows [`probe_codes`](VortexRdfStore::probe_codes) reads whole, on
//! every index set and residency, and reads a sorted run at its two ends
//! alone, any other probe's rows by a pass over the column.

use super::*;
use crate::store::query::located::locate_enabled;
use crate::store::test_hooks::ForcedZones;
use crate::{CodePattern, Keep, Probe, QuadColumn};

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
async fn assert_bounds_of_rows(store: &VortexRdfStore, probe: &Probe, tag: &str) {
    let rows = probe_rows(store, probe).await;
    for column in QuadColumn::ALL {
        let codes = || rows.iter().map(|row| row[column.index()]);
        let want = codes().min().zip(codes().max());
        let got = code_bounds(store, probe, column).await;
        assert_eq!(got, want, "{tag}: {column:?} of {probe:?}");
    }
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

/// The bounds of every column are those of the rows read whole: each index
/// set, built in memory, read into memory and on file; patterns binding no
/// slot, each slot, five sets of them and a code past the dictionary; as
/// they are, windowed (inside the match, to no row and past its end), kept
/// on `o` and `s`, and both. So are those of a view as the receiver, a
/// predicate's match and that match kept to a range of objects, which no
/// located run answers, so a probe of it that binds a term keeps the term.
#[tokio::test]
async fn test_code_bounds_equal_the_rows_read_whole() {
    const MASKS: [u8; 10] = [
        0b0000, 0b0001, 0b0010, 0b0100, 0b1000, 0b0011, 0b0110, 0b1010, 0b0101, 0b1111,
    ];
    let quads = aggregate_quads();
    let p0 = iri("p0");
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let tag = format!("{indexes:?}, {residency}");
            let all = row_list(store).await;
            let past = store.dict_reader().unwrap().len() as TermCode + 7;
            let mut patterns = vec![[None, None, Some(past), None]];
            for quad in [all[0], all[2 * all.len() / 3]] {
                patterns.extend(MASKS.map(|mask| {
                    std::array::from_fn(|i| (mask & (1 << i) != 0).then_some(quad[i]))
                }));
            }
            for pattern in patterns {
                let probe = || probe_of(pattern);
                for narrowed in [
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
                ] {
                    assert_bounds_of_rows(store, &narrowed, &tag).await;
                }
            }
            let matched = matched_view(store, None, Some(&p0), None, None).await;
            let kept = matched
                .keep(QuadColumn::O, &Keep::range(1..3))
                .await
                .unwrap();
            for (view, what) in [(matched, "a match"), (kept, "a kept match")] {
                let tag = format!("{tag}, {what}");
                let first = row_list(&view).await[0][0];
                for probe in [
                    Probe::default(),
                    probe_of([Some(first), None, None, None]),
                    Probe::new(Some(iri_subject("s000")), None, None, None),
                    Probe::default().keep(QuadColumn::S, Keep::range(150..400)),
                ] {
                    assert_bounds_of_rows(&view, &probe, &tag).await;
                }
            }
        }
    }
}

/// The bounds worked out by hand from the quads, on each index set and
/// residency.
#[tokio::test]
async fn test_code_bounds_are_those_written() {
    let quads = aggregate_quads();
    let written = [
        (of_predicate(P0), QuadColumn::O, (1, 4)),
        (of_predicate(P0), QuadColumn::S, (109, 608)),
        (of_predicate(P0), QuadColumn::G, (0, 106)),
        (of_predicate(P1), QuadColumn::O, (5, 104)),
        (
            probe_of([Some(S000), None, None, None]),
            QuadColumn::P,
            (107, 108),
        ),
        (
            probe_of([Some(S000), Some(P0), None, None]),
            QuadColumn::O,
            (1, 4),
        ),
        (Probe::default(), QuadColumn::G, (0, 106)),
        (of_predicate(P0), QuadColumn::P, (107, 107)),
    ];
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            for (probe, column, want) in &written {
                assert_eq!(
                    code_bounds(store, probe, *column).await,
                    Some(*want),
                    "{indexes:?}, {residency}: {column:?} of {probe:?}"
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

/// A by-reference run over a base not sorted by subject (an unstamped file
/// of the quads rotated by 7 rows, so that a predicate's first row and its
/// last hold neither its least nor its greatest subject) has no ends, not
/// even for its subjects: they take a pass, and every column's bounds are
/// those of the rows read whole.
#[tokio::test]
async fn test_a_reference_run_over_an_unsorted_base_has_no_ends() {
    let (_dir, path) = write_unsorted_reference_store_file(&aggregate_quads(), 7).await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    let whole = of_predicate(P0);
    for (residency, store) in &stores {
        for probe in [
            whole.clone(),
            whole.clone().window(3, Some(100)),
            whole.clone().window(450, Some(900)),
        ] {
            assert_bounds_of_rows(store, &probe, residency).await;
            let rec = Recorder::start();
            code_bounds(store, &probe, QuadColumn::S).await.unwrap();
            assert!(ends_read(&rec).is_empty(), "{residency}: {probe:?}");
            assert_eq!(passes(&rec), [false], "{residency}: {probe:?}");
        }
        assert_eq!(
            code_bounds(store, &whole, QuadColumn::S).await,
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
    let of_term = |p: &str| Probe::new(None, Some(iri(p)), None, None);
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

/// A column the pattern binds has its bounds from the match holding a row:
/// the bound code twice, or `None`, with neither a run's ends read nor a
/// pass.
#[tokio::test]
async fn test_a_bound_columns_bounds_read_no_run() {
    let quads = aggregate_quads();
    // `s400` has no quad of `p1`.
    let unmatched = probe_of([Some(S000 + 400), Some(P1), None, None]);
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            for (probe, want) in [
                (&of_predicate(P0), Some((P0, P0))),
                (&of_predicate(P0).window(0, Some(0)), None),
                (&unmatched, None),
            ] {
                let tag = format!("{indexes:?}, {residency}: {probe:?}");
                let rec = Recorder::start();
                assert_eq!(
                    code_bounds(store, probe, QuadColumn::P).await,
                    want,
                    "{tag}"
                );
                assert!(ends_read(&rec).is_empty(), "{tag}: a run's ends read");
                assert!(passes(&rec).is_empty(), "{tag}: a pass");
            }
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
