//! The copy-run gate on a gap run: a run of a copy index whose graph it
//! checks row by row (`(? p ? g)` on `index:posg`, whatever graphs the
//! store holds). The general match the run would decline to looks a keep
//! up in the run's rows and checks the graph at the rows its lookups find,
//! or passes over the run: so the gate weighs a set on the slot the run
//! sorts against the run's test of the set's span, at a fixed cost, a cost
//! a code and a cost a row its lookups find, only while that match searches
//! the set rather than pass over the run, before any statistics are read;
//! a set of subjects, which that match locates, as on an exact run, then,
//! unless it declines over any view, its statistics read, against its rows
//! in the zones the check leaves to read; and only its first keep left to
//! test, in column order: that match's read of every row takes a keep only
//! a pass answers, first, over every row's graph.

use super::*;

/// `rows` quads `<s{i:05}> <p> "o{i % objects:05}"` in graph
/// `g{graph(i)}`: `objects` objects of `rows / objects` rows each, so `p`'s
/// run in `index:posg`, sorted by object, then subject, holds each object's
/// rows in a block.
fn gap_quads(rows: usize, objects: usize, graph: impl Fn(usize) -> usize) -> Vec<Quad> {
    (0..rows)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:05}"),
                "http://example.org/p",
                &format!("o{:05}", i % objects),
                numbered_graph(graph(i)),
            )
        })
        .collect()
}

/// `(? p ? g1)` of `store` kept to the objects numbered `objects`.
async fn gap_probe(store: &VortexRdfStore, objects: impl IntoIterator<Item = usize>) -> Probe {
    let p = code_of(store, "<http://example.org/p>").await;
    let g1 = code_of(store, "<http://example.org/g1>").await;
    let mut kept = Vec::new();
    for object in objects {
        kept.push(code_of(store, &format!("\"o{object:05}\"")).await);
    }
    Probe::from(CodePattern::new(None, Some(p), None, Some(g1)))
        .keep(QuadColumn::O, Keep::set(kept))
}

/// `count` of `objects` objects spread over them.
fn spread(count: usize, objects: usize) -> Vec<usize> {
    (0..count).map(|i| i * objects / count).collect()
}

/// The rows of each test `rec`'s reads ran on a located run, in order.
fn tested_rows(rec: &Recorder) -> Vec<u64> {
    rec.picked(|event| match event {
        Event::LocatedKeepTested(rows) => Some(*rows),
        _ => None,
    })
}

/// A gap run declines a set on the slot it sorts only while the general
/// match's searches and its checks of the rows they find cost less than
/// the run's test of the set's span: 2,048 rows of that test whatever the
/// set, 64 a code and 3 a row found. Over 10,000 quads, each of 200 objects
/// holding 50 rows, in graphs `g1` and `g2` by turns or in `g1` alone,
/// `(? p ? g1)` declines 35 objects spread over the run (9,538 rows of its
/// test, against the 9,750 rows they span) and tests 36 (9,752).
#[tokio::test]
async fn a_gap_run_declines_a_set_its_lookups_and_checks_cost_less_than() {
    if !locate_enabled() {
        return;
    }
    let indexes = vec![IndexType::SecondaryByCopy];
    for graphs in [2, 1] {
        let quads = gap_quads(10_000, 200, |i| 1 + (i / 200) % graphs);
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            for (objects, located) in [(35, false), (36, true)] {
                let what = format!("{residency}: {graphs} graphs, {objects} objects");
                let probe = gap_probe(store, spread(objects, 200)).await;
                assert_located_or_declined(store, &probe, located, &what).await;
            }
        }
    }
}

/// The general match checks the rows a gap run's lookups find, so a set
/// whose codes fill most of its span stays on the run, tested over that
/// span: over 20,000 quads, each of 200 objects holding 100 rows, the first
/// and third objects (2,048 + 128 + 600 rows of the run's test, against the
/// 300 rows they span) and the first 100 but one (2,048 + 6,336 + 29,700,
/// against 10,000) keep the run, in two graphs as in one, and two objects
/// 20,000 rows apart (2,776) decline it. A set of consecutive codes, two
/// adjacent objects or the first 100, the run searches as the range it
/// fills, testing no row.
#[tokio::test]
async fn a_gap_run_tests_a_span_its_set_fills() {
    if !locate_enabled() {
        return;
    }
    let indexes = vec![IndexType::SecondaryByCopy];
    for graphs in [2, 1] {
        let quads = gap_quads(20_000, 200, |i| 1 + (i / 200) % graphs);
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            // The rows the run tests, none where it declines.
            for (objects, tested) in [
                (vec![0, 2], Some(vec![300])),
                ((0..100).filter(|&i| i != 50).collect(), Some(vec![10_000])),
                (vec![0, 1], Some(vec![])),
                ((0..100).collect(), Some(vec![])),
                (vec![0, 199], None),
            ] {
                let what = format!("{residency}: {graphs} graphs, {objects:?}");
                let probe = gap_probe(store, objects).await;
                assert_located_or_declined(store, &probe, tested.is_some(), &what).await;
                if let Some(tested) = tested {
                    let rec = Recorder::start();
                    store.count_probe(&probe).await.unwrap();
                    assert_eq!(tested_rows(&rec), tested, "{what}: the rows tested");
                }
            }
        }
    }
}

/// A gap run keeps a set the general match would pass over rather than
/// search, whatever its searches would cost: over a run whose rows are
/// pending, a code searched costs 160 rows of that pass, the check of the
/// rows its search finds among them. Over 20,000 quads in graphs `g1` and
/// `g2` by turns, each of 20,000 objects holding one, `(? p ? g1)` declines
/// 176 objects spread over the run (28,160 rows of the pass, within its
/// 20,000 rows and 8,192 more) and tests 177 (28,320), though the searches
/// and checks of either cost less than the run's test of their span.
#[tokio::test]
async fn a_gap_run_keeps_a_set_the_general_match_passes() {
    if !locate_enabled() {
        return;
    }
    let indexes = vec![IndexType::SecondaryByCopy];
    let quads = gap_quads(20_000, 20_000, |i| 1 + (i / 200) % 2);
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        for (objects, located) in [(176, false), (177, true)] {
            let what = format!("{residency}: {objects} objects");
            let probe = gap_probe(store, spread(objects, 20_000)).await;
            assert_located_or_declined(store, &probe, located, &what).await;
        }
    }
}

/// A keep only a pass answers, before the run's lookup in column order,
/// keeps a gap run: the general match's read of every row takes a probe's
/// keeps in that order, each when called, so it would check the graph at
/// every row of its view, passing it for the subjects, before it searched
/// the objects. Over 20,000 quads, `(? p ? g1)` kept to the first half of
/// the subjects and to two objects 20,000 rows apart, which alone decline
/// the run, tests the 20,000 rows those objects span, in two graphs as in
/// one, and keeps the rows the general match keeps.
#[tokio::test]
async fn a_pass_before_a_lookup_keeps_the_run() {
    if !locate_enabled() {
        return;
    }
    let indexes = vec![IndexType::SecondaryByCopy];
    for graphs in [2, 1] {
        let quads = gap_quads(20_000, 200, |i| 1 + (i / 200) % graphs);
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let what = format!("{residency}: {graphs} graphs");
            let (first, half) = (
                code_of(store, "<http://example.org/s00000>").await,
                code_of(store, "<http://example.org/s10000>").await,
            );
            let probe = gap_probe(store, [0, 199])
                .await
                .keep(QuadColumn::S, Keep::range(first..half));
            assert_located_or_declined(store, &probe, true, &what).await;
            let rec = Recorder::start();
            store.count_probe(&probe).await.unwrap();
            assert_eq!(
                tested_rows(&rec),
                [20_000],
                "{what}: the rows the objects span"
            );
        }
    }
}

/// The views `rec`'s reads weighed a gap run's set against, in order: the
/// rows of each view the general match would look the set up in, or,
/// weighing a set of subjects again, the run's rows its zones leave to read.
fn weighed_views(rec: &Recorder) -> Vec<u64> {
    use crate::store::query::planner::Question;

    rec.picked(|event| match event {
        Event::Planned {
            question:
                Question::CopyGapDecline { view_rows, .. } | Question::RunDecline { view_rows, .. },
            ..
        } => Some(*view_rows),
        _ => None,
    })
}

/// A gap run checked against a graph no row holds answers empty, its keep
/// declined for the general match before any statistics are read:
/// `(? p ? p)` checks `index:posg`'s `g` against `p`'s own code, and its
/// keep of two objects declines, their searches and the checks of the 200
/// rows they find costing less than the run's test of the 10,100 rows they
/// span, the general match weighing them against the run's 20,000. That
/// match keeps none of the rows its lookups find.
#[tokio::test]
async fn a_gap_run_of_a_graph_no_row_holds_answers_empty() {
    use crate::store::test_hooks::ForcedZones;

    if !locate_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let quads = gap_quads(20_000, 200, |i| 1 + (i / 200) % 2);
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let p = code_of(store, "<http://example.org/p>").await;
        let (first, last) = (
            code_of(store, "\"o00000\"").await,
            code_of(store, "\"o00100\"").await,
        );
        let probe = Probe::from(CodePattern::new(None, Some(p), None, Some(p)))
            .keep(QuadColumn::O, Keep::set([first, last]));
        assert!(general_rows(store, &probe).await.is_empty(), "{residency}");
        let rec = Recorder::start();
        assert!(probe_rows(store, &probe).await.is_empty(), "{residency}");
        assert_eq!(store.count_probe(&probe).await.unwrap(), 0, "{residency}");
        let read = (
            rec.count(&Event::ProbeLocated),
            rec.count(&Event::LocatedKeepDeclined),
            rec.count(&Event::StatisticsAsked),
        );
        assert_eq!(read, (0, 2, 0), "{residency}: located, declined, asked");
        assert_eq!(
            weighed_views(&rec),
            [20_000, 20_000],
            "{residency}: the run's rows"
        );
    }
}

/// A gap run its statistics leave empty answers its set of subjects empty
/// rather than decline it: `(? p ? p)` checks `index:posg`'s `g` against
/// `p`'s own code, and its keep of 100 subjects, which its 20,000 rows
/// would decline but a view of no rows would not (12,800 rows against
/// 8,192), reads the statistics before it would decline, whose column
/// bounds leave no row.
#[tokio::test]
async fn a_gap_run_its_statistics_empty_answers_its_subjects_empty() {
    use crate::store::test_hooks::ForcedZones;

    if !locate_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let quads = gap_quads(20_000, 200, |i| 1 + (i / 200) % 2);
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let p = code_of(store, "<http://example.org/p>").await;
        let mut subjects = Vec::new();
        for s in spread(100, 20_000) {
            subjects.push(code_of(store, &format!("<http://example.org/s{s:05}>")).await);
        }
        let probe = Probe::from(CodePattern::new(None, Some(p), None, Some(p)))
            .keep(QuadColumn::S, Keep::set(subjects));
        assert!(general_rows(store, &probe).await.is_empty(), "{residency}");
        let rec = Recorder::start();
        assert!(probe_rows(store, &probe).await.is_empty(), "{residency}");
        assert_eq!(store.count_probe(&probe).await.unwrap(), 0, "{residency}");
        let read = (
            rec.count(&Event::ProbeLocated),
            rec.count(&Event::LocatedKeepDeclined),
            rec.count(&Event::StatisticsAsked),
        );
        assert_eq!(read, (2, 0, 2), "{residency}: located, declined, asked");
    }
}

/// 24,576 quads `<s{s:03}> <p> "o{o:03}"`, 128 subjects to each of 192
/// objects, in graph `g{graph(o, s)}`: `p`'s run in `index:posg`, sorted by
/// object, then subject, is three whole zones of 64 objects each.
fn zoned_quads(graph: impl Fn(usize, usize) -> usize) -> Vec<Quad> {
    zoned_quads_of(128, graph)
}

/// [`zoned_quads`] of `subjects` subjects to each object, a zone holding
/// 8,192 / `subjects` objects.
fn zoned_quads_of(subjects: usize, graph: impl Fn(usize, usize) -> usize) -> Vec<Quad> {
    (0..192 * 128)
        .map(|i| {
            let (o, s) = (i / subjects, i % subjects);
            make_quad(
                &format!("http://example.org/s{s:03}"),
                "http://example.org/p",
                &format!("o{o:03}"),
                numbered_graph(graph(o, s)),
            )
        })
        .collect()
}

/// `(subject p ? g1)` of `store` kept to the first and last objects of
/// [`zoned_quads`], whose span is the whole run.
async fn zoned_probe(store: &VortexRdfStore, subject: Option<TermCode>) -> Probe {
    let p = code_of(store, "<http://example.org/p>").await;
    let g1 = code_of(store, "<http://example.org/g1>").await;
    let (first, last) = (
        code_of(store, "\"o000\"").await,
        code_of(store, "\"o191\"").await,
    );
    Probe::from(CodePattern::new(subject, Some(p), None, Some(g1)))
        .keep(QuadColumn::O, Keep::set([first, last]))
}

/// A gap run weighs its decline against its rows whatever its zones
/// record: over [`zoned_quads`] with the first zone's objects all in
/// `g1`, the second's even subjects in `g1` and odd ones in `g2`, and the
/// third's all in `g2`, `(? p ? g1)` declines its first and last objects,
/// which span the run, against its 24,576 rows, reading no statistics,
/// and the general match keeps the rows a keep of every row keeps.
#[tokio::test]
async fn a_gap_run_declines_whatever_its_zones_record() {
    use crate::store::test_hooks::ForcedZones;

    if !locate_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let quads = zoned_quads(|o, s| match o {
        ..64 => 1,
        64..128 => 1 + s % 2,
        _ => 2,
    });
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let probe = zoned_probe(store, None).await;
        let rec = Recorder::start();
        let got = probe_rows(store, &probe).await;
        assert_eq!(
            weighed_views(&rec),
            [24_576],
            "{residency}: the views weighed"
        );
        assert_eq!(rec.count(&Event::StatisticsAsked), 0, "{residency}");
        let got: BTreeSet<_> = got.into_iter().collect();
        assert_eq!(got, general_rows(store, &probe).await, "{residency}");
    }
}

/// A gap run weighs a set of subjects, once its view would decline the set
/// and some view might not, against the rows of the zones its check leaves
/// to read: over [`zoned_quads_of`] 512 subjects, the first zone's objects
/// in `g1`, the second's even subjects in `g1` and odd ones in `g2`, and
/// the third's in `g2`, `(? p ? g1)` reads the first two zones' 16,384
/// rows. Its 24,576 rows would decline 193 subjects spread over the 512
/// (24,704 rows of the general match's pass, within those rows and 8,192
/// more), but against the 16,384 rows it reads and 8,192 more it declines
/// 192 (24,576) and tests 193 on the run. 64 subjects (8,192) decline over
/// any view, so the run reads no statistics for them.
#[tokio::test]
async fn a_gap_run_weighs_its_subjects_against_the_rows_it_reads() {
    use crate::store::test_hooks::ForcedZones;

    if !locate_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let quads = zoned_quads_of(512, |o, s| match o {
        ..16 => 1,
        16..32 => 1 + s % 2,
        _ => 2,
    });
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let p = code_of(store, "<http://example.org/p>").await;
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let cases: [(usize, bool, &[u64]); 3] = [
            (64, false, &[24_576]),
            (192, false, &[24_576, 16_384]),
            (193, true, &[24_576, 16_384]),
        ];
        for (count, located, views) in cases {
            let what = format!("{residency}: {count} subjects");
            let mut subjects = Vec::new();
            for s in spread(count, 512) {
                subjects.push(code_of(store, &format!("<http://example.org/s{s:03}>")).await);
            }
            let probe = Probe::from(CodePattern::new(None, Some(p), None, Some(g1)))
                .keep(QuadColumn::S, Keep::set(subjects));
            assert_located_or_declined(store, &probe, located, &what).await;
            let rec = Recorder::start();
            probe_rows(store, &probe).await;
            assert_eq!(weighed_views(&rec), views, "{what}: the views weighed");
        }
    }
}

/// A gap run a keep on the slot it sorts narrowed weighs a set of
/// subjects against the rows of its own zones its check leaves to read, not
/// of its view: over the store of
/// [`a_gap_run_weighs_its_subjects_against_the_rows_it_reads`], 100
/// subjects spread over the 512 decline against the run's rows, those of
/// 15 or 16 objects (6,400 rows of lookups against 7,680 or 8,192), and its
/// view's 24,576 (12,800 rows of the general match's pass, within them and
/// 8,192 more). Kept to 15 of the third zone's objects, all in `g2`, the
/// run reads none of its rows, and kept to the second half of the second
/// zone's and the first half of the third's, 4,096 (12,800 against
/// 12,288): it tests the set either way, which the first two zones' 16,384
/// rows would decline.
#[tokio::test]
async fn a_narrowed_gap_run_weighs_its_subjects_against_the_rows_it_reads() {
    use crate::store::test_hooks::ForcedZones;

    if !locate_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let quads = zoned_quads_of(512, |o, s| match o {
        ..16 => 1,
        16..32 => 1 + s % 2,
        _ => 2,
    });
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let p = code_of(store, "<http://example.org/p>").await;
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let mut subjects = Vec::new();
        for s in spread(100, 512) {
            subjects.push(code_of(store, &format!("<http://example.org/s{s:03}>")).await);
        }
        for (first, past, left) in [("o032", "o047", 0), ("o024", "o040", 4_096)] {
            let what = format!("{residency}: objects {first} to {past}");
            let objects = code_of(store, &format!("\"{first}\"")).await
                ..code_of(store, &format!("\"{past}\"")).await;
            let probe = Probe::from(CodePattern::new(None, Some(p), None, Some(g1)))
                .keep(QuadColumn::S, Keep::set(subjects.clone()))
                .keep(QuadColumn::O, Keep::range(objects));
            let rec = Recorder::start();
            let got: BTreeSet<_> = probe_rows(store, &probe).await.into_iter().collect();
            assert_eq!(
                weighed_views(&rec),
                [24_576, left],
                "{what}: the views weighed"
            );
            assert_eq!(rec.count(&Event::LocatedKeepDeclined), 0, "{what}");
            assert_eq!(got, general_rows(store, &probe).await, "{what}");
        }
    }
}

/// Two checks decline as one does: by a copy index over a quad table not
/// sorted by subject, `(s064 p ? g1)` is a gap run of `index:posg` checked
/// on `s` and on `g`. Over [`zoned_quads`] with the first two zones' even
/// subjects in `g1` and odd ones in `g2`, and the third's all in `g2`, it
/// declines its first and last objects against its 24,576 rows, reading
/// no statistics, and the general match keeps the row a keep of every row
/// keeps (on file checking both slots at the rows its lookups find). The
/// file holds no predicate's counts, so the rows its searches find are
/// priced by the rows its end objects hold.
#[tokio::test]
async fn two_checks_decline_as_one_does() {
    use crate::store::test_hooks::ForcedZones;

    if !locate_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let quads = zoned_quads(|o, s| match o {
        ..128 => 1 + s % 2,
        _ => 2,
    });
    let (_dir, path) = write_unsorted_store(&quads, 0, Some(IndexType::SecondaryByCopy)).await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    for (residency, store) in &stores {
        let s064 = code_of(store, "<http://example.org/s064>").await;
        let probe = zoned_probe(store, Some(s064)).await;
        let rec = Recorder::start();
        let got = probe_rows(store, &probe).await;
        assert_eq!(
            weighed_views(&rec),
            [24_576],
            "{residency}: the views weighed"
        );
        assert_eq!(rec.count(&Event::StatisticsAsked), 0, "{residency}");
        let got: BTreeSet<_> = got.into_iter().collect();
        assert_eq!(got, general_rows(store, &probe).await, "{residency}");
    }
}
