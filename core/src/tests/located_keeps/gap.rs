//! The copy-run gate on a gap run: a run of a copy index whose graph it
//! checks row by row (`(? p ? g)` on `index:posg`). The general match the
//! run would decline to looks a keep up in the run's rows and checks the
//! graph only at the rows its lookups find, or passes over the run: so the
//! gate weighs a gap run's lookups as it weighs an exact run's, against the
//! run's rows, before any statistics are read, but only its first keep left
//! to test, in column order: that match's read of every row takes a keep
//! only a pass answers, first, over every row's graph.

use super::*;

/// `rows` quads `<s{i:05}> <p> "o{i % 200:03}"` in graph `g{graph(i)}`:
/// 200 objects of `rows / 200` rows each, so `p`'s run in `index:posg`,
/// sorted by object, then subject, holds each object's rows in a block.
fn gap_quads(rows: usize, graph: impl Fn(usize) -> usize) -> Vec<Quad> {
    (0..rows)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:05}"),
                "http://example.org/p",
                &format!("o{:03}", i % 200),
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
        kept.push(code_of(store, &format!("\"o{object:03}\"")).await);
    }
    Probe::from(CodePattern::new(None, Some(p), None, Some(g1)))
        .keep(QuadColumn::O, Keep::set(kept))
}

/// `count` objects spread over the 200.
fn spread(count: usize) -> Vec<usize> {
    (0..count).map(|i| i * 200 / count).collect()
}

/// Over 10,000 quads in graphs `g1` and `g2` by turns, each object's 50
/// rows alternating between them in subject order, `(? p ? g1)` is a gap
/// run of `p`'s 10,000 rows in `index:posg`, every zone of it holding both
/// graphs; in `g1` alone the run is exact. Either way the general match
/// searches 142 objects spread over the run but passes over 143 (128 rows
/// of the pass a code, against the run's rows and 8,192 more), so the run
/// declines the first and tests the second.
#[tokio::test]
async fn a_gap_run_weighs_its_rows_as_an_exact_run_does() {
    if !locate_enabled() {
        return;
    }
    let indexes = vec![IndexType::SecondaryByCopy];
    for graphs in [2, 1] {
        let quads = gap_quads(10_000, |i| 1 + (i / 200) % graphs);
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            for (objects, located) in [(142, false), (143, true)] {
                let what = format!("{residency}: {graphs} graphs, {objects} objects");
                let probe = gap_probe(store, spread(objects)).await;
                assert_located_or_declined(store, &probe, located, &what).await;
            }
        }
    }
}

/// The general match checks a gap run's graph only at the rows its lookups
/// find, so the run weighs them as on an exact run: two adjacent objects,
/// against a test of the 200 rows they span, and two objects 20,000 rows
/// apart both decline, in two graphs as in one.
#[tokio::test]
async fn a_gap_run_declines_lookups_as_an_exact_run_does() {
    if !locate_enabled() {
        return;
    }
    let indexes = vec![IndexType::SecondaryByCopy];
    for graphs in [2, 1] {
        let quads = gap_quads(20_000, |i| 1 + (i / 200) % graphs);
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            for objects in [[0, 1], [0, 199]] {
                let what = format!("{residency}: {graphs} graphs, objects {objects:?}");
                let probe = gap_probe(store, objects).await;
                assert_located_or_declined(store, &probe, false, &what).await;
            }
        }
    }
}

/// A keep only a pass answers, before the run's lookup in column order,
/// keeps a gap run: the general match's read of every row takes a probe's
/// keeps in that order, each when called, so it would check the graph at
/// every row of its view, passing it for the subjects, before it searched
/// the objects. Over 20,000
/// quads, `(? p ? g1)` kept to the first half of the subjects and to two
/// adjacent objects tests the 200 rows those objects span, in two graphs
/// as in one, and keeps the rows the general match keeps.
#[tokio::test]
async fn a_pass_before_a_lookup_keeps_the_run() {
    if !locate_enabled() {
        return;
    }
    let indexes = vec![IndexType::SecondaryByCopy];
    for graphs in [2, 1] {
        let quads = gap_quads(20_000, |i| 1 + (i / 200) % graphs);
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let what = format!("{residency}: {graphs} graphs");
            let (first, half) = (
                code_of(store, "<http://example.org/s00000>").await,
                code_of(store, "<http://example.org/s10000>").await,
            );
            let probe = gap_probe(store, [0, 1])
                .await
                .keep(QuadColumn::S, Keep::range(first..half));
            assert_located_or_declined(store, &probe, true, &what).await;
            let rec = Recorder::start();
            store.count_probe(&probe).await.unwrap();
            let tested = rec.picked(|event| match event {
                Event::LocatedKeepTested(rows) => Some(*rows),
                _ => None,
            });
            assert_eq!(tested, [200], "{what}: the rows the objects span");
        }
    }
}

/// The views `rec`'s reads weighed a keep's decline against, in order: the
/// rows of each view the general match would look the keep up in.
fn weighed_views(rec: &Recorder) -> Vec<u64> {
    use crate::store::query::planner::Question;

    rec.picked(|event| match event {
        Event::Planned {
            question: Question::RunDecline { view_rows, .. },
            ..
        } => Some(*view_rows),
        _ => None,
    })
}

/// A gap run checked against a graph no row holds answers empty, its keep
/// declined for the general match before any statistics are read:
/// `(? p ? p)` checks `index:posg`'s `g` against `p`'s own code, and its
/// keep of two objects, whose rows span the run's first 10,100, declines
/// against the run's 20,000 rows as on an exact run. The general match
/// keeps none of the rows its lookups find.
#[tokio::test]
async fn a_gap_run_of_a_graph_no_row_holds_answers_empty() {
    use crate::store::test_hooks::ForcedZones;

    if !locate_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let quads = gap_quads(20_000, |i| 1 + (i / 200) % 2);
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let p = code_of(store, "<http://example.org/p>").await;
        let (first, last) = (
            code_of(store, "\"o000\"").await,
            code_of(store, "\"o100\"").await,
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

/// 24,576 quads `<s{s:03}> <p> "o{o:03}"`, 128 subjects to each of 192
/// objects, in graph `g{graph(o, s)}`: `p`'s run in `index:posg`, sorted by
/// object, then subject, is three whole zones of 64 objects each.
fn zoned_quads(graph: impl Fn(usize, usize) -> usize) -> Vec<Quad> {
    (0..192 * 128)
        .map(|i| {
            let (o, s) = (i / 128, i % 128);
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

/// Two checks decline as one does: by a copy index over a quad table not
/// sorted by subject, `(s064 p ? g1)` is a gap run of `index:posg` checked
/// on `s` and on `g`. Over [`zoned_quads`] with the first two zones' even
/// subjects in `g1` and odd ones in `g2`, and the third's all in `g2`, it
/// declines its first and last objects against its 24,576 rows, reading
/// no statistics, and the general match keeps the row a keep of every row
/// keeps (on file checking both slots at the rows its lookups find).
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
