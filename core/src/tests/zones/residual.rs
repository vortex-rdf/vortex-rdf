//! The in-memory residual on its zone classes: the zones a residual's
//! selection touches are classed once against its equalities, "none" zones
//! skipped, "all" zones taken uncompared, and mixed zones compared on the
//! columns they leave unsettled. Its answers are the row-by-row compare's.

use super::*;
use crate::store::test_hooks::ForcedZones;

/// The probes asked of a store, by graph: `(? ? ? g)`, `(? type ? g)` and
/// `(hub ? ? g)`, for the default graph and graphs 1 to 3 (a graph the
/// store lacks matches nothing).
fn probes() -> Vec<(String, Probe)> {
    let hub = NamedOrBlankNode::from(iri("hub"));
    let mut probes = Vec::new();
    for k in 0..=3 {
        let g = numbered_graph(k);
        probes.push((
            format!("(? ? ? g{k})"),
            Probe::new(None, None, None, Some(g.clone())),
        ));
        probes.push((
            format!("(? type ? g{k})"),
            Probe::new(None, Some(iri("type")), None, Some(g.clone())),
        ));
        probes.push((
            format!("(hub ? ? g{k})"),
            Probe::new(Some(hub.clone()), None, None, Some(g)),
        ));
    }
    probes
}

/// `store`'s answers to every probe, with zones on and off, equal.
async fn assert_zones_answer_as_rows_do(tag: &str, store: &VortexRdfStore) {
    for (shape, probe) in probes() {
        zones_agree(&format!("{tag} {shape}"), || probe_answers(store, &probe)).await;
    }
}

/// Zones on or off, a residual answers the same: counts, windows and every
/// row in order, on built and loaded stores of every graph layout, with no
/// index and with the copy index. One test per layout.
mod residual_zones_answer_as_rows_do {
    use super::*;

    layout_tests!(zone_graphs: residual_zones_answer_as_rows_do_on);
}

/// [`residual_zones_answer_as_rows_do`] on the stores of `graphs`.
async fn residual_zones_answer_as_rows_do_on(graphs: Graphs) {
    for index in [IndexConfig::NoIndex, IndexConfig::Copy] {
        let built = built_store(
            zone_quads(graphs),
            LayoutStrategy::Dictionary,
            index.types(),
        )
        .await;
        let (_dir, path) = zone_file(ZoneFile::new(graphs, index)).await;
        let loaded = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
        for (backend, store) in [("built", built), ("loaded", loaded)] {
            let tag = format!("{graphs:?} {index:?} {backend}");
            assert_zones_answer_as_rows_do(&tag, &store).await;
        }
    }
}

/// `(? ? ? g1)` on `Graphs::Long` in memory: each run's first half is graph
/// 1, so the zones of graph 1 alone are taken uncompared, the zones where
/// graphs 1 and 2 meet (inside each run, and where the runs meet) are
/// compared, and the zones of graph 2 alone are skipped.
#[tokio::test]
async fn all_zones_are_taken_uncompared() {
    let store = built_store(zone_quads(Graphs::Long), LayoutStrategy::Dictionary, vec![]).await;
    let g1 = iri_graph("g1");
    let read = || async {
        let view = store
            .match_pattern(None, None, None, Some(&g1))
            .await
            .unwrap();
        row_list(&view).await
    };
    let (rows, rec) = zones_agree("the rows and their order", read).await;
    assert_eq!(rows.len(), RUN, "graph 1's rows");
    let sum = |taken: bool| -> u64 {
        rec.rows(|e| match (e, taken) {
            (Event::ResidualZoneTaken(rows), true) | (Event::ResidualCompared(rows), false) => {
                Some(*rows)
            }
            _ => None,
        })
    };
    assert_eq!(
        sum(true),
        4 * ZONE_ROWS as u64,
        "the zones of graph 1 alone"
    );
    assert_eq!(
        sum(false),
        3 * ZONE_ROWS as u64,
        "the zones where the graphs meet"
    );
}

/// A window of a deferred residual, which counts the zones before it and
/// reads the one holding it, classes the residual's zones once.
#[tokio::test]
async fn a_pending_residual_classes_once() {
    let store = built_store(zone_quads(Graphs::Long), LayoutStrategy::Dictionary, vec![]).await;
    let g1 = code_of(&store, "<http://example.org/g1>").await;
    let pattern = crate::CodePattern::new(None, None, None, Some(g1));
    let window = || async {
        code_rows::<4>(
            &store
                .probe_codes(&Probe::from(pattern).window(30_000, Some(64)))
                .await
                .unwrap(),
        )
    };
    let (rows, rec) = zones_agree("the window", window).await;
    assert_eq!(rows.len(), 64);
    assert_eq!(
        rec.count(&Event::ResidualDeferred),
        1,
        "a deferred residual"
    );
    let (taken, recorded, counted, compared) = zone_rows_seen(&rec);
    let zone_rows = taken + recorded + counted + compared;
    assert!(
        zone_rows > 2 * ZONE_ROWS as u64,
        "{zone_rows} rows of zones counted or read"
    );
    assert_eq!(
        rec.count_where(|e| matches!(e, Event::ZonesClassed(_))),
        1,
        "its zones classed once"
    );
}

/// The rows a recorder saw counted each way: `(taken, recorded, counted,
/// compared)`, from "all" zones, from records, on the encoding, and by a
/// compare.
fn zone_rows_seen(rec: &Recorder) -> (u64, u64, u64, u64) {
    (
        rec.rows(|e| match e {
            Event::ResidualZoneTaken(rows) => Some(*rows),
            _ => None,
        }),
        rec.rows(|e| match e {
            Event::ZoneRecorded(rows) => Some(*rows),
            _ => None,
        }),
        rec.rows(|e| match e {
            Event::ZoneCounted(rows) => Some(*rows),
            _ => None,
        }),
        rec.rows(|e| match e {
            Event::ResidualCompared(rows) => Some(*rows),
            _ => None,
        }),
    )
}

/// `(? ? ? g1)` on `Graphs::Alternating` in memory: every zone holds
/// graphs 1 to 4 in turn, so every zone is mixed, and its count takes each
/// whole zone's rows of graph 1 from the zone's record, comparing no row;
/// `(hub ? ? g1)`, over `hub`'s range, counts the zone its range ends
/// inside on the encoding.
#[tokio::test]
async fn residual_counts_settle_zones() {
    let _zones_on = crate::store::test_hooks::ForcedZones::set(true);

    let store = built_store(
        zone_quads(Graphs::Alternating),
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await;
    let g1 = code_of(&store, "<http://example.org/g1>").await;
    let hub = code_of(&store, "<http://example.org/hub>").await;

    let rec = Recorder::start();
    let every = crate::CodePattern::new(None, None, None, Some(g1));
    assert_eq!(
        store.count_probe(&Probe::from(every)).await.unwrap() as u64,
        (RUN / 2) as u64
    );
    let (taken, recorded, counted, compared) = zone_rows_seen(&rec);
    assert_eq!(compared, 0, "no row compared");
    assert_eq!(
        recorded,
        2 * RUN as u64,
        "every zone counted from its record"
    );
    assert_eq!((taken, counted), (0, 0));

    let rec = Recorder::start();
    let hubs = crate::CodePattern::new(Some(hub), None, None, Some(g1));
    assert_eq!(
        store.count_probe(&Probe::from(hubs)).await.unwrap() as u64,
        (RUN / 4) as u64
    );
    let (_, recorded, counted, compared) = zone_rows_seen(&rec);
    assert_eq!(compared, 0, "no row compared");
    assert!(
        counted > 0,
        "the range's partial zone counted on the encoding"
    );
    assert_eq!(recorded + counted, RUN as u64, "every row of the range");
}

/// A 64-row window from the middle of `(? ? ? g1)` on `Graphs::Alternating`
/// in memory: every zone is mixed, so the window skips the zones before it
/// by their recorded counts and compares at most the two zones it spans,
/// its rows the zones-off window's.
#[tokio::test]
async fn residual_windows_jump_by_zone_counts() {
    let store = built_store(
        zone_quads(Graphs::Alternating),
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await;
    let g1 = code_of(&store, "<http://example.org/g1>").await;
    let pattern = crate::CodePattern::new(None, None, None, Some(g1));
    let window = || async {
        code_rows::<4>(
            &store
                .probe_codes(&Probe::from(pattern).window(10_000, Some(64)))
                .await
                .unwrap(),
        )
    };
    let (rows, rec) = zones_agree("the window", window).await;
    assert_eq!(rows.len(), 64);
    let (_, recorded, _, compared) = zone_rows_seen(&rec);
    assert!(
        compared <= 2 * ZONE_ROWS as u64,
        "{compared} rows compared, at most the two zones the window spans"
    );
    assert!(
        recorded > 0,
        "the zones before it counted from their records"
    );
}

/// `(? ? ? g5)` on `Graphs::Seventeen` in memory: every zone holds seventeen
/// graphs row by row, more than the zones record, so every zone is mixed and
/// a seventeenth of its rows match. A window reads the zones in growing
/// runs, compared one at a time, a zone's rows first and four times as many
/// each after, and counts none of them first: a window its matches never
/// fill takes three compares, and one the first zone fills compares that
/// zone alone. A window with an offset counts the zones before it on their
/// encoding, the zone holding its first match too, then reads from that
/// zone in growing runs again. Each answers as with zones off.
#[tokio::test]
async fn residual_windows_compare_growing_runs() {
    let store = built_store(
        zone_quads(Graphs::Seventeen),
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await;
    let g5 = code_of(&store, "<http://example.org/g5>").await;
    let pattern = crate::CodePattern::new(None, None, None, Some(g5));
    let (rows, zone) = (2 * RUN as u64, ZONE_ROWS as u64);
    // Each run's 40,000 rows hold graph 5 on every seventeenth row from
    // its fifth: 482 rows in its first zone, 1,446 in three and 1,928 in
    // four. Both runs hold 4,706 of them, too few to fill 5,000 rows.
    for (offset, limit, counted, compared) in [
        (0, 5_000, 0, vec![zone, 4 * zone, rows - 5 * zone]),
        (0, 10, 0, vec![zone]),
        (1_500, 5_000, 4, vec![zone, 4 * zone, rows - 8 * zone]),
    ] {
        let tag = format!("the window {offset}..+{limit}");
        let window = || async {
            code_rows::<4>(
                &store
                    .probe_codes(&Probe::from(pattern).window(offset, Some(limit)))
                    .await
                    .unwrap(),
            )
        };
        let (_, rec) = zones_agree(&tag, window).await;
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::ZoneCounted(_) | Event::ZoneRecorded(_))),
            counted,
            "{tag}: the zones counted"
        );
        assert_eq!(compared_rows(&rec), compared, "{tag}: the runs compared");
    }
}

/// `(? ? ? g2)` on `Graphs::Long` in memory: the first two zones hold graph
/// 1 alone and the third holds graph 2 from its middle, so a ten-row window
/// skips the first two, read free, and compares the third alone: a zone
/// with no row to read adds nothing to the run that reads it.
#[tokio::test]
async fn residual_window_runs_grow_by_the_rows_they_read() {
    let store = built_store(zone_quads(Graphs::Long), LayoutStrategy::Dictionary, vec![]).await;
    let g2 = code_of(&store, "<http://example.org/g2>").await;
    let pattern = crate::CodePattern::new(None, None, None, Some(g2));
    let window = || async {
        code_rows::<4>(
            &store
                .probe_codes(&Probe::from(pattern).window(0, Some(10)))
                .await
                .unwrap(),
        )
    };
    let (rows, rec) = zones_agree("the window", window).await;
    assert_eq!(rows.len(), 10);
    assert_eq!(
        compared_rows(&rec),
        [ZONE_ROWS as u64],
        "the third zone compared alone"
    );
}

/// [`ROWS`]-free fixture of six zones: quads `(s{i:06}, p{i % 3}, "o{i % 50}",
/// graph(i))` in row order.
fn six_zones(graph: impl Fn(usize) -> GraphName) -> Vec<Quad> {
    (0..6 * ZONE_ROWS)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:06}"),
                &format!("http://example.org/p{}", i % 3),
                &format!("o{}", i % 50),
                graph(i),
            )
        })
        .collect()
}

/// Row `i`'s graph: g1 and g2 in turn, row by row, where g1 is `held`; g2
/// and g3 in turn elsewhere.
fn alternating_graph(i: usize, held: bool) -> GraphName {
    let first = if held { 1 } else { 2 };
    iri_graph(&format!("g{}", first + i % 2))
}

/// What a recorder saw a residual compare: its compares, the probes bound
/// to encoded columns, and the columns decoded into their caches.
fn compare_work(rec: &Recorder) -> (usize, usize, usize) {
    (
        rec.count_where(|e| matches!(e, Event::ResidualCompared(_))),
        rec.count_where(|e| matches!(e, Event::ProbeBound { .. })),
        rec.count(&Event::SharedDecoded),
    )
}

/// `(? p0 ? g1)` on a built store whose zones all hold predicates p0 to p2
/// and graphs g1 and g2 row by row: every zone is mixed in both columns, so
/// a count compares. It compares the adjacent zones as one run, its columns
/// decoded once for it (the residual reads every row), never bound zone by
/// zone to the encoded columns' probes.
#[tokio::test]
async fn a_residual_compares_adjacent_zones_once_and_decodes_its_columns() {
    // With `VORTEX_RDF_ENCODED_SEARCH=0` columns are decoded otherwise.
    if !vortex_rdf_encoded_search::encoded_search_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let (g1, g2) = (iri_graph("g1"), iri_graph("g2"));
    let quads = six_zones(|i| [g1.clone(), g2.clone()][i % 2].clone());
    let store = built_store(quads, LayoutStrategy::Dictionary, vec![]).await;
    let probe = Probe::new(None, Some(iri("p0")), None, Some(g1.clone()));
    let rec = Recorder::start();
    assert_eq!(store.count_probe(&probe).await.unwrap(), 6 * ZONE_ROWS / 6);
    assert_eq!(
        compare_work(&rec),
        (1, 0, 2),
        "one compare, no probe bound, p and g decoded once"
    );
}

/// `(? p0 ? g1)` where only the even zones hold g1 (the odd ones hold g2
/// and g3): the count skips the odd zones and compares the even ones apart,
/// three runs, but decodes the columns once for all of them, as the
/// residual's whole selection reads every row of a column; no probe bound.
#[tokio::test]
async fn a_residual_decodes_its_columns_for_all_its_zones() {
    // With `VORTEX_RDF_ENCODED_SEARCH=0` columns are decoded otherwise.
    if !vortex_rdf_encoded_search::encoded_search_enabled() {
        return;
    }
    let _zones = ForcedZones::set(true);
    let holds_g1 = |i: usize| (i / ZONE_ROWS).is_multiple_of(2);
    let graph = |i: usize| alternating_graph(i, holds_g1(i));
    let store = built_store(six_zones(graph), LayoutStrategy::Dictionary, vec![]).await;
    let want = (0..6 * ZONE_ROWS)
        .filter(|&i| i.is_multiple_of(3) && holds_g1(i) && i.is_multiple_of(2))
        .count();
    let probe = Probe::new(None, Some(iri("p0")), None, Some(iri_graph("g1")));
    let rec = Recorder::start();
    assert_eq!(store.count_probe(&probe).await.unwrap(), want);
    assert_eq!(
        compare_work(&rec),
        (3, 0, 2),
        "three compares, decoded once"
    );
}

/// `(? p0 ? g1)` where g1 is in zones 0, 1, 3 and 4 but not 2 and 5: the
/// zones to compare hold more than half the store, in two runs, so the count
/// compares the whole selection once.
#[tokio::test]
async fn fragmented_zones_left_to_compare_compare_the_whole_selection() {
    let _zones = ForcedZones::set(true);
    let holds_g1 = |i: usize| !matches!(i / ZONE_ROWS, 2 | 5);
    let graph = |i: usize| alternating_graph(i, holds_g1(i));
    let store = built_store(six_zones(graph), LayoutStrategy::Dictionary, vec![]).await;
    let want = (0..6 * ZONE_ROWS)
        .filter(|&i| i.is_multiple_of(3) && holds_g1(i) && i.is_multiple_of(2))
        .count();
    let probe = Probe::new(None, Some(iri("p0")), None, Some(iri_graph("g1")));
    let rec = Recorder::start();
    assert_eq!(store.count_probe(&probe).await.unwrap(), want);
    assert_eq!(
        compared_rows(&rec),
        [6 * ZONE_ROWS as u64],
        "one compare of every row"
    );
}

/// `(? p0 ? g1)` where g1 is in zones 0 to 3 but not 4 and 5: the zones to
/// compare are one run holding more than half the store, so the count and
/// the match each compare the whole selection once, as for several runs,
/// rather than the run alone, a slice of the base that Vortex decodes
/// before comparing it.
#[tokio::test]
async fn one_run_left_to_compare_holding_most_rows_compares_the_whole_selection() {
    let _zones = ForcedZones::set(true);
    let holds_g1 = |i: usize| i / ZONE_ROWS < 4;
    let graph = |i: usize| alternating_graph(i, holds_g1(i));
    let store = built_store(six_zones(graph), LayoutStrategy::Dictionary, vec![]).await;
    let want = (0..6 * ZONE_ROWS)
        .filter(|&i| i.is_multiple_of(3) && holds_g1(i) && i.is_multiple_of(2))
        .count();
    let every_row = [6 * ZONE_ROWS as u64];

    let probe = Probe::new(None, Some(iri("p0")), None, Some(iri_graph("g1")));
    let rec = Recorder::start();
    assert_eq!(store.count_probe(&probe).await.unwrap(), want);
    assert_eq!(
        compared_rows(&rec),
        every_row,
        "the count: one compare of every row"
    );

    let rec = Recorder::start();
    let view = store
        .match_pattern(None, Some(&iri("p0")), None, Some(&iri_graph("g1")))
        .await
        .unwrap();
    assert_eq!(row_list(&view).await.len(), want);
    assert_eq!(
        compared_rows(&rec),
        every_row,
        "the match: one compare of every row"
    );
}

/// `(hub p0 ? g1)` where `hub`'s rows are the store's first six zones, with
/// g1 in zones 0 to 3 but not 4 and 5: the one run to compare holds more
/// than half the selection, but the selection is `hub`'s range, itself a
/// slice of the base, so the match compares the run alone.
#[tokio::test]
async fn one_run_left_to_compare_in_a_range_compares_the_run_alone() {
    let _zones = ForcedZones::set(true);
    let holds_g1 = |i: usize| i / ZONE_ROWS < 4;
    let p0 = "http://example.org/p0";
    let hub = (0..6 * ZONE_ROWS).map(|i| {
        let graph = alternating_graph(i, holds_g1(i));
        make_quad("http://example.org/hub", p0, &format!("o{i:06}"), graph)
    });
    let others = (0..ZONE_ROWS).map(|i| {
        let subject = format!("http://example.org/s{i:06}");
        make_quad(&subject, p0, "o", iri_graph("g2"))
    });
    let quads = hub.chain(others).collect();
    let store = built_store(quads, LayoutStrategy::Dictionary, vec![]).await;
    let want = (0..6 * ZONE_ROWS)
        .filter(|&i| holds_g1(i) && i.is_multiple_of(2))
        .count();

    let rec = Recorder::start();
    let view = store
        .match_pattern(
            Some(&iri_subject("hub")),
            Some(&iri("p0")),
            None,
            Some(&iri_graph("g1")),
        )
        .await
        .unwrap();
    assert_eq!(row_list(&view).await.len(), want);
    assert_eq!(
        compared_rows(&rec),
        [4 * ZONE_ROWS as u64],
        "one compare of the run"
    );
}

/// `(? p0 ? g1)` where every row holds p0, by copy and by reference: p0's
/// run is every row of its component, with g1 in the component's zones 0 to
/// 3 but not 4 and 5. The one run to compare holds more than half the
/// selection, but a component compares a run on its encoding, so the match
/// checks the run alone.
#[tokio::test]
async fn one_run_left_to_compare_in_a_component_compares_the_run_alone() {
    let _zones = ForcedZones::set(true);
    let holds_g1 = |i: usize| i / ZONE_ROWS < 4;
    let quads: Vec<Quad> = (0..6 * ZONE_ROWS)
        .map(|i| {
            let subject = format!("http://example.org/s{i:06}");
            let graph = alternating_graph(i, holds_g1(i));
            make_quad(&subject, "http://example.org/p0", "o", graph)
        })
        .collect();
    let want = (0..6 * ZONE_ROWS)
        .filter(|&i| holds_g1(i) && i.is_multiple_of(2))
        .count();

    for index in [IndexConfig::Copy, IndexConfig::Reference] {
        let name = index.name();
        let store = built_store(quads.clone(), LayoutStrategy::Dictionary, index.types()).await;
        let rec = Recorder::start();
        let view = store
            .match_pattern(None, Some(&iri("p0")), None, Some(&iri_graph("g1")))
            .await
            .unwrap();
        assert_eq!(row_list(&view).await.len(), want, "{name}");
        let checked = rec.picked(|e| match e {
            Event::ComponentChecked(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(
            checked,
            [4 * ZONE_ROWS as u64],
            "{name}: one check of the run"
        );
    }
}
