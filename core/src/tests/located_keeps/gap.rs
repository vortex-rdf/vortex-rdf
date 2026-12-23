//! The copy-run gate on a gap run: a run of a copy index whose graph it
//! checks row by row (`(? p ? g)` on `index:posg`). The general match the
//! run would decline to reads that check at every row of its view before
//! it looks a keep up, and then looks it up in the rows the check passes,
//! or passes over them: the gate weighs those rows, as the run's zones
//! count them, and charges the general match the read. A check its
//! column's bounds settle leaves no gap.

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

/// Over 20,000 quads in graphs `g1` and `g2` by turns, each object's 100
/// rows alternating between them in subject order, `(? p ? g1)` is a gap
/// run of `p`'s 20,000 rows in `index:posg`, every zone of it holding both
/// graphs. The general match's view is the 10,000 rows the graph check
/// passes, which its zones record: it searches 142 objects spread over
/// them but passes over 143 (128 rows of the pass a code, against those
/// rows and 8,192 more), so the run declines the first and tests the second, which
/// against the run's 20,000 rows it would decline too.
#[tokio::test]
async fn a_gap_run_weighs_the_rows_its_check_passes() {
    if !locate_enabled() {
        return;
    }
    let quads = gap_quads(20_000, |i| 1 + (i / 200) % 2);
    let indexes = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        for (objects, located) in [(142, false), (143, true)] {
            let what = format!("{residency}: {objects} objects of a gap run");
            let probe = gap_probe(store, spread(objects)).await;
            assert_located_or_declined(store, &probe, located, &what).await;
        }
    }
}

/// The general match reads a gap run's check at every row of its view
/// before it searches a keep, at about half a row of the run's test each:
/// two adjacent objects, 200 rows of the run, are tested on it rather than
/// searched beside a read of the view's 20,000 graphs, while two objects
/// 20,000 rows apart decline. On a store of one graph, whose column's
/// bounds settle the check, there is no gap and the adjacent pair declines.
#[tokio::test]
async fn a_gap_run_charges_the_general_match_its_check() {
    if !locate_enabled() {
        return;
    }
    let indexes = vec![IndexType::SecondaryByCopy];
    for (graphs, adjacent_located) in [(2, true), (1, false)] {
        let quads = gap_quads(20_000, |i| 1 + (i / 200) % graphs);
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            for (objects, located) in [([0, 1], adjacent_located), ([0, 199], false)] {
                let what = format!("{residency}: {graphs} graphs, objects {objects:?}");
                let probe = gap_probe(store, objects).await;
                assert_located_or_declined(store, &probe, located, &what).await;
            }
        }
    }
}

/// The views `rec`'s reads weighed a keep's decline against, in order:
/// each `(view_rows, checked)` the general match would read.
fn weighed_views(rec: &Recorder) -> Vec<(u64, u64)> {
    use crate::store::query::planner::Question;

    rec.picked(|event| match event {
        Event::Planned {
            question: Question::RunDecline {
                view_rows, checked, ..
            },
            ..
        } => Some((*view_rows, *checked)),
        _ => None,
    })
}

/// A gap run its statistics leave empty answers at once, empty, and weighs
/// its decline no further: `(? p ? p)` checks `index:posg`'s `g` against a
/// code no row's graph holds (`p`'s own). Its keep of two objects, whose
/// rows span the run's first 10,100, would decline its exact view for the
/// general match, so the run asks its statistics to weigh the view as that
/// match reads it; the column's bounds then leave no row, and the run
/// answers.
#[tokio::test]
async fn a_gap_run_its_statistics_empty_answers_empty() {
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
        let read = (
            rec.count(&Event::ProbeLocated),
            rec.count(&Event::LocatedKeepDeclined),
            rec.count(&Event::StatisticsAsked),
        );
        assert_eq!(read, (1, 0, 1), "{residency}: located, declined, asked");
        assert_eq!(
            weighed_views(&rec),
            [(20_000, 0)],
            "{residency}: the exact view alone"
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

/// A gap run weighs its decline against the rows its zones count its
/// check passing: over [`zoned_quads`] with the first zone's objects all
/// in `g1`, the second's even subjects in `g1` and odd ones in `g2`, and
/// the third's all in `g2`, `(? p ? g1)` counts every row of the first
/// zone, the 4,096 the second records holding `g1` and none of the third:
/// 12,288 of the view's 24,576, every one of which the general match
/// checks. The run first weighs the exact view, which its two objects
/// would decline.
#[tokio::test]
async fn a_gap_run_counts_its_view_zone_by_zone() {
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
            [(24_576, 0), (12_288, 24_576)],
            "{residency}: the views weighed"
        );
        assert_eq!(rec.count(&Event::StatisticsAsked), 1, "{residency}");
        let got: BTreeSet<_> = got.into_iter().collect();
        assert_eq!(got, general_rows(store, &probe).await, "{residency}");
    }
}

/// Two checks a zone leaves unsettled count every row of it: by a copy
/// index over a quad table not sorted by subject, `(s064 p ? g1)` is a gap
/// run of `index:posg` checked on `s` and on `g`. Over [`zoned_quads`] with
/// the first two zones' even subjects in `g1` and odd ones in `g2`, and the
/// third's all in `g2`, each of the first two holds every subject and both
/// graphs and counts its 8,192 rows, and the third none: 16,384 of the
/// view's 24,576.
#[tokio::test]
async fn two_unsettled_checks_count_every_row_of_their_zone() {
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
            [(24_576, 0), (16_384, 24_576)],
            "{residency}: the views weighed"
        );
        assert_eq!(rec.count(&Event::StatisticsAsked), 1, "{residency}");
        let got: BTreeSet<_> = got.into_iter().collect();
        assert_eq!(got, general_rows(store, &probe).await, "{residency}");
    }
}
