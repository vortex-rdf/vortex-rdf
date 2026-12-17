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
/// passes, which its zones record: it searches 35 objects spread over them
/// but passes over 36 (512 rows of the pass a code, against those rows and
/// 8,192 more), so the run declines the first and tests the second, which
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
        for (objects, located) in [(35, false), (36, true)] {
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
