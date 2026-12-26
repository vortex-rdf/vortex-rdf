//! The keep planner's picks against the sides they pass up: each same-path
//! read timed under the planner's own picks and under each other pick of
//! every question it asks, so a run reports where today's pick is slower
//! than another, and by how much.

use std::hint::black_box;
use std::time::{Duration, Instant};

use super::*;
use crate::store::test_hooks::{ForcedPick, forced_pick};

/// A forced pick: a kind of question, as `Question::kind` names it, and
/// the pick every question of that kind gets.
type Forced = (&'static str, Pick);

/// One side of a read: the planner's own picks (`forced` is `None`) or one
/// kind of question forced to one pick, with the questions the side asked
/// and its fastest time.
struct Side {
    forced: Option<Forced>,
    asked: Asked,
    best: Duration,
}

/// A read measured: its natural side first, then each forced side that
/// read the matches, and what went wrong with the others.
struct Measured {
    sides: Vec<Side>,
    failures: Vec<String>,
}

impl Measured {
    /// The side that read fastest.
    fn fastest(&self) -> &Side {
        let fastest = self.sides.iter().min_by_key(|side| side.best);
        fastest.expect("a read has its natural side")
    }

    /// How much slower the planner's own picks read than the fastest side.
    fn regret(&self) -> f64 {
        regret(self.sides[0].best, self.fastest().best)
    }
}

/// The sides to force for a read that asked `asked`: each pick the read
/// did not give a kind at every ask of it, in the order `asked` lists the
/// kinds (both picks of a kind asked both ways).
fn variants(asked: &Asked) -> Vec<Forced> {
    let gave = |kind, pick| asked.contains(&(kind, pick));
    let mut kinds: Vec<&'static str> = asked.iter().map(|&(kind, _)| kind).collect();
    kinds.dedup();
    let mut variants = Vec::new();
    for kind in kinds {
        for (pick, other) in [(Pick::Lookup, Pick::Pass), (Pick::Pass, Pick::Lookup)] {
            if !gave(kind, pick) || gave(kind, other) {
                variants.push((kind, pick));
            }
        }
    }
    variants
}

/// `natural` over `fastest`, each counted as at least a nanosecond.
fn regret(natural: Duration, fastest: Duration) -> f64 {
    let nanos = |time: Duration| time.as_nanos().max(1) as f64;
    nanos(natural) / nanos(fastest)
}

/// A multi-thread runtime whose every thread forces `forced` from its
/// start: a file read's splits run on the workers, and ask there.
fn side_runtime(forced: Option<Forced>) -> tokio::runtime::Runtime {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if let Some(forced) = forced {
        builder.on_thread_start(move || std::mem::forget(ForcedPick::set(forced)));
    }
    builder.build().unwrap()
}

/// One read of `case` in `store` through `entry`, the store calls
/// [`attempt`] makes, its results dropped unconverted.
async fn timed(store: &VortexRdfStore, case: &Resolved, entry: Entry) -> Result<()> {
    let window = || case.probe().window(0, Some(WINDOW));
    match entry {
        Entry::CountProbe => {
            black_box(store.count_probe(&case.probe()).await?);
        }
        Entry::ProbeCodes => {
            black_box(store.probe_codes(&window()).await?);
        }
        Entry::ProbeCodeChunks => {
            let chunks: Vec<Vec<Buffer<TermCode>>> = store
                .probe_code_chunks(&window(), &QuadColumn::ALL, CHUNK_ROWS)
                .await?
                .try_collect()
                .await?;
            black_box(chunks);
        }
        Entry::RunProbe => {
            let view = store.run_probe(&window()).await?;
            black_box(view.code_columns_gathered().await?);
        }
        Entry::KeepSize => {
            black_box(case.kept(store, false).await?.size().await?);
        }
        Entry::KeepRows => {
            let view = case.kept(store, false).await?;
            black_box(view.code_columns_gathered().await?);
        }
        Entry::KeepWindow => {
            let view = case.kept(store, false).await?.window(0, WINDOW).await?;
            black_box(view.code_columns_gathered().await?);
        }
        other => unreachable!("{other:?} is not timed"),
    }
    Ok(())
}

/// `case` read through `entry` in `store` under the planner's own picks
/// and under each other pick of every question that read asks
/// ([`variants`]). Each side reads once on a current-thread runtime, where
/// it records what it asks: its rows must be `matches`, and a forced side
/// must ask its kind with its pick alone, or it is a failure and not
/// timed. Then each round times every side once on a runtime of its own
/// ([`side_runtime`]), in an order turned by one each round, and a side
/// keeps its fastest round. A read that asks nothing is not timed.
fn measure(
    store: &VortexRdfStore,
    case: &Resolved,
    entry: Entry,
    matches: &HashSet<[TermCode; 4]>,
    rounds: usize,
) -> Measured {
    let recording = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let record = |forced: Option<Forced>| {
        let _forced = forced.map(ForcedPick::set);
        recording.block_on(async {
            let rec = Recorder::start();
            let outcome = attempt(store, case, entry)
                .await
                .unwrap_or_else(|error| Outcome::Failed(error.to_string()));
            (outcome, rec.planned())
        })
    };
    let mut failures = Vec::new();
    let (outcome, asked) = record(None);
    if let Some(wrong) = disagreement(&outcome, matches) {
        failures.push(format!("natural: {wrong}"));
    }
    let natural = Side {
        forced: None,
        asked,
        best: Duration::ZERO,
    };
    if natural.asked.is_empty() {
        return Measured {
            sides: vec![natural],
            failures,
        };
    }
    let mut sides = vec![natural];
    for forced @ (kind, pick) in variants(&sides[0].asked) {
        let (outcome, asked) = record(Some(forced));
        let side = format!("{kind}→{}", picked(pick));
        let other = if pick == Pick::Lookup {
            Pick::Pass
        } else {
            Pick::Lookup
        };
        if let Some(wrong) = disagreement(&outcome, matches) {
            failures.push(format!("{side}: {wrong}"));
        } else if !asked.contains(&forced) || asked.contains(&(kind, other)) {
            let asked = listed(&asked);
            failures.push(format!("{side}: the pick did not take, asked [{asked}]"));
        } else {
            sides.push(Side {
                forced: Some(forced),
                asked,
                best: Duration::ZERO,
            });
        }
    }
    let runtimes: Vec<_> = sides.iter().map(|side| side_runtime(side.forced)).collect();
    let mut best = vec![Duration::MAX; sides.len()];
    for round in 0..rounds {
        for turn in 0..sides.len() {
            let i = (turn + round) % sides.len();
            let _forced = sides[i].forced.map(ForcedPick::set);
            let time = runtimes[i].block_on(async {
                let start = Instant::now();
                let read = timed(store, case, entry).await;
                read.expect("a side checked against the matches reads");
                start.elapsed()
            });
            best[i] = best[i].min(time);
        }
    }
    for (side, best) in sides.iter_mut().zip(best) {
        side.best = best;
    }
    Measured { sides, failures }
}

#[test]
fn variants_force_each_pick_a_kind_did_not_always_give() {
    let asked: Asked = [
        ("RunDecline", Pick::Lookup),
        ("RunLength", Pick::Pass),
        ("Listing", Pick::Lookup),
        ("Listing", Pick::Pass),
    ]
    .into();
    assert_eq!(
        variants(&asked),
        [
            ("Listing", Pick::Lookup),
            ("Listing", Pick::Pass),
            ("RunDecline", Pick::Pass),
            ("RunLength", Pick::Lookup),
        ]
    );
}

#[test]
fn regret_is_natural_over_the_fastest_side() {
    let us = Duration::from_micros;
    assert_eq!(regret(us(12), us(10)), 1.2);
    assert_eq!(regret(us(10), us(10)), 1.0);
    assert_eq!(regret(Duration::ZERO, Duration::ZERO), 1.0);
}

/// A forced side's runtime forces its pick on the workers, where a file
/// read's splits run; a natural side's forces nothing.
#[test]
fn a_variants_workers_force_its_pick() {
    let on_a_worker = |runtime: tokio::runtime::Runtime| {
        runtime.block_on(async { tokio::spawn(async { forced_pick() }).await.unwrap() })
    };
    let forced = ("ServedSearch", Pick::Pass);
    assert_eq!(on_a_worker(side_runtime(Some(forced))), Some(forced));
    assert_eq!(on_a_worker(side_runtime(None)), None);
}

/// One read by copy, in memory and on file: natural searches the set, the
/// pass is forced, and both sides read the matches and are timed.
#[test]
fn forcing_a_pick_times_both_sides() {
    if !locate_enabled() {
        return;
    }
    let setup = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let quads = same_path_quads(PRODUCTS);
    let (_dir, path) = setup.block_on(write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    ));
    let stores = setup.block_on(async {
        [
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
            VortexRdfStore::from_file(&path).await.unwrap(),
        ]
    });
    let case = CASES
        .iter()
        .find(|case| case.name == "?p?? o-set of 3")
        .unwrap();
    for store in &stores {
        let dictionary = setup.block_on(Dictionary::of(store, &quads));
        let resolved = case.resolve(&dictionary);
        let matches: HashSet<[TermCode; 4]> = quads
            .iter()
            .map(|quad| dictionary.row(quad))
            .filter(|row| resolved.admits(row))
            .collect();
        let measured = measure(store, &resolved, Entry::KeepSize, &matches, 1);
        let natural = &measured.sides[0];
        assert!(natural.forced.is_none());
        assert!(
            natural.asked.contains(&("ServedSearch", Pick::Lookup)),
            "{:?}",
            natural.asked
        );
        assert!(
            measured
                .sides
                .iter()
                .any(|side| side.forced == Some(("ServedSearch", Pick::Pass)))
        );
        assert!(measured.failures.is_empty(), "{:?}", measured.failures);
        assert!(measured.sides.iter().all(|side| side.best > Duration::ZERO));
        assert!(measured.regret() >= 1.0);
    }
}
