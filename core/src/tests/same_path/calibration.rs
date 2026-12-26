//! The keep planner's picks against the sides they pass up: each same-path
//! read timed under the planner's own picks and under each other pick of
//! every question it asks, so a run reports where today's pick is slower
//! than another, and by how much.

use std::fmt::Write as _;
use std::hint::black_box;
use std::time::{Duration, Instant};

use super::cases::Case;
use super::*;
use crate::store::test_hooks::{ForcedPick, forced_pick};

/// The variable whose product counts, separated by commas, replace the two
/// sizes a run calibrates at.
const SIZES_VAR: &str = "VORTEX_CALIBRATION_PRODUCTS";

/// The larger size a run calibrates at, beside the same-path test's own
/// [`PRODUCTS`]: 1,504,200 quads, a feature predicate of 1,000,000 rows.
const SCALED_PRODUCTS: usize = 250_000;

/// The regret from which a read is listed: below it, a read's sides are
/// within the timer's swing.
const LISTED_REGRET: f64 = 1.10;

/// The entry points timed: the first of each group of reads that ask
/// alike, and a view's whole read beside its count.
const TIMED: [Entry; 7] = [
    Entry::CountProbe,
    Entry::ProbeCodes,
    Entry::ProbeCodeChunks,
    Entry::RunProbe,
    Entry::KeepSize,
    Entry::KeepRows,
    Entry::KeepWindow,
];

/// What the report states first: how the times were taken, and what they
/// leave out.
const LIMITS: &str = "\
Each read is timed under the planner's own picks (natural) and under each \
other pick of every question it asked, one kind of question at a time; a \
side's time is its fastest round, each timed right after an untimed read \
of the same side, so no side is timed after another's heavier read. Regret \
is natural's time over the fastest side's. Where the sides do the same work, \
the fastest of them still falls a little below natural's by chance, so \
the share lost runs slightly high. Case names are the same-path test's \
own: the gaps, costs and outcomes they state hold in that test, whose \
hooks force them, and are not forced here, where every question is priced \
by the planner's rules. The build is a test build: the \
`observe!` events and test seams are compiled in, each a thread-local read \
when nothing records, alike on every side, so the ratios hold while the \
times run a little above a production build's. Caches are warm, the OS \
page cache too for files. Reads under about 20 µs swing by several per \
cent, so regrets under 1.10 are not listed.";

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

    /// How much slower the planner's own picks read than the fastest side
    /// that forced `kind`, if that side read faster.
    fn regret_against(&self, kind: &str) -> f64 {
        let natural = self.sides[0].best;
        let forced = self
            .sides
            .iter()
            .filter(|side| side.forced.is_some_and(|(k, _)| k == kind));
        let fastest = forced.map(|side| side.best).min().unwrap_or(natural);
        regret(natural, fastest.min(natural))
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

/// One read measured, where and through what.
struct Row {
    products: usize,
    config: &'static str,
    residency: &'static str,
    case: &'static str,
    entry: Entry,
    measured: Measured,
}

impl Row {
    /// Whether the read asked a question, and so was timed.
    fn timed(&self) -> bool {
        !self.measured.sides[0].asked.is_empty()
    }

    /// The read's backend: its index set and residency.
    fn backend(&self) -> String {
        format!("{}, {}", self.config, self.residency)
    }
}

/// The sizes a run calibrates at: those `var` lists, separated by commas,
/// or the same-path test's own and [`SCALED_PRODUCTS`].
fn sizes_from(var: Option<&str>) -> Vec<usize> {
    let Some(var) = var else {
        return vec![PRODUCTS, SCALED_PRODUCTS];
    };
    let size = |size: &str| {
        size.trim().parse().unwrap_or_else(|_| {
            panic!("{SIZES_VAR}: `{var}` is not product counts separated by commas")
        })
    };
    var.split(',').map(size).collect()
}

/// The cases a run times: [`CASES`] in order, each but the first of those
/// that read alike once their hooks drop ([`Case::reads_as`]).
fn distinct_cases() -> Vec<Case> {
    let mut distinct: Vec<Case> = Vec::new();
    for case in CASES {
        if !distinct.iter().any(|kept| kept.reads_as(&case)) {
            distinct.push(case);
        }
    }
    distinct
}

/// A current-thread runtime, where reads record what they ask.
fn current_thread() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Every distinct case read through every [`TIMED`] entry point in the
/// same-path store of `products` products, under each index set, read
/// into memory and off its file, each read measured over `rounds` rounds.
fn calibrate(products: usize, rounds: usize) -> Vec<Row> {
    let setup = current_thread();
    let quads = same_path_quads(products);
    let cases = distinct_cases();
    let mut rows = Vec::new();
    for config in IndexConfig::ALL {
        let (_dir, path) = setup.block_on(write_store_file(
            quads.clone(),
            LayoutStrategy::Dictionary,
            config.types(),
        ));
        let stores = setup.block_on(async {
            [
                ("memory", VortexRdfStore::from_file_in_memory(&path).await),
                ("file", VortexRdfStore::from_file(&path).await),
            ]
            .map(|(residency, store)| (residency, store.unwrap()))
        });
        let dictionary = setup.block_on(Dictionary::of(&stores[0].1, &quads));
        let coded: Vec<[TermCode; 4]> = quads.iter().map(|quad| dictionary.row(quad)).collect();
        for case in &cases {
            eprintln!("{products} products, {}: {}", config.name(), case.name);
            let resolved = case.resolve(&dictionary);
            let matches: HashSet<[TermCode; 4]> = coded
                .iter()
                .filter(|row| resolved.admits(row))
                .copied()
                .collect();
            for &(residency, ref store) in &stores {
                for entry in TIMED {
                    rows.push(Row {
                        products,
                        config: config.name(),
                        residency,
                        case: case.name,
                        entry,
                        measured: measure(store, &resolved, entry, &matches, rounds),
                    });
                }
            }
        }
    }
    rows
}

/// A side as the report names it: `natural`, or the kind and pick forced.
fn side_name(forced: Option<Forced>) -> String {
    match forced {
        None => "natural".to_owned(),
        Some((kind, pick)) => format!("{kind}→{}", picked(pick)),
    }
}

/// `time` in µs, or in ms from 10 ms.
fn shown(time: Duration) -> String {
    let micros = time.as_secs_f64() * 1e6;
    if micros < 10_000.0 {
        format!("{micros:.1} µs")
    } else {
        format!("{:.1} ms", micros / 1e3)
    }
}

/// The share of `natural`'s time the fastest side would have saved, in
/// per cent.
fn lost(natural: Duration, fastest: Duration) -> String {
    format!("{:.1}%", (1.0 - 1.0 / regret(natural, fastest)) * 100.0)
}

/// The natural and fastest sides' times summed over `rows`.
fn totals<'a>(rows: impl IntoIterator<Item = &'a Row>) -> (usize, Duration, Duration) {
    rows.into_iter().fold(
        (0, Duration::ZERO, Duration::ZERO),
        |(n, natural, fastest), row| {
            let measured = &row.measured;
            (
                n + 1,
                natural + measured.sides[0].best,
                fastest + measured.fastest().best,
            )
        },
    )
}

/// The report of `rows`: what the times leave out, then for each size the
/// time the planner's picks lost in all and by backend, the reads at least
/// [`LISTED_REGRET`] slower than a forced side, worst first, and each
/// question's reads by backend; then every failure.
fn report(rows: &[Row]) -> String {
    let allocator = allocator();
    let mut out = format!("# Keep planner calibration\n\nAllocator: {allocator}\n\n{LIMITS}\n");
    let mut sizes: Vec<usize> = rows.iter().map(|row| row.products).collect();
    sizes.sort();
    sizes.dedup();
    for products in sizes {
        let all: Vec<&Row> = rows.iter().filter(|row| row.products == products).collect();
        let timed: Vec<&Row> = all.iter().copied().filter(|row| row.timed()).collect();
        let (n, natural, fastest) = totals(timed.iter().copied());
        let untimed = all.len() - n;
        let _ = write!(
            out,
            "\n## {products} products\n\n{n} reads timed ({untimed} asked no \
             question and were not timed). The planner's picks took {} in all, \
             the fastest sides {}: {} of the planner's time lost.\n\n\
             | backend | reads | natural | fastest | share lost |\n|---|---|---|---|---|\n",
            shown(natural),
            shown(fastest),
            lost(natural, fastest),
        );
        let mut backends: Vec<String> = timed.iter().map(|row| row.backend()).collect();
        backends.sort();
        backends.dedup();
        for backend in &backends {
            let (n, natural, fastest) = totals(
                timed
                    .iter()
                    .copied()
                    .filter(|row| &row.backend() == backend),
            );
            let _ = writeln!(
                out,
                "| {backend} | {n} | {} | {} | {} |",
                shown(natural),
                shown(fastest),
                lost(natural, fastest)
            );
        }
        let mut slower: Vec<&Row> = timed
            .iter()
            .copied()
            .filter(|row| row.measured.regret() >= LISTED_REGRET)
            .collect();
        slower.sort_by(|a, b| b.measured.regret().total_cmp(&a.measured.regret()));
        let _ = write!(
            out,
            "\n### Reads at least 10% slower than a forced side\n\n\
             | backend | case | entry | natural asked | natural | faster side | its time | regret |\n\
             |---|---|---|---|---|---|---|---|\n"
        );
        for row in slower {
            let measured = &row.measured;
            let (natural, fastest) = (&measured.sides[0], measured.fastest());
            let _ = writeln!(
                out,
                "| {} | {} | {:?} | {} | {} | {} | {} | {:.2} |",
                row.backend(),
                row.case,
                row.entry,
                listed(&natural.asked),
                shown(natural.best),
                side_name(fastest.forced),
                shown(fastest.best),
                measured.regret()
            );
        }
        let _ = write!(
            out,
            "\n### By question and backend\n\n\
             | question | backend | reads asking it | forced 10% faster | worst regret |\n\
             |---|---|---|---|---|\n"
        );
        for kind in KINDS {
            for backend in &backends {
                let asking: Vec<&Row> = timed
                    .iter()
                    .copied()
                    .filter(|row| &row.backend() == backend)
                    .filter(|row| row.measured.sides[0].asked.iter().any(|&(k, _)| k == kind))
                    .collect();
                if asking.is_empty() {
                    continue;
                }
                let regrets: Vec<f64> = asking
                    .iter()
                    .map(|row| row.measured.regret_against(kind))
                    .collect();
                let faster = regrets
                    .iter()
                    .filter(|&&regret| regret >= LISTED_REGRET)
                    .count();
                let worst = regrets.iter().copied().fold(1.0_f64, f64::max);
                let _ = writeln!(
                    out,
                    "| {kind} | {backend} | {} | {faster} | {worst:.2} |",
                    asking.len()
                );
            }
        }
    }
    let failures: Vec<String> = failures(rows);
    if !failures.is_empty() {
        let _ = write!(out, "\n## Failures\n\n");
        for failure in failures {
            let _ = writeln!(out, "- {failure}");
        }
    }
    out
}

/// Every side that failed its check, with the read it belongs to.
fn failures(rows: &[Row]) -> Vec<String> {
    let mut failures = Vec::new();
    for row in rows {
        for failure in &row.measured.failures {
            failures.push(format!(
                "{} products, {}, {}, {:?}: {failure}",
                row.products,
                row.backend(),
                row.case,
                row.entry
            ));
        }
    }
    failures
}

/// Every timed side of `rows`, a line each: the times stage 2 fits its
/// rates to.
fn csv(rows: &[Row]) -> String {
    let mut out = "products,index,residency,case,entry,side,questions,ns\n".to_owned();
    for row in rows.iter().filter(|row| row.timed()) {
        for side in &row.measured.sides {
            let questions: Vec<String> = side
                .asked
                .iter()
                .map(|&(kind, pick)| format!("{kind}:{}", picked(pick)))
                .collect();
            let _ = writeln!(
                out,
                "{},{},{},\"{}\",{:?},{},{},{}",
                row.products,
                row.config,
                row.residency,
                row.case.replace('"', "\"\""),
                row.entry,
                side_name(side.forced),
                questions.join(" "),
                side.best.as_nanos()
            );
        }
    }
    out
}

/// The kinds of question no read's natural side asked.
fn unasked(rows: &[Row]) -> Vec<&'static str> {
    let asked = |kind| {
        rows.iter()
            .any(|row| row.measured.sides[0].asked.iter().any(|&(k, _)| k == kind))
    };
    KINDS.into_iter().filter(|&kind| !asked(kind)).collect()
}

/// Every same-path read timed on six backends at each size, its report
/// printed and every side's time written to a CSV in the temp directory:
/// fails on a forced side that read other rows or whose pick did not take,
/// and on a kind of question no read asked, never on a regret.
#[test]
#[ignore = "times every same-path read on six backends: run in release, see CONTRIBUTING.md"]
fn planner_picks_against_both_sides() {
    if !locate_enabled() {
        return;
    }
    let mut rows = Vec::new();
    for products in sizes_from(std::env::var(SIZES_VAR).ok().as_deref()) {
        let rounds = if products <= PRODUCTS { 5 } else { 3 };
        rows.extend(calibrate(products, rounds));
    }
    println!("{}", report(&rows));
    let path = std::env::temp_dir().join("vortex-calibration.csv");
    std::fs::write(&path, csv(&rows)).unwrap();
    println!("Every side's time: {}", path.display());
    let failures = failures(&rows);
    assert!(
        failures.is_empty(),
        "{} sides failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
    let unasked = unasked(&rows);
    assert!(unasked.is_empty(), "no read asked {unasked:?}");
}

/// The settings in `vars` that change how this process allocates
/// (`GLIBC_TUNABLES`, `LD_PRELOAD` and glibc's `MALLOC_*`), sorted, or
/// glibc's defaults where none is set.
fn allocator_from(vars: impl IntoIterator<Item = (String, String)>) -> String {
    let allocates =
        |name: &str| matches!(name, "GLIBC_TUNABLES" | "LD_PRELOAD") || name.starts_with("MALLOC_");
    let mut set: Vec<String> = vars
        .into_iter()
        .filter(|(name, _)| allocates(name))
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    if set.is_empty() {
        return "glibc's defaults (no GLIBC_TUNABLES, LD_PRELOAD or MALLOC_* set)".to_owned();
    }
    set.sort();
    set.join(", ")
}

/// The allocator settings this process runs under ([`allocator_from`]).
fn allocator() -> String {
    let lossy = |(name, value): (std::ffi::OsString, std::ffi::OsString)| {
        let lossy = |text: std::ffi::OsString| text.to_string_lossy().into_owned();
        (lossy(name), lossy(value))
    };
    allocator_from(std::env::vars_os().map(lossy))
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
/// ([`side_runtime`]), right after an untimed read of the same side
/// ([`schedule`]), and a side keeps its fastest round. A read that asks
/// nothing is not timed.
fn measure(
    store: &VortexRdfStore,
    case: &Resolved,
    entry: Entry,
    matches: &HashSet<[TermCode; 4]>,
    rounds: usize,
) -> Measured {
    let recording = current_thread();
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
        let side = side_name(Some(forced));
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
    for (i, timed_read) in schedule(sides.len(), rounds) {
        let _forced = sides[i].forced.map(ForcedPick::set);
        let time = runtimes[i].block_on(async {
            let start = Instant::now();
            let read = timed(store, case, entry).await;
            read.expect("a side checked against the matches reads");
            start.elapsed()
        });
        if timed_read {
            best[i] = best[i].min(time);
        }
    }
    for (side, best) in sides.iter_mut().zip(best) {
        side.best = best;
    }
    Measured { sides, failures }
}

/// The reads that time `sides` sides over `rounds` rounds, in order, each
/// a side's place and whether it is timed: each round times every side
/// once, starting one side later than the round before, each timed read
/// right after an untimed read of its own side. A read timed after another
/// side's runs slower where that side's read is the heavier, by up to two
/// to three times on reads of tens of microseconds; after its own, every
/// side starts from the same state.
fn schedule(sides: usize, rounds: usize) -> Vec<(usize, bool)> {
    (0..rounds)
        .flat_map(|round| (0..sides).map(move |turn| (turn + round) % sides))
        .flat_map(|side| [(side, false), (side, true)])
        .collect()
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
fn every_timed_read_follows_a_read_of_its_own_side() {
    let order = schedule(3, 3);
    for (at, &(side, timed)) in order.iter().enumerate() {
        if timed {
            assert_eq!(order[at - 1], (side, false), "read {at}");
        }
    }
    let timed: Vec<_> = order
        .iter()
        .filter(|&&(_, timed)| timed)
        .map(|&(side, _)| side)
        .collect();
    assert_eq!(timed, [0, 1, 2, 1, 2, 0, 2, 0, 1]);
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
    let setup = current_thread();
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

#[test]
fn sizes_default_to_the_test_and_the_scaled_store() {
    assert_eq!(sizes_from(None), [2_000, 250_000]);
    assert_eq!(sizes_from(Some("2000")), [2_000]);
    assert_eq!(sizes_from(Some("2000, 40000")), [2_000, 40_000]);
    let bad = std::panic::catch_unwind(|| sizes_from(Some("2k")));
    let message = *bad.unwrap_err().downcast::<String>().unwrap();
    assert!(message.contains("VORTEX_CALIBRATION_PRODUCTS"), "{message}");
}

/// The cases a run times read alike in no two, and every case reads as
/// one of them: a case that only forced other hooks is timed once.
#[test]
fn cases_reading_alike_are_timed_once() {
    let distinct = distinct_cases();
    assert!(distinct.len() < CASES.len());
    for (i, case) in distinct.iter().enumerate() {
        assert!(distinct[..i].iter().all(|earlier| !earlier.reads_as(case)));
    }
    assert!(
        CASES
            .iter()
            .all(|case| distinct.iter().any(|kept| kept.reads_as(case)))
    );
}

/// A read at least a tenth slower than a forced side is listed, with the
/// side that beat it; one 5% slower is not.
#[test]
fn a_read_a_tenth_slower_is_listed() {
    let side = |forced: Option<Forced>, asked: Forced, micros| Side {
        forced,
        asked: [asked].into(),
        best: Duration::from_micros(micros),
    };
    let row = |case, natural, forced| Row {
        products: PRODUCTS,
        config: "copy",
        residency: "memory",
        case,
        entry: Entry::KeepSize,
        measured: Measured {
            sides: vec![
                side(None, ("ServedSearch", Pick::Lookup), natural),
                side(
                    Some(("ServedSearch", Pick::Pass)),
                    ("ServedSearch", Pick::Pass),
                    forced,
                ),
            ],
            failures: Vec::new(),
        },
    };
    let text = report(&[row("slow", 125, 100), row("close", 105, 100)]);
    assert!(
        text.lines().any(|line| line.contains("slow")
            && line.contains("ServedSearch→pass")
            && line.contains("1.25")),
        "{text}"
    );
    assert!(
        !text
            .lines()
            .any(|line| line.contains("close") && line.contains("1.05")),
        "{text}"
    );
}

/// A read whose sides forced on two kinds both beat natural by a tenth
/// counts for each kind in the by-question table, with that kind's own
/// regret, not only for the kind of its fastest side.
#[test]
fn a_question_is_charged_for_each_read_it_beats() {
    let side = |forced: Option<Forced>, asked: &[Forced], micros| Side {
        forced,
        asked: asked.iter().copied().collect(),
        best: Duration::from_micros(micros),
    };
    let natural = [("RunLength", Pick::Pass), ("ServedSearch", Pick::Lookup)];
    let row = Row {
        products: PRODUCTS,
        config: "copy",
        residency: "memory",
        case: "two culprits",
        entry: Entry::KeepSize,
        measured: Measured {
            sides: vec![
                side(None, &natural, 150),
                side(
                    Some(("ServedSearch", Pick::Pass)),
                    &[("RunLength", Pick::Pass), ("ServedSearch", Pick::Pass)],
                    100,
                ),
                side(
                    Some(("RunLength", Pick::Lookup)),
                    &[("RunLength", Pick::Lookup), ("ServedSearch", Pick::Lookup)],
                    120,
                ),
            ],
            failures: Vec::new(),
        },
    };
    let text = report(&[row]);
    assert!(
        text.contains("| ServedSearch | copy, memory | 1 | 1 | 1.50 |"),
        "{text}"
    );
    assert!(
        text.contains("| RunLength | copy, memory | 1 | 1 | 1.25 |"),
        "{text}"
    );
}

/// The share lost is of the planner's own time: natural 125 µs against a
/// fastest side of 100 µs lost a fifth, not a quarter.
#[test]
fn the_share_lost_is_of_the_planners_time() {
    let micros = Duration::from_micros;
    assert_eq!(lost(micros(125), micros(100)), "20.0%");
    assert_eq!(lost(micros(100), micros(100)), "0.0%");
    assert_eq!(lost(Duration::ZERO, Duration::ZERO), "0.0%");
}

/// The report names the allocator settings its times hold for, and says
/// that the cases' names state no forced cost.
#[test]
fn the_report_names_its_allocator_and_what_its_case_names_mean() {
    let vars = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        let owned = |&(name, value): &(&str, &str)| (name.to_owned(), value.to_owned());
        pairs.iter().map(owned).collect()
    };
    assert_eq!(
        allocator_from(vars(&[("HOME", "/root")])),
        "glibc's defaults (no GLIBC_TUNABLES, LD_PRELOAD or MALLOC_* set)"
    );
    assert_eq!(
        allocator_from(vars(&[
            ("MALLOC_ARENA_MAX", "2"),
            ("PATH", "/bin"),
            ("GLIBC_TUNABLES", "glibc.malloc.top_pad=16777216"),
        ])),
        "GLIBC_TUNABLES=glibc.malloc.top_pad=16777216, MALLOC_ARENA_MAX=2"
    );
    let text = report(&[]);
    assert!(text.contains("\nAllocator: "), "{text}");
    assert!(text.contains("are not forced here"), "{text}");
}
