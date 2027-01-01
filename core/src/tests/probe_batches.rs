//! Batches of a store's probes ([`Batch`]): answered as the probes are one by
//! one, the short reads made by the calling thread and the others by tasks.

use std::pin::pin;
use std::sync::Arc;

use super::*;
use crate::blocking::{Batch, block_on};
use crate::store::query::located::locate_enabled;
use crate::{Keep, Probe};

const SUBJECT: &str = "<http://example.org/s010>";
const MOST: &str = "<http://example.org/p0>";
const SOME: &str = "<http://example.org/p1>";
const OBJECT: &str = "\"object 5\"";

/// Five hundred subjects of ten quads each, nine of them of the predicate
/// `p0` and one of `p1`, in the default graph; an object recurs every eleven
/// rows. So `p0` has 4,500 quads, `p1` 500 and an object 454 or 455.
fn quads() -> Vec<Quad> {
    (0..5_000usize)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:03}", i / 10),
                &format!("http://example.org/p{}", usize::from(i % 10 == 0)),
                &format!("object {}", i % 11),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// `quads` under `config` in each [residency](residencies), to share with
/// tasks.
fn stores(
    quads: &[Quad],
    config: IndexConfig,
) -> (tempfile::TempDir, [(&'static str, Arc<VortexRdfStore>); 3]) {
    let setup = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (dir, stores) = setup.block_on(residencies(
        quads,
        LayoutStrategy::Dictionary,
        config.types(),
    ));
    (
        dir,
        stores.map(|(residency, store)| (residency, Arc::new(store))),
    )
}

fn probe(s: Option<&str>, p: Option<&str>, o: Option<&str>) -> Probe {
    Probe::parse(s, p, o, None).unwrap()
}

/// A batch's answers, and how many of its probes the calling thread found and
/// how many it had tasks read. A thread records only before its first
/// blocking call, so each batch is read by one of its own.
fn recorded<T: Send>(batch: impl FnOnce() -> Batch<T> + Send) -> (Vec<T>, usize, usize) {
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let rec = Recorder::start();
            let answers = batch().collect::<Result<_>>().unwrap();
            let found = rec.count(&Event::ProbeLocated);
            (answers, found, rec.count(&Event::ProbeSpawned))
        });
        reader.join().unwrap()
    })
}

/// Counted and read through any window, a batch's probes are answered in
/// their order, each as its own call answers it: under every index, in memory
/// and on file.
#[test]
fn a_batch_answers_as_its_probes_do() {
    let most = probe(None, Some(MOST), None);
    let probes = [
        probe(Some(SUBJECT), None, None),
        most.clone(),
        most.clone().window(3, Some(4)),
        probe(None, Some(SOME), Some(OBJECT)),
        probe(Some("<http://example.org/none>"), None, None),
        most.clone().window(4_400, None),
        probe(None, None, Some(OBJECT)),
        probe(None, None, None),
        most.keep(QuadColumn::S, Keep::range(0..250)),
    ];
    for config in IndexConfig::ALL {
        let (_dir, stores) = stores(&quads(), config);
        for (residency, store) in &stores {
            let counted = probes.each_ref().map(|probe| {
                let count = block_on(pin!(store.count_probe(probe)));
                count.unwrap()
            });
            let [.., kept] = counted;
            assert!(0 < kept && kept < counted[1], "the keep narrows");
            let read = probes.each_ref().map(|probe| {
                let codes = block_on(pin!(store.probe_codes(probe)));
                codes.unwrap()
            });
            for lookahead in [1, 3, 64] {
                let what = format!("{} {residency} through {lookahead}", config.name());
                let counts = Batch::counts(store, probes.to_vec(), lookahead);
                let counts: Vec<_> = counts.collect::<Result<_>>().unwrap();
                assert_eq!(counts, counted, "{what}");
                let codes = Batch::codes(store, probes.to_vec(), lookahead);
                let codes: Vec<_> = codes.collect::<Result<_>>().unwrap();
                assert_eq!(codes, read, "{what}");
            }
        }
    }
}

/// A probe whose read is short is found and read by the calling thread: up to
/// 1,024 rows that lie side by side, or 64 scattered over the quad table. Of
/// several that read more, or a number of rows not known before it, each is
/// read by a task.
#[test]
fn a_short_read_is_made_by_the_calling_thread() {
    if !locate_enabled() {
        return;
    }
    let subject = probe(Some(SUBJECT), None, None);
    let most = probe(None, Some(MOST), None);
    let both = probe(None, Some(SOME), Some(OBJECT));
    let first = |rows| most.clone().window(100, Some(rows));
    for config in IndexConfig::ALL {
        // Probes, and whether the count and the codes of each are read here.
        let cases = match config {
            IndexConfig::NoIndex => {
                vec![(subject.clone(), true, true), (most.clone(), false, false)]
            }
            IndexConfig::Copy => vec![
                (subject.clone(), true, true),
                (most.clone(), true, false),
                (first(1_024), true, true),
                (first(1_025), false, false),
                (both.clone(), true, true),
            ],
            IndexConfig::Reference => vec![
                (subject.clone(), true, true),
                (most.clone(), true, false),
                (first(64), true, true),
                (first(65), false, false),
                (both.clone(), false, false),
            ],
        };
        let (_dir, stores) = stores(&quads(), config);
        for (residency, store) in &stores {
            for (probe, count, codes) in &cases {
                let what = format!("{} {residency} {probe:?}", config.name());
                let twice = || vec![probe.clone(), probe.clone()];
                let (_, found, spawned) = recorded(|| Batch::counts(store, twice(), 2));
                let in_tasks = if *count { 0 } else { 2 };
                assert_eq!(spawned, in_tasks, "{what}: counted by tasks");
                assert!(found == 2 || !count, "{what}: counted here");
                let (_, found, spawned) = recorded(|| Batch::codes(store, twice(), 2));
                let in_tasks = if *codes { 0 } else { 2 };
                assert_eq!(spawned, in_tasks, "{what}: read by tasks");
                assert!(found == 2 || !codes, "{what}: read here");
            }
        }
    }
}
