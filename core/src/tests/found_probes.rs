//! Probes found before they are read
//! ([`find_probe`](VortexRdfStore::find_probe)): a found probe says how many
//! rows its reads take at most while none is read, and then reads what the
//! probe's own calls answer.

use super::located_windows::walk_events;
use super::*;
use crate::store::query::located::locate_enabled;
use crate::{CodePattern, Keep, Probe, QuadColumn};

/// Two hundred subjects of ten quads each, a predicate a quad, in the default
/// graph; an object recurs every 97 rows, so 21 quads hold `object 5`, of the
/// subject `s010` its sixth alone.
fn quads() -> Vec<Quad> {
    (0..2_000usize)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:03}", i / 10),
                &format!("http://example.org/p{}", i % 10),
                &format!("object {}", i % 97),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// The subject, the predicate and the object the patterns bind; the quads
/// that hold any two of them hold all three, one quad but for a predicate's
/// and an object's two.
const TERMS: [&str; 3] = [
    "<http://example.org/s010>",
    "<http://example.org/p2>",
    "\"object 5\"",
];

/// The probe of [`TERMS`] at the positions of `bound`, by terms and by the
/// codes `store`'s dictionary gives them.
async fn probes(store: &VortexRdfStore, bound: &[usize]) -> [Probe; 2] {
    let term = |slot: usize| bound.contains(&slot).then(|| TERMS[slot]);
    let by_terms = Probe::parse(term(0), term(1), term(2), None).unwrap();
    let dict = store.dict_reader().unwrap();
    let mut codes = [None; 3];
    for &slot in bound {
        codes[slot] = dict.encode(TERMS[slot]).await.unwrap();
        assert!(codes[slot].is_some(), "{}", TERMS[slot]);
    }
    let [s, p, o] = codes;
    [by_terms, Probe::from(CodePattern::new(s, p, o, None))]
}

/// That `probe` found in `store` answers as the probe's own calls do,
/// whichever of its reads comes first.
async fn answers_as_the_probe(store: &VortexRdfStore, probe: &Probe, what: &str) {
    let count = store.count_probe(probe).await.unwrap();
    let codes = store.probe_codes(probe).await.unwrap();
    let mut found = store.find_probe(probe).await.unwrap();
    assert_eq!(found.count().await.unwrap(), count, "{what}: count");
    assert_eq!(found.codes().await.unwrap(), codes, "{what}: then codes");
    let mut found = store.find_probe(probe).await.unwrap();
    assert_eq!(found.codes().await.unwrap(), codes, "{what}: codes");
    assert_eq!(found.count().await.unwrap(), count, "{what}: then count");
}

/// A probe found reads no row, and says how many its count and its codes
/// read at most: for a run whose every row matches none and its window's,
/// for one whose rows are checked every row of it, and for a probe no run
/// answers nothing. Those a reference index lists are scattered, and a
/// copy's and a subject's are not. It then answers as the probe does, its
/// rows walked as the probe's calls walk them. By terms and by codes, under
/// every index, in memory and on file.
#[tokio::test]
async fn a_found_probe_says_how_many_rows_it_reads() {
    if !locate_enabled() {
        return;
    }
    for config in IndexConfig::ALL {
        // The bound positions, beside the rows a count and a read take.
        let mut cases = vec![(vec![0], Some((0, 10))), (vec![0, 1], Some((0, 1)))];
        cases.extend(match config {
            IndexConfig::NoIndex => vec![
                (vec![0, 2], Some((10, 10))),
                (vec![1], None),
                (vec![2], None),
                (vec![1, 2], None),
            ],
            IndexConfig::Copy => vec![
                (vec![0, 2], Some((0, 1))),
                (vec![1], Some((0, 200))),
                (vec![2], Some((0, 21))),
                (vec![1, 2], Some((0, 2))),
            ],
            IndexConfig::Reference => vec![
                (vec![0, 2], Some((10, 10))),
                (vec![1], Some((0, 200))),
                (vec![2], Some((0, 21))),
                (vec![1, 2], Some((21, 21))),
            ],
        });
        let (_dir, stores) =
            residencies(&quads(), LayoutStrategy::Dictionary, config.types()).await;
        for (residency, store) in &stores {
            for (bound, reads) in &cases {
                let scattered = config == IndexConfig::Reference && !bound.contains(&0);
                for probe in probes(store, bound).await {
                    let what = format!("{} {residency} {probe:?}", config.name());
                    let mut rec = Recorder::start();
                    let mut found = store.find_probe(&probe).await.unwrap();
                    assert_eq!(walk_events(&rec.take()), [], "{what}: no row read");
                    assert_eq!(
                        found.rows_to_count(),
                        reads.map(|(count, _)| count),
                        "{what}"
                    );
                    assert_eq!(found.rows_to_read(), reads.map(|(_, read)| read), "{what}");
                    assert_eq!(found.scattered(), scattered, "{what}");
                    found.codes().await.unwrap();
                    let walked = walk_events(&rec.take());
                    store.probe_codes(&probe).await.unwrap();
                    assert_eq!(walked, walk_events(&rec.take()), "{what}: the walk");
                    drop(rec);
                    answers_as_the_probe(store, &probe, &what).await;
                }
            }
        }
    }
}

/// A read is brief up to 4,096 rows that lie side by side, and up to 256 that
/// a reference index lists, a window's or checked ones; so is a count that
/// reads none, however many match, and no read of a probe no run answers.
#[tokio::test]
async fn a_read_is_brief_up_to_its_limit() {
    if !locate_enabled() {
        return;
    }
    // One predicate's 5,000 quads, of which 256 hold "few" and 257 "more".
    let object = |i: usize| match i {
        0..256 => "few".to_string(),
        256..513 => "more".to_string(),
        _ => format!("object {i}"),
    };
    let quad = |i: usize| {
        let s = format!("http://example.org/s{i:04}");
        make_quad(
            &s,
            "http://example.org/p",
            &object(i),
            GraphName::DefaultGraph,
        )
    };
    let quads: Vec<Quad> = (0..5_000).map(quad).collect();
    for (config, object, limit, count, codes) in [
        (IndexConfig::Copy, None, Some(4_096), true, true),
        (IndexConfig::Copy, None, Some(4_097), false, false),
        (IndexConfig::Copy, None, None, true, false),
        (IndexConfig::Reference, None, Some(256), true, true),
        (IndexConfig::Reference, None, Some(257), false, false),
        (IndexConfig::Reference, None, None, true, false),
        (IndexConfig::Reference, Some("\"few\""), None, true, true),
        (IndexConfig::Reference, Some("\"more\""), None, false, false),
        (IndexConfig::NoIndex, None, Some(1), false, false),
    ] {
        let store = built_store(quads.clone(), LayoutStrategy::Dictionary, config.types()).await;
        let probe = Probe::parse(None, Some("<http://example.org/p>"), object, None).unwrap();
        let probe = probe.window(0, limit);
        let found = store.find_probe(&probe).await.unwrap();
        let what = format!("{} {object:?} {limit:?}", config.name());
        assert_eq!(found.counts_briefly(), count, "{what}: count");
        assert_eq!(found.reads_briefly(), codes, "{what}: codes");
    }
}

/// A long run whose rows are checked is found without its statistics: the
/// first read of it asks them, and the next one goes by what they decided.
#[tokio::test]
async fn a_found_probe_asks_its_statistics_once() {
    if !locate_enabled() {
        return;
    }
    // One subject's 20,000 quads in the order of its hundred predicates, of
    // which the first fifty have "object 5" among their two hundred objects.
    let quad = |i: usize| {
        let p = format!("http://example.org/p{:02}", i / 200);
        let o = format!("object {}", i % 200 + i / 10_000 * 200);
        make_quad("http://example.org/s", &p, &o, GraphName::DefaultGraph)
    };
    let quads: Vec<Quad> = (0..20_000).map(quad).collect();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![]).await;
    let (subject, object) = (Some("<http://example.org/s>"), Some(TERMS[2]));
    for (residency, store) in &stores {
        for (offset, limit, rows) in [(0, None, 50), (7, None, 43), (7, Some(20), 20)] {
            let probe = Probe::parse(subject, None, object, None).unwrap();
            let probe = probe.window(offset, limit);
            let what = format!("{residency} {offset} {limit:?}");
            let rec = Recorder::start();
            let asked = || rec.count(&Event::StatisticsAsked);
            let mut found = store.find_probe(&probe).await.unwrap();
            assert_eq!(found.rows_to_read(), Some(20_000), "{what}");
            assert_eq!(asked(), 0, "{what}: found");
            assert_eq!(found.count().await.unwrap(), rows, "{what}");
            assert_eq!(asked(), 1, "{what}: counted");
            assert_eq!(found.codes().await.unwrap()[0].len(), rows, "{what}");
            assert_eq!(asked(), 1, "{what}: read");
            drop(rec);
            answers_as_the_probe(store, &probe, &what).await;
        }
    }
}

/// A found probe's window is its read's: as many rows as the window keeps of
/// a run whose every row matches, and every row of a run whose rows are
/// checked, which a window may walk to its end. Past the run's end it reads
/// none.
#[tokio::test]
async fn a_found_probe_reads_its_window() {
    if !locate_enabled() {
        return;
    }
    let reference = IndexConfig::Reference.types();
    let (_dir, stores) = residencies(&quads(), LayoutStrategy::Dictionary, reference).await;
    for (residency, store) in &stores {
        for (bound, rows, checked) in [
            (vec![0], 10, false),
            (vec![1], 200, false),
            (vec![1, 2], 21, true),
        ] {
            for probe in probes(store, &bound).await {
                for (offset, limit, kept) in [
                    (0, Some(4), 4),
                    (3, Some(4), 4),
                    (rows - 2, Some(4), 2),
                    (3, None, rows - 3),
                    (rows, Some(4), 0),
                    (rows + 1, None, 0),
                    (0, Some(0), 0),
                ] {
                    let probe = probe.clone().window(offset, limit);
                    let what = format!("{residency} {probe:?}");
                    let found = store.find_probe(&probe).await.unwrap();
                    let reads = if checked { rows } else { kept };
                    assert_eq!(found.rows_to_read(), Some(reads as u64), "{what}");
                    answers_as_the_probe(store, &probe, &what).await;
                }
            }
        }
    }
}

/// A probe with a term the dictionary lacks is found to have no row, and its
/// other terms are looked up once, whatever is then read of it.
#[tokio::test]
async fn a_found_probe_looks_its_terms_up_once() {
    if !locate_enabled() {
        return;
    }
    let copy = IndexConfig::Copy.types();
    let (_dir, stores) = residencies(&quads(), LayoutStrategy::Dictionary, copy).await;
    for (residency, store) in &stores {
        for (object, rows) in [(TERMS[2], 21), ("\"no object\"", 0)] {
            let probe = Probe::parse(None, None, Some(object), None).unwrap();
            let rec = Recorder::start();
            let mut found = store.find_probe(&probe).await.unwrap();
            assert_eq!(found.rows_to_count(), Some(0), "{residency} {object}");
            assert_eq!(found.rows_to_read(), Some(rows), "{residency} {object}");
            let codes = found.codes().await.unwrap();
            assert_eq!(codes[0].len() as u64, rows, "{residency} {object}");
            assert_eq!(
                rec.count(&Event::PatternPrepared),
                1,
                "{residency} {object}"
            );
            drop(rec);
            answers_as_the_probe(store, &probe, residency).await;
        }
    }
}

/// How many rows a probe takes is not known where no located run holds them
/// alone: with a keep that binds no slot, on a view kept (the keep waiting for
/// a read) or narrowed, and on a store whose rows have no codes. The found
/// probe answers as the probe does still, its codes refused where the store
/// has none. A keep of one code binds its slot, so a run holds the rows.
#[tokio::test]
async fn rows_that_no_run_holds_are_not_counted_before_a_read() {
    if !locate_enabled() {
        return;
    }
    let [subject, _, object] = TERMS;
    let by_subject = Probe::parse(Some(subject), None, None, None).unwrap();
    let store = built_store(quads(), LayoutStrategy::Dictionary, vec![]).await;
    let object_code = store.dict_reader().unwrap().encode(object).await.unwrap();
    let keep = Keep::set([object_code.unwrap()]);
    let two = Keep::set([object_code.unwrap(), object_code.unwrap() + 1]);

    let bound = by_subject.clone().keep(QuadColumn::O, keep.clone());
    let found = store.find_probe(&bound).await.unwrap();
    assert_eq!(found.rows_to_read(), Some(10), "a keep of one code");
    answers_as_the_probe(&store, &bound, "a keep of one code").await;

    let keeping = by_subject.clone().keep(QuadColumn::O, two);
    let kept = store.keep(QuadColumn::O, &keep).await.unwrap();
    let narrowed = store.window(50, 100).await.unwrap();
    for (what, store, probe) in [
        ("a keep of two codes", &store, &keeping),
        ("a kept view", &kept, &by_subject),
        ("a narrowed view", &narrowed, &by_subject),
    ] {
        let found = store.find_probe(probe).await.unwrap();
        assert_eq!(found.rows_to_count(), None, "{what}");
        assert_eq!(found.rows_to_read(), None, "{what}");
        answers_as_the_probe(store, probe, what).await;
    }

    let strings = built_store(quads(), LayoutStrategy::Default, vec![]).await;
    for (object, rows) in [(object, 21), ("\"no object\"", 0)] {
        let probe = Probe::parse(None, None, Some(object), None).unwrap();
        let mut found = strings.find_probe(&probe).await.unwrap();
        assert_eq!(found.rows_to_count(), None, "{object}");
        assert_eq!(found.rows_to_read(), None, "{object}");
        assert_eq!(found.count().await.unwrap(), rows, "{object}");
        let refused = found.codes().await.unwrap_err().to_string();
        let asked = strings.probe_codes(&probe).await.unwrap_err().to_string();
        assert_eq!(refused, asked, "{object}");
    }
}
