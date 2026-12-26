//! A reference run's statistics and the set it lists: a set they show every
//! row admitting drops the listing a window left for it, and a run listed
//! before they are asked keeps them to ask.

use super::*;
use crate::tests::located_windows::streams_as_read;

/// 20,000 quads `<s{i:05}> <p> "v{i % 50:02}"`, the last 100 in graph `g2`
/// and the rest in `g1`: every object is one of the 50 `v` literals, the
/// store's only literals.
fn settled_quads() -> Vec<Quad> {
    (0..20_000)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:05}"),
                "http://example.org/p",
                &format!("v{:02}", i % 50),
                numbered_graph(if i < 19_900 { 1 } else { 2 }),
            )
        })
        .collect()
}

/// A set the statistics show every row admitting drops the listing a window
/// left for it: over `p`'s 20,000 rows by reference, kept to all 50 objects
/// (codes that run unbroken from the column's least to its greatest) and to
/// `g2`, which the last 100 rows hold, a window of one row passes the set's
/// listing up (its 50 codes cost 5,000 rows of the test, more than the
/// first block's 4,096) and leaves it to list once the test costs more. Its
/// first block keeps no row; the statistics it then asks settle the set,
/// which every row admits, and drop its listing, and the window is tested
/// on to the first `g2` row without a search. One object short, the set
/// stands, and the window searches its codes once its test has read 12,288
/// rows.
#[tokio::test]
async fn a_set_its_statistics_settle_lists_nothing() {
    use crate::store::test_hooks::{ForcedListingTestRows, ForcedZones};

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((100, 1));
    let _zones = ForcedZones::set(true);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = residencies(&settled_quads(), LayoutStrategy::Dictionary, indexes).await;
    for (residency, store) in &stores {
        let objects = slot_codes(&row_list(store).await, 2);
        assert_eq!(
            (objects.len(), objects[49] - objects[0]),
            (50, 49),
            "{residency}: 50 objects, their codes unbroken"
        );
        let p = code_of(store, "<http://example.org/p>").await;
        let g2 = code_of(store, "<http://example.org/g2>").await;
        let probe = Probe::from(CodePattern::new(None, Some(p), None, None));
        let unkept = probe_rows(store, &probe).await;
        for (kept_objects, settled) in [(&objects[..], true), (&objects[..49], false)] {
            let what = format!("{residency}: {} objects", kept_objects.len());
            let kept = probe
                .clone()
                .keep(QuadColumn::O, Keep::set(kept_objects.iter().copied()))
                .keep(QuadColumn::G, Keep::range(g2..g2 + 1));
            let want = admitted(&unkept, &kept.keeps)[..1].to_vec();
            let mut rec = Recorder::start();
            assert_eq!(
                probe_rows(store, &kept.window(0, Some(1))).await,
                want,
                "{what}: rows"
            );
            let events = rec.take();
            let count = |pick: &dyn Fn(&Event) -> bool| events.iter().filter(|e| pick(e)).count();
            assert_eq!(
                count(&|e| *e == Event::StatisticsAsked),
                1,
                "{what}: statistics"
            );
            assert_eq!(
                count(&|e| *e == Event::KeepSettled { none: false }),
                usize::from(settled),
                "{what}: settled"
            );
            assert_eq!(
                count(&|e| *e == Event::ReferenceSearched { slot: 2 }) == 0,
                settled,
                "{what}: searched"
            );
            assert_eq!(
                count(&|e| matches!(e, Event::LocatedKeepListed(_))),
                0,
                "{what}: listed"
            );
        }
    }
}

/// For `<s{i:05}>`, `i` below 10,000: `<p> "a"` (`<p> "w00"` for the last
/// ten) and `<q> "w{i % 40:02}"`, in `g1`; and `<t> <r> "z"` in `g2`. In
/// the quad table each subject's `p` row comes before its `q` row, and the
/// 40 `w` objects hold every `q` row and the last ten `p` rows.
fn relisted_quads() -> Vec<Quad> {
    let mut quads = Vec::with_capacity(20_001);
    for i in 0..10_000 {
        let subject = format!("http://example.org/s{i:05}");
        let object = if i < 9_990 { "a" } else { "w00" };
        quads.push(make_quad(
            &subject,
            "http://example.org/p",
            object,
            numbered_graph(1),
        ));
        quads.push(make_quad(
            &subject,
            "http://example.org/q",
            &format!("w{:02}", i % 40),
            numbered_graph(1),
        ));
    }
    quads.push(make_quad(
        "http://example.org/t",
        "http://example.org/r",
        "z",
        numbered_graph(2),
    ));
    quads
}

/// A run listed before its statistics are asked keeps them to ask: over
/// `p`'s 10,000 rows by reference, its children holding no graph, so `g1`
/// is checked at the quad table's rows, a window of one row kept to the 40
/// `w` objects, consecutive codes listed as the range they fill (its two
/// searches costing 400 rows of the test, the rows it lists nothing), reads
/// blocks of 64, 256 and 1,024 rows, then lists the rest of the run, before
/// it has read the 4,096 that would ask the statistics. The run it lists,
/// the codes' 10,010 rows cut to the 8,666 past those tested, asks them
/// once it has read its first 4,096 rows, all `q` rows, then reaches the
/// last ten `p` rows. Streamed a row and 8,192 rows a chunk, the window
/// walks the run as its whole read does.
#[tokio::test]
async fn a_run_listed_before_its_statistics_keeps_them_to_ask() {
    use crate::store::test_hooks::{ForcedListingTestRows, ForcedReferenceGraphs, ForcedZones};

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((200, 0));
    let _zones = ForcedZones::set(true);
    let indexes = vec![IndexType::SecondaryByReference];
    let (_dir, stores) = {
        let _no_graphs = ForcedReferenceGraphs::set(false);
        residencies(&relisted_quads(), LayoutStrategy::Dictionary, indexes).await
    };
    for (residency, store) in &stores {
        let p = code_of(store, "<http://example.org/p>").await;
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let mut objects = Vec::new();
        for i in 0..40 {
            objects.push(code_of(store, &format!("\"w{i:02}\"")).await);
        }
        let probe = Probe::from(CodePattern::new(None, Some(p), None, Some(g1)));
        let unkept = probe_rows(store, &probe).await;
        assert_eq!(unkept.len(), 10_000, "{residency}: p's run");
        let kept = probe.keep(QuadColumn::O, Keep::set(objects));
        let want = admitted(&unkept, &kept.keeps)[..1].to_vec();
        let mut rec = Recorder::start();
        assert_eq!(
            probe_rows(store, &kept.clone().window(0, Some(1))).await,
            want,
            "{residency}: rows"
        );
        let events = rec.take();
        assert_eq!(
            tested_then_listed(&events),
            (1_344, Some(10_010)),
            "{residency}: rows tested, then listed"
        );
        let at = |pick: &dyn Fn(&Event) -> bool| {
            events
                .iter()
                .enumerate()
                .filter(|(_, e)| pick(e))
                .map(|(at, _)| at)
                .collect::<Vec<_>>()
        };
        let (listed, asked) = (
            at(&|e| matches!(e, Event::LocatedKeepListed(_))),
            at(&|e| *e == Event::StatisticsAsked),
        );
        assert_eq!(asked.len(), 1, "{residency}: statistics asked once");
        let between: u64 = events[listed[0]..asked[0]]
            .iter()
            .map(|event| match event {
                Event::LocatedBlock(rows) => *rows,
                _ => 0,
            })
            .sum();
        assert_eq!(
            between, 4_096,
            "{residency}: the listed run's rows read before it asked"
        );
        drop(rec);
        let window = kept.window(0, Some(1));
        for batch in [1, 8_192] {
            streams_as_read(store, &window, batch, residency).await;
        }
    }
}
