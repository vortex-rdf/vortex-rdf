//! A probe's keeps left to test on its located run, classed by zones: a
//! keep is a zone check of the table its column is read from, a sorted
//! run's own or the quad table at a reference or listed run's row ids, so a
//! zone holding none of its codes is skipped unread, one holding only them
//! is taken untested, and only the rest is read to test it. The quad
//! table's whole bounds settle a keep before any zone. Zones on and off
//! answer alike, as the general match does.

use super::*;
use crate::store::test_hooks::ForcedKeepsBound;
use crate::{CodePattern, Keep};

/// Rows `rec` saw read at a keep's column to test it.
fn keep_rows_read(rec: &Recorder) -> u64 {
    rec.rows(|e| match e {
        Event::LocatedKeepRead(rows) => Some(*rows),
        _ => None,
    })
}

/// Rows `rec` saw tested for a keep: read at its column, or counted from a
/// whole zone's record of its codes, unread.
fn keep_rows_tested(rec: &Recorder) -> u64 {
    keep_rows_read(rec) + zone_recorded(rec).iter().sum::<u64>()
}

/// The rows of `probe` on `store` are the general match's, as a kept
/// probe answers them with zones on and off alike ([`kept_answers`]), and
/// they number `count`.
async fn answers_as_rows_do(what: &str, store: &VortexRdfStore, probe: &Probe, count: usize) {
    let (answers, _) = zones_agree(what, || kept_answers(store, probe)).await;
    let mut rows = answers.windows[3].clone();
    rows.sort_unstable();
    let general = sorted_rows(&store.run_probe(probe).await.unwrap()).await;
    assert_eq!(rows, general, "{what}: the general match's rows");
    assert_eq!(answers.count, count, "{what}: the count");
}

/// `? type ? ?` on `store`, kept by `keeps`.
async fn type_probe(store: &VortexRdfStore, keeps: Vec<(QuadColumn, Keep)>) -> Probe {
    let ty = code_of(store, "<http://example.org/type>").await;
    let mut probe = Probe::from(CodePattern::new(None, Some(ty), None, None));
    for (column, keep) in keeps {
        probe = probe.keep(column, keep);
    }
    probe
}

/// The type run of the long graphs, the quad table's rows 40,000..80,000
/// (`index:posg`'s by copy, the rows `index:ref-p` lists by reference),
/// kept to graph 1: zones 8 and 9 hold graph 2 alone and are skipped, zones
/// 5 and 6 graph 1 alone and are taken untested, and only the run's rows
/// in zones 4 and 7 are tested for the keep, on file and in memory, each
/// read once or, a whole zone counted, counted from its record. With zones
/// off every row of the run is read.
#[tokio::test]
async fn a_graph_keep_reads_only_the_zones_it_leaves_mixed() {
    use crate::store::test_hooks::ForcedZones;

    if !locate_enabled() {
        return;
    }
    // The run's rows in zone 4 (40,000..40,960) and zone 7.
    let mixed = (5 * ZONE_ROWS - RUN + ZONE_ROWS) as u64;
    let (_dirs, stores) = long_stores(&[IndexConfig::Copy, IndexConfig::Reference]).await;
    for (tag, store) in &stores {
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let probe = type_probe(store, vec![(QuadColumn::G, Keep::set([g1]))]).await;
        let count = || async { store.count_probe(&probe).await.unwrap() };
        let (counted, rec) = zones_agree(tag, count).await;
        assert_eq!(counted, RUN / 2, "{tag}: graph 1's rows");
        assert_eq!(rec.count(&Event::ProbeLocated), 1, "{tag}: the run answers");
        assert_eq!(
            keep_rows_tested(&rec),
            mixed,
            "{tag}: the mixed zones' rows"
        );
        drop(rec);
        let _off = ForcedZones::set(false);
        let rec = Recorder::start();
        count().await;
        assert_eq!(keep_rows_read(&rec), RUN as u64, "{tag}: zones off");
    }
}

/// The type run by reference with its object set listed (the listing
/// forced to cost nothing) and a graph keep beside it: the listed run's ids
/// are the type run's, the quad table's rows 40,000..80,000, at which the
/// quad table's zones class the graph keep, so it reads only the rows in
/// zones 4 and 7, as on the run itself; with zones off, every listed row.
#[tokio::test]
async fn a_keep_beside_a_listed_set_reads_only_its_mixed_zones() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    use crate::store::test_hooks::{ForcedListingTestRows, ForcedZones};

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    let mixed = (5 * ZONE_ROWS - RUN + ZONE_ROWS) as u64;
    let (_dirs, stores) = long_stores(&[IndexConfig::Reference]).await;
    for (tag, store) in &stores {
        let taxon = code_of(store, "\"Taxon\"").await;
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let keeps = vec![
            (QuadColumn::O, Keep::set([taxon])),
            (QuadColumn::G, Keep::set([g1])),
        ];
        let probe = type_probe(store, keeps).await;
        let count = || async { store.count_probe(&probe).await.unwrap() };
        let (counted, rec) = zones_agree(tag, count).await;
        assert_eq!(counted, RUN / 2, "{tag}: graph 1's rows");
        let listed = rec.rows(|e| match e {
            Event::LocatedKeepListed(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(listed, RUN as u64, "{tag}: the set's rows listed");
        assert_eq!(keep_rows_read(&rec), mixed, "{tag}: the mixed zones' rows");
        drop(rec);
        answers_as_rows_do(tag, store, &probe, RUN / 2).await;
        let _off = ForcedZones::set(false);
        let rec = Recorder::start();
        count().await;
        assert_eq!(keep_rows_read(&rec), RUN as u64, "{tag}: zones off");
    }
}

/// The type run by reference kept to graph 1 by its pattern, its object
/// set listed (the listing forced to cost nothing): the listed run checks
/// the graph by row id, at which the quad table's zones class it, so it
/// reads the graph only at the rows in zones 4 and 7, as a keep of it
/// would; with zones off, at every listed row.
#[tokio::test]
async fn a_listed_runs_graph_check_reads_only_its_mixed_zones() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    use crate::store::test_hooks::{ForcedListingTestRows, ForcedZones};

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((0, 0));
    let mixed = (5 * ZONE_ROWS - RUN + ZONE_ROWS) as u64;
    let (_dirs, stores) = long_stores(&[IndexConfig::Reference]).await;
    for (tag, store) in &stores {
        let ty = code_of(store, "<http://example.org/type>").await;
        let taxon = code_of(store, "\"Taxon\"").await;
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let probe = Probe::from(CodePattern::new(None, Some(ty), None, Some(g1)))
            .keep(QuadColumn::O, Keep::set([taxon]));
        let count = || async { store.count_probe(&probe).await.unwrap() };
        let (counted, rec) = zones_agree(tag, count).await;
        assert_eq!(counted, RUN / 2, "{tag}: graph 1's rows");
        let listed = rec.rows(|e| match e {
            Event::LocatedKeepListed(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(listed, RUN as u64, "{tag}: the set's rows listed");
        assert_eq!(
            reference_graph_reads(&rec),
            (0, mixed),
            "{tag}: the mixed zones' graphs, by id"
        );
        drop(rec);
        answers_as_rows_do(tag, store, &probe, RUN / 2).await;
        let _off = ForcedZones::set(false);
        let rec = Recorder::start();
        count().await;
        let taken = reference_graph_reads(&rec).1;
        assert_eq!(taken, RUN as u64, "{tag}: zones off");
    }
}

/// Two keeps on the link run by reference (the quad table's rows
/// 0..40,000, its objects in order, graph 1's then graph 2's), taken in
/// column order (the graph keep is listed first), each read only in the
/// zones that leave it mixed, at the rows the keeps before it left: the
/// object range, from `o20480`, priced out of its listing, reads the run's
/// rows in zone 2, where it starts, and zone 4, which the type run's object
/// leaves mixed, and drops the rows before it; the graph keep, of graph 2,
/// then reads the run's rows in zones 2 and 4, where graphs 1 and 2 meet,
/// but in zone 2 only the half the range left. Listed instead, as its slice
/// of `index:ref-o`, the range reads none of the run's rows, and the graph
/// keep reads the same rows of those it lists. With zones off each reads
/// every row the one before it left.
#[tokio::test]
async fn a_keep_reads_only_the_rows_the_keeps_before_it_left() {
    use crate::store::test_hooks::{ForcedListingTestRows, ForcedZones};

    if !locate_enabled() {
        return;
    }
    let from = 5 * ZONE_ROWS / 2;
    let zone_4 = RUN - 4 * ZONE_ROWS;
    let (_dirs, stores) = long_stores(&[IndexConfig::Reference]).await;
    for (tag, store) in &stores {
        let link = code_of(store, "<http://example.org/link>").await;
        let first = code_of(store, &format!("\"o{from:05}\"")).await;
        let g2 = code_of(store, "<http://example.org/g2>").await;
        let past = store.dict_reader().unwrap().len() as TermCode + 3;
        let probe = Probe::from(CodePattern::new(None, Some(link), None, None))
            .keep(QuadColumn::G, Keep::set([g2]))
            .keep(QuadColumn::O, Keep::range(first..past));
        let count = || async { store.count_probe(&probe).await.unwrap() };
        for listed in [false, true] {
            let what = format!("{tag}, {}", if listed { "listed" } else { "tested" });
            let _costs = ForcedListingTestRows::set(if listed { (0, 0) } else { (1 << 32, 0) });
            let (counted, rec) = zones_agree(&what, count).await;
            assert_eq!(counted, RUN - from, "{what}: the rows from o{from}");
            assert_eq!(
                rec.count(&Event::ProbeLocated),
                1,
                "{what}: the run answers"
            );
            let listings = rec.count_where(|e| matches!(e, Event::LocatedKeepListed(_)));
            assert_eq!(listings, usize::from(listed), "{what}: the range's listing");
            let objects = if listed { 0 } else { ZONE_ROWS + zone_4 };
            let graphs = (3 * ZONE_ROWS - from) + zone_4;
            assert_eq!(
                keep_rows_read(&rec),
                (objects + graphs) as u64,
                "{what}: each keep's mixed zones, at the rows the one before it left"
            );
            drop(rec);
            answers_as_rows_do(&what, store, &probe, RUN - from).await;
            let _off = ForcedZones::set(false);
            let rec = Recorder::start();
            count().await;
            let read = if listed { RUN - from } else { RUN + RUN - from };
            assert_eq!(keep_rows_read(&rec), read as u64, "{what}: zones off");
        }
    }
}

/// A probe with more keeps than a zone class has bits for, 28 past the
/// checks': none is classed by zones, and each is tested at every row the
/// keeps before it left, the last, which alone narrows the run, included.
/// By copy the keeps are on subjects, every subject of the run, whose rows
/// of the quad table are too many to move the run to, so it tests them; by
/// reference on objects, as a reference run over a base sorted by subject
/// cuts a subject range out by search, testing none of its rows.
#[tokio::test]
async fn keeps_past_a_class_bits_are_each_tested() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    if !locate_enabled() {
        return;
    }
    let (_dirs, stores) = long_stores(&[IndexConfig::Copy, IndexConfig::Reference]).await;
    for (tag, store) in &stores {
        let g1 = code_of(store, "<http://example.org/g1>").await;
        // A keep every row of the run passes, which the column's whole
        // bounds leave unsettled.
        let every = match tag.starts_with("copy") {
            true => {
                let first = code_of(store, "<http://example.org/s00000>").await;
                let last = format!("<http://example.org/s{:05}>", RUN - 1);
                let last = code_of(store, &last).await;
                (QuadColumn::S, Keep::range(first..last + 1))
            }
            false => {
                let taxon = code_of(store, "\"Taxon\"").await;
                (QuadColumn::O, Keep::range(taxon..taxon + 1))
            }
        };
        let mut keeps = vec![every; 29];
        keeps.push((QuadColumn::G, Keep::set([g1])));
        let probe = type_probe(store, keeps).await;
        let what = format!("{tag}: 30 keeps");
        let count = || async { store.count_probe(&probe).await.unwrap() };
        let (counted, rec) = zones_agree(&what, count).await;
        assert_eq!(counted, RUN / 2, "{what}");
        assert_eq!(
            rec.count(&Event::ProbeLocated),
            1,
            "{what}: the run answers"
        );
        assert_eq!(
            keep_rows_read(&rec),
            30 * RUN as u64,
            "{what}: every keep at every row"
        );
        drop(rec);
        answers_as_rows_do(&what, store, &probe, RUN / 2).await;
    }
}

/// Keeps past a class's bits beside a graph checked by row id: by
/// reference, a child written without `g` checks `(? type ? g1)`'s graph in
/// the quad table, whose zones class it, so it is read only at the type
/// run's rows in zones 4 and 7; the 29 object keeps, none classed (the last
/// past a class's bits), are each tested at every row the graph check left,
/// graph 1's.
#[tokio::test]
async fn keeps_past_a_class_bits_beside_a_graph_check_by_id() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    if !locate_enabled() {
        return;
    }
    let mixed = (5 * ZONE_ROWS - RUN + ZONE_ROWS) as u64;
    let (_dir, path) =
        zone_file(ZoneFile::new(Graphs::Long, IndexConfig::Reference).reference_graphs(false))
            .await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "in memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    for (tag, store) in &stores {
        let ty = code_of(store, "<http://example.org/type>").await;
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let taxon = code_of(store, "\"Taxon\"").await;
        let mut probe = Probe::from(CodePattern::new(None, Some(ty), None, Some(g1)));
        for _ in 0..29 {
            probe = probe.keep(QuadColumn::O, Keep::range(taxon..taxon + 1));
        }
        let count = || async { store.count_probe(&probe).await.unwrap() };
        let (counted, rec) = zones_agree(tag, count).await;
        assert_eq!(counted, RUN / 2, "{tag}: graph 1's rows");
        assert_eq!(rec.count(&Event::ProbeLocated), 1, "{tag}: the run answers");
        assert_eq!(
            reference_graph_reads(&rec).1,
            mixed,
            "{tag}: the graph's mixed zones"
        );
        assert_eq!(
            keep_rows_read(&rec),
            29 * (RUN / 2) as u64,
            "{tag}: every keep at graph 1's rows"
        );
        drop(rec);
        answers_as_rows_do(tag, store, &probe, RUN / 2).await;
    }
}

/// A subject range kept on `index:posg`'s type run, which sorts its rows by
/// subject within the one object, of 10,000 subjects, too many to check in
/// the quad table for less than the run's test (`RunToBase`): the run's
/// subject zones class it, on file and in memory, so only its rows in the
/// two zones that hold subjects on both sides of the range are read, and
/// the zone of subjects within it is taken.
#[tokio::test]
async fn a_subject_keep_on_a_copy_run_reads_only_its_mixed_zones() {
    if !locate_enabled() {
        return;
    }
    let (_dirs, stores) = long_stores(&[IndexConfig::Copy]).await;
    for (tag, store) in &stores {
        let from = code_of(store, "<http://example.org/s00000>").await;
        let to = code_of(store, "<http://example.org/s10000>").await;
        let probe = type_probe(store, vec![(QuadColumn::S, Keep::range(from..to))]).await;
        let count = || async { store.count_probe(&probe).await.unwrap() };
        let (counted, rec) = zones_agree(tag, count).await;
        assert_eq!(counted, 10_000, "{tag}: the subjects kept");
        let mixed = (5 * ZONE_ROWS - RUN + ZONE_ROWS) as u64;
        assert_eq!(
            keep_rows_tested(&rec),
            mixed,
            "{tag}: the mixed zones' rows"
        );
    }
}

/// `"Taxon"`'s run on `index:ospg`, its first 40,000 rows (`"Taxon"` sorts
/// before every `"o…"` object), kept to predicate `link`, which none of its
/// rows hold, and left to test (its listing from `index:posg`, one search
/// finding no row, forced to cost more): the run's predicate zones class
/// it, on file and in memory, so its zones 0 to 3, which hold `type` alone,
/// are skipped unread, and only its rows in zone 4, which it shares with
/// `link`'s rows, are tested.
#[tokio::test]
async fn a_predicate_keep_on_a_copy_run_reads_only_its_mixed_zones() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    use crate::store::test_hooks::ForcedListingTestRows;

    if !locate_enabled() {
        return;
    }
    let _costs = ForcedListingTestRows::set((u64::MAX, u64::MAX));
    let (_dirs, stores) = long_stores(&[IndexConfig::Copy]).await;
    for (tag, store) in &stores {
        let taxon = code_of(store, "\"Taxon\"").await;
        let first = code_of(store, "\"o00000\"").await;
        assert!(taxon < first, "{tag}: Taxon sorts first");
        let link = code_of(store, "<http://example.org/link>").await;
        let probe = Probe::from(CodePattern::new(None, None, Some(taxon), None))
            .keep(QuadColumn::P, Keep::set([link]));
        let count = || async { store.count_probe(&probe).await.unwrap() };
        let (counted, rec) = zones_agree(tag, count).await;
        assert_eq!(counted, 0, "{tag}: no Taxon row is a link");
        assert_eq!(rec.count(&Event::ProbeLocated), 1, "{tag}: the run answers");
        assert_eq!(
            keep_rows_tested(&rec),
            (RUN - 4 * ZONE_ROWS) as u64,
            "{tag}: the run's rows in zone 4"
        );
        drop(rec);
        answers_as_rows_do(tag, store, &probe, 0).await;
    }
}

/// A first page that the run's first block fills is read from that block,
/// its keep tested row by row, before any statistics are asked, zones on
/// as off.
#[tokio::test]
async fn a_first_page_its_first_block_fills_asks_no_statistics() {
    if !locate_enabled() {
        return;
    }
    let (_dirs, stores) = long_stores(&[IndexConfig::Copy, IndexConfig::Reference]).await;
    for (tag, store) in &stores {
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let probe = type_probe(store, vec![(QuadColumn::G, Keep::set([g1]))])
            .await
            .window(0, Some(10));
        let page = || async { probe_rows(store, &probe).await };
        let (rows, rec) = zones_agree(tag, page).await;
        assert_eq!(rows.len(), 10, "{tag}");
        assert_eq!(statistics_asked(&rec), 0, "{tag}: no statistics asked");
        assert_eq!(keep_rows_read(&rec), 4_096, "{tag}: the first block");
    }
}

/// A first page its first block leaves short goes on zone by zone from
/// where that block ends, once the statistics it then asks class its keep:
/// subjects `s05000` to `s24999` kept on the type run (too many to check in
/// the quad table for less than the run's test), whose first 4,096 rows
/// hold none of them, so the rows tested are that block's and the run's
/// next 5,056 rows, the rest of zone 5, which holds the page, on file and
/// in memory; the block is not tested again.
#[tokio::test]
async fn a_first_page_past_its_first_block_goes_on_zone_by_zone() {
    if !locate_enabled() {
        return;
    }
    let (_dirs, stores) = long_stores(&[IndexConfig::Copy]).await;
    for (tag, store) in &stores {
        let from = code_of(store, "<http://example.org/s05000>").await;
        let to = code_of(store, "<http://example.org/s25000>").await;
        let probe = type_probe(store, vec![(QuadColumn::S, Keep::range(from..to))])
            .await
            .window(0, Some(10));
        let page = || async { probe_rows(store, &probe).await };
        let (rows, rec) = zones_agree(tag, page).await;
        assert_eq!(rows.len(), 10, "{tag}");
        assert_eq!(
            statistics_asked(&rec),
            1,
            "{tag}: asked past the first block"
        );
        let rest_of_zone_5 = (6 * ZONE_ROWS - RUN) as u64 - 4_096;
        assert_eq!(
            keep_rows_tested(&rec),
            4_096 + rest_of_zone_5,
            "{tag}: the first block, then the rest of zone 5"
        );
    }
}

/// A first page going on zone by zone keeps the matches its first block
/// found: subjects `s04090` to `s24999` kept on the type run (too many to
/// check in the quad table for less than the run's test), whose first 4,096
/// rows hold six of them, so the page is `s04090` to `s04099`, those six
/// and the first four of the rest of zone 5, the one part tested after the
/// block, on file and in memory.
#[tokio::test]
async fn a_first_page_going_on_zone_by_zone_keeps_its_first_blocks_matches() {
    if !locate_enabled() {
        return;
    }
    let (_dirs, stores) = long_stores(&[IndexConfig::Copy]).await;
    for (tag, store) in &stores {
        let mut subjects = Vec::new();
        for n in 4_090..4_100 {
            subjects.push(code_of(store, &format!("<http://example.org/s{n:05}>")).await);
        }
        let from = code_of(store, "<http://example.org/s04090>").await;
        let to = code_of(store, "<http://example.org/s25000>").await;
        let probe = type_probe(store, vec![(QuadColumn::S, Keep::range(from..to))])
            .await
            .window(0, Some(10));
        let page = || async { probe_rows(store, &probe).await };
        let (rows, rec) = zones_agree(tag, page).await;
        let page_subjects: Vec<_> = rows.iter().map(|row| row[0]).collect();
        assert_eq!(page_subjects, subjects, "{tag}: the block's six, then four");
        assert_eq!(
            statistics_asked(&rec),
            1,
            "{tag}: asked past the first block"
        );
        let rest_of_zone_5 = (6 * ZONE_ROWS - RUN) as u64 - 4_096;
        assert_eq!(
            keep_rows_tested(&rec),
            4_096 + rest_of_zone_5,
            "{tag}: the first block, then the rest of zone 5"
        );
    }
}

/// A first page of a run checked by row id reads the small first piece it
/// reads with no keep (64 rows for ten), each a read of the quad table at
/// its id, its keep tested there row by row, before any statistics are
/// asked: `? type "Taxon" ?` by reference, one reference run with the other
/// slot checked by id.
#[tokio::test]
async fn a_first_page_of_a_run_checked_by_id_reads_its_first_piece() {
    if !locate_enabled() {
        return;
    }
    let (_dirs, stores) = long_stores(&[IndexConfig::Reference]).await;
    for (tag, store) in &stores {
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let ty = code_of(store, "<http://example.org/type>").await;
        let taxon = code_of(store, "\"Taxon\"").await;
        let probe = Probe::from(CodePattern::new(None, Some(ty), Some(taxon), None))
            .keep(QuadColumn::G, Keep::set([g1]))
            .window(0, Some(10));
        let page = || async { probe_rows(store, &probe).await };
        let (rows, rec) = zones_agree(tag, page).await;
        assert_eq!(rows.len(), 10, "{tag}");
        let blocks = rec.picked(|e| match e {
            Event::LocatedBlock(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(blocks, [64], "{tag}: the first piece");
        assert_eq!(statistics_asked(&rec), 0, "{tag}: no statistics asked");
    }
}

/// The quad table's whole bounds settle a keep before its zones: a graph
/// keep holding no code the graph column holds leaves no row, and one
/// holding every one is dropped, so the run is counted unread.
#[tokio::test]
async fn whole_bounds_settle_a_keep_before_its_zones() {
    if !locate_enabled() {
        return;
    }
    let (_dirs, stores) = long_stores(&[IndexConfig::Copy, IndexConfig::Reference]).await;
    for (tag, store) in &stores {
        let g1 = code_of(store, "<http://example.org/g1>").await;
        let g2 = code_of(store, "<http://example.org/g2>").await;
        let ty = code_of(store, "<http://example.org/type>").await;
        for (keep, want) in [(Keep::set([ty]), 0), (Keep::range(g1..g2 + 1), RUN)] {
            let what = format!("{tag}: keep {keep:?}");
            let probe = type_probe(store, vec![(QuadColumn::G, keep)]).await;
            let count = || async { store.count_probe(&probe).await.unwrap() };
            let (counted, rec) = zones_agree(&what, count).await;
            assert_eq!(counted, want, "{what}");
            assert_eq!(keep_rows_read(&rec), 0, "{what}: no row read");
        }
    }
}

/// What a kept probe answers: its count, a count capped from its middle,
/// its windows from its first, middle and last rows and its every row, and
/// its rows streamed, all in order.
#[derive(Debug, PartialEq, Eq)]
struct KeptAnswers {
    count: usize,
    capped: usize,
    windows: Vec<Vec<[TermCode; 4]>>,
    streamed: Vec<[TermCode; 4]>,
}

async fn kept_answers(store: &VortexRdfStore, probe: &Probe) -> KeptAnswers {
    let count = store.count_probe(probe).await.unwrap();
    let middle = probe.clone().window(count / 2, Some(100));
    let capped = store.count_probe(&middle).await.unwrap();
    let mut windows = Vec::new();
    for (offset, limit) in [
        (0, Some(10)),
        (count / 2, Some(64)),
        (count.saturating_sub(3), Some(10)),
        (0, None),
    ] {
        windows.push(probe_rows(store, &probe.clone().window(offset, limit)).await);
    }
    KeptAnswers {
        count,
        capped,
        windows,
        streamed: chunked_rows(store, probe, 4_096).await,
    }
}

/// Every kept probe of every store answers the same with zones and without,
/// and its rows are those the general match keeps: graph sets, subject
/// ranges and object sets kept on the runs of the sorted tables (by copy
/// and the quad table's) and of the reference indexes, with and without a
/// bound graph, and a set the reference run lists beside a graph keep. One
/// test per layout.
mod kept_runs_answer_as_rows_do {
    use super::*;

    layout_tests!(all: kept_runs_answer_as_rows_do_on);
}

/// [`kept_runs_answer_as_rows_do`] on the stores of `graphs`.
async fn kept_runs_answer_as_rows_do_on(graphs: Graphs) {
    if !locate_enabled() {
        return;
    }
    for index in [
        IndexConfig::NoIndex,
        IndexConfig::Copy,
        IndexConfig::Reference,
    ] {
        let (_dir, path) = zone_file(ZoneFile::new(graphs, index)).await;
        let stores = [
            ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
            (
                "in memory",
                VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
            ),
        ];
        for (residency, store) in &stores {
            let code = |term: String| async move { code_of(store, &term).await };
            let ex = |name: &str| format!("<http://example.org/{name}>");
            let (ty, hub, link) = (
                code(ex("type")).await,
                code(ex("hub")).await,
                code(ex("link")).await,
            );
            let g1 = code(ex("g1")).await;
            let last = code(ex(&format!("g{}", graphs.last()))).await;
            let subjects = Keep::range(code(ex("s00000")).await..code(ex("s10000")).await);
            let objects = Keep::set([
                code("\"o00000\"".to_string()).await,
                code(format!("\"o{:05}\"", RUN / 2)).await,
            ]);
            let taxon = Keep::set([code("\"Taxon\"".to_string()).await]);
            let patterns = [
                CodePattern::new(None, Some(ty), None, None),
                CodePattern::new(None, Some(ty), None, Some(g1)),
                CodePattern::new(Some(hub), Some(link), None, None),
                CodePattern::new(Some(hub), None, None, Some(last)),
            ];
            let keeps: [Vec<(QuadColumn, Keep)>; 5] = [
                vec![(QuadColumn::G, Keep::set([g1]))],
                vec![(QuadColumn::G, Keep::set([g1, last]))],
                vec![(QuadColumn::S, subjects)],
                vec![(QuadColumn::O, objects), (QuadColumn::G, Keep::set([last]))],
                vec![(QuadColumn::O, taxon), (QuadColumn::G, Keep::set([g1]))],
            ];
            for pattern in patterns {
                for keeps in &keeps {
                    let mut probe = Probe::from(pattern);
                    for (column, keep) in keeps {
                        probe = probe.keep(*column, keep.clone());
                    }
                    let what = format!("{graphs:?}/{}/{residency}: {probe:?}", index.name());
                    let (answers, _) = zones_agree(&what, || kept_answers(store, &probe)).await;
                    let mut rows = answers.windows[3].clone();
                    rows.sort_unstable();
                    let general = sorted_rows(&store.run_probe(&probe).await.unwrap()).await;
                    assert_eq!(rows, general, "{what}: the general match's rows");
                    assert_eq!(answers.count, general.len(), "{what}: the count");
                }
            }
        }
    }
}
