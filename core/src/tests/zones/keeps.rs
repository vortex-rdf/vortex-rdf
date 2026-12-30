//! A keep's pass by its column's zones: a zone whose bounds (or recorded
//! values) hold none of the kept codes is skipped, a zone holding only kept
//! codes is taken whole untested, and only the zones left are tested row by
//! row. The rows are those every row's test admits, in base order, zones on
//! or off, whatever the residency, the keeps before it and the window.

use super::*;
use crate::store::test_hooks::ForcedKeepsBound;
use crate::store::test_hooks::ForcedZones;
use crate::{CodePattern, Keep, Probe, QuadColumn};

/// The rows of [`zoned_quads`]: six zones and a thousand rows more.
const ROWS: usize = 6 * ZONE_ROWS + 1_000;

/// Rows each object of [`zoned_quads`] holds in a row: half a zone.
const OBJECT_ROWS: usize = ZONE_ROWS / 2;

/// [`ROWS`] quads, one per subject `s{i:06}`, so in row order, with the
/// predicate `p{i % 2}` and the object `"o{i / 4096:02}"`, in the default
/// graph: each object holds [`OBJECT_ROWS`] rows in a row, so zone `z`
/// holds objects `2z` and `2z + 1`, and the last zone object 12 alone.
fn zoned_quads() -> Vec<Quad> {
    (0..ROWS)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:06}"),
                &format!("http://example.org/p{}", i % 2),
                &format!("o{:02}", i / OBJECT_ROWS),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// [`zoned_quads`]' Dictionary store file without an index, whose code
/// columns the store's writer zones, at a fresh path. The file is written
/// once per process (see [`cached_store_bytes`]). Keep the `TempDir` alive
/// while the path is read.
async fn zoned_file() -> (tempfile::TempDir, std::path::PathBuf) {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    let bytes = cached_store_bytes(&BYTES, || async {
        let (_dir, path) =
            write_store_file(zoned_quads(), LayoutStrategy::Dictionary, vec![]).await;
        std::fs::read(&path).unwrap()
    })
    .await;
    temp_store_file(bytes)
}

/// [`zoned_quads`]' Dictionary stores without an index, beside their names:
/// built in memory, and its file ([`zoned_file`]) read into memory and read
/// off the file. Keep the `TempDir` alive for the stores' lifetime.
async fn zoned_stores() -> (tempfile::TempDir, Vec<(&'static str, VortexRdfStore)>) {
    let (dir, path) = zoned_file().await;
    let stores = vec![
        (
            "built in memory",
            built_store(zoned_quads(), LayoutStrategy::Dictionary, vec![]).await,
        ),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
    ];
    (dir, stores)
}

/// The code of object `"o{k:02}"` in `store`.
async fn object(store: &VortexRdfStore, k: usize) -> TermCode {
    code_of(store, &format!("\"o{k:02}\"")).await
}

/// The keep of objects `ks`.
async fn objects(store: &VortexRdfStore, ks: &[usize]) -> Keep {
    let mut codes = Vec::new();
    for &k in ks {
        codes.push(object(store, k).await);
    }
    Keep::set(codes)
}

/// The keep of objects 1 to 3 and 7 to 9, as two ranges of codes: over
/// [`zoned_quads`] it holds half of zones 0 and 3, all of zones 1 and 4, and
/// no row of zones 2, 5 and 6.
async fn object_ranges(store: &VortexRdfStore) -> Keep {
    let (first, second) = (object(store, 1).await, object(store, 7).await);
    assert_eq!(object(store, 9).await, first + 8, "the objects' codes");
    let keep = Keep::ranges([first..first + 3, second..second + 3]);
    assert!(matches!(keep, Keep::Ranges(_)), "{keep:?}");
    keep
}

/// The rows of `store` kept by `keeps` in order, in base order.
async fn kept_rows(store: &VortexRdfStore, keeps: &[(QuadColumn, Keep)]) -> Vec<[TermCode; 4]> {
    let mut view = store.clone();
    for (column, keep) in keeps {
        view = view.keep(*column, keep).await.unwrap();
    }
    row_list(&view).await
}

/// The rows [`keep_zones`] saw, summed over its passes.
fn keep_zone_rows(rec: &Recorder) -> (u64, u64, u64) {
    keep_zones(rec).into_iter().fold((0, 0, 0), |sum, pass| {
        (sum.0 + pass.0, sum.1 + pass.1, sum.2 + pass.2)
    })
}

/// Each in-memory keep pass `rec` saw: the rows it was handed, and whether
/// as an id list, in order.
fn keep_passes(rec: &Recorder) -> Vec<(usize, bool)> {
    rec.picked(|e| match e {
        Event::KeepPassed { rows, listed } => Some((*rows, *listed)),
        _ => None,
    })
}

/// Whether each keep `rec` saw settled by its column's whole bounds held
/// none of the column's codes, in order.
fn keeps_settled(rec: &Recorder) -> Vec<bool> {
    rec.picked(|e| match e {
        Event::KeepSettled { none } => Some(*none),
        _ => None,
    })
}

/// A keep over every row answers as its rows do, zones on and off, in
/// every residency: sets whose codes fill a zone, cross two zones or fill
/// one and part of another, a range filling a zone and part of the next, a
/// set of the first and the last zone's codes (the last zone short),
/// several ranges that each fill a zone and half of another, and a keep on
/// a column every zone holds both codes of.
#[tokio::test]
async fn zoned_keeps_answer_as_rows_do() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        assert_eq!(all.len(), ROWS, "{residency}: the rows");
        let range = Keep::range(object(store, 2).await..object(store, 6).await);
        let keeps = [
            (QuadColumn::O, objects(store, &[2, 3]).await),
            (QuadColumn::O, objects(store, &[3, 4]).await),
            (QuadColumn::O, objects(store, &[2, 3, 5]).await),
            (QuadColumn::O, range),
            (QuadColumn::O, objects(store, &[1, 12]).await),
            (QuadColumn::O, object_ranges(store).await),
            (QuadColumn::P, Keep::set([all[0][1]])),
        ];
        for keep in keeps {
            let what = format!("{residency}: {keep:?}");
            let keeps = [keep];
            let (rows, _) = zones_agree(&what, || kept_rows(store, &keeps)).await;
            assert_eq!(rows, admitted(&all, &keeps), "{what}");
        }
    }
}

/// A set keep naming a code twice, as a [`Keep::Set`] built by hand may,
/// keeps that code's rows once, zones on and off, in every residency: on
/// the object column, whose zone 1 holds objects 2 and 3, codes next to
/// each other, and on the predicate column, whose two codes are next to
/// each other over the whole base.
#[tokio::test]
async fn a_set_keep_naming_a_code_twice_keeps_its_rows_once() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let (o2, p0) = (object(store, 2).await, all[0][1]);
        assert_eq!(object(store, 3).await, o2 + 1, "{residency}: o02, o03");
        assert_eq!(all[1][1], p0 + 1, "{residency}: p0, p1");
        for (column, code) in [(QuadColumn::O, o2), (QuadColumn::P, p0)] {
            let twice = Keep::Set(vortex_buffer::Buffer::from(vec![code, code]));
            let what = format!("{residency}: {column:?} {twice:?}");
            let keeps = [(column, twice)];
            let (rows, _) = zones_agree(&what, || kept_rows(store, &keeps)).await;
            let once = [(column, Keep::set([code]))];
            assert_eq!(rows, admitted(&all, &once), "{what}");
        }
    }
}

/// A keep over every row skips the zones whose bounds hold none of its
/// codes, takes the zone holding only its codes whole, and tests the zone
/// holding some, in memory and on file, where it reads no row of a zone it
/// skips or takes: with zones off, it tests that zone too, as bounds prove
/// no zone whole.
#[tokio::test]
async fn a_keep_skips_zones_it_rules_out_and_takes_zones_it_holds() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keeps = [(QuadColumn::O, objects(store, &[2, 3, 5]).await)];
        let off = {
            let _zones = ForcedZones::set(false);
            let rec = Recorder::start();
            assert_eq!(kept_rows(store, &keeps).await, admitted(&all, &keeps));
            keep_zone_rows(&rec)
        };
        let skipped = (ROWS - 2 * ZONE_ROWS) as u64;
        let zone = ZONE_ROWS as u64;
        assert_eq!(off, (skipped, 0, 2 * zone), "{residency}: zones off");
        let (_, rec) = zones_agree(residency, || kept_rows(store, &keeps)).await;
        assert_eq!(
            keep_zone_rows(&rec),
            (skipped, zone, zone),
            "{residency}: zones on"
        );
    }
}

/// A keep of several ranges is classed zone by zone as a set of its codes
/// is: objects 1 to 3 and 7 to 9 skip the zones between and past the ranges
/// (2, 5 and the short 6), take zones 1 and 4, which a range spans, whole,
/// and test zones 0 and 3, which a range starts in; with zones off the
/// bounds skip the same zones and every other is tested.
#[tokio::test]
async fn a_keep_of_several_ranges_skips_and_takes_zones() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keeps = [(QuadColumn::O, object_ranges(store).await)];
        let off = {
            let _zones = ForcedZones::set(false);
            let rec = Recorder::start();
            assert_eq!(kept_rows(store, &keeps).await, admitted(&all, &keeps));
            keep_zone_rows(&rec)
        };
        let skipped = (ROWS - 4 * ZONE_ROWS) as u64;
        let zone = ZONE_ROWS as u64;
        assert_eq!(off, (skipped, 0, 4 * zone), "{residency}: zones off");
        let (_, rec) = zones_agree(residency, || kept_rows(store, &keeps)).await;
        assert_eq!(
            keep_zone_rows(&rec),
            (skipped, 2 * zone, 2 * zone),
            "{residency}: zones on"
        );
    }
}

/// An in-memory keep passes the runs of zones its codes leave mixed apart,
/// each as a run of rows where it keeps a run, so it lists no row it tests;
/// and at once, as one list, where it keeps a list. Objects 0 and 4 leave
/// zones 0 and 2 mixed, zone 1 between them skipped: over every row two
/// passes of a zone each; after the predicate's keep, one pass of the half
/// of the two zones that keep left.
#[tokio::test]
async fn an_in_memory_keep_passes_its_mixed_runs_without_listing_a_run() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in stores
        .iter()
        .filter(|(residency, _)| *residency != "on file")
    {
        let all = row_list(store).await;
        let objects = (QuadColumn::O, objects(store, &[0, 4]).await);
        let zone = ZONE_ROWS as u64;
        let skipped = (ROWS - 2 * ZONE_ROWS) as u64;
        let keeps = [objects.clone()];
        let (rows, rec) = zones_agree(residency, || kept_rows(store, &keeps)).await;
        assert_eq!(rows, admitted(&all, &keeps), "{residency}: rows");
        assert_eq!(keep_zones(&rec), [(skipped, 0, 2 * zone)], "{residency}");
        assert_eq!(
            keep_passes(&rec),
            [(ZONE_ROWS, false), (ZONE_ROWS, false)],
            "{residency}: a zone a pass, as runs"
        );
        let keeps = [(QuadColumn::P, Keep::set([all[0][1]])), objects];
        let (rows, rec) = zones_agree(residency, || kept_rows(store, &keeps)).await;
        assert_eq!(rows, admitted(&all, &keeps), "{residency}: rows after p");
        assert_eq!(
            keep_passes(&rec).last(),
            Some(&(ZONE_ROWS, true)),
            "{residency}: one pass of a list after p"
        );
    }
}

/// A keep over a file whose columns have no zone maps (flat leaves of a
/// thousand rows), on file and read into memory, classes no zone and tests
/// every row: the keep that skips and takes zones of the zoned file.
#[tokio::test]
async fn a_file_without_zone_maps_tests_every_row() {
    let (_dir, path) = write_chunked_store_file(&zoned_quads(), 1_000).await;
    let stores = [
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ];
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keeps = [(QuadColumn::O, objects(store, &[2, 3, 5]).await)];
        let (rows, rec) = zones_agree(residency, || kept_rows(store, &keeps)).await;
        assert_eq!(rows, admitted(&all, &keeps), "{residency}: rows");
        assert!(keep_zones(&rec).is_empty(), "{residency}: no zone classed");
    }
}

/// The rows a view's pending condition was read over, as `rec` saw them:
/// those an in-memory compare compared, and those a file filter evaluated
/// in each split, after pruning.
fn condition_rows(rec: &Recorder) -> u64 {
    rec.rows(|e| match e {
        Event::ResidualCompared(rows) | Event::SplitFilterRows(rows) => Some(*rows),
        _ => None,
    })
}

/// A keep on a view whose condition is left pending drops the zones its
/// codes rule out from the rows the condition still has to read, before it
/// runs, in every residency: objects 2 and 3 fill zone 1, so the
/// predicate's compare in memory, and its filter on file, read that zone
/// alone, zones on and off (the bounds alone rule the other zones out), and
/// the rows are those both admit.
#[tokio::test]
async fn a_keep_rules_out_zones_before_a_pending_condition() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keep = objects(store, &[2, 3]).await;
        let both = [
            (QuadColumn::P, Keep::set([all[0][1]])),
            (QuadColumn::O, keep.clone()),
        ];
        for zones in [false, true] {
            let what = format!("{residency}: zones {zones}");
            let _zones = ForcedZones::set(zones);
            let view = matched_view(store, None, Some(&iri("p0")), None, None).await;
            let rec = Recorder::start();
            let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
            assert_eq!(row_list(&kept).await, admitted(&all, &both), "{what}: rows");
            let read = condition_rows(&rec);
            assert_eq!(read, ZONE_ROWS as u64, "{what}: zone 1 alone read");
        }
    }
}

/// A keep that rules out only the base's last zone leaves a pending
/// condition over every row to compare the whole base once in memory, as
/// Vortex compares the whole base on its encodings but decodes the
/// bit-packed chunks of a run, a slice of it, before comparing them; on
/// file the condition's filter reads the zones the keep leaves: objects 0
/// to 11 fill zones 0 to 5, and object 12 alone the last, zones on and off.
#[tokio::test]
async fn a_keep_ruling_out_the_last_zone_compares_the_whole_base() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keep = objects(store, &(0..12).collect::<Vec<_>>()).await;
        let both = [
            (QuadColumn::P, Keep::set([all[0][1]])),
            (QuadColumn::O, keep.clone()),
        ];
        let read_rows = match *residency {
            "on file" => 6 * ZONE_ROWS,
            _ => ROWS,
        };
        for zones in [false, true] {
            let what = format!("{residency}: zones {zones}");
            let _zones = ForcedZones::set(zones);
            let view = matched_view(store, None, Some(&iri("p0")), None, None).await;
            let rec = Recorder::start();
            let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
            assert_eq!(row_list(&kept).await, admitted(&all, &both), "{what}: rows");
            assert_eq!(condition_rows(&rec), read_rows as u64, "{what}: rows read");
        }
    }
}

/// A keep whose codes fill the base's first and last zones leaves a pending
/// condition the zones between to skip, in every residency: objects 1 and
/// 12 lie in zones 0 and 6, so the condition reads those two zones alone,
/// zones on and off, and the rows are those both admit.
#[tokio::test]
async fn a_keep_rules_out_the_zones_between_those_it_leaves() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keep = objects(store, &[1, 12]).await;
        let both = [
            (QuadColumn::P, Keep::set([all[0][1]])),
            (QuadColumn::O, keep.clone()),
        ];
        for zones in [false, true] {
            let what = format!("{residency}: zones {zones}");
            let _zones = ForcedZones::set(zones);
            let view = matched_view(store, None, Some(&iri("p0")), None, None).await;
            let rec = Recorder::start();
            let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
            assert_eq!(row_list(&kept).await, admitted(&all, &both), "{what}: rows");
            let read = condition_rows(&rec);
            assert_eq!(
                read,
                (ZONE_ROWS + 1_000) as u64,
                "{what}: zones 0 and 6 read"
            );
        }
    }
}

/// A window over a probe whose keep is passed over a condition left
/// pending, and a capped count of it, read the condition only over the rows
/// the keep's zones leave, in every residency: objects 2 and 3 fill zone 1,
/// so ten rows read that zone alone, zones on and off, and are the whole
/// kept match's first ten.
#[tokio::test]
async fn a_kept_window_reads_only_the_zones_its_keeps_leave() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keep = objects(store, &[2, 3]).await;
        let whole = admitted(
            &all,
            &[
                (QuadColumn::P, Keep::set([all[0][1]])),
                (QuadColumn::O, keep.clone()),
            ],
        );
        let ten = Probe::from(CodePattern::new(None, Some(all[0][1]), None, None))
            .keep(QuadColumn::O, keep)
            .window(0, Some(10));
        for zones in [false, true] {
            let what = format!("{residency}: zones {zones}");
            let _zones = ForcedZones::set(zones);
            let rec = Recorder::start();
            assert_eq!(probe_rows(store, &ten).await, whole[..10], "{what}: rows");
            let read = condition_rows(&rec);
            assert_eq!(read, ZONE_ROWS as u64, "{what}: zone 1 alone read");
            let rec = Recorder::start();
            assert_eq!(store.count_probe(&ten).await.unwrap(), 10, "{what}: count");
            let read = condition_rows(&rec);
            assert_eq!(read, ZONE_ROWS as u64, "{what}: count read");
        }
    }
}

/// A keep after a keep classes the zones its id list reaches: the
/// predicate's keep leaves every other row, in no zone settled; the object
/// range then skips the zones its codes miss, between the ids, and takes
/// the zone it fills, testing no row.
#[tokio::test]
async fn a_keep_after_a_keep_skips_and_takes_zones() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keeps = [
            (QuadColumn::P, Keep::set([all[0][1]])),
            (
                QuadColumn::O,
                Keep::range(object(store, 2).await..object(store, 4).await),
            ),
        ];
        let (rows, rec) = zones_agree(residency, || kept_rows(store, &keeps)).await;
        assert_eq!(rows, admitted(&all, &keeps), "{residency}: rows");
        let half = (ZONE_ROWS / 2) as u64;
        assert_eq!(
            keep_zones(&rec),
            [((ROWS / 2) as u64 - half, half, 0)],
            "{residency}: the passes"
        );
    }
}

/// A keep over no more than a zone's rows classes no zone, and reads no
/// zone map: the subject range kept to rows `100..5_100`, then an object
/// kept by a plain pass.
#[tokio::test]
async fn a_keep_over_a_zone_or_less_classes_no_zone() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let subjects = Keep::range(all[100][0]..all[5_100][0]);
        let subjects = store.keep(QuadColumn::S, &subjects).await.unwrap();
        let object = objects(store, &[0]).await;
        let kept =
            || async { row_list(&subjects.keep(QuadColumn::O, &object).await.unwrap()).await };
        // The first keep on the object column: a zone map read once is kept.
        let rec = Recorder::start();
        let rows = kept().await;
        let reads = rec.count(&Event::ZoneMapRead);
        assert_eq!(reads, 0, "{residency}: no zone map read");
        assert!(keep_zones(&rec).is_empty(), "{residency}: no zone classed");
        assert_eq!(rows, all[100..OBJECT_ROWS], "{residency}: rows");
        zones_agree(residency, kept).await;
    }
}

/// A window over a probe whose keep its zones settle holds the rows of the
/// whole kept match from its offset, and a capped count counts them, in
/// every residency.
#[tokio::test]
async fn windows_over_zoned_keeps_are_slices_of_the_whole_match() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let pattern = Probe::from(CodePattern::new(None, Some(all[0][1]), None, None));
        let keep = (QuadColumn::O, objects(store, &[2, 3, 5]).await);
        let probe = pattern.clone().keep(keep.0, keep.1.clone());
        let (whole, _) = zones_agree(residency, || probe_rows(store, &probe)).await;
        assert_eq!(
            whole,
            admitted(&all, &[(QuadColumn::P, Keep::set([all[0][1]])), keep])
        );
        let n = whole.len();
        assert_eq!(n, (ZONE_ROWS + OBJECT_ROWS) / 2, "{residency}: kept rows");
        for (offset, limit) in [(0, 1), (5, 100), (n - 3, 10), (0, n)] {
            let what = format!("{residency}: offset {offset}, limit {limit}");
            let windowed = probe.clone().window(offset, Some(limit));
            let slice = &whole[offset..(offset + limit).min(n)];
            let (rows, _) = zones_agree(&what, || probe_rows(store, &windowed)).await;
            assert_eq!(rows, slice, "{what}: rows");
            let (count, _) = zones_agree(&what, || async {
                store.count_probe(&windowed).await.unwrap()
            })
            .await;
            assert_eq!(count, slice.len(), "{what}: count");
        }
    }
}

/// A keep of every code its column holds keeps the view as it is, no row
/// read, with zones on, in every residency: a set of every object and a
/// range from the first object past the last, alone and as a probe's keep,
/// read whole and under a window. With zones off no bounds settle a keep
/// whole, and the pass keeps every row.
#[tokio::test]
async fn a_keep_of_every_code_in_its_column_keeps_the_view() {
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let mut codes = Vec::new();
        for k in 0..=ROWS / OBJECT_ROWS {
            codes.push(object(store, k).await);
        }
        let p0 = Keep::set([all[0][1]]);
        let p0_rows = admitted(&all, &[(QuadColumn::P, p0.clone())]);
        let pattern = Probe::from(CodePattern::new(None, Some(all[0][1]), None, None));
        for keep in [
            Keep::set(codes.clone()),
            Keep::range(codes[0]..codes[codes.len() - 1] + 1),
        ] {
            let what = format!("{residency}: {keep:?}");
            let keeps = [(QuadColumn::O, keep.clone())];
            {
                let _zones = ForcedZones::set(false);
                let rec = Recorder::start();
                assert_eq!(kept_rows(store, &keeps).await, all, "{what}: zones off");
                assert!(keeps_settled(&rec).is_empty(), "{what}: zones off");
            }
            let _zones = ForcedZones::set(true);
            let rec = Recorder::start();
            assert_eq!(kept_rows(store, &keeps).await, all, "{what}: rows");
            assert_eq!(keeps_settled(&rec), [false], "{what}: settled");
            assert!(keep_zones(&rec).is_empty(), "{what}: no pass");
            let whole = pattern.clone().keep(QuadColumn::O, keep);
            let rec = Recorder::start();
            assert_eq!(probe_rows(store, &whole).await, p0_rows, "{what}: whole");
            assert_eq!(keeps_settled(&rec), [false], "{what}: whole settled");
            let ten = whole.window(0, Some(10));
            let rec = Recorder::start();
            assert_eq!(probe_rows(store, &ten).await, p0_rows[..10], "{what}: ten");
            assert_eq!(keeps_settled(&rec), [false], "{what}: ten settled");
        }
    }
}

/// A keep of no code its column holds empties the view, no row read, zones
/// on and off, in every residency: a set of a subject's code, which sorts
/// past every object, and a range below the first object, alone and as a
/// probe's keep, read whole and under a window.
#[tokio::test]
async fn a_keep_of_no_code_in_its_column_empties_the_view() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    let (_dir, stores) = zoned_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let first = object(store, 0).await;
        assert!(first > 0, "{residency}: a code below the objects");
        let pattern = Probe::from(CodePattern::new(None, Some(all[0][1]), None, None));
        for keep in [Keep::set([all[0][0]]), Keep::range(0..first)] {
            let keeps = [(QuadColumn::O, keep.clone())];
            let whole = pattern.clone().keep(QuadColumn::O, keep.clone());
            for zones in [false, true] {
                let what = format!("{residency}: {keep:?}, zones {zones}");
                let _zones = ForcedZones::set(zones);
                let rec = Recorder::start();
                assert!(kept_rows(store, &keeps).await.is_empty(), "{what}: rows");
                assert_eq!(keeps_settled(&rec), [true], "{what}: settled");
                assert!(keep_zones(&rec).is_empty(), "{what}: no pass");
                for probe in [whole.clone(), whole.clone().window(0, Some(10))] {
                    let rec = Recorder::start();
                    assert!(
                        probe_rows(store, &probe).await.is_empty(),
                        "{what}: {probe:?}"
                    );
                    assert_eq!(keeps_settled(&rec), [true], "{what}: {probe:?} settled");
                    assert!(keep_zones(&rec).is_empty(), "{what}: {probe:?} no pass");
                }
            }
        }
    }
}

/// An opened file converts its footer's statistics to a code column's
/// bounds once, however many keeps ask them: keeps on `o` one over another
/// and as a probe's keep, zones on and off, convert `o`'s once, and keeps on
/// `p` convert `p`'s once.
#[tokio::test]
async fn a_file_converts_a_columns_footer_bounds_once() {
    let (_dir, path) = zoned_file().await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let all = row_list(&store).await;
    let p0 = Keep::set([all[0][1]]);
    let pattern = Probe::from(CodePattern::new(None, Some(all[0][1]), None, None));
    let rec = Recorder::start();
    for zones in [true, false] {
        let _zones = ForcedZones::set(zones);
        for ks in [&[0][..], &[1, 2], &[3, 12]] {
            let keep = objects(&store, ks).await;
            let keeps = [(QuadColumn::O, keep.clone()), (QuadColumn::O, keep.clone())];
            let what = format!("zones {zones}: objects {ks:?}");
            assert_eq!(
                kept_rows(&store, &keeps).await,
                admitted(&all, &keeps),
                "{what}"
            );
            let ten = pattern
                .clone()
                .keep(QuadColumn::O, keep)
                .window(0, Some(10));
            assert_eq!(probe_rows(&store, &ten).await.len(), 10, "{what}: ten");
        }
        let keeps = [(QuadColumn::P, p0.clone()), (QuadColumn::P, p0.clone())];
        assert_eq!(
            kept_rows(&store, &keeps).await,
            admitted(&all, &keeps),
            "zones {zones}: p"
        );
    }
    let converted = |column: &str| rec.count(&Event::FooterBounds(column.to_string()));
    assert_eq!(converted("o"), 1, "o converted");
    assert_eq!(converted("p"), 1, "p converted");
}
