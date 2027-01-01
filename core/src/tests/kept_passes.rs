//! A probe's keeps answered by a pass over the rows its pattern selects: on
//! an unindexed store, a keep on any slot but a run's sorted one. A window
//! or a capped count over such a probe takes the first rows of the whole
//! kept match, in base order: its rows are the slice of the unwindowed
//! probe's, whatever the keeps, their order, the window and the residency.

use super::*;
use crate::store::test_hooks::ForcedKeepsBound;
use crate::zone_stats::zone_map::ZONE_ROWS;
use crate::{CodePattern, Keep, Probe, QuadColumn};

/// The rows of [`kept_quads`]: five zones and a thousand rows more.
pub(super) const ROWS: usize = 5 * ZONE_ROWS + 1_000;

/// The rows of each leaf, and so of each split, of [`kept_stores`]' file:
/// two zones.
pub(super) const SPLIT_ROWS: usize = 2 * ZONE_ROWS;

/// [`ROWS`] quads, one per subject `s{i:06}`, so in row order, with the
/// predicate `p{i % 3}`, the object `"o{i % 50}"` and the default graph:
/// `p0` holds every third row, `"o7"` every fiftieth, both every 150th from
/// row 57.
pub(super) fn kept_quads() -> Vec<Quad> {
    graph_modular_quads(ROWS, 6, 3, 50, &[GraphName::DefaultGraph])
}

/// [`kept_quads`]' Dictionary stores without an index: built in memory, and
/// its file of [`SPLIT_ROWS`]-row leaves read into memory and read off the
/// file, beside their names. The file is written once per process (see
/// [`cached_store_bytes`]). Keep the `TempDir` alive for the stores'
/// lifetime.
pub(super) async fn kept_stores() -> (tempfile::TempDir, Vec<(&'static str, VortexRdfStore)>) {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    let bytes = cached_store_bytes(&BYTES, || async {
        let (_dir, path) = write_chunked_store_file(&kept_quads(), SPLIT_ROWS).await;
        std::fs::read(&path).unwrap()
    })
    .await;
    let (dir, path) = temp_store_file(bytes);
    assert_eq!(
        open_mapped(&path).await.splits().unwrap().len(),
        ROWS.div_ceil(SPLIT_ROWS),
        "the file's splits"
    );
    let stores = vec![
        (
            "built in memory",
            built_store(kept_quads(), LayoutStrategy::Dictionary, vec![]).await,
        ),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
    ];
    (dir, stores)
}

/// `probe` with `keeps` added, in order.
fn kept(probe: &Probe, keeps: Vec<(QuadColumn, Keep)>) -> Probe {
    keeps
        .into_iter()
        .fold(probe.clone(), |probe, (column, keep)| {
            probe.keep(column, keep)
        })
}

/// A probe case: its name, its pattern's probe, and its keeps.
type KeptCase = (&'static str, Probe, Vec<(QuadColumn, Keep)>);

/// The probe cases of a store whose rows, in base order, are `all`, each
/// beside its name: `p0`'s rows kept to a sparse object, two dense ones, a
/// range of objects, the two dense objects and then a range of objects
/// holding one of them (two passes), a subject range beside the dense
/// objects in either order (a keep searched or located beside a pass), and
/// every object (a keep admitting every row, which the column's bounds
/// settle with zones on); every row kept to the dense objects (an exact
/// selection); and `p0`'s rows kept to several ranges of objects, and to
/// several ranges of subjects beside the dense objects.
fn kept_cases(all: &[[TermCode; 4]]) -> Vec<KeptCase> {
    let p0 = Probe::from(CodePattern::new(None, Some(all[0][1]), None, None));
    let every = Probe::from(CodePattern::new(None, None, None, None));
    let sparse = (QuadColumn::O, Keep::set([all[7][2]]));
    let dense = (QuadColumn::O, Keep::set([all[1][2], all[2][2]]));
    let objects = (QuadColumn::O, Keep::range(all[10][2]..all[19][2] + 1));
    // `"o2"` to `"o3"`: `"o2"`, `"o20"` to `"o29"` and `"o3"`. A keep of
    // the graph would not pass: every row is in the default graph, so the
    // column's bounds settle any.
    let from_o2 = (QuadColumn::O, Keep::range(all[2][2]..all[3][2] + 1));
    let subjects = (QuadColumn::S, Keep::range(all[100][0]..all[20_000][0]));
    let admits_all = (QuadColumn::O, Keep::set(all[..50].iter().map(|row| row[2])));
    // `"o10"` to `"o13"`, and `"o2"` to `"o3"`.
    let object_ranges = Keep::ranges([all[10][2]..all[13][2] + 1, all[2][2]..all[3][2] + 1]);
    let subject_ranges = Keep::ranges([all[100][0]..all[200][0], all[10_000][0]..all[20_000][0]]);
    for keep in [&object_ranges, &subject_ranges] {
        assert!(matches!(keep, Keep::Ranges(_)), "{keep:?}");
    }
    vec![
        ("a: a sparse object", p0.clone(), vec![sparse]),
        ("b: dense objects", p0.clone(), vec![dense.clone()]),
        ("c: a range of objects", p0.clone(), vec![objects]),
        ("d: two passes", p0.clone(), vec![dense.clone(), from_o2]),
        (
            "e: subjects, then objects",
            p0.clone(),
            vec![subjects.clone(), dense.clone()],
        ),
        (
            "e: objects, then subjects",
            p0.clone(),
            vec![dense.clone(), subjects],
        ),
        ("f: every object", p0.clone(), vec![admits_all]),
        ("g: every row", every, vec![dense.clone()]),
        (
            "h: several ranges of objects",
            p0.clone(),
            vec![(QuadColumn::O, object_ranges)],
        ),
        (
            "i: several ranges of subjects, then objects",
            p0,
            vec![(QuadColumn::S, subject_ranges), dense],
        ),
    ]
}

/// A window of a probe kept by a pass holds the rows of the whole kept
/// match from its offset, as many as its limit reaches, in their order, and
/// a capped count counts them: in every residency, for keeps searched,
/// located or passed, alone, two at once in either order, admitting a few
/// rows, many or every one, and for windows of no row, within the kept
/// rows, reaching their last row or past it, from past their last row, and
/// one whose reach overflows.
#[tokio::test]
async fn windows_and_capped_counts_of_kept_passes_are_slices_of_the_whole_match() {
    let (_dir, stores) = kept_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        assert_eq!(all.len(), ROWS, "{residency}: the rows");
        for (case, pattern, keeps) in kept_cases(&all) {
            let what = format!("{residency}, {case}");
            let probe = kept(&pattern, keeps.clone());
            let whole = probe_rows(store, &probe).await;
            let matched = row_list(&store.run_probe(&pattern).await.unwrap()).await;
            assert_eq!(whole, admitted(&matched, &keeps), "{what}: the whole match");
            let n = whole.len();
            assert!(n > 10, "{what}: {n} kept rows");
            assert_eq!(
                store
                    .count_probe(&probe.clone().window(0, None))
                    .await
                    .unwrap(),
                n,
                "{what}: the count"
            );
            for (offset, limit) in [
                (0, 0),
                (0, 1),
                (0, 10),
                (7, 10),
                (0, n),
                (0, n + 1),
                (n.saturating_sub(3), 10),
                (n + 5, 10),
                (1, usize::MAX),
            ] {
                let what = format!("{what}: offset {offset}, limit {limit}");
                let windowed = probe.clone().window(offset, Some(limit));
                let slice = &whole[offset.min(n)..offset.saturating_add(limit).min(n)];
                assert_eq!(probe_rows(store, &windowed).await, slice, "{what}: rows");
                assert_eq!(
                    store.count_probe(&windowed).await.unwrap(),
                    slice.len(),
                    "{what}: count"
                );
            }
        }
    }
}

/// The ranges of the split masks the in-order folds handed on that `rec`
/// saw since its last take, in order.
pub(super) fn consumed_ranges(rec: &mut Recorder) -> Vec<std::ops::Range<u64>> {
    rec.take_picked(|e| match e {
        Event::SplitConsumed(range) => Some(range.clone()),
        _ => None,
    })
}

/// [`kept_stores`]' store named `residency`, beside the probe of case `case`
/// of [`kept_cases`] (named by its letter) with its keeps, and the rows of
/// the whole kept match.
async fn kept_case<'s>(
    stores: &'s [(&'static str, VortexRdfStore)],
    residency: &str,
    case: &str,
) -> (&'s VortexRdfStore, Probe, Vec<[TermCode; 4]>) {
    let (_, store) = stores.iter().find(|(name, _)| *name == residency).unwrap();
    let all = row_list(store).await;
    let (_, pattern, keeps) = kept_cases(&all)
        .into_iter()
        .find(|(name, ..)| name.starts_with(case))
        .unwrap();
    let probe = kept(&pattern, keeps);
    let whole = probe_rows(store, &probe).await;
    (store, probe, whole)
}

/// On file a window or a capped count over a kept pass reads the splits in
/// file order, only up to its last kept row, in pieces where it reaches
/// fewer rows than a zone holds: of `p0`'s rows kept to `"o7"`, whose tenth
/// is row 1,407, ten rows or a count of ten read the first zone, a window
/// of one row more than they hold reads every piece, and one of no row
/// reads none, whatever its offset. Each answer is the whole kept match's
/// slice.
#[tokio::test]
#[allow(
    clippy::single_range_in_vec_init,
    reason = "the consumed pieces are a list of ranges, and some cases hold just one"
)]
async fn a_kept_window_on_file_reads_only_the_splits_up_to_its_last_row() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    let (_dir, stores) = kept_stores().await;
    let (store, probe, whole) = kept_case(&stores, "on file", "a:").await;
    let n = whole.len();
    let (zone, split, rows) = (ZONE_ROWS as u64, SPLIT_ROWS as u64, ROWS as u64);
    let mut rec = Recorder::start();
    let ten = probe.clone().window(0, Some(10));
    assert_eq!(probe_rows(store, &ten).await, &whole[..10], "ten rows");
    assert_eq!(consumed_ranges(&mut rec), [0..zone], "ten rows");
    assert_eq!(store.count_probe(&ten).await.unwrap(), 10, "a count of ten");
    assert_eq!(consumed_ranges(&mut rec), [0..zone], "a count of ten");
    let past = probe.clone().window(0, Some(n + 1));
    assert_eq!(probe_rows(store, &past).await, whole, "past the last row");
    assert_eq!(
        consumed_ranges(&mut rec),
        [0..zone, zone..split, split..2 * split, 2 * split..rows],
        "past the last row"
    );
    for offset in [0, 7] {
        let none = probe.clone().window(offset, Some(0));
        let what = format!("no row from row {offset}");
        assert!(probe_rows(store, &none).await.is_empty(), "{what}");
        assert_eq!(store.count_probe(&none).await.unwrap(), 0, "{what}");
        assert_eq!(
            consumed_ranges(&mut rec),
            Vec::<std::ops::Range<u64>>::new(),
            "{what}"
        );
    }
}

/// A keep a sorted run answers is searched or located beside a kept pass,
/// never passed, in whichever order the probe lists it: of `p0`'s rows kept
/// to a run of subjects and to the dense objects, ten rows search the
/// subjects' run in memory, and on file locate it and pass only the
/// objects' column, from the run's first row.
#[tokio::test]
async fn a_kept_window_searches_or_locates_a_sorted_keep_beside_its_pass() {
    let (_dir, stores) = kept_stores().await;
    for residency in ["built in memory", "read into memory", "on file"] {
        for case in ["e: subjects, then objects", "e: objects, then subjects"] {
            let what = format!("{residency}, {case}");
            let (store, probe, whole) = kept_case(&stores, residency, case).await;
            let ten = probe.window(0, Some(10));
            let streams = store.debug_column_streams();
            let mut rec = Recorder::start();
            assert_eq!(probe_rows(store, &ten).await, &whole[..10], "{what}");
            match streams {
                None => assert!(
                    rec.count(&Event::SortedRunKeep) > 0,
                    "{what}: the subjects' run searched"
                ),
                Some(before) => {
                    assert_eq!(
                        store.debug_column_streams().unwrap() - before,
                        1,
                        "{what}: only the objects' column passed"
                    );
                    let first = consumed_ranges(&mut rec).first().map(|range| range.start);
                    assert_eq!(first, Some(100), "{what}: from the run's first row");
                }
            }
        }
    }
}

/// The evaluations spawned before the first a fold took, and the most in
/// flight at once, of the events `rec` saw since its last take.
fn spawned_in_flight(rec: &mut Recorder) -> (usize, usize) {
    let (mut spawned, mut consumed, mut first, mut most) = (0, 0, None, 0);
    for event in rec.take() {
        match event {
            Event::SplitSpawned => spawned += 1,
            Event::SplitConsumed(_) => {
                first.get_or_insert(spawned);
                consumed += 1;
            }
            _ => continue,
        }
        most = most.max(spawned - consumed);
    }
    (first.unwrap_or(spawned), most)
}

/// On file a window or a capped count over a kept pass spawns its pieces'
/// evaluations onto the workers, as many in flight at first as the workers
/// run at once, then twice as many after each piece that leaves its rows
/// short, up to a whole pass's window: over a file of 1,024-row splits, ten
/// of `p0`'s rows kept to the dense objects, which the first split holds,
/// spawn only the first ones. A window that never fills can reach the
/// full concurrency limit only if enough splits remain.
#[tokio::test]
async fn a_kept_window_on_file_widens_its_evaluations_in_flight_until_it_fills() {
    use crate::io::read::available_parallelism;
    use crate::store::scan::file_scans::split_window;

    let (_dir, path) = write_chunked_store_file(&kept_quads(), 1_024).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let splits = ROWS.div_ceil(1_024);
    assert_eq!(open_mapped(&path).await.splits().unwrap().len(), splits);
    let stores = vec![("on file", store)];
    let (store, probe, whole) = kept_case(&stores, "on file", "b:").await;
    let first = available_parallelism().max(2).min(splits);
    let mut rec = Recorder::start();
    let ten = probe.clone().window(0, Some(10));
    assert_eq!(probe_rows(store, &ten).await, &whole[..10], "ten rows");
    assert_eq!(spawned_in_flight(&mut rec), (first, first), "ten rows");
    let past = probe.window(0, Some(whole.len() + 1));
    assert_eq!(probe_rows(store, &past).await, whole, "past the last row");
    // Each doubling follows a consumed split, which is no longer in flight.
    let mut peak = first;
    let mut capacity = first;
    for remaining in (1..splits).rev() {
        capacity = (capacity * 2).min(split_window());
        peak = peak.max(capacity.min(remaining));
    }
    assert_eq!(
        spawned_in_flight(&mut rec),
        (first, peak),
        "past the last row"
    );
}

/// A kept pass over one split runs on the calling task, whatever number of
/// pieces a window or a capped count cuts it into.
#[tokio::test]
async fn a_kept_window_over_one_split_spawns_none_of_its_pieces() {
    let (_dir, path) = write_chunked_store_file(&kept_quads(), ROWS).await;
    assert_eq!(open_mapped(&path).await.splits().unwrap().len(), 1);
    let stores = vec![("on file", VortexRdfStore::from_file(&path).await.unwrap())];
    let (store, probe, whole) = kept_case(&stores, "on file", "b:").await;
    let mut rec = Recorder::start();
    let past = probe.window(0, Some(whole.len() + 1));
    assert_eq!(probe_rows(store, &past).await, whole);
    let events = rec.take();
    let pieces = events
        .iter()
        .filter(|event| matches!(event, Event::SplitConsumed(_)));
    assert!(pieces.count() > 1, "read in pieces");
    assert!(!events.contains(&Event::SplitSpawned));
}

/// The rows of each residual piece `rec` saw compared since its last take,
/// and those of each part a probe's keep pass tested, in order.
pub(super) fn pieces_and_parts(rec: &mut Recorder) -> (Vec<usize>, Vec<usize>) {
    let events = rec.take();
    let picked = |pick: fn(&Event) -> Option<usize>| events.iter().filter_map(pick).collect();
    (
        picked(|e| match e {
            Event::ResidualPiece(rows) => Some(*rows),
            _ => None,
        }),
        picked(|e| match e {
            Event::KeepPassPart(rows) => Some(*rows),
            _ => None,
        }),
    )
}

/// In memory a window or a capped count over a kept pass compares the match
/// it keeps part by part with the pass, only up to its last kept row: of
/// `p0`'s rows kept to `"o7"`, whose tenth is row 1,407, ten rows or a count
/// of ten compare the first piece with zones off, the first zone with them
/// on, a window of one row more than they hold compares every piece, and one
/// of no row compares none, whatever its offset. An exact selection is passed
/// in growing pieces from a zone's rows, as is a compare whose matches are
/// known, compared no more. Each answer is the whole kept match's slice.
#[tokio::test]
async fn a_kept_window_in_memory_compares_only_the_parts_up_to_its_last_row() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    use crate::store::test_hooks::ForcedZones;

    let (_dir, stores) = kept_stores().await;
    let zone = ZONE_ROWS;
    for residency in ["built in memory", "read into memory"] {
        let (store, probe, whole) = kept_case(&stores, residency, "a:").await;
        let n = whole.len();
        let ten = probe.clone().window(0, Some(10));
        let past = probe.clone().window(0, Some(n + 1));
        {
            let _zones = ForcedZones::set(false);
            let mut rec = Recorder::start();
            let what = format!("{residency}, zones off");
            assert_eq!(
                probe_rows(store, &ten).await,
                &whole[..10],
                "{what}: ten rows"
            );
            let (pieces, parts) = pieces_and_parts(&mut rec);
            assert_eq!((pieces, parts.len()), (vec![zone], 1), "{what}: ten rows");
            assert_eq!(store.count_probe(&ten).await.unwrap(), 10, "{what}: count");
            let (pieces, parts) = pieces_and_parts(&mut rec);
            assert_eq!((pieces, parts.len()), (vec![zone], 1), "{what}: count");
            for offset in [0, 7] {
                let none = probe.clone().window(offset, Some(0));
                let what = format!("{what}: no row from row {offset}");
                assert!(probe_rows(store, &none).await.is_empty(), "{what}");
                assert_eq!(store.count_probe(&none).await.unwrap(), 0, "{what}");
                assert_eq!(pieces_and_parts(&mut rec), (vec![], vec![]), "{what}");
            }
            assert_eq!(
                probe_rows(store, &past).await,
                whole,
                "{what}: past the last"
            );
            let (pieces, parts) = pieces_and_parts(&mut rec);
            assert_eq!(
                (pieces, parts.len()),
                (vec![zone, 4 * zone, ROWS - 5 * zone], 3),
                "{what}: past the last"
            );
        }
        {
            let _zones = ForcedZones::set(true);
            let rec = Recorder::start();
            let what = format!("{residency}, zones on");
            assert_eq!(
                probe_rows(store, &ten).await,
                &whole[..10],
                "{what}: ten rows"
            );
            let compared: u64 = rec.rows(|e| match e {
                Event::ResidualCompared(rows) => Some(*rows),
                _ => None,
            });
            assert_eq!(compared, zone as u64, "{what}: ten rows compared");
        }
        let (store, every, every_whole) = kept_case(&stores, residency, "g:").await;
        let mut rec = Recorder::start();
        let every_ten = every.window(0, Some(10));
        assert_eq!(
            probe_rows(store, &every_ten).await,
            &every_whole[..10],
            "{residency}, every row: ten rows"
        );
        let (_, parts) = pieces_and_parts(&mut rec);
        assert_eq!(parts, [zone], "{residency}, every row: ten rows");
        let view = matched_view(store, None, Some(&iri("p0")), None, None).await;
        let all = row_list(store).await;
        let p0_rows = row_list(&view).await;
        assert_eq!(p0_rows.len(), ROWS.div_ceil(3), "{residency}: p0's rows");
        let (_, _, keeps) = kept_cases(&all)
            .into_iter()
            .find(|(name, ..)| name.starts_with("a:"))
            .unwrap();
        let free = Probe::new(None, None, None, None);
        rec.take();
        let known = view
            .run_probe(&kept(&free, keeps).window(0, Some(10)))
            .await
            .unwrap();
        assert_eq!(
            row_list(&known).await,
            &whole[..10],
            "{residency}, known matches: ten rows"
        );
        let (pieces, parts) = pieces_and_parts(&mut rec);
        assert_eq!(
            (pieces, parts),
            (vec![], vec![zone]),
            "{residency}, known matches: ten rows"
        );
    }
}

/// The rows of each residual compare `rec` saw since its last take, and
/// those of each part a probe's keep pass tested, in order.
fn compares_and_parts(rec: &mut Recorder) -> (Vec<u64>, Vec<usize>) {
    let events = rec.take();
    (
        events
            .iter()
            .filter_map(|e| match e {
                Event::ResidualCompared(rows) => Some(*rows),
                _ => None,
            })
            .collect(),
        events
            .iter()
            .filter_map(|e| match e {
                Event::KeepPassPart(rows) => Some(*rows),
                _ => None,
            })
            .collect(),
    )
}

/// In memory a pass over a base of four zones walks it as it walks a larger
/// one: of `p0`'s rows kept to `"o7"`, whose tenth is row 1,407, ten rows or
/// a count of ten compare the first zone alone, with zones on and off, and
/// test only its rows of `p0`, a third of them. Each answer is the whole
/// kept match's slice.
#[tokio::test]
async fn a_kept_window_over_a_small_base_compares_only_its_first_zone() {
    // A keep of one code here reaches its own path, not the slot it would bind.
    let _keeps_unbound = ForcedKeepsBound::set(false);
    use crate::store::test_hooks::ForcedZones;

    let quads = graph_modular_quads(4 * ZONE_ROWS, 6, 3, 50, &[GraphName::DefaultGraph]);
    let store = built_store(quads, LayoutStrategy::Dictionary, vec![]).await;
    let all = row_list(&store).await;
    let (_, pattern, keeps) = kept_cases(&all)
        .into_iter()
        .find(|(name, ..)| name.starts_with("a:"))
        .unwrap();
    let probe = kept(&pattern, keeps);
    let whole = probe_rows(&store, &probe).await;
    let ten = probe.window(0, Some(10));
    let first_zone = (vec![ZONE_ROWS as u64], vec![ZONE_ROWS.div_ceil(3)]);
    for zones in [true, false] {
        let _zones = ForcedZones::set(zones);
        let mut rec = Recorder::start();
        let what = format!("zones {zones}");
        assert_eq!(
            probe_rows(&store, &ten).await,
            &whole[..10],
            "{what}: ten rows"
        );
        assert_eq!(compares_and_parts(&mut rec), first_zone, "{what}: ten rows");
        assert_eq!(store.count_probe(&ten).await.unwrap(), 10, "{what}: count");
        assert_eq!(compares_and_parts(&mut rec), first_zone, "{what}: count");
    }
}
