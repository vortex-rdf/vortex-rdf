//! A read of every row past an offset of a pending filter's matches: many
//! and dense, they are weighed only as far as it takes to tell, and the read
//! goes on from the first of them by the filter itself, as a read from row 0
//! does; few or sparse, they are read by their ids.

use super::*;
use crate::store::query::window::file::DENSE_MATCHES;

/// The rows of one leaf, and so of one split, of [`dense_file`].
const DENSE_SPLIT_ROWS: usize = 3_072;
/// The splits of [`dense_file`]: more than a fold of a predicate's every match
/// takes on the calling task.
const DENSE_SPLITS: usize = 38;
/// The matches of `dense` in each split of [`dense_file`].
const DENSE_SPLIT_MATCHES: usize = DENSE_SPLIT_ROWS / 8 * 7;

/// [`DENSE_SPLITS`] × [`DENSE_SPLIT_ROWS`] quads in row order, sixteen a
/// subject: fourteen of the predicate `dense`, then two of `rare`.
fn dense_quads() -> Vec<Quad> {
    (0..DENSE_SPLITS * DENSE_SPLIT_ROWS)
        .map(|i| {
            let p = if i % 16 < 14 { "dense" } else { "rare" };
            make_quad(
                &format!("http://example.org/s{:05}", i / 16),
                &format!("http://example.org/{p}"),
                &format!("o{:02}", i % 16),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// [`dense_quads`] as a Dictionary-layout file of [`DENSE_SPLIT_ROWS`]-row
/// leaves with no index, in a fresh temp dir. Serialized once per process
/// (see [`cached_store_bytes`]). Keep the `TempDir` alive for the file's
/// lifetime.
async fn dense_file() -> (tempfile::TempDir, std::path::PathBuf) {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    let bytes = cached_store_bytes(&BYTES, || async {
        let (_dir, path) = write_chunked_store_file(&dense_quads(), DENSE_SPLIT_ROWS).await;
        std::fs::read(&path).unwrap()
    })
    .await;
    temp_store_file(bytes)
}

fn matches_of(predicate: &str) -> Probe {
    Probe::new(None, Some(iri(predicate)), None, None)
}

/// How many splits `rec` saw a fold weigh since its last take.
fn splits_weighed(rec: &mut Recorder) -> usize {
    rec.take_picked(|event| match event {
        Event::SplitConsumed(range) => Some(range.clone()),
        _ => None,
    })
    .len()
}

/// A stream past an offset of many dense matches weighs only the splits that
/// hold the offset and the matches that tell, and reads on by the filter's
/// masks: the rows a read from row 0 has past the offset, in its order.
#[tokio::test]
async fn a_stream_past_an_offset_of_dense_matches_goes_on_by_the_masks() {
    let (_dir, path) = dense_file().await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let all = probe_rows(&store, &matches_of("dense")).await;
    assert_eq!(all.len(), DENSE_SPLITS * DENSE_SPLIT_MATCHES);
    for offset in [1, 64, DENSE_SPLIT_MATCHES, all.len() - DENSE_MATCHES] {
        let probe = matches_of("dense").window(offset, None);
        let mut rec = Recorder::start();
        let chunks = (store
            .probe_code_chunks(&probe, &QuadColumn::ALL, 4_096)
            .await)
            .unwrap();
        assert_ne!(rec.count(&Event::SplitSpawned), 0, "on the workers");
        assert_eq!(
            splits_weighed(&mut rec),
            (offset + DENSE_MATCHES).div_ceil(DENSE_SPLIT_MATCHES),
            "past {offset}: the splits weighed"
        );
        let chunks: Vec<_> = chunks.try_collect().await.unwrap();
        assert!(
            drained_code_rows::<4>(&chunks) == all[offset..],
            "past {offset}: the rows of a read from row 0"
        );
        assert_eq!(
            rec.take_count(&Event::MasksFirstStream),
            1,
            "past {offset}: read on by the masks"
        );
    }
}

/// Matches past the offset fewer than tell, in a dense filter's last rows or
/// a filter of few, are read by their ids, each split evaluated once.
#[tokio::test]
async fn a_stream_past_an_offset_of_few_matches_reads_their_ids() {
    let (_dir, path) = dense_file().await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    for (predicate, left) in [("dense", DENSE_MATCHES - 1), ("dense", 1), ("rare", 9_000)] {
        let all = probe_rows(&store, &matches_of(predicate)).await;
        let offset = all.len() - left;
        let label = format!("{predicate} past {offset}");
        let rec = Recorder::start();
        let rows = chunked_rows(&store, &matches_of(predicate).window(offset, None), 4_096).await;
        assert!(rows == all[offset..], "{label}: the rows from row 0");
        assert_eq!(rec.count(&Event::MasksFirstStream), 0, "{label}: by ids");
        assert_eq!(
            rec.count(&Event::SplitEvaluated),
            DENSE_SPLITS,
            "{label}: each split once"
        );
    }
    let past = matches_of("rare").window(DENSE_SPLITS * DENSE_SPLIT_ROWS, None);
    assert!(
        chunked_rows(&store, &past, 4_096).await.is_empty(),
        "past them all"
    );
}

/// The reads that take a probe's rows whole, or one column's bounds or value
/// counts, go on past an offset the same way.
#[tokio::test]
async fn whole_reads_past_an_offset_of_dense_matches_go_on_by_the_masks() {
    let (_dir, path) = dense_file().await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let all = probe_rows(&store, &matches_of("dense")).await;
    let offset = DENSE_SPLIT_MATCHES + 5;
    let probe = matches_of("dense").window(offset, None);
    let weighed = (offset + DENSE_MATCHES).div_ceil(DENSE_SPLIT_MATCHES);
    assert!(weighed < DENSE_SPLITS, "{weighed} splits tell");
    let mut rec = Recorder::start();
    let rows = probe_rows(&store, &probe).await;
    assert!(rows == all[offset..], "the rows from row 0");
    assert!(!masked_reads(&mut rec).is_empty(), "read by the masks");

    let objects = || all[offset..].iter().map(|row| row[QuadColumn::O.index()]);
    let bounds = store
        .probe_code_bounds(&probe, QuadColumn::O)
        .await
        .unwrap();
    assert_eq!(
        splits_weighed(&mut rec),
        weighed,
        "bounds: the splits weighed"
    );
    assert_eq!(bounds, objects().min().zip(objects().max()), "bounds");

    let (codes, counts) = (store.probe_value_counts(&probe, QuadColumn::O).await).unwrap();
    assert_eq!(
        splits_weighed(&mut rec),
        weighed,
        "counts: the splits weighed"
    );
    let mut want = std::collections::BTreeMap::new();
    objects().for_each(|code| *want.entry(code).or_insert(0u64) += 1);
    let counted = codes.iter().copied().zip(counts.iter().copied());
    assert!(counted.eq(want), "value counts");
}

/// A view narrowed to a range of rows or to some of them goes on past an
/// offset the same way, over its own rows.
#[tokio::test]
async fn a_narrowed_view_past_an_offset_of_dense_matches_goes_on_by_the_masks() {
    let (_dir, path) = dense_file().await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let rows = row_list(&store).await;
    let dict = store.dict_reader().unwrap();
    let dense = (dict.encode("<http://example.org/dense>").await.unwrap()).unwrap();
    let objects = || rows.iter().map(|row| row[QuadColumn::O.index()]);
    let past_the_first = objects().min().unwrap() + 1..objects().max().unwrap() + 1;
    // Cut inside the first split and the last; every row but one object's.
    let range = store.window(100, rows.len() - 200).await.unwrap();
    let ids = (store
        .keep(QuadColumn::O, &Keep::range(past_the_first))
        .await)
        .unwrap();
    for (name, view) in [("a range", range), ("ids", ids)] {
        let all: Vec<_> = (row_list(&view).await.into_iter())
            .filter(|row| row[QuadColumn::P.index()] == dense)
            .collect();
        assert!(all.len() > DENSE_MATCHES + 64, "{name}: {}", all.len());
        let mut rec = Recorder::start();
        let got = chunked_rows(&view, &matches_of("dense").window(64, None), 4_096).await;
        assert!(got == all[64..], "{name}: the rows past 64");
        assert_eq!(rec.count(&Event::MasksFirstStream), 1, "{name}: the masks");
        assert!(
            splits_weighed(&mut rec) < DENSE_SPLITS,
            "{name}: some splits"
        );
    }
}

/// A probe's keeps narrow its matches before its offset skips any: a range of
/// subjects, which leaves the filter to the read, and a set of objects, which
/// is tested row by row.
#[tokio::test]
async fn keeps_narrow_dense_matches_before_an_offset_skips_them() {
    let (_dir, path) = dense_file().await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let all = probe_rows(&store, &matches_of("dense")).await;
    let code = |row: usize, column: QuadColumn| all[row][column.index()];
    let (s, o) = (QuadColumn::S, QuadColumn::O);
    let subjects = Keep::range(code(9_000, s)..code(all.len() - 9_000, s));
    // All but one of the fourteen objects.
    let objects = Keep::set((1..14).map(|row| code(row, o)));
    for (column, keep, by_masks) in [(s, subjects, 1), (o, objects, 0)] {
        let want = brute_keep(&all, column, &keep).split_off(64);
        let probe = matches_of("dense").keep(column, keep).window(64, None);
        let rec = Recorder::start();
        let got = chunked_rows(&store, &probe, 4_096).await;
        assert!(got == want, "{column:?}: the kept rows past 64");
        let streams = rec.count(&Event::MasksFirstStream);
        assert_eq!(streams, by_masks, "{column:?}: read on by the masks");
    }
}

/// The rows a string layout's reads decode past an offset of many dense
/// matches are scanned under the filter, those of few at their ids: either
/// way the rows of a read from row 0, in its order.
#[tokio::test]
async fn string_reads_past_an_offset_of_dense_matches_scan_under_the_filter() {
    static BYTES: [OnceLock<Vec<u8>>; 2] = [const { OnceLock::new() }; 2];
    for (cell, layout) in BYTES
        .iter()
        .zip([LayoutStrategy::Default, LayoutStrategy::TypedObject])
    {
        let (_dir, path) = cached_store_file(cell, dense_quads, layout, vec![]).await;
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        let read = async |probe: &Probe| match store.probe_rows(probe).await.unwrap() {
            crate::QuadRows::Terms(rows) => shared_tuple_rows(&rows),
            rows => panic!("{layout:?}: {rows:?}"),
        };
        let all = read(&matches_of("dense")).await;
        assert_eq!(all.len(), DENSE_SPLITS * DENSE_SPLIT_MATCHES);
        for (offset, scans) in [(64, 1), (all.len() - DENSE_MATCHES + 1, 0)] {
            let label = format!("{layout:?} past {offset}");
            let probe = matches_of("dense").window(offset, None);
            let rec = Recorder::start();
            assert!(read(&probe).await == all[offset..], "{label}: the rows");
            assert_eq!(rec.count(&Event::FilteredScan), scans, "{label}: scans");
            drop(rec);
            let rec = Recorder::start();
            let chunks = (store
                .probe_row_chunks(&probe, &QuadColumn::ALL, 4_096)
                .await)
                .unwrap();
            let chunks: Vec<_> = chunks.try_collect().await.unwrap();
            let rows: Vec<Row> = (chunks.iter())
                .flat_map(|chunk| match chunk {
                    crate::QuadRows::Terms(rows) => shared_tuple_rows(rows),
                    rows => panic!("{label}: {rows:?}"),
                })
                .collect();
            assert!(rows == all[offset..], "{label}: the chunks' rows");
            assert_eq!(rec.count(&Event::FilteredScan), scans, "{label}: chunks");
        }
    }
}

/// The view a caller chains on and a probe's statistics still know the rows
/// past an offset exactly, however many and dense: their window evaluates
/// the whole filter.
#[tokio::test]
async fn a_probes_view_past_an_offset_knows_its_rows_exactly() {
    let (_dir, path) = dense_file().await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let probe = matches_of("dense").window(64, None);
    let rows = RowCountHint::exact(DENSE_SPLITS * DENSE_SPLIT_MATCHES - 64);
    let view = store.run_probe(&probe).await.unwrap();
    assert!(
        !view.view_statistics().pending_filter,
        "the filter evaluated"
    );
    assert_eq!(view.view_statistics().rows, rows);
    assert_eq!(store.probe_statistics(&probe).await.unwrap().rows, rows);
}
