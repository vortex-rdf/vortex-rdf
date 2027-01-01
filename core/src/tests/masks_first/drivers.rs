//! Where the splits of a file view without an index run. A read that may
//! stop at its first rows starts on the calling task, which has a first
//! answer before a worker is awake: a window, a capped count and an
//! existence check stay there where the file has few splits, and a stream
//! hands the splits left to the workers at its first rows. A read of every
//! split of a filter spreads them from the start, and one without a filter,
//! which has no work a worker could take over, spreads none.

use super::*;
use futures::stream::BoxStream;

/// The most splits a read that may stop early takes on the calling task
/// alone.
const FEW_SPLITS: usize = 42;

/// The most splits a read of every row a filter keeps takes on the calling
/// task alone where the filter compares the predicate's codes.
const PREDICATE_SPLITS: usize = 32;

/// As [`PREDICATE_SPLITS`], where it compares the object's codes, wider
/// ones, or more than one column's.
const OBJECT_SPLITS: usize = 8;

/// The split of [`late_file`] its first match lies in.
const LATE_SPLIT: usize = 5;

/// `splits` × [`MANY_SPLIT_ROWS`] quads `s{i:05} p{i % 3} "o{i % 4}"` in the
/// default graph as a Dictionary file of as many splits with no index, every
/// third row from split [`LATE_SPLIT`] on holding the predicate `late`
/// instead.
async fn late_file(splits: usize) -> (tempfile::TempDir, std::path::PathBuf) {
    let quads: Vec<Quad> = (0..splits * MANY_SPLIT_ROWS)
        .map(|i| {
            let late = i % 3 == 0 && i >= LATE_SPLIT * MANY_SPLIT_ROWS;
            make_quad(
                &format!("http://example.org/s{i:05}"),
                &if late {
                    "http://example.org/late".to_string()
                } else {
                    format!("http://example.org/p{}", i % 3)
                },
                &format!("o{}", i % 4),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let (dir, path) = write_chunked_store_file(&quads, MANY_SPLIT_ROWS).await;
    assert_eq!(open_mapped(&path).await.splits().unwrap().len(), splits);
    (dir, path)
}

/// The `?late?` view of the file `path`, a pending filter over every split.
async fn late_view(path: &std::path::Path) -> VortexRdfStore {
    let store = VortexRdfStore::from_file(path).await.unwrap();
    let view = matched_view(&store, None, Some(&iri("late")), None, None).await;
    assert!(view.view_statistics().pending_filter);
    view
}

/// How many splits `rec` saw spawned, and how many evaluated.
fn spawned_and_evaluated(rec: &Recorder) -> (usize, usize) {
    (
        rec.count(&Event::SplitSpawned),
        rec.count(&Event::SplitEvaluated),
    )
}

/// One of the streams of `view`: its items' row counts.
fn stream_rows_of<'a>(view: &'a VortexRdfStore, read: &str) -> BoxStream<'a, usize> {
    match read {
        "code_chunks" => view
            .code_chunks(&QuadColumn::ALL, 256)
            .unwrap()
            .map(|chunk| chunk.unwrap()[0].len())
            .boxed(),
        "row_chunks" => view
            .row_chunks(256)
            .unwrap()
            .map(|chunk| chunk.unwrap().len())
            .boxed(),
        _ => view.quads().map(|quad| quad.map(|_| 1).unwrap()).boxed(),
    }
}

/// A window, a capped count and an existence check over a filter evaluate up
/// to [`FEW_SPLITS`] splits on the calling task, a few past the one they
/// stop at; over more splits they spawn each from the first on.
#[tokio::test]
async fn test_folds_that_may_stop_run_few_splits_on_the_calling_task() {
    use crate::io::read::available_parallelism;

    for (splits, spawns) in [(FEW_SPLITS, false), (FEW_SPLITS + 1, true)] {
        let (_dir, path) = late_file(splits).await;
        let view = late_view(&path).await;
        let rows = row_list(&view).await;
        // The splits up to the first match, and the few that run ahead.
        let reach = (LATE_SPLIT + available_parallelism().max(2)).min(splits);
        for fold in ["window", "size_capped", "exists"] {
            let tag = format!("{fold} over {splits} splits");
            let rec = Recorder::start();
            match fold {
                "window" => {
                    let window = view.window(0, 3).await.unwrap();
                    let (spawned, evaluated) = spawned_and_evaluated(&rec);
                    assert_eq!(row_list(&window).await, rows[..3], "{tag}");
                    assert_eq!(spawned, if spawns { reach } else { 0 }, "{tag}: spawned");
                    assert!(evaluated <= reach, "{tag}: {evaluated} splits evaluated");
                    continue;
                }
                "size_capped" => assert_eq!(view.size_capped(3).await.unwrap(), 3, "{tag}"),
                _ => assert!(view.exists().await.unwrap(), "{tag}"),
            }
            let (spawned, evaluated) = spawned_and_evaluated(&rec);
            assert_eq!(spawned, if spawns { reach } else { 0 }, "{tag}: spawned");
            assert!(evaluated <= reach, "{tag}: {evaluated} splits evaluated");
        }
    }
}

/// A read of every row a filter keeps spreads over the workers where what it
/// compares pays for them: from [`PREDICATE_SPLITS`] splits on where that is
/// the predicate's codes alone, from [`OBJECT_SPLITS`] on where it is the
/// object's, wider ones, or two columns'. A one-shot read then spawns every
/// split, a stream those after its first rows; at the limit both run on the
/// calling task.
#[tokio::test]
async fn test_a_read_of_every_match_spreads_by_what_its_filter_compares() {
    let (late, o1) = (iri("late"), plain_literal("o1"));
    for (shape, p, o, most, first) in [
        ("P", Some(&late), None, PREDICATE_SPLITS, LATE_SPLIT),
        ("O", None, Some(&o1), OBJECT_SPLITS, 0),
        ("PO", Some(&late), Some(&o1), OBJECT_SPLITS, LATE_SPLIT),
    ] {
        for splits in [most, most + 1] {
            let tag = format!("{shape} over {splits} splits");
            let (_dir, path) = late_file(splits).await;
            let store = VortexRdfStore::from_file(&path).await.unwrap();
            let view = matched_view(&store, None, p, o, None).await;
            let (whole, streamed) = if splits > most {
                (splits, splits - first - 1)
            } else {
                (0, 0)
            };
            let rec = Recorder::start();
            let rows = row_list(&view).await;
            assert_eq!(spawned_and_evaluated(&rec), (whole, splits), "{tag}: read");
            for read in ["code_chunks", "row_chunks"] {
                let rec = Recorder::start();
                let chunks: Vec<usize> = stream_rows_of(&view, read).collect().await;
                assert_eq!(chunks.iter().sum::<usize>(), rows.len(), "{tag}: {read}");
                assert_eq!(
                    spawned_and_evaluated(&rec),
                    (streamed, splits),
                    "{tag}: {read}"
                );
            }
        }
    }
}

/// A string layout's splits are small: a stream of the rows a filter keeps
/// of a few runs on the calling task to its end, where it finds rows in the
/// first.
#[tokio::test]
async fn test_a_string_layouts_few_splits_run_on_the_calling_task() {
    use crate::zone_stats::zone_map::ZONE_ROWS;

    // A zone of these objects is over a mebibyte, so a block, and a split.
    let (splits, rows) = (3, 3 * ZONE_ROWS);
    let quads: Vec<Quad> = (0..rows)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:05}"),
                &format!("http://example.org/p{}", i % 3),
                &format!("{i:0150}"),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Default, vec![]).await;
    assert_eq!(open_mapped(&path).await.splits().unwrap().len(), splits);
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let view = matched_view(&store, None, Some(&iri("p1")), None, None).await;
    assert!(view.view_statistics().pending_filter);
    let rec = Recorder::start();
    let chunks: Vec<usize> = stream_rows_of(&view, "row_chunks").collect().await;
    assert_eq!(chunks.iter().sum::<usize>(), rows / 3);
    assert_eq!(rec.count(&Event::SplitSpawned), 0);
}

/// A window or a capped count that asks for every row there can be cannot
/// stop before its last split, and spreads as the whole read or count does:
/// a count from two splits on, a window, from the first match or after an
/// offset, by what its filter compares.
#[tokio::test]
async fn test_a_fold_of_every_row_spreads_as_a_whole_read_does() {
    let splits = 16;
    let (_dir, path) = late_file(splits).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let rows = splits * MANY_SPLIT_ROWS;
    let (late, o1) = (iri("late"), plain_literal("o1"));
    for (shape, p, o, windowed) in [("P", Some(&late), None, 0), ("O", None, Some(&o1), splits)] {
        let view = matched_view(&store, None, p, o, None).await;
        let matches = view.size().await.unwrap();
        for (limit, count, window) in [
            (rows, splits, windowed),
            (usize::MAX, splits, windowed),
            (rows - 1, 0, 0),
        ] {
            let rec = Recorder::start();
            assert_eq!(view.size_capped(limit).await.unwrap(), matches);
            assert_eq!(
                rec.count(&Event::SplitSpawned),
                count,
                "{shape}: cap {limit}"
            );
            for offset in [0, 1] {
                let rec = Recorder::start();
                let whole = view.window(offset, limit - offset).await.unwrap();
                let tag = format!("{shape}: from {offset} up to match {limit}");
                assert_eq!(rec.count(&Event::SplitSpawned), window, "{tag}");
                assert_eq!(whole.size().await.unwrap(), matches - offset, "{tag}");
            }
        }
    }
}

/// The quads of a filter's rows are decoded inside their splits, which the
/// workers pay for from the second split on, though the calling task
/// evaluates so few splits' masks itself: a one-shot read spawns the decode
/// of every split with a match, a stream those after its first rows.
#[tokio::test]
async fn test_a_filters_quads_are_decoded_on_the_workers_from_two_splits_on() {
    let (splits, split_rows) = (3, 1_024);
    // A third of the rows, too many to read by id.
    let quads = modular_quads(splits * split_rows, 3, 4);
    let (_dir, path) = write_chunked_store_file(&quads, split_rows).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let view = matched_view(&store, None, Some(&iri("p1")), None, None).await;
    let rec = Recorder::start();
    let whole = view.quads_vec().await.unwrap();
    assert_eq!(whole.len(), split_rows);
    assert_eq!(spawned_and_evaluated(&rec), (splits, splits), "one-shot");
    let rec = Recorder::start();
    let streamed: Vec<Quad> = view.quads().try_collect().await.unwrap();
    assert_eq!(streamed, whole);
    assert_eq!(
        spawned_and_evaluated(&rec),
        (splits - 1, splits),
        "a stream"
    );
}

/// The rows a fold can find at most are those its view selects, not all
/// those of the splits they lie in: a cap of as many rows as an id list
/// holds cannot stop it early.
#[tokio::test]
async fn test_a_fold_of_every_selected_row_spreads_its_splits() {
    let splits = 16;
    let (_dir, path) = late_file(splits).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let rows = (splits * MANY_SPLIT_ROWS) as RowId;
    // Too many to check by id.
    let ids: Vec<RowId> = (0..rows).filter(|row| row % 8 != 0).collect();
    let selected = ids.len();
    let view = store.debug_with_ids(ids);
    let view = matched_view(&view, None, None, Some(&plain_literal("o1")), None).await;
    let matches = view.size().await.unwrap();
    for (cap, spawned) in [(selected, splits), (selected - 1, 0)] {
        let rec = Recorder::start();
        assert_eq!(view.size_capped(cap).await.unwrap(), matches);
        assert_eq!(
            spawned_and_evaluated(&rec),
            (spawned, splits),
            "cap {cap} of {selected} rows"
        );
    }
}

/// A stream over a filter of up to [`FEW_SPLITS`] splits evaluates them on
/// the calling task up to the first with a row, so one dropped after its
/// first item has spawned nothing, and hands every split after it to the
/// workers.
#[tokio::test]
async fn test_a_stream_spreads_its_splits_from_its_first_rows_on() {
    let (_dir, path) = late_file(FEW_SPLITS).await;
    let view = late_view(&path).await;
    let matches = view.size().await.unwrap();
    for read in ["code_chunks", "row_chunks", "quads"] {
        let rec = Recorder::start();
        let mut stream = stream_rows_of(&view, read);
        let mut rows = stream.next().await.unwrap();
        assert_eq!(
            spawned_and_evaluated(&rec),
            (0, LATE_SPLIT + 1),
            "{read}: the first rows"
        );
        while let Some(more) = stream.next().await {
            rows += more;
        }
        assert_eq!(rows, matches, "{read}: every row");
        assert_eq!(
            spawned_and_evaluated(&rec),
            (FEW_SPLITS - LATE_SPLIT - 1, FEW_SPLITS),
            "{read}: every split once, those after the first rows spawned"
        );
    }
}

/// A stream over a filter of more splits evaluates the first on the calling
/// task and hands over whatever it answers.
#[tokio::test]
async fn test_a_stream_of_many_splits_spreads_them_from_the_second_on() {
    let splits = FEW_SPLITS + 1;
    let (_dir, path) = late_file(splits).await;
    let view = late_view(&path).await;
    let matches = view.size().await.unwrap();
    for read in ["code_chunks", "row_chunks", "quads"] {
        let rec = Recorder::start();
        let mut stream = stream_rows_of(&view, read);
        let mut rows = stream.next().await.unwrap();
        let (spawned, _) = spawned_and_evaluated(&rec);
        assert!(
            spawned >= LATE_SPLIT,
            "{read}: {spawned} splits spawned for the first rows"
        );
        while let Some(more) = stream.next().await {
            rows += more;
        }
        assert_eq!(rows, matches, "{read}: every row");
        assert_eq!(
            spawned_and_evaluated(&rec),
            (splits - 1, splits),
            "{read}: every split once, all but the first spawned"
        );
    }
}

/// A scan without a filter runs on the calling task however many splits it
/// has, collected and streamed: a split of it only slices its columns, and
/// the thread that reads decodes them. Seven rows in eight are too many to
/// read by id, and no one run.
#[tokio::test]
async fn test_a_scan_without_a_filter_spawns_no_split() {
    let (_dir, path) = many_splits_file().await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let every_row = row_list(&store).await;
    let ids: Vec<RowId> = (0..every_row.len() as RowId)
        .filter(|row| row % 8 != 0)
        .collect();
    let want: Vec<_> = ids.iter().map(|&row| every_row[row as usize]).collect();
    let view = store.debug_with_ids(ids);
    let rec = Recorder::start();
    assert_eq!(row_list(&view).await, want, "collected");
    let chunks = collect_row_chunks(&view, 256).await;
    assert_eq!(struct_chunk_codes(&chunks), want, "streamed");
    assert_eq!(rec.count(&Event::RowScan), 2, "a scan each");
    assert_eq!(rec.count(&Event::SplitSpawned), 0);
}

/// A stream of a scan without a filter, whose splits wait for no worker,
/// yields to the runtime as its rows pass: once every 1,000 of them here, in
/// chunks of 28.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_a_scan_without_a_filter_yields_between_its_chunks() {
    use crate::store::test_hooks::ForcedYieldRows;

    let (_dir, path) = many_splits_file().await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let rows = (MANY_SPLITS * MANY_SPLIT_ROWS) as RowId;
    let view = store.debug_with_ids((0..rows).filter(|row| row % 8 != 0));
    let chunk_rows = MANY_SPLIT_ROWS * 7 / 8;
    let _yields = ForcedYieldRows::set(1_000);
    let (chunks, yields) = polled(collect_row_chunks(&view, 256));
    assert_eq!(chunks.len(), MANY_SPLITS);
    assert!(chunks.iter().all(|chunk| chunk.len() == chunk_rows));
    let between = 1_000usize.div_ceil(chunk_rows);
    assert_eq!(yields, (MANY_SPLITS - 1) / between);
}
