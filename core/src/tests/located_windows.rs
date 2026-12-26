//! A located run's windows, read in chunks: a probe of term codes that a
//! located run answers, windowed and streamed by
//! [`probe_code_chunks`](VortexRdfStore::probe_code_chunks) over a subset of
//! the columns, yields the run's whole answer cut to the window, each row
//! projected to the subset, in chunks of `batch_rows` rows but the last (or
//! short, where a pull has read as many rows of a sparse run, and 4,096 at
//! least), and walks the run as
//! [`probe_codes`](VortexRdfStore::probe_codes) of the
//! window does, reading the same blocks;
//! [`count_probe`](VortexRdfStore::count_probe) counts the window's rows and
//! `probe_codes` reads them. The stores hold
//! a sorted quad table under the copy index or the reference index, built
//! in memory, read into memory, and on file, mapped (the reference index's
//! in seven-row leaves too), so the runs are exact prefixes, read as a
//! range of rows, and runs whose rows are checked or listed by row id. A
//! stream of a run with no check left reads only the window's rows.

use super::*;
use crate::CodePattern;
use crate::store::query::located::locate_enabled;

/// The `batch_rows` each window is streamed at: a row a chunk, a few rows,
/// the same-path suite's chunk, and more than any run holds, so the whole
/// window is one chunk.
const BATCHES: [usize; 4] = [1, 5, 25, 65_536];

/// The positions [`window_patterns`] binds to a quad's codes, as masks over
/// `(s, p, o, g)` (bit `i` binds slot `i`): each position alone but the
/// graph, which leads no table a run is located in, and each pair.
const MASKS: [u8; 9] = [
    0b0001, 0b0010, 0b0100, 0b0011, 0b0101, 0b1001, 0b0110, 0b1010, 0b1100,
];

/// 336 quads `s{i % 16} p{i % 4} "o{i % 7}"` in graph `i % 3`
/// ([`numbered_graph`]), each once: a subject's quads hold one predicate,
/// and a bound position or pair matches 3 to 84 rows (21 to a subject, 84
/// to a predicate, 48 to an object, 3 to 28 to a pair).
fn window_quads() -> Vec<Quad> {
    (0..336)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:02}", i % 16),
                &format!("http://example.org/p{}", i % 4),
                &format!("o{}", i % 7),
                numbered_graph(i % 3),
            )
        })
        .collect()
}

/// The patterns checked on `store`: [`MASKS`] over three of its quads'
/// codes, and four patterns no quad matches, each located still: a subject
/// beside a predicate it never has, a predicate's code as the graph (a run
/// whose every row is checked and dropped), a literal's code as the subject
/// and a code past the dictionary as the object.
async fn window_patterns(store: &VortexRdfStore) -> Vec<CodePattern> {
    let all = row_list(store).await;
    let mut patterns = Vec::new();
    for quad in [all[0], all[all.len() / 3], all[2 * all.len() / 3]] {
        for mask in MASKS {
            let slot = |i: usize| (mask & (1 << i) != 0).then_some(quad[i]);
            patterns.push(CodePattern::new(slot(0), slot(1), slot(2), slot(3)));
        }
    }
    let dict = store.dict_reader().unwrap();
    let literal = dict.kind_ranges().await.unwrap().literals.start;
    let past = dict.len() as TermCode + 7;
    let first = all[0];
    let other = all.iter().find(|row| row[1] != first[1]).unwrap()[1];
    patterns.extend([
        CodePattern::new(Some(first[0]), Some(other), None, None),
        CodePattern::new(None, Some(first[1]), None, Some(first[1])),
        CodePattern::new(Some(literal), None, None, None),
        CodePattern::new(None, None, Some(past), None),
    ]);
    patterns
}

/// The windows checked on a whole answer of `len` rows, as `(offset,
/// limit)`: its edges (all of it, no row at its start and inside it, its
/// first row, its second, from its second, from its third to `usize::MAX`
/// rows, its last row and past it, its end, past its end, and an offset of
/// `usize::MAX`), a block boundary of each of [`BATCHES`] with no limit and
/// with a block's rows, a window across that boundary, and four windows
/// drawn from `seed` by a fixed pseudo-random sequence.
fn windows(len: usize, seed: u64) -> Vec<(usize, Option<usize>)> {
    let mut windows = vec![
        (0, None),
        (0, Some(0)),
        (0, Some(1)),
        (1, None),
        (1, Some(1)),
        (2, Some(0)),
        (2, Some(usize::MAX)),
        (len.saturating_sub(1), Some(3)),
        (len, None),
        (len + 1, Some(1)),
        (usize::MAX, None),
        (usize::MAX, Some(1)),
    ];
    for batch in BATCHES {
        windows.extend([(batch, None), (batch, Some(batch)), (batch - 1, Some(2))]);
    }
    let mut state = seed;
    let mut draw = |below: usize| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as usize % below
    };
    for _ in 0..4 {
        let offset = draw(len + 3);
        let limit = match draw(4) {
            0 => None,
            _ => Some(draw(len + 3)),
        };
        windows.push((offset, limit));
    }
    windows
}

/// The rows of `len` that the window `offset..offset + limit` (`None`: to
/// the last) holds, clamped to them.
fn window_range(len: usize, offset: usize, limit: Option<usize>) -> std::ops::Range<usize> {
    let from = offset.min(len);
    let to = limit.map_or(len, |limit| from.saturating_add(limit).min(len));
    from..to
}

/// `row`'s codes of `columns`, in their order.
fn projected(row: &[TermCode], columns: &[QuadColumn]) -> Vec<TermCode> {
    columns.iter().map(|column| row[column.index()]).collect()
}

/// The chunks `probe_code_chunks` streams for `probe` over `columns` at
/// `batch` rows, each as its rows, a row's codes in the columns' order.
/// Asserts each chunk's shape: a buffer per column, all of one length, from
/// one row to `batch`.
async fn chunk_rows(
    store: &VortexRdfStore,
    probe: &Probe,
    columns: &[QuadColumn],
    batch: usize,
) -> Vec<Vec<Vec<TermCode>>> {
    let chunks: Vec<Vec<vortex_buffer::Buffer<TermCode>>> = store
        .probe_code_chunks(probe, columns, batch)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    chunks
        .iter()
        .map(|chunk| {
            assert_eq!(chunk.len(), columns.len(), "a buffer per column");
            let rows = chunk[0].len();
            assert!((1..=batch).contains(&rows), "a chunk of {rows} rows");
            let even = chunk.iter().all(|column| column.len() == rows);
            assert!(even, "the columns of a chunk agree in length");
            (0..rows)
                .map(|i| chunk.iter().map(|column| column[i]).collect())
                .collect()
        })
        .collect()
}

/// Whether every chunk of `chunks` but the last holds `batch` rows.
fn filled(chunks: &[Vec<Vec<TermCode>>], batch: usize) -> bool {
    chunks
        .split_last()
        .is_none_or(|(_, before)| before.iter().all(|chunk| chunk.len() == batch))
}

/// The events of a located run's walk among `events`, in order: the blocks
/// it reads, the zones it counts, the statistics it asks and the rows it
/// lists.
pub(super) fn walk_events(events: &[Event]) -> Vec<Event> {
    let walk = |event: &&Event| {
        matches!(
            event,
            Event::LocatedBlock(_)
                | Event::ZoneRecorded(_)
                | Event::ZoneCounted(_)
                | Event::StatisticsAsked
                | Event::LocatedKeepListed(_)
        )
    };
    events.iter().filter(walk).cloned().collect()
}

/// That [`probe_code_chunks`](VortexRdfStore::probe_code_chunks) of `probe`
/// at `batch` rows a chunk, `what` naming it, streams the rows
/// [`probe_codes`](VortexRdfStore::probe_codes) reads, in chunks of `batch`
/// rows but the last, and walks the probe's located run as `probe_codes`
/// does ([`walk_events`]).
pub(super) async fn streams_as_read(
    store: &VortexRdfStore,
    probe: &Probe,
    batch: usize,
    what: &str,
) {
    let mut rec = Recorder::start();
    let whole = store.probe_codes(probe).await.unwrap();
    let read = walk_events(&rec.take());
    let chunks = chunk_rows(store, probe, &QuadColumn::ALL, batch).await;
    let streamed = walk_events(&rec.take());
    drop(rec);
    let rows: Vec<Vec<TermCode>> = code_rows::<4>(&whole)
        .iter()
        .map(|row| row.to_vec())
        .collect();
    assert_eq!(chunks.concat(), rows, "{what} at {batch}: the rows");
    assert!(filled(&chunks, batch), "{what} at {batch}: filled chunks");
    assert_eq!(streamed, read, "{what} at {batch}: the walk");
}

/// Each of [`window_patterns`] on `store` is located, and each of its
/// [`windows`] answers as its whole answer (`locate_codes` unwindowed,
/// which `probe_codes` of the unwindowed probe reads alike) cut to the
/// window: `count_probe` counts its rows, `probe_codes` reads them, and
/// `probe_code_chunks` at each of [`BATCHES`] streams them, projected to a
/// subset of the columns, in chunks of the batch's rows but the last,
/// walking the run as `probe_codes` walked it ([`walk_events`]). Each
/// stream reads one subset: the fifteen
/// non-empty subsets of [`QuadColumn::ALL`], each in that order, taken in
/// turn, so a pattern streams every subset at every batch, its windows
/// outnumbering them (every subset at every window would read fifteen
/// times as much, to check little more).
async fn check_windows(tag: &str, store: &VortexRdfStore) {
    let subsets: Vec<Vec<QuadColumn>> = (1..16u8)
        .map(|mask| {
            let columns = QuadColumn::ALL.into_iter().enumerate();
            let bound = columns.filter(|&(i, _)| mask & (1 << i) != 0);
            bound.map(|(_, column)| column).collect()
        })
        .collect();
    let mut turn = 0;
    for (k, pattern) in window_patterns(store).await.into_iter().enumerate() {
        let tag = format!("{tag} {pattern:?}");
        let whole = store.locate_codes(pattern, 0, None).await.unwrap();
        let whole = whole.unwrap_or_else(|| panic!("{tag}: located"));
        let rows: Vec<Vec<TermCode>> = code_rows::<4>(&whole.columns)
            .iter()
            .map(|row| row.to_vec())
            .collect();
        assert_eq!(whole.total, rows.len() as u64, "{tag}: total");
        if k >= 3 * MASKS.len() {
            assert!(rows.is_empty(), "{tag}: no quad matches");
        }
        let probe = Probe::from(pattern);
        assert_eq!(
            store.probe_codes(&probe).await.unwrap(),
            whole.columns,
            "{tag}: probe_codes unwindowed"
        );
        let windows = windows(rows.len(), k as u64);
        let mut walks = Vec::with_capacity(windows.len());
        for &(offset, limit) in &windows {
            let what = format!("{tag}: window {offset}, {limit:?}");
            let cut = &rows[window_range(rows.len(), offset, limit)];
            let window = probe.clone().window(offset, limit);
            assert_eq!(
                store.count_probe(&window).await.unwrap(),
                cut.len(),
                "{what}: count_probe"
            );
            let mut rec = Recorder::start();
            let read = store.probe_codes(&window).await.unwrap();
            walks.push(walk_events(&rec.take()));
            drop(rec);
            let read: Vec<Vec<TermCode>> = code_rows::<4>(&read)
                .iter()
                .map(|row| row.to_vec())
                .collect();
            assert_eq!(read, cut, "{what}: probe_codes");
        }
        for batch in BATCHES {
            let unwindowed = chunk_rows(store, &probe, &QuadColumn::ALL, batch).await;
            assert_eq!(
                unwindowed.concat(),
                rows,
                "{tag}: streamed unwindowed at batch {batch}"
            );
            for (&(offset, limit), walk) in windows.iter().zip(&walks) {
                let columns = &subsets[turn % subsets.len()];
                turn += 1;
                let what = format!("{tag}: window {offset}, {limit:?} of {columns:?} at {batch}");
                let window = probe.clone().window(offset, limit);
                let mut rec = Recorder::start();
                let got = chunk_rows(store, &window, columns, batch).await;
                let streamed = walk_events(&rec.take());
                drop(rec);
                let range = window_range(rows.len(), offset, limit);
                let want: Vec<Vec<TermCode>> = rows[range]
                    .iter()
                    .map(|row| projected(row, columns))
                    .collect();
                assert_eq!(got.concat(), want, "{what}: the window's rows");
                assert!(filled(&got, batch), "{what}: filled chunks");
                assert_eq!(&streamed, walk, "{what}: the walk of probe_codes");
            }
        }
    }
}

/// [`check_windows`] under the copy index, built in memory, read into
/// memory and on file: a position bound alone, or a pair without the graph,
/// is an exact prefix of the quad table or a copy table, read as a range of
/// rows; a pair with the graph is its other position's prefix, checked at
/// the graph.
#[tokio::test]
async fn copy_index_windows_cut_the_whole_answer() {
    if !locate_enabled() {
        return;
    }
    let quads = window_quads();
    let copy = IndexConfig::Copy.types();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, copy).await;
    for (residency, store) in &stores {
        check_windows(&format!("copy, {residency}"), store).await;
    }
}

/// [`check_windows`] under the reference index, built in memory, read into
/// memory and on file, and on a file of seven-row leaves, where runs cross
/// leaves: a pattern binding the subject reads the quad table's run, exact
/// or checked at its other position; any other reads its predicate's or
/// object's run of the reference index, which lists quad-table rows by row
/// id, its other position checked at them.
#[tokio::test]
async fn reference_windows_cut_the_whole_answer() {
    if !locate_enabled() {
        return;
    }
    let quads = window_quads();
    let reference = IndexConfig::Reference.types();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, reference).await;
    for (residency, store) in &stores {
        check_windows(&format!("reference, {residency}"), store).await;
    }
    let (_dir, path) = write_chunked_reference_store_file(&quads, 7).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    check_windows("reference, seven-row leaves on file", &store).await;
}

/// A stream of a run with no check left reads only its window's rows: a
/// predicate's run of 84 rows (a range of `posg`'s rows under the copy
/// index, `ref-p`'s rows listed by row id under the reference index),
/// streamed 5 rows a chunk, reads rows 42 to 51 for the window of those
/// rows, in one block, and no row for a window past its end. Checked at a
/// graph, the run is read from its first row: all of it, in one block, for
/// a window past its last match.
#[tokio::test]
async fn an_unchecked_run_streams_only_its_window() {
    if !locate_enabled() {
        return;
    }
    let quads = window_quads();
    for index in [IndexConfig::Copy, IndexConfig::Reference] {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, index.types()).await;
        for (residency, store) in &stores {
            let tag = format!("{}, {residency}", index.name());
            let row = row_list(store).await[0];
            let predicate = CodePattern::new(None, Some(row[1]), None, None);
            let in_graph = CodePattern::new(None, Some(row[1]), None, Some(row[3]));
            for (pattern, offset, limit, read) in [
                (predicate, 42, Some(10), vec![10]),
                (predicate, 84, None, Vec::new()),
                (in_graph, 28, None, vec![84]),
            ] {
                let what = format!("{tag} {pattern:?}: window {offset}, {limit:?}");
                let whole = store.probe_codes(&Probe::from(pattern)).await.unwrap();
                let rows: Vec<Vec<TermCode>> = code_rows::<4>(&whole)
                    .iter()
                    .map(|row| row.to_vec())
                    .collect();
                let window = Probe::from(pattern).window(offset, limit);
                let rec = Recorder::start();
                let got = chunk_rows(store, &window, &QuadColumn::ALL, 5).await;
                let blocks = rec.picked(|event| match event {
                    Event::LocatedBlock(block) => Some(*block),
                    _ => None,
                });
                drop(rec);
                let range = window_range(rows.len(), offset, limit);
                assert_eq!(got.concat(), rows[range], "{what}: the rows");
                assert_eq!(blocks, read, "{what}: the blocks read");
            }
        }
    }
}

/// The rows of each predicate's run [`checked_by_id_quads`] builds.
const WALKED_ROWS: usize = 6_000;

/// Whether row `j` of predicate `k`'s run in [`checked_by_id_quads`] holds
/// the checked object: every second row from the run's first (`k` 0), from
/// row 300, past a 64-row first piece (1), from row 4,500, past a 4,096-row
/// first block (2), six rows 997 apart (3), or none (4).
fn holds_checked(k: usize, j: usize) -> bool {
    match k {
        0 => j.is_multiple_of(2),
        1 => j >= 300 && j.is_multiple_of(2),
        2 => j >= 4_500 && j.is_multiple_of(2),
        3 => j % 997 == 500,
        _ => false,
    }
}

/// Five predicates' runs of [`WALKED_ROWS`] rows, `s{k}_{j} p{k}` for `k`
/// below 5, each row's object `"o"` where [`holds_checked`] says and `"x"`
/// elsewhere, and 1,000 rows `f{i} q "o"`: under the reference index, `? p{k}
/// "o" ?` walks `p{k}`'s run, shorter than `"o"`'s (7,606 rows), in subject
/// order, and checks each row's object by row id.
fn checked_by_id_quads() -> Vec<Quad> {
    let mut quads = Vec::new();
    for k in 0..5 {
        for j in 0..WALKED_ROWS {
            let object = if holds_checked(k, j) { "o" } else { "x" };
            quads.push(make_quad(
                &format!("http://example.org/s{k}_{j:05}"),
                &format!("http://example.org/p{k}"),
                object,
                GraphName::DefaultGraph,
            ));
        }
    }
    for i in 0..1_000 {
        quads.push(make_quad(
            &format!("http://example.org/f{i:04}"),
            "http://example.org/q",
            "o",
            GraphName::DefaultGraph,
        ));
    }
    quads
}

/// The codes of `p{k}` and `"o"` of [`checked_by_id_quads`] on `store`:
/// `? p{k} "o" ?` is the pattern of predicate `k`'s run.
async fn checked_by_id_codes(store: &VortexRdfStore, k: usize) -> (TermCode, TermCode) {
    let dict = store.dict_reader().unwrap();
    let predicate = format!("<http://example.org/p{k}>");
    let p = dict.encode(&predicate).await.unwrap().unwrap();
    let o = dict.encode("\"o\"").await.unwrap().unwrap();
    (p, o)
}

/// A window with a limit over a run whose rows are checked by row id, each
/// a read of the quad table at its id, starts its walk with the rows it
/// reaches rounded up to a power of two, 64 at least, and reads four times
/// as many each next block up to 4,096, then twice as many: a window its
/// first rows fill reads few of them, one the run never fills reads it all
/// in a few more blocks. A read of every match (a count with no limit)
/// reads 4,096 rows first, as does a window reaching that far. A stream of
/// the window, at 25 rows a chunk and at 8,192, reads the same blocks.
/// Built in memory, read into memory and on file.
#[tokio::test]
async fn a_limited_window_of_a_run_checked_by_id_starts_small() {
    if !locate_enabled() {
        return;
    }
    let quads = checked_by_id_quads();
    let reference = IndexConfig::Reference.types();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, reference).await;
    for (residency, store) in &stores {
        // Run 0 holds its matches on every second row from its first, run 2
        // from row 4,500 on, run 4 none.
        for (k, offset, limit, count, blocks) in [
            (0, 0, Some(1), true, vec![64]),
            (0, 0, Some(10), false, vec![64]),
            (0, 100, Some(10), false, vec![128, 512]),
            (0, 0, Some(5_000), true, vec![4_096, 1_904]),
            (0, 0, None, true, vec![4_096, 1_904]),
            (2, 0, Some(1), false, vec![64, 256, 1_024, 4_096]),
            (4, 0, Some(1), true, vec![64, 256, 1_024, 4_096, 560]),
        ] {
            let (p, o) = checked_by_id_codes(store, k).await;
            let pattern = CodePattern::new(None, Some(p), Some(o), None);
            let what = format!("{residency}: run {k}, window {offset}, {limit:?}, count {count}");
            let window = Probe::from(pattern).window(offset, limit);
            let rec = Recorder::start();
            let rows = match count {
                true => store.count_probe(&window).await.unwrap(),
                false => code_rows::<4>(&store.probe_codes(&window).await.unwrap()).len(),
            };
            let read = rec.picked(|event| match event {
                Event::LocatedBlock(block) => Some(*block),
                _ => None,
            });
            let checked = rec.rows(|event| match event {
                Event::CheckTaken { slot: 2, rows } => Some(*rows),
                _ => None,
            });
            assert_eq!(rec.count(&Event::ProbeLocated), 1, "{what}: located");
            drop(rec);
            let matches = (0..WALKED_ROWS).filter(|&j| holds_checked(k, j)).count();
            let want = window_range(matches, offset, limit).len();
            assert_eq!(rows, want, "{what}: the window's rows");
            assert_eq!(read, blocks, "{what}: the blocks read");
            assert!(
                checked <= blocks.iter().sum::<u64>(),
                "{what}: {checked} rows checked, past the blocks read"
            );
            for batch in [25, 8_192] {
                let rec = Recorder::start();
                let streamed = chunk_rows(store, &window, &QuadColumn::ALL, batch).await;
                let read = rec.picked(|event| match event {
                    Event::LocatedBlock(block) => Some(*block),
                    _ => None,
                });
                drop(rec);
                assert_eq!(streamed.concat().len(), want, "{what}: streamed at {batch}");
                assert_eq!(read, blocks, "{what}: the blocks streamed at {batch}");
            }
        }
    }
}

/// A stream pulled once and dropped reads only the blocks its first chunk
/// needed: unwindowed at 25 rows a chunk, run 0 of [`checked_by_id_quads`]
/// (a match on every second row) reads its first 4,096-row block and hands
/// out 25 of its matches; run 3 (six matches 997 rows apart) reads the same
/// block and hands out the four matches it holds, short of a chunk, rather
/// than read the rest of the run for 25 it never holds. Built in memory,
/// read into memory and on file.
#[tokio::test]
async fn a_stream_pulled_once_reads_only_its_first_chunk_s_blocks() {
    if !locate_enabled() {
        return;
    }
    let quads = checked_by_id_quads();
    let reference = IndexConfig::Reference.types();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, reference).await;
    for (residency, store) in &stores {
        for (k, rows) in [(0, 25), (3, 4)] {
            let (p, o) = checked_by_id_codes(store, k).await;
            let pattern = CodePattern::new(None, Some(p), Some(o), None);
            let what = format!("{residency}: run {k}");
            let rec = Recorder::start();
            let mut stream = store
                .probe_code_chunks(&Probe::from(pattern), &QuadColumn::ALL, 25)
                .await
                .unwrap();
            let first = stream.try_next().await.unwrap().expect("a first chunk");
            drop(stream);
            let read = rec.picked(|event| match event {
                Event::LocatedBlock(block) => Some(*block),
                _ => None,
            });
            drop(rec);
            assert_eq!(first[0].len(), rows, "{what}: the first chunk's rows");
            assert_eq!(read, vec![4_096], "{what}: the blocks read");
        }
    }
}

/// A stream's chunk of more rows than a point read takes is read through
/// the leaves' probes still, where a read of the same rows at once takes
/// them by Vortex: run 0 of
/// [`checked_by_id_quads`] (3,000 matches, on every second row) streamed at
/// 8,192 rows a chunk is one chunk of all 3,000, and on file none of its
/// free columns (`s` and `g`, 3,000 rows a read) is taken, where
/// `probe_codes` of the run takes both; the checks' reads, a block's rows
/// each, are of other sizes. In memory neither read takes. Built in memory,
/// read into memory and on file.
#[tokio::test]
async fn a_chunk_past_the_point_cap_is_read_through_the_probes() {
    if !locate_enabled() {
        return;
    }
    let quads = checked_by_id_quads();
    let reference = IndexConfig::Reference.types();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, reference).await;
    let taken = |rec: &Recorder| {
        rec.picked(|event| match event {
            Event::LocatedIdsTaken(3_000) => Some(3_000),
            _ => None,
        })
        .len()
    };
    for (residency, store) in &stores {
        let (p, o) = checked_by_id_codes(store, 0).await;
        let probe = Probe::from(CodePattern::new(None, Some(p), Some(o), None));
        let rec = Recorder::start();
        let chunks = chunk_rows(store, &probe, &QuadColumn::ALL, 8_192).await;
        let streamed = taken(&rec);
        drop(rec);
        let rec = Recorder::start();
        let whole = store.probe_codes(&probe).await.unwrap();
        let read = taken(&rec);
        drop(rec);
        let rows: Vec<Vec<TermCode>> = code_rows::<4>(&whole)
            .iter()
            .map(|row| row.to_vec())
            .collect();
        assert_eq!(rows.len(), 3_000, "{residency}: the run's matches");
        assert_eq!(chunks.len(), 1, "{residency}: one chunk");
        assert_eq!(chunks.concat(), rows, "{residency}: the chunk's rows");
        let want = if *residency == "on file" { 2 } else { 0 };
        assert_eq!(read, want, "{residency}: the whole read's takes");
        assert_eq!(streamed, 0, "{residency}: the chunk's takes");
    }
}

/// The windows and capped counts of the runs [`checked_by_id_quads`]
/// builds, whose matches sit in a 64-row first piece, past it, past a
/// 4,096-row first block, sparsely or nowhere, cut the run's whole answer:
/// offsets and limits on both sides of a piece's and a block's edge, with
/// and without a keep of every third subject of the run, tested on its rows
/// as its blocks are read. A window's walk reads blocks of other sizes,
/// never other rows. Built in memory, read into memory and on file.
#[tokio::test]
async fn limited_windows_of_a_run_checked_by_id_cut_its_whole_answer() {
    if !locate_enabled() {
        return;
    }
    let quads = checked_by_id_quads();
    let reference = IndexConfig::Reference.types();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, reference).await;
    for (residency, store) in &stores {
        for k in 0..5 {
            let (p, o) = checked_by_id_codes(store, k).await;
            let pattern = CodePattern::new(None, Some(p), Some(o), None);
            let run = CodePattern::new(None, Some(p), None, None);
            let subjects = store.probe_codes(&Probe::from(run)).await.unwrap();
            let every_third = Keep::set(subjects[0].iter().step_by(3).copied());
            for keep in [None, Some(every_third)] {
                let tag = format!("{residency}: run {k}, keep {}", keep.is_some());
                let mut probe = Probe::from(pattern);
                if let Some(keep) = keep {
                    probe = probe.keep(QuadColumn::S, keep);
                }
                let whole = store.probe_codes(&probe).await.unwrap();
                let rows: Vec<Vec<TermCode>> = code_rows::<4>(&whole)
                    .iter()
                    .map(|row| row.to_vec())
                    .collect();
                for offset in [0, 1, 63, 64, 300, 4_095, 4_096, 6_000] {
                    for limit in [Some(1), Some(10), Some(65), Some(1_000), Some(5_000), None] {
                        let what = format!("{tag}: window {offset}, {limit:?}");
                        let cut = &rows[window_range(rows.len(), offset, limit)];
                        let window = probe.clone().window(offset, limit);
                        let rec = Recorder::start();
                        assert_eq!(
                            store.count_probe(&window).await.unwrap(),
                            cut.len(),
                            "{what}: count_probe"
                        );
                        let read = store.probe_codes(&window).await.unwrap();
                        let read: Vec<Vec<TermCode>> = code_rows::<4>(&read)
                            .iter()
                            .map(|row| row.to_vec())
                            .collect();
                        assert_eq!(read, cut, "{what}: probe_codes");
                        assert_eq!(rec.count(&Event::ProbeLocated), 2, "{what}: located");
                    }
                }
            }
        }
    }
}
