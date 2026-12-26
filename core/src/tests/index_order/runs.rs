//! A served view whose rows lie in runs of its index, the runs a keep's
//! searches found, hands them to the probes as runs, not row by row at
//! their positions: its one-shot reads, the windows of its streams (which
//! cut the runs), its quads, a window of it, and a keep's pass over it.
//! The tests count the runs of at least [`WHOLE_RUN_MIN_ROWS`] rows each
//! read hands over, as it cuts them ([`Event::ServedRunsRead`]): those the
//! probes read whole, where they read the shorter ones between them at
//! their rows, a stretch of them in one batched read (encoded-search's own
//! tests pin how they read them). Where no probe reads the index's
//! columns, a take or a scan reads them at their positions. In memory,
//! where the index component's columns are encoded, and on file.

use vortex_rdf_encoded_search::WHOLE_RUN_MIN_ROWS;

use super::*;
use crate::store::test_hooks::ForcedPointReadsDecline;

/// The runs of at least [`WHOLE_RUN_MIN_ROWS`] rows and their rows, of
/// each read `rec` saw hand any to the probes ([`Event::ServedRunsRead`]),
/// in order.
fn runs_read(rec: &Recorder) -> Vec<(usize, usize)> {
    rec.picked(|e| match e {
        Event::ServedRunsRead { runs, rows } => Some((*runs, *rows)),
        _ => None,
    })
}

/// What [`runs_read`] lists for reads of `rows` (in the index's order)
/// window by window, each window the next `sizes` rows: the pieces of its
/// objects' runs a window holds of at least [`WHOLE_RUN_MIN_ROWS`] rows,
/// and their rows, for each window that holds any.
fn whole_reads(rows: &[[TermCode; 4]], sizes: &[usize]) -> Vec<(usize, usize)> {
    let mut at = 0;
    (sizes.iter())
        .filter_map(|&size| {
            let window = &rows[at..at + size];
            at += size;
            let whole: Vec<usize> = (window.chunk_by(|a, b| a[2] == b[2]))
                .map(<[_]>::len)
                .filter(|&len| len >= WHOLE_RUN_MIN_ROWS)
                .collect();
            (!whole.is_empty()).then(|| (whole.len(), whole.iter().sum()))
        })
        .collect()
}

/// The by-copy stores whose served reads take the index's own columns, each
/// beside its name: read into memory and read off its file
/// ([`served_stores`] but the one built in memory, whose reads gather the
/// base at the view's ids).
async fn point_read_stores() -> Vec<(&'static str, Option<tempfile::TempDir>, VortexRdfStore)> {
    let mut stores = served_stores().await;
    stores.retain(|(residency, ..)| *residency != "built in memory");
    stores
}

/// `?p2??` kept to every third of its objects, which `index:posg` sorts the
/// run by: the runs the keep's searches found, one an object, beside the
/// rows brute force keeps, in the index's order, and how many objects.
async fn searched_view(store: &VortexRdfStore) -> (VortexRdfStore, Vec<[TermCode; 4]>, usize) {
    let (p, want) = p2_view(store).await;
    let objects: Vec<TermCode> = objects_of(&want).into_iter().step_by(3).collect();
    let keep = Keep::set(objects.iter().copied());
    let kept = p.keep(QuadColumn::O, &keep).await.unwrap();
    let rows: Vec<_> = want.into_iter().filter(|r| keep.admits(r[2])).collect();
    (kept, rows, objects.len())
}

/// How many runs of objects `rows` (in the index's order) fall in.
fn object_runs(rows: &[[TermCode; 4]]) -> usize {
    rows.chunk_by(|a, b| a[2] == b[2]).count()
}

/// A searched view's one-shot read, its quads and a window of it read each
/// run whole, in one read; its code chunks read the runs each window
/// holds as the window cuts them, a piece of at least
/// [`WHOLE_RUN_MIN_ROWS`] rows whole and a shorter one at its rows.
#[tokio::test]
async fn a_searched_views_reads_take_its_runs_whole() {
    for (residency, _dir, store) in point_read_stores().await {
        let (kept, rows, runs) = searched_view(&store).await;
        assert!(runs > 1, "{residency}: several runs");
        assert_eq!(object_runs(&rows), runs, "{residency}: one run an object");
        assert_eq!(
            whole_reads(&rows, &[rows.len()]),
            [(runs, rows.len())],
            "{residency}: runs long enough to read whole"
        );

        let rec = Recorder::start();
        assert_eq!(row_list(&kept).await, rows, "{residency}: the rows");
        assert_eq!(
            runs_read(&rec),
            [(runs, rows.len())],
            "{residency}: one read of every run"
        );

        let rec = Recorder::start();
        let (chunked, sizes) = collect_code_chunks(&kept, &QuadColumn::ALL, 64).await;
        assert_eq!(chunked, rows, "{residency}: the chunks' rows");
        assert!(sizes.len() > runs, "{residency}: windows cut the runs");
        let whole = whole_reads(&rows, &sizes);
        assert!(
            whole.iter().map(|&(_, rows)| rows).sum::<usize>() < rows.len(),
            "{residency}: a window across two runs cuts both short"
        );
        assert_eq!(
            runs_read(&rec),
            whole,
            "{residency}: each window's long pieces read whole"
        );

        let rec = Recorder::start();
        let (chunked, sizes) =
            collect_code_chunks(&kept, &[QuadColumn::O, QuadColumn::S], 100).await;
        let os: Vec<_> = rows.iter().map(|r| [r[2], r[0]]).collect();
        assert_eq!(chunked, os, "{residency}: two columns' chunks");
        assert_eq!(
            runs_read(&rec),
            whole_reads(&rows, &sizes),
            "{residency}: two columns' long pieces read whole"
        );

        let rec = Recorder::start();
        let quads = kept.quads_vec().await.unwrap();
        assert_eq!(quads.len(), rows.len(), "{residency}: the quads");
        assert_eq!(
            runs_read(&rec),
            [(runs, rows.len())],
            "{residency}: the quads' read"
        );

        let window = kept.window(100, 400).await.unwrap();
        let cut = &rows[100..500];
        let rec = Recorder::start();
        assert_eq!(row_list(&window).await, cut, "{residency}: a window");
        assert_eq!(
            runs_read(&rec),
            whole_reads(cut, &[cut.len()]),
            "{residency}: the window's runs, cut to it"
        );
    }
}

/// A searched view whose runs are short, an object's few rows each, reads
/// their rows at their positions, a stretch of runs in one batched read:
/// its one-shot read, its code chunks and its quads, every row once, none
/// whole.
#[tokio::test]
async fn a_searched_views_short_runs_read_at_their_positions() {
    // Four rows an object of `p0`'s 500.
    let quads = modular_quads(4_000, 2, 1_000);
    let (_dir, path) = write_store_file(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let stores = [
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
    ];
    for (residency, store) in stores {
        let p = matched_view(&store, None, Some(&iri("p0")), None, None).await;
        let want = posg(base_ordered_codes(&p).await);
        let keep = Keep::set(objects_of(&want).into_iter().step_by(25));
        let rec = Recorder::start();
        let kept = p.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::ServedKeepSearched(_))),
            1,
            "{residency}: the keep searched"
        );
        let rows: Vec<_> = want.into_iter().filter(|r| keep.admits(r[2])).collect();
        assert_eq!(
            (object_runs(&rows), rows.len()),
            (20, 80),
            "{residency}: the runs"
        );

        let rec = Recorder::start();
        assert_eq!(row_list(&kept).await, rows, "{residency}: the rows");
        let (chunked, _) = collect_code_chunks(&kept, &QuadColumn::ALL, 64).await;
        assert_eq!(chunked, rows, "{residency}: the chunks' rows");
        assert_eq!(
            kept.quads_vec().await.unwrap().len(),
            rows.len(),
            "{residency}: the quads"
        );
        assert_eq!(
            runs_read(&rec),
            [],
            "{residency}: no run of the fewest rows handed over"
        );
    }
}

/// A searched view whose runs mix lengths, one object's 600 rows beside
/// 15 of 6 rows, reads the long run whole and the short ones at their
/// rows, in one read: each run judged by its own rows, not their average,
/// which would read the long one at its rows too.
#[tokio::test]
async fn a_searched_views_long_run_reads_whole_beside_short_ones() {
    // `p0`'s first 600 subjects share an object; the rest hold 6 rows to
    // each of 300 more.
    let quads = (0..2_400)
        .map(|i| {
            let object = match i {
                0..600 => "the long run".to_owned(),
                _ => format!("object {}", i % 300),
            };
            make_quad(
                &format!("http://example.org/s{i:04}"),
                "http://example.org/p0",
                &object,
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let (_dir, path) = write_store_file(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let stores = [
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
    ];
    for (residency, store) in stores {
        let p = matched_view(&store, None, Some(&iri("p0")), None, None).await;
        let want = posg(base_ordered_codes(&p).await);
        // The long run's object, and every twentieth of the others.
        let objects = (want.chunk_by(|a, b| a[2] == b[2]).enumerate())
            .filter(|(n, run)| run.len() == 600 || n % 20 == 1)
            .map(|(_, run)| run[0][2]);
        let keep = Keep::set(objects);
        let rec = Recorder::start();
        let kept = p.keep(QuadColumn::O, &keep).await.unwrap();
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::ServedKeepSearched(_))),
            1,
            "{residency}: the keep searched"
        );
        let rows: Vec<_> = want.into_iter().filter(|r| keep.admits(r[2])).collect();
        assert_eq!(
            (object_runs(&rows), rows.len()),
            (16, 690),
            "{residency}: the runs"
        );

        let rec = Recorder::start();
        assert_eq!(row_list(&kept).await, rows, "{residency}: the rows");
        assert_eq!(
            runs_read(&rec),
            [(1, 600)],
            "{residency}: the long run read whole"
        );
        let rec = Recorder::start();
        assert_eq!(
            kept.quads_vec().await.unwrap().len(),
            rows.len(),
            "{residency}: the quads"
        );
        assert_eq!(runs_read(&rec), [(1, 600)], "{residency}: the quads' read");
    }
}

/// A searched view whose index's columns no probe reads, as where a chunk
/// of them has none, reads its runs all the same: a take at their
/// positions in memory, a scan at their row indices on file, none through
/// the probes.
#[tokio::test]
async fn a_searched_views_runs_read_where_no_probe_reads_them() {
    for (residency, _dir, store) in point_read_stores().await {
        let (kept, rows, _) = searched_view(&store).await;
        let quads = kept.quads_vec().await.unwrap();
        let _declines = ForcedPointReadsDecline::set(true);

        let rec = Recorder::start();
        assert_eq!(row_list(&kept).await, rows, "{residency}: the rows");
        let (chunked, _) = collect_code_chunks(&kept, &QuadColumn::ALL, 64).await;
        assert_eq!(chunked, rows, "{residency}: the chunks' rows");
        assert_eq!(
            kept.quads_vec().await.unwrap(),
            quads,
            "{residency}: the quads"
        );
        assert_eq!(runs_read(&rec), [], "{residency}: none through the probes");
        let (taken, scanned) = (
            rec.count_where(|e| matches!(e, Event::ServedComponentChunk(_))),
            rec.count_where(|e| matches!(e, Event::ServedPositionsScanned(_))),
        );
        if residency == "on file" {
            assert!(scanned > 0, "{residency}: scans at the runs' rows");
        } else {
            assert!(taken > 0, "{residency}: takes at the runs' positions");
        }
    }
}

/// A keep's pass over a searched view reads the kept column run by run,
/// every row once, and keeps what brute force keeps, in the index's order.
#[tokio::test]
async fn a_pass_over_searched_runs_reads_them_whole() {
    for (residency, _dir, store) in point_read_stores().await {
        let (kept, rows, _) = searched_view(&store).await;
        let subjects: std::collections::BTreeSet<TermCode> = rows.iter().map(|r| r[0]).collect();
        // Every other subject: more than a location of them costs less than
        // testing the rows.
        let half = Keep::set(subjects.into_iter().step_by(2));
        let expected: Vec<_> = rows.iter().copied().filter(|r| half.admits(r[0])).collect();
        let rec = Recorder::start();
        let passed = kept.keep(QuadColumn::S, &half).await.unwrap();
        assert_eq!(passed.size().await.unwrap(), expected.len(), "{residency}");
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::ServedKeepPass(_))),
            1,
            "{residency}: a pass"
        );
        assert_eq!(
            runs_read(&rec).iter().map(|&(_, rows)| rows).sum::<usize>(),
            rows.len(),
            "{residency}: every row handed over once, in runs of the fewest rows"
        );
        assert_eq!(row_list(&passed).await, expected, "{residency}: the rows");
    }
}

/// The code chunks of a searched view, and of the rows a pass kept of it,
/// read off the copy, a batch at a time, only the columns asked that the
/// view's terms leave free, as a point-sized run's do: the subject alone
/// for the subject, no column for the predicate `?p2??` pins (each row its
/// code), and the subject once for the subject asked twice.
#[tokio::test]
async fn kept_runs_and_rows_read_only_the_unpinned_codes_asked() {
    let codes_read = |rec: &Recorder| {
        rec.picked(|e| match e {
            Event::ServedCodesRead(columns) => Some(columns.clone()),
            _ => None,
        })
    };
    for (residency, _dir, store) in point_read_stores().await {
        let (runs, run_rows, _) = searched_view(&store).await;
        let subjects: std::collections::BTreeSet<TermCode> =
            run_rows.iter().map(|r| r[0]).collect();
        let half = Keep::set(subjects.into_iter().step_by(2));
        let passed_rows: Vec<_> = (run_rows.iter().copied())
            .filter(|r| half.admits(r[0]))
            .collect();
        // The first read runs the pass, and the view keeps what it kept.
        let rec = Recorder::start();
        let passed = runs.keep(QuadColumn::S, &half).await.unwrap();
        assert_eq!(row_list(&passed).await, passed_rows, "{residency}: kept");
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::ServedKeepPass(_))),
            1,
            "{residency}: a pass keeps rows"
        );
        for (shape, view, want) in [
            ("searched runs", runs, run_rows),
            ("kept rows", passed, passed_rows),
        ] {
            let tag = format!("{residency}, {shape}");
            let batches = want.len().div_ceil(100);
            assert!(batches > 1, "{tag}: several batches");
            let rec = Recorder::start();
            let (rows, _) = collect_code_chunks(&view, &[QuadColumn::S], 100).await;
            let s: Vec<[TermCode; 1]> = want.iter().map(|r| [r[0]]).collect();
            assert_eq!(rows, s, "{tag}: the subjects");
            assert_eq!(
                codes_read(&rec),
                vec![vec!["s"]; batches],
                "{tag}: the subject read alone"
            );
            let rec = Recorder::start();
            let (rows, _) = collect_code_chunks(&view, &[QuadColumn::P], 100).await;
            let p: Vec<[TermCode; 1]> = want.iter().map(|r| [r[1]]).collect();
            assert_eq!(rows, p, "{tag}: the pinned predicate");
            assert_eq!(
                codes_read(&rec),
                vec![Vec::<&str>::new(); batches],
                "{tag}: no column read for the pinned predicate"
            );
            let rec = Recorder::start();
            let (rows, _) = collect_code_chunks(&view, &[QuadColumn::S, QuadColumn::S], 100).await;
            let ss: Vec<[TermCode; 2]> = want.iter().map(|r| [r[0], r[0]]).collect();
            assert_eq!(rows, ss, "{tag}: the subject twice");
            assert_eq!(
                codes_read(&rec),
                vec![vec!["s"]; batches],
                "{tag}: the subject read once"
            );
        }
    }
}

/// Point reads off the index's columns fill memory never allocated zeroed,
/// read into memory and off the file: the runs a probe's keep finds, a
/// searched view's runs and a view's one run, each run's codes appended to
/// its columns as the probes read them ([`SortedProbe::extend_runs`],
/// [`SortedProbe::extend_into`]).
///
/// [`SortedProbe::extend_into`]: vortex_rdf_encoded_search::SortedProbe::extend_into
/// [`SortedProbe::extend_runs`]: vortex_rdf_encoded_search::SortedProbe::extend_runs
#[test]
fn point_reads_fill_memory_never_zeroed() {
    use crate::tests::heap::{current_thread_runtime, peak_growth, zeroed_allocations};

    let runtime = current_thread_runtime();
    // The rows a read returns and how many buffers it asked zeroed, on its
    // second run: the first resolves the probes its columns keep. A third
    // run shows the meter sees the read's buffers, its rows' codes at least.
    let metered = |read: &dyn Fn() -> usize| {
        read();
        let (rows, zeroed) = zeroed_allocations(read);
        let (_, grown) = peak_growth(read);
        assert!(grown >= rows * 8, "{grown} bytes held for {rows} rows");
        (rows, zeroed)
    };
    let gathered =
        |view: &VortexRdfStore| runtime.block_on(view.code_columns_gathered()).unwrap()[0].len();
    for (residency, _dir, store) in runtime.block_on(point_read_stores()) {
        let (p, all) = runtime.block_on(p2_view(&store));
        let (kept, rows, _) = runtime.block_on(searched_view(&store));
        let mut probe = Probe::from(CodePattern::new(None, Some(rows[0][1]), None, None));
        probe.keeps = vec![(QuadColumn::O, Keep::set(objects_of(&rows)))];
        let runs = metered(&|| runtime.block_on(store.probe_codes(&probe)).unwrap()[0].len());
        assert_eq!(runs, (rows.len(), 0), "{residency}: a probe's kept runs");
        let viewed = metered(&|| gathered(&kept));
        assert_eq!(viewed, (rows.len(), 0), "{residency}: a view's runs");
        // A view of one object's run reads it as one range.
        let object = all[0][2];
        let one = runtime
            .block_on(p.keep(QuadColumn::O, &Keep::set([object])))
            .unwrap();
        let run = all.iter().filter(|row| row[2] == object).count();
        assert_eq!(
            metered(&|| gathered(&one)),
            (run, 0),
            "{residency}: a view's one run"
        );
    }
}
