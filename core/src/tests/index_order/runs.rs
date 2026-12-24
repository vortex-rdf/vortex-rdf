//! A served view whose rows lie in runs of its index, the runs a keep's
//! searches found, reads them run by run, each run whole through the
//! probes, not row by row at their positions: its one-shot reads, the
//! windows of its streams (which cut the runs), its quads, a window of it,
//! and a keep's pass over it. Runs too short to pay a probe call each are
//! read at their positions, each window or batch judging the runs it
//! touches. In memory, where the index component's columns are encoded,
//! and on file.

use super::*;

/// The runs and rows of each run-by-run read `rec` saw
/// ([`Event::ServedRunsRead`]), in order.
fn runs_read(rec: &Recorder) -> Vec<(usize, usize)> {
    rec.picked(|e| match e {
        Event::ServedRunsRead { runs, rows } => Some((*runs, *rows)),
        _ => None,
    })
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
/// run whole, in one read; its code chunks read each window's runs, the
/// windows cutting them, every row once.
#[tokio::test]
async fn a_searched_views_reads_take_its_runs_whole() {
    for (residency, _dir, store) in point_read_stores().await {
        let (kept, rows, runs) = searched_view(&store).await;
        assert!(runs > 1, "{residency}: several runs");
        assert_eq!(object_runs(&rows), runs, "{residency}: one run an object");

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
        let reads = runs_read(&rec);
        assert_eq!(
            reads.iter().map(|&(_, rows)| rows).sum::<usize>(),
            rows.len(),
            "{residency}: every row read once, run by run"
        );
        assert!(
            reads.iter().any(|&(runs, _)| runs > 1),
            "{residency}: a window across two runs reads both: {reads:?}"
        );

        let rec = Recorder::start();
        let (chunked, _) = collect_code_chunks(&kept, &[QuadColumn::O, QuadColumn::S], 100).await;
        let os: Vec<_> = rows.iter().map(|r| [r[2], r[0]]).collect();
        assert_eq!(chunked, os, "{residency}: two columns' chunks");
        assert_eq!(
            runs_read(&rec).iter().map(|&(_, rows)| rows).sum::<usize>(),
            rows.len(),
            "{residency}: two columns read run by run"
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
            [(object_runs(cut), cut.len())],
            "{residency}: the window's runs, cut to it"
        );
    }
}

/// A searched view whose runs are short, an object's few rows each, reads
/// their rows at their positions, as kept rows are: its one-shot read, its
/// code chunks and its quads, every row once, none run by run.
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
        assert_eq!(runs_read(&rec), [], "{residency}: no run read whole");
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
            "{residency}: every row read once, run by run"
        );
        assert_eq!(row_list(&passed).await, expected, "{residency}: the rows");
    }
}
