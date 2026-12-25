//! A view's keep that only a pass over its rows answers: on an unindexed
//! store, a keep on any column but a sorted run's. Every read of a kept view
//! gives the rows of the unkept view that the keeps admit, in its order,
//! whatever the keeps, their order, the base view and the residency.

use std::num::NonZeroUsize;

use oxrdfio::RdfFormat;

use super::kept_passes::{
    ROWS, SPLIT_ROWS, consumed_ranges, kept_quads, kept_stores, pieces_and_parts,
};
use super::*;
use crate::zone_stats::zone_map::ZONE_ROWS;
use crate::{CodePattern, Keep, Probe, QuadColumn, QuadRows};

/// The keep cases over rows `all`, in base order, each beside its name: a
/// sparse object, dense objects, two passes, a subject range beside the
/// dense objects in either order (a lookup beside a pass), and a keep
/// admitting no row.
fn view_keep_cases(all: &[[TermCode; 4]]) -> Vec<(&'static str, Vec<(QuadColumn, Keep)>)> {
    let sparse = (QuadColumn::O, Keep::set([all[7][2]]));
    let dense = dense_keep(all);
    let graphs = (QuadColumn::G, Keep::range(0..TermCode::MAX));
    let subjects = (QuadColumn::S, Keep::range(all[100][0]..all[20_000][0]));
    let none = (QuadColumn::O, Keep::set([TermCode::MAX - 1]));
    vec![
        ("a sparse object", vec![sparse]),
        ("dense objects", vec![dense.clone()]),
        ("two passes", vec![dense.clone(), graphs]),
        (
            "subjects, then objects",
            vec![subjects.clone(), dense.clone()],
        ),
        ("objects, then subjects", vec![dense, subjects]),
        ("no row", vec![none]),
    ]
}

/// The keep of rows `all` to their dense objects: the objects of the second
/// and third rows, which two rows in fifty hold.
fn dense_keep(all: &[[TermCode; 4]]) -> (QuadColumn, Keep) {
    (QuadColumn::O, Keep::set([all[1][2], all[2][2]]))
}

/// `store`'s base views beside their names: every row, and `p0`'s rows (in
/// memory a compare left pending, on file a pending filter), matched afresh
/// so nothing is compared or evaluated yet.
async fn base_views(store: &VortexRdfStore) -> Vec<(&'static str, VortexRdfStore)> {
    vec![
        ("every row", store.clone()),
        (
            "p0",
            matched_view(store, None, Some(&iri("p0")), None, None).await,
        ),
    ]
}

/// `base` kept by `keeps`, in order: a view no read has touched.
async fn fresh_kept(base: &VortexRdfStore, keeps: &[(QuadColumn, Keep)]) -> VortexRdfStore {
    base.keep_many(keeps).await.unwrap()
}

/// The rows of code chunks, each chunk's columns in `(s, p, o, g)` order,
/// in order.
fn chunked_code_rows(chunks: &[Vec<vortex_buffer::Buffer<TermCode>>]) -> Vec<[TermCode; 4]> {
    chunks
        .iter()
        .flat_map(|chunk| code_rows::<4>(chunk))
        .collect()
}

/// Every read of a kept view gives the rows the keeps admit of the unkept
/// view, in its order: its codes whole and in chunks, its row chunks'
/// count, its quads decoded whole, streamed and in chunks, a match, a
/// containment test, its partitions, a further keep, a probe's reads of it,
/// a located run, its serialized bytes and its N-Quads export. Each read is
/// a fresh kept view's first, in every residency, over every row and over a
/// pattern's rows, for keeps answered by a pass, by a lookup beside one, or
/// admitting no row.
#[tokio::test]
async fn every_read_of_a_kept_view_is_the_kept_rows() {
    let (_dir, stores) = kept_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let p0 = all[0][1];
        let expected_bases = base_views(store).await;
        let bases = base_views(store).await;
        for ((base_name, base), (_, expected_base)) in bases.into_iter().zip(expected_bases) {
            let base_rows = row_list(&expected_base).await;
            let base_quads = expected_base.quads_vec().await.unwrap();
            assert_eq!(
                base_rows.len(),
                base_quads.len(),
                "{residency}, {base_name}"
            );
            for (case, keeps) in view_keep_cases(&all) {
                let what = format!("{residency}, {base_name}, {case}");
                let admits = |row: &[TermCode; 4]| {
                    keeps
                        .iter()
                        .all(|(column, keep)| keep.admits(row[column.index()]))
                };
                let rows = admitted(&base_rows, &keeps);
                let quads: Vec<Quad> = base_quads
                    .iter()
                    .zip(&base_rows)
                    .filter(|(_, row)| admits(row))
                    .map(|(quad, _)| quad.clone())
                    .collect();
                let n = rows.len();

                // Codes, whole and in chunks.
                let kept = fresh_kept(&base, &keeps).await;
                assert_eq!(row_list(&kept).await, rows, "{what}: gathered codes");
                let kept = fresh_kept(&base, &keeps).await;
                assert_eq!(kept.size().await.unwrap(), n, "{what}: size");
                let chunks: Vec<_> = fresh_kept(&base, &keeps)
                    .await
                    .code_chunks(&QuadColumn::ALL, 1_000)
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                assert_eq!(chunked_code_rows(&chunks), rows, "{what}: code chunks");

                // A Dictionary view's row chunks hold its codes, which only
                // `code_chunks` decodes: they are counted here.
                let kept = fresh_kept(&base, &keeps).await;
                let row_chunk_rows: usize = collect_row_chunks(&kept, 1_000)
                    .await
                    .iter()
                    .map(|chunk| chunk.len())
                    .sum();
                assert_eq!(row_chunk_rows, n, "{what}: row chunks");

                // Quads, decoded whole, streamed and in chunks.
                let kept = fresh_kept(&base, &keeps).await;
                assert_eq!(kept.quads_vec().await.unwrap(), quads, "{what}: quads_vec");
                let kept = fresh_kept(&base, &keeps).await;
                let streamed: Vec<Quad> = kept.quads().try_collect().await.unwrap();
                assert_eq!(streamed, quads, "{what}: quads");
                let kept = fresh_kept(&base, &keeps).await;
                let shared: Vec<Quad> = kept
                    .shared_quads_vec()
                    .await
                    .unwrap()
                    .iter()
                    .map(|quad| quad.to_quad().unwrap())
                    .collect();
                assert_eq!(shared, quads, "{what}: shared_quads_vec");
                let kept = fresh_kept(&base, &keeps).await;
                let shared_chunks: Vec<Vec<Result<SharedQuad>>> =
                    kept.shared_quad_chunks().collect().await;
                let shared: Vec<Quad> = shared_chunks
                    .into_iter()
                    .flatten()
                    .map(|quad| quad.unwrap().to_quad().unwrap())
                    .collect();
                assert_eq!(shared, quads, "{what}: shared_quad_chunks");

                // A match and a containment test.
                if let Some(first) = quads.first() {
                    let kept = fresh_kept(&base, &keeps).await;
                    let matched = kept
                        .match_pattern(None, None, Some(&first.object), None)
                        .await
                        .unwrap();
                    let object_rows: Vec<_> = rows
                        .iter()
                        .filter(|row| row[2] == rows[0][2])
                        .copied()
                        .collect();
                    assert_eq!(row_list(&matched).await, object_rows, "{what}: a match");
                    let kept = fresh_kept(&base, &keeps).await;
                    assert!(kept.contains(first).await.unwrap(), "{what}: contains");
                }
                if let Some((outside, _)) = base_quads
                    .iter()
                    .zip(&base_rows)
                    .find(|(_, row)| !admits(row))
                {
                    let kept = fresh_kept(&base, &keeps).await;
                    assert!(
                        !kept.contains(outside).await.unwrap(),
                        "{what}: contains a quad not kept"
                    );
                }

                // Partitions, and a further keep.
                let kept = fresh_kept(&base, &keeps).await;
                let parts = kept.partitions(NonZeroUsize::MIN).await.unwrap();
                assert_eq!(parts.len(), 1, "{what}: one partition");
                assert_eq!(row_list(&parts[0]).await, rows, "{what}: one partition");
                let kept = fresh_kept(&base, &keeps).await;
                let parts = kept
                    .partitions(NonZeroUsize::new(3).unwrap())
                    .await
                    .unwrap();
                let mut joined = Vec::new();
                for part in &parts {
                    joined.extend(row_list(part).await);
                }
                assert_eq!(joined, rows, "{what}: three partitions");
                let p_keep = (QuadColumn::P, Keep::set([p0]));
                let kept = fresh_kept(&base, &keeps).await;
                let kept_again = kept.keep(p_keep.0, &p_keep.1).await.unwrap();
                assert_eq!(
                    row_list(&kept_again).await,
                    admitted(&rows, std::slice::from_ref(&p_keep)),
                    "{what}: a further keep"
                );

                // A probe's reads.
                let every = Probe::new(None, None, None, None);
                let kept = fresh_kept(&base, &keeps).await;
                let probed = kept.run_probe(&every).await.unwrap();
                assert_eq!(row_list(&probed).await, rows, "{what}: run_probe");
                let kept = fresh_kept(&base, &keeps).await;
                assert_eq!(
                    kept.count_probe(&every).await.unwrap(),
                    n,
                    "{what}: count_probe"
                );
                let kept = fresh_kept(&base, &keeps).await;
                let codes = kept.probe_codes(&every).await.unwrap();
                assert_eq!(code_rows::<4>(&codes), rows, "{what}: probe_codes");
                let kept = fresh_kept(&base, &keeps).await;
                match kept.probe_rows(&every).await.unwrap() {
                    QuadRows::Codes { columns, .. } => {
                        assert_eq!(code_rows::<4>(&columns), rows, "{what}: probe_rows")
                    }
                    QuadRows::Terms(_) => panic!("{what}: a Dictionary view's rows are codes"),
                }
                let kept = fresh_kept(&base, &keeps).await;
                let chunks: Vec<_> = kept
                    .probe_code_chunks(&every, &QuadColumn::ALL, 1_000)
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                assert_eq!(
                    chunked_code_rows(&chunks),
                    rows,
                    "{what}: probe_code_chunks"
                );
                let kept = fresh_kept(&base, &keeps).await;
                let row_chunks: Vec<QuadRows> = kept
                    .probe_row_chunks(&every, &QuadColumn::ALL, 1_000)
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                let chunk_columns: Vec<_> = row_chunks
                    .into_iter()
                    .map(|chunk| match chunk {
                        QuadRows::Codes { columns, .. } => columns,
                        QuadRows::Terms(_) => panic!("{what}: a Dictionary view's rows are codes"),
                    })
                    .collect();
                assert_eq!(
                    chunked_code_rows(&chunk_columns),
                    rows,
                    "{what}: probe_row_chunks"
                );
                let kept = fresh_kept(&base, &keeps).await;
                let windowed = kept
                    .probe_codes(&every.clone().window(3, Some(10)))
                    .await
                    .unwrap();
                assert_eq!(
                    code_rows::<4>(&windowed),
                    rows[3.min(n)..13.min(n)],
                    "{what}: a probe's window"
                );

                // A located run (a subject's, which the sorted base locates
                // over every row, but no kept view's rows), the serialized
                // bytes and the export.
                let kept = fresh_kept(&base, &keeps).await;
                let located = kept
                    .locate_codes(CodePattern::new(Some(all[0][0]), None, None, None), 0, None)
                    .await
                    .unwrap();
                assert!(located.is_none(), "{what}: locate_codes");
                let kept = fresh_kept(&base, &keeps).await;
                let bytes = kept.to_bytes().await.unwrap();
                let reopened = VortexRdfStore::from_bytes(&bytes).await.unwrap();
                assert_eq!(
                    reopened.quads_vec().await.unwrap(),
                    quads,
                    "{what}: to_bytes"
                );
                let mut out = Vec::new();
                crate::export_rdf(fresh_kept(&base, &keeps).await, &mut out, RdfFormat::NQuads)
                    .await
                    .unwrap();
                let parsed: Vec<Quad> = oxrdfio::RdfParser::from_format(RdfFormat::NQuads)
                    .for_reader(out.as_slice())
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(parsed, quads, "{what}: export");
            }
        }
    }
}

/// Whether `event` is work on a view's rows: a pass's part, piece or split,
/// a compare, a chunk stream.
fn reads_rows(event: &Event) -> bool {
    matches!(
        event,
        Event::KeepPassPart(_)
            | Event::KeepRowsProbed(_)
            | Event::KeepPieceDecoded
            | Event::SplitConsumed(_)
            | Event::ResidualPiece(_)
            | Event::ResidualCompared(_)
            | Event::ChunkStream
    )
}

/// A keep that only a pass answers waits on the view: nothing is read, and
/// the view's statistics bound its rows, a filter pending. Its first read
/// runs it, and its statistics are then exact.
#[tokio::test]
async fn a_keep_that_needs_a_pass_waits_and_reads_nothing() {
    let (_dir, stores) = kept_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let dense = dense_keep(&all);
        let expected_bases = base_views(store).await;
        let bases = base_views(store).await;
        for ((base_name, base), (_, expected_base)) in bases.into_iter().zip(expected_bases) {
            let what = format!("{residency}, {base_name}");
            let expected_rows = row_list(&expected_base).await;
            let n = admitted(&expected_rows, std::slice::from_ref(&dense)).len();
            let rec = Recorder::start();
            let kept = base.keep(dense.0, &dense.1).await.unwrap();
            assert_eq!(rec.count(&Event::KeepPending), 1, "{what}: waiting");
            assert_eq!(rec.count_where(reads_rows), 0, "{what}: nothing read");
            let stats = kept.view_statistics();
            assert!(stats.pending_filter, "{what}: a filter pending");
            assert_eq!(stats.rows.exact, None, "{what}: a bound");
            assert!(stats.rows.upper_bound >= n, "{what}: a bound of {n}");
            assert_eq!(kept.size().await.unwrap(), n, "{what}: size");
            let stats = kept.view_statistics();
            assert_eq!(
                (stats.rows, stats.pending_filter),
                (RowCountHint::exact(n), false),
                "{what}: once run"
            );
        }
    }
}

/// A kept view's waiting keeps run whole once for the view and its clones,
/// whether their reads come in turn or at once.
#[tokio::test]
async fn a_kept_views_keeps_run_whole_once_for_it_and_its_clones() {
    let (_dir, stores) = kept_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keeps = [dense_keep(&all)];
        let expected_base = matched_view(store, None, Some(&iri("p0")), None, None).await;
        let n = admitted(&row_list(&expected_base).await, &keeps).len();
        let base = matched_view(store, None, Some(&iri("p0")), None, None).await;
        let mut rec = Recorder::start();
        let kept = base.keep_many(&keeps).await.unwrap();
        let clone = kept.clone();
        assert_eq!(kept.size().await.unwrap(), n, "{residency}: size");
        assert_eq!(
            row_list(&clone).await.len(),
            n,
            "{residency}: a clone's rows"
        );
        assert_eq!(
            kept.quads_vec().await.unwrap().len(),
            n,
            "{residency}: quads"
        );
        assert_eq!(
            rec.take_count(&Event::PendingKeepsRun(1)),
            1,
            "{residency}: reads in turn"
        );
        let kept = base.keep_many(&keeps).await.unwrap();
        let clone = kept.clone();
        let (size, columns) = tokio::join!(kept.size(), clone.code_columns_gathered());
        assert_eq!(
            (size.unwrap(), columns.unwrap()[0].len()),
            (n, n),
            "{residency}: reads at once"
        );
        assert_eq!(
            rec.take_count(&Event::PendingKeepsRun(1)),
            1,
            "{residency}: reads at once"
        );
    }
}

/// A run of a view's waiting keeps that fails is not cached: the next read
/// of the view, or of a clone, runs the keeps again. Over a file whose third
/// `o` leaf of 700 rows fails to decode, a keep on the objects waits, and
/// the size, a clone's rows and the size again each run the keeps once and
/// fail. Catches a failed run cached as the view's rows, or as its error.
#[tokio::test]
async fn a_failed_run_of_waiting_keeps_runs_again_on_the_next_read() {
    let quads = graph_modular_quads(3_000, 6, 3, 50, &[GraphName::DefaultGraph]);
    let built = built_store(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let (column, keep) = dense_keep(&row_list(&built).await);
    let (_dir, path) = write_chunked_store_file(&quads, 700).await;
    let bytes = std::fs::read(&path).unwrap();
    let (_dir, path) = temp_store_file(&super::roundtrip::with_damaged_leaf(&bytes, None, "o", 2));
    let store = VortexRdfStore::from_file(&path).await.unwrap();

    let mut rec = Recorder::start();
    let kept = store.keep(column, &keep).await.unwrap();
    assert_eq!(rec.take_count(&Event::KeepPending), 1, "the keep waits");
    assert!(kept.size().await.is_err(), "the size");
    assert_eq!(
        rec.take_count(&Event::PendingKeepsRun(1)),
        1,
        "the size's run"
    );
    assert!(
        kept.clone().code_columns_gathered().await.is_err(),
        "a clone's rows"
    );
    assert_eq!(
        rec.take_count(&Event::PendingKeepsRun(1)),
        1,
        "the clone's run"
    );
    assert!(kept.size().await.is_err(), "the size again");
    assert_eq!(
        rec.take_count(&Event::PendingKeepsRun(1)),
        1,
        "the run again"
    );
}

/// A keep a lookup answers applies at once beside one that waits: of `p0`'s
/// rows kept to the dense objects, then to a run of 19,900 subjects, only
/// the objects wait, and the view's bound is the subjects' run.
#[tokio::test]
async fn a_lookup_keep_beside_a_waiting_one_narrows_its_rows_at_once() {
    let (_dir, stores) = kept_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keeps = [
            dense_keep(&all),
            (QuadColumn::S, Keep::range(all[100][0]..all[20_000][0])),
        ];
        let expected_base = matched_view(store, None, Some(&iri("p0")), None, None).await;
        let expected = admitted(&row_list(&expected_base).await, &keeps);
        let base = matched_view(store, None, Some(&iri("p0")), None, None).await;
        let rec = Recorder::start();
        let kept = base.keep_many(&keeps).await.unwrap();
        assert_eq!(rec.count(&Event::KeepPending), 1, "{residency}: one waits");
        let bound = kept.view_statistics().rows.upper_bound;
        assert!(bound <= 19_900, "{residency}: a bound of {bound}");
        assert_eq!(row_list(&kept).await, expected, "{residency}: rows");
    }
}

/// A keep on a view a by-copy index serves is resolved when called, as it
/// always was: it never waits, and the kept view is served by the same
/// index.
#[tokio::test]
async fn a_served_views_keep_is_resolved_when_called() {
    let store = built_store(
        kept_quads(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let all = row_list(&store).await;
    let dense = dense_keep(&all);
    let served = matched_view(&store, None, Some(&iri("p0")), None, None).await;
    let component = served.view_statistics().served_component;
    assert!(component.is_some(), "the view is served");
    let rec = Recorder::start();
    let kept = served.keep(dense.0, &dense.1).await.unwrap();
    assert_eq!(rec.count(&Event::KeepPending), 0, "no keep waits");
    let stats = kept.view_statistics();
    assert!(!stats.pending_filter, "no filter pending");
    assert_eq!(
        stats.served_component, component,
        "served by the same index"
    );
    assert_eq!(
        row_list(&kept).await,
        admitted(&row_list(&served).await, std::slice::from_ref(&dense)),
        "rows"
    );
}

/// A small subject set beside an object keep on a by-reference index's
/// whole run (`?p2??`, whose ids the match leaves unread) is located in the
/// base when called, in either order: kept after the objects, which wait
/// over the run's every row, it is planned with them as `keep_many` plans
/// the two, located first, the objects waiting over its rows; kept first,
/// it leaves the run's ids unread. `keep_many` keeps it first in either
/// order, so its run's ids stay unread. The view reads the rows the keeps
/// admit, in base order. In memory and on file.
#[tokio::test]
async fn a_subject_set_beside_a_waiting_keep_is_located_in_the_base() {
    let built = built_store(
        modular_quads(20_000, 7, 11),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await;
    let (_dir, path) = stock_file(LayoutStrategy::Dictionary, IndexConfig::Reference).await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let p2 = iri("p2");
    for (residency, store) in [("built in memory", built), ("on file", file)] {
        let in_base =
            base_ordered_codes(&matched_view(&store, None, Some(&p2), None, None).await).await;
        // Rows 0, 50 and 500 of `p2` (quads 2, 352 and 3,502), whose objects
        // are "object 2", "object 0" and "object 4": the objects keep rows 0
        // and 500, and about two in eleven of the run's rows.
        let subjects = (
            QuadColumn::S,
            Keep::set([in_base[0][0], in_base[50][0], in_base[500][0]]),
        );
        let objects = (QuadColumn::O, Keep::set([in_base[0][2], in_base[500][2]]));
        for (order, keeps) in [
            ("subjects first", vec![subjects.clone(), objects.clone()]),
            ("objects first", vec![objects.clone(), subjects.clone()]),
        ] {
            let tag = format!("{residency}, {order}");
            let want = admitted(&in_base, &keeps);
            assert_eq!(want, [in_base[0], in_base[500]], "{tag}");
            let view = matched_view(&store, None, Some(&p2), None, None).await;
            assert!(view.debug_pending_without_plan(), "{tag}: ids pending");
            let rec = Recorder::start();
            let mut kept = view.clone();
            for (at, (column, keep)) in keeps.iter().enumerate() {
                kept = kept.keep(*column, keep).await.unwrap();
                if at == 0 && order == "objects first" {
                    let waiting = rec.count(&Event::KeepPending);
                    assert_eq!(waiting, 1, "{tag}: the objects wait");
                }
            }
            assert_eq!(
                rec.count_where(|event| matches!(event, Event::SubjectsLocated(_))),
                1,
                "{tag}: the subjects located in the base"
            );
            if order == "subjects first" {
                assert_eq!(
                    view.debug_row_ids_materialized(),
                    Some(false),
                    "{tag}: the run's ids unread"
                );
            }
            assert_eq!(row_list(&kept).await, want, "{tag}: the rows");
            drop(rec);
            let view = matched_view(&store, None, Some(&p2), None, None).await;
            let rec = Recorder::start();
            let planned = view.keep_many(&keeps).await.unwrap();
            assert_eq!(
                rec.count_where(|event| matches!(event, Event::SubjectsLocated(_))),
                1,
                "{tag}, kept together: the subjects located in the base"
            );
            assert_eq!(
                view.debug_row_ids_materialized(),
                Some(false),
                "{tag}, kept together: the run's ids unread"
            );
            assert_eq!(
                row_list(&planned).await,
                want,
                "{tag}, kept together: the rows"
            );
        }
    }
}

/// Every window of a kept view holds the whole kept view's rows from its
/// offset, as many as its limit reaches, in their order, and counts them: in
/// every residency, on both base views, for every keep case, and for windows
/// of no row, within the kept rows, reaching their last row or past it, from
/// past their last row, and whose reach overflows; a window of a window too.
#[tokio::test]
async fn windows_of_a_kept_view_are_slices_of_the_whole_kept_view() {
    let (_dir, stores) = kept_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        for (base_name, base) in base_views(store).await {
            for (case, keeps) in view_keep_cases(&all) {
                let what = format!("{residency}, {base_name}, {case}");
                let whole = row_list(&fresh_kept(&base, &keeps).await).await;
                let n = whole.len();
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
                    (usize::MAX, 1),
                ] {
                    let what = format!("{what}: offset {offset}, limit {limit}");
                    let slice = &whole[offset.min(n)..offset.saturating_add(limit).min(n)];
                    let kept = fresh_kept(&base, &keeps).await;
                    let windowed = kept.window(offset, limit).await.unwrap();
                    assert_eq!(row_list(&windowed).await, slice, "{what}: rows");
                    let kept = fresh_kept(&base, &keeps).await;
                    let windowed = kept.window(offset, limit).await.unwrap();
                    assert_eq!(windowed.size().await.unwrap(), slice.len(), "{what}: size");
                }
                let kept = fresh_kept(&base, &keeps).await;
                let twice = kept.window(2, 20).await.unwrap();
                let twice = twice.window(3, 5).await.unwrap();
                assert_eq!(
                    row_list(&twice).await,
                    &whole[5.min(n)..10.min(n)],
                    "{what}: a window of a window"
                );
            }
        }
    }
}

/// On file a window of a view whose keep waits runs the keep's pass over
/// the splits in file order, only up to its last row: of `p0`'s rows kept to
/// `"o7"`, whose tenth is row 1,407, ten rows read the first zone, a window
/// of one row more than they hold reads every piece, and one of no row reads
/// none, whatever its offset. The keep itself reads nothing.
#[tokio::test]
#[allow(
    clippy::single_range_in_vec_init,
    reason = "the consumed pieces are a list of ranges, and some cases hold just one"
)]
async fn a_kept_views_window_on_file_reads_only_the_splits_up_to_its_last_row() {
    let (_dir, stores) = kept_stores().await;
    let (_, store) = stores.iter().find(|(name, _)| *name == "on file").unwrap();
    let all = row_list(store).await;
    let sparse = [(QuadColumn::O, Keep::set([all[7][2]]))];
    let p0 = iri("p0");
    let base = || matched_view(store, None, Some(&p0), None, None);
    let whole = row_list(&fresh_kept(&base().await, &sparse).await).await;
    let n = whole.len();
    let (zone, split, rows) = (ZONE_ROWS as u64, SPLIT_ROWS as u64, ROWS as u64);
    let unkept = base().await;
    let mut rec = Recorder::start();
    let kept = fresh_kept(&unkept, &sparse).await;
    let ten = kept.window(0, 10).await.unwrap();
    assert_eq!(row_list(&ten).await, &whole[..10], "ten rows");
    assert_eq!(consumed_ranges(&mut rec), [0..zone], "ten rows");
    let past = kept.window(0, n + 1).await.unwrap();
    assert_eq!(row_list(&past).await, whole, "past the last row");
    assert_eq!(
        consumed_ranges(&mut rec),
        [0..zone, zone..split, split..2 * split, 2 * split..rows],
        "past the last row"
    );
    for offset in [0, 7] {
        let what = format!("no row from row {offset}");
        let none = kept.window(offset, 0).await.unwrap();
        assert!(row_list(&none).await.is_empty(), "{what}");
        assert_eq!(
            consumed_ranges(&mut rec),
            Vec::<std::ops::Range<u64>>::new(),
            "{what}"
        );
    }
}

/// In memory a window of a view whose keep waits runs the keep's pass over
/// the view's pending compare part by part, only up to its last row: of
/// `p0`'s rows kept to `"o7"`, ten rows compare the first piece with zones
/// off and the first zone with them on, a window of one row more than they
/// hold compares every piece, and one of no row compares none, whatever its
/// offset. Each read keeps a fresh match, its compare not yet run.
#[tokio::test]
async fn a_kept_views_window_in_memory_compares_only_the_parts_up_to_its_last_row() {
    use crate::store::test_hooks::ForcedZones;

    let (_dir, stores) = kept_stores().await;
    let zone = ZONE_ROWS;
    let p0 = iri("p0");
    for residency in ["built in memory", "read into memory"] {
        let (_, store) = stores.iter().find(|(name, _)| *name == residency).unwrap();
        let all = row_list(store).await;
        let sparse = [(QuadColumn::O, Keep::set([all[7][2]]))];
        let base = || matched_view(store, None, Some(&p0), None, None);
        let whole = row_list(&fresh_kept(&base().await, &sparse).await).await;
        let n = whole.len();
        {
            let _zones = ForcedZones::set(false);
            let what = format!("{residency}, zones off");
            let unkept = base().await;
            let mut rec = Recorder::start();
            let ten = fresh_kept(&unkept, &sparse)
                .await
                .window(0, 10)
                .await
                .unwrap();
            assert_eq!(row_list(&ten).await, &whole[..10], "{what}: ten rows");
            let (pieces, parts) = pieces_and_parts(&mut rec);
            assert_eq!((pieces, parts.len()), (vec![zone], 1), "{what}: ten rows");
            for offset in [0, 7] {
                let what = format!("{what}: no row from row {offset}");
                let unkept = base().await;
                rec.take();
                let none = fresh_kept(&unkept, &sparse).await.window(offset, 0).await;
                assert!(row_list(&none.unwrap()).await.is_empty(), "{what}");
                assert_eq!(pieces_and_parts(&mut rec), (vec![], vec![]), "{what}");
            }
            let unkept = base().await;
            rec.take();
            let past = fresh_kept(&unkept, &sparse).await.window(0, n + 1).await;
            assert_eq!(
                row_list(&past.unwrap()).await,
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
            let what = format!("{residency}, zones on");
            let unkept = base().await;
            let rec = Recorder::start();
            let ten = fresh_kept(&unkept, &sparse)
                .await
                .window(0, 10)
                .await
                .unwrap();
            assert_eq!(row_list(&ten).await, &whole[..10], "{what}: ten rows");
            let compared: u64 = rec.rows(|e| match e {
                Event::ResidualCompared(rows) => Some(*rows),
                _ => None,
            });
            assert_eq!(compared, zone as u64, "{what}: ten rows compared");
        }
    }
}

/// A window that cannot cut a row of a view whose keep waits (no offset, a
/// limit past every row) is the view as it is: its keep still waits, run by
/// nothing until a read, which reads the whole kept view. In every
/// residency.
#[tokio::test]
async fn a_kept_views_window_that_cannot_cut_leaves_its_keep_waiting() {
    let (_dir, stores) = kept_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let keeps = [dense_keep(&all)];
        let whole = row_list(&fresh_kept(store, &keeps).await).await;
        let kept = fresh_kept(store, &keeps).await;
        let rec = Recorder::start();
        let windowed = kept.window(0, usize::MAX).await.unwrap();
        assert!(
            windowed.view_statistics().pending_filter,
            "{residency}: the keep waits"
        );
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::PendingKeepsRun(_))),
            0,
            "{residency}: not run"
        );
        assert_eq!(rec.count_where(reads_rows), 0, "{residency}: nothing read");
        assert_eq!(row_list(&windowed).await, whole, "{residency}: the rows");
    }
}

/// A capped count of a kept view is its row count or its cap, whichever is
/// less, and the view exists when it holds a row: in every residency, on
/// both base views, for every keep case, and for caps of no row, one row,
/// ten, every kept row and one more.
#[tokio::test]
async fn capped_counts_of_a_kept_view_are_its_count_or_its_cap() {
    let (_dir, stores) = kept_stores().await;
    for (residency, store) in &stores {
        let all = row_list(store).await;
        for (base_name, base) in base_views(store).await {
            for (case, keeps) in view_keep_cases(&all) {
                let what = format!("{residency}, {base_name}, {case}");
                let n = row_list(&fresh_kept(&base, &keeps).await).await.len();
                for cap in [0, 1, 10, n, n + 1] {
                    let kept = fresh_kept(&base, &keeps).await;
                    let counted = kept.size_capped(cap).await.unwrap();
                    assert_eq!(counted, n.min(cap), "{what}: cap {cap}");
                }
                let kept = fresh_kept(&base, &keeps).await;
                assert_eq!(kept.exists().await.unwrap(), n > 0, "{what}: exists");
            }
        }
    }
}

/// A capped count of a view whose keep waits runs the keep's pass only up
/// to its cap: of `p0`'s rows kept to `"o7"`, a count of ten reads the first
/// zone on file and compares the first piece in memory (zones off), and
/// whether a row exists reads no further than the first zone. Once a read
/// has run the keep over every row, a capped count reads nothing more.
#[tokio::test]
#[allow(
    clippy::single_range_in_vec_init,
    reason = "the consumed pieces are a list of ranges, and one case holds just one"
)]
async fn a_kept_views_capped_count_reads_only_up_to_its_cap() {
    use crate::store::test_hooks::ForcedZones;

    let (_dir, stores) = kept_stores().await;
    let zone = ZONE_ROWS;
    let p0 = iri("p0");
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let sparse = [(QuadColumn::O, Keep::set([all[7][2]]))];
        let base = || matched_view(store, None, Some(&p0), None, None);
        if *residency == "on file" {
            let unkept = base().await;
            let mut rec = Recorder::start();
            let kept = fresh_kept(&unkept, &sparse).await;
            assert_eq!(kept.size_capped(10).await.unwrap(), 10, "{residency}: ten");
            assert_eq!(
                consumed_ranges(&mut rec),
                [0..zone as u64],
                "{residency}: ten"
            );
            let unkept = base().await;
            rec.take();
            let kept = fresh_kept(&unkept, &sparse).await;
            assert!(kept.exists().await.unwrap(), "{residency}: exists");
            let ranges = consumed_ranges(&mut rec);
            assert!(
                !ranges.is_empty() && ranges.iter().all(|range| range.end <= zone as u64),
                "{residency}: exists read {ranges:?}"
            );
        } else {
            let _zones = ForcedZones::set(false);
            let unkept = base().await;
            let mut rec = Recorder::start();
            let kept = fresh_kept(&unkept, &sparse).await;
            assert_eq!(kept.size_capped(10).await.unwrap(), 10, "{residency}: ten");
            let (pieces, parts) = pieces_and_parts(&mut rec);
            assert_eq!((pieces, parts.len()), (vec![zone], 1), "{residency}: ten");
        }
        let kept = fresh_kept(&base().await, &sparse).await;
        let n = kept.size().await.unwrap();
        let rec = Recorder::start();
        let counted = kept.size_capped(10).await.unwrap();
        assert_eq!(counted, n.min(10), "{residency}: after a run");
        let read = rec.count_where(|e| {
            matches!(
                e,
                Event::SplitConsumed(_)
                    | Event::ResidualPiece(_)
                    | Event::KeepPassPart(_)
                    | Event::PendingKeepsRun(_)
            )
        });
        assert_eq!(read, 0, "{residency}: after a run, nothing read");
    }
}

/// The events of a keep's work: a pass's consumed splits, compared pieces
/// and tested parts, and a whole run of the waiting keeps.
fn keep_work(rec: &Recorder) -> usize {
    rec.count_where(|e| {
        matches!(
            e,
            Event::SplitConsumed(_)
                | Event::ResidualPiece(_)
                | Event::KeepPassPart(_)
                | Event::PendingKeepsRun(_)
        )
    })
}

/// A capped count whose pass reaches past the kept view's last row has
/// tested every row: its rows are the waiting keeps' run, kept for the view
/// and its clones, so no later read runs the keeps again. So whether a keep
/// admitting no row leaves one is asked once, however often it is asked.
#[tokio::test]
async fn a_capped_count_that_tests_every_row_runs_the_keeps_once() {
    let (_dir, stores) = kept_stores().await;
    let p0 = iri("p0");
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let base = || matched_view(store, None, Some(&p0), None, None);
        let sparse = [(QuadColumn::O, Keep::set([all[7][2]]))];
        let expected = admitted(&row_list(&base().await).await, &sparse);
        let n = expected.len();
        let kept = fresh_kept(&base().await, &sparse).await;
        let counted = kept.size_capped(n + 1).await.unwrap();
        assert_eq!(counted, n, "{residency}: a cap past the last row");
        let rec = Recorder::start();
        assert_eq!(kept.size().await.unwrap(), n, "{residency}: size");
        assert!(kept.clone().exists().await.unwrap(), "{residency}: exists");
        assert_eq!(row_list(&kept).await, expected, "{residency}: rows");
        assert_eq!(keep_work(&rec), 0, "{residency}: the keep ran again");

        let none = [(QuadColumn::O, Keep::set([TermCode::MAX - 1]))];
        let kept = fresh_kept(&base().await, &none).await;
        assert!(!kept.exists().await.unwrap(), "{residency}: no row");
        let rec = Recorder::start();
        assert!(!kept.exists().await.unwrap(), "{residency}: asked again");
        assert!(
            !kept.clone().exists().await.unwrap(),
            "{residency}: a clone"
        );
        assert_eq!(kept.size().await.unwrap(), 0, "{residency}: no row");
        assert_eq!(keep_work(&rec), 0, "{residency}: the keep ran again");
    }
}

/// A window whose pass reaches past the kept view's last row has tested
/// every row: its rows are the waiting keeps' run, kept for the view and its
/// clones, so no later read or window runs the keeps again.
#[tokio::test]
async fn a_window_that_tests_every_row_runs_the_keeps_once() {
    let (_dir, stores) = kept_stores().await;
    let p0 = iri("p0");
    for (residency, store) in &stores {
        let all = row_list(store).await;
        let base = || matched_view(store, None, Some(&p0), None, None);
        let sparse = [(QuadColumn::O, Keep::set([all[7][2]]))];
        let expected = admitted(&row_list(&base().await).await, &sparse);
        let n = expected.len();
        assert!(n > 10, "{residency}: the keep holds more than a page");
        let kept = fresh_kept(&base().await, &sparse).await;
        let window = kept.window(1, n).await.unwrap();
        assert_eq!(
            row_list(&window).await,
            expected[1..],
            "{residency}: window"
        );
        let rec = Recorder::start();
        assert_eq!(kept.size().await.unwrap(), n, "{residency}: size");
        let page = kept.clone().window(0, 10).await.unwrap();
        assert_eq!(row_list(&page).await, expected[..10], "{residency}: a page");
        assert_eq!(keep_work(&rec), 0, "{residency}: the keep ran again");
    }
}
