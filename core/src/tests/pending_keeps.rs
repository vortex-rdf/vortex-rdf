//! A view's keep that only a pass over its rows answers: on an unindexed
//! store, a keep on any column but a sorted run's. Every read of a kept view
//! gives the rows of the unkept view that the keeps admit, in its order,
//! whatever the keeps, their order, the base view and the residency.

use std::num::NonZeroUsize;

use oxrdfio::RdfFormat;

use super::kept_passes::{admitted, kept_quads, kept_stores};
use super::*;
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
/// over the run's every row, its view on the base carries them; kept first,
/// it leaves the run's ids unread. The view reads the rows the keeps admit,
/// in base order. In memory and on file.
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
            let view = matched_view(&store, None, Some(&p2), None, None).await;
            assert!(view.debug_pending_without_plan(), "{tag}: ids pending");
            let rec = Recorder::start();
            let kept = view.keep_many(&keeps).await.unwrap();
            if order == "objects first" {
                assert_eq!(rec.count(&Event::KeepPending), 1, "{tag}: the objects wait");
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
            let want = admitted(&in_base, &keeps);
            assert_eq!(want, [in_base[0], in_base[500]], "{tag}");
            assert_eq!(row_list(&kept).await, want, "{tag}: the rows");
        }
    }
}
