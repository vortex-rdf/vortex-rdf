//! Small reads: keeps whose answers are a few rows read point by point.

use super::*;
use crate::store::IndexType;

/// The codes of `terms` (N-Triples spellings) in `store`'s dictionary.
async fn codes(store: &VortexRdfStore, terms: &[String]) -> Vec<TermCode> {
    let dict = store.dict_reader().unwrap();
    let mut codes = Vec::new();
    for term in terms {
        codes.push(dict.encode(term).await.unwrap().expect(term));
    }
    codes
}

/// A keep after a keep of a few subjects, which a file sorted by subject
/// locates, reads the kept column at the located rows point by point rather
/// than evaluating every split they touch, and keeps what the in-memory store
/// keeps.
#[tokio::test]
async fn a_keep_of_a_few_located_rows_reads_points() {
    let quads = modular_quads(2_000, 7, 11);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let memory = built_store(quads, LayoutStrategy::Dictionary, vec![]).await;
    let subjects: Vec<String> = [5, 12, 901, 1_402, 1_999]
        .iter()
        .map(|i| format!("<http://example.org/s{i:02}>"))
        .collect();
    let predicates: Vec<String> = [2, 5]
        .iter()
        .map(|i| format!("<http://example.org/p{i}>"))
        .collect();
    for (name, store) in [("file", &file), ("memory", &memory)] {
        assert_eq!(
            codes(store, &subjects).await,
            codes(&file, &subjects).await,
            "{name}"
        );
    }
    let subject_keep = Keep::set(codes(&file, &subjects).await);
    let predicate_keep = Keep::set(codes(&file, &predicates).await);

    let rec = Recorder::start();
    let kept = file
        .keep(QuadColumn::S, &subject_keep)
        .await
        .unwrap()
        .keep(QuadColumn::P, &predicate_keep)
        .await
        .unwrap();
    assert_eq!(
        rec.picked(|event| match event {
            Event::KeepByPoints(rows) => Some(*rows),
            _ => None,
        }),
        vec![subjects.len()],
        "the predicate keep read one point per located row"
    );
    assert_eq!(rec.count(&Event::SplitSpawned), 0, "nothing spawned");
    let memory_kept = memory
        .keep(QuadColumn::S, &subject_keep)
        .await
        .unwrap()
        .keep(QuadColumn::P, &predicate_keep)
        .await
        .unwrap();
    let rows = sorted_rows(&kept).await;
    assert!(!rows.is_empty() && rows.len() < subjects.len() * 2);
    assert_eq!(rows, sorted_rows(&memory_kept).await);
}

/// A quad's terms in their stored N-Triples spellings, the default graph
/// `""`.
fn quad_terms(quad: &Quad) -> [String; 4] {
    let graph = match &quad.graph_name {
        GraphName::DefaultGraph => String::new(),
        graph => graph.to_string(),
    };
    [
        quad.subject.to_string(),
        quad.predicate.to_string(),
        quad.object.to_string(),
        graph,
    ]
}

/// The quads a view's quad reads return, as term spellings, read through
/// `api`: `quads_vec`, `shared_quads_vec`, or the `quads` and
/// `shared_quad_chunks` streams.
async fn read_terms(view: &VortexRdfStore, api: &str) -> Vec<[String; 4]> {
    let shared = |q: crate::store::SharedQuad| [q.s, q.p, q.o, q.g].map(|t| t.to_string());
    match api {
        "quads_vec" => view
            .quads_vec()
            .await
            .unwrap()
            .iter()
            .map(quad_terms)
            .collect(),
        "shared_quads_vec" => view
            .shared_quads_vec()
            .await
            .unwrap()
            .into_iter()
            .map(shared)
            .collect(),
        "quads" => {
            let quads: Vec<Quad> = view.quads().try_collect().await.unwrap();
            quads.iter().map(quad_terms).collect()
        }
        "shared_quad_chunks" => {
            let chunks: Vec<Vec<_>> = view.shared_quad_chunks().collect().await;
            chunks
                .into_iter()
                .flatten()
                .map(|q| shared(q.unwrap()))
                .collect()
        }
        other => panic!("read {other}"),
    }
}

/// The rows a view's code reads return, each as its codes of `columns`: the
/// one-shot `code_columns_gathered` (every column) when `batch_rows` is
/// `None`, else the `code_chunks` stream cut to `batch_rows`.
async fn read_codes(
    view: &VortexRdfStore,
    columns: &[QuadColumn],
    batch_rows: Option<usize>,
) -> Vec<Vec<TermCode>> {
    let chunks: Vec<Vec<vortex_buffer::Buffer<TermCode>>> = match batch_rows {
        None => vec![view.code_columns_gathered().await.unwrap().to_vec()],
        Some(batch_rows) => (view.code_chunks(columns, batch_rows).unwrap())
            .try_collect()
            .await
            .unwrap(),
    };
    chunks
        .iter()
        .flat_map(|chunk| {
            (0..chunk[0].len()).map(move |i| chunk.iter().map(|column| column[i]).collect())
        })
        .collect()
}

/// A Dictionary view of a few rows reads them point by point straight into
/// code buffers, with no row struct built and read back, through every read:
/// the quad reads decode them from those buffers, and the bindings' code
/// reads (one-shot, or a stream of chunks of any columns) hand them out. On
/// file, in memory and over adopted bytes, with no index (a subject's rows
/// searched on the base, a predicate's and an object's read by a pending
/// filter's masks, split by split in a stream), a reference index or a copy
/// (a view the copy serves read off its run), tombstones dropped. Each read
/// returns the view's rows in the order its one-shot code read has them.
#[tokio::test]
async fn small_reads_land_in_code_buffers() {
    // Ten quads a subject, two thousand subjects; objects recur every 997
    // rows.
    let quads: Vec<Quad> = (0..20_000usize)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:04}", i / 10),
                &format!("http://example.org/p{}", i % 10),
                &format!("object {}", i % 997),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let (s, p, o) = (iri_subject("s0123"), iri("p3"), plain_literal("object 5"));
    let patterns = [
        ("S", (Some(&s), None, None)),
        ("PO", (None, Some(&p), Some(&o))),
        ("O", (None, None, Some(&o))),
    ];
    let point_codes = |rec: &Recorder| -> usize {
        rec.picked(|e| match e {
            Event::PointCodesRead(rows) => Some(*rows),
            _ => None,
        })
        .into_iter()
        .sum()
    };
    for config in IndexConfig::ALL {
        let (_dir, path) =
            write_store_file(quads.clone(), LayoutStrategy::Dictionary, config.types()).await;
        for open in Open::FILE {
            let store = open.open(&path).await.unwrap();
            let tombstoned = store
                .delete_matching(Some(&s), Some(&p), None, None)
                .await
                .unwrap()
                .delete_matching(None, Some(&iri("p5")), Some(&o), None)
                .await
                .unwrap();
            let dict = store.dict_reader().unwrap();
            for (deleted, owner) in [(false, &store), (true, &tombstoned)] {
                for (pattern, (s, p, o)) in &patterns {
                    let tag = format!("{} {open} deleted={deleted} {pattern}", config.name());
                    let view = owner.match_pattern(*s, *p, *o, None).await.unwrap();
                    let codes = row_list(&view).await;
                    let mut want = Vec::new();
                    for row in &codes {
                        let terms: Vec<String> = (dict.decode_many(row).await.unwrap())
                            .into_iter()
                            .map(Option::unwrap)
                            .collect();
                        want.push(<[String; 4]>::try_from(terms).unwrap());
                    }
                    assert!(!want.is_empty() && want.len() < 64, "{tag}: {}", want.len());
                    for api in [
                        "quads_vec",
                        "shared_quads_vec",
                        "quads",
                        "shared_quad_chunks",
                    ] {
                        let rec = Recorder::start();
                        assert_eq!(read_terms(&view, api).await, want, "{tag} {api}");
                        let decoded: usize = rec
                            .picked(|e| match e {
                                Event::CodesDecoded(rows) => Some(*rows),
                                _ => None,
                            })
                            .into_iter()
                            .sum();
                        assert_eq!(
                            decoded,
                            want.len(),
                            "{tag} {api}: decoded from code buffers"
                        );
                        assert_eq!(point_codes(&rec), want.len(), "{tag} {api}: read into them");
                    }
                    for (columns, batch_rows) in [
                        (&QuadColumn::ALL[..], None),
                        (&QuadColumn::ALL[..], Some(4)),
                        (&[QuadColumn::O, QuadColumn::S][..], Some(3)),
                    ] {
                        let api = format!("code read {columns:?} in {batch_rows:?}");
                        let rec = Recorder::start();
                        let got = read_codes(&view, columns, batch_rows).await;
                        let asked: Vec<Vec<TermCode>> = (codes.iter())
                            .map(|row| columns.iter().map(|c| row[c.index()]).collect())
                            .collect();
                        assert_eq!(got, asked, "{tag} {api}");
                        assert_eq!(
                            point_codes(&rec),
                            want.len(),
                            "{tag} {api}: read into code buffers"
                        );
                    }
                }
            }
        }
    }
}

/// A stream over an encoded in-memory base reads each window small enough
/// for point reads through the probes the base resolved once, whichever
/// stream it is: the row chunks, the quad streams of a view too wide for one
/// point read, and the code chunks. With no index, a predicate's rows, a
/// tenth of the base, scattered through it.
#[tokio::test]
async fn small_stream_windows_read_through_the_base_probes() {
    let quads: Vec<Quad> = (0..5_000usize)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:04}", i / 10),
                &format!("http://example.org/p{}", i % 10),
                &format!("object {}", i % 997),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let p = iri("p3");
    let (_dir, path) = write_store_file(
        quads,
        LayoutStrategy::Dictionary,
        IndexConfig::NoIndex.types(),
    )
    .await;
    for open in [Open::Loaded, Open::BytesOwned] {
        let store = open.open(&path).await.unwrap();
        let view = store
            .match_pattern(None, Some(&p), None, None)
            .await
            .unwrap();
        let codes = row_list(&view).await;
        let want = read_terms(&view, "shared_quads_vec").await;
        // Past one point read of the whole view, within one window's.
        assert!(
            codes.len() > 256 && codes.len() <= 1_024,
            "{open}: {}",
            codes.len()
        );
        let mut rec = Recorder::start();
        let chunks: Vec<vortex_array::ArrayRef> =
            view.row_chunks(100).unwrap().try_collect().await.unwrap();
        let rows: usize = chunks.iter().map(|chunk| chunk.len()).sum();
        assert_eq!(rows, codes.len(), "{open}: row chunks");
        assert_eq!(
            rec.take_count(&Event::ProbeResolved),
            0,
            "{open}: row chunks"
        );
        for api in ["quads", "shared_quad_chunks"] {
            assert_eq!(read_terms(&view, api).await, want, "{open} {api}");
            assert_eq!(rec.take_count(&Event::ProbeResolved), 0, "{open} {api}");
        }
        let got = read_codes(&view, &QuadColumn::ALL, Some(100)).await;
        let asked: Vec<Vec<TermCode>> = codes.iter().map(|row| row.to_vec()).collect();
        assert_eq!(got, asked, "{open}: code chunks");
        assert_eq!(
            rec.take_count(&Event::ProbeResolved),
            0,
            "{open}: code chunks"
        );
    }
}

/// A code chunk stream over an encoded in-memory base cuts a wide view into
/// windows of live ids, and reads each window small enough for point reads
/// point by point straight into code buffers, as a small view's whole read
/// is, with no row struct built and read back: with no index, a predicate's
/// rows, a tenth of the base, scattered through it, tombstones dropped.
#[tokio::test]
async fn small_code_chunk_windows_land_in_code_buffers() {
    let quads: Vec<Quad> = (0..20_000usize)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:04}", i / 10),
                &format!("http://example.org/p{}", i % 10),
                &format!("object {}", i % 997),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let p = iri("p3");
    let (_dir, path) = write_store_file(
        quads,
        LayoutStrategy::Dictionary,
        IndexConfig::NoIndex.types(),
    )
    .await;
    for open in [Open::Loaded, Open::BytesOwned] {
        let store = open.open(&path).await.unwrap();
        let tombstoned = (store.delete_matching(Some(&iri_subject("s0123")), None, None, None))
            .await
            .unwrap();
        for (deleted, owner) in [(false, &store), (true, &tombstoned)] {
            let tag = format!("{open} deleted={deleted}");
            let view = owner
                .match_pattern(None, Some(&p), None, None)
                .await
                .unwrap();
            let codes = row_list(&view).await;
            assert!(codes.len() > 1_000, "{tag}: {}", codes.len());
            for columns in [&QuadColumn::ALL[..], &[QuadColumn::O, QuadColumn::S][..]] {
                let rec = Recorder::start();
                let got = read_codes(&view, columns, Some(100)).await;
                let asked: Vec<Vec<TermCode>> = (codes.iter())
                    .map(|row| columns.iter().map(|c| row[c.index()]).collect())
                    .collect();
                assert_eq!(got, asked, "{tag} {columns:?}");
                let read: usize = rec
                    .picked(|e| match e {
                        Event::PointCodesRead(rows) => Some(*rows),
                        _ => None,
                    })
                    .into_iter()
                    .sum();
                assert_eq!(
                    read,
                    codes.len(),
                    "{tag} {columns:?}: read into code buffers"
                );
            }
        }
    }
}
