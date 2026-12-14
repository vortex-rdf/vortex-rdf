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

/// A Dictionary view of a few rows read point by point decodes them from
/// their codes, read straight into code buffers as the bindings' code reads
/// read them, with no row struct built and read back: on file, in memory
/// and over adopted bytes, with no index, a reference index or a copy (a
/// view the copy serves read off its run), through every quad read,
/// tombstones dropped. Each read returns the view's rows in the order its
/// code read has them.
#[tokio::test]
async fn small_quad_reads_decode_their_code_buffers() {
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
    // Each pattern beside whether an index set reads it point by point: a
    // subject's rows by its search of the base, a predicate's and an
    // object's only through an index.
    let patterns: [(&str, [bool; 3], _); 3] = [
        ("S", [true; 3], (Some(&s), None, None)),
        ("PO", [false, true, true], (None, Some(&p), Some(&o))),
        ("O", [false, true, true], (None, None, Some(&o))),
    ];
    for (k, config) in IndexConfig::ALL.into_iter().enumerate() {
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
                for (pattern, points, (s, p, o)) in &patterns {
                    let tag = format!("{} {open} deleted={deleted} {pattern}", config.name());
                    let view = owner.match_pattern(*s, *p, *o, None).await.unwrap();
                    let mut want = Vec::new();
                    for row in row_list(&view).await {
                        let terms: Vec<String> = (dict.decode_many(&row).await.unwrap())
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
                        if points[k] {
                            assert_eq!(
                                rec.picked(|e| match e {
                                    Event::CodesDecoded(rows) => Some(*rows),
                                    _ => None,
                                }),
                                [want.len()],
                                "{tag} {api}: decoded from its code buffers"
                            );
                        }
                    }
                }
            }
        }
    }
}
