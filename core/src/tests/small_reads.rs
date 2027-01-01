//! Small reads: keeps whose answers are a few rows read point by point.

use super::*;
use crate::store::IndexType;
use crate::store::query::located::locate_enabled;
use crate::tests::heap::current_thread_runtime;
use crate::{CodePattern, Probe};

/// The codes of `terms` (N-Triples spellings) in `store`'s dictionary.
async fn codes(store: &VortexRdfStore, terms: &[String]) -> Vec<TermCode> {
    let dict = store.dict_reader().unwrap();
    let mut codes = Vec::new();
    for term in terms {
        codes.push(dict.encode(term).await.unwrap().expect(term));
    }
    codes
}

/// Two thousand subjects of ten quads each, a predicate a quad; objects recur
/// every 997 rows.
fn subjects_of_ten() -> Vec<Quad> {
    (0..20_000usize)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:04}", i / 10),
                &format!("http://example.org/p{}", i % 10),
                &format!("object {}", i % 997),
                GraphName::DefaultGraph,
            )
        })
        .collect()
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

/// The same point reads under a filter a match left pending (`(? p2 ? ?)`
/// on an unindexed file): the filter is checked at the located rows before
/// the keep reads its column, so a row the filter drops is not kept even
/// where the keep admits its value, and a filter that drops every located
/// row keeps none, reading no column and leaving no pass to the read. The
/// in-memory store keeps the same rows.
#[tokio::test]
async fn point_reads_check_a_pending_filter_before_the_keep() {
    let quads = modular_quads(2_000, 7, 11);
    let (_dir, path) = write_store_file(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let memory = built_store(quads, LayoutStrategy::Dictionary, vec![]).await;
    let p2 = iri("p2");
    let spell = |i: &usize| format!("<http://example.org/s{i:02}>");
    // s02, s09 and s16 hold p2 (objects 2, 9 and 5); s05 and s12 hold p5
    // (objects 5 and 1).
    let subjects: Vec<String> = [2, 9, 16, 5, 12].iter().map(spell).collect();
    let dropped: Vec<String> = [5, 12].iter().map(spell).collect();
    let objects: Vec<String> = [2, 5, 1]
        .iter()
        .map(|i| format!("\"object {i}\""))
        .collect();
    let object_keep = Keep::set(codes(&file, &objects).await);
    for (case, subjects, kept_rows) in [("some kept", &subjects, 2), ("none kept", &dropped, 0)] {
        let subject_keep = Keep::set(codes(&file, subjects).await);
        let view = matched_view(&file, None, Some(&p2), None, None).await;
        assert_eq!(
            view.view_statistics().selection,
            SelectionKind::All,
            "{case}: the filter pending over every row"
        );
        let rec = Recorder::start();
        let kept = view
            .keep(QuadColumn::S, &subject_keep)
            .await
            .unwrap()
            .keep(QuadColumn::O, &object_keep)
            .await
            .unwrap();
        let waiting = rec.count(&Event::KeepPending);
        let points = rec.picked(|event| match event {
            Event::KeepByPoints(rows) => Some(*rows),
            _ => None,
        });
        let rows = sorted_rows(&kept).await;
        let spawned = rec.count(&Event::SplitSpawned);
        drop(rec);
        assert_eq!(waiting, 0, "{case}: both keeps answered when called");
        // Only the located rows the filter keeps are read for the object.
        let expected_points = if kept_rows == 0 { vec![] } else { vec![3] };
        assert_eq!(points, expected_points, "{case}: points read");
        assert_eq!(spawned, 0, "{case}: nothing spawned, the read included");
        let memory_kept = matched_view(&memory, None, Some(&p2), None, None)
            .await
            .keep(QuadColumn::S, &subject_keep)
            .await
            .unwrap()
            .keep(QuadColumn::O, &object_keep)
            .await
            .unwrap();
        assert_eq!(rows.len(), kept_rows, "{case}");
        assert_eq!(rows, sorted_rows(&memory_kept).await, "{case}");
    }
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

/// A Dictionary view of a few rows reads them straight into code buffers,
/// with no row struct built and read back, through every read: the quad
/// reads decode them from buffers read point by point, and the bindings'
/// code reads (one-shot, or a stream of chunks of any columns) hand them
/// out, read point by point, or for a subject's rows, one run of the base,
/// as a located run through the quad table's chunk probes. On file, in
/// memory and over adopted bytes, with no index (a subject's rows searched
/// on the base, a predicate's and an object's read by a pending filter's
/// masks, split by split in a stream), a reference index or a copy (a view
/// the copy serves read off its run). Each read returns the view's rows in
/// the order its one-shot code read has them.
#[tokio::test]
async fn small_reads_land_in_code_buffers() {
    let quads = subjects_of_ten();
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
            let dict = store.dict_reader().unwrap();
            for (pattern, (s, p, o)) in &patterns {
                let tag = format!("{} {open} {pattern}", config.name());
                let view = store.match_pattern(*s, *p, *o, None).await.unwrap();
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
                    if *pattern == "S" && locate_enabled() {
                        assert_eq!(rec.count(&Event::ViewLocated), 1, "{tag} {api}: located");
                        assert_eq!(rec.count(&Event::ExactRead), 0, "{tag} {api}: no file read");
                        assert_eq!(point_codes(&rec), 0, "{tag} {api}: no point read");
                    } else {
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

/// A probe of a few rows that a located run answers reads them into plain
/// memory, never memory the allocator zeroes ([`probe_buffer`]): each small
/// buffer zeroed for it cost a probe a few hundred instructions, a tenth of
/// it for the three of a subject's. On every backend, by copy and by
/// reference, whether a run's rows are read at once or one by one.
///
/// [`probe_buffer`]: crate::store::probes::probe_buffer
#[test]
fn a_probe_of_a_few_rows_asks_for_no_zeroed_memory() {
    use crate::tests::heap::zeroed_allocations;

    if !locate_enabled() {
        return;
    }
    let runtime = current_thread_runtime();
    for config in IndexConfig::ALL {
        let (_dir, path) = runtime.block_on(write_store_file(
            subjects_of_ten(),
            LayoutStrategy::Dictionary,
            config.types(),
        ));
        for open in Open::FILE {
            let store = runtime.block_on(open.open(&path)).unwrap();
            let terms = [
                "<http://example.org/s0123>",
                "<http://example.org/p3>",
                "\"object 5\"",
            ]
            .map(String::from);
            let coded = runtime.block_on(codes(&store, &terms));
            let [s, p, o] = <[TermCode; 3]>::try_from(coded).unwrap();
            let mut patterns = vec![
                ("S", CodePattern::new(Some(s), None, None, None), 10),
                ("SP", CodePattern::new(Some(s), Some(p), None, None), 1),
            ];
            if config != IndexConfig::NoIndex {
                patterns.push(("O", CodePattern::new(None, None, Some(o), None), 21));
                patterns.push(("PO", CodePattern::new(None, Some(p), Some(o), None), 2));
            }
            for (name, pattern, rows) in patterns {
                let tag = format!("{} {open} {name}", config.name());
                let probe = Probe::from(pattern);
                let read = || runtime.block_on(store.probe_codes(&probe)).unwrap();
                // The first read resolves the probes the columns keep.
                read();
                let (codes, zeroed) = zeroed_allocations(read);
                assert_eq!(codes.map(|column| column.len()), [rows; 4], "{tag}");
                assert_eq!(zeroed, 0, "{tag}: buffers the allocator zeroed");
            }
        }
    }
}

/// A probe of a few rows that a located run answers resizes no block,
/// whatever it checks at the rows and by codes or by terms, whose strings
/// are written into room made at once: glibc's `realloc` takes a lock for a
/// block of any size, where its `malloc` and `free` of a small one take
/// none, so probes on several threads would wait for each other. On every
/// backend, by copy and by reference.
#[test]
fn a_probe_of_a_few_rows_resizes_no_block() {
    use crate::tests::heap::resized_blocks;

    if !locate_enabled() {
        return;
    }
    let runtime = current_thread_runtime();
    let terms = [
        "<http://example.org/s0123>",
        "<http://example.org/p3>",
        "\"object 236\"",
        "", // the default graph
    ];
    for config in IndexConfig::ALL {
        let (_dir, path) = runtime.block_on(write_store_file(
            subjects_of_ten(),
            LayoutStrategy::Dictionary,
            config.types(),
        ));
        // Each pattern by the slots it binds, beside its rows, which are all
        // in the default graph: binding it too leaves none out.
        let mut patterns = vec![
            (vec![0], 10),
            (vec![0, 1], 1),
            (vec![0, 2], 1),
            (vec![0, 1, 2], 1),
        ];
        if config != IndexConfig::NoIndex {
            patterns.extend([(vec![2], 20), (vec![1, 2], 2)]);
        }
        for (bound, rows) in patterns.clone() {
            patterns.push(([bound, vec![3]].concat(), rows));
        }
        for open in Open::FILE {
            let store = runtime.block_on(open.open(&path)).unwrap();
            let coded = runtime.block_on(codes(&store, &terms.map(String::from)));
            for (bound, rows) in &patterns {
                let term = |slot| bound.contains(&slot).then(|| terms[slot]);
                let code = |slot| bound.contains(&slot).then(|| coded[slot]);
                let by_terms = Probe::parse(term(0), term(1), term(2), term(3)).unwrap();
                let by_codes = CodePattern::new(code(0), code(1), code(2), code(3));
                for probe in [by_terms, Probe::from(by_codes)] {
                    let tag = format!("{} {open} {probe:?}", config.name());
                    let count = || runtime.block_on(store.count_probe(&probe)).unwrap();
                    let read = || runtime.block_on(store.probe_codes(&probe)).unwrap();
                    // The first read resolves the probes the columns keep.
                    read();
                    assert_eq!(resized_blocks(count), (*rows, 0), "{tag}: count");
                    let (codes, resized) = resized_blocks(read);
                    assert_eq!((codes[0].len(), resized), (*rows, 0), "{tag}: codes");
                }
            }
        }
    }
}

/// A long run's codes on file are appended to their columns as the leaves'
/// probes read them ([`LeafRows::extend_into`]), into memory never
/// allocated zeroed: a buffer zeroed from memory the allocator used before
/// is written twice.
///
/// [`LeafRows::extend_into`]: vortex_rdf_encoded_search::LeafRows::extend_into
#[test]
fn a_long_run_on_file_is_read_into_memory_never_zeroed() {
    use crate::tests::heap::{peak_growth, zeroed_allocations};

    if !locate_enabled() {
        return;
    }
    let runtime = current_thread_runtime();
    let (_dir, path) = runtime.block_on(write_store_file(
        subjects_of_ten(),
        LayoutStrategy::Dictionary,
        vec![],
    ));
    let store = runtime.block_on(Open::Mapped.open(&path)).unwrap();
    let read = || runtime.block_on(store.code_columns_gathered()).unwrap();
    read();
    let (codes, zeroed) = zeroed_allocations(read);
    assert_eq!(codes.map(|column| column.len()), [20_000; 4]);
    assert_eq!(zeroed, 0, "buffers the allocator zeroed");
    // The meter sees the read's buffers: its four columns' codes at least.
    let (_, grown) = peak_growth(read);
    assert!(grown >= 4 * 20_000 * 8, "{grown} bytes held");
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
/// windows of ids, and reads each window small enough for point reads
/// point by point straight into code buffers, as a small view's whole read
/// is, with no row struct built and read back: with no index, a predicate's
/// rows, a tenth of the base, scattered through it.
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
        let tag = open.to_string();
        let view = store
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
