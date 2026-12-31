//! The builders: chunk-boundary behaviour of the streaming builder, the
//! spill-and-merge path of the streaming one, the file writer's ordering,
//! the sorted stamp a build leaves on its subject column, the one store
//! every builder makes of an empty dataset, and the push-based sink's wire
//! form, the in-memory builder's.

use super::*;
use crate::store::builders::{BuildSizes, sorted_stream};

/// The chunk-boundary harness: `sorted_stream`'s chunk stream at chunk_size
/// 3 over the 10 given quads must split as [3, 3, 3, 1], whatever the
/// `layout`. Hands back the collected chunks — plus the dictionary the
/// stream carried beside them, for the Dictionary layout — for the callers'
/// layout-specific follow-up assertions.
async fn run_chunk_boundary_builder(
    layout: LayoutStrategy,
    quads: &[Quad],
) -> (
    Vec<vortex_array::ArrayRef>,
    Option<std::sync::Arc<crate::store::layouts::dictionary::TermDictionary>>,
) {
    let built = sorted_stream::build_chunk_stream(
        Box::new(quad_stream(quads.to_vec())),
        layout,
        vec![],
        BuildSizes::uniform(3),
        None,
    )
    .await
    .unwrap_or_else(|e| panic!("sorted_stream: {e}"));
    let dict = built.dict.clone().map(|dict| dict.into_resident().unwrap());
    let chunks: Vec<_> = built
        .chunks
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|c| c.unwrap_or_else(|e| panic!("sorted_stream: {e}")))
        .collect();
    let lens: Vec<usize> = chunks.iter().map(|c| c.len()).collect();
    assert_eq!(lens, [3, 3, 3, 1], "sorted_stream: unexpected chunk sizes");
    (chunks, dict)
}

#[tokio::test]
async fn test_default_streaming_chunk_boundaries() {
    // Quads fed in REVERSE subject order; the builder must emit
    // globally sorted output across chunk boundaries.
    let quads: Vec<Quad> = (0..10)
        .rev()
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:02}", i),
                "http://example.org/p",
                "o",
                GraphName::DefaultGraph,
            )
        })
        .collect();

    let (chunks, _) = run_chunk_boundary_builder(LayoutStrategy::Default, &quads).await;
    // Decode all chunks in order and verify global subject sort.
    let subjects: Vec<String> = chunks
        .iter()
        .flat_map(|c| {
            use store::layouts::{ChunkDecode as _, ResolvedLayout};
            Quad::decode(&ResolvedLayout::Default, c)
        })
        .map(|q| q.unwrap().subject.to_string())
        .collect();
    let mut sorted = subjects.clone();
    sorted.sort();
    assert_eq!(
        subjects, sorted,
        "sorted_stream: output not globally sorted"
    );
    assert_eq!(subjects.len(), 10, "sorted_stream: wrong quad count");
    if let vortex_array::dtype::DType::Struct(fields, _) = chunks[0].dtype() {
        let names: Vec<&str> = fields.names().iter().map(|n| n.as_ref()).collect();
        assert_eq!(names, ["s", "p", "o", "g"], "sorted_stream");
    } else {
        panic!("sorted_stream: expected struct dtype");
    }
}

#[tokio::test]
async fn test_dictionary_streaming_chunk_boundaries() {
    let quads = dictionary_test_quads();

    let (chunks, dict) = run_chunk_boundary_builder(LayoutStrategy::Dictionary, &quads).await;
    // Reassemble and decode through a store: the chunks hold bare codes, and
    // the dictionary the stream carried beside them is handed back with the
    // reassembled array — all chunks' codes must reference that same global
    // dictionary.
    let dtype = chunks[0].dtype().clone();
    let arr = crate::store::array::chunked_or_single(chunks, dtype).unwrap();
    let store = VortexRdfStore::from_built(crate::store::builders::BuiltArray {
        array: arr,
        components: Vec::new(),
        dict,
        predicate_stats: None,
    })
    .unwrap();
    assert_eq!(store.layout(), LayoutStrategy::Dictionary, "sorted_stream");
    let decoded: Vec<Quad> = store.quads().try_collect().await.unwrap();
    assert_eq!(
        quad_strings(&decoded),
        quad_strings(&quads),
        "sorted_stream: bad roundtrip"
    );
}

/// With a chunk size far below the dataset the streaming ingest spills
/// several runs, so the quad merge and every index family's `(value, row id)`
/// sort take the spill-and-K-way-merge branch: the chunks come out `[3; 8]`,
/// every quad survives in global subject order, and the merged index columns
/// still route P, O and PO matches to their exact selectivities — under the
/// string layout and the code layout (whose index children carry codes
/// against the merged dictionary) alike.
#[tokio::test]
async fn test_sorted_streaming_spilled_indexes_match_in_memory() {
    let indexes = ALL_INDEX_TYPES.to_vec();
    // Fed in reverse so nothing is accidentally in order, and wide enough
    // (24 quads over a chunk size of 3) to force 8 runs.
    let mut quads = modular_quads(24, 3, 4);
    quads.reverse();

    for layout in [LayoutStrategy::Default, LayoutStrategy::Dictionary] {
        // The quad chunk stream is primary-only (index families stream as
        // native components of their own); chunk sizes still follow the
        // merge windows.
        let built = sorted_stream::build_chunk_stream(
            Box::new(quad_stream(quads.clone())),
            layout,
            indexes.clone(),
            BuildSizes::uniform(3),
            None,
        )
        .await
        .expect("spilled build");
        assert_eq!(
            built.components.len(),
            4,
            "{layout:?}: posg/ospg/ref-o/ref-p components"
        );
        let chunks: Vec<_> = built
            .chunks
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|c| c.expect("chunk"))
            .collect();
        assert_eq!(
            chunks.iter().map(|c| c.len()).collect::<Vec<_>>(),
            [3, 3, 3, 3, 3, 3, 3, 3],
            "{layout:?}: unexpected chunk sizes"
        );

        // The materializing path re-glues the streamed components into the
        // in-memory build, index routing included.
        let built = sorted_stream::build_array(
            Box::new(quad_stream(quads.clone())),
            layout,
            indexes.clone(),
            BuildSizes::uniform(3),
        )
        .await
        .expect("spilled array build");
        let store = VortexRdfStore::from_built(built).unwrap();
        assert_eq!(store.layout(), layout);
        assert_eq!(store.indexes(), &indexes[..]);

        // Every quad survived the spill round-trip, in global subject order.
        let decoded: Vec<Quad> = store.quads().try_collect().await.unwrap();
        let mut expected = quad_strings(&quads);
        expected.sort();
        assert_eq!(quad_strings(&decoded), expected, "{layout:?}");

        // And the index columns the spill merge emitted actually route: the
        // same selectivities the single-run copy-index test asserts.
        let p1 = iri("p1");
        let o1 = plain_literal("object 1");
        for (tag, pp, po, want) in [
            ("P", Some(&p1), None, 8),
            ("O", None, Some(&o1), 6),
            ("PO", Some(&p1), Some(&o1), 2),
        ] {
            assert_eq!(
                matched_size(&store, None, pp, po, None).await,
                want,
                "{layout:?}: {tag}"
            );
        }
    }
}

/// An empty input through the streaming builder yields an empty store that
/// still declares the requested index set, under every layout.
#[tokio::test]
async fn test_sorted_stream_empty_dataset() {
    for layout in LAYOUTS {
        for indexes in [vec![], ALL_INDEX_TYPES.to_vec()] {
            let built = sorted_stream::build_array(
                Box::new(quad_stream(vec![])),
                layout,
                indexes.clone(),
                BuildSizes::uniform(3),
            )
            .await
            .unwrap_or_else(|e| panic!("{layout:?}/{indexes:?}: {e}"));
            assert_eq!(built.array.len(), 0, "{layout:?}/{indexes:?}");
            assert_eq!(
                built.components.len(),
                2 * indexes.len(),
                "{layout:?}/{indexes:?}: two components per index kind"
            );
            let store = VortexRdfStore::from_built(built).unwrap();
            assert_eq!(store.layout(), layout);
            assert_eq!(store.indexes(), indexes.as_slice());
            assert_eq!(store.size().await.unwrap(), 0, "{layout:?}/{indexes:?}");
            let p = iri("p0");
            assert_eq!(
                matched_size(&store, None, Some(&p), None, None).await,
                0,
                "{layout:?}/{indexes:?}"
            );
        }
    }
}

/// An empty dataset is the same store whichever builder makes it: the
/// streaming writer's bytes are what the out-of-core and in-memory builds,
/// and under the Dictionary layout the push sink, serialize to, under every
/// layout and index set, and each build reports its rows sorted.
#[tokio::test]
async fn test_builders_agree_on_an_empty_dataset() {
    for layout in LAYOUTS {
        for indexes in index_sets() {
            let who = format!("{layout:?} / {indexes:?}");
            let mut written = Vec::new();
            quads_stream_to_vortex_writer(
                quad_stream(vec![]),
                &mut written,
                layout,
                indexes.clone(),
            )
            .await
            .unwrap();
            let mut builds = vec![
                (
                    "out of core",
                    sorted_stream::build_array(
                        Box::new(quad_stream(vec![])),
                        layout,
                        indexes.clone(),
                        BuildSizes::uniform(3),
                    )
                    .await
                    .unwrap(),
                ),
                (
                    "in memory",
                    build_array::<SortedInMemoryBuilder>(
                        quad_stream(vec![]),
                        layout,
                        indexes.clone(),
                    )
                    .await
                    .unwrap(),
                ),
            ];
            if layout == LayoutStrategy::Dictionary {
                builds.push((
                    "sink",
                    DictionaryQuadSink::new(indexes.clone()).finish().unwrap(),
                ));
            }
            for (builder, built) in builds {
                let store = VortexRdfStore::from_built(built).unwrap();
                assert_eq!(
                    store.view_statistics().sort_order,
                    Some(crate::store::SortOrder::Spog),
                    "{who}: {builder}"
                );
                assert!(
                    store.to_bytes().await.unwrap() == written,
                    "{who}: {builder} serializes otherwise than the writer"
                );
            }
        }
    }
}

/// The writer's output read back through `from_bytes`: quads fed in reverse
/// subject order come out sorted, every row and per-row object intact.
#[tokio::test]
async fn test_writer_sorts_reversed_input() {
    let quads: Vec<Quad> = (0..25)
        .rev()
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:02}", i),
                "http://example.org/p",
                &format!("object value {}", i),
                GraphName::DefaultGraph,
            )
        })
        .collect();

    let mut buffer = Vec::new();
    quads_stream_to_vortex_writer(
        quad_stream(quads),
        &mut buffer,
        LayoutStrategy::Default,
        vec![],
    )
    .await
    .unwrap();

    let store = VortexRdfStore::from_bytes(&buffer).await.unwrap();
    assert_eq!(store.size().await.unwrap(), 25);

    let decoded: Vec<Quad> = store.quads().try_collect().await.unwrap();
    assert_eq!(decoded[0].subject.to_string(), "<http://example.org/s00>");
    assert_eq!(decoded[0].object.to_string(), "\"object value 0\"");
    assert_eq!(decoded[24].subject.to_string(), "<http://example.org/s24>");
    assert_eq!(decoded[24].object.to_string(), "\"object value 24\"");
}

/// Reverse-subject-order quads, so only a genuinely sorting builder may end
/// up with a sorted `s` column.
fn reverse_order_quads() -> Vec<Quad> {
    let mut quads = modular_quads(10, 1, 1);
    quads.reverse();
    quads
}

/// Both sorted builders stamp the `s` column sorted, and the stamp is the
/// binary-search fast path's sole license. The streaming builder stamps it
/// after materializing several chunks into one array.
#[tokio::test]
async fn test_sorted_builders_stamp_is_sorted() {
    let quads = reverse_order_quads();

    let sorted = build_array::<SortedInMemoryBuilder>(
        quad_stream(quads.clone()),
        LayoutStrategy::Default,
        vec![],
    )
    .await
    .unwrap();
    assert!(
        crate::store::array::subject_sorted(&sorted.array),
        "sorted_in_memory: no IsSorted stamp on s"
    );

    let streamed = sorted_stream::build_array(
        Box::new(quad_stream(quads)),
        LayoutStrategy::Default,
        vec![],
        BuildSizes::uniform(3),
    )
    .await
    .unwrap();
    assert!(
        crate::store::array::subject_sorted(&streamed.array),
        "sorted_stream: no IsSorted stamp on s"
    );
}

/// Every field of an index child as strings, by field name: terms as their
/// N-Triples spelling, codes and row ids as numbers.
fn child_table(component: &crate::store::indexes::IndexComponent) -> Vec<(String, Vec<String>)> {
    use crate::store::array::{StrColReader, field_as};
    use vortex_array::VortexSessionExecute as _;
    use vortex_array::arrays::struct_::StructArrayExt as _;
    use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};

    let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
    let rows = component.rows().unwrap();
    rows.names()
        .iter()
        .map(|name| {
            let field = rows.unmasked_field_by_name(name.as_ref()).unwrap();
            let values: Vec<String> =
                if matches!(field.dtype(), vortex_array::dtype::DType::Utf8(_)) {
                    let col: VarBinViewArray = field_as(rows, name.as_ref(), &mut ctx).unwrap();
                    let reader = StrColReader::new(&col);
                    (0..col.len())
                        .map(|i| reader.str_at(i).to_owned())
                        .collect()
                } else {
                    let col: PrimitiveArray = field_as(rows, name.as_ref(), &mut ctx).unwrap();
                    col.as_slice::<u64>().iter().map(u64::to_string).collect()
                };
            (name.to_string(), values)
        })
        .collect()
}

/// The out-of-core build, its runs spilled, emits the very children and rows
/// the in-memory build does, under every layout and index set: the same
/// children in the same order, every field equal row by row, and the same
/// quads in the same order. The quads cycle through the default graph and two
/// named ones, so every key position of a copy child is exercised.
#[tokio::test]
async fn test_spilled_children_equal_in_memory_children() {
    let graphs = [GraphName::DefaultGraph, iri_graph("g1"), iri_graph("g2")];
    let mut quads = graph_modular_quads(24, 2, 3, 4, &graphs);
    quads.reverse();
    quads.extend(quads[..6].to_vec());
    for layout in LAYOUTS {
        for indexes in index_sets() {
            let who = format!("{layout:?} / {indexes:?}");
            let spilled = sorted_stream::build_array(
                Box::new(quad_stream(quads.clone())),
                layout,
                indexes.clone(),
                BuildSizes::uniform(3),
            )
            .await
            .unwrap();
            let in_memory = build_array::<SortedInMemoryBuilder>(
                quad_stream(quads.clone()),
                layout,
                indexes.clone(),
            )
            .await
            .unwrap();
            assert_eq!(
                component_names(&spilled),
                component_names(&in_memory),
                "{who}"
            );
            for (a, b) in spilled.components.iter().zip(&in_memory.components) {
                assert_eq!(child_table(a), child_table(b), "{who}: {}", a.identity.name);
            }
            let rows = |built: BuiltArray| async move {
                let store = VortexRdfStore::from_built(built).unwrap();
                let quads = store.quads_vec().await.unwrap();
                quads.iter().map(ToString::to_string).collect::<Vec<_>>()
            };
            let (spilled_rows, in_memory_rows) = (rows(spilled).await, rows(in_memory).await);
            assert_eq!(spilled_rows.len(), 24, "{who}: the repeats are gone");
            assert_eq!(spilled_rows, in_memory_rows, "{who}");
        }
    }
}

/// A string layout's spilled build stores every spelling it was given, byte
/// for byte: escapes, a language tag, a datatype, blank nodes, a named graph
/// and the default graph. The rows are read as the stored strings, with no
/// parse that could hide another spelling of the same term, and in order.
#[tokio::test]
async fn test_spilled_string_layouts_decode_terms_verbatim() {
    use crate::common::terms::parse_quads_from_reader;
    use crate::store::layouts::{ChunkDecode as _, ResolvedLayout};
    use oxrdfio::RdfFormat;

    let text = concat!(
        "<http://e.org/s> <http://e.org/p> \"a\\\"b\\\\c\" .\n",
        "<http://e.org/s> <http://e.org/p> \"hello\"@en <http://e.org/g> .\n",
        "_:b1 <http://e.org/p> \"5\"^^<http://www.w3.org/2001/XMLSchema#integer> .\n",
        "<http://e.org/s> <http://e.org/q> _:b2 <http://e.org/g> .\n",
        "_:b1 <http://e.org/q> <http://e.org/o> .\n",
        "<http://e.org/t> <http://e.org/p> \"x\\u00e9\\n\" .\n",
    );
    let raws: Vec<crate::store::RawQuad> =
        parse_quads_from_reader(std::io::Cursor::new(text.as_bytes()), RdfFormat::NQuads)
            .try_collect()
            .await
            .unwrap();
    assert_eq!(raws.len(), 6);
    let row = |q: &crate::store::RawQuad| (q.s.clone(), q.p.clone(), q.o.clone(), q.g.clone());
    let mut sorted = raws.clone();
    sorted.sort();
    let expected: Vec<_> = sorted.iter().map(row).collect();
    for (layout, resolved) in [
        (LayoutStrategy::Default, ResolvedLayout::Default),
        (LayoutStrategy::TypedObject, ResolvedLayout::TypedObject),
    ] {
        let built = sorted_stream::build_array(
            Box::new(stream::iter(raws.clone().into_iter().map(Ok))),
            layout,
            ALL_INDEX_TYPES.to_vec(),
            BuildSizes::uniform(2),
        )
        .await
        .unwrap();
        let got: Vec<_> = crate::store::RawQuad::decode(&resolved, &built.array)
            .into_iter()
            .map(|quad| row(&quad.unwrap()))
            .collect();
        assert_eq!(got, expected, "{layout:?}");
    }
}

/// A run spills only past its capacity: exactly that many quads stay one
/// in-memory run and leave the disk alone, without even a run directory,
/// whatever the indexes; one more writes two quad runs. Both builds emit
/// every quad.
#[tokio::test]
async fn test_run_capacity_boundary_spills_only_past_it() {
    for layout in LAYOUTS {
        for (n, indexes, files) in [
            (4usize, vec![], None),
            (4, ALL_INDEX_TYPES.to_vec(), None),
            (5, vec![], Some(2)),
        ] {
            let who = format!("{layout:?} / {indexes:?}, {n} quads");
            let quads = modular_quads(n, 3, 4);
            let rec = Recorder::start();
            let built = sorted_stream::build_chunk_stream(
                Box::new(quad_stream(quads)),
                layout,
                indexes,
                BuildSizes::uniform(4),
                None,
            )
            .await
            .unwrap();
            let runs = spill_dirs(&rec).pop().map(|dir| {
                let names: Vec<String> = std::fs::read_dir(&dir)
                    .unwrap()
                    .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                    .collect();
                assert!(
                    names.iter().all(|name| name.starts_with("quads_run_")),
                    "{who}: {names:?}"
                );
                names.len()
            });
            assert_eq!(runs, files, "{who}");
            let chunks: Vec<_> = built.chunks.try_collect().await.unwrap();
            assert_eq!(chunks.iter().map(|c| c.len()).sum::<usize>(), n, "{who}");
        }
    }
}

/// A build needs a place to spill only once it spills: where no directory can
/// be made, one that fits a run builds all the same, and one that does not
/// fails, its error naming the place and the `VORTEX_RDF_SPILL_DIR` way out
/// and keeping the I/O error's kind.
#[tokio::test]
async fn test_a_build_needs_a_place_to_spill_only_to_spill() {
    // `VORTEX_RDF_SPILL_DIR` outranks the place by design: only assert where
    // it is absent.
    if std::env::var_os("VORTEX_RDF_SPILL_DIR").is_some() {
        eprintln!("skipped: VORTEX_RDF_SPILL_DIR is set");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    // No directory goes under a file, whatever the user running the test may do.
    let place = dir.path().join("file");
    std::fs::write(&place, b"").unwrap();
    let build = |n| {
        sorted_stream::build_chunk_stream(
            Box::new(quad_stream(modular_quads(n, 3, 4))),
            LayoutStrategy::Dictionary,
            ALL_INDEX_TYPES.to_vec(),
            BuildSizes::uniform(4),
            Some((std::ffi::OsStr::new("out.vortex"), &place)),
        )
    };

    let fits = build(4).await.unwrap();
    let chunks: Vec<_> = fits.chunks.try_collect().await.unwrap();
    assert_eq!(chunks.iter().map(|c| c.len()).sum::<usize>(), 4);

    let error = build(5).await.err().expect("nowhere to spill");
    assert!(
        matches!(&error, VortexRdfError::Io(e) if e.kind() == std::io::ErrorKind::NotADirectory),
        "{error}"
    );
    let message = error.to_string();
    assert!(
        message.contains(&format!(
            "spill run directory creation failed in {}: ",
            place.display()
        )),
        "{message}"
    );
    assert!(
        message.ends_with("; set VORTEX_RDF_SPILL_DIR to a writable directory"),
        "{message}"
    );
}

/// An input that fails after runs were spilled fails the build with its
/// error, and the run directory is gone.
#[tokio::test]
async fn test_input_error_after_spilling_removes_the_runs() {
    for layout in LAYOUTS {
        let raws: Vec<_> = modular_quads(10, 3, 4)
            .iter()
            .map(crate::store::RawQuad::from_quad)
            .map(Ok)
            .chain(std::iter::once(Err(VortexRdfError::InvalidInput(
                "boom".to_owned(),
            ))))
            .collect();
        let rec = Recorder::start();
        let result = sorted_stream::build_chunk_stream(
            Box::new(stream::iter(raws)),
            layout,
            ALL_INDEX_TYPES.to_vec(),
            BuildSizes::uniform(3),
            None,
        )
        .await;
        assert!(
            matches!(&result, Err(VortexRdfError::InvalidInput(m)) if m == "boom"),
            "{layout:?}"
        );
        let dir = last_spill_dir(&rec);
        assert!(!dir.exists(), "{layout:?}: {} is left", dir.display());
    }
}

/// The peak spill of an out-of-core build — its run directory once the merge
/// that numbers the rows has run, before any chunk is pulled — is the quads as
/// term ids, 16 bytes each, and the requested families' compact entries (an
/// 8-byte header per run, 12 bytes per reference entry, 20 per copy entry),
/// with no merged copy of the quads, under every layout.
#[tokio::test]
async fn test_peak_spill_is_term_ids_and_compact_entries() {
    for layout in LAYOUTS {
        for indexes in index_sets() {
            let who = format!("{layout:?} / {indexes:?}");
            // 10 distinct quads in runs of 3: 4 runs of each kind (3, 3, 3, 1).
            let rec = Recorder::start();
            let built = sorted_stream::build_chunk_stream(
                Box::new(quad_stream(modular_quads(10, 3, 4))),
                layout,
                indexes.clone(),
                BuildSizes::uniform(3),
                None,
            )
            .await
            .unwrap();
            let dir = last_spill_dir(&rec);
            let files: Vec<(String, u64)> = std::fs::read_dir(&dir)
                .unwrap()
                .map(|e| {
                    let e = e.unwrap();
                    let name = e.file_name().to_string_lossy().into_owned();
                    (name, e.metadata().unwrap().len())
                })
                .collect();
            assert!(
                !files.iter().any(|(name, _)| name.contains("_merged_")),
                "{who}: {files:?}"
            );
            let families = |index| if indexes.contains(&index) { 2 } else { 0 };
            let want = 16 * 10
                + families(IndexType::SecondaryByReference) * (4 * 8 + 10 * 12)
                + families(IndexType::SecondaryByCopy) * (4 * 8 + 10 * 20);
            let total: u64 = files.iter().map(|(_, len)| len).sum();
            assert_eq!(total, want, "{who}: {files:?}");
            let chunks: Vec<_> = built.chunks.try_collect().await.unwrap();
            assert_eq!(chunks.iter().map(|c| c.len()).sum::<usize>(), 10, "{who}");
        }
    }
}

/// The push-based sink and the sorted in-memory builder serialize the same
/// quads to the same bytes: the sink's single-chunk array, dictionary and
/// components are the builder's.
#[tokio::test]
async fn test_dictionary_quad_sink_serializes_like_the_builder() {
    let quads = dictionary_test_quads();
    let mut sink = DictionaryQuadSink::new(vec![IndexType::SecondaryByCopy]);
    for quad in &quads {
        sink.push(crate::store::RawQuad::from_quad(quad));
    }
    let sunk = VortexRdfStore::from_built(sink.finish().unwrap()).unwrap();
    let built = built_store(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    assert_eq!(
        sunk.to_bytes().await.unwrap(),
        built.to_bytes().await.unwrap(),
        "the sink's wire form must be the builder's"
    );
}

/// A sink fed borrowed quads (`push_quad`) builds the bytes a sink fed the
/// same quads spelled out (`push` of `RawQuad::from_quad`) builds, over every
/// kind of term: IRIs and blank nodes in each role, simple, escaped,
/// language-tagged and typed literals (an `xsd:string` one spelled as the
/// simple literal it is), and the default, a named and a blank graph. Only a
/// term seen for the first time is copied out of the sink's spelling buffer.
#[tokio::test]
async fn test_dictionary_quad_sink_interns_borrowed_quads() {
    use crate::store::RawQuad;

    let mut quads = term_kind_quads();
    let s = iri_subject("escapes");
    let p = iri("p1");
    for o in [
        Literal::new_simple_literal("quote \" and newline\n and tab\t"),
        Literal::new_simple_literal("control \u{1} and \u{7f}"),
        Literal::new_typed_literal("typed", oxrdf::vocab::xsd::STRING),
        Literal::new_language_tagged_literal("hello", "EN-gb").unwrap(),
    ] {
        quads.push(Quad::new(s.clone(), p.clone(), o, GraphName::DefaultGraph));
    }
    // Every term again, so each is met a second time.
    quads.extend(dictionary_test_quads());
    quads.extend(dictionary_test_quads());
    let raws: Vec<RawQuad> = quads.iter().map(RawQuad::from_quad).collect();
    let distinct: std::collections::HashSet<&str> = raws
        .iter()
        .flat_map(|q| [q.s.as_str(), q.p.as_str(), q.o.as_str(), q.g.as_str()])
        .collect();

    let indexes = vec![IndexType::SecondaryByCopy];
    let mut spelled = DictionaryQuadSink::new(indexes.clone());
    for raw in raws.iter().cloned() {
        spelled.push(raw);
    }
    let mut borrowed = DictionaryQuadSink::new(indexes);
    let rec = Recorder::start();
    for quad in &quads {
        borrowed.push_quad(quad.as_ref());
    }
    assert_eq!(rec.count(&Event::TermInterned), distinct.len());

    let spelled = VortexRdfStore::from_built(spelled.finish().unwrap()).unwrap();
    let borrowed = VortexRdfStore::from_built(borrowed.finish().unwrap()).unwrap();
    assert_eq!(
        borrowed.to_bytes().await.unwrap(),
        spelled.to_bytes().await.unwrap()
    );
    let mut expected = quad_strings(&quads);
    expected.dedup();
    assert_eq!(view_strings(&borrowed).await, expected);
}
