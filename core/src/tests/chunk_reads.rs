//! The public pieces the bindings compose a chunked read from (a string-layout row chunk decoded as shared quads),
//! and the chunk streams themselves: every stream yields its view's rows in the order the view's reads do, over
//! every index set, residency, tombstone and window (index_order/reads.rs holds which runs stream off their index).
//! A probe of codes is checked in code_probes.rs.

use super::*;

#[tokio::test]
async fn decode_row_chunk_equals_shared_quads() {
    let quads = modular_quads(200, 3, 5);
    for layout in [LayoutStrategy::Default, LayoutStrategy::TypedObject] {
        let (_dir, path) = write_store_file(quads.clone(), layout, vec![]).await;
        for open in [Open::Mapped, Open::Loaded] {
            let store = open.open(&path).await.unwrap();
            let p1 = Probe::parse(None, Some("<http://example.org/p1>"), None, None).unwrap();
            let bound = store.run_probe(&p1).await.unwrap();
            for (view, what) in [(&store, "whole"), (&bound, "p-bound")] {
                let want = view.shared_quads_vec().await.unwrap();
                assert!(!want.is_empty());
                for batch_rows in [1, 7, 65_536] {
                    let tag = format!("{layout:?} {open} {what} at {batch_rows}");
                    assert_eq!(decoded_chunks(view, batch_rows).await, want, "{tag}");
                }
            }
        }
    }
}

#[tokio::test]
async fn decode_row_chunk_refuses_a_dictionary_store() {
    let (_dir, path) =
        write_store_file(modular_quads(20, 3, 5), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let chunk = store.row_chunks(8).unwrap().next().await.unwrap().unwrap();
    let error = store.decode_row_chunk(&chunk).unwrap_err().to_string();
    assert!(
        error.contains("decode_row_chunk decodes string layouts"),
        "{error}"
    );
}

/// A whole read's rows: none for no column or no row, else the first
/// column's length, or the quads'.
#[tokio::test]
async fn quad_rows_count_their_rows() {
    use crate::QuadRows;

    let (_dir, path) =
        write_store_file(modular_quads(20, 3, 5), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let dict = store.dict_reader().unwrap();
    let codes = |columns| QuadRows::Codes {
        columns,
        dict: dict.clone(),
    };
    assert!(codes(Vec::new()).is_empty());
    assert!(QuadRows::Terms(Vec::new()).is_empty());
    assert_eq!(
        codes(vec![vortex_buffer::Buffer::from(vec![3u64, 4, 5]); 2]).len(),
        3
    );
}

/// A probe's row chunks cover every view, in the order and with the rows of
/// the probe read whole, each chunk of at most `batch_rows` rows: a
/// Dictionary store's code columns, a string layout's decoded quads, and a
/// Dictionary view with an append tail (whose tail has no codes) decoded too.
#[tokio::test]
async fn probe_row_chunks_cover_every_view() {
    use crate::{QuadRows, Slot};
    use futures::TryStreamExt as _;

    let tail = [Quad::new(
        iri_subject("tail0"),
        iri("p1"),
        plain_literal("tail object"),
        GraphName::DefaultGraph,
    )];
    let probe = Probe {
        predicate: Some(Slot::Term(iri("p1"))),
        ..Probe::default()
    };
    for layout in [
        LayoutStrategy::Dictionary,
        LayoutStrategy::Default,
        LayoutStrategy::TypedObject,
    ] {
        let (_dir, path) = write_store_file(modular_quads(200, 3, 5), layout, vec![]).await;
        let store = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
        let tailed = store.add_quads(tail.clone()).await.unwrap();
        for (view, what) in [(&store, "whole"), (&tailed, "tailed")] {
            let whole = view.probe_rows(&probe).await.unwrap();
            for batch_rows in [1, 7, 65_536] {
                let tag = format!("{layout:?} {what} at {batch_rows}");
                let chunks: Vec<QuadRows> = view
                    .probe_row_chunks(&probe, &QuadColumn::ALL, batch_rows)
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                let rows: usize = chunks.iter().map(QuadRows::len).sum();
                assert_eq!(rows, whole.len(), "{tag}: the chunks' rows");
                match &whole {
                    QuadRows::Codes { columns: whole, .. } => {
                        let mut got: Vec<Vec<u64>> = vec![Vec::new(); 4];
                        for chunk in &chunks {
                            let QuadRows::Codes { columns, .. } = chunk else {
                                panic!("{tag}: a chunk of terms beside codes read whole");
                            };
                            assert!((1..=batch_rows).contains(&chunk.len()), "{tag}");
                            for (got, column) in got.iter_mut().zip(columns) {
                                got.extend(column.iter().copied());
                            }
                        }
                        let want: Vec<Vec<u64>> =
                            whole.iter().map(|column| column.to_vec()).collect();
                        assert_eq!(got, want, "{tag}");
                    }
                    QuadRows::Terms(whole) => {
                        let mut got = Vec::new();
                        for chunk in chunks {
                            assert!((1..=batch_rows).contains(&chunk.len()), "{tag}");
                            let QuadRows::Terms(quads) = chunk else {
                                panic!("{tag}: a chunk of codes beside terms read whole");
                            };
                            got.extend(quads);
                        }
                        assert_eq!(&got, whole, "{tag}");
                        assert!(
                            got.iter()
                                .any(|quad| quad.s.as_ref() == "<http://example.org/tail0>")
                                == (what == "tailed"),
                            "{tag}: the tail's quad"
                        );
                    }
                }
            }
        }
    }
}

/// The patterns the stream matrix reads on the Dictionary [`stock_file`], each beside whether a by-copy index serves it: one
/// subject, a predicate and an object each bound alone, the default graph (every row), the predicate and object
/// together, the subject with its predicate, and nothing bound.
const MATRIX_PATTERNS: [(&str, [Option<&str>; 4], bool); 7] = [
    (
        "S",
        [Some("<http://example.org/s1234>"), None, None, None],
        false,
    ),
    (
        "P",
        [None, Some("<http://example.org/p2>"), None, None],
        true,
    ),
    ("O", [None, None, Some("\"object 3\""), None], true),
    ("G", [None, None, None, Some("")], false),
    (
        "PO",
        [
            None,
            Some("<http://example.org/p2>"),
            Some("\"object 3\""),
            None,
        ],
        true,
    ),
    (
        "SP",
        [
            Some("<http://example.org/s1234>"),
            Some("<http://example.org/p2>"),
            None,
            None,
        ],
        false,
    ),
    ("all", [None; 4], false),
];

/// Every chunk stream yields its view's rows in the order the view's reads do, row for row, across the shapes a view
/// takes: each index set, both residencies, bound positions served or filtered, tombstones, and a window.
#[tokio::test]
async fn chunk_streams_follow_read_order() {
    for config in IndexConfig::ALL {
        let (_dir, path) = stock_file(LayoutStrategy::Dictionary, config).await;
        for open in [Open::Mapped, Open::Loaded] {
            let store = open.open(&path).await.unwrap();
            // About a fifth of every view's rows tombstoned: p0's and "object 0"'s.
            let tombstoned = store
                .delete_matching(None, Some(&iri("p0")), None, None)
                .await
                .unwrap()
                .delete_matching(None, None, Some(&plain_literal("object 0")), None)
                .await
                .unwrap();
            for (deleted, owner) in [(false, &store), (true, &tombstoned)] {
                for (pattern, [s, p, o, g], copy_serves) in MATRIX_PATTERNS {
                    for window in [None, Some((3, Some(50)))] {
                        let mut probe = Probe::parse(s, p, o, g).unwrap();
                        if let Some((offset, limit)) = window {
                            probe = probe.window(offset, limit);
                        }
                        let view = owner.run_probe(&probe).await.unwrap();
                        let tag = format!(
                            "{} {open} deleted={deleted} {pattern} window={window:?}",
                            config.name()
                        );
                        assert_eq!(
                            served_component(&view).is_some(),
                            copy_serves && config == IndexConfig::Copy,
                            "{tag}: served"
                        );
                        let expected = read_order_codes(&view).await;
                        // One row a chunk is a pull per row: views of at most 256 rows hold the case.
                        for batch_rows in [1, 256, 65_536] {
                            if batch_rows > 1 || expected.len() <= 256 {
                                assert_exports_at(&view, &expected, batch_rows, &tag).await;
                            }
                        }
                        assert_object_subject_chunks(&view, &expected, 256, &tag).await;
                    }
                }
            }
        }
    }
}
