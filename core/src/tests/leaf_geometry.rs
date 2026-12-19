//! The leaf geometry of the columns a store writes: how many rows each flat
//! leaf of a column holds. Vortex coalesces a column to 1 MiB uncompressed
//! per leaf, which holds 131,072 `u64` values; `child_strategy` writes the id
//! columns (term codes and row ids) at 2 MiB, 262,144 rows per leaf for a
//! plain column, keeps a dictionary's codes at the stock 1 MiB, and leaves
//! every other column on the stock strategy. The code columns' encodings are
//! ones the probes read in place: no FastLanes delta, and one
//! frame-of-reference reference an array.

use std::sync::Arc;

use super::*;
use crate::io::container::{self, ONE_MEG, child_strategy, child_strategy_with, id_fields};
use vortex_array::IntoArray as _;
use vortex_array::arrays::StructArray;
use vortex_array::dtype::FieldNames;
use vortex_array::validity::Validity;
use vortex_buffer::{Buffer, ByteBuffer};
use vortex_file::OpenOptionsSessionExt as _;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::flat::Flat;

/// `rows` cut into leaves of `per_leaf`: the full leaves, then the rest.
fn cut(rows: u64, per_leaf: u64) -> Vec<u64> {
    let mut leaves = vec![per_leaf; (rows / per_leaf) as usize];
    if !rows.is_multiple_of(per_leaf) {
        leaves.push(rows % per_leaf);
    }
    leaves
}

/// The row counts of a column's flat leaves, in row order. A zone-mapped
/// column is read through its data child; a dictionary-encoded one through
/// its codes, whose leaves are the ones its rows are cut into.
fn leaf_rows(node: &LayoutRef) -> Vec<u64> {
    if node.is::<Flat>() {
        return vec![node.row_count()];
    }
    let names: Vec<Arc<str>> = node.child_names().collect();
    let children = node.children().unwrap();
    let pick = |wanted: &str| names.iter().position(|name| name.as_ref() == wanted);
    if let Some(data) = pick("data") {
        return leaf_rows(&children[data]);
    }
    if let Some(codes) = pick("codes") {
        return leaf_rows(&children[codes]);
    }
    children.iter().flat_map(leaf_rows).collect()
}

/// Each column of `child`, by name, with its leaves' row counts.
fn column_leaves(child: &LayoutRef) -> Vec<(String, Vec<u64>)> {
    child
        .child_names()
        .zip(child.children().unwrap())
        .map(|(name, column)| (name.to_string(), leaf_rows(&column)))
        .collect()
}

/// The leaves of every column of every child of the store file `bytes`,
/// keyed `child/column`.
fn store_leaves(bytes: Vec<u8>) -> Vec<(String, Vec<u64>)> {
    let file = crate::session::VORTEX_SESSION
        .open_options()
        .open_buffer(ByteBuffer::from(bytes))
        .unwrap();
    let root = file.footer().layout().clone();
    root.child_names()
        .zip(root.children().unwrap())
        .filter(|(name, _)| name.as_ref() != container::DICT_COMPONENT_NAME)
        .flat_map(|(name, child)| {
            column_leaves(&child)
                .into_iter()
                .map(move |(column, leaves)| (format!("{name}/{column}"), leaves))
        })
        .collect()
}

/// A quad-table-shaped struct of `rows` rows: `s` unique and ascending (a
/// plain u64 column), `p` of 1,000 values spread over the whole u32 range (a
/// u64 column that dictionary-encodes, with u16 codes), beside a u64 `rid`
/// (unique, so plain).
fn table(rows: u64) -> vortex_array::ArrayRef {
    let s: Buffer<u64> = (0..rows).collect();
    let p: Buffer<u64> = (0..rows).map(|i| (i % 1_000) * 4_000_000).collect();
    let rid: Buffer<u64> = (0..rows).rev().collect();
    StructArray::try_new(
        FieldNames::from(["s", "p", "rid"]),
        vec![s.into_array(), p.into_array(), rid.into_array()],
        rows as usize,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

/// `rows` written as a store's quad child through `strategy`.
async fn written(
    rows: vortex_array::ArrayRef,
    strategy: Arc<dyn vortex_layout::LayoutStrategy>,
) -> Vec<u8> {
    let dtype = rows.dtype().clone();
    let mut bytes = Vec::new();
    container::write_store(
        &crate::session::VORTEX_SESSION,
        &mut bytes,
        vortex_array::stream::ArrayStreamAdapter::new(dtype, futures::stream::iter([Ok(rows)])),
        strategy,
        false,
        Vec::new(),
    )
    .await
    .unwrap();
    bytes
}

/// The u64 code and row-id columns `child_strategy` writes have the leaves
/// the same columns had as u32 under the stock strategy — the geometry
/// before the widening: 262,144 rows per plain leaf (the stock 1 MiB would
/// cut a u64 one at 131,072), 524,288 per leaf of a dictionary's u16 codes,
/// which stay at 1 MiB. 600,000 rows reach past one leaf of each.
#[tokio::test]
async fn id_columns_keep_their_u32_rows_per_leaf() {
    let rows = 600_000;
    let wide = table(rows);
    let leaves = store_leaves(written(wide.clone(), child_strategy(wide.dtype(), None)).await);
    assert_eq!(
        leaves,
        vec![
            ("quad-source/s".to_string(), cut(rows, 262_144)),
            ("quad-source/p".to_string(), cut(rows, 524_288)),
            ("quad-source/rid".to_string(), cut(rows, 262_144)),
        ]
    );
}

/// At 1 MiB for both targets the id-column override is the stock pipeline,
/// byte for byte, over plain and dictionary-encoded columns — so an upgrade
/// that changes Vortex's stock pipeline fails here rather than leaving the id
/// columns on a stale copy of it. (The two stock steps the override leaves
/// out are pinned on their own, by
/// `id_column_override_leaves_out_the_constant_step_and_fallback_dictionaries`.)
/// 600,000 rows cut the plain columns into
/// five 1 MiB leaves and the dictionary-encoded column's u16 codes into two,
/// so the coalescing of both the plain data and the dictionary codes is
/// compared across a leaf boundary.
#[tokio::test]
async fn id_column_override_at_one_mebibyte_is_the_stock_pipeline() {
    let rows = 600_000;
    let wide = table(rows);
    let stock = written(wide.clone(), container::default_child_strategy()).await;
    let overridden = written(
        wide.clone(),
        child_strategy_with(wide.dtype(), ONE_MEG, ONE_MEG, None),
    )
    .await;
    assert_eq!(overridden.len(), stock.len());
    assert!(overridden == stock, "the override writes the stock bytes");
    assert_eq!(
        store_leaves(stock),
        vec![
            ("quad-source/s".to_string(), cut(rows, 131_072)),
            ("quad-source/p".to_string(), cut(rows, 524_288)),
            ("quad-source/rid".to_string(), cut(rows, 131_072)),
        ],
        "the comparison crosses a leaf of each column"
    );
}

/// A quad-table-shaped struct of `rows` rows whose columns reach the two
/// steps of the stock pipeline the id-column override leaves out: `g` holds
/// one graph in every row, as a triples-only store's graph column does, and
/// `o` holds unique values in its first 8,192 rows (the block the dictionary
/// step probes, so the column is not dictionary-encoded) and then 48 values
/// spread over the `u64` range, which an integer dictionary compresses
/// best. `s` (unique, ascending, plain) is written alike both ways.
fn deviating_table(rows: u64) -> vortex_array::ArrayRef {
    let s: Buffer<u64> = (0..rows).collect();
    let o: Buffer<u64> = (0..rows)
        .map(|i| {
            if i < 8_192 {
                i
            } else {
                (i % 48) * 300_000_000_000
            }
        })
        .collect();
    let g: Buffer<u64> = (0..rows).map(|_| 7).collect();
    StructArray::try_new(
        FieldNames::from(["s", "o", "g"]),
        vec![s.into_array(), o.into_array(), g.into_array()],
        rows as usize,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

/// The encodings of the quad child's `column` in the store file `bytes`,
/// one tree a scan chunk, each chunk in its stored encoding.
async fn column_encodings(bytes: Vec<u8>, column: &str) -> Vec<String> {
    let file = crate::session::VORTEX_SESSION
        .open_options()
        .open_buffer(ByteBuffer::from(bytes))
        .unwrap();
    let root = file.footer().layout().clone();
    let child = |node: &LayoutRef, wanted: &str| {
        node.child_names()
            .zip(node.children().unwrap())
            .find(|(name, _)| name.as_ref() == wanted)
            .unwrap_or_else(|| panic!("no {wanted} child"))
            .1
    };
    let quads = child(&root, "quad-source");
    let reader = child(&quads, column)
        .new_reader(
            column.into(),
            file.segment_source(),
            &crate::session::VORTEX_SESSION,
            &Default::default(),
        )
        .unwrap();
    crate::io::read::scan_reader_chunks(reader)
        .await
        .unwrap()
        .iter()
        .map(|chunk| format!("{}", chunk.display_tree_encodings_only()))
        .collect()
}

/// The two steps of Vortex's stock pipeline (vortex-file 0.97) the id-column
/// override leaves out on purpose, so that at 1 MiB and 1 MiB it differs from
/// the stock pipeline in these columns only, and an upgrade that changes
/// either step shows here:
///
/// - a column with one value in every row: the stock pipeline writes it as
///   one constant leaf, unzoned, where the override writes it as any other
///   column, zoned 8,192 rows a zone and coalesced into 1 MiB leaves, so a
///   graph column's zones still record its graph;
/// - a column the dictionary step does not encode: the stock fallback
///   compressor may encode its chunks as integer dictionaries, whose codes
///   follow the order the encoder met the values in, not the values' order,
///   so the probes could not walk them in place; the override's fallback
///   leaves integer dictionaries out, as it leaves out FastLanes delta.
#[tokio::test]
async fn id_column_override_leaves_out_the_constant_step_and_fallback_dictionaries() {
    let rows = 300_000;
    let table = deviating_table(rows);
    let stock = written(table.clone(), container::default_child_strategy()).await;
    let overridden = written(
        table.clone(),
        child_strategy_with(table.dtype(), ONE_MEG, ONE_MEG, None),
    )
    .await;

    let plain = cut(rows, 131_072);
    assert_eq!(
        store_leaves(stock.clone()),
        vec![
            ("quad-source/s".to_string(), plain.clone()),
            ("quad-source/o".to_string(), plain.clone()),
            ("quad-source/g".to_string(), vec![rows]),
        ],
        "the stock pipeline writes the constant column as one leaf"
    );
    assert_eq!(
        store_leaves(overridden.clone()),
        vec![
            ("quad-source/s".to_string(), plain.clone()),
            ("quad-source/o".to_string(), plain.clone()),
            ("quad-source/g".to_string(), plain),
        ],
        "the override cuts the constant column as any other"
    );

    let dictionaries = |trees: &[String]| {
        trees
            .iter()
            .filter(|tree| tree.contains("vortex.dict"))
            .count()
    };
    let stock_o = column_encodings(stock, "o").await;
    let overridden_o = column_encodings(overridden, "o").await;
    assert!(
        dictionaries(&stock_o) > 0,
        "the stock fallback encodes some chunk as an integer dictionary:\n{stock_o:#?}"
    );
    assert_eq!(
        dictionaries(&overridden_o),
        0,
        "the override's fallback leaves integer dictionaries out:\n{overridden_o:#?}"
    );
}

/// A table of `rows` rows whose columns reach every step of the stock leaf
/// pipeline: `s` distinct strings, which the dictionary step turns down for
/// its fallback; `p` twelve strings, dictionary-encoded; `g` one string in
/// every row, the constant step's; `o_lang` a nullable string, a tag every
/// third row; and `o_kind` a `u8`.
fn string_table(rows: u64) -> vortex_array::ArrayRef {
    use vortex_array::arrays::VarBinViewArray;

    let s = (0..rows).map(|i| format!("<http://example.org/s/{i:08}>"));
    let p = (0..rows).map(|i| format!("<http://example.org/p/{}>", i % 12));
    let g = (0..rows).map(|_| "<http://example.org/g>");
    let lang = (0..rows).map(|i| {
        i.is_multiple_of(3)
            .then_some(["en", "fr", "de"][(i % 9 / 3) as usize])
    });
    let kind: Buffer<u8> = (0..rows).map(|i| (i % 4) as u8).collect();
    StructArray::try_new(
        FieldNames::from(["s", "p", "g", "o_lang", "o_kind"]),
        vec![
            VarBinViewArray::from_iter_str(s).into_array(),
            VarBinViewArray::from_iter_str(p).into_array(),
            VarBinViewArray::from_iter_str(g).into_array(),
            VarBinViewArray::from_iter_nullable_str(lang).into_array(),
            kind.into_array(),
        ],
        rows as usize,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

/// The string columns' pipeline a build writes with (`child_strategy` with
/// a concurrency) is the stock one, byte for byte, one chunk in compression
/// at a time or four: over a table whose columns reach the dictionary step,
/// its fallback and the constant step across several 1 MiB leaves, and over
/// a small build's Default and TypedObject quad tables and their
/// `index:posg` children (strings beside the `rid` id column).
#[tokio::test]
async fn string_columns_write_what_the_stock_pipeline_writes() {
    use crate::store::builders::{BuildSizes, sorted_stream};
    use crate::store::indexes::IndexType;

    let mut tables = vec![("synthetic".to_string(), string_table(200_000))];
    for layout in [LayoutStrategy::Default, LayoutStrategy::TypedObject] {
        let built = sorted_stream::build_array(
            Box::new(quad_stream(super::spill_runs::spill_quads())),
            layout,
            vec![IndexType::SecondaryByCopy],
            BuildSizes::DEFAULT,
        )
        .await
        .unwrap();
        tables.push((format!("{layout:?} quads"), built.array.clone()));
        let posg = (built.components.iter())
            .find(|child| child.identity.name == "index:posg")
            .unwrap();
        tables.push((
            format!("{layout:?} posg"),
            posg.rows().unwrap().clone().into_array(),
        ));
    }
    assert!(
        store_leaves(
            written(
                tables[0].1.clone(),
                child_strategy(tables[0].1.dtype(), None)
            )
            .await
        )
        .iter()
        .any(|(_, leaves)| leaves.len() > 2),
        "the synthetic table spans several leaves"
    );
    for (name, rows) in tables {
        let stock = written(rows.clone(), child_strategy(rows.dtype(), None)).await;
        for c in [1, 4] {
            let concurrency = std::num::NonZeroUsize::new(c);
            let got = written(rows.clone(), child_strategy(rows.dtype(), concurrency)).await;
            assert_eq!(got.len(), stock.len(), "{name} at {c}");
            assert!(got == stock, "{name} at {c}: the stock bytes");
        }
    }
}

/// Only the id fields take the override: non-nullable u64 columns named
/// `s`, `p`, `o`, `g` or `val` (term codes) or `rid` (row ids) — not string
/// columns of the same names, not narrower or nullable integers, not other
/// columns — so a Default-layout table's strings are written by the stock
/// strategy, and its index children's row ids by the override.
#[test]
fn only_id_fields_take_the_override() {
    use crate::store::schema::{is_code_field, is_id_field, is_row_id_field};
    use vortex_array::dtype::{DType, Nullability, PType, StructFields};

    let u64_dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let u32_dtype = DType::Primitive(PType::U32, Nullability::NonNullable);
    let utf8 = DType::Utf8(Nullability::NonNullable);
    for name in ["s", "p", "o", "g", "val"] {
        assert!(is_code_field(name, &u64_dtype), "{name}");
        assert!(!is_code_field(name, &u32_dtype), "{name}");
        assert!(!is_code_field(name, &utf8), "{name}");
        assert!(!is_row_id_field(name, &u64_dtype), "{name}");
    }
    assert!(is_row_id_field("rid", &u64_dtype));
    assert!(!is_row_id_field("rid", &u32_dtype));
    assert!(!is_code_field("rid", &u64_dtype));
    for name in ["o_kind", "o_value", "_dict_term"] {
        assert!(!is_id_field(name, &u64_dtype), "{name}");
    }
    for name in ["s", "rid"] {
        assert!(is_id_field(name, &u64_dtype), "{name}");
        assert!(!is_id_field(
            name,
            &DType::Primitive(PType::U64, Nullability::Nullable)
        ));
    }

    let names =
        |dtype: &DType| -> Vec<String> { id_fields(dtype).iter().map(|n| n.to_string()).collect() };
    let table = |fields: &[(&str, &DType)]| {
        DType::Struct(
            StructFields::new(
                FieldNames::from_iter(fields.iter().map(|(name, _)| *name)),
                fields.iter().map(|(_, dtype)| (*dtype).clone()).collect(),
            ),
            Nullability::NonNullable,
        )
    };
    // A Dictionary-layout index child: its codes and its row ids.
    assert_eq!(
        names(&table(&[
            ("p", &u64_dtype),
            ("o", &u64_dtype),
            ("rid", &u64_dtype),
            ("val", &u64_dtype),
        ])),
        ["p", "o", "rid", "val"]
    );
    // A Default-layout index child: its row ids only.
    assert_eq!(
        names(&table(&[("val", &utf8), ("rid", &u64_dtype)])),
        ["rid"]
    );
    // A Default-layout quad table: strings under the code names.
    assert!(
        names(&table(&[
            ("s", &utf8),
            ("p", &utf8),
            ("o", &utf8),
            ("g", &utf8)
        ]))
        .is_empty()
    );
    assert!(names(&u64_dtype).is_empty(), "a bare column is no table");
}

/// The three paths that write a store's children — the out-of-core
/// builder's quad table and merged index children, and an in-memory store's
/// serialization of its quad table and index components — all route the
/// plain id columns through the override: 140,000 rows fit one leaf of a
/// plain u64 column there, where the stock 1 MiB would cut two (131,072 and
/// 8,928). Subjects are unique and each object is its quad's subject, so
/// every `s` and `o` column, the reference index's object values and every
/// row-id column are plain columns.
#[tokio::test]
async fn every_store_write_path_takes_the_id_column_override() {
    let rows = 140_000usize;
    let quads: Vec<Quad> = (0..rows)
        .map(|i| {
            let subject = format!("http://example.org/s{i:06}");
            Quad::new(
                NamedNode::new(&subject).unwrap(),
                iri(&format!("p{}", i % 3)),
                NamedNode::new(&subject).unwrap(),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let indexes = ALL_INDEX_TYPES.to_vec();
    let leaves_of = |leaves: &[(String, Vec<u64>)], key: &str| {
        leaves
            .iter()
            .find(|(name, _)| name == key)
            .unwrap_or_else(|| panic!("{key} in {leaves:?}"))
            .1
            .clone()
    };

    // The out-of-core builder, straight to a file.
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, indexes).await;
    let streamed = store_leaves(std::fs::read(&path).unwrap());
    // An in-memory store's serialization: its quad table and components.
    let store = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let serialized = store_leaves(store.to_bytes().await.unwrap());

    for (label, leaves) in [("streamed", &streamed), ("serialized", &serialized)] {
        for key in [
            "quad-source/s",
            "quad-source/o",
            "index:posg/s",
            "index:posg/o",
            "index:ospg/s",
            "index:ospg/o",
            "index:ref-o/val",
            "index:posg/rid",
            "index:ospg/rid",
            "index:ref-o/rid",
            "index:ref-p/rid",
        ] {
            assert_eq!(leaves_of(leaves, key), [rows as u64], "{label}: {key}");
        }
    }
}

/// The store's own files keep their code columns on the encodings the
/// probes read in place: no FastLanes delta in the quad child or the index
/// children, however well it would compress a sorted column. The adoption
/// keeps wire encodings the probes bind (delta included), so the trees seen
/// here are the writer's.
#[tokio::test]
async fn test_written_code_columns_avoid_delta() {
    let graphs: Vec<GraphName> = (0..4).map(|i| iri_graph(&format!("g{i}"))).collect();
    let quads = graph_modular_quads(32_768, 5, 32, 1024, &graphs);
    let store = streamed_store(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let bytes = store.to_bytes().await.unwrap();
    let adopted = VortexRdfStore::from_bytes_owned(bytes).await.unwrap();
    let parts = adopted.to_serializable_parts().await.unwrap();
    let mut trees = vec![(
        "quads".to_string(),
        format!("{}", parts.array.display_tree_encodings_only()),
    )];
    for component in &parts.components {
        use vortex_array::IntoArray as _;
        let rows = component.rows().unwrap().clone().into_array();
        trees.push((
            component.identity.name.to_string(),
            format!("{}", rows.display_tree_encodings_only()),
        ));
    }
    for (name, tree) in &trees {
        assert!(
            !tree.contains("fastlanes.delta"),
            "{name} carries a delta-encoded column:\n{tree}"
        );
    }
    // A 32 Ki-row sorted subject column is what the stock cascade would
    // delta-encode; the pinned edition leaves delta out, so it stays on a
    // word-addressable encoding.
    let quads_tree = &trees[0].1;
    assert!(
        [
            "fastlanes.bitpacked",
            "fastlanes.for",
            "vortex.runend",
            "vortex.sequence"
        ]
        .iter()
        .any(|id| quads_tree.contains(id)),
        "quads tree:\n{quads_tree}"
    );
}

/// The store's own files keep frame-of-reference on one reference per
/// array: the pinned core edition the store writes with leaves out the
/// per-chunk wire form (`fastlanes.for.v2`), whose bounds searches the chunk
/// probes can only answer through the composed values.
/// The guard bites: with that form admitted, some of the fixture's
/// frame-of-reference arrays take a reference per 1,024 rows.
#[tokio::test]
async fn test_written_frame_of_reference_keeps_one_reference() {
    use vortex::encodings::fastlanes::{FoR, FoRArrayExt as _};
    use vortex_array::{ArrayRef, IntoArray as _};

    /// `(single, per_chunk)`: the frame-of-reference nodes in `array`'s
    /// tree with one reference, and with a reference per chunk.
    fn for_nodes(array: &ArrayRef, counts: &mut (usize, usize)) {
        if let Some(view) = array.as_opt::<FoR>() {
            if view.references().is_global() {
                counts.0 += 1;
            } else {
                counts.1 += 1;
            }
        }
        for child in array.children() {
            for_nodes(&child, counts);
        }
    }

    let graphs: Vec<GraphName> = (0..4).map(|i| iri_graph(&format!("g{i}"))).collect();
    let quads = graph_modular_quads(32_768, 5, 32, 1024, &graphs);
    let store = streamed_store(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let bytes = store.to_bytes().await.unwrap();
    let adopted = VortexRdfStore::from_bytes_owned(bytes).await.unwrap();
    let parts = adopted.to_serializable_parts().await.unwrap();
    let mut counts = (0, 0);
    for_nodes(&parts.array, &mut counts);
    for component in &parts.components {
        for_nodes(&component.rows().unwrap().clone().into_array(), &mut counts);
    }
    let (single, per_chunk) = counts;
    assert_eq!(
        per_chunk, 0,
        "{per_chunk} frame-of-reference nodes carry per-chunk references"
    );
    assert!(single > 0, "the fixture wrote no frame-of-reference column");
}
