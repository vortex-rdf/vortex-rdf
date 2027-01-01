//! The crate's behavioral test suite, split by area. Shared fixtures live
//! here; each submodule covers one section of behavior.

use super::*;
use crate::io::quads_stream_to_vortex_writer;
use crate::observe::{Event, Recorder};
use crate::store::VortexArrayBuilder;
use crate::store::indexes::ALL_INDEX_TYPES;
use futures::{StreamExt, TryStreamExt, stream};
use oxrdf::{GraphName, Literal, NamedNode, NamedOrBlankNode, Quad, Term};
use std::sync::OnceLock;

mod adoption;
mod aggregate_reads;
mod atomic_write;
mod batches;
mod bound_slot_keeps;
mod build_memory;
mod builders;
mod chained;
mod chunk_reads;
mod chunks;
mod code_probes;
mod dictionary;
mod dictionary_file_backed;
mod dictionary_handle;
// `pub(crate)`: `common::terms`' inline parser tests borrow this module's
// shared escaped-literal case list.
pub(crate) mod escaping;
mod file_backed;
mod file_sorted_runs;
mod found_probes;
pub(crate) mod heap;
mod index_order;
mod indexes;
mod indexes_file;
mod kept_passes;
mod leaf_geometry;
mod listed_reads;
mod locate_codes;
mod located_keeps;
mod located_windows;
mod mapping;
mod masks_first;
mod matching;
mod metadata;
mod names;
mod narrowing;
mod one_code_keeps;
mod open_errors;
mod pending_keeps;
mod planned_keeps;
mod predicate_counts;
mod predicates;
#[cfg(feature = "blocking")]
mod probe_batches;
mod roundtrip;
mod row_limit;
mod same_path;
mod serialization;
mod served_pending_keeps;
mod small_reads;
mod spill_runs;
mod spread;
mod streaming;
mod term_order;
mod unique_quads;
mod value_columns;
mod view_runs;
mod wide_codes;
mod wide_row_ids;
mod zones;

const LAYOUTS: [LayoutStrategy; 3] = [
    LayoutStrategy::Default,
    LayoutStrategy::TypedObject,
    LayoutStrategy::Dictionary,
];

/// A store's index configuration in the suites' fixture matrix: no index,
/// or one family alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IndexConfig {
    NoIndex,
    Copy,
    Reference,
}

impl IndexConfig {
    /// Every configuration, in the order the suites check them.
    const ALL: [IndexConfig; 3] = [
        IndexConfig::NoIndex,
        IndexConfig::Copy,
        IndexConfig::Reference,
    ];

    /// The index set a store of this configuration is built with.
    fn types(self) -> Indexes {
        match self {
            IndexConfig::NoIndex => vec![],
            IndexConfig::Copy => vec![IndexType::SecondaryByCopy],
            IndexConfig::Reference => vec![IndexType::SecondaryByReference],
        }
    }

    /// The configuration as a fixture's tag names it.
    fn name(self) -> &'static str {
        match self {
            IndexConfig::NoIndex => "no-index",
            IndexConfig::Copy => "copy",
            IndexConfig::Reference => "reference",
        }
    }
}

/// Every index set worth building: none, each family alone, both.
fn index_sets() -> Vec<Indexes> {
    IndexConfig::ALL
        .into_iter()
        .map(IndexConfig::types)
        .chain([ALL_INDEX_TYPES.to_vec()])
        .collect()
}

/// The IRI `<http://example.org/{name}>`: the namespace of the suites'
/// terms.
fn iri(name: &str) -> NamedNode {
    NamedNode::new(format!("http://example.org/{name}")).unwrap()
}

/// [`iri`] as a subject.
fn iri_subject(name: &str) -> NamedOrBlankNode {
    NamedOrBlankNode::NamedNode(iri(name))
}

/// [`iri`] as a named graph.
fn iri_graph(name: &str) -> GraphName {
    GraphName::NamedNode(iri(name))
}

/// Graph `k` of a dataset that numbers its graphs: the default graph for 0,
/// `g{k}` for any other `k`.
fn numbered_graph(k: usize) -> GraphName {
    match k {
        0 => GraphName::DefaultGraph,
        k => iri_graph(&format!("g{k}")),
    }
}

/// The plain literal `"{value}"`, as an object.
fn plain_literal(value: &str) -> Term {
    Term::Literal(Literal::new_simple_literal(value))
}

fn make_quad(s: &str, p: &str, o_lit: &str, g: GraphName) -> Quad {
    Quad::new(
        NamedOrBlankNode::NamedNode(NamedNode::new(s).unwrap()),
        NamedNode::new(p).unwrap(),
        plain_literal(o_lit),
        g,
    )
}

/// `n` quads `s{i:02} p{i % p_mod} "object {i % o_mod}"` in the default
/// graph: the suite's stock modular dataset. Subjects are unique and
/// zero-padded to two digits (lexicographic order is numeric order below
/// 100); predicates and objects recur on their moduli, so match
/// selectivities are arithmetic.
pub(crate) fn modular_quads(n: usize, p_mod: usize, o_mod: usize) -> Vec<Quad> {
    (0..n)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:02}", i),
                &format!("http://example.org/p{}", i % p_mod),
                &format!("object {}", i % o_mod),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// Serialize `quads` with `quads_stream_to_vortex_file` into `store.vortex`
/// inside a fresh temp dir, handing back the dir guard beside the path. Keep
/// the `TempDir` alive for the store's lifetime.
pub(crate) async fn write_store_file(
    quads: Vec<Quad>,
    layout: LayoutStrategy,
    indexes: Indexes,
) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.vortex");
    crate::io::quads_stream_to_vortex_file(quad_stream(quads), &path, layout, indexes)
        .await
        .unwrap();
    (dir, path)
}

/// A Dictionary-layout store file holding `quads` out of subject order —
/// rotated left by `rotate` rows — and written without the sorted stamp: the
/// shape a foreign writer's file arrives in. Keep the `TempDir` alive for the
/// store's lifetime.
async fn write_unsorted_store_file(
    quads: &[Quad],
    rotate: usize,
) -> (tempfile::TempDir, std::path::PathBuf) {
    write_unsorted_store(quads, rotate, None).await
}

/// [`write_unsorted_store_file`] with the reference index built over the rows
/// as written: a by-reference run over a base not sorted by subject.
async fn write_unsorted_reference_store_file(
    quads: &[Quad],
    rotate: usize,
) -> (tempfile::TempDir, std::path::PathBuf) {
    write_unsorted_store(quads, rotate, Some(IndexType::SecondaryByReference)).await
}

/// The file behind [`write_unsorted_store_file`] and
/// [`write_unsorted_reference_store_file`], with `index`'s children, if any.
async fn write_unsorted_store(
    quads: &[Quad],
    rotate: usize,
    index: Option<IndexType>,
) -> (tempfile::TempDir, std::path::PathBuf) {
    use crate::store::indexes::IndexInput;
    use crate::store::layouts::dictionary::{self, TermDictionary};

    let mut raws: Vec<crate::store::RawQuad> =
        quads.iter().map(crate::store::RawQuad::from_quad).collect();
    raws.rotate_left(rotate);
    let (dict, code_map) = TermDictionary::from_quads_with_map(&raws).unwrap();
    let codes = dictionary::encode_quads(&raws, &code_map).unwrap();
    let primary = dictionary::build_code_chunk(&codes, 0..raws.len(), false).unwrap();
    let components = match index {
        Some(index) => index.components(IndexInput::Codes(&codes)).unwrap(),
        None => Vec::new(),
    };
    let parts = crate::store::BuiltArray {
        array: primary,
        components,
        dict: Some(std::sync::Arc::new(dict)),
        predicate_stats: None,
    };
    let mut bytes: Vec<u8> = Vec::new();
    crate::io::write::built_stream_to_vortex_writer(parts.into_stream().unwrap(), &mut bytes)
        .await
        .unwrap();
    temp_store_file(&bytes)
}

/// A Dictionary-layout store file holding `quads` in global `s` order and
/// stamped sorted, with every column written as `chunk_rows`-row flat leaves:
/// the multi-leaf columns a large file written by the default strategy has,
/// at a scale a test can afford (the default strategy writes a 160,000-row
/// column as one leaf). Keep the `TempDir` alive for the store's lifetime.
pub(crate) async fn write_chunked_store_file(
    quads: &[Quad],
    chunk_rows: usize,
) -> (tempfile::TempDir, std::path::PathBuf) {
    write_chunked_store(quads, chunk_rows, None, false, None).await
}

/// [`write_chunked_store_file`] with the reference index built as well and
/// its two children written in `chunk_rows`-row flat leaves too — the
/// multi-leaf `val` and `rid` columns of a large file, so that a located run
/// can cross a leaf boundary at a scale a test can afford.
async fn write_chunked_reference_store_file(
    quads: &[Quad],
    chunk_rows: usize,
) -> (tempfile::TempDir, std::path::PathBuf) {
    let index = Some(IndexType::SecondaryByReference);
    write_chunked_store(quads, chunk_rows, index, false, None).await
}

/// The file behind [`write_chunked_store_file`] and
/// [`write_chunked_reference_store_file`], with `index`'s children, if any,
/// written in `chunk_rows`-row flat leaves too; with `flat_dictionary` its
/// dictionary child is one flat struct leaf, a shape the file-backed
/// dictionary declines, so a mapped open holds the dictionary resident. With
/// `unprobed`, one column is written in a shape the chunk probes decline
/// ([`Unprobed`]).
async fn write_chunked_store(
    quads: &[Quad],
    chunk_rows: usize,
    index: Option<IndexType>,
    flat_dictionary: bool,
    unprobed: Option<Unprobed<'_>>,
) -> (tempfile::TempDir, std::path::PathBuf) {
    use crate::io::container::BufferedComponentSource;
    use crate::store::indexes::IndexInput;
    use crate::store::layouts::dictionary::{self, TermDictionary};
    use vortex_array::IntoArray as _;
    use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex_layout::layouts::struct_::StructStrategy;

    let raws: Vec<crate::store::RawQuad> =
        quads.iter().map(crate::store::RawQuad::from_quad).collect();
    let (dict, code_map) = TermDictionary::from_quads_with_map(&raws).unwrap();
    // The rows of a sorted store are in the order of their codes.
    let codes = dictionary::encode_quads(&raws, &code_map).unwrap().sorted();
    let rows = codes.s.len();
    let mut chunks: Vec<vortex_array::ArrayRef> = (0..rows)
        .step_by(chunk_rows)
        .map(|start| {
            let end = (start + chunk_rows).min(rows);
            dictionary::build_code_chunk(&codes, start..end, true).unwrap()
        })
        .collect();
    if let Some(Unprobed::LastChunk(column)) = unprobed {
        let last = chunks.pop().unwrap();
        chunks.push(with_pco_column(last, column));
    }
    let dtype = chunks[0].dtype().clone();
    let leaves = ChunkedLayoutStrategy::new(FlatLayoutStrategy::default());
    let mut dictionary = dict.to_write().unwrap();
    if flat_dictionary {
        dictionary.strategy = std::sync::Arc::new(FlatLayoutStrategy::default());
    }
    let mut components = vec![dictionary];
    if let Some(index) = index {
        // The children's rows in their own sort order (a reference child's
        // the global `(value, row id)` sort of the codes), cut into
        // `chunk_rows`-row chunks; each chunk is one flat leaf of each of its
        // columns.
        for component in index.components(IndexInput::Codes(&codes)).unwrap() {
            let rows = component.rows().unwrap().clone().into_array();
            let mut cut: Vec<vortex_array::ArrayRef> = (0..rows.len())
                .step_by(chunk_rows)
                .map(|start| {
                    rows.slice(start..(start + chunk_rows).min(rows.len()))
                        .unwrap()
                })
                .collect();
            if let Some(Unprobed::IndexLeaf {
                component: name,
                column,
                leaf,
            }) = unprobed
                && component.identity.name == name
            {
                cut[leaf] = with_pco_column(cut[leaf].clone(), column);
            }
            let mut write = component.to_write().unwrap();
            write.source = std::sync::Arc::new(BufferedComponentSource::try_new(cut).unwrap());
            write.strategy = std::sync::Arc::new(StructStrategy::new(
                std::sync::Arc::new(FlatLayoutStrategy::default()),
                std::sync::Arc::new(leaves.clone()),
            ));
            components.push(write);
        }
    }
    let primary: std::sync::Arc<dyn vortex_layout::LayoutStrategy> = match unprobed {
        None | Some(Unprobed::LastChunk(_) | Unprobed::IndexLeaf { .. }) => {
            std::sync::Arc::new(StructStrategy::new(
                std::sync::Arc::new(FlatLayoutStrategy::default()),
                std::sync::Arc::new(leaves),
            ))
        }
        Some(Unprobed::Column(column)) => {
            use vortex_layout::layouts::dict::writer::DictStrategy;
            use vortex_layout::layouts::table::TableStrategy;
            // Every chunk dictionary-encodes, so each level is a dictionary.
            // The strategy's probe sample is its first rows, chunked or
            // sliced, and `dict_encode` takes primitive or string arrays
            // alone, so a chunk is made canonical first.
            let always = |chunk: &vortex_array::ArrayRef, ctx: &mut vortex_array::ExecutionCtx| {
                let chunk = chunk
                    .clone()
                    .execute::<vortex_array::Canonical>(ctx)?
                    .into_array();
                vortex_array::builders::dict::dict_encode(&chunk, ctx).map(|dict| dict.into_array())
            };
            let inner = DictStrategy::new(
                leaves.clone(),
                FlatLayoutStrategy::default(),
                leaves.clone(),
                Default::default(),
                std::sync::Arc::new(always),
            );
            let dict = DictStrategy::new(
                inner,
                FlatLayoutStrategy::default(),
                leaves.clone(),
                Default::default(),
                std::sync::Arc::new(always),
            );
            std::sync::Arc::new(
                TableStrategy::new(
                    std::sync::Arc::new(FlatLayoutStrategy::default()),
                    std::sync::Arc::new(leaves),
                )
                .with_field_writer(
                    vortex_array::dtype::FieldPath::from_name(column),
                    std::sync::Arc::new(dict),
                ),
            )
        }
    };
    let mut bytes: Vec<u8> = Vec::new();
    crate::io::container::write_store(
        &crate::session::VORTEX_SESSION,
        &mut bytes,
        vortex_array::stream::ArrayStreamAdapter::new(
            dtype,
            Box::pin(stream::iter(chunks.into_iter().map(Ok))),
        ),
        primary,
        true,
        components,
    )
    .await
    .unwrap();
    temp_store_file(&bytes)
}

/// A column [`write_chunked_store`] writes in a shape the chunk probes
/// decline: a primary one, or an index child's.
#[derive(Clone, Copy)]
enum Unprobed<'a> {
    /// The column, as a dictionary whose codes are a dictionary again: it
    /// has no chunk probes.
    Column(&'a str),
    /// The column's last chunk alone, pcodec-compressed
    /// ([`with_pco_column`]): the column has chunk probes, and a search finds
    /// that the last chunk has none only when it reaches it.
    LastChunk(&'a str),
    /// Leaf `leaf` of the `column` of the index child `component` alone,
    /// pcodec-compressed too: a read finds that it has no probe only when its
    /// rows reach it.
    IndexLeaf {
        component: &'a str,
        column: &'a str,
        leaf: usize,
    },
}

/// `bytes` written to `store.vortex` in a fresh temp dir, handing back the dir
/// guard beside the path: the file of a test that holds a store's serialized
/// bytes rather than its quads (see [`write_store_file`]). Keep the `TempDir`
/// alive for the file's lifetime.
pub(crate) fn temp_store_file(bytes: &[u8]) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.vortex");
    std::fs::write(&path, bytes).unwrap();
    (dir, path)
}

/// The serialized bytes in `cell`, built by `build` on first use, so a
/// heavyweight fixture is serialized once per process. Concurrent first
/// callers may both build; `get_or_init` keeps one.
async fn cached_store_bytes<F, Fut>(cell: &'static OnceLock<Vec<u8>>, build: F) -> &'static [u8]
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Vec<u8>>,
{
    if let Some(bytes) = cell.get() {
        return bytes;
    }
    let bytes = build().await;
    cell.get_or_init(|| bytes)
}

/// A store file of `quads()` written with `layout` and `indexes`, in a fresh
/// temp dir. The bytes are serialized once per process into `cell` (see
/// [`cached_store_bytes`]) and `quads` runs only for that write, so a fixture
/// too heavy to write per test is written once. Keep the `TempDir` alive for
/// the file's lifetime.
async fn cached_store_file(
    cell: &'static OnceLock<Vec<u8>>,
    quads: impl FnOnce() -> Vec<Quad>,
    layout: LayoutStrategy,
    indexes: Indexes,
) -> (tempfile::TempDir, std::path::PathBuf) {
    let bytes = cached_store_bytes(cell, || async move {
        let mut bytes: Vec<u8> = Vec::new();
        quads_stream_to_vortex_writer(quad_stream(quads()), &mut bytes, layout, indexes)
            .await
            .unwrap();
        bytes
    })
    .await;
    temp_store_file(bytes)
}

/// The stock store file of the stream and index-order tests,
/// `modular_quads(20_000, 7, 11)` under `layout` with `config`'s indexes,
/// written once per process per pair ([`cached_store_file`]). Keep the
/// `TempDir` alive while the file is used.
async fn stock_file(
    layout: LayoutStrategy,
    config: IndexConfig,
) -> (tempfile::TempDir, std::path::PathBuf) {
    static FILES: [[OnceLock<Vec<u8>>; 3]; 3] = [const { [const { OnceLock::new() }; 3] }; 3];
    let by_layout = &FILES[LAYOUTS.iter().position(|&l| l == layout).unwrap()];
    let cell = &by_layout[IndexConfig::ALL.iter().position(|&c| c == config).unwrap()];
    let quads = || modular_quads(20_000, 7, 11);
    cached_store_file(cell, quads, layout, config.types()).await
}

/// A Dictionary-layout store file of `modular_quads(160_000, 3, 8)`, without
/// indexes, in a fresh temp dir: about 160,012 terms, so a dictionary of
/// three 65,536-term windows, and rows past one scan split. Serialized once
/// per process (see [`cached_store_file`]). Keep the `TempDir` alive for the
/// file's lifetime.
async fn multi_window_dictionary_file() -> (tempfile::TempDir, std::path::PathBuf) {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    cached_store_file(
        &BYTES,
        || modular_quads(160_000, 3, 8),
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await
}

fn quad_stream(
    quads: Vec<Quad>,
) -> impl futures::Stream<Item = crate::error::Result<crate::store::RawQuad>> + Unpin + Send + 'static
{
    stream::iter(
        quads
            .into_iter()
            .map(|q| Ok::<_, VortexRdfError>(crate::store::RawQuad::from_quad(&q))),
    )
}

/// [`VortexArrayBuilder::build_vortex_array`] through builder `B` — the
/// trait entrypoint takes its quad stream boxed, and this shim owns the
/// boxing so the suite's many call sites don't each repeat it.
async fn build_array<B: VortexArrayBuilder>(
    quads: impl futures::Stream<Item = crate::error::Result<crate::store::RawQuad>>
    + Unpin
    + Send
    + 'static,
    layout: LayoutStrategy,
    indexes: Indexes,
) -> crate::error::Result<BuiltArray> {
    B::build_vortex_array(Box::new(quads), layout, indexes).await
}

/// The store [`SortedInMemoryBuilder`] builds from `quads` — [`build_array`]
/// and [`VortexRdfStore::from_built`] in one call, for the tests that never
/// look at the built array itself.
pub(crate) async fn built_store(
    quads: Vec<Quad>,
    layout: LayoutStrategy,
    indexes: Indexes,
) -> VortexRdfStore {
    let built = build_array::<SortedInMemoryBuilder>(quad_stream(quads), layout, indexes)
        .await
        .unwrap();
    VortexRdfStore::from_built(built).unwrap()
}

/// `quads` under `layout` with `indexes` in each residency, beside its name:
/// built in memory ([`built_store`]), written and read into memory, and read
/// off that file. Keep the `TempDir` alive while the stores are used.
async fn residencies(
    quads: &[Quad],
    layout: LayoutStrategy,
    indexes: Indexes,
) -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 3]) {
    let (dir, path) = write_store_file(quads.to_vec(), layout, indexes.clone()).await;
    let stores = [
        (
            "built in memory",
            built_store(quads.to_vec(), layout, indexes).await,
        ),
        (
            "read into memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
        ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
    ];
    (dir, stores)
}

/// The store [`VortexRdfStore::from_quads`] builds from `quads`, unwrapped:
/// [`built_store`]'s counterpart through the crate's own entry point, which
/// sorts through [`SortedStreamBuilder`] wherever a filesystem exists.
async fn streamed_store(
    quads: Vec<Quad>,
    layout: LayoutStrategy,
    indexes: Indexes,
) -> VortexRdfStore {
    VortexRdfStore::from_quads(quad_stream(quads), layout, indexes)
        .await
        .unwrap()
}

/// The view of `store` the pattern `(s, p, o, g)` matches: a
/// [`match_pattern`](VortexRdfStore::match_pattern), unwrapped.
async fn matched_view(
    store: &VortexRdfStore,
    s: Option<&NamedOrBlankNode>,
    p: Option<&NamedNode>,
    o: Option<&Term>,
    g: Option<&GraphName>,
) -> VortexRdfStore {
    store.match_pattern(s, p, o, g).await.unwrap()
}

/// The number of quads `store` holds for the pattern `(s, p, o, g)`: the
/// [`matched_view`]'s [`size`](VortexRdfStore::size), unwrapped.
async fn matched_size(
    store: &VortexRdfStore,
    s: Option<&NamedOrBlankNode>,
    p: Option<&NamedNode>,
    o: Option<&Term>,
    g: Option<&GraphName>,
) -> usize {
    matched_view(store, s, p, o, g).await.size().await.unwrap()
}

/// The index child that answers `view`'s reads from its own columns, if any:
/// the [`served_component`](ViewStatistics::served_component) of its
/// statistics.
fn served_component(view: &VortexRdfStore) -> Option<&'static str> {
    view.view_statistics().served_component
}

/// Whether `view`'s base selection is an index run whose row ids no consumer
/// has needed yet: its statistics' [`selection`](ViewStatistics::selection)
/// is [`SelectionKind::PendingIndexRun`].
fn selection_pending(view: &VortexRdfStore) -> bool {
    view.view_statistics().selection == SelectionKind::PendingIndexRun
}

/// The probes the matches `rec` saw bind a column: `(the store's own,
/// resolved for the call)`.
fn probe_binds(rec: &Recorder) -> (usize, usize) {
    (
        rec.count(&Event::ProbeBound { cached: true }),
        rec.count(&Event::ProbeBound { cached: false }),
    )
}

/// The `rid` rows of in-memory index components `rec` saw decoded.
fn rids_decoded(rec: &Recorder) -> usize {
    rec.rows(|e| match e {
        Event::RidsDecoded(rows) => Some(*rows),
        _ => None,
    })
}

/// The copy's columns each read of a served view's codes, or of a file
/// view's keep pass, took off it, in order.
fn served_codes_read(rec: &Recorder) -> Vec<Vec<&'static str>> {
    rec.picked(|e| match e {
        Event::ServedCodesRead(columns) => Some(columns.clone()),
        _ => None,
    })
}

/// The `rid` rows of index components `rec` saw a served view's narrowings
/// read at their rows.
fn rids_read(rec: &Recorder) -> usize {
    rec.rows(|e| match e {
        Event::RidsRead(rows) => Some(*rows),
        _ => None,
    })
}

/// The rows tested and kept of each served keep pass that stopped at its
/// reach, in the order `rec` saw them.
fn reached(rec: &Recorder) -> Vec<(usize, usize)> {
    rec.picked(|e| match e {
        Event::ServedKeepReached { tested, kept } => Some((*tested, *kept)),
        _ => None,
    })
}

/// The directories the out-of-core builds `rec` saw spilled their runs under.
fn spill_dirs(rec: &Recorder) -> Vec<std::path::PathBuf> {
    rec.picked(|e| match e {
        Event::Spilled(dir) => Some(dir.clone()),
        _ => None,
    })
}

/// The directory the last out-of-core build `rec` saw spill its runs under.
fn last_spill_dir(rec: &Recorder) -> std::path::PathBuf {
    (spill_dirs(rec).pop()).expect("the build made a run directory")
}

/// While alive, every out-of-core build on this thread spills, however few
/// its quads: each of them closes a batch of terms.
fn every_build_spills() -> crate::store::test_hooks::ForcedTermShare {
    crate::store::test_hooks::ForcedTermShare::set(1)
}

/// The quad-row column names `layout` builds — what a schema assertion
/// expects the primary struct to carry and nothing else.
fn primary_columns(layout: LayoutStrategy) -> &'static [&'static str] {
    match layout {
        LayoutStrategy::Default | LayoutStrategy::Dictionary => &["s", "p", "o", "g"],
        LayoutStrategy::TypedObject => {
            &["s", "p", "o_kind", "o_value", "o_datatype", "o_lang", "g"]
        }
    }
}

/// The names of a build's index children, in emission order — what a schema
/// assertion checks, since index data never rides in the quad rows.
fn component_names(built: &BuiltArray) -> Vec<&'static str> {
    built.components.iter().map(|c| c.identity.name).collect()
}

/// One `val` of a reference child: a term code under the Dictionary layout,
/// the term's N-Triples string under the others.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Val {
    Code(TermCode),
    Term(String),
}

/// A reference child's rows as `(val, rid)` pairs, in the child's row order:
/// what its order contract, strictly ascending pairs, is checked on.
fn reference_pairs(
    component: &crate::store::indexes::IndexComponent,
) -> Vec<(Val, crate::store::RowId)> {
    use crate::store::array::{StrColReader, field_as};
    use vortex_array::VortexSessionExecute as _;
    use vortex_array::arrays::struct_::StructArrayExt as _;
    use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};

    let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
    let rows = component.rows().unwrap();
    let rid: PrimitiveArray = field_as(rows, "rid", &mut ctx).unwrap();
    let val = rows.unmasked_field_by_name("val").unwrap();
    let vals: Vec<Val> = if matches!(val.dtype(), vortex_array::dtype::DType::Utf8(_)) {
        let col: VarBinViewArray = field_as(rows, "val", &mut ctx).unwrap();
        let reader = StrColReader::new(&col);
        (0..col.len())
            .map(|i| Val::Term(reader.str_at(i).to_owned()))
            .collect()
    } else {
        let col: PrimitiveArray = field_as(rows, "val", &mut ctx).unwrap();
        col.as_slice::<TermCode>()
            .iter()
            .map(|&c| Val::Code(c))
            .collect()
    };
    vals.into_iter()
        .zip(rid.as_slice::<crate::store::RowId>().iter().copied())
        .collect()
}

/// Sorted subject strings of every quad a store exposes.
async fn subjects_of(store: &VortexRdfStore) -> Vec<String> {
    let mut got: Vec<String> = store
        .quads()
        .map(|q| q.unwrap().subject.to_string())
        .collect()
        .await;
    got.sort();
    got
}

/// Sorted string forms of every quad a store view exposes.
async fn view_strings(view: &VortexRdfStore) -> Vec<String> {
    quad_strings(&view.quads_vec().await.unwrap())
}

/// Quads with shared terms across positions, a named graph, and the
/// default graph — exercises the single shared dictionary.
fn dictionary_test_quads() -> Vec<Quad> {
    (0..10)
        .map(|i| {
            let g = if i % 2 == 0 {
                GraphName::DefaultGraph
            } else {
                iri_graph("g")
            };
            make_quad(
                &format!("http://example.org/s{:02}", i),
                &format!("http://example.org/p{}", i % 3),
                &format!("object {}", i % 4),
                g,
            )
        })
        .collect()
}

fn quad_strings(quads: &[Quad]) -> Vec<String> {
    let mut v: Vec<String> = quads.iter().map(|q| q.to_string()).collect();
    v.sort();
    v
}

/// An in-memory Default-layout store holding `quads` in exactly the order
/// given, built without sorted provenance — the shape a foreign writer's
/// file arrives in.
fn unstamped_store(quads: &[Quad]) -> VortexRdfStore {
    let raws: Vec<crate::store::RawQuad> =
        quads.iter().map(crate::store::RawQuad::from_quad).collect();
    let array =
        crate::store::builders::build_struct_array(&raws, LayoutStrategy::Default, false).unwrap();
    VortexRdfStore::from_built(BuiltArray {
        array,
        components: vec![],
        dict: None,
        predicate_stats: None,
    })
    .unwrap()
}

/// Native store bytes over `chunks` (all of one dtype) written without the
/// sorted stamp, carrying `components` beside the rows.
async fn unstamped_store_bytes(
    chunks: Vec<vortex_array::ArrayRef>,
    components: Vec<crate::io::container::NativeComponentWrite>,
) -> Vec<u8> {
    let dtype = chunks[0].dtype().clone();
    let mut bytes: Vec<u8> = Vec::new();
    crate::io::container::write_store(
        &crate::session::VORTEX_SESSION,
        &mut bytes,
        vortex_array::stream::ArrayStreamAdapter::new(
            dtype,
            Box::pin(stream::iter(chunks.into_iter().map(Ok))),
        ),
        crate::io::container::default_child_strategy(),
        false,
        components,
    )
    .await
    .unwrap();
    bytes
}

/// The write of a component holding `chunks` under `descriptor`, laid out
/// by `strategy`.
fn component_write(
    descriptor: crate::io::container::StoreComponentDescriptor,
    chunks: Vec<vortex_array::ArrayRef>,
    strategy: std::sync::Arc<dyn vortex_layout::LayoutStrategy>,
) -> crate::io::container::NativeComponentWrite {
    use crate::io::container::{BufferedComponentSource, NativeComponentWrite};
    NativeComponentWrite::new(
        descriptor,
        std::sync::Arc::new(BufferedComponentSource::try_new(chunks).unwrap()),
        strategy,
    )
    .unwrap()
}

/// The [`component_write`] of an index child named `name` under the
/// implementation slug `slug`, holding `chunks`: at version 1, optional
/// unless `required`, its sort claimed global when `sorted`, of the first
/// chunk's dtype and laid out by the default child strategy.
fn index_child_write(
    name: &str,
    slug: &str,
    required: bool,
    sorted: bool,
    chunks: Vec<vortex_array::ArrayRef>,
) -> crate::io::container::NativeComponentWrite {
    use crate::io::container::{self, StoreComponentDescriptor, StoreComponentRole};
    let dtype = chunks[0].dtype().clone();
    component_write(
        StoreComponentDescriptor {
            name: name.into(),
            role: StoreComponentRole::Index,
            implementation: slug.into(),
            version: 1,
            required,
            sorted,
            bracketed_iris: false,
            sections: None,
            dtype,
            rules: Default::default(),
        },
        chunks,
        container::default_child_strategy(),
    )
}

/// The [`component_write`] of `chunks` as the dictionary component, under
/// `dict`'s own descriptor and strategy.
fn dict_child_write_of(
    dict: &crate::store::layouts::dictionary::TermDictionary,
    chunks: Vec<vortex_array::ArrayRef>,
) -> crate::io::container::NativeComponentWrite {
    let write = dict.to_write().unwrap();
    component_write(write.descriptor, chunks, write.strategy)
}

/// A component of the one string column `name` holding `values`, under
/// `descriptor` but for its columns, written as one flat leaf.
pub(crate) fn utf8_component(
    mut descriptor: crate::io::container::StoreComponentDescriptor,
    name: &str,
    values: vortex_array::arrays::VarBinViewArray,
) -> crate::io::container::NativeComponentWrite {
    use vortex_array::IntoArray as _;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    let rows = values.len();
    let chunk = vortex_array::arrays::StructArray::try_new(
        [name].into(),
        vec![values.into_array()],
        rows,
        vortex_array::validity::Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    descriptor.dtype = chunk.dtype().clone();
    component_write(
        descriptor,
        vec![chunk],
        std::sync::Arc::new(FlatLayoutStrategy::default()),
    )
}

/// A component this reader does not know: an optional
/// (unless `required`) index child named `name` under the implementation slug
/// `slug`, holding three bare code rows.
fn unknown_component(
    name: &str,
    slug: &str,
    required: bool,
) -> crate::io::container::NativeComponentWrite {
    index_child_write(
        name,
        slug,
        required,
        false,
        vec![bare_code_quad_array(&[1, 2, 3])],
    )
}

/// A minimal native Dictionary-layout file: a one-row zero-code quad child
/// beside `dict` written as a store writes a dictionary, its component and
/// its windows' bounds.
pub(crate) async fn write_dict_only_store(
    dict: &crate::store::layouts::dictionary::TermDictionary,
) -> Vec<u8> {
    write_dict_only_store_with_bounds(dict, dict.to_bounds_write().unwrap()).await
}

/// [`write_dict_only_store`] with `bounds` written in place of `dict`'s own
/// bounds component.
pub(crate) async fn write_dict_only_store_with_bounds(
    dict: &crate::store::layouts::dictionary::TermDictionary,
    bounds: crate::io::container::NativeComponentWrite,
) -> Vec<u8> {
    unstamped_store_bytes(
        vec![bare_code_quad_array(&[0])],
        vec![dict.to_write().unwrap(), bounds],
    )
    .await
}

/// [`write_dict_only_store`] with `child` in place of `dict`'s own
/// component: its dictionary child laid out another way.
pub(crate) async fn write_dict_only_store_as(
    dict: &crate::store::layouts::dictionary::TermDictionary,
    child: crate::io::container::NativeComponentWrite,
) -> Vec<u8> {
    unstamped_store_bytes(
        vec![bare_code_quad_array(&[0])],
        vec![child, dict.to_bounds_write().unwrap()],
    )
    .await
}

/// [`write_dict_only_store`] without the bounds component: a reader finds
/// no window bounds and reads them from each window.
pub(crate) async fn write_dict_only_store_without_bounds(
    dict: &crate::store::layouts::dictionary::TermDictionary,
) -> Vec<u8> {
    unstamped_store_bytes(
        vec![bare_code_quad_array(&[0])],
        vec![dict.to_write().unwrap()],
    )
    .await
}

/// [`write_dict_only_store`] with the dictionary child's windows in `order`,
/// which no build writes them in: a child out of term order, under `dict`'s
/// own descriptor. With `stored_bounds`, beside the bounds of the windows in
/// that order; without, beside none.
pub(crate) async fn write_dict_only_store_reordered(
    dict: &crate::store::layouts::dictionary::TermDictionary,
    order: &[usize],
    stored_bounds: bool,
) -> Vec<u8> {
    use crate::store::layouts::dictionary::bounds;

    let chunks = dict.child_chunks().unwrap();
    let chunks = order.iter().map(|&window| chunks[window].clone()).collect();
    let mut components = vec![dict_child_write_of(dict, chunks)];
    if stored_bounds {
        let rows = bounds::testing::rows_of(&dict.to_bounds_write().unwrap()).await;
        let reordered = order
            .iter()
            .map(|&window| (rows[window].0.as_str(), rows[window].1.as_str()));
        components.push(bounds::to_write(reordered).unwrap());
    }
    unstamped_store_bytes(vec![bare_code_quad_array(&[0])], components).await
}

/// Sorted, unique terms whose lengths swing from a few bytes to tens of
/// thousands, so a chunk holds terms far longer than any scratch buffer sized
/// for the ones before them.
pub(crate) fn widely_varying_terms() -> Vec<String> {
    const LENGTHS: [usize; 16] = [
        10, 40, 3_000, 15, 200, 12_000, 8, 90, 600, 40_000, 12, 5, 700, 20, 9_000, 30,
    ];
    let mut state = 0x2545_f491_4f6c_dd1du64;
    LENGTHS
        .iter()
        .enumerate()
        .map(|(i, &len)| {
            let filler: String = (0..len)
                .map(|_| {
                    state = state
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    char::from(b'a' + ((state >> 33) % 26) as u8)
                })
                .collect();
            format!("<http://e.org/{i:02}/{filler}>")
        })
        .collect()
}

/// A native store file opened over `bytes` held in memory (no file behind it).
pub(crate) fn open_native_bytes(
    bytes: Vec<u8>,
) -> crate::store::persist::native_file::NativeStoreFile {
    use vortex_file::OpenOptionsSessionExt as _;
    let file = crate::session::VORTEX_SESSION
        .open_options()
        .open_buffer(vortex_buffer::ByteBuffer::from(bytes))
        .unwrap();
    crate::store::persist::native_file::NativeStoreFile::try_new(file).unwrap()
}

/// `path` opened mapped, as a file-backed store opens it: the
/// [`NativeStoreFile`](crate::store::persist::native_file::NativeStoreFile) around the
/// opened file.
pub(crate) async fn open_mapped(
    path: &std::path::Path,
) -> crate::store::persist::native_file::NativeStoreFile {
    use crate::io::file::{FileAccess, open_vortex_file};
    crate::store::persist::native_file::NativeStoreFile::try_new(
        open_vortex_file(path, FileAccess::Mapped).await.unwrap(),
    )
    .unwrap()
}

/// A mapped Dictionary-layout store file of `n` quads (subject-sorted,
/// subjects unique) with `indexes`. Keep the `TempDir` alive for the file's
/// lifetime.
pub(crate) async fn mapped_file(
    n: usize,
    indexes: Indexes,
) -> (
    tempfile::TempDir,
    crate::store::persist::native_file::NativeStoreFile,
) {
    let (dir, path) =
        write_store_file(modular_quads(n, 3, 4), LayoutStrategy::Dictionary, indexes).await;
    (dir, open_mapped(&path).await)
}

/// The layout node of a native store file's dictionary-child term column —
/// the child struct's `_dict_term` field exactly as written: its chunked
/// (or flat) data, under no zone-map node.
pub(crate) fn dict_term_column(
    native: &crate::store::persist::native_file::NativeStoreFile,
) -> vortex_layout::LayoutRef {
    use crate::store::layouts::dictionary::storage::COL_DICT_TERM;
    dict_column(native, COL_DICT_TERM).expect("the dictionary child has a term column")
}

/// The layout node of the field `name` of a native store file's dictionary
/// child, as written; `None` when the child has no such field.
pub(crate) fn dict_column(
    native: &crate::store::persist::native_file::NativeStoreFile,
    name: &str,
) -> Option<vortex_layout::LayoutRef> {
    use crate::io::container::DICT_COMPONENT_NAME;
    use vortex_layout::LayoutChildType;
    let child = native
        .component_layout(DICT_COMPONENT_NAME)
        .unwrap()
        .expect("the file carries a dictionary component");
    (0..child.nslots()).find_map(|i| {
        matches!(child.slot_type(i), Some(LayoutChildType::Field(ref n)) if n.as_ref() == name)
            .then(|| child.slot(i).ok().flatten())
            .flatten()
    })
}

/// A `{s, p, o, g}` struct of four identical non-nullable u64 columns
/// holding `codes` — the Dictionary layout's row shape without a
/// dictionary to give the codes meaning.
fn bare_code_quad_array(codes: &[TermCode]) -> vortex_array::ArrayRef {
    use vortex_array::IntoArray as _;
    let col = || vortex_buffer::Buffer::from_iter(codes.iter().copied()).into_array();
    vortex_array::arrays::StructArray::try_new(
        ["s", "p", "o", "g"].into(),
        vec![col(), col(), col(), col()],
        codes.len(),
        vortex_array::validity::Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

/// `<http://example.org/s{i}>` zero-padded to `width` digits.
fn subject_node(i: usize, width: usize) -> NamedOrBlankNode {
    iri_subject(&format!("s{i:0width$}"))
}

/// Sorted string forms of the quads at the indexes `keep` accepts.
fn expected_strings(quads: &[Quad], keep: impl Fn(usize) -> bool) -> Vec<String> {
    let mut strings: Vec<String> = quads
        .iter()
        .enumerate()
        .filter(|(i, _)| keep(*i))
        .map(|(_, q)| q.to_string())
        .collect();
    strings.sort();
    strings
}

/// Sorted [`tuple_rows`] of the quads at the indexes `keep` accepts: what the
/// sorted [`decoded_rows`] of the codes standing for those quads must equal.
fn expected_rows(quads: &[Quad], keep: impl Fn(usize) -> bool) -> Vec<Row> {
    let kept: Vec<Quad> = quads
        .iter()
        .enumerate()
        .filter(|(i, _)| keep(*i))
        .map(|(_, q)| q.clone())
        .collect();
    let mut rows = tuple_rows(&kept);
    rows.sort();
    rows
}

/// `n` quads `s{i:0width} p{i % p_mod} "o{i % o_mod}"` cycling through
/// `graphs` — the modular dataset with short objects and a graph axis.
fn graph_modular_quads(
    n: usize,
    subject_width: usize,
    p_mod: usize,
    o_mod: usize,
    graphs: &[GraphName],
) -> Vec<Quad> {
    (0..n)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:0subject_width$}"),
                &format!("http://example.org/p{}", i % p_mod),
                &format!("o{}", i % o_mod),
                graphs[i % graphs.len()].clone(),
            )
        })
        .collect()
}

/// 3,000 quads `s{i:04} p{i % 5} "o{i % 7}"` cycling through the default
/// graph, `g1` and `g2`: the dataset of the suites that check narrowed views
/// and their exports against the gathered codes. Subjects are unique, so a
/// bound subject matches one row.
fn fixture_quads() -> Vec<Quad> {
    graph_modular_quads(
        3_000,
        4,
        5,
        7,
        &[GraphName::DefaultGraph, iri_graph("g1"), iri_graph("g2")],
    )
}

/// One way to open a store's serialized form: from its bytes, borrowed or
/// adopted, or from a file holding them, mapped or loaded whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Open {
    /// [`from_bytes`](VortexRdfStore::from_bytes), over the buffer.
    Bytes,
    /// [`from_bytes_owned`](VortexRdfStore::from_bytes_owned), adopting it.
    BytesOwned,
    /// [`from_file`](VortexRdfStore::from_file), the file mapped.
    Mapped,
    /// [`from_file_in_memory`](VortexRdfStore::from_file_in_memory), the file
    /// loaded whole.
    Loaded,
}

impl Open {
    /// The opens the suites check a store file under, in their order: mapped
    /// (a Dictionary layout's dictionary left in the file), loaded whole, and
    /// adopted from its bytes.
    const FILE: [Open; 3] = [Open::Mapped, Open::Loaded, Open::BytesOwned];

    /// The store file at `path`, opened this way; the byte opens read its
    /// bytes first.
    async fn open(self, path: &std::path::Path) -> crate::error::Result<VortexRdfStore> {
        match self {
            Open::Bytes => VortexRdfStore::from_bytes(&std::fs::read(path).unwrap()).await,
            Open::BytesOwned => {
                VortexRdfStore::from_bytes_owned(std::fs::read(path).unwrap()).await
            }
            Open::Mapped => VortexRdfStore::from_file(path).await,
            Open::Loaded => VortexRdfStore::from_file_in_memory(path).await,
        }
    }

    /// The open as a fixture's tag names it.
    fn tag(self) -> &'static str {
        match self {
            Open::Bytes | Open::BytesOwned => "bytes",
            Open::Mapped => "mapped",
            Open::Loaded => "loaded",
        }
    }
}

/// An open as failure messages name it: the constructor's name.
impl std::fmt::Display for Open {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Open::Bytes => "from_bytes",
            Open::BytesOwned => "from_bytes_owned",
            Open::Mapped => "from_file",
            Open::Loaded => "from_file_in_memory",
        })
    }
}

/// The store file at `path` opened each way [`Open::FILE`] lists, each
/// beside its open.
async fn reopened_stores(path: &std::path::Path) -> Vec<(Open, VortexRdfStore)> {
    let mut stores = Vec::new();
    for open in Open::FILE {
        stores.push((open, open.open(path).await.unwrap()));
    }
    stores
}

/// A store of the fixture matrix, beside how it was made: its index
/// configuration, and the open of its file, or none for a store built in
/// memory. The dir guard keeps a file alive for the store's lifetime.
struct FixtureStore {
    index: IndexConfig,
    open: Option<Open>,
    store: VortexRdfStore,
    _dir: Option<std::sync::Arc<tempfile::TempDir>>,
}

impl FixtureStore {
    /// The store's label in failure messages: `file/<index>/<open>`, or
    /// `memory/<index>` for a store built in memory.
    fn tag(&self) -> String {
        match self.open {
            Some(open) => format!("file/{}/{}", self.index.name(), open.tag()),
            None => format!("memory/{}", self.index.name()),
        }
    }

    /// Whether the store is a file opened mapped.
    fn mapped(&self) -> bool {
        self.open == Some(Open::Mapped)
    }
}

/// [`fixture_quads`] written as a Dictionary-layout file under each index
/// configuration, each file opened every way [`Open::FILE`] lists. Each file
/// is written by [`write_store_file`] once per process (see
/// [`cached_store_bytes`]), and its bytes into a fresh temp dir per call.
async fn file_stores() -> Vec<FixtureStore> {
    static BYTES: [OnceLock<Vec<u8>>; 3] = [const { OnceLock::new() }; 3];
    let mut stores = Vec::new();
    for (index, cell) in IndexConfig::ALL.into_iter().zip(&BYTES) {
        let bytes = cached_store_bytes(cell, || async move {
            let (_dir, path) =
                write_store_file(fixture_quads(), LayoutStrategy::Dictionary, index.types()).await;
            std::fs::read(&path).unwrap()
        })
        .await;
        let (dir, path) = temp_store_file(bytes);
        let dir = std::sync::Arc::new(dir);
        for (open, store) in reopened_stores(&path).await {
            let fixture = FixtureStore {
                index,
                open: Some(open),
                store,
                _dir: Some(std::sync::Arc::clone(&dir)),
            };
            assert_eq!(
                fixture.store.dict_reader().unwrap().is_file_backed(),
                fixture.mapped(),
                "{}: only the mapped open keeps its dictionary in the file",
                fixture.tag()
            );
            stores.push(fixture);
        }
    }
    stores
}

/// The views of a [`fixture_quads`] Dictionary-layout store the planner
/// suites check: the whole store, a bound subject, an index-eligible
/// predicate and object, a subject keep, a window, two chained patterns and
/// an empty window.
async fn views_of(store: &VortexRdfStore) -> Vec<(&'static str, VortexRdfStore)> {
    let s = subject_node(17, 4);
    let p1 = iri("p1");
    let o3 = plain_literal("o3");
    let dict = store.dict_reader().unwrap();
    let (lo, hi) = dict.prefix_range("<http://example.org/s1").await.unwrap();
    let predicate = matched_view(store, None, Some(&p1), None, None).await;
    let chained = matched_view(&predicate, None, None, Some(&o3), None).await;
    vec![
        ("whole", store.clone()),
        (
            "subject",
            matched_view(store, Some(&s), None, None, None).await,
        ),
        ("predicate", predicate),
        (
            "object",
            matched_view(store, None, None, Some(&o3), None).await,
        ),
        (
            "keep",
            store
                .keep(QuadColumn::S, &Keep::range(lo..hi))
                .await
                .unwrap(),
        ),
        ("window", store.window(100, 250).await.unwrap()),
        ("chained", chained),
        ("empty", store.window(10_000, 5).await.unwrap()),
    ]
}

/// The multi-chunk fixture: 20,000 [`modular_quads`] in a Dictionary-layout
/// store with no index, built in memory. Its rows are more than two 8,192-row
/// zones, so its file ([`multi_chunk_file`]) holds them in several chunks and
/// a scan of it crosses chunk boundaries.
async fn multi_chunk_store() -> VortexRdfStore {
    built_store(
        modular_quads(20_000, 3, 8),
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await
}

/// [`multi_chunk_store`]'s file, serialized once per process (see
/// [`cached_store_bytes`]), written into a fresh temp dir and opened mapped.
/// Keep the `TempDir` alive for the store's lifetime.
async fn multi_chunk_file() -> (tempfile::TempDir, VortexRdfStore) {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    let bytes = cached_store_bytes(&BYTES, || async {
        multi_chunk_store().await.to_bytes().await.unwrap()
    })
    .await;
    let (dir, path) = temp_store_file(bytes);
    (dir, VortexRdfStore::from_file(&path).await.unwrap())
}

/// [`fixture_quads`] built under the Dictionary layout, with the base's
/// `column` pcodec-compressed ([`with_pco_column`]). `from_built` leaves such
/// a column as it is, so it has neither a canonical primitive nor a probe;
/// `from_parts` decodes it.
async fn pco_coded_build(column: &str) -> BuiltArray {
    let mut built = build_array::<SortedInMemoryBuilder>(
        quad_stream(fixture_quads()),
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await
    .unwrap();
    built.array = with_pco_column(built.array, column);
    built
}

/// `array`, a struct of code columns, with its `column` pcodec-compressed
/// (`vortex.pco`), the column's sorted stamp kept: an encoding no probe
/// reads.
fn with_pco_column(array: vortex_array::ArrayRef, column: &str) -> vortex_array::ArrayRef {
    use crate::store::array::{column_is_sorted, stamp_is_sorted};
    use vortex::encodings::pco::Pco;
    use vortex_array::arrays::struct_::StructArrayExt as _;
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::{IntoArray as _, VortexSessionExecute as _};

    let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
    let base = array.execute::<StructArray>(&mut ctx).unwrap();
    let names = base.names().clone();
    let children: Vec<vortex_array::ArrayRef> = names
        .iter()
        .map(|name| {
            let child = base.unmasked_field_by_name(name.as_ref()).unwrap().clone();
            if name.as_ref() != column {
                return child;
            }
            let sorted = column_is_sorted(&child);
            let codes = child.execute::<PrimitiveArray>(&mut ctx).unwrap();
            let encoded = Pco::from_primitive(codes.as_view(), 3, 0, &mut ctx)
                .unwrap()
                .into_array();
            assert!(
                vortex_rdf_encoded_search::SortedProbe::resolve(&encoded).is_none(),
                "no probe reads pcodec"
            );
            if sorted {
                stamp_is_sorted(&encoded);
            }
            encoded
        })
        .collect();
    StructArray::try_new(
        names,
        children,
        base.len(),
        vortex_array::validity::Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

/// `built` with its component `component`'s `column` pcodec-compressed
/// (`vortex.pco`), as [`with_pco_column`] recodes a base column: an
/// encoding no probe reads, so neither a search nor a pass over that column
/// of the component has a probe to read it through.
fn with_pco_component_column(built: &mut BuiltArray, component: &str, column: QuadColumn) {
    use crate::store::indexes::IndexComponent;
    use vortex::encodings::pco::Pco;
    use vortex_array::arrays::struct_::StructArrayExt as _;
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::{IntoArray as _, VortexSessionExecute as _};

    let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
    for built_component in &mut built.components {
        if built_component.identity.name != component {
            continue;
        }
        let rows = built_component.rows().unwrap();
        let names = rows.names().clone();
        let children: Vec<vortex_array::ArrayRef> = names
            .iter()
            .map(|name| {
                let child = rows.unmasked_field_by_name(name.as_ref()).unwrap().clone();
                if name.as_ref() != column.name() {
                    return child;
                }
                let codes = child.execute::<PrimitiveArray>(&mut ctx).unwrap();
                Pco::from_primitive(codes.as_view(), 3, 0, &mut ctx)
                    .unwrap()
                    .into_array()
            })
            .collect();
        let recoded = StructArray::try_new(
            names,
            children,
            rows.len(),
            vortex_array::validity::Validity::NonNullable,
        )
        .unwrap();
        *built_component = IndexComponent::built(built_component.identity, recoded);
    }
}

/// `built` with its component `component`'s child column `column` left
/// out: the child a foreign writer's file may carry, as a Dictionary
/// file's reference child written without its own `g`, whose run then
/// checks a bound graph by row id.
fn without_component_column(built: &mut BuiltArray, component: &str, column: &str) {
    use crate::store::indexes::IndexComponent;
    use vortex_array::arrays::StructArray;
    use vortex_array::arrays::struct_::StructArrayExt as _;

    for built_component in &mut built.components {
        if built_component.identity.name != component {
            continue;
        }
        let rows = built_component.rows().unwrap();
        let (names, children): (Vec<_>, Vec<_>) = rows
            .names()
            .iter()
            .filter(|name| name.as_ref() != column)
            .map(|name| {
                let child = rows.unmasked_field_by_name(name.as_ref()).unwrap().clone();
                (name.clone(), child)
            })
            .unzip();
        let left = StructArray::try_new(
            names.into(),
            children,
            rows.len(),
            vortex_array::validity::Validity::NonNullable,
        )
        .unwrap();
        *built_component = IndexComponent::built(built_component.identity, left);
    }
}

/// [`pco_coded_build`] of the `o` column adopted by `from_built`: a
/// store whose `o` has neither a canonical primitive nor a probe.
async fn unprobed_object_store() -> VortexRdfStore {
    VortexRdfStore::from_built(pco_coded_build("o").await).unwrap()
}

/// The rows of `N` code columns, in order: row `i` holds code `i` of each
/// column, in the columns' order.
fn code_rows<const N: usize>(columns: &[vortex_buffer::Buffer<TermCode>]) -> Vec<[TermCode; N]> {
    (0..columns[0].len())
        .map(|i| std::array::from_fn(|c| columns[c][i]))
        .collect()
}

/// The row tuples of a view's gathered codes, in the order gathered.
async fn row_list(view: &VortexRdfStore) -> Vec<[TermCode; 4]> {
    let cols = view.code_columns_gathered().await.unwrap();
    code_rows(&cols)
}

/// `rows`, those every one of `keeps` admits, in order.
fn admitted(
    rows: &[[TermCode; 4]],
    keeps: &[(crate::QuadColumn, crate::Keep)],
) -> Vec<[TermCode; 4]> {
    rows.iter()
        .filter(|row| {
            keeps
                .iter()
                .all(|(column, keep)| keep.admits(row[column.index()]))
        })
        .copied()
        .collect()
}

/// `rows`, those whose code in `column` `keep` admits, in order.
fn brute_keep(
    rows: &[[TermCode; 4]],
    column: crate::QuadColumn,
    keep: &crate::Keep,
) -> Vec<[TermCode; 4]> {
    rows.iter()
        .copied()
        .filter(|row| keep.admits(row[column.index()]))
        .collect()
}

/// The subjects of `rows`, each once, ascending.
fn subject_codes(rows: &[[TermCode; 4]]) -> Vec<TermCode> {
    let subjects: std::collections::BTreeSet<TermCode> = rows.iter().map(|r| r[0]).collect();
    subjects.into_iter().collect()
}

/// A probe's code rows, as `probe_codes` reads them, in its order.
async fn probe_rows(store: &VortexRdfStore, probe: &crate::Probe) -> Vec<[TermCode; 4]> {
    code_rows(&store.probe_codes(probe).await.unwrap())
}

/// `read` polled to completion with a waker that does nothing, and how many
/// of its polls returned `Pending`. A located read of a mapped file never
/// waits for data, so each is a yield to the runtime: where a read that is
/// dropped stops, and where its worker runs other tasks.
fn polled<T>(read: impl Future<Output = T>) -> (T, usize) {
    let mut read = std::pin::pin!(read);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut pending = 0;
    loop {
        match read.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(out) => return (out, pending),
            std::task::Poll::Pending => pending += 1,
        }
    }
}

/// A probe's rows as `probe_code_chunks` streams them, `batch_rows` at a
/// time, in its order.
async fn chunked_rows(
    store: &VortexRdfStore,
    probe: &crate::Probe,
    batch_rows: usize,
) -> Vec<[TermCode; 4]> {
    let chunks: Vec<Vec<vortex_buffer::Buffer<TermCode>>> = store
        .probe_code_chunks(probe, &crate::QuadColumn::ALL, batch_rows)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    chunks
        .iter()
        .flat_map(|chunk| code_rows::<4>(chunk))
        .collect()
}

/// The row tuples of a view's gathered codes, sorted — order-free, since a
/// served view gathers in its index's order and a narrowed one in base
/// order.
async fn sorted_rows(view: &VortexRdfStore) -> Vec<[TermCode; 4]> {
    let mut rows = row_list(view).await;
    rows.sort_unstable();
    rows
}

/// The view's rows in base row order: the rows of the view with no serve
/// plan ([`debug_unserved`](VortexRdfStore::debug_unserved)).
async fn base_ordered_codes(view: &VortexRdfStore) -> Vec<[TermCode; 4]> {
    row_list(&view.debug_unserved().await.unwrap()).await
}

/// `rows` in `index:posg`'s order, (p, o, s, g): the order a served `?p??`
/// view reads them in.
fn posg(mut rows: Vec<[TermCode; 4]>) -> Vec<[TermCode; 4]> {
    rows.sort_unstable_by_key(|r| (r[1], r[2], r[0], r[3]));
    rows
}

/// The view's rows in the order its reads yield them: a view `index:posg`
/// serves in (p, o, s, g) order ([`posg`]), any other in base row order
/// ([`base_ordered_codes`]), the order of every view another index serves
/// too, whose own order puts no unbound role ahead of the subject. Takes the
/// view's statistics (see the note on [`served_component`]).
async fn read_order_codes(view: &VortexRdfStore) -> Vec<[TermCode; 4]> {
    let stats = view.view_statistics();
    let base = base_ordered_codes(view).await;
    match stats.served_component {
        Some("index:posg") => posg(base),
        _ => base,
    }
}

/// Every row chunk of `view` at `batch_rows`, each decoded with
/// `decode_row_chunk`, in order.
async fn decoded_chunks(view: &VortexRdfStore, batch_rows: usize) -> Vec<crate::store::SharedQuad> {
    let mut chunks = view.row_chunks(batch_rows).unwrap();
    let mut rows = Vec::new();
    while let Some(chunk) = chunks.next().await {
        rows.extend(view.decode_row_chunk(&chunk.unwrap()).unwrap());
    }
    rows
}

/// Both chunk exports of `view` at `batch_rows` rows a chunk give `expected`
/// (its codes in the order its reads yield them, [`read_order_codes`]), row
/// for row; returns each export's chunk lengths, code chunks' first.
async fn assert_exports_at(
    view: &VortexRdfStore,
    expected: &[[TermCode; 4]],
    batch_rows: usize,
    tag: &str,
) -> (Vec<usize>, Vec<usize>) {
    let (rows, code_sizes) = collect_code_chunks(view, &QuadColumn::ALL, batch_rows).await;
    assert_eq!(rows, expected, "{tag}: code_chunks at batch {batch_rows}");
    let chunks = collect_row_chunks(view, batch_rows).await;
    assert_eq!(
        struct_chunk_codes(&chunks),
        expected,
        "{tag}: row_chunks at batch {batch_rows}"
    );
    (code_sizes, chunks.iter().map(|c| c.len()).collect())
}

/// `view`'s code chunks of `(o, s)` at `batch_rows` rows a chunk: those
/// columns of `expected` (its four-column read), in the order asked.
async fn assert_object_subject_chunks(
    view: &VortexRdfStore,
    expected: &[[TermCode; 4]],
    batch_rows: usize,
    tag: &str,
) {
    let (rows, _) = collect_code_chunks(view, &[QuadColumn::O, QuadColumn::S], batch_rows).await;
    let want: Vec<[TermCode; 2]> = expected.iter().map(|r| [r[2], r[0]]).collect();
    assert_eq!(rows, want, "{tag}: a column subset in the requested order");
}

/// The rows of one [`code_chunks`](VortexRdfStore::code_chunks) chunk over
/// `N` columns, in the chunk's column order ([`code_rows`]). Asserts one
/// buffer per column, all of one length.
fn code_chunk_rows<const N: usize>(
    chunk: &[vortex_buffer::Buffer<TermCode>],
) -> Vec<[TermCode; N]> {
    assert_eq!(chunk.len(), N, "one buffer per requested column");
    let n = chunk[0].len();
    assert!(
        chunk.iter().all(|b| b.len() == n),
        "column buffers agree in length"
    );
    code_rows(chunk)
}

/// The rows of every `code_chunks` chunk a drained stream held, in order:
/// each chunk read by [`code_chunk_rows`], with its checks.
fn drained_code_rows<const N: usize>(
    chunks: &[Vec<vortex_buffer::Buffer<TermCode>>],
) -> Vec<[TermCode; N]> {
    chunks
        .iter()
        .flat_map(|chunk| code_chunk_rows::<N>(chunk))
        .collect()
}

/// Every chunk [`code_chunks`](VortexRdfStore::code_chunks) yields for
/// `view` over `columns` at `batch` rows, as rows in the requested column
/// order ([`code_chunk_rows`]), beside each chunk's row count.
async fn collect_code_chunks<const N: usize>(
    view: &VortexRdfStore,
    columns: &[QuadColumn; N],
    batch: usize,
) -> (Vec<[TermCode; N]>, Vec<usize>) {
    let mut stream = view.code_chunks(columns, batch).unwrap();
    let mut rows = Vec::new();
    let mut sizes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = code_chunk_rows::<N>(&chunk.unwrap());
        sizes.push(chunk.len());
        rows.extend(chunk);
    }
    (rows, sizes)
}

/// Every chunk [`row_chunks`](VortexRdfStore::row_chunks) yields for `view`
/// at `batch` rows. Asserts each holds at least one row and at most `batch`.
async fn collect_row_chunks(view: &VortexRdfStore, batch: usize) -> Vec<vortex_array::ArrayRef> {
    let mut stream = view.row_chunks(batch).unwrap();
    let mut chunks = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.unwrap();
        assert!(
            !chunk.is_empty() && chunk.len() <= batch,
            "chunk of {} rows under batch {batch}",
            chunk.len()
        );
        chunks.push(chunk);
    }
    chunks
}

/// The `names` columns of struct chunks — `u64` codes or row ids —
/// concatenated: one row per chunk row, its values in the order of `names`.
fn chunk_columns(chunks: &[vortex_array::ArrayRef], names: &[&str]) -> Vec<Vec<u64>> {
    use crate::store::array::{field_as, into_struct_array};
    use vortex_array::VortexSessionExecute as _;
    use vortex_array::arrays::PrimitiveArray;

    let mut rows = Vec::new();
    for chunk in chunks {
        let s = into_struct_array(chunk.clone()).unwrap();
        let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
        let columns: Vec<vortex_buffer::Buffer<u64>> = names
            .iter()
            .map(|name| {
                field_as::<PrimitiveArray>(&s, name, &mut ctx)
                    .unwrap()
                    .into_buffer::<u64>()
            })
            .collect();
        for i in 0..chunk.len() {
            rows.push(columns.iter().map(|column| column[i]).collect());
        }
    }
    rows
}

/// The `(s, p, o, g)` codes of Dictionary-layout struct chunks — what
/// `row_chunks` yields — concatenated: one `[s, p, o, g]` row per chunk row.
fn struct_chunk_codes(chunks: &[vortex_array::ArrayRef]) -> Vec<[TermCode; 4]> {
    chunk_columns(chunks, &crate::store::schema::PRIMARY_COLUMNS)
        .into_iter()
        .map(|r| [r[0], r[1], r[2], r[3]])
        .collect()
}

/// The strings of the `name` column of struct chunks, concatenated.
fn chunk_strings(chunks: &[vortex_array::ArrayRef], name: &str) -> Vec<String> {
    use crate::store::array::{StrColReader, field_as, into_struct_array};
    use vortex_array::VortexSessionExecute as _;
    use vortex_array::arrays::VarBinViewArray;

    let mut out = Vec::new();
    for chunk in chunks {
        let s = into_struct_array(chunk.clone()).unwrap();
        let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
        let col = field_as::<VarBinViewArray>(&s, name, &mut ctx).unwrap();
        let reader = StrColReader::new(&col);
        for i in 0..col.len() {
            out.push(reader.str_at(i).to_string());
        }
    }
    out
}

/// The `s` column strings of string-layout struct chunks, concatenated.
fn chunk_subjects(chunks: &[vortex_array::ArrayRef]) -> Vec<String> {
    chunk_strings(chunks, "s")
}

/// The two-quad dataset the Default and TypedObject probes match over.
fn two_quads() -> Vec<Quad> {
    vec![
        make_quad(
            "http://example.org/s1",
            "http://example.org/p1",
            "o1",
            GraphName::DefaultGraph,
        ),
        make_quad(
            "http://example.org/s2",
            "http://example.org/p2",
            "o2",
            GraphName::DefaultGraph,
        ),
    ]
}

/// One row per term kind in every role, each object distinct: an IRI, a
/// blank node, a plain, a language-tagged and a typed literal as objects;
/// a blank-node subject; a blank-node graph beside a named one and the
/// default graph.
fn term_kind_quads() -> Vec<Quad> {
    use oxrdf::BlankNode;
    let s = iri_subject("s");
    let blank_s = NamedOrBlankNode::BlankNode(BlankNode::new("bs").unwrap());
    let p1 = iri("p1");
    let p2 = iri("p2");
    let g = iri_graph("g");
    let blank_g = GraphName::BlankNode(BlankNode::new("bg").unwrap());
    vec![
        Quad::new(
            s.clone(),
            p1.clone(),
            Term::NamedNode(iri("o-iri")),
            GraphName::DefaultGraph,
        ),
        Quad::new(
            s.clone(),
            p1.clone(),
            Term::BlankNode(BlankNode::new("bo").unwrap()),
            GraphName::DefaultGraph,
        ),
        Quad::new(s.clone(), p2.clone(), plain_literal("plain"), g.clone()),
        Quad::new(
            s.clone(),
            p2.clone(),
            Term::Literal(Literal::new_language_tagged_literal("hello", "en").unwrap()),
            g,
        ),
        Quad::new(
            s,
            p2.clone(),
            Term::Literal(Literal::new_typed_literal(
                "42",
                NamedNode::new("http://www.w3.org/2001/XMLSchema#integer").unwrap(),
            )),
            GraphName::DefaultGraph,
        ),
        Quad::new(
            blank_s.clone(),
            p1,
            plain_literal("blank subject, blank graph"),
            blank_g.clone(),
        ),
        Quad::new(
            blank_s,
            p2,
            plain_literal("blank subject, second row"),
            blank_g,
        ),
    ]
}

/// 2,000 quads with ~4,000 distinct terms: enough for the dictionary to be
/// FSST-compressed as built.
fn fsst_dictionary_quads() -> Vec<Quad> {
    (0..2_000)
        .map(|i| {
            make_quad(
                &format!("http://example.org/subject/{i:06}"),
                &format!("http://example.org/predicate/{}", i % 16),
                &format!("object value {:06}", i / 2),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// Every chunk of `store`'s held term column is FSST-encoded.
fn assert_dictionary_terms_fsst(store: &VortexRdfStore, when: &str) {
    let dict = store.dict_reader().unwrap().snapshot().unwrap().0;
    for chunk in dict.term_chunks() {
        assert_eq!(
            chunk.encoding_id().to_string(),
            "vortex.fsst",
            "{when}: dictionary chunk not FSST"
        );
    }
}

/// One quad as `(s, p, o, g)` N-Triples spellings, the default graph as `""`:
/// the spelling [`SharedQuad`](crate::store::SharedQuad) rows carry.
type Row = (String, String, String, String);

/// Quads as [`Row`]s, so the two decodes compare directly.
fn tuple_rows(quads: &[Quad]) -> Vec<Row> {
    quads
        .iter()
        .map(|q| {
            let r = crate::store::RawQuad::from_quad(q);
            (r.s, r.p, r.o, r.g)
        })
        .collect()
}

fn shared_tuple_rows(rows: &[crate::store::SharedQuad]) -> Vec<Row> {
    rows.iter()
        .map(|r| {
            (
                r.s.to_string(),
                r.p.to_string(),
                r.o.to_string(),
                r.g.to_string(),
            )
        })
        .collect()
}

/// The `(s, p, o, g)` rows of the code columns `cols`, in the order of the
/// code rows: each code decoded through `dict` and spelled as [`tuple_rows`]
/// spells quads. Fails on a code the dictionary does not hold.
async fn decoded_rows(cols: &[vortex_buffer::Buffer<TermCode>; 4], dict: &DictReader) -> Vec<Row> {
    let mut terms = Vec::with_capacity(4);
    for col in cols {
        terms.push(dict.decode_many(col.as_slice()).await.unwrap());
    }
    (0..cols[0].len())
        .map(|i| {
            let term = |c: usize| {
                terms[c][i]
                    .clone()
                    .expect("every code addresses the dictionary")
            };
            (term(0), term(1), term(2), term(3))
        })
        .collect()
}

/// A view's shared rows must be `quads_vec`'s rows — same content, same
/// order — whether materialized or streamed by chunk, and each must parse
/// back to the quad it came from. Hands the rows back for further checks.
async fn assert_shared_matches_quads(
    view: &VortexRdfStore,
    tag: &str,
) -> Vec<crate::store::SharedQuad> {
    let quads = view.quads_vec().await.unwrap();
    let shared = view.shared_quads_vec().await.unwrap();
    assert_eq!(shared_tuple_rows(&shared), tuple_rows(&quads), "{tag}");
    let chunked: Vec<crate::store::SharedQuad> = view
        .shared_quad_chunks()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flatten()
        .map(|row| row.unwrap())
        .collect();
    assert_eq!(chunked, shared, "{tag}: chunk stream");
    let parsed: Vec<Quad> = shared.iter().map(|r| r.to_quad().unwrap()).collect();
    assert_eq!(parsed, quads, "{tag}: to_quad");
    shared
}

/// A pattern for [`assert_patterns_agree`]: its name in failure messages, then
/// the subject, predicate, object and graph it binds.
type Pattern<'a> = (
    &'a str,
    Option<&'a NamedOrBlankNode>,
    Option<&'a NamedNode>,
    Option<&'a Term>,
    Option<&'a GraphName>,
);

/// [`assert_patterns_agree`] over patterns that each match some quad of
/// `want`, which it checks first: a test of the path a pattern takes passes
/// on no empty answer.
async fn assert_patterns_match(
    want: &VortexRdfStore,
    got: &[(&str, &VortexRdfStore)],
    patterns: &[Pattern<'_>],
) {
    for &(name, s, p, o, g) in patterns {
        assert!(
            matched_size(want, s, p, o, g).await > 0,
            "[{name}]: the pattern matches"
        );
    }
    assert_patterns_agree(want, got, patterns).await;
}

/// Every store in `got`, beside its name, answers each of `patterns` as `want`
/// does: the same size and the same quads.
async fn assert_patterns_agree(
    want: &VortexRdfStore,
    got: &[(&str, &VortexRdfStore)],
    patterns: &[Pattern<'_>],
) {
    for &(name, s, p, o, g) in patterns {
        let expected = matched_view(want, s, p, o, g).await;
        let size = expected.size().await.unwrap();
        let strings = view_strings(&expected).await;
        for (kind, store) in got {
            let view = matched_view(store, s, p, o, g).await;
            assert_eq!(
                view.size().await.unwrap(),
                size,
                "size diverged on [{name}] ({kind})"
            );
            assert_eq!(
                view_strings(&view).await,
                strings,
                "results diverged on [{name}] ({kind})"
            );
        }
    }
}
