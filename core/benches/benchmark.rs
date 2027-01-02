//! Benchmark suite for `vortex-rdf-core`.
//!
//! # Design: a star write path, a deliberately factorial match matrix
//!
//! The library exposes three independent axes — layout, secondary index, and
//! source (file vs in-memory) — plus a query pattern with 15 shapes. Their
//! full cross product is far more match instances than an upload budget
//! allows; the suite spends that budget differently per group:
//!
//! * **Serialize (Group 1)** is a star (one-factor-at-a-time) sweep: most
//!   write-path cross-products measure the same code, so we fix a baseline and
//!   vary one axis at a time, adding back only the interactions that genuinely
//!   change behaviour (e.g. Dictionary × index, where the index columns hold
//!   term codes rather than term strings).
//! * **Match (Group 2)** is a full 18-cell layout × index × source factorial
//!   (× 8 routing patterns × 2 cache regimes), plus a chained-view pair. Some
//!   cells are redundant on paper — a bound subject
//!   declines every secondary index in favour of the primary sorted `s`
//!   column, and a bound graph never routes through an index at all — but
//!   index-decline routing is exactly where a regression would go unnoticed,
//!   so the matrix is kept whole.
//!
//!   The regime axis is `match_cold_*` (each sample answers the first query on a
//!   freshly opened store) against `match_warm_*` (one store, reused). Both are
//!   needed: a cold-only suite cannot see caching work at all, and reports an
//!   improvement that only a resolved probe cache delivers as noise. Opening is
//!   never inside either measurement — it is its own benchmark (`open_file`).
//! * **Decode/load (Group 3) and dictionary access (Group 4)** sweep only
//!   the axis each path actually branches on.
//!
//! Each group below documents its baseline and what it sweeps.
//!
//! ## Query patterns, reduced to routing classes
//!
//! The 15 pattern shapes collapse to the eight the resolver actually branches
//! on: `S` (primary binary search), `SP` and `SPO` (the prefix probe over the
//! `(s, p, o, g)` order — each further bound role narrows the subject range in
//! place), `P` and `O` (single-column index probes), `PO` (the two-column
//! family prefix probe — `SecondaryByCopy`'s distinguishing capability), `G`
//! (no index covers graph, so the mask-scan / pushdown fallback), and `SPOG`
//! (every component bound — the prefix probe's full-width case in memory,
//! maximum residual filtering on file).
//!
//! ## Selectivity of the generated data
//!
//! The dataset is `support::dataset`, the same term shape the comparative
//! suites read from an N-Triples file — ten triples per subject, a 32-term
//! predicate vocabulary, one distinct object per two rows — generated in
//! process so this target stays uploadable to CodSpeed. Probes bind index 0 of
//! each role, which every role has, so no pattern can silently match zero rows.
//!
//! Selectivity therefore follows the row count rather than a fixed period, and
//! nothing here restates it: each run prints its own moduli and matched-row
//! counts as a `#dataset` line (see `dataset::shape_line`), which is where the
//! dashboard's figures come from.

use std::collections::HashMap;
use std::fmt;
use std::hint::black_box;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

use futures::future::try_join_all;
use futures::{StreamExt, stream};
use oxrdf::{NamedNode, NamedOrBlankNode};

use vortex_rdf_core::{LayoutStrategy, Probe, QuadColumn, VortexRdfError, VortexRdfStore, io};

// The module is shared with `match_lazy.rs` and compiled per-target; items
// only the other target uses are dead here by design.
#[allow(dead_code)]
#[macro_use]
mod support;
use support::subject_range::{RANGE_SUBJECTS, range_iri};
use support::*;

mod located;

fn main() {
    // Stamp what this run generated; the dashboard reads the line, divan
    // ignores it.
    println!(
        "{}",
        dataset::shape_line(bench_size(), dataset::WANT_GRAPHS)
    );
    divan::main();
}

// ══════════════════════════════════════════════════════════════════════════
// Group 1 — SERIALIZE (write path)
//
// The write path is the one place all three axes genuinely differ, so we vary
// them one at a time around a `default / no_index` baseline and
// add the one real interaction (Dictionary encodes the index as codes).
// ══════════════════════════════════════════════════════════════════════════

#[derive(Copy, Clone)]
struct SerCfg {
    layout: Layout,
    index: Index,
}

impl fmt::Debug for SerCfg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}_{}", self.layout.short(), self.index.short())
    }
}

const SERIALIZE_CONFIGS: &[SerCfg] = &[
    SerCfg {
        layout: Layout::Default,
        index: Index::None,
    }, // baseline
    // Layout axis (no index).
    SerCfg {
        layout: Layout::TypedObject,
        index: Index::None,
    },
    SerCfg {
        layout: Layout::Dictionary,
        index: Index::None,
    },
    // Index axis (Default layout).
    SerCfg {
        layout: Layout::Default,
        index: Index::ByReference,
    },
    SerCfg {
        layout: Layout::Default,
        index: Index::ByCopy,
    },
    // Interaction worth keeping: index columns as dictionary codes.
    SerCfg {
        layout: Layout::Dictionary,
        index: Index::ByCopy,
    },
];

#[divan::bench(args = SERIALIZE_CONFIGS, sample_count = HEAVY_SAMPLES)]
fn serialize(bencher: divan::Bencher, cfg: &SerCfg) {
    let cfg = *cfg;
    bencher
        .with_inputs(|| materialize_quads(bench_size()))
        .bench_values(|quads| {
            rt().block_on(async move {
                let mut buf = Vec::new();
                let stream = stream::iter(quads.into_iter().map(Ok::<_, VortexRdfError>));
                io::quads_stream_to_vortex_writer(
                    stream,
                    &mut buf,
                    cfg.layout.strategy(),
                    cfg.index.types(),
                )
                .await
                .expect("serialize failed");
                black_box(buf.len())
            })
        });
}

/// The out-of-core build over quads in no order: `serialize` of the
/// Dictionary layout with no index, its input in a fixed shuffle, so the
/// spill sorts its run from scratch (the `serialize` cells above feed the
/// dataset in order, which a sort passes over).
#[divan::bench(sample_count = HEAVY_SAMPLES)]
fn serialize_shuffled(bencher: divan::Bencher) {
    bencher
        .with_inputs(|| {
            let mut quads = materialize_quads(bench_size());
            shuffle(&mut quads);
            quads
        })
        .bench_values(|quads| {
            rt().block_on(async move {
                let mut buf = Vec::new();
                let stream = stream::iter(quads.into_iter().map(Ok::<_, VortexRdfError>));
                io::quads_stream_to_vortex_writer(
                    stream,
                    &mut buf,
                    LayoutStrategy::Dictionary,
                    vec![],
                )
                .await
                .expect("serialize failed");
                black_box(buf.len())
            })
        });
}

/// `items` in a fixed pseudo-random order: a Fisher-Yates shuffle driven by
/// a xorshift sequence from a constant seed, the same order every run.
fn shuffle<T>(items: &mut [T]) {
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for i in (1..items.len()).rev() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        items.swap(i, (state % (i as u64 + 1)) as usize);
    }
}

// ══════════════════════════════════════════════════════════════════════════
// Group 2 — MATCH (query path)
//
// Every layout × index × source cell sweeps the eight routing patterns in
// both cache regimes.
// ══════════════════════════════════════════════════════════════════════════

// The full layout × source × index match matrix, materializing, in both cache
// regimes: two groups per cell, named `match_{cold,warm}_{layout}_{index}_{source}`.
match_matrix!(
    true;
    // No secondary index.
    (Layout::Default, Index::None, Source::InMemory) => match_cold_default_noindex_mem / match_warm_default_noindex_mem,
    (Layout::Default, Index::None, Source::File) => match_cold_default_noindex_file / match_warm_default_noindex_file,
    (Layout::TypedObject, Index::None, Source::InMemory) => match_cold_typedobj_noindex_mem / match_warm_typedobj_noindex_mem,
    (Layout::TypedObject, Index::None, Source::File) => match_cold_typedobj_noindex_file / match_warm_typedobj_noindex_file,
    (Layout::Dictionary, Index::None, Source::InMemory) => match_cold_dict_noindex_mem / match_warm_dict_noindex_mem,
    (Layout::Dictionary, Index::None, Source::File) => match_cold_dict_noindex_file / match_warm_dict_noindex_file,
    // Secondary by reference.
    (Layout::Default, Index::ByReference, Source::InMemory) => match_cold_default_byref_mem / match_warm_default_byref_mem,
    (Layout::Default, Index::ByReference, Source::File) => match_cold_default_byref_file / match_warm_default_byref_file,
    (Layout::TypedObject, Index::ByReference, Source::InMemory) => match_cold_typedobj_byref_mem / match_warm_typedobj_byref_mem,
    (Layout::TypedObject, Index::ByReference, Source::File) => match_cold_typedobj_byref_file / match_warm_typedobj_byref_file,
    (Layout::Dictionary, Index::ByReference, Source::InMemory) => match_cold_dict_byref_mem / match_warm_dict_byref_mem,
    (Layout::Dictionary, Index::ByReference, Source::File) => match_cold_dict_byref_file / match_warm_dict_byref_file,
    // Secondary by copy.
    (Layout::Default, Index::ByCopy, Source::InMemory) => match_cold_default_bycopy_mem / match_warm_default_bycopy_mem,
    (Layout::Default, Index::ByCopy, Source::File) => match_cold_default_bycopy_file / match_warm_default_bycopy_file,
    (Layout::TypedObject, Index::ByCopy, Source::InMemory) => match_cold_typedobj_bycopy_mem / match_warm_typedobj_bycopy_mem,
    (Layout::TypedObject, Index::ByCopy, Source::File) => match_cold_typedobj_bycopy_file / match_warm_typedobj_bycopy_file,
    (Layout::Dictionary, Index::ByCopy, Source::InMemory) => match_cold_dict_bycopy_mem / match_warm_dict_bycopy_mem,
    (Layout::Dictionary, Index::ByCopy, Source::File) => match_cold_dict_bycopy_file / match_warm_dict_bycopy_file,
);
/// Chained refinement: `match_pattern(P)` then `match_pattern(O)` on the
/// resulting view — the headline "views narrow the same coordinate space"
/// feature, which no single-pattern benchmark exercises.
#[divan::bench(args = [Source::File, Source::InMemory], sample_count = QUERY_SAMPLES)]
fn match_chained(bencher: divan::Bencher, source: &Source) {
    let source = *source;
    let (_, p, o, _) = terms_for(Pattern::PO);
    let (p, o) = (p.unwrap(), o.unwrap());
    bencher
        .with_inputs(|| make_store(source, Layout::Default, Index::ByCopy, bench_size()))
        .bench_refs(|store| {
            rt().block_on(async {
                let after_p = store
                    .match_pattern(None, Some(&p), None, None)
                    .await
                    .expect("match P");
                let after_po = after_p
                    .match_pattern(None, None, Some(&o), None)
                    .await
                    .expect("match O on view");
                let quads = after_po.quads_vec().await.expect("execute chained match");
                black_box(quads)
            })
        });
}

// ══════════════════════════════════════════════════════════════════════════
// Group 3 — DECODE / LOAD (read-back path)
//
// The full-scan decode is the single most fundamental read, and where layouts
// diverge most: Dictionary decodes codes to terms, TypedObject reassembles the
// object from four columns. Load costs (opening a file, decoding IPC) are
// benchmarked in their own cells rather than sitting in untimed setup.
// ══════════════════════════════════════════════════════════════════════════

#[derive(Copy, Clone)]
struct DecodeCfg {
    layout: Layout,
    source: Source,
}

impl fmt::Debug for DecodeCfg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}_{}", self.layout.short(), self.source.short())
    }
}

const DECODE_CONFIGS: &[DecodeCfg] = &[
    DecodeCfg {
        layout: Layout::Default,
        source: Source::File,
    }, // baseline full scan
    DecodeCfg {
        layout: Layout::TypedObject,
        source: Source::File,
    }, // object reassembly
    DecodeCfg {
        layout: Layout::Dictionary,
        source: Source::File,
    }, // code → term
    DecodeCfg {
        layout: Layout::Default,
        source: Source::InMemory,
    }, // in-memory decode path
    DecodeCfg {
        layout: Layout::TypedObject,
        source: Source::InMemory,
    }, // in-memory object reassembly
    DecodeCfg {
        layout: Layout::Dictionary,
        source: Source::InMemory,
    }, // in-memory code → term
];

/// Decode every quad in the store (`quads()` → `Vec`). Index is irrelevant to a
/// full scan, so it is fixed to `None`.
#[divan::bench(args = DECODE_CONFIGS, sample_count = HEAVY_SAMPLES)]
fn decode_all(bencher: divan::Bencher, cfg: &DecodeCfg) {
    let cfg = *cfg;
    bencher
        .with_inputs(|| make_store(cfg.source, cfg.layout, Index::None, bench_size()))
        .bench_refs(|store| {
            rt().block_on(async {
                let quads = store.quads_vec().await.expect("decode all");
                black_box(quads.len())
            })
        });
}

/// Decode every quad in the store as shared-term rows (`shared_quads_vec()`
/// → `Vec`), the read the bindings' term columns go through: one string per
/// distinct term of a chunk under the Dictionary layout, one per run of rows
/// repeating a term under the string layouts.
#[divan::bench(args = DECODE_CONFIGS, sample_count = HEAVY_SAMPLES)]
fn decode_all_shared(bencher: divan::Bencher, cfg: &DecodeCfg) {
    let cfg = *cfg;
    bencher
        .with_inputs(|| make_store(cfg.source, cfg.layout, Index::None, bench_size()))
        .bench_refs(|store| {
            rt().block_on(async {
                let quads = store.shared_quads_vec().await.expect("decode all shared");
                black_box(quads.len())
            })
        });
}

/// The stores [`full_scan`] reads: the Dictionary layout, which every binding
/// suite's full scan reads too, on file and in memory.
const FULL_SCAN_CONFIGS: &[DecodeCfg] = &[
    DecodeCfg {
        layout: Layout::Dictionary,
        source: Source::File,
    },
    DecodeCfg {
        layout: Layout::Dictionary,
        source: Source::InMemory,
    },
];

/// Every quad's four terms streamed a chunk at a time and each one read
/// ([`scan_terms`]): the full scan the bindings' suites time (Java's
/// `iterateQuads`, Python's `iter_quads`, JavaScript's `match()`), so the
/// dashboard's throughput tiles read one contract on every tab. Warm: one
/// store, scanned once untimed, then reused by every sample.
#[divan::bench(args = FULL_SCAN_CONFIGS, sample_count = HEAVY_SAMPLES)]
fn full_scan(bencher: divan::Bencher, cfg: &DecodeCfg) {
    let store = make_store(cfg.source, cfg.layout, Index::None, bench_size());
    assert_eq!(
        scan_terms(&store),
        bench_size(),
        "a full scan reads every quad"
    );
    bencher.bench(|| scan_terms(&store));
}

/// [`full_scan`] on a store opened for each sample (untimed).
#[divan::bench(args = FULL_SCAN_CONFIGS, sample_count = HEAVY_SAMPLES)]
fn full_scan_cold(bencher: divan::Bencher, cfg: &DecodeCfg) {
    let cfg = *cfg;
    bencher
        .with_inputs(|| make_store(cfg.source, cfg.layout, Index::None, bench_size()))
        .bench_refs(|store| scan_terms(store));
}

/// The full scan's read: the store's quads as `shared_quad_chunks()` streams
/// them, each term's length summed so every term is read, as the bindings'
/// scans read theirs. Returns the rows read.
fn scan_terms(store: &VortexRdfStore) -> usize {
    rt().block_on(async {
        let mut chunks = store.shared_quad_chunks();
        let (mut rows, mut bytes) = (0, 0);
        while let Some(chunk) = chunks.next().await {
            for quad in chunk {
                let quad = quad.expect("full scan");
                bytes += quad.s.len() + quad.p.len() + quad.o.len() + quad.g.len();
                rows += 1;
            }
        }
        black_box(bytes);
        rows
    })
}

/// Export every quad as N-Quads into a `Vec` (`export_rdf`, behind the
/// CLI's `deserialize` and the bindings' `toRdf`): each stored term written
/// verbatim into its line.
#[divan::bench(args = DECODE_CONFIGS, sample_count = HEAVY_SAMPLES)]
fn export_nquads(bencher: divan::Bencher, cfg: &DecodeCfg) {
    let cfg = *cfg;
    bencher
        .with_inputs(|| make_store(cfg.source, cfg.layout, Index::None, bench_size()))
        .bench_values(|store| {
            rt().block_on(async {
                let mut out = Vec::new();
                vortex_rdf_core::export_rdf(store, &mut out, oxrdfio::RdfFormat::NQuads)
                    .await
                    .expect("export");
                black_box(out.len())
            })
        });
}

/// [`decode_all`] over a literal-bearing dataset. The main dataset's literals
/// are plain and escape-free, so this is the one benchmark whose decode reaches
/// the language-tag, datatype and unescape paths.
#[divan::bench(sample_count = HEAVY_SAMPLES)]
fn decode_all_literals(bencher: divan::Bencher) {
    bencher
        .with_inputs(|| cached_literal_store(bench_size()))
        .bench_refs(|store| {
            rt().block_on(async {
                let quads = store.quads_vec().await.expect("decode literals");
                black_box(quads.len())
            })
        });
}

/// Open a file-backed store: the footer (and, under Dictionary, the
/// dictionary's window bounds), memory-mapped.
#[divan::bench(args = [Layout::Default, Layout::TypedObject, Layout::Dictionary], sample_count = HEAVY_SAMPLES)]
fn open_file(bencher: divan::Bencher, layout: &Layout) {
    let layout = *layout;
    bencher
        .with_inputs(|| cached_file(layout, Index::None, bench_size()))
        .bench_refs(|path| {
            rt().block_on(async {
                let store = VortexRdfStore::from_file(path).await.expect("open file");
                black_box(store.layout())
            })
        });
}

/// Load a store from file bytes (`from_bytes`): root-layout validation plus a
/// full in-memory materialization off the buffer-backed file.
#[divan::bench(sample_count = HEAVY_SAMPLES)]
fn from_bytes(bencher: divan::Bencher) {
    bencher
        .with_inputs(|| cached_bytes(Layout::Default, Index::None, bench_size()))
        .bench_refs(|bytes| {
            rt().block_on(async {
                let store = VortexRdfStore::from_bytes(bytes).await.expect("from_bytes");
                black_box(store)
            })
        });
}

// ══════════════════════════════════════════════════════════════════════════
// Group 4 — DICTIONARY ACCESS (memory-mapped file vs whole-store load)
//
// A Dictionary file opened with `from_file` is memory-mapped: the term
// dictionary stays in its child and every probe or decode reads the mapped
// leaves it touches. `from_file_in_memory` loads the whole store, the
// dictionary lifted into memory (still FSST). The bench ids keep their
// `resident`/`file_backed` names so the dashboard's history lines up.
// ══════════════════════════════════════════════════════════════════════════

#[derive(Copy, Clone, PartialEq, Eq, Hash)]
enum DictResidency {
    Resident,
    FileBacked,
}

impl DictResidency {
    /// Open the store at `path` under this access mode.
    async fn open(self, path: &std::path::Path) -> VortexRdfStore {
        match self {
            Self::Resident => VortexRdfStore::from_file_in_memory(path).await,
            Self::FileBacked => VortexRdfStore::from_file(path).await,
        }
        .expect("open dictionary store")
    }

    fn short(self) -> &'static str {
        match self {
            Self::Resident => "resident",
            Self::FileBacked => "file_backed",
        }
    }
}

impl fmt::Debug for DictResidency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.short())
    }
}

const DICT_CONFIGS: &[DictResidency] = &[DictResidency::Resident, DictResidency::FileBacked];

static WRITER_FILE_CACHE: OnceLock<Mutex<HashMap<usize, PathBuf>>> = OnceLock::new();

/// A Dictionary-layout file (no indexes), built once per size as the
/// `quads_stream_to_vortex_file` product — the on-disk file the CLI and the
/// bindings write, with the writer's own column encodings. The Group 2/3 file
/// cells open a different artifact: `cached_file`, the `to_bytes`
/// re-serialization of a built store. Every Group 4 cell opens this one.
fn cached_writer_file(size: usize) -> PathBuf {
    memoized(&WRITER_FILE_CACHE, size, || {
        let dir = PathBuf::from("target/bench_vortex_files");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(format!("dict_{size}.vortex"));
        rt().block_on(async {
            io::quads_stream_to_vortex_file(
                generate_rdf_data_stream(size),
                &path,
                LayoutStrategy::Dictionary,
                Vec::new(),
            )
            .await
            .expect("write dictionary bench file");
        });
        path
    })
}

fn open_dict_store(residency: DictResidency, size: usize) -> VortexRdfStore {
    let path = cached_writer_file(size);
    rt().block_on(residency.open(&path))
}

/// Open cost across the access axis: the load pays every read at open, the
/// mapped open only the footer and the window bounds.
#[divan::bench(args = DICT_CONFIGS, sample_count = HEAVY_SAMPLES)]
fn dict_open(bencher: divan::Bencher, residency: &DictResidency) {
    let residency = *residency;
    bencher
        .with_inputs(|| cached_writer_file(bench_size()))
        .bench_refs(|path| {
            rt().block_on(async {
                let store = residency.open(path).await;
                black_box(store.layout())
            })
        });
}

/// `to_bytes` of a store opened from its file and left as it is, the
/// bindings' serialization of an opened store: the mapped open copies its
/// file, and the loaded one, held in memory, writes its rows, dictionary and
/// indexes again.
#[divan::bench(args = DICT_CONFIGS, sample_count = HEAVY_SAMPLES)]
fn dict_to_bytes(bencher: divan::Bencher, residency: &DictResidency) {
    let store = open_dict_store(*residency, bench_size());
    bencher.bench(|| {
        rt().block_on(async { black_box(store.to_bytes().await.expect("to_bytes").len()) })
    });
}

/// Cold term → code probes: a fully bound pattern (four dictionary probes) on a
/// store opened fresh each iteration, so nothing the store holds carries over
/// (the operating system's page cache does). Resident probes are in-memory
/// binary searches; file-backed ones pick a window by its bounds and
/// binary-search its leaf, rebuilt over the mapped segment.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn dict_probe_cold(bencher: divan::Bencher, residency: &DictResidency) {
    let residency = *residency;
    let (s, p, o, g) = terms_for(Pattern::SPOG);
    let (s, p, o, g) = (s.unwrap(), p.unwrap(), o.unwrap(), g.unwrap());
    bencher
        .with_inputs(|| open_dict_store(residency, bench_size()))
        .bench_refs(|store| {
            rt().block_on(async {
                let matched = store
                    .match_pattern(Some(&s), Some(&p), Some(&o), Some(&g))
                    .await
                    .expect("match SPOG");
                black_box(matched)
            })
        });
}

/// The same fully bound pattern on one shared store — the steady state of
/// repeated lookups for the *same* terms. No lookup result is kept, so every
/// iteration searches the dictionary again: in memory on one arm, through the
/// same windows of the mapped child, their pages warm, on the other.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn dict_probe_warm(bencher: divan::Bencher, residency: &DictResidency) {
    let store = open_dict_store(*residency, bench_size());
    let (s, p, o, g) = terms_for(Pattern::SPOG);
    let (s, p, o, g) = (s.unwrap(), p.unwrap(), o.unwrap(), g.unwrap());
    bencher.bench(|| {
        rt().block_on(async {
            let matched = store
                .match_pattern(Some(&s), Some(&p), Some(&o), Some(&g))
                .await
                .expect("match SPOG");
            black_box(matched)
        })
    });
}

/// Term→ID probes for a different subject every iteration, on one shared
/// store: the steady state of a query workload over a large term set —
/// distinct lookups against a store that has been open a while — and the cell
/// that prices the search across windows. The term is built outside the timed
/// closure, as the other probe cells do.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn dict_probe_distinct(bencher: divan::Bencher, residency: &DictResidency) {
    let store = open_dict_store(*residency, bench_size());
    let subjects = bench_moduli().n_subj;
    let next = AtomicUsize::new(0);
    bencher
        .with_inputs(|| {
            // Cycle the *distinct* subjects the generator emits, not the row
            // count: past `n_subj` the terms stop existing, and a probe that
            // misses measures the dictionary's absent-term path instead of the
            // search this cell is about.
            let i = next.fetch_add(1, Ordering::Relaxed) % subjects;
            NamedOrBlankNode::NamedNode(NamedNode::new_unchecked(dataset::subject_iri(i)))
        })
        .bench_refs(|s| {
            rt().block_on(async {
                let matched = store
                    .match_pattern(Some(s), None, None, None)
                    .await
                    .expect("match S");
                black_box(matched)
            })
        });
}

/// Reconstruction of a point result (subject-bound, the ten-odd rows describing
/// one resource), the subject's probe included: a file-backed dictionary
/// groups the chunk's handful of distinct codes by window and takes exactly
/// those rows out of each window it rebuilds.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn dict_decode_point(bencher: divan::Bencher, residency: &DictResidency) {
    let store = open_dict_store(*residency, bench_size());
    let (s, ..) = terms_for(Pattern::S);
    let s = s.unwrap();
    bencher.bench(|| {
        rt().block_on(async {
            let matched = store
                .match_pattern(Some(&s), None, None, None)
                .await
                .expect("match S");
            let quads = matched.quads_vec().await.expect("decode point");
            black_box(quads.len())
        })
    });
}

/// Reconstruction of a wide matched subset (predicate-bound, one 32nd of the
/// rows — the predicate vocabulary is 32 terms): resident decodes codes against
/// the in-memory dictionary; a file-backed dictionary takes each chunk's many
/// distinct codes out of the windows holding them. [`dict_decode_point`]
/// covers a point result.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn dict_decode_matched(bencher: divan::Bencher, residency: &DictResidency) {
    let store = open_dict_store(*residency, bench_size());
    let (_, p, ..) = terms_for(Pattern::P);
    let p = p.unwrap();
    bencher.bench(|| {
        rt().block_on(async {
            let matched = store
                .match_pattern(None, Some(&p), None, None)
                .await
                .expect("match P");
            let quads = matched.quads_vec().await.expect("decode matched");
            black_box(quads.len())
        })
    });
}

// ══════════════════════════════════════════════════════════════════════════
// Group 4b — NARROWING (keep / window / predicates / batches)
//
// The restrictions a query engine pushes below a pattern, on the Group 4
// file (both dictionary residencies where the dictionary is what answers):
// a `keep` applied inside a predicate-bound file view, a `LIMIT` window and
// an `ASK` over the same filtered view, a subject's probe kept to two of its
// objects, a predicate-bound probe kept by a pass under `LIMIT 10` and a
// count capped at ten, the predicate-bound view kept the same way under
// `LIMIT 10`, and that view of the Group 2 by-copy store, which an index
// serves, kept by a pass on its graph under `LIMIT 10`, a term predicate
// partitioning the dictionary, and a batch of subject probes.
// ══════════════════════════════════════════════════════════════════════════

/// A predicate-bound file view narrowed by a `keep` on its subject column:
/// the namespace range of the first half of the subjects — on this sorted
/// file one run, located in the mapped subject column and intersected with
/// the view's rows, with the predicate filter left pending beside it — the
/// shape a `VALUES`/`FILTER` pushdown takes on a file. Priced with the gather
/// of the surviving code columns, which is where the pending filter is
/// evaluated, so the number is what a consumer waits for.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn narrow_keep_range(bencher: divan::Bencher, residency: &DictResidency) {
    use vortex_rdf_core::Keep;
    let store = open_dict_store(*residency, bench_size());
    let (_, p, ..) = terms_for(Pattern::P);
    let p = p.unwrap();
    let keep = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let half = bench_moduli().n_subj / 2;
        let lo = dict
            .lower_bound(&format!("<{}", dataset::subject_iri(0)))
            .await
            .unwrap();
        let hi = dict
            .lower_bound(&format!("<{}", dataset::subject_iri(half)))
            .await
            .unwrap();
        Keep::range(lo..hi)
    });
    bencher.bench(|| {
        rt().block_on(async {
            let narrowed = store
                .match_pattern(None, Some(&p), None, None)
                .await
                .expect("match P")
                .keep(QuadColumn::S, &keep)
                .await
                .expect("keep");
            let columns = narrowed.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// A `VALUES` list on the object position over the whole store: every row
/// kept to 256 object codes spread over the dataset's objects, no pattern
/// bound, then gathered. On file one pass over the object column, each code
/// tested against the set; resident, a pass over the in-memory column.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn narrow_keep_object_set(bencher: divan::Bencher, residency: &DictResidency) {
    use vortex_rdf_core::Keep;
    let store = open_dict_store(*residency, bench_size());
    let keep = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let objects = bench_moduli().n_obj;
        let mut codes = Vec::new();
        for i in (0..objects).step_by((objects / 256).max(1)).take(256) {
            let term = dataset::object_term(i).to_ntriples();
            codes.extend(dict.encode(&term).await.unwrap());
        }
        assert!(!codes.is_empty(), "no object code found");
        Keep::set(codes)
    });
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store.keep(QuadColumn::O, &keep).await.expect("keep");
            let columns = kept.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// `FILTER(isLiteral(?o))` under a predicate-bound pattern: the view kept to
/// the dictionary's literal codes, one range, then gathered. On file the
/// pending predicate filter is evaluated in the same pass that reads and
/// tests the object column.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn narrow_keep_literal_objects(bencher: divan::Bencher, residency: &DictResidency) {
    use vortex_rdf_core::Keep;
    let store = open_dict_store(*residency, bench_size());
    let (_, p, ..) = terms_for(Pattern::P);
    let p = p.unwrap();
    let keep = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let (lo, hi) = dict.prefix_range("\"").await.unwrap();
        Keep::range(lo..hi)
    });
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&p), None, None)
                .await
                .expect("match P")
                .keep(QuadColumn::O, &keep)
                .await
                .expect("keep");
            let columns = kept.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// `LIMIT 64` over a predicate-bound file view: the filter's splits are
/// evaluated in file order and the window stops at the first that fills —
/// against the full match's gather, this is what `LIMIT` saves.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn narrow_window(bencher: divan::Bencher, residency: &DictResidency) {
    let store = open_dict_store(*residency, bench_size());
    let (_, p, ..) = terms_for(Pattern::P);
    let p = p.unwrap();
    bencher.bench(|| {
        rt().block_on(async {
            let windowed = store
                .match_pattern(None, Some(&p), None, None)
                .await
                .expect("match P")
                .window(0, 64)
                .await
                .expect("window");
            let columns = windowed.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// `ASK` over a predicate-bound file view: `exists` reads the filter up to
/// its first matching split.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn narrow_exists(bencher: divan::Bencher, residency: &DictResidency) {
    let store = open_dict_store(*residency, bench_size());
    let (_, p, ..) = terms_for(Pattern::P);
    let p = p.unwrap();
    bencher.bench(|| {
        rt().block_on(async {
            let matched = store
                .match_pattern(None, Some(&p), None, None)
                .await
                .expect("match P");
            black_box(matched.exists().await.expect("exists"))
        })
    });
}

/// The store of `residency` beside the predicate-bound probe the probe
/// benches run, cut to `limit` rows.
fn predicate_probe(residency: DictResidency, limit: Option<usize>) -> (VortexRdfStore, Probe) {
    let store = open_dict_store(residency, bench_size());
    let (_, p, ..) = terms_for(Pattern::P);
    let mut probe = Probe::new(None, p, None, None);
    probe.limit = limit;
    (store, probe)
}

/// `ASK` through the probe API the bindings call: `count_probe` of a
/// predicate-bound pattern with a limit of one.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_exists(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = predicate_probe(*residency, Some(1));
    bencher.bench(|| {
        rt().block_on(async { black_box(store.count_probe(&probe).await.expect("count_probe")) })
    });
}

/// `COUNT` through the probe API: `count_probe` of a predicate-bound pattern
/// with no limit, every matching row counted; on file, the pattern's filter
/// evaluated over every split of the file.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_count(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = predicate_probe(*residency, None);
    bencher.bench(|| {
        rt().block_on(async { black_box(store.count_probe(&probe).await.expect("count_probe")) })
    });
}

/// The store of `residency` beside subject 0's probe of codes (`s ? ? ?`),
/// the subject's ten rows: a join's per-binding probe, as a query engine
/// holding codes sends it.
fn subject_probe(residency: DictResidency) -> (VortexRdfStore, Probe) {
    use vortex_rdf_core::CodePattern;
    let store = open_dict_store(residency, bench_size());
    let subject = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        dict.encode(&format!("<{}>", dataset::subject_iri(0)))
            .await
            .unwrap()
            .expect("subject 0's code")
    });
    let pattern = CodePattern::new(Some(subject), None, None, None);
    (store, Probe::from(pattern))
}

/// The rows of a per-binding probe ([`subject_probe`]): its code columns
/// through `probe_codes`, the read a join makes once a binding. Ten rows
/// cost little more to read than their run costs to locate, so a fixed cost
/// a small read picks up shows here, where a longer read would hide it.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_subject_rows(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = subject_probe(*residency);
    bencher.bench(|| {
        rt().block_on(async {
            let columns = store.probe_codes(&probe).await.expect("probe_codes");
            black_box(columns[0].len())
        })
    });
}

/// [`subject_probe`]'s store and probe, kept to the objects of two of its
/// rows and cut to `limit` rows: the same probe under a `VALUES` block or a
/// `FILTER` on the object.
fn subject_keep_probe(residency: DictResidency, limit: Option<usize>) -> (VortexRdfStore, Probe) {
    use vortex_rdf_core::Keep;
    let (store, probe) = subject_probe(residency);
    let rows = rt()
        .block_on(store.probe_codes(&probe))
        .expect("subject 0's rows");
    let objects = &rows[2];
    assert!(objects.len() > 2, "subject 0 has rows to keep and to leave");
    let keep = Keep::set([objects[0], objects[objects.len() / 2]]);
    (store, probe.keep(QuadColumn::O, keep).window(0, limit))
}

/// `COUNT` of a per-binding probe with a keep ([`subject_keep_probe`]),
/// through `count_probe`: the subject's located run, sorted by predicate,
/// tests the keep on its ten rows, where the general match would build a
/// view, match it and keep it.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_keep_count(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = subject_keep_probe(*residency, None);
    bencher.bench(|| {
        rt().block_on(async { black_box(store.count_probe(&probe).await.expect("count_probe")) })
    });
}

/// `LIMIT 64` of a per-binding probe with a keep ([`subject_keep_probe`]):
/// its code columns through `probe_codes`, the read the bindings make.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_keep_window(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = subject_keep_probe(*residency, Some(64));
    bencher.bench(|| {
        rt().block_on(async {
            let columns = store.probe_codes(&probe).await.expect("probe_codes");
            black_box(columns[0].len())
        })
    });
}

/// A keep on the object of the predicate-bound pattern the probe benches
/// run ([`predicate_probe`]): the objects of 64 of its rows spread evenly
/// over them, a `VALUES` block on the object, which no index answers on this
/// file, so the keep is one pass over the pattern's rows, whose tenth kept
/// row is about a sixth of the way in. An object is in about one of a
/// predicate's rows here, so the objects of fewer rows would keep fewer than
/// ten, and a pass under `LIMIT 10` would reach every row.
fn spread_objects(store: &VortexRdfStore, probe: &Probe) -> vortex_rdf_core::Keep {
    use vortex_rdf_core::Keep;
    rt().block_on(async {
        let rows = store.probe_codes(probe).await.expect("the pattern's rows");
        let objects = &rows[2];
        let step = (objects.len() / 64).max(1);
        let keep = Keep::set(objects.iter().step_by(step).take(64).copied());
        let kept = probe.clone().keep(QuadColumn::O, keep.clone());
        let kept = store.count_probe(&kept).await.expect("the kept rows");
        assert!(
            kept > 10,
            "the keep holds more rows than the window: {kept}"
        );
        keep
    })
}

/// The store of `residency` beside the predicate-bound probe the probe
/// benches run ([`predicate_probe`]), kept to [`spread_objects`] and cut to
/// ten rows: `LIMIT 10` under a `VALUES` block on the object, one pass over
/// the pattern's rows that stops at the tenth kept row.
fn predicate_kept_probe(residency: DictResidency) -> (VortexRdfStore, Probe) {
    let (store, probe) = predicate_probe(residency, None);
    let keep = spread_objects(&store, &probe);
    (store, probe.keep(QuadColumn::O, keep).window(0, Some(10)))
}

/// `LIMIT 10` of a predicate-bound probe kept by a pass
/// ([`predicate_kept_probe`]), through `probe_codes`: the pass stops at the
/// tenth kept row, a piece or a zone of the pattern's rows in, where it once
/// tested every row the pattern matches.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_kept_pass_window(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = predicate_kept_probe(*residency);
    bencher.bench(|| {
        rt().block_on(async {
            let columns = store.probe_codes(&probe).await.expect("probe_codes");
            black_box(columns[0].len())
        })
    });
}

/// A count capped at ten of a predicate-bound probe kept by a pass
/// ([`predicate_kept_probe`]), through `count_probe`: the pass stops once
/// ten rows are kept.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_kept_pass_count(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = predicate_kept_probe(*residency);
    bencher.bench(|| {
        rt().block_on(async { black_box(store.count_probe(&probe).await.expect("count_probe")) })
    });
}

/// `LIMIT 10` of a predicate-bound view kept by a pass ([`spread_objects`]),
/// read as rdf-fusion's first poll reads it: `match_pattern`, `keep_many` on
/// the object, `window(0, 10)` and the window's code columns, run afresh
/// each iteration. The keep waits on the view, and the window runs its pass
/// only to the tenth kept row, a piece or a zone of the pattern's rows in,
/// where the keep once tested every row the pattern matches.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn view_kept_pass_window(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = predicate_probe(*residency, None);
    let keeps = [(QuadColumn::O, spread_objects(&store, &probe))];
    let (_, p, ..) = terms_for(Pattern::P);
    let p = p.unwrap();
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&p), None, None)
                .await
                .expect("match P")
                .keep_many(&keeps)
                .await
                .expect("keep_many");
            let window = kept.window(0, 10).await.expect("window");
            let columns = window.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// A range of the graphs' codes admitting about half the rows of `view`:
/// the first half of its distinct graphs, each of which holds as many of
/// its rows here, more rows than a `LIMIT 10` window.
fn half_the_graphs(view: &VortexRdfStore) -> vortex_rdf_core::Keep {
    use vortex_rdf_core::{Keep, TermCode};
    rt().block_on(async {
        let columns = view.code_columns_gathered().await.expect("gather");
        let mut graphs: Vec<TermCode> = columns[3].iter().copied().collect();
        graphs.sort_unstable();
        graphs.dedup();
        assert!(graphs.len() > 1, "the view's rows are in several graphs");
        let keep = Keep::range(graphs[0]..graphs[graphs.len() / 2]);
        let kept = view.keep(QuadColumn::G, &keep).await.expect("keep");
        let kept = kept.size().await.expect("the kept rows");
        let rows = view.size().await.expect("the view's rows");
        assert!(
            10 < kept && kept < rows,
            "the keep holds more rows than the window, not every row: {kept} of {rows}"
        );
        keep
    })
}

/// [`view_kept_pass_window`] over a view an index serves: the
/// predicate-bound view of the Group 2 by-copy Dictionary store, one run of
/// `index:posg`, opened under `residency` and kept by [`half_the_graphs`],
/// read as rdf-fusion's first poll reads it, run afresh each iteration. The
/// run is sorted on the object, so no lookup answers the graph: the keep
/// waits on the view, and the window runs its pass in the index's order
/// only as far as the piece of the run that holds the tenth kept row, where
/// the keep once tested every row of the run.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn served_view_kept_pass_window(bencher: divan::Bencher, residency: &DictResidency) {
    let path = cached_file(Layout::Dictionary, Index::ByCopy, bench_size());
    let store = rt().block_on(residency.open(&path));
    let (_, p, ..) = terms_for(Pattern::P);
    let p = p.unwrap();
    let view = rt().block_on(store.match_pattern(None, Some(&p), None, None));
    let keeps = [(QuadColumn::G, half_the_graphs(&view.expect("match P")))];
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&p), None, None)
                .await
                .expect("match P")
                .keep_many(&keeps)
                .await
                .expect("keep_many");
            let window = kept.window(0, 10).await.expect("window");
            let columns = window.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// A range of the subjects' codes admitting fewer rows of `view` than a
/// `LIMIT 10` window: five of its subjects, from the middle of their codes.
fn five_subjects(view: &VortexRdfStore) -> vortex_rdf_core::Keep {
    use vortex_rdf_core::{Keep, TermCode};
    rt().block_on(async {
        let columns = view.code_columns_gathered().await.expect("gather");
        let mut subjects: Vec<TermCode> = columns[0].iter().copied().collect();
        subjects.sort_unstable();
        subjects.dedup();
        let at = subjects.len() / 2;
        let keep = Keep::range(subjects[at]..subjects[at + 5]);
        let kept = view.keep(QuadColumn::S, &keep).await.expect("keep");
        let kept = kept.size().await.expect("the kept rows");
        assert!(
            0 < kept && kept < 10,
            "the keep holds some rows, fewer than the window: {kept}"
        );
        keep
    })
}

/// [`served_view_kept_pass_window`] kept by [`five_subjects`]: the keep
/// admits fewer rows than the window, so the window runs its pass over every
/// row of the run. The range asks whether the view's run moves to the
/// base's rows of the five subjects (`RunToBase`), its subjects searched in
/// the base when the keep is called; on this store testing the range at the
/// run's rows costs less, and the pass answers, as for
/// [`served_window_kept_pass_to_the_end`].
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn served_view_kept_pass_to_the_end(bencher: divan::Bencher, residency: &DictResidency) {
    let path = cached_file(Layout::Dictionary, Index::ByCopy, bench_size());
    let store = rt().block_on(residency.open(&path));
    let (_, p, ..) = terms_for(Pattern::P);
    let p = p.unwrap();
    let view = rt().block_on(store.match_pattern(None, Some(&p), None, None));
    let keeps = [(QuadColumn::S, five_subjects(&view.expect("match P")))];
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&p), None, None)
                .await
                .expect("match P")
                .keep_many(&keeps)
                .await
                .expect("keep_many");
            let window = kept.window(0, 10).await.expect("window");
            let columns = window.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// [`served_view_kept_pass_to_the_end`] on the view narrowed first to all
/// its rows but the last, `window(0, rows - 1)`: a narrowed view's subject
/// range is passed, not moved, so the window runs the pass over every row
/// it covers, as a keep run whole does.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn served_window_kept_pass_to_the_end(bencher: divan::Bencher, residency: &DictResidency) {
    let path = cached_file(Layout::Dictionary, Index::ByCopy, bench_size());
    let store = rt().block_on(residency.open(&path));
    let (_, p, ..) = terms_for(Pattern::P);
    let p = p.unwrap();
    let view = rt().block_on(store.match_pattern(None, Some(&p), None, None));
    let view = view.expect("match P");
    let rows = rt().block_on(view.size()).expect("the view's rows");
    let keeps = [(QuadColumn::S, five_subjects(&view))];
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&p), None, None)
                .await
                .expect("match P")
                .window(0, rows - 1)
                .await
                .expect("narrow")
                .keep_many(&keeps)
                .await
                .expect("keep_many");
            let window = kept.window(0, 10).await.expect("window");
            let columns = window.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// The subject-range store ([`subject_range::quads`]), written once per
/// index set under `target/bench_vortex_files`: the view `(? type ? ?)` is a
/// whole run of 20,000 rows, which `index:posg` sorts by class before
/// subject.
fn subject_range_file(index: Index) -> PathBuf {
    use vortex_rdf_core::RawQuad;
    static PATHS: OnceLock<Mutex<HashMap<&'static str, PathBuf>>> = OnceLock::new();
    let mut paths = PATHS.get_or_init(Default::default).lock().unwrap();
    paths
        .entry(index.short())
        .or_insert_with(|| {
            let quads = subject_range::quads().map(|quad| RawQuad::from_quad(&quad));
            let dir = PathBuf::from("target/bench_vortex_files");
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join(format!("subject_range_{}.vortex", index.short()));
            rt().block_on(async {
                io::quads_stream_to_vortex_file(
                    stream::iter(quads.map(Ok)),
                    &path,
                    LayoutStrategy::Dictionary,
                    index.types(),
                )
                .await
                .expect("write the subject-range bench file");
            });
            path
        })
        .clone()
}

/// A subject-range bench's store: its index set and residency.
#[derive(Copy, Clone)]
struct RangeStore(Index, DictResidency);

impl fmt::Debug for RangeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}_{}", self.0.short(), self.1.short())
    }
}

/// Every [`RangeStore`]: by copy and by reference, each resident and
/// file-backed.
const RANGE_STORES: &[RangeStore] = &[
    RangeStore(Index::ByCopy, DictResidency::Resident),
    RangeStore(Index::ByCopy, DictResidency::FileBacked),
    RangeStore(Index::ByReference, DictResidency::Resident),
    RangeStore(Index::ByReference, DictResidency::FileBacked),
];

/// The subject-range store of `at` ([`subject_range_file`]) beside its
/// predicate `type` and the range of 200 of its subjects, 1% of them
/// (`s10000..s10200`), whose 400 rows of the base a view's range reads. A
/// bench cannot see the path it times: the core test
/// `the_subject_range_view_benches_read_the_range` holds that by copy the
/// range moves the run to those rows (`RunToBase`) and waits as a lookup,
/// and by reference a read cuts the run to them, none of its ids read.
fn subject_range_view(at: RangeStore) -> (VortexRdfStore, NamedNode, vortex_rdf_core::Keep) {
    let RangeStore(index, residency) = at;
    let store = rt().block_on(residency.open(&subject_range_file(index)));
    let keep = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let mut codes = Vec::new();
        for name in ["s10000", "s10200"] {
            let spelling = format!("<{}>", range_iri(name).as_str());
            codes.push(
                dict.encode(&spelling)
                    .await
                    .unwrap()
                    .expect("a subject's code"),
            );
        }
        vortex_rdf_core::Keep::range(codes[0]..codes[1])
    });
    (store, range_iri("type"), keep)
}

/// `COUNT` of the view `(? type ? ?)` kept to [`subject_range_view`]'s
/// 200 subjects: `match_pattern`, `keep` on the subject and `size`, run
/// afresh each iteration, reading the range's rows of the base rather than
/// passing over the view's 20,000.
#[divan::bench(args = RANGE_STORES, sample_count = QUERY_SAMPLES)]
fn view_keep_subject_range_count(bencher: divan::Bencher, at: &RangeStore) {
    let (store, kind, keep) = subject_range_view(*at);
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&kind), None, None)
                .await
                .expect("match type")
                .keep(QuadColumn::S, &keep)
                .await
                .expect("keep");
            black_box(kept.size().await.expect("size"))
        })
    });
}

/// `LIMIT 10` of the view [`view_keep_subject_range_count`] keeps:
/// `match_pattern`, `keep` on the subject, `window(0, 10)` and the window's
/// code columns, run afresh each iteration, the window reading the range's
/// rows only to its tenth.
#[divan::bench(args = RANGE_STORES, sample_count = QUERY_SAMPLES)]
fn view_keep_subject_range_window(bencher: divan::Bencher, at: &RangeStore) {
    let (store, kind, keep) = subject_range_view(*at);
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&kind), None, None)
                .await
                .expect("match type")
                .keep(QuadColumn::S, &keep)
                .await
                .expect("keep");
            let window = kept.window(0, 10).await.expect("window");
            let columns = window.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// The view `(? type ? ?)`, matched once, of [`subject_range_view`]'s store
/// beside its range, for a bench that keeps it again each iteration.
fn subject_range_matched(at: RangeStore) -> (VortexRdfStore, vortex_rdf_core::Keep) {
    let (store, kind, keep) = subject_range_view(at);
    let view = rt()
        .block_on(store.match_pattern(None, Some(&kind), None, None))
        .expect("match type");
    (view, keep)
}

/// [`view_keep_subject_range_count`] on one view, matched once: each
/// iteration keeps it to the 200 subjects again and counts them, as a
/// caller holding a view and sweeping ranges over it does. By reference the
/// count is the length of the run the range cuts, no id of it read.
#[divan::bench(args = RANGE_STORES, sample_count = QUERY_SAMPLES)]
fn view_rekeep_subject_range_count(bencher: divan::Bencher, at: &RangeStore) {
    let (view, keep) = subject_range_matched(*at);
    bencher.bench(|| {
        rt().block_on(async {
            let kept = view.keep(QuadColumn::S, &keep).await.expect("keep");
            black_box(kept.size().await.expect("size"))
        })
    });
}

/// [`view_keep_subject_range_window`] on one view, matched once: each
/// iteration keeps it to the 200 subjects again and reads its first 10
/// rows' code columns, by reference walking the cut run to its tenth row.
#[divan::bench(args = RANGE_STORES, sample_count = QUERY_SAMPLES)]
fn view_rekeep_subject_range_window(bencher: divan::Bencher, at: &RangeStore) {
    let (view, keep) = subject_range_matched(*at);
    bencher.bench(|| {
        rt().block_on(async {
            let kept = view.keep(QuadColumn::S, &keep).await.expect("keep");
            let window = kept.window(0, 10).await.expect("window");
            let columns = window.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// [`view_rekeep_subject_range_count`] on a view read whole once, before
/// the iterations: by reference each keep is a binary search of the ids
/// that read sorted, nothing left to wait.
#[divan::bench(args = RANGE_STORES, sample_count = QUERY_SAMPLES)]
fn view_rekeep_subject_range_count_read(bencher: divan::Bencher, at: &RangeStore) {
    let (view, keep) = subject_range_matched(*at);
    let read = rt().block_on(view.code_columns_gathered()).expect("read");
    black_box(read[0].len());
    bencher.bench(|| {
        rt().block_on(async {
            let kept = view.keep(QuadColumn::S, &keep).await.expect("keep");
            black_box(kept.size().await.expect("size"))
        })
    });
}

/// The subject-range store of `at` beside its predicate `name` and the
/// keeps of [`view_keep_subject_range_and_name`]: [`subject_range_view`]'s
/// range of 200 subjects and the name `n10100`, which one of them holds.
fn subject_range_and_name(
    at: RangeStore,
) -> (
    VortexRdfStore,
    NamedNode,
    Vec<(QuadColumn, vortex_rdf_core::Keep)>,
) {
    let (store, _, range) = subject_range_view(at);
    let name = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let spelling = format!("<{}>", range_iri("n10100").as_str());
        dict.encode(&spelling)
            .await
            .unwrap()
            .expect("a name's code")
    });
    let keeps = vec![
        (QuadColumn::S, range),
        (QuadColumn::O, vortex_rdf_core::Keep::set([name])),
    ];
    (store, range_iri("name"), keeps)
}

/// `LIMIT 10` of the view `(? name ? ?)` kept in one `keep_many` to
/// [`subject_range_view`]'s 200 subjects and to the name `n10100`, which
/// one of them holds: `match_pattern`, `keep_many`, `window(0, 10)` and the
/// window's code columns, run afresh each iteration. By copy the name is
/// searched in the run, which `index:posg` sorts by it, and the range is
/// passed over the one row that leaves, its run's move not weighed and none
/// of the range's 400 rows of the base read: the core test
/// `the_subject_range_and_name_bench_searches_the_name` holds that path,
/// which a bench cannot see.
#[divan::bench(args = RANGE_STORES, sample_count = QUERY_SAMPLES)]
fn view_keep_subject_range_and_name(bencher: divan::Bencher, at: &RangeStore) {
    let (store, name, keeps) = subject_range_and_name(*at);
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&name), None, None)
                .await
                .expect("match name")
                .keep_many(&keeps)
                .await
                .expect("keep");
            let window = kept.window(0, 10).await.expect("window");
            let columns = window.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// The codes of the subject-range store's IRIs `{prefix}{i:05}`, one for
/// each `i` of `named`.
async fn range_codes(
    store: &VortexRdfStore,
    prefix: &str,
    named: &[usize],
) -> Vec<vortex_rdf_core::TermCode> {
    let dict = store.dict_reader().expect("dictionary handle");
    let mut codes = Vec::with_capacity(named.len());
    for i in named {
        let spelling = format!("<{}>", range_iri(&format!("{prefix}{i:05}")).as_str());
        codes.push(
            dict.encode(&spelling)
                .await
                .unwrap()
                .expect("a term's code"),
        );
    }
    codes
}

/// The subject-range store of `at` ([`subject_range_file`]) beside its
/// predicate `name`, every `every`th of its names (`n00000`, then
/// `n{every:05}`, ...), and the first 100 of their subjects. A bench cannot
/// see the path it times: the core tests
/// `the_object_then_subject_benches_locate_the_subjects` and
/// `the_searched_object_then_subject_benches_locate_the_subjects` hold
/// what each cell's names do, and that the subjects kept after them are
/// planned with them, located in the base first.
fn object_then_subject_view(
    at: RangeStore,
    every: usize,
) -> (
    VortexRdfStore,
    NamedNode,
    vortex_rdf_core::Keep,
    vortex_rdf_core::Keep,
) {
    let RangeStore(index, residency) = at;
    let store = rt().block_on(residency.open(&subject_range_file(index)));
    let named: Vec<usize> = (0..RANGE_SUBJECTS).step_by(every).collect();
    let (names, subjects) = rt().block_on(async {
        let names = range_codes(&store, "n", &named).await;
        let subjects = range_codes(&store, "s", &named[..100]).await;
        (names, subjects)
    });
    (
        store,
        range_iri("name"),
        vortex_rdf_core::Keep::set(names),
        vortex_rdf_core::Keep::set(subjects),
    )
}

/// `COUNT` of the view `(? name ? ?)` of [`object_then_subject_view`]'s
/// store kept to its names, then to its subjects, one keep at a time:
/// `match_pattern`, `keep` on the object, `keep` on the subject and `size`,
/// run afresh each iteration.
fn bench_object_then_subject(
    bencher: divan::Bencher,
    (store, name, names, subjects): (
        VortexRdfStore,
        NamedNode,
        vortex_rdf_core::Keep,
        vortex_rdf_core::Keep,
    ),
) {
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&name), None, None)
                .await
                .expect("match name")
                .keep(QuadColumn::O, &names)
                .await
                .expect("keep the names")
                .keep(QuadColumn::S, &subjects)
                .await
                .expect("keep the subjects");
            black_box(kept.size().await.expect("size"))
        })
    });
}

/// [`bench_object_then_subject`] of 400 names, every 50th, then 100 of
/// their subjects. The names wait as a pass over the view's 20,000 rows;
/// the subjects, planned with them, are located in the base and the names
/// tested at their 100 rows, where passing the view's 20,000 rows tested
/// both.
#[divan::bench(args = RANGE_STORES, sample_count = QUERY_SAMPLES)]
fn view_keep_object_then_subject(bencher: divan::Bencher, at: &RangeStore) {
    bench_object_then_subject(bencher, object_then_subject_view(*at, 50));
}

/// The subject-range stores whose views a copy index serves.
const SERVED_RANGE_STORES: &[RangeStore] = &[
    RangeStore(Index::ByCopy, DictResidency::Resident),
    RangeStore(Index::ByCopy, DictResidency::FileBacked),
];

/// [`bench_object_then_subject`] of 200 names, every 100th, then 100 of
/// their subjects, by copy: at least the 128 codes a served view's lookup
/// needs to wait, and at most the 220 a search of the view's 20,000 rows
/// answers, so the names wait as a lookup of the served run. The subjects,
/// planned with it, are located in the base and the names tested at their
/// 100 rows, the lookup never run.
#[divan::bench(args = SERVED_RANGE_STORES, sample_count = QUERY_SAMPLES)]
fn view_keep_searched_object_then_subject(bencher: divan::Bencher, at: &RangeStore) {
    bench_object_then_subject(bencher, object_then_subject_view(*at, 100));
}

/// Nodes of the by-reference tree ([`tree_file`]).
const TREE_NODES: usize = 20_000;

/// The by-reference tree's IRI named `name`.
fn tree_iri(name: &str) -> NamedNode {
    NamedNode::new_unchecked(format!("http://example.org/tree/{name}"))
}

/// A tree of [`TREE_NODES`] nodes with `index:ref-p` and `index:ref-o`,
/// written once under `target/bench_vortex_files`: every node a label and a
/// type, and each but the root `sub` its parent, node `(i - 1) / 5`.
fn tree_file() -> PathBuf {
    use oxrdf::{GraphName, Literal, Quad};
    use vortex_rdf_core::RawQuad;
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| {
        let node = |i: usize| tree_iri(&format!("n{i:05}"));
        let quad =
            |s, p, o: oxrdf::Term| RawQuad::from_quad(&Quad::new(s, p, o, GraphName::DefaultGraph));
        let quads = (0..TREE_NODES).flat_map(move |i| {
            let parent = (i > 0).then(|| quad(node(i), tree_iri("sub"), node((i - 1) / 5).into()));
            let label = quad(
                node(i),
                tree_iri("label"),
                Literal::new_simple_literal(format!("n{i}")).into(),
            );
            let kind = quad(node(i), tree_iri("type"), tree_iri("Node").into());
            parent.into_iter().chain([label, kind])
        });
        let dir = PathBuf::from("target/bench_vortex_files");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tree_by_reference.vortex");
        rt().block_on(async {
            io::quads_stream_to_vortex_file(
                stream::iter(quads.map(Ok)),
                &path,
                LayoutStrategy::Dictionary,
                Index::ByReference.types(),
            )
            .await
            .expect("write the tree bench file");
        });
        path
    })
    .clone()
}

/// The tree's store of `residency` beside `(? sub ?)`'s probe, its 19,999
/// rows kept to the 40 children of eight parents spread over the tree, cut
/// to `limit` rows: the `VALUES` of a nested loop's parents, which the
/// run of `sub` in `index:ref-p` lists from `index:ref-o` (eight searches
/// and 40 rows) rather than testing its every row. A bench cannot see the
/// path it times: the core test `the_listed_keep_benches_list` holds that
/// this probe lists, counted and read to 64 rows.
fn listed_keep_probe(residency: DictResidency, limit: Option<usize>) -> (VortexRdfStore, Probe) {
    use vortex_rdf_core::{CodePattern, Keep};
    let store = rt().block_on(residency.open(&tree_file()));
    let probe = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let names =
            std::iter::once("sub".to_owned()).chain((0..8).map(|i| format!("n{:05}", i * 500)));
        let mut codes = Vec::new();
        for name in names {
            let spelling = format!("<{}>", tree_iri(&name).as_str());
            codes.push(
                dict.encode(&spelling)
                    .await
                    .unwrap()
                    .expect("a tree term's code"),
            );
        }
        let probe = Probe::from(CodePattern::new(None, Some(codes[0]), None, None))
            .keep(QuadColumn::O, Keep::set(codes[1..].iter().copied()));
        let kept = store.count_probe(&probe).await.expect("the kept children");
        assert_eq!(kept, 40, "five children of each of eight parents");
        probe
    });
    (store, probe.window(0, limit))
}

/// `COUNT` of a set keep a reference run lists ([`listed_keep_probe`]),
/// through `count_probe`.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_keep_listed_count(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = listed_keep_probe(*residency, None);
    bencher.bench(|| {
        rt().block_on(async { black_box(store.count_probe(&probe).await.expect("count_probe")) })
    });
}

/// `LIMIT 64` of a set keep a reference run lists ([`listed_keep_probe`]):
/// its code columns through `probe_codes`, the read the bindings make.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_keep_listed_window(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = listed_keep_probe(*residency, Some(64));
    bencher.bench(|| {
        rt().block_on(async {
            let columns = store.probe_codes(&probe).await.expect("probe_codes");
            black_box(columns[0].len())
        })
    });
}

/// The tree's store of `residency` beside `(? sub ?)`'s probe, its 19,999
/// rows kept to the range of parents `n00000` to `n00007`, their 40
/// children: a nested loop's consecutive parents, which the run of `sub` in
/// `index:ref-p` lists as the range's slice of `index:ref-o` (two searches
/// and 40 rows) rather than testing its every row. A bench cannot see the
/// path it times: the core tests `the_listed_range_benches_list` and
/// `the_listed_range_view_bench_lists` hold that this probe and its view
/// list.
fn listed_range_probe(residency: DictResidency) -> (VortexRdfStore, Probe) {
    use vortex_rdf_core::{CodePattern, Keep};
    let store = rt().block_on(residency.open(&tree_file()));
    let probe = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let mut codes = Vec::new();
        for name in ["sub", "n00000", "n00008"] {
            let spelling = format!("<{}>", tree_iri(name).as_str());
            codes.push(
                dict.encode(&spelling)
                    .await
                    .unwrap()
                    .expect("a tree term's code"),
            );
        }
        let probe = Probe::from(CodePattern::new(None, Some(codes[0]), None, None))
            .keep(QuadColumn::O, Keep::range(codes[1]..codes[2]));
        let kept = store.count_probe(&probe).await.expect("the kept children");
        assert_eq!(kept, 40, "five children of each of eight parents");
        probe
    });
    (store, probe)
}

/// `COUNT` of a range keep a reference run lists as its slice
/// ([`listed_range_probe`]), through `count_probe`.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_keep_range_listed_count(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = listed_range_probe(*residency);
    bencher.bench(|| {
        rt().block_on(async { black_box(store.count_probe(&probe).await.expect("count_probe")) })
    });
}

/// The tree's store of `residency` beside the predicate `sub` and the keep
/// of [`listed_keep_probe`]'s 40 children: the by-reference view `(? sub ?)`
/// a nested loop's parents keep, whose keep waits with none of its run's
/// 19,999 ids read and whose reads list the set from `index:ref-o`, as the
/// probe's do. A bench cannot see the path it times: the core test
/// `the_listed_keep_view_benches_list` holds that this view lists, counted
/// and read to 64 rows.
fn listed_keep_view(
    residency: DictResidency,
) -> (VortexRdfStore, NamedNode, vortex_rdf_core::Keep) {
    let (store, probe) = listed_keep_probe(residency, None);
    let keep = probe.keeps[0].1.clone();
    (store, tree_iri("sub"), keep)
}

/// `COUNT` of the by-reference view [`listed_keep_view`] keeps:
/// `match_pattern`, `keep` on the object and `size`, run afresh each
/// iteration.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn view_keep_listed_count(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, sub, keep) = listed_keep_view(*residency);
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&sub), None, None)
                .await
                .expect("match sub")
                .keep(QuadColumn::O, &keep)
                .await
                .expect("keep");
            black_box(kept.size().await.expect("size"))
        })
    });
}

/// `LIMIT 64` of the by-reference view [`listed_keep_view`] keeps:
/// `match_pattern`, `keep` on the object, `window(0, 64)` and the window's
/// code columns, run afresh each iteration.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn view_keep_listed_window(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, sub, keep) = listed_keep_view(*residency);
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&sub), None, None)
                .await
                .expect("match sub")
                .keep(QuadColumn::O, &keep)
                .await
                .expect("keep");
            let window = kept.window(0, 64).await.expect("window");
            let columns = window.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// `COUNT` of the by-reference view `(? sub ?)` kept to
/// [`listed_range_probe`]'s range: `match_pattern`, `keep` on the object and
/// `size`, run afresh each iteration, the keep waiting with none of its
/// run's 19,999 ids read and the count listing the range's slice from
/// `index:ref-o`, as the probe's does.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn view_keep_range_listed_count(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = listed_range_probe(*residency);
    let keep = probe.keeps[0].1.clone();
    let sub = tree_iri("sub");
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&sub), None, None)
                .await
                .expect("match sub")
                .keep(QuadColumn::O, &keep)
                .await
                .expect("keep");
            black_box(kept.size().await.expect("size"))
        })
    });
}

/// `COUNT` of the by-reference view `(? sub ?)` kept on the predicate to
/// `{sub, type}`, which holds the code the pattern binds: `match_pattern`,
/// `keep` and `size`, run afresh each iteration, the keep settled by that
/// code when called and the count taking the run's width, none of its
/// 19,999 ids read. A bench cannot see the path it times: the core test
/// `a_keep_holding_the_bound_code_keeps_the_view` holds that such a keep
/// is settled.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn view_keep_bound_count(bencher: divan::Bencher, residency: &DictResidency) {
    use vortex_rdf_core::Keep;
    let store = rt().block_on(residency.open(&tree_file()));
    let sub = tree_iri("sub");
    let keep = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let mut codes = Vec::new();
        for name in ["sub", "type"] {
            let spelling = format!("<{}>", tree_iri(name).as_str());
            let code = dict.encode(&spelling).await.unwrap();
            codes.push(code.expect("a tree predicate's code"));
        }
        let keep = Keep::set(codes);
        let kept = store
            .match_pattern(None, Some(&sub), None, None)
            .await
            .expect("match sub")
            .keep(QuadColumn::P, &keep)
            .await
            .expect("keep");
        assert_eq!(kept.size().await.unwrap(), 19_999, "the tree's parents");
        keep
    });
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, Some(&sub), None, None)
                .await
                .expect("match sub")
                .keep(QuadColumn::P, &keep)
                .await
                .expect("keep");
            black_box(kept.size().await.expect("size"))
        })
    });
}

/// The rows of the set keep a reference run lists ([`listed_keep_probe`])
/// through the general match: `run_probe`, whose view leaves the keep
/// waiting with none of the run's 19,999 ids read, and the view's code
/// columns, which list the set from `index:ref-o` through the pattern's
/// located run, as the view's keep does. A bench cannot see the path it
/// times: the core test
/// `a_by_reference_runs_probe_lists_its_set_through_its_run` holds that
/// this probe's view lists.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn run_probe_keep_listed(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, probe) = listed_keep_probe(*residency, None);
    bencher.bench(|| {
        rt().block_on(async {
            let view = store.run_probe(&probe).await.expect("run_probe");
            let columns = view.code_columns_gathered().await.expect("gather");
            black_box(columns[0].len())
        })
    });
}

/// `COUNT` of `<hub03> ? ? ?` kept to `link`, its first predicate:
/// `match_pattern`, `keep` on the predicate and `size`, by copy, run afresh
/// each iteration. The hub's 8,000-row run, past the 4,096 rows a file view
/// reads point by point, is sorted by predicate, so the keep is a bounded
/// search for `link`'s 4,000 rows through the predicate column's probes, in
/// memory and, through its chunk probes, on file. A bench cannot see the
/// path it times: the core test
/// `a_predicate_set_on_a_subject_view_is_searched_within_its_run` holds that
/// such a keep is searched.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn view_keep_sorted_run_count(bencher: divan::Bencher, residency: &DictResidency) {
    use vortex_rdf_core::Keep;
    let store = rt().block_on(residency.open(&hub_file(Index::ByCopy)));
    let hub = hub_iri("hub03");
    let hub = NamedOrBlankNode::NamedNode(hub);
    let keep = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let spelling = format!("<{}>", hub_iri("link").as_str());
        let code = dict.encode(&spelling).await.unwrap();
        let keep = Keep::set([code.expect("the predicate's code")]);
        let kept = store
            .match_pattern(Some(&hub), None, None, None)
            .await
            .expect("match the hub")
            .keep(QuadColumn::P, &keep)
            .await
            .expect("keep");
        assert_eq!(kept.size().await.unwrap(), 4_000, "the hub's links");
        keep
    });
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(Some(&hub), None, None, None)
                .await
                .expect("match the hub")
                .keep(QuadColumn::P, &keep)
                .await
                .expect("keep");
            black_box(kept.size().await.expect("size"))
        })
    });
}

/// The other-order benches' IRI named `name` ([`hub_file`]).
fn hub_iri(name: &str) -> NamedNode {
    NamedNode::new_unchecked(format!("http://example.org/hubs/{name}"))
}

/// 16 hubs, each linking and tagging the same 4,000 objects (128,000
/// quads), with the index set `index`, written once under
/// `target/bench_vortex_files`: a hub's 8,000 rows in the base are sorted by
/// predicate, then object, so a set of objects is no run of them.
fn hub_file(index: Index) -> PathBuf {
    use oxrdf::{GraphName, Quad};
    use vortex_rdf_core::RawQuad;
    static PATHS: OnceLock<Mutex<HashMap<&'static str, PathBuf>>> = OnceLock::new();
    let mut paths = PATHS.get_or_init(Default::default).lock().unwrap();
    paths
        .entry(index.short())
        .or_insert_with(|| {
            let quads = (0..16).flat_map(|h| {
                ["link", "tag"].into_iter().flat_map(move |p| {
                    (0..4_000).map(move |j| {
                        let subject = hub_iri(&format!("hub{h:02}"));
                        let object = hub_iri(&format!("o{j:04}"));
                        let quad = Quad::new(subject, hub_iri(p), object, GraphName::DefaultGraph);
                        RawQuad::from_quad(&quad)
                    })
                })
            });
            let dir = PathBuf::from("target/bench_vortex_files");
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join(format!("hubs_{}.vortex", index.short()));
            rt().block_on(async {
                io::quads_stream_to_vortex_file(
                    stream::iter(quads.map(Ok)),
                    &path,
                    LayoutStrategy::Dictionary,
                    index.types(),
                )
                .await
                .expect("write the hub bench file");
            });
            path
        })
        .clone()
}

/// The hub store of `residency` with the index set `index` ([`hub_file`]),
/// beside the code of its hub `hub03` and the keep of eight objects spread
/// over the 4,000 (`o{j * 500}`): a nested loop's `VALUES`, which no hub's
/// rows hold as one run. A bench cannot see the path it times: the core
/// test `the_other_order_benches_list` holds that each read below lists the
/// set from the object's own index.
fn other_order_keep(
    residency: DictResidency,
    index: Index,
) -> (
    VortexRdfStore,
    vortex_rdf_core::TermCode,
    vortex_rdf_core::Keep,
) {
    let store = rt().block_on(residency.open(&hub_file(index)));
    let (hub, keep) = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let names =
            std::iter::once("hub03".to_owned()).chain((0..8).map(|j| format!("o{:04}", j * 500)));
        let mut codes = Vec::new();
        for name in names {
            let spelling = format!("<{}>", hub_iri(&name).as_str());
            codes.push(
                dict.encode(&spelling)
                    .await
                    .unwrap()
                    .expect("a hub term's code"),
            );
        }
        (
            codes[0],
            vortex_rdf_core::Keep::set(codes[1..].iter().copied()),
        )
    });
    (store, hub, keep)
}

/// `COUNT` of `<hub03> ? ? ?` kept to [`other_order_keep`]'s eight objects,
/// through `count_probe`: the hub's 8,000-row run in the base, by copy, whose
/// keep `index:ospg` lists (eight searches and 16 rows) rather than the run
/// testing its every row.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_keep_other_order_count(bencher: divan::Bencher, residency: &DictResidency) {
    use vortex_rdf_core::CodePattern;
    let (store, hub, keep) = other_order_keep(*residency, Index::ByCopy);
    let probe =
        Probe::from(CodePattern::new(Some(hub), None, None, None)).keep(QuadColumn::O, keep);
    bencher.bench(|| {
        rt().block_on(async { black_box(store.count_probe(&probe).await.expect("count_probe")) })
    });
}

/// `COUNT` of `<hub03> ? ? ?` kept to the range of its eight consecutive
/// objects `o0000` to `o0007`, through `count_probe`, by copy: the hub's
/// 8,000-row run in the base, whose range `index:ospg` lists by its codes,
/// each code's run narrowed to the hub (16 rows), rather than as its slice
/// of every hub's 256 rows, or the run testing its every row. A bench
/// cannot see the path it times: the core test
/// `the_other_order_benches_list` holds that this probe lists so.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_keep_range_other_order_count(bencher: divan::Bencher, residency: &DictResidency) {
    use vortex_rdf_core::{CodePattern, Keep};
    let (store, hub, _) = other_order_keep(*residency, Index::ByCopy);
    let probe = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let mut codes = Vec::new();
        for name in ["o0000", "o0008"] {
            let spelling = format!("<{}>", hub_iri(name).as_str());
            codes.push(
                dict.encode(&spelling)
                    .await
                    .unwrap()
                    .expect("a hub term's code"),
            );
        }
        let probe = Probe::from(CodePattern::new(Some(hub), None, None, None))
            .keep(QuadColumn::O, Keep::range(codes[0]..codes[1]));
        let kept = store.count_probe(&probe).await.expect("the kept rows");
        assert_eq!(kept, 16, "the hub's two rows of each of eight objects");
        probe
    });
    bencher.bench(|| {
        rt().block_on(async { black_box(store.count_probe(&probe).await.expect("count_probe")) })
    });
}

/// `COUNT` of `? <link> ? ?` kept to the set of the 100 consecutive objects
/// `o1000` to `o1099`, through `count_probe`, by copy: the predicate's
/// 64,000-row run in `index:posg`, sorted by object, which searches the set
/// as the range it fills (two searches, no row read) rather than testing it
/// on each of the 1,600 rows between its ends. A bench cannot see the path
/// it times: the core test `the_consecutive_set_bench_reads_no_row` holds
/// that this probe reads no row.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn probe_keep_consecutive_count(bencher: divan::Bencher, residency: &DictResidency) {
    use vortex_rdf_core::{CodePattern, Keep};
    let store = rt().block_on(residency.open(&hub_file(Index::ByCopy)));
    let probe = rt().block_on(async {
        let dict = store.dict_reader().expect("dictionary handle");
        let mut codes = Vec::new();
        for name in ["link", "o1000", "o1100"] {
            let spelling = format!("<{}>", hub_iri(name).as_str());
            codes.push(
                dict.encode(&spelling)
                    .await
                    .unwrap()
                    .expect("a hub term's code"),
            );
        }
        assert_eq!(codes[2] - codes[1], 100, "100 consecutive objects' codes");
        let probe = Probe::from(CodePattern::new(None, Some(codes[0]), None, None))
            .keep(QuadColumn::O, Keep::set(codes[1]..codes[2]));
        let kept = store.count_probe(&probe).await.expect("the kept rows");
        assert_eq!(kept, 1_600, "each hub's link to each of the objects");
        probe
    });
    bencher.bench(|| {
        rt().block_on(async { black_box(store.count_probe(&probe).await.expect("count_probe")) })
    });
}

/// `COUNT` of the view `<hub03> ? ? ?` kept to [`other_order_keep`]'s eight
/// objects, by copy: `match_pattern`, `keep` on the object and `size`, run
/// afresh each iteration, the keep listing the 16 rows from `index:ospg`
/// rather than passing over the hub's 8,000.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn view_keep_other_order_count(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, _, keep) = other_order_keep(*residency, Index::ByCopy);
    let hub = NamedOrBlankNode::NamedNode(hub_iri("hub03"));
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(Some(&hub), None, None, None)
                .await
                .expect("match the hub")
                .keep(QuadColumn::O, &keep)
                .await
                .expect("keep");
            black_box(kept.size().await.expect("size"))
        })
    });
}

/// `COUNT` of every row kept to [`other_order_keep`]'s eight objects, by
/// reference: `match_pattern` of no term, `keep` on the object and `size`,
/// run afresh each iteration, the keep listing their 256 rows from
/// `index:ref-o` rather than passing over the 128,000.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn view_keep_every_row_listed_count(bencher: divan::Bencher, residency: &DictResidency) {
    let (store, _, keep) = other_order_keep(*residency, Index::ByReference);
    bencher.bench(|| {
        rt().block_on(async {
            let kept = store
                .match_pattern(None, None, None, None)
                .await
                .expect("match every row")
                .keep(QuadColumn::O, &keep)
                .await
                .expect("keep");
            black_box(kept.size().await.expect("size"))
        })
    });
}

/// A term predicate over 4,096 candidate codes spread across the dictionary:
/// the per-query FILTER evaluation (resident: a cursor read per code read;
/// file-backed: the windows holding them).
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn narrow_filter_codes(bencher: divan::Bencher, residency: &DictResidency) {
    use vortex_rdf_core::{TermPredicate, TextOptions};
    let store = open_dict_store(*residency, bench_size());
    // Over `STR()`: an IRI is a text only there. The build records its IRIs
    // bracketed, so their candidates are decided by the prefix's code range
    // and only the literals' are read.
    let options = TextOptions {
        as_str: true,
        ..TextOptions::default()
    };
    let predicate = TermPredicate::parse_with("str_prefix", "http://", &options).unwrap();
    let dict = store.dict_reader().expect("dictionary handle");
    let step = (dict.len() / 4_096).max(1);
    let codes: Vec<vortex_rdf_core::TermCode> = (0..dict.len() as vortex_rdf_core::TermCode)
        .step_by(step)
        .take(4_096)
        .collect();
    bencher.bench(|| {
        rt().block_on(async {
            let (passed, undecided) = dict.filter_codes(&predicate, &codes).await.expect("filter");
            black_box((passed.len(), undecided.len()))
        })
    });
}

/// A language range and a case-folded text test over 4,096 candidate codes
/// of the literal store's in-memory dictionary, most of them literals:
/// `lang_matches` compares the tag of every tagged literal it reads,
/// `contains_lower` the lower-cased text of every string literal.
#[divan::bench(args = ["lang_matches", "contains_lower"], sample_count = QUERY_SAMPLES)]
fn narrow_filter_codes_text(bencher: divan::Bencher, kind: &str) {
    use vortex_rdf_core::{CaseMap, TermPredicate, TextOptions};
    let store = cached_literal_store(bench_size());
    let predicate = match kind {
        "lang_matches" => TermPredicate::parse("lang_matches", "EN").unwrap(),
        _ => {
            let options = TextOptions {
                case: Some(CaseMap::Lower),
                ..TextOptions::default()
            };
            TermPredicate::parse_with("contains", "\"value\"", &options).unwrap()
        }
    };
    let dict = store.dict_reader().expect("dictionary handle");
    let step = (dict.len() / 4_096).max(1);
    let codes: Vec<vortex_rdf_core::TermCode> = (0..dict.len() as vortex_rdf_core::TermCode)
        .step_by(step)
        .take(4_096)
        .collect();
    bencher.bench(|| {
        rt().block_on(async {
            let (passed, undecided) = dict.filter_codes(&predicate, &codes).await.expect("filter");
            black_box((passed.len(), undecided.len()))
        })
    });
}

/// `?x < c` over the literals of an in-memory store of one datatype
/// ([`cached_numeric_store`]), each read once: `xsd:integer`, `xsd:int`,
/// `xsd:decimal` and `xsd:double` spellings against the integer `500`, and
/// `xsd:integer` spellings against the decimal `500.5`. BSBM's numbers are
/// all `xsd:integer`, compared with integers. `xsd:dateTime` spellings and
/// `USD` ones, a datatype outside XSD as BSBM's prices have, hold no number:
/// every numeric fast path declines them.
#[divan::bench(
    args = ["integer", "int", "decimal", "double", "integer_vs_decimal", "dateTime", "USD"],
    sample_count = QUERY_SAMPLES
)]
fn narrow_filter_codes_numeric(bencher: divan::Bencher, case: &str) {
    use vortex_rdf_core::{TermCode, TermPredicate};
    let (datatype, constant) = match case {
        "integer_vs_decimal" => ("integer", "500.5"),
        datatype => (datatype, "500"),
    };
    let store = cached_numeric_store(datatype);
    let predicate = TermPredicate::parse("num_lt", constant).unwrap();
    let dict = store.dict_reader().expect("dictionary handle");
    let ranges = rt().block_on(dict.kind_ranges()).expect("kind ranges");
    let codes: Vec<TermCode> = ranges.literals.collect();
    assert_eq!(codes.len(), NUMERIC_VALUES, "one literal a value");
    bencher.bench(|| {
        rt().block_on(async {
            let (passed, undecided) = dict.filter_codes(&predicate, &codes).await.expect("filter");
            black_box((passed.len(), undecided.len()))
        })
    });
}

/// 256 subject IRIs spread across the dictionary encoded in one
/// `encode_many`: the batch lookup a query engine runs over a `VALUES` block
/// or a join's bound side.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn narrow_encode_many(bencher: divan::Bencher, residency: &DictResidency) {
    let store = open_dict_store(*residency, bench_size());
    let dict = store.dict_reader().expect("dictionary handle");
    let subjects = bench_moduli().n_subj;
    let terms: Vec<String> = (0..256)
        .map(|i| format!("<{}>", dataset::subject_iri((i * 7919) % subjects)))
        .collect();
    let terms: Vec<&str> = terms.iter().map(String::as_str).collect();
    bencher.bench(|| {
        rt().block_on(async {
            let codes = dict.encode_many(&terms).await.expect("encode_many");
            black_box(codes.iter().flatten().count())
        })
    });
}

/// A batch of 64 subject probes, each matched (`run_probe`) and the views
/// joined concurrently, then gathered: the nested-loop join's shape, where a
/// file-backed store overlaps the probes' reads. Named after the
/// `match_many` call it timed until core dropped it, so its history carries
/// on.
#[divan::bench(args = DICT_CONFIGS, sample_count = QUERY_SAMPLES)]
fn narrow_match_many(bencher: divan::Bencher, residency: &DictResidency) {
    let store = open_dict_store(*residency, bench_size());
    let subjects = bench_moduli().n_subj;
    let probes: Vec<Probe> = (0..64)
        .map(|i| {
            let s = NamedOrBlankNode::NamedNode(NamedNode::new_unchecked(dataset::subject_iri(
                (i * 7919) % subjects,
            )));
            Probe::new(Some(s), None, None, None)
        })
        .collect();
    bencher.bench(|| {
        rt().block_on(async {
            let views = try_join_all(probes.iter().map(|probe| store.run_probe(probe)))
                .await
                .expect("run_probe");
            let mut rows = 0usize;
            for view in &views {
                rows += view.code_columns_gathered().await.expect("gather")[0].len();
            }
            black_box(rows)
        })
    });
}

// ══════════════════════════════════════════════════════════════════════════
// Group 4c — LIMIT PAIRS (the code reads, plain and windowed)
//
// The reads behind the bindings' `match_codes` / `matchCodes` (`run_probe`, then
// `code_columns_gathered`) and Python's `match_code_chunks` (`run_probe`, then
// every chunk of `code_chunks`), timed per shape on one warm Dictionary store:
// `*_plain_*` as it is and, where a window is built, `*_limit_*` windowed to a
// `limit` above the shape's own rows, so the window cannot cut one. Both cells
// of a pair return the same rows; the gap between them is what the window
// route costs, or saves, for that shape and read. A window that cannot cut a
// row is built only over a filter a mapped file reads by its masks first, or
// a compare an in-memory view leaves pending; of any other view `run_probe`
// hands back the matched view itself, the plain cell's path (core's
// `test_run_probe_window_that_cannot_cut_is_the_matched_view`), so those
// shapes have a plain cell alone.
// ══════════════════════════════════════════════════════════════════════════

/// A shape of the limit pairs: a pattern's bound roles (Subject, Predicate,
/// Object, Graph), each at term index 0. `SPG` leaves the object free, and `PG`
/// binds the predicate and the graph alone, which no [`Pattern`] does: two
/// equalities whose matches spread over every split of the file.
// Each variant names the bound roles by letter, as `Pattern`'s do, so `SPG`
// is consistent with its siblings, not a word to re-case.
#[allow(clippy::upper_case_acronyms)]
#[derive(Copy, Clone, Debug)]
enum LimitShape {
    S,
    SP,
    SPO,
    SPG,
    P,
    PO,
    O,
    G,
    PG,
}

impl LimitShape {
    /// This shape's probe, with no window.
    fn probe(self) -> Probe {
        let (s, p, o, g) = match self {
            Self::S => terms_for(Pattern::S),
            Self::SP => terms_for(Pattern::SP),
            Self::SPO => terms_for(Pattern::SPO),
            Self::SPG => {
                let (s, p, _, g) = terms_for(Pattern::SPOG);
                (s, p, None, g)
            }
            Self::P => terms_for(Pattern::P),
            Self::PO => terms_for(Pattern::PO),
            Self::O => terms_for(Pattern::O),
            Self::G => terms_for(Pattern::G),
            Self::PG => {
                let (_, p, _, g) = terms_for(Pattern::SPOG);
                (None, p, None, g)
            }
        };
        Probe::new(s, p, o, g)
    }
}

/// How a limit-pair cell reads its view once `run_probe` has matched it.
#[derive(Copy, Clone)]
enum PairRead {
    /// `code_columns_gathered`, the one-shot read: the bindings'
    /// `match_codes`.
    Gathered,
    /// Every chunk of `code_chunks` over the four columns, 65,536 rows a
    /// chunk: Python's `match_code_chunks` at its default batch.
    Chunks,
}

/// Which cell of a limit pair a benchmark times.
#[derive(Copy, Clone)]
enum PairSide {
    /// The probe as it is.
    Plain,
    /// The probe windowed to a limit that cannot cut a row.
    Limited,
}

/// The limit vortex-rdflib's `triples()` probes a pattern's size with.
const PROBING_LIMIT: usize = 65_537;

/// The rows a chunk holds at the Python binding's default batch.
const PYTHON_BATCH: usize = 65_536;

/// The rows of `view`'s code columns, gathered: the bindings' `match_codes`.
async fn gathered_rows(view: &VortexRdfStore) -> usize {
    let columns = view.code_columns_gathered().await.expect("gather");
    columns[0].len()
}

/// The rows of `view`'s code chunks of `columns`, drained `batch` rows a chunk.
async fn drain_code_chunks(view: &VortexRdfStore, columns: &[QuadColumn], batch: usize) -> usize {
    let mut chunks = view.code_chunks(columns, batch).expect("code_chunks");
    let mut rows = 0;
    while let Some(chunk) = chunks.next().await {
        rows += chunk.expect("code chunk")[0].len();
    }
    rows
}

/// One cell of a limit pair: `shape` matched on a Dictionary store of the given
/// `source` and `index` (opened once, before timing) and read as the bindings
/// read it, `run_probe` then `how`. The [`Plain`](PairSide::Plain) cell times
/// the probe as it is; the [`Limited`](PairSide::Limited) one times it windowed
/// to a limit that cannot cut a row: one above the shape's rows, and at least
/// [`PROBING_LIMIT`], so that on a store of more rows than that the limit is
/// also below the store's own size. The setup reads both ways once and panics,
/// naming `cell` and the shape, unless their row counts agree.
fn run_limit_pair(
    bencher: divan::Bencher,
    cell: &str,
    source: Source,
    index: Index,
    how: PairRead,
    shape: LimitShape,
    side: PairSide,
) {
    let store = make_store(source, Layout::Dictionary, index, bench_size());
    let read = |probe: &Probe| {
        rt().block_on(async {
            let view = store.run_probe(probe).await.expect("run_probe");
            match how {
                PairRead::Gathered => gathered_rows(&view).await,
                PairRead::Chunks => drain_code_chunks(&view, &QuadColumn::ALL, PYTHON_BATCH).await,
            }
        })
    };
    let plain = shape.probe();
    let rows = read(&plain);
    assert!(rows > 0, "{cell}/{shape:?}: the match is empty");
    let limit = (rows + 1).max(PROBING_LIMIT);
    let windowed = plain.clone().window(0, Some(limit));
    assert_eq!(
        read(&windowed),
        rows,
        "{cell}/{shape:?}: a limit of {limit} changed the row count (left: windowed, right: plain)"
    );
    let probe = match side {
        PairSide::Plain => plain,
        PairSide::Limited => windowed,
    };
    bencher.bench(|| black_box(read(&probe)));
}

/// The limit-pair cells: one `read (index, source, [shapes]) => plain` row per
/// config, `read` a [`PairRead`], naming the config's plain benchmark function,
/// swept over the row's shapes, then `/ limit [shapes]` where some of those
/// shapes build a window, naming its limit function, swept over them.
macro_rules! limit_pairs {
    ($($read:ident ($index:expr, $source:expr, [$($shape:ident),+]) => $plain:ident $(/ $limit:ident [$($windowed:ident),+])?,)*) => {
        $(
            #[divan::bench(args = [$(LimitShape::$shape),+], sample_count = QUERY_SAMPLES)]
            fn $plain(bencher: divan::Bencher, shape: &LimitShape) {
                let (read, side) = (PairRead::$read, PairSide::Plain);
                run_limit_pair(bencher, stringify!($plain), $source, $index, read, *shape, side);
            }

            $(
                #[divan::bench(args = [$(LimitShape::$windowed),+], sample_count = QUERY_SAMPLES)]
                fn $limit(bencher: divan::Bencher, shape: &LimitShape) {
                    let (read, side) = (PairRead::$read, PairSide::Limited);
                    run_limit_pair(bencher, stringify!($limit), $source, $index, read, *shape, side);
                }
            )?
        )*
    };
}

limit_pairs!(
    // The one-shot read, file stores. With no index, the located runs `S`,
    // `SP`, `SPO` and `SPG` build no window, and the other shapes are filters
    // read by their masks first. By copy each shape is a served run, and by
    // reference `P` is a run and `PO` one row's id: no window either.
    Gathered (Index::None, Source::File, [S, SP, SPO, SPG, P, PO, O, G, PG]) => match_codes_plain_dict_noindex_file / match_codes_limit_dict_noindex_file [P, PO, O, G, PG],
    Gathered (Index::ByCopy, Source::File, [P, PO, O]) => match_codes_plain_dict_bycopy_file,
    Gathered (Index::ByReference, Source::File, [P, PO]) => match_codes_plain_dict_byref_file,
    // The one-shot read, in-memory stores. With no index, `P` and `PO` leave
    // a compare pending, and `SPG`'s located run leaves none; by copy, `P`
    // and `PO` are served runs.
    Gathered (Index::None, Source::InMemory, [SPG, P, PO]) => match_codes_plain_dict_noindex_mem / match_codes_limit_dict_noindex_mem [P, PO],
    Gathered (Index::ByCopy, Source::InMemory, [P, PO]) => match_codes_plain_dict_bycopy_mem,
    // The chunk stream, the no-index file store.
    Chunks (Index::None, Source::File, [P, PO, O, G]) => chunks_codes_plain_dict_noindex_file / chunks_codes_limit_dict_noindex_file [P, PO, O, G],
    // The chunk stream, the by-copy file store: P, PO and O are index-served runs.
    Chunks (Index::ByCopy, Source::File, [P, PO, O]) => chunks_codes_plain_dict_bycopy_file,
);

// ══════════════════════════════════════════════════════════════════════════
// Group 4d — CHUNK READS (code chunks)
//
// The stream a query engine reads an in-memory view through, on the Group 2
// in-memory Dictionary store (`from_built`, the store `from_quads` and the JS
// `fromString`/`fromQuads` build): a predicate-bound view's code chunks, each
// a window of its row ids gathered from the base's code columns, for one
// column and for all four.
// ══════════════════════════════════════════════════════════════════════════

/// The columns a code-chunk read asks for.
#[derive(Copy, Clone)]
enum ChunkColumns {
    /// `o` alone.
    O,
    /// All four, in `(s, p, o, g)` order.
    Spog,
}

impl ChunkColumns {
    fn columns(self) -> &'static [QuadColumn] {
        match self {
            Self::O => &[QuadColumn::O],
            Self::Spog => &QuadColumn::ALL,
        }
    }
}

impl fmt::Debug for ChunkColumns {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::O => "o",
            Self::Spog => "spog",
        })
    }
}

const CHUNK_COLUMNS: &[ChunkColumns] = &[ChunkColumns::O, ChunkColumns::Spog];

/// `code_chunks` over a predicate-bound view of the in-memory store (a 32nd
/// of its rows, an id list), drained at the Python binding's default of
/// 65,536 rows a chunk: `o` alone, and all four columns. The match, and a
/// first drain that materializes the base's shared code columns, are
/// untimed.
#[divan::bench(args = CHUNK_COLUMNS, sample_count = QUERY_SAMPLES)]
fn chunks_codes(bencher: divan::Bencher, columns: &ChunkColumns) {
    let columns = columns.columns();
    let store = cached_store(Layout::Dictionary, Index::None, bench_size());
    let (_, p, ..) = terms_for(Pattern::P);
    let view = rt()
        .block_on(store.match_pattern(None, p.as_ref(), None, None))
        .expect("match P");
    let drain = || rt().block_on(drain_code_chunks(&view, columns, PYTHON_BATCH));
    assert!(drain() > 0, "the predicate-bound view has rows");
    bencher.bench(|| black_box(drain()));
}

/// [`chunks_codes`] on a store just built, each sample its own: the drain
/// also decodes the base's compressed code columns it reads into their
/// shared caches, `o` alone its one column, all four every column. The build
/// and the match are untimed.
#[divan::bench(args = CHUNK_COLUMNS, sample_count = QUERY_SAMPLES)]
fn chunks_codes_cold(bencher: divan::Bencher, columns: &ChunkColumns) {
    let columns = columns.columns();
    let (_, p, ..) = terms_for(Pattern::P);
    bencher
        .with_inputs(|| {
            let store = cached_store(Layout::Dictionary, Index::None, bench_size());
            rt().block_on(store.match_pattern(None, p.as_ref(), None, None))
                .expect("match P")
        })
        .bench_values(|view| {
            black_box(rt().block_on(drain_code_chunks(&view, columns, PYTHON_BATCH)))
        });
}

// ══════════════════════════════════════════════════════════════════════════
// Group 4e — SERVED READS (a run of a by-copy index)
//
// The reads a query engine makes of a view a by-copy index serves: the
// predicate-bound (`P`) view of the Group 2 by-copy Dictionary store, whose
// rows are one run of `index:posg`. Each cell is one read of that view: a
// window near its start and a deep one, a keep of a sparse and of a dense set
// of objects, a keep of a few subjects, the sparse keep's count, four
// partitions, the code-chunk stream
// at the Python binding's default batch and at a small one, and (reused only)
// the decoded quads. Every view a read returns is gathered
// (`code_columns_gathered`), as the bindings' `match_codes` reads it.
//
// Two regimes per source: `served_fresh_*` matches the view inside the
// measurement, as a query runs one read on a view it has just matched;
// `served_reused_*` matches once, untimed, and times the read alone, as an
// engine paging through one view does.
// ══════════════════════════════════════════════════════════════════════════

/// One read of a served view: an argument of the served-read cells.
#[derive(Copy, Clone)]
enum ServedRead {
    /// `window(10, 100)`, a page near the start.
    CutWindow,
    /// `window(n / 2, n / 4)`, a quarter of the view's `n` rows from its middle.
    DeepWindow,
    /// `keep` of every 16th distinct object.
    KeepSparse,
    /// `keep` of the lower half of the objects' code range.
    KeepDense,
    /// `keep` of 11 of the view's subjects, spread over them: the shape a
    /// hash join's build side pushes into a predicate's scan.
    KeepSubjects,
    /// The sparse keep's `size`.
    CountKeep,
    /// `partitions(4)`, each gathered.
    Partitions,
    /// Every chunk of `code_chunks` over the four columns, 65,536 rows a chunk.
    Chunks,
    /// Every chunk of `code_chunks` over the four columns, 64 rows a chunk.
    ChunksSmall,
    /// `quads_vec`.
    Quads,
}

impl fmt::Debug for ServedRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::CutWindow => "cut_window",
            Self::DeepWindow => "deep_window",
            Self::KeepSparse => "keep_sparse",
            Self::KeepDense => "keep_dense",
            Self::KeepSubjects => "keep_subjects",
            Self::CountKeep => "count_keep",
            Self::Partitions => "partitions",
            Self::Chunks => "chunks",
            Self::ChunksSmall => "chunks_small",
            Self::Quads => "quads",
        })
    }
}

/// The reads timed on a reused view: every [`ServedRead`], [`ServedRead::Quads`]
/// last.
const SERVED_REUSED_READS: &[ServedRead] = &[
    ServedRead::CutWindow,
    ServedRead::DeepWindow,
    ServedRead::KeepSparse,
    ServedRead::KeepDense,
    ServedRead::KeepSubjects,
    ServedRead::CountKeep,
    ServedRead::Partitions,
    ServedRead::Chunks,
    ServedRead::ChunksSmall,
    ServedRead::Quads,
];

/// The reads timed on a fresh match each: all but the last, [`ServedRead::Quads`],
/// which `match_cold_*` and `match_warm_*` already time with the match.
const SERVED_FRESH_READS: &[ServedRead] = SERVED_REUSED_READS.split_last().unwrap().1;

/// The reads timed on a fresh match of the file store: [`SERVED_FRESH_READS`]
/// but [`ServedRead::Chunks`], which `chunks_codes_plain_dict_bycopy_file[P]`
/// times on the same store and view, matched the same way.
const SERVED_FRESH_FILE_READS: &[ServedRead] = &[
    ServedRead::CutWindow,
    ServedRead::DeepWindow,
    ServedRead::KeepSparse,
    ServedRead::KeepDense,
    ServedRead::KeepSubjects,
    ServedRead::CountKeep,
    ServedRead::Partitions,
    ServedRead::ChunksSmall,
];

/// When a served-read cell matches its view.
#[derive(Copy, Clone)]
enum ServedMatch {
    /// Inside the measurement, once per iteration.
    Fresh,
    /// Once, before the measurement.
    Reused,
}

/// What a served read needs besides its view, derived once, untimed, from the
/// view: its row count and the keeps.
struct ServedInputs {
    rows: usize,
    sparse: vortex_rdf_core::Keep,
    dense: vortex_rdf_core::Keep,
    subjects: vortex_rdf_core::Keep,
}

/// `view` kept to the rows whose object `keep` admits.
async fn kept_objects(view: &VortexRdfStore, keep: &vortex_rdf_core::Keep) -> VortexRdfStore {
    view.keep(QuadColumn::O, keep).await.expect("keep")
}

/// Every `step`th of `codes`, sorted and each once, as a set keep.
fn spread_keep(mut codes: Vec<vortex_rdf_core::TermCode>, step: usize) -> vortex_rdf_core::Keep {
    codes.sort_unstable();
    codes.dedup();
    let step = (codes.len() / step).max(1);
    vortex_rdf_core::Keep::set(codes.into_iter().step_by(step))
}

impl ServedRead {
    /// This read of `view`, as the rows it returns.
    async fn rows(self, view: &VortexRdfStore, inputs: &ServedInputs) -> usize {
        match self {
            Self::CutWindow => gathered_rows(&view.window(10, 100).await.expect("window")).await,
            Self::DeepWindow => {
                let (offset, limit) = (inputs.rows / 2, inputs.rows / 4);
                gathered_rows(&view.window(offset, limit).await.expect("window")).await
            }
            Self::KeepSparse => gathered_rows(&kept_objects(view, &inputs.sparse).await).await,
            Self::KeepDense => gathered_rows(&kept_objects(view, &inputs.dense).await).await,
            Self::KeepSubjects => {
                let kept = view
                    .keep(QuadColumn::S, &inputs.subjects)
                    .await
                    .expect("keep");
                gathered_rows(&kept).await
            }
            Self::CountKeep => {
                let kept = kept_objects(view, &inputs.sparse).await;
                kept.size().await.expect("size")
            }
            Self::Partitions => {
                let four = std::num::NonZeroUsize::new(4).expect("four is not zero");
                let parts = view.partitions(four).await.expect("partitions");
                let mut rows = 0;
                for part in &parts {
                    rows += gathered_rows(part).await;
                }
                rows
            }
            Self::Chunks => drain_code_chunks(view, &QuadColumn::ALL, PYTHON_BATCH).await,
            Self::ChunksSmall => drain_code_chunks(view, &QuadColumn::ALL, 64).await,
            Self::Quads => view.quads_vec().await.expect("quads").len(),
        }
    }
}

/// One served-read cell: `read` of the `P` view of the by-copy Dictionary store
/// of `source` (opened untimed), matched as `matched` says. The setup derives
/// the read's inputs from one match and reads it once, and panics, naming
/// `cell` and the read, unless it returns rows.
fn served_read(
    bencher: divan::Bencher,
    cell: &str,
    source: Source,
    matched: ServedMatch,
    read: ServedRead,
) {
    use vortex_rdf_core::{Keep, TermCode};

    let store = make_store(source, Layout::Dictionary, Index::ByCopy, bench_size());
    let (_, p, ..) = terms_for(Pattern::P);
    let (store, p) = (&store, p.as_ref());
    let view_of = move || async move {
        store
            .match_pattern(None, p, None, None)
            .await
            .expect("match P")
    };
    let view = rt().block_on(view_of());
    let inputs = rt().block_on(async {
        let columns = view.code_columns_gathered().await.expect("gather");
        let mut objects: Vec<TermCode> = columns[2].iter().copied().collect();
        objects.sort_unstable();
        objects.dedup();
        ServedInputs {
            rows: view.size().await.expect("size"),
            sparse: Keep::set(objects.iter().step_by((objects.len() / 16).max(1)).copied()),
            dense: Keep::range(objects[0]..objects[objects.len() / 2]),
            subjects: spread_keep(columns[0].iter().copied().collect(), 11),
        }
    });
    let rows = rt().block_on(read.rows(&view, &inputs));
    assert!(rows > 0, "{cell}/{read:?}: the read returned no rows");
    match matched {
        ServedMatch::Fresh => {
            drop(view);
            bencher.bench(|| {
                black_box(rt().block_on(async {
                    let view = view_of().await;
                    read.rows(&view, &inputs).await
                }))
            });
        }
        ServedMatch::Reused => {
            bencher.bench(|| black_box(rt().block_on(read.rows(&view, &inputs))))
        }
    }
}

/// The served-read cells: one `name (source, match, reads)` row per benchmark
/// function, a [`Source`] and a [`ServedMatch`], each swept over its reads.
macro_rules! served_reads {
    ($($name:ident ($source:ident, $matched:ident, $reads:ident),)*) => {
        $(
            #[divan::bench(args = $reads, sample_count = QUERY_SAMPLES)]
            fn $name(bencher: divan::Bencher, read: &ServedRead) {
                let (source, matched) = (Source::$source, ServedMatch::$matched);
                served_read(bencher, stringify!($name), source, matched, *read);
            }
        )*
    };
}

served_reads!(
    served_fresh_file(File, Fresh, SERVED_FRESH_FILE_READS),
    served_fresh_mem(InMemory, Fresh, SERVED_FRESH_READS),
    served_reused_file(File, Reused, SERVED_REUSED_READS),
    served_reused_mem(InMemory, Reused, SERVED_REUSED_READS),
);

// ══════════════════════════════════════════════════════════════════════════
// Groups 4f-4j — LOCATED READS (checked runs and graph-bound general matches)
//
// One parameterized group, its cells listed and documented in `located/`: a
// checked run's code reads (`countCodes`, `matchCodes`, `matchCodeChunks`),
// by copy or by reference, which a located run answers on a mapped file and
// on the file loaded in memory alike; the count of a by-copy run's view, its
// graph left to the serve plan, on a mapped file; and a graph-bound general
// match's counts, rows and middle page over zones that each hold a few
// graphs, or one graph whole.
// ══════════════════════════════════════════════════════════════════════════

#[divan::bench(args = located::cells(), sample_count = QUERY_SAMPLES)]
fn located(bencher: divan::Bencher, cell: &located::Cell) {
    located::time(bencher, *cell);
}

// ══════════════════════════════════════════════════════════════════════════
// Group 4k — SERVED STRING READS (narrowed reads of a string-layout run)
//
// Group 4e's served view on a file whose columns hold strings: the `P` view of
// the Group 2 by-copy Default-layout store, one run of `index:posg`. A
// narrowed view of it reads its positions in the child, and no probe reads a
// string column, so every read below scans the child for its rows. Each cell
// times one read of the view matched once before timing, as an engine paging
// through it does: a window near its start and a deep one, and four
// partitions, each read as quads.
// ══════════════════════════════════════════════════════════════════════════

/// One narrowed read of a served string-layout view: an argument of the
/// served-string cells.
#[derive(Copy, Clone)]
enum StringRead {
    /// `window(10, 100)`, a page near the start.
    CutWindow,
    /// `window(n / 2, n / 4)`, a quarter of the view's `n` rows from its middle.
    DeepWindow,
    /// `partitions(4)`, each read.
    Partitions,
}

impl fmt::Debug for StringRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::CutWindow => "cut_window",
            Self::DeepWindow => "deep_window",
            Self::Partitions => "partitions",
        })
    }
}

/// The reads timed on the served string-layout view.
const STRING_READS: &[StringRead] = &[
    StringRead::CutWindow,
    StringRead::DeepWindow,
    StringRead::Partitions,
];

impl StringRead {
    /// This read of `view`, of `rows` rows, as the quads it returns.
    async fn rows(self, view: &VortexRdfStore, rows: usize) -> usize {
        let quads =
            |view: VortexRdfStore| async move { view.quads_vec().await.expect("quads").len() };
        match self {
            Self::CutWindow => quads(view.window(10, 100).await.expect("window")).await,
            Self::DeepWindow => {
                let window = view.window(rows / 2, rows / 4).await.expect("window");
                quads(window).await
            }
            Self::Partitions => {
                let four = std::num::NonZeroUsize::new(4).expect("four is not zero");
                let mut read = 0;
                for part in view.partitions(four).await.expect("partitions") {
                    read += quads(part).await;
                }
                read
            }
        }
    }
}

/// One served-string cell: `read` of the `P` view of the by-copy Default-layout
/// file store, matched once before timing. The setup panics, naming `cell` and
/// the read, unless the read returns rows.
fn served_strings(bencher: divan::Bencher, cell: &str, read: StringRead) {
    let store = make_store(Source::File, Layout::Default, Index::ByCopy, bench_size());
    let (_, p, ..) = terms_for(Pattern::P);
    let view = rt().block_on(async {
        store
            .match_pattern(None, p.as_ref(), None, None)
            .await
            .expect("match P")
    });
    let rows = rt().block_on(view.size()).expect("size");
    let read_rows = rt().block_on(read.rows(&view, rows));
    assert!(read_rows > 0, "{cell}/{read:?}: the read returned no rows");
    bencher.bench(|| black_box(rt().block_on(read.rows(&view, rows))));
}

#[divan::bench(args = STRING_READS, sample_count = QUERY_SAMPLES)]
fn served_strings_file(bencher: divan::Bencher, read: &StringRead) {
    served_strings(bencher, "served_strings_file", *read);
}

// ══════════════════════════════════════════════════════════════════════════
// Group 4l — FLOAT SUMS (every row but a list, for many lists)
//
// `sum_selections` with `all_but` over floats, a tenth of them null: the price
// of every offer but those with one feature, for each of many features. It
// adds each row to the sums of 32 (`f32`) or 16 (`f64`) selections at once,
// which is fast only while the compiler puts them in vector registers. No
// test sees whether it does; these cells do.
// ══════════════════════════════════════════════════════════════════════════

/// The sums of 64 selections of 20,000 floats, each every row but 80.
#[divan::bench(args = ["f32", "f64"], sample_count = QUERY_SAMPLES)]
fn sum_all_but(bencher: divan::Bencher, width: &str) {
    use vortex_rdf_core::columns::{FoldValues, sum_selections};
    const ROWS: u64 = 20_000;
    const LISTS: u64 = 64;
    const LISTED: u64 = 80;
    let price = |row: u64| {
        if row.is_multiple_of(10) {
            f64::NAN
        } else {
            row as f64 + 0.25
        }
    };
    let wide: Vec<f64> = (0..ROWS).map(price).collect();
    let narrow: Vec<f32> = wide.iter().map(|&price| price as f32).collect();
    let values = match width {
        "f32" => FoldValues::F32(&narrow),
        _ => FoldValues::F64(&wide),
    };
    let every = ROWS / LISTED;
    let rows: Vec<u64> = (0..LISTS * LISTED)
        .map(|at| at / LISTED + at % LISTED * every)
        .collect();
    let offsets: Vec<u64> = (0..=LISTS).map(|list| list * LISTED).collect();
    bencher.bench(|| {
        sum_selections(black_box(values), None, &rows, &offsets, true).expect("lists that ascend")
    });
}
