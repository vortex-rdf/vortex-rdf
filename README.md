# Vortex-RDF
[![Crates.io](https://img.shields.io/crates/v/vortex-rdf-core.svg)](https://crates.io/crates/vortex-rdf-core)
[![npm](https://img.shields.io/npm/v/@vortex-rdf/vortex-rdf-store.svg)](https://www.npmjs.com/package/@vortex-rdf/vortex-rdf-store)
[![PyPI](https://img.shields.io/pypi/v/vortex-rdf.svg)](https://pypi.org/project/vortex-rdf/)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.vortex-rdf/vortex-rdf.svg)](https://central.sonatype.com/artifact/io.github.vortex-rdf/vortex-rdf)
[![docs.rs](https://img.shields.io/docsrs/vortex-rdf-core)](https://docs.rs/vortex-rdf-core)
[![javadoc](https://javadoc.io/badge2/io.github.vortex-rdf/vortex-rdf/javadoc.svg)](https://javadoc.io/doc/io.github.vortex-rdf/vortex-rdf)
[![License](https://img.shields.io/crates/l/vortex-rdf-core)](https://github.com/vortex-rdf/vortex-rdf/blob/main/LICENSE)
[![CodSpeed](https://img.shields.io/endpoint?url=https://codspeed.io/badge.json)](https://app.codspeed.io/vortex-rdf/vortex-rdf?utm_source=badge)
[![CI](https://github.com/vortex-rdf/vortex-rdf/actions/workflows/ci.yml/badge.svg)](https://github.com/vortex-rdf/vortex-rdf/actions/workflows/ci.yml)

Vortex-RDF is a columnar RDF serialization and a queryable quad store built on the [Vortex](https://docs.vortex.dev) data format. It converts any RDF syntax [`oxrdfio`](https://docs.rs/oxrdfio/latest/oxrdfio/) reads into a compact, self-describing `.vortex` file (or the same bytes in memory) and queries it in place — zero-copy, without decompressing what a pattern does not touch — from Rust, a CLI, JavaScript/WebAssembly, Python and Java.

## Key features

- 📊 **Columnar storage**: quads are [Vortex](https://docs.vortex.dev/specs/file-format) arrays, on disk and in memory alike, with the same layout in both.
- ♻️ **Zero-copy reads**: opening a file memory-maps it and reads only its footer (and, under the Dictionary layout, the dictionary's window bounds), and pattern filters are pushed down into the scan so only the touched chunks are read.
- 📦 **Adaptive compression**: Vortex picks per-column encodings (FSST, dictionary, run-length, bit-packing, …) and decompresses just in time.
- ☄️ **Streaming, out-of-core ingestion**: datasets larger than RAM are globally sorted through an external merge sort with bounded memory.
- 🍀 **RDF 1.1 quads**: named graphs `(s, p, o, g)`, blank nodes, language-tagged and typed literals.
- 🌍 **Cross-platform**: one Rust core behind a CLI, WebAssembly bindings for Node.js and browsers, and Python and Java bindings.

## Install

| Surface | Install | Notes |
|---|---|---|
| Rust | `cargo add vortex-rdf-core` | native builds need the default `file-io` feature (path-based file reading/writing on Tokio); add `--no-default-features` on wasm32, where stores are exchanged as bytes |
| CLI | `cargo install vortex-rdf-cli` | |
| JavaScript | `npm install @vortex-rdf/vortex-rdf-store` | [js/README.md](js/README.md) |
| Python | `pip install vortex-rdf` | [python/README.md](python/README.md); [`vortex-rdflib`](https://pypi.org/project/vortex-rdflib/) builds an rdflib integration on it |
| Java | `io.github.vortex-rdf:vortex-rdf` on Maven Central, from 0.14.0 (before it, build from source) | [java/README.md](java/README.md); a JNI library and the `org.vortexrdf` API, for any JVM program |

### Memory on Linux with glibc

A large read on file frees about a megabyte of buffers, which glibc's allocator returns to the kernel, so the next read faults them in again. Importing the Python bindings raises glibc's trim threshold, top pad and mmap threshold to 64, 16 and 32 MiB, which keeps those buffers for the next read. A JVM or a Rust program can set the same when it starts: `GLIBC_TUNABLES=glibc.malloc.trim_threshold=67108864:glibc.malloc.top_pad=16777216:glibc.malloc.mmap_threshold=33554432`. On a store of a million quads on file, counts of a predicate's rows kept to 512 to 4,096 subjects or objects then take a median of 94–116 µs, where they take 212–275 µs on default glibc. Set all three: the trim threshold alone turns off glibc's adaptive mmap threshold, and those reads then fault half again as often as on the default and run slower. Preloading jemalloc or mimalloc (`LD_PRELOAD`) also keeps the buffers, and a Rust program that installs no global allocator of its own can enable core's `mimalloc` feature instead, as the CLI does. Either way the process holds on to more memory: the Python bindings' settings cost 1 to 5% more peak RSS.

## Quick start

**Rust** — convert an RDF file to `.vortex`, open it lazily, match a pattern, export the matches:

```rust no_run
use oxrdf::NamedNode;
use oxrdfio::RdfFormat;
use std::io::{BufWriter, Write};
use vortex_rdf_core::{IndexType, LayoutStrategy, VortexRdfStore, export_rdf};
use vortex_rdf_core::{common::terms::parse_quads_from_reader, io::quads_stream_to_vortex_file};
# fn main() -> Result<(), Box<dyn std::error::Error>> {
# tokio::runtime::Runtime::new()?.block_on(async {

// Parse an RDF file into a quad stream and write it as a .vortex file
let quads = parse_quads_from_reader(std::fs::File::open("data.ttl")?, RdfFormat::Turtle);
let indexes = vec![IndexType::SecondaryByReference];
quads_stream_to_vortex_file(quads, "data.vortex".as_ref(), LayoutStrategy::Dictionary, indexes).await?;

// Open it memory-mapped: a query reads only the pages it touches
let store = VortexRdfStore::from_file("data.vortex").await?;

// Match a pattern; the filter is pushed down into the file scan
let knows = NamedNode::new("http://xmlns.com/foaf/0.1/knows")?;
let matched = store.match_pattern(None, Some(&knows), None, None).await?;
println!("{} matches", matched.size().await?);

// Export the matches back to textual RDF; the writer is the caller's to buffer and flush
let mut out = BufWriter::new(std::fs::File::create("knows.nq")?);
export_rdf(matched, &mut out, RdfFormat::NQuads).await?;
out.flush()?;
# Ok::<(), Box<dyn std::error::Error>>(()) })?; Ok(()) }
```

**Rust** — build in memory, then match:

```rust
use oxrdf::{GraphName, NamedNode, Quad};
use vortex_rdf_core::{LayoutStrategy, RawQuad, VortexRdfStore};
# fn main() -> Result<(), Box<dyn std::error::Error>> {
# futures::executor::block_on(async {
 
// Create some quads
let (s, p) = (NamedNode::new("http://ex/s")?, NamedNode::new("http://ex/p")?);
let a = Quad::new(s.clone(), p.clone(), NamedNode::new("http://ex/a")?, GraphName::DefaultGraph);
let b = Quad::new(s, p, NamedNode::new("http://ex/b")?, GraphName::DefaultGraph);

// Sort the quads and adopt the result as a store (Dictionary layout, no indexes)
let quads = futures::stream::iter([Ok(RawQuad::from_quad(&a)), Ok(RawQuad::from_quad(&b))]);
let store = VortexRdfStore::from_quads(quads, LayoutStrategy::Dictionary, vec![]).await?;

// A store never changes once built: a match derives a narrowed view of it
let matched = store.match_pattern(None, None, Some(&b.object), None).await?;
assert_eq!(matched.size().await?, 1);
assert_eq!(store.size().await?, 2);
# Ok::<(), Box<dyn std::error::Error>>(()) })?; Ok(()) }
```

**CLI**:

```bash
# Transform RDF data into Vortex-RDF
vortex-rdf-cli serialize -i data.ttl -o data.vortex --indexes secondary-by-reference   # --layout defaults to dictionary

# Transform back to RDF
vortex-rdf-cli deserialize -i data.vortex -o data.nq                                # format from the extension, else N-Quads

# Match graph patterns over Vortex-RDF stores
vortex-rdf-cli match -i data.vortex --predicate "http://xmlns.com/foaf/0.1/knows"       # matches to stdout as N-Quads
vortex-rdf-cli match -i data.vortex --predicate "http://xmlns.com/foaf/0.1/knows" --offset 10 --limit 5   # a window of them
vortex-rdf-cli match -i data.vortex --predicate "http://xmlns.com/foaf/0.1/knows" --count                # how many match
# --layout: default | typed-object | dictionary    --indexes (repeatable): secondary-by-copy | secondary-by-reference

# A build allocates within VORTEX_RDF_BUILD_MEMORY (1 GiB by default); the CLI's allocator,
# mimalloc, holds freed memory a while, which MIMALLOC_PURGE_DELAY=0 returns at once:
VORTEX_RDF_BUILD_MEMORY=512M MIMALLOC_PURGE_DELAY=0 vortex-rdf-cli serialize -i data.ttl -o data.vortex

# Any command takes RUST_LOG for detailed debug logs timing the path used to resolve
# a pattern (an index, a binary search, a mask scan):
RUST_LOG=vortex_rdf_core=debug vortex-rdf-cli match -i data.vortex --predicate "http://xmlns.com/foaf/0.1/knows"
```

**Python**:

```python
from vortex_rdf import VortexRdfStore, serialize_rdf

serialize_rdf("data.nt", "data.vortex", layout="dictionary")   # RDF file -> .vortex file
store = VortexRdfStore("data.vortex")                            # lazy open; layout auto-detected
store.count_quads(p="<http://xmlns.com/foaf/0.1/name>")          # match count, no terms materialized
store.get_quads(p="<http://xmlns.com/foaf/0.1/name>")            # [(s, p, o, g), ...]

# RDF already in memory (str or bytes) -> a store in memory, with no file
store = VortexRdfStore.from_rdf('<http://ex/s> <http://ex/p> "o" .', "turtle")
```

**JavaScript**:

```javascript
import { VortexRdfStore, serializeRdf } from '@vortex-rdf/vortex-rdf-store';

const bytes = await serializeRdf('<http://ex/s> <http://ex/p> "o" .', 'turtle');
const store = await VortexRdfStore.fromBytes(bytes);

for await (const quad of store.match(null, 'http://ex/p', null, null)) {
  console.log(quad.subject.value, quad.object.value);
}
```

**Java** (`io.github.vortex-rdf:vortex-rdf` on Maven Central from 0.14.0; see [java/README.md](java/README.md#install)):

```java
import java.nio.file.Path;
import java.util.List;
import org.vortexrdf.VortexRdfStore;

VortexRdfStore.serializeRdf(Path.of("data.nt"), Path.of("data.vortex"), List.of());   // RDF file -> .vortex file
try (VortexRdfStore store = VortexRdfStore.open(Path.of("data.vortex"))) {   // memory-mapped, layout auto-detected
    store.size();                                                         // number of quads
    store.count(null, "<http://xmlns.com/foaf/0.1/name>", null, null);    // match count, no terms materialized
    for (String[] quad : store.quads(null, "<http://xmlns.com/foaf/0.1/name>", null, null)) {
        System.out.println(quad[0] + " " + quad[2]);                      // {s, p, o, g}
    }
}

// RDF already in memory (String or byte[]) -> a store in memory, with no file
try (VortexRdfStore store = VortexRdfStore.fromRdf("<http://ex/s> <http://ex/p> \"o\" .", "turtle", List.of())) {
    store.size();
}
```

## Main concepts overview

- **Column layouts** — `Default` stores the four terms as N-Triples strings; `TypedObject` splits the object into kind/value/datatype/language columns; `Dictionary` stores `u64` codes into one term dictionary sorted by type and then by value, with a native column of the numbers' and booleans' values beside the terms, held as the file's `dictionary` child and read in place from the mapped file, one FSST window at a time. See [docs/file-format.md §4–5](docs/file-format.md#4-the-quad-table).
- **Secondary indexes** — `SecondaryByCopy` keeps two extra copies of the quads sorted by `(p, o, s, g)` and `(o, s, p, g)`; `SecondaryByReference` keeps sorted `{val, rid}` pairs for predicates and objects. In memory they are binary-searched; in a file, a run is located by a chunk-probe binary search, then range-scanned or point-read. See [docs/file-format.md §6](docs/file-format.md#6-the-index-children) and [docs/matching.md §8](docs/matching.md#8-the-index-resolvers).
- **Builders** — every build sorts globally by `(s, p, o, g)`, the terms compared in their layout's order (their spellings' bytes, or the dictionary's order): in memory on wasm, out of core (spilling sorted runs to disk) everywhere a filesystem exists, within a memory budget (`VORTEX_RDF_BUILD_MEMORY`, 1 GiB by default) and with no cap on its distinct terms; the in-memory build caps the Dictionary layout at `i32::MAX` terms. A built store holds each quad once and each term once, in its canonical spelling. See [docs/serialization.md](docs/serialization.md).
- **The store** — a base (array or memory-mapped file) plus a view, its row selection; `match_pattern` routes each bound position to the cheapest path (subject prefix probe, index, pushed-down filter, mask scan). A store never changes once built or opened. See [docs/matching.md](docs/matching.md).
- **Narrowing beyond a pattern** — `keep` restricts a view to a code set, a range or several ranges per column (a `VALUES` block, a term predicate's codes or code ranges, a namespace) inside the store; `window`/`size_capped`/`exists` stop a filtered file scan at the first block that fills a `LIMIT` or answers an `ASK`; `count_many` counts a batch of probes through a bounded window; `DictReader` serves the dictionary — read in place from a memory-mapped file, or held in memory — with `prefix_range`, candidate `filter_codes` (FILTER predicates over the codes a query produced, including `regex`, `contains`, `strstarts`, `strends`), `filter_ranges` (the code ranges a predicate passes over the whole dictionary, a numeric comparison's found in the value columns with no term read) and a spelling-tolerant `encode`. See [docs/matching.md §15](docs/matching.md#15-narrowing-beyond-a-pattern).
- **Interfaces for a query engine** — `row_chunks`/`code_chunks` stream a view's columns without Arrow (`UInt64` codes under the Dictionary layout); `view_statistics`, `partitions`, `generation` and `dictionary_id` tell a planner what a view holds and when its codes stop applying; `values_of_codes`/`values_of_range` read a value column of the dictionary by code, numbers and booleans in their native type with no term decoded; vortex's own reader opens a store file as its quad table through `vortex_session()`. See [docs/interfaces.md](docs/interfaces.md).
- **The `.vortex` container** — one self-describing Vortex file: the quad table, the `dictionary` child and the index children under a `vortex-rdf.store.v2` root, also the byte-exchange format of the bindings. See [docs/file-format.md](docs/file-format.md).

## Read more

| Document | Covers |
|---|---|
| [docs/file-format.md](docs/file-format.md) | the `.vortex` store file: root, quad table, dictionary and index children, a worked example |
| [docs/matching.md](docs/matching.md) | how a quad pattern is resolved on each backend, and what each path costs |
| [docs/serialization.md](docs/serialization.md) | how a store is built and written: both sort pipelines, columns per layout, index builds |
| [docs/interfaces.md](docs/interfaces.md) | the contract an external query engine reads the store through: chunk streams, runtimes, view statistics, native narrowing, snapshots, a store file through vortex's reader |
| [js/README.md](js/README.md) | the JavaScript/WebAssembly bindings |
| [python/README.md](python/README.md) | the Python bindings |
| [java/README.md](java/README.md) | the Java bindings |
| [CONTRIBUTING.md](CONTRIBUTING.md) | git hooks, the local CI mirror, doc-anchor checks, changelog generation |
| [CHANGELOG.md](CHANGELOG.md) | release history |

## License

MIT — see [LICENSE](LICENSE).
