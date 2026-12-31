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

Vortex-RDF represents and stores RDF data in [Vortex](https://docs.vortex.dev)-formatted [files](https://docs.vortex.dev/concepts/file-format) or [in-memory arrays](https://docs.vortex.dev/concepts/arrays).
Vortex-RDF data can be queried via quad patterns `(s,p,o,g)` and supports various forms of [_sideways information passing_](https://www.cs.cmu.edu/~15721-f24/papers/Sideways_Information_Passing.pdf) for query engines operating over it, while leveraging the [advantages of Vortex](https://docs.vortex.dev/#highlights).

## Key features

- 📊 **Columnar storage**: quads are [Vortex](https://docs.vortex.dev/specs/file-format) arrays, on disk and in memory alike, with the same layout in both.
- ♻️ **Zero-copy reads**: opening a file memory-maps it and reads only its footer and metadata, and pattern filters are pushed down into the scan so only relevant chunks are read.
- 📦 **Adaptive compression**: Vortex picks per-column encodings (FSST, dictionary, run-length, bit-packing, …) and decompresses just in time.
- ☄️ **Stream building and querying**: handle datasets larger than RAM and stream large query results.
- 🍀 **RDF 1.1 quads**: named graphs, blank nodes, language-tagged and typed literals.
- 🌍 **Cross-platform**: one Rust core behind a CLI, WebAssembly bindings for Node.js and browsers, and Python and Java bindings.

## Install

| Surface | Install | Notes |
|---|---|---|
| Rust | `cargo add vortex-rdf-core` | native builds need the default `file-io` feature (path-based file reading/writing on Tokio); add `--no-default-features` on wasm32, where stores are exchanged as bytes |
| CLI | `cargo install vortex-rdf-cli` | |
| JavaScript | `npm install @vortex-rdf/vortex-rdf-store` | [js/README.md](js/README.md) |
| Python | `pip install vortex-rdf` | [python/README.md](python/README.md); [`vortex-rdflib`](https://pypi.org/project/vortex-rdflib/) builds an rdflib integration on it |
| Java | `io.github.vortex-rdf:vortex-rdf` on Maven Central | [java/README.md](java/README.md); Java 17 or later |

## Quick start

Convert an RDF file and query it from the command line:

```bash
vortex-rdf-cli serialize -i data.ttl -o data.vortex
vortex-rdf-cli match -i data.vortex --predicate "http://xmlns.com/foaf/0.1/knows"
```

Or open the same file in Rust:

```rust no_run
use oxrdf::NamedNode;
use vortex_rdf_core::VortexRdfStore;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = VortexRdfStore::from_file("data.vortex").await?;
    let knows = NamedNode::new("http://xmlns.com/foaf/0.1/knows")?;
    let matches = store.match_pattern(None, Some(&knows), None, None).await?;
    for quad in matches.quads_vec().await? {
        println!("{quad}");
    }
    Ok(())
}
```

Other languages: [Python](python/README.md#quick-start), [JavaScript](js/README.md#quick-start), [Java](java/README.md#quick-start).

## Main concepts overview

Vortex-RDF stores quads in columns for the subject, predicate, object and graph. The layout and indexes can be chosen at build time, which influences how the data can be queried and filtered.

- **Layout**: how RDF terms are written into the columns. For example,  `dictionary`-encoded, or directly as `string` terms.
- **Indexes**: optional extra data that speeds up some lookups in exchange for a larger store.
- **Queries**: a query is a quad pattern. Its result is a _view_, which points to the matching quads instead of copying them. A view can be counted, partially read or narrowed further without loading data.
- **Filters**: additional conditions on the terms themselves that may narrow further a query.

## Read more

Start with the [architecture overview and guide index](docs/README.md)
for a map of the code and the lifecycle of a store.

| Document | Covers |
|---|---|
| [Building a store](docs/serialization.md) | sorting, memory budgets and writing files |
| [File format](docs/file-format.md) | quad columns, dictionaries and indexes |
| [Pattern matching](docs/matching.md) | how the store finds, filters and counts rows |
| [Query engine interfaces](docs/interfaces.md) | streaming results, planning queries and reusing term codes |
| [js/README.md](js/README.md) | the JavaScript/WebAssembly bindings |
| [python/README.md](python/README.md) | the Python bindings |
| [java/README.md](java/README.md) | the Java bindings |
| [CONTRIBUTING.md](CONTRIBUTING.md) | git hooks, the local CI mirror, doc-anchor checks, changelog generation |
| [CHANGELOG.md](CHANGELOG.md) | release history |

## License

MIT — see [LICENSE](LICENSE).
