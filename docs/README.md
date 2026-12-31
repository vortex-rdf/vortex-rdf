# Vortex-RDF architecture and guides

Vortex-RDF stores RDF data in columns and lets you query it without first
turning every row back into RDF text. A row is a **quad**: subject,
predicate, object and graph, written `(s, p, o, g)`. A triple is a quad
in the default graph.

## Code base overview

The CLI and language bindings use the Rust core's [public API](../core/src/lib.rs).
The core interprets RDF terms, finds matching rows and decides which
columns to read. [Vortex](https://github.com/vortex-data/vortex) handles
column encodings and the file container.

```mermaid
flowchart TB
    CLI["CLI"] --> Core["Rust core"]
    Python["Python (PyO3)"] --> Core
    Java["Java (JNI)"] --> Core
    JS["JavaScript (Wasm)"] --> Core
    Core -->|Search integer columns| Search["Encoded search"]
    Core -->|Build, scan and write| Vortex["Vortex arrays and files"]
    Search -->|Read encoded values| Vortex
```

- **Entry points:** [CLI commands](../cli/src/commands/mod.rs),
  [Python](../python/README.md), [Java](../java/README.md) and
  [JavaScript](../js/README.md).
- **Store:** [`VortexRdfStore`](../core/src/store/mod.rs#L73) represents a
  [**view**](../core/src/store/view/mod.rs#L36 "QuadsSource") over an immutable
  [**base**](../core/src/store/view/mod.rs#L47 "Backend"): an
  [in-memory Vortex array](../core/src/store/view/mod.rs#L74 "MemoryBase") or a
  [file](../core/src/store/view/file.rs#L19 "FileBase").
  [Derived views](../core/src/store/mod.rs#L117 "derived") share the same base
  but can select [different rows](../core/src/store/view/selection.rs#L41 "ViewSelection").
- **Encoded search:** a [standalone Rust crate](../encoded-search/README.md)
  that searches and reads integer columns in their supported encodings
  without decoding a whole column or chunk. The core uses it for term
  codes and row ids.

## Choose a guide

For installation and runnable examples, start with the
[project README](../README.md#quick-start). These guides explain what
happens inside the store.

| I want to... | Start here | Go deeper |
|---|---|---|
| Build a store from RDF | [Serialization](serialization.md) | [Entry points](serialization.md#2-entry-points), [memory budget](serialization.md#61-the-memory-budget), [writing a file](serialization.md#9-writing-the-container) |
| Understand a `.vortex` file | [File format](file-format.md) | [Four-quad example](file-format.md#7-a-worked-example), [indexes](file-format.md#6-the-index-children), [reader requirements](file-format.md#10-what-a-file-must-satisfy) |
| Follow a query | [Pattern matching](matching.md) | [Pattern cheat sheet](matching.md#9-pattern-shape-cheat-sheet), [tracing](matching.md#14-watching-a-match-happen), [filters and windows](matching.md#15-narrowing-beyond-a-pattern) |
| Connect a query engine | [Engine interfaces](interfaces.md) | [Chunk streams](interfaces.md#1-rows-as-columns-without-arrow), [statistics](interfaces.md#3-what-a-view-promises-before-it-is-read), [snapshot identity](interfaces.md#5-snapshots) |

## Lifecycle of a Vortex-RDF store

Builders sort quads by `(s, p, o, g)` and remove duplicates. A **layout**
determines how each term is stored. The `Dictionary` layout stores each
term once, [sorted by type, then by value](file-format.md#51-the-order),
and replaces it in the rows with its position in that order. The `Default`
layout stores RDF terms directly as strings. The `TypedObject` layout also
stores strings, but splits the object into its kind, value, datatype and
language.

At build time, **secondary indexes** can be added to speed up lookups by
predicate or object. [`SecondaryByCopy`](../core/src/store/indexes/mod.rs#L276)
stores two copies of the quads, one sorted first by predicate and the
other first by object. [`SecondaryByReference`](../core/src/store/indexes/mod.rs#L290)
maps predicates and objects to row ids in the base instead of copying
whole quads.

The diagram below gives an overview of a store's lifecycle:

```mermaid
flowchart TB
    subgraph Build["Build or open a store"]
        direction LR
        RDF["RDF text or quads"] --> Encode["Sort, deduplicate and encode"]
        Encode -->|Write| File[".vortex file or bytes"]
        Encode -->|Use directly| Base["Store base"]
        File -->|Open| Base
    end
    subgraph Query["Query the store"]
        direction LR
        Match["Match a pattern"] --> View["View of matching rows"]
        View -->|Narrow again| Match
        View --> Count["Count or test existence"]
        View --> Read["Read columns or quads"]
    end
    Build --> Query
```
