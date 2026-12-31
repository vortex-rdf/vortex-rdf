# How a store is built and written

[Guide index](README.md) · [File format](file-format.md) · [Source map](#13-source-map)

Builders turn RDF quads into a `VortexRdfStore` or a `.vortex` file.
They sort the quads, remove duplicates, encode columns and build the
requested indexes. The **builder** determines how to sort the input.
The **destination** determines whether you keep the result in memory
or write a file. These are separate choices.

| Goal | Start here |
|---|---|
| Pick a builder or API | [Entry points](#2-entry-points), [sort pipelines](#4-choosing-a-sort-pipeline) and [build settings](#12-build-settings) |
| Build a dataset larger than memory | [External sort](#6-pipeline-b--sorted-out-of-core), [temporary disk space](#planning-temporary-disk-space) and [memory budget](#61-the-memory-budget) |
| Understand what gets written | [Layouts](#7-columns-per-layout), [indexes](#8-secondary-indexes-at-build-time) and [container](#9-writing-the-container) |
| Save or export an existing store | [Store bytes and RDF text](#11-writing-a-store-back-serialization-and-export) |

---

## 1. Build process

Both build pipelines produce the same logical rows:

```mermaid
flowchart TD
    A["RDF text or quads"] --> B["Canonical terms"]
    B --> C["Sort and remove duplicates"]
    C --> D["Quad columns"]
    C --> E["Requested indexes"]
    C -->|Dictionary layout| F["Dictionary, value columns and predicate counts"]
    D --> G{"Destination"}
    E --> G
    F --> G
    G -->|Adopt| H["In-memory store"]
    G -->|Write| I[".vortex file or bytes"]
```

| Part | In memory | In a file |
|---|---|---|
| Primary quad rows | one `StructArray` in the store's compressed-resident form ([§10](#10-adopting-a-build-in-memory)) | the `quad-source` child of the store root |
| Index components | `IndexComponent`s held beside the base | one auxiliary child per family (`index:posg`, `index:ref-o`, …) |
| Term dictionary | a `TermDictionary` inside the resolved layout: the terms, their type section map and their values | the required `dictionary` child, with the type section map in its descriptor, and its window bounds in `dictionary:windows` ([file-format.md §5](file-format.md#5-the-dictionary-child)) |
| Predicate counts | `PredicateStats` beside the base, shared by every view | the optional `stats:predicates` child ([file-format.md §3.2](file-format.md#32-the-predicate-counts)) |

A builder creates these structures in two ways:
- [`BuiltArray`](../core/src/store/builders/mod.rs#L132) holds all the
  parts in memory. `VortexRdfStore::from_built` turns it into a queryable store.
- [`BuiltStream`](../core/src/store/builders/mod.rs#L151) is internal to
  the writer. It supplies the schema, a stream of quad chunks, sources
  for the auxiliary components and the `quads_sorted` flag. An external
  sort finishes counting predicates as the writer consumes the chunks.

---

## 2. Entry points

For a large input, **write a file** and open it for queries. On native
targets `from_quads`, and Python's `from_rdf` and Java's `fromRdf` with it,
can sort using disk, but the resulting store must still fit in memory.

| Start with | API | Result |
|---|---|---|
| RDF file | CLI [serialize command](../cli/src/main.rs#L33 "SerializeArgs"), Python [`serialize_rdf`](../python/src/serialize.rs#L41) or Java `serializeRdf` ([`serialize_rdf`](../java/src/serialize.rs#L32)) | `.vortex` file |
| RDF text in memory | Python [`from_rdf`](../python/src/serialize.rs#L105) or Java `fromRdf` ([`from_rdf`](../java/src/serialize.rs#L72)) | Resident store |
| Rust quad stream | [`quads_stream_to_vortex_file`](../core/src/io/write/file.rs#L70) or [`quads_stream_to_vortex_writer`](../core/src/io/write/file.rs#L34) | File or bytes sent to a `VortexWrite` sink |
| Rust quads | [`VortexRdfStore::from_quads`](../core/src/store/construct.rs#L64) | Resident store |
| JavaScript quads or text | `VortexRdfStore.fromQuads` or [`fromString`](../js/src/store.rs#L259-L260) | Resident store |
| JavaScript RDF text | [`serializeRdf`](../js/src/lib.rs#L45-L46) | Store bytes |
| Existing file | Rust [`from_file_in_memory`](../core/src/store/persist/open/file.rs#L84) or Python `VortexRdfStore(path, in_memory=True)` | Resident store |
| Existing store | Rust [`to_bytes`](../core/src/store/persist/serialize.rs#L122), Python `to_bytes` or JavaScript `toBytes` | Store bytes |
| Store bytes | `from_bytes` or `fromBytes` | Resident store |
| Store bytes in JavaScript | [`deserializeRdf`](../js/src/lib.rs#L60-L61) | RDF text |

To select the Rust builder yourself, call
[`SortedStreamBuilder::build_vortex_array`](../core/src/store/builders/sorted_stream.rs#L78)
or [`SortedInMemoryBuilder::build_vortex_array`](../core/src/store/builders/sorted_in_memory.rs#L33),
then [`VortexRdfStore::from_built`](../core/src/store/construct.rs#L110).

The CLI, Python, Java's short `serializeRdf` and `fromRdf`, and
[JavaScript](../js/src/options.rs#L21 "LayoutStrategy::Dictionary")
default to `dictionary`. All four use the same names for layouts and
indexes, such as `typed-object` and `secondary-by-copy`.

---

## 3. RDF input as `RawQuad` sets

[`RawQuad`](../core/src/common/quad.rs#L117) represents a quad as four
owned strings. Use N-Triples spelling for each term:

| Field | Spelling | Example |
|---|---|---|
| `s` | `<iri>` or `_:id` | `<http://example.org/alice>` |
| `p` | `<iri>` | `<http://xmlns.com/foaf/0.1/name>` |
| `o` | `<iri>`, `_:id`, `"lit"`, `"lit"@lang`, `"lit"^^<dt>` | `"Alice"` |
| `g` | `<iri>`, `_:id`, or **`""` for the default graph** | `""` |

`RawQuad`'s ordering is lexicographic over the four strings, in
`(s, p, o, g)` order. The string layouts sort their rows this way. The
Dictionary layout compares terms in the [dictionary's order](file-format.md#51-the-order)
instead: by type, then by value. IRIs are spelled directly; literals go
through `oxrdf`'s `Display`, which escapes them.

RDF streams may come as:

- **RDF text** in Rust — [`parse_quads_from_reader`](../core/src/common/terms.rs#L359)
  drives an `oxrdfio` parser and converts each parsed quad on the spot, so no
  second copy of the terms outlives the conversion. Formats: N-Triples,
  N-Quads, Turtle, TriG, N3, RDF/XML, JSON-LD — named through
  [`format_from_name`](../core/src/common/formats.rs#L43) (`"nt"`, `"ttl"`,
  `"xml"`, …) or detected from the file extension.
- **RDF/JS quads** in JavaScript ([`ingest.rs`](../js/src/ingest.rs)) — an array is packed
  host-side into one length-prefixed buffer per 65,536 quads and decoded inside
  wasm; an RDF/JS `Stream<Quad>` is drained through its `data`/`end`/`error`
  events into a channel. Under the Dictionary layout an array goes straight
  into the interning sink ([§5](#5-pipeline-a--sorted-in-memory)), so no
  per-quad strings accumulate: each term is spelled into one buffer the sink
  reuses and copied out only the first time it is seen. Both shapes build each term through the same
  validated constructors ([`terms.rs`](../js/src/terms.rs)), so they accept
  and reject the same quads.

**Normalize before sorting.** The parser and `RawQuad::from_quad` use
`oxrdf` to give each term one spelling. For example, `"x"^^xsd:string`
and `"x"` become the same string, `\u` escapes resolve to characters and
`@EN` becomes `@en`.

If you start with four strings, use
[`RawQuad::canonical`](../core/src/common/quad.rs#L142). It rejects invalid
input such as a literal subject. Builders compare the strings they receive
without parsing them again. Different spellings in a hand-built `RawQuad`
can therefore defeat deduplication.

### 3.1 What a document must be

The parsers ask the same of an RDF document whichever surface it comes
through:

- **Trusted.** They bound neither how deep a JSON-LD document nests its
  objects, each level more of the stack, nor how far RDF/XML entities nested
  in one another expand, all of it in memory: a few kilobytes of either, made
  for it, can end the process.
- **UTF-8.** RDF/XML that declares another encoding is refused, even as text
  its caller has decoded. A byte order mark is accepted at the start of
  RDF/XML and JSON-LD, and is a parse error in the other formats.
- **Of absolute IRIs, or with a base of its own** (`@base`, `xml:base`): no
  surface gives the parser one, such as the address the document came from.
  Any other relative IRI is a parse error, but in JSON-LD, which leaves out
  the statement it is in, as its specification has it.
- **Complete.** A JSON-LD `@context` given by its address is not fetched: the
  document is refused. An empty document has no quads, but in JSON-LD, where
  it does not parse; `[]` does.
- **Of terms up to 16 MiB** as it spells them, 8 MiB in JSON-LD. RDF/XML sets
  no limit.

---

## 4. Choosing a sort pipeline

`from_quads` selects the [sort pipeline](../core/src/store/builders/mod.rs#L11 "Which pipeline runs")
by target. Native Rust callers can also choose a builder explicitly.

| Target | Builder | Holds |
|---|---|---|
| Native (Rust, CLI, Python, Java) | [`SortedStreamBuilder`](#6-pipeline-b--sorted-out-of-core) | One batch of terms and working buffers. Spills sorted runs to disk as needed. |
| `wasm32-unknown-unknown` (JavaScript) | [`SortedInMemoryBuilder`](#5-pipeline-a--sorted-in-memory) | The whole dataset. No filesystem required. |

Both pipelines sort by `(s, p, o, g)` and compare terms in the order that
the layout's readers search: the bytes of the strings, or the
[dictionary's order](file-format.md#51-the-order) for the Dictionary layout. Equal quads
become adjacent, so the builder can drop duplicates **before** assigning
row ids and building indexes. The `IsSorted` stamp on `s` promises this full order, which enables
[prefix searches](matching.md#61-prefix-probe). `quads_sorted` in the file
metadata restores that promise when a reader loads the rows.

---

## 5. Pipeline A — sorted in memory

[`SortedInMemoryBuilder`](../core/src/store/builders/sorted_in_memory.rs)
holds everything and sorts once. It has two shapes, because the Dictionary
layout can do better than sorting strings.

```mermaid
flowchart TD
    L{"Layout?"} -->|Default or TypedObject| A["Collect term strings"]
    L -->|Dictionary| B["Assign temporary term ids"]
    B --> C["Sort distinct terms by type, then value"]
    C --> D["Replace ids with dictionary codes"]
    A --> E["Sort rows and drop duplicates"]
    D --> E
    E --> F["Build columns and indexes"]
    F --> G["BuiltArray"]
```

**String layouts.** The stream is drained into a `Vec<RawQuad>`, sorted, stripped
of its adjacent repeats, and built into one struct of primary columns through
[`build_struct_array`](../core/src/store/builders/mod.rs#L346); the requested
index families are sorted over that same vector ([§8](#8-secondary-indexes-at-build-time)).

**Dictionary layout.** [`InterningQuadBuilder`](../core/src/store/layouts/dictionary/ingest.rs#L199)
stores each distinct term once and represents each quad as four temporary
`u64` ids. `finish` sorts the terms [by type, then by value](file-format.md#51-the-order)
and replaces each id with its **rank**: the term's position in the
dictionary. Sorting those 32-byte rows then sorts the quads by their terms
in that order.

The sort reads each term's place in the order once, into a 32-byte
[`SortKey`](../core/src/store/layouts/dictionary/order/sort.rs#L31).
[`sort_positions`](../core/src/store/layouts/dictionary/order/sort.rs#L152)
groups the terms by section, orders the sections and sorts each section by
its keys. It compares spellings only when two keys tie.

After deduplication, [`of_sorted_codes`](../core/src/store/predicate_counts.rs#L55)
counts rows per predicate. Each new `(s, p)` pair adds one distinct subject.
Sorting and deduplicating `(p, o)` pairs gives the distinct object counts.
String layouts do not store these counts.

[`DictionaryQuadSink`](../core/src/store/layouts/dictionary/ingest.rs#L129) is
the push-based form of the same ingest, for callers that produce quads one at a
time (the wasm array path). Its `push_quad` takes a borrowed `oxrdf` quad and
spells each term into one buffer it reuses, so a term already interned is
looked up without a copy and only a new term is copied in.

---

## 6. Pipeline B — sorted out of core

[`SortedStreamBuilder`](../core/src/store/builders/sorted_stream.rs#L75)
uses an external merge sort. A **run** is a sorted group of quads. A
**batch** is a group of terms that fit in the [memory budget](#61-the-memory-budget).
One batch can supply several runs. Writing a run or batch to temporary
storage is called **spilling**.

```mermaid
flowchart TD
    A["Sort runs of term ids"] --> C{"Terms spilled?"}
    C -->|No| D["Rank terms in memory"]
    C -->|Yes| E["Merge term files and rank terms"]
    D --> F["Reduce to at most 128 runs"]
    E --> F
    F -->|With indexes| H["Merge to build index runs"]
    F -->|Without indexes| I["Merge to emit quad chunks"]
    H --> I
    I -->|With indexes| J["Emit index chunks"]
```

**Phase 1 — runs.** [`TermInterner`](../core/src/store/builders/interner.rs#L94)
gives each distinct term a temporary `u32` id within its batch. A quad
needs four ids, or 16 bytes. The buffer holds up to
[`DEFAULT_RUN_ROWS`](../core/src/store/builders/mod.rs#L60) (1,048,576)
quads. Before it overflows, [`QuadSpiller`](../core/src/store/builders/runs/quads.rs#L49)
sorts the buffer in the build's term order, drops duplicates and writes a run.

- If there are at most half as many distinct terms as quads, the builder
  ranks the terms first and sorts rows by rank.
- Otherwise it compares the terms directly, stopping at the first
  difference. Identical ids need no string comparison.
- If all input fits in one buffer and one batch, the builder waits until
  the terms have final ranks. It sorts once and writes no temporary runs.

**Term order.** Every sort and merge of a build uses the same
[`TermOrder`](../core/src/store/builders/interner.rs#L29): the bytes of the
strings, or the [dictionary's order](file-format.md#51-the-order) for the Dictionary layout.
For the latter, the interner computes each term's 32-byte
[`SortKey`](../core/src/store/layouts/dictionary/order/sort.rs#L31) as the
term arrives. A comparison reads two keys and needs the spellings only to
break a tie.

**Closing a batch.** The interner [estimates peak memory](../core/src/store/builders/interner.rs#L231 "cost")
for term strings, the id vector and hash table, temporary space during
growth, sorting and rank assignment, and the Dictionary layout's sort
keys. It [closes a batch](../core/src/store/builders/batches/mod.rs#L50 "batch_full")
after a quad reaches the term budget or the batch approaches the `u32`
id limit.

[`Batches::close`](../core/src/store/builders/batches/mod.rs#L171) flushes
even a partially filled run, writes the terms in the build's term order and
saves each id's position in that order. The next batch starts assigning ids
from zero. No run mixes ids from different batches. The interner
[keeps its allocations](../core/src/store/builders/interner.rs#L250 "clear"),
shrunk to the terms the batch held: the growth that takes a batch past the
term budget can leave allocations that cost the budget by themselves, which
would close a batch at every quad after it.

A term larger than the budget can fill a batch on its own. A spilled
term longer than `u32::MAX` bytes causes a `Serialization` error.

**Assign final ranks without spilling terms.** The interner's
[`finish`](../core/src/store/builders/interner.rs#L200) sorts terms in the
build's term order and maps each id to its rank. Ranks preserve term order, so spilled
runs need no further sorting. If nothing spilled,
[`SpilledQuads::ranked`](../core/src/store/builders/runs/quads.rs#L239)
replaces ids with ranks and sorts the single run in memory.

In the Dictionary layout each rank is a term code.
[`WindowBuilder`](../core/src/store/layouts/dictionary/windows.rs#L95)
copies each term into its window and frees the original. It also counts
the term in the type section map and keeps its value, if it has one, for
the window's [value columns](#7-columns-per-layout). String layouts
keep the sorted terms to turn ranks back into strings.

[`RankWidth`](../core/src/store/builders/runs/mod.rs#L99) sets the size
of a rank in spill records: four bytes for up to 2^32 terms, eight
otherwise. In-memory index entries use the same width
([`EntryRank`](../core/src/store/builders/runs/entries.rs#L30)).

**Assign final ranks after spilling terms.** Temporary id `0` might mean `ex:bob` in one
batch and `ex:alice` in another. Before merging the quad runs, the
builder gives every term a single rank across the dataset:

1. Close the last batch and [merge the sorted term files](../core/src/store/builders/batches/term_merge.rs#L519 "merge_terms").
   Assign each distinct term one global rank, starting at zero. Record
   it in `granks.bin` for each batch containing that term.
2. As terms leave the merge, write them to
   [compressed dictionary windows](../core/src/store/layouts/dictionary/spilled.rs#L117 "SpilledDictionary"),
   together with their values, or, for string layouts, to the block store
   described below.
3. [Rewrite one batch at a time](../core/src/store/builders/batches/rewrite.rs#L37 "rewrite_batch").
   Map each id to its local rank and then its global rank. This uses
   12 bytes per term in that batch. Delete the input files as each
   stage finishes.

Global ranks preserve the term order, so the rewritten runs remain sorted.
The same quad in two batches now has identical ranks in both runs.

**String layouts.** The writer must turn ranks back into strings for
both the quad table and its indexes. With one unspilled batch it uses
the sorted terms in memory. Otherwise it reads the
[`BlockStore`](../core/src/store/builders/batches/blocks.rs#L148).

- Each block holds 64 terms in rank order. An offset table locates
  the block, and FSST compression lets the reader decode one term
  without decoding the rest.
- A shared symbol table uses a [sample](../core/src/store/layouts/dictionary/sample.rs#L121 "TermSample")
  of up to 65,536 terms and 16 MiB. Selecting the lowest
  [stable hashes](../core/src/store/layouts/dictionary/sample.rs#L42 "stable_hash")
  makes the sample independent of batch boundaries.
- The reader uses seeks and an 8 MiB cache rather than mapping the
  files. It processes a chunk's lookups in rank order. Scattered
  objects can still require many disk reads. The Dictionary layout
  avoids these lookups by writing codes.

**Phase 2 — merge.** For several runs, a heap holds the next quad from
each. Take the smallest `(s, p, o, g)` and advance that run. Skip a
quad equal to the last one emitted. This removes duplicates across
runs before assigning base row ids. A single run needs no heap.

**Fan-in.** A merge opens at most
[`DEFAULT_FAN_IN`](../core/src/store/builders/mod.rs#L68) (128) input runs
at once. If there are more, [`pre_merge`](../core/src/store/builders/runs/mod.rs#L382)
combines the oldest runs and deletes their input files. Each pass merges
up to 128 runs, stopping when at most 128 remain.
The same limit applies to term files, quad runs, predicate-object pairs
and each index family. A merged index run stores full row ids rather
than `u32` offsets because it can span several input runs.

**Phase 3 — write chunks.** Without indexes,
[`build_chunk_stream`](../core/src/store/builders/sorted_stream.rs#L331)
pulls up to 100,000 rows at a time from the merge. Each chunk contains
[dictionary codes](../core/src/store/layouts/dictionary/codec/mod.rs#L125 "build_code_chunk")
or [term strings](../core/src/store/builders/mod.rs#L346 "build_struct_array").

With indexes, the builder needs the final row ids before it can sort
index entries. A [first merge](../core/src/store/builders/stream_indexes.rs#L165 "merge_feeding_indexes")
assigns those ids and feeds one [`EntrySpiller`](../core/src/store/builders/runs/entries.rs#L170)
per requested family:

| Family | Spilled entry | Run files |
|---|---|---|
| `index:ref-o` / `index:ref-p` | `(value rank, row id, graph rank)` | `idx_o_run_N.bin`, `idx_p_run_N.bin` |
| `index:posg` / `index:ospg` | `(four ranks in the family's key order, row id)` | `idx_posg_run_N.bin`, `idx_ospg_run_N.bin` |

A second merge of the quad runs feeds the quad table. The writer then
opens each index merger in turn. It never needs to hold a complete
index in memory or write the quad table twice.

**Predicate counts.** In a Dictionary build,
[`ChunkTally`](../core/src/store/builders/predicate_tally.rs#L27) counts
rows and changes of `(s, p)` across chunk boundaries. These give the
quad and distinct subject counts for each predicate.

Distinct objects require a separate sort of `(p, o)` pairs.
[`PairSpiller`](../core/src/store/builders/runs/pairs.rs#L19) sorts and
deduplicates its buffer when full. It spills only if more than half
the buffer remains. The writer merges those runs when it opens the
counts child, after consuming the last quad chunk.

**Spill files** are fixed-width little-endian records, but for the terms and
the dictionary
([`runs`](../core/src/store/builders/runs/mod.rs)), in a per-build run
directory, removed when the stream is dropped:

| Run | Header | Record |
|---|---|---|
| `quads_run_N.bin` | none | four `u32` term ids: 16 bytes |
| `quads_ranked_N.bin` (a batch's run, rewritten) | none | four global ranks: 16 bytes, or 32 with eight-byte ranks |
| `quads_merged_N.bin` (a pre-merge's) | none | four ranks: 16 bytes, or 32 with eight-byte ranks |
| `idx_o_…`, `idx_p_…` | the run's first row id, `u64` | value rank, graph rank (the row's graph, for the Dictionary children's `g`), row offset `u32`: 12 bytes, or 20 with eight-byte ranks |
| `idx_posg_…`, `idx_ospg_…` | the run's first row id, `u64` | four ranks, row offset `u32`: 20 bytes, or 36 with eight-byte ranks |
| `idx_…_merged_N.bin` (a pre-merge's) | none | the family's ranks, row id `u64`: 16 or 24 bytes, or 24 or 40 with eight-byte ranks |
| `pairs_run_N.bin` | none | a predicate's rank and an object's rank: 8 bytes, or 16 with eight-byte ranks; a run's pairs sorted, each once |
| `pairs_merged_N.bin` (a pre-merge's) | none | the same |
| `terms_N.bin` | none | a batch's distinct terms in the build's term order: length `u32`, then the term's bytes |
| `rank_of_N.bin` | none | per id of the batch, its term's rank in the batch: `u32` |
| `terms_merged_N.bin` (a pre-merge's) | none | length `u32`, the term's bytes, its batch `u32`, its rank there `u32` |
| `granks.bin` | none | per batch, per rank in it, the term's global rank: `u64` |
| `dict_windows.bin` | none | the dictionary's FSST windows, each in Vortex's array serialization, then the values of its valued terms, a column after another: a byte a boolean, 8 an `int`, 16 a `decimal` (units of 10^-18), 4 a `float`, 8 a `double`, a `number` or a `datetime`, 4 a `date`, 2 a `tz_offset` |
| `term_blocks.bin` | none | blocks of 64 terms: their count `u32`, offsets `u32` (one more than the terms), the FSST codes |
| `term_blocks_index.bin` | none | where each block starts, then where the last ends: `u64` |

### Planning temporary disk space

The quad runs and index runs can coexist. For four-byte ranks, allow
16 bytes per spilled quad, plus 24 bytes for both reference children
and 40 bytes for both copy children if requested. With eight-byte ranks
the figures are 32, 40 and 72 bytes. Each initial index run also has
an eight-byte header. A Dictionary build can add up to 8 bytes per
quad for predicate-object pairs, or 16 with eight-byte ranks.

These are record sizes, **not a peak disk limit**. Allow extra space for:

- A merge's output while its input runs still exist. Merged index
  entries need four more bytes for a full row id.
- Terms repeated across batches. Each batch stores each distinct
  term's bytes, a four-byte length and 12 bytes of rank mappings.
- Compressed dictionary windows or the string block store, and both
  copies of the current batch's runs during rewriting.

Truncated records, unsorted term files and ids or ranks outside their
tables produce a `Deserialization` error.

### Finding spill files

A build makes its run directory with its first quad run
([`make_run_dir`](../core/src/store/builders/spill.rs#L152)), which every other
file it spills follows. One whose quads fit a run and whose terms fit a batch
leaves the disk alone, and needs no writable place; one that has none fails
only once it spills.

[`TempRunsGuard::new`](../core/src/store/builders/spill.rs#L117)
chooses the first applicable location:

1. `VORTEX_RDF_SPILL_DIR`, when set.
2. The caller's directory. A regular file build uses the directory
   of the destination, following symbolic links.
3. The system temporary directory, for example for an in-memory
   result, a caller's writer, a character device or a pipe.

For `out.vortex`, the directory is `.out.vortex.spill-<uuid>`. The
fallback name `.vortex-rdf.spill-<uuid>` applies when there is no
output path or the name would exceed 255 bytes. The directory goes when
the build ends, however it ends ([`RunsRemoval`](../core/src/store/builders/spill.rs#L165)):
Vortex's file writer reads the runs on a task of its own, which a write that
fails or is dropped can leave running for a moment, and the removal does not
wait for it. An interrupted process may leave the directory behind.

If a spill write fails, check permissions, free space and quotas in
the reported directory. For an [open-file limit error](../core/src/store/builders/spill.rs#L58 "spill_open_error"),
check `ulimit -n`: a merge can open up to 128 input runs at once.

### 6.1 The memory budget

The budget controls working buffers for an external sort. **It is not
a limit on process memory.** It also does not cover the completed store
if you choose to keep the result in memory. Under the string layouts that
store takes many times the memory of the same store loaded from its file
([§10](#10-adopting-a-build-in-memory)).

Set `VORTEX_RDF_BUILD_MEMORY`
([`BUILD_MEMORY_VAR`](../core/src/store/builders/budget.rs#L23)) to a whole
number of bytes, optionally followed by `K`, `M`, `G` or `T` (binary units,
case insensitive). For example, `1G` and `1073741824` both select the default
of 1 GiB. Each build reads this setting once at startup and has its own
budget, even when several builds share a process.

Invalid values (`1.5G`, `1GiB`, an empty string or a count above `u64::MAX`)
and budgets below the minimum return `InvalidInput` before reading any data.

[`MemoryPlan`](../core/src/store/builders/budget.rs#L158) reserves space
for buffers. The remaining [term share](../core/src/store/builders/budget.rs#L226 "term_share")
limits how many terms a batch can intern. The reserve uses these peak
estimates:

| Part | Bytes |
|---|---|
| the quad spiller's buffer | 1,048,576 quads × 16 bytes, and 2 bytes a quad for the ids its sort ranks: 18 MiB |
| each requested index family's two spillers | 1,048,576 entries each at eight-byte ranks: 48 MiB for the reference index, 80 MiB for the copy index |
| the predicate counts' pair buffer (Dictionary) | 1,048,576 pairs × 16 bytes: 16 MiB |
| the merges' read buffers | 128 runs × 8 KiB, twice: 2 MiB |
| the FSST training sample (string layouts) | 16 MiB of terms and 64 bytes a term beside them, and 3 MiB of keys while it is drawn: 23 MiB |
| the terms being written | one dictionary window with its valued terms' values (16 bytes a term at most), 16 MiB, and 5 MiB to train its symbol table (Dictionary), or the block store's cache, 8 MiB (string layouts) |
| the root chunks the writer holds | 4 chunks of 100,000 rows, 8 bytes a cell (Dictionary) or 96 (string layouts): 12 MiB, 146 MiB (Default), 256 MiB (TypedObject) |
| the writer's share | an eighth of the budget |

The writer divides its share across the widest table's columns. Each column
gets 2 MiB for buffered output and 4 MiB per chunk in compression.
[`write_concurrency`](../core/src/store/builders/budget.rs#L245) limits
each column to between one chunk and one per core. With the default budget,
a four-column table can compress up to seven chunks per column at once.
At most two root chunks wait for the writer ([§9](#9-writing-the-container)).
These limits do not affect the file contents.

The minimum budget must leave 64 MiB for terms after these reserves.
The table rounds up to whole MiB:

| Build | none | `SecondaryByReference` | `SecondaryByCopy` | both |
|---|---|---|---|---|
| `Dictionary` | 153 MiB | 208 MiB | 244 MiB | 299 MiB |
| `Default` | 299 MiB | 354 MiB | 391 MiB | 446 MiB |
| `TypedObject` | 425 MiB | 480 MiB | 516 MiB | 571 MiB |

If the terms fit, only quad runs may need to spill during ingestion.
Otherwise, allow space for term files and a rewrite of each batch's runs.

Additional memory use depends on the input:

- **Zone maps.** For each 8,192 rows, the budget estimates 48 bytes per
  code column and 160 per string column in the widest table. As the
  maps grow, the term share shrinks to a minimum of 64 MiB. Beyond
  that point, the maps need additional memory.
- **Long terms.** The reserve assumes 16 MiB per dictionary window and
  96 bytes per string cell. Longer terms can exceed those estimates.
  A block larger than the block cache occupies the cache on its own.
- **Many batches.** The term merge divides 1 MiB of rank buffers across
  batches, with a minimum of 512 bytes per batch, plus 32 bytes of
  counts per batch. Above 2,048 batches each extra batch adds 544 bytes.
- **Sections and window bounds.** Until it writes the file, a Dictionary
  build holds the type section map and each window's first and last term.
  The map takes a label and a few integers per language tag and datatype.
  Most datasets need a few kilobytes.
- **Distinct predicates.** A Dictionary build holds 32 bytes of counts
  per predicate plus hash table space. During growth the table can use
  about 110 bytes per predicate.
- **A JSON-LD document that is one object.** Its `@context` may come last, so
  the parser holds all of it before it gives the first quad: a build of
  500,000 BSBM quads, an 82 MB document, peaks at 440 MiB, where the same
  quads as N-Triples take 150. A document that is an array of nodes, as
  `vortex-rdf-cli deserialize` writes it, is parsed a node at a time.
- **Process memory.** The build budget does not cap resident memory.
  It excludes the runtime and memory the allocator retains for reuse.
  Set `MIMALLOC_PURGE_DELAY=0` to ask the CLI's allocator to release
  unused pages promptly.

The in-memory pipeline ([§5](#5-pipeline-a--sorted-in-memory)) has no budget:
it holds the dataset and its terms in memory, and caps the Dictionary
layout's terms at `i32::MAX`
([`from_sorted_column`](../core/src/store/layouts/dictionary/storage/build.rs#L62)).

---

## 7. Columns, per layout

The layout decides what a `RawQuad` becomes ([`LayoutStrategy`](../core/src/store/layouts/mod.rs#L45)).
Every layout puts `s` first and stamps it when the rows are sorted.

| Layout | Columns | Term encoding |
|---|---|---|
| `Default` | `s`, `p`, `o`, `g` — non-nullable `Utf8` | the N-Triples strings, verbatim |
| `TypedObject` | `s`, `p`, `o_kind` (`u8`), `o_value` (`Utf8`), `o_datatype` (nullable `Utf8`), `o_lang` (nullable `Utf8`), `g` | as `Default`, with the object decomposed |
| `Dictionary` | `s`, `p`, `o`, `g` — non-nullable `u64` | codes into one dictionary, sorted by type and then by value |

**TypedObject decomposition** ([`decompose_object`](../core/src/store/layouts/typed_object.rs#L69)):

| `o_kind` | Object | `o_value` | `o_datatype` | `o_lang` |
|---|---|---|---|---|
| 0 | IRI | the IRI | null | null |
| 1 | blank node | the id | null | null |
| 2 | plain literal (`xsd:string`) | the value | null | null |
| 3 | language-tagged literal | the value | null | the tag |
| 4 | typed literal | the value | the datatype IRI | null |

**The [term dictionary](../core/src/store/layouts/dictionary/term_dict.rs)**
holds one set of terms for all four roles, sorted by type, then by value
([file-format.md §5.1](file-format.md#51-the-order)). The terms of one language tag or
datatype form a **section** of adjacent codes, or two for `xsd:date` and
`xsd:dateTime` (without and with a timezone). Within a section the terms
with a value come first, in the order of their values. The literals of one
section between two values are therefore a range of codes. The default
graph uses `""` when present. A term's code is its position in this set.
The builder already has that position from ranking, so it does not
need another lookup.

The builder [compresses](../core/src/store/layouts/dictionary/storage/build.rs#L106 "compress")
the dictionary in independent windows of up to
[65,536 terms](../core/src/store/layouts/dictionary/storage/mod.rs#L42 "DICT_CHUNK_ROWS").
Each [FSST window](../core/src/store/layouts/dictionary/windows.rs#L206 "compress_window")
trains its symbol table on its own terms. Term lengths are bit-packed
to fit the longest term, with at least one bit per length. Changing
the build budget or batch boundaries does not change the dictionary
bytes.

[`WindowBuilder`](../core/src/store/layouts/dictionary/windows.rs#L95) reads
each term's key as it takes the term and builds two more parts:

- The **type section map** counts the terms of each section and of its
  tail, the terms without a value. The writer puts it in the dictionary's
  descriptor ([file-format.md §5.2](file-format.md#52-the-type-section-map)).
- The **value columns** hold the values of booleans, integers, decimals,
  floats and doubles. A sixth column, `number`, holds the values of other
  datatypes' literals whose text spells a number. `datetime` holds the
  values of dateTimes, `date` the days of dates, and `tz_offset` the
  timezone of either. Each column that a term
  fills becomes a field of the dictionary child
  ([file-format.md §5.3](file-format.md#53-the-value-columns)). The
  `decimal` field uses the smallest precision and scale that fit the data.

A window's values go to the writer or the spill file with the window, so
the build holds them no longer than the window itself.

The [in-memory builder](#5-pipeline-a--sorted-in-memory) limits the
dictionary to [`i32::MAX` entries](../core/src/store/layouts/dictionary/storage/build.rs#L62 "from_sorted_column").
That limit does not apply to the file format or the external sorter.
[Engines using `Int32` codes](interfaces.md#1-rows-as-columns-without-arrow)
must check the dictionary length before converting.

---

## 8. Secondary indexes at build time

The builder stores each index table separately from the quad rows:
as an [`IndexComponent`](../core/src/store/indexes/components.rs#L120)
in memory or an auxiliary child in the file.

| Index | Children | Columns | Sorted by |
|---|---|---|---|
| `secondary-by-copy` | `index:posg`, `index:ospg` | `s`, `p`, `o`, `g`, `rid` | `(p, o, s, g)` and `(o, s, p, g)` |
| `secondary-by-reference` | `index:ref-o`, `index:ref-p` | `val`, `rid`; `g` under `Dictionary` | `val`, then `rid` |

Term columns use the layout's encoding — strings under `Default` and
`TypedObject` (a `TypedObject` object is recomposed to its full N-Triples term
for the index), `u64` codes under `Dictionary` — and `rid` is always the `u64`
position of the quad in the sorted primary rows
([`RowId`](../core/src/store/schema.rs#L78)).

**Row ids never wrap.** Both builders check the row count before an
id could overflow:

| Where | Check | Refusal |
|---|---|---|
| in-memory builds | the row count, before any id is assigned ([`check_indexed_rows`](../core/src/store/indexes/mod.rs#L161)) | `Serialization`: the store *would exceed* `u64::MAX` quads |
| the out-of-core merge | each row as the merge numbers it ([`next_row_id`](../core/src/store/indexes/mod.rs#L175)); a refused file build leaves no file | the same |

Opening a file whose index children record row ids of another width is
refused with a deserialization error that says to rebuild the store
([file-format.md §6](file-format.md#6-the-index-children)).

**In memory** ([`build_components`](../core/src/store/builders/mod.rs#L373)) each
family is a permutation of the complete sorted dataset: sort the row ids by the
family's comparator ([`CopyFamily::cmp_quads`](../core/src/store/indexes/copy.rs#L145),
or the code tuple under Dictionary), then gather the columns through that
permutation — the permutation itself is the `rid` column. The lead sort column
is stamped `IsSorted`.

**Out of core**, the same tables come off the spill-run mergers of
[§6](#6-pipeline-b--sorted-out-of-core), a chunk at a time.

Both pipelines sort each index globally and set `sorted: true`. Readers
rely on that order for binary search without checking the flag
([matching.md §8](matching.md#8-the-index-resolvers)).

---

## 9. Writing the container

Whatever produced the parts, one function writes them:
[`write_store`](../core/src/io/container/write.rs#L155). It installs the store's
own write strategy, [`RdfStoreWriteStrategy`](../core/src/io/container/write.rs#L58),
on a stock Vortex file write:

```mermaid
flowchart TD
    Q["Quad table: child 0"] --> I["Requested indexes"]
    I -->|Dictionary layout| W["Compressed term windows and value columns"]
    W --> B["Window bounds"]
    B --> P["Predicate counts, if present"]
    P --> R["Root inventory and sort flag"]
    I -->|String layouts| R
    R --> F["Footer and postscript"]
```

### Writing columns and children

The [quad table and indexes](../core/src/io/container/sources.rs#L168 "child_strategy")
use the same basic pipeline. Split the table into columns, collect
statistics in 8,192-row zones, select an encoding, combine chunks into
segments and compress them. This column-level encoding is separate
from the RDF term dictionary.

| Data | How the writer handles it |
|---|---|
| [String columns](../core/src/io/container/sources.rs#L395 "string_column_strategy") | Use Vortex's column strategy, targeting about 1 MiB per segment. |
| [Term codes and row ids](../core/src/io/container/sources.rs#L375 "id_column_strategy") | Target about 2 MiB for plain `u64` columns (262,144 rows) and 1 MiB for dictionary-encoded codes. |
| [Graph codes](../core/src/io/container/sources.rs#L412 "graph_column_aggregates") | Also record counts for up to 16 graphs per zone. With more graphs, record null rather than a partial list. |
| [RDF dictionary](../core/src/io/container/sources.rs#L448 "dict_child_strategy") | Write each FSST window as one leaf without recompressing it. It has no zone map: the terms are not in byte order, so byte bounds cannot guide a search. |
| [Value columns](../core/src/io/container/pieces.rs#L34 "PieceStrategy") | Write each run of values in a window as one compressed leaf and each run of nulls as one constant leaf, however many windows it spans. |
| [Window bounds](../core/src/io/container/sources.rs#L473 "dict_bounds_strategy") | Write each window's first and last term as one row of `dictionary:windows`, in a single leaf. A file-backed dictionary [reads them at open](file-format.md#54-how-it-is-stored). |
| Predicate counts | Write one chunk with one row per predicate, after the quad stream has finished counting. |

The integer strategy keeps zone boundaries even on constant columns.
It also avoids a fallback integer dictionary ordered by frequency,
because the probes need sorted values to stay in order.

**Memory and ordering.** The [budget](#61-the-memory-budget) limits
[compression concurrency](../core/src/store/builders/budget.rs#L245 "write_concurrency")
per column. A [gate](../core/src/io/container/gate.rs#L82 "gate")
allows at most [two root chunks](../core/src/io/container/gate.rs#L32 "ROOT_CHUNKS_AHEAD")
to wait for the quad table. Rewriting an existing store uses Vortex's
default concurrency.

The writer finishes the quad table before opening the next child.
Each child follows [inventory order](file-format.md#3-the-store-root-vortex-rdfstorev2),
so two mergers do not need their input files open at the same time.
Builders set `quads_sorted` to true. When writing an existing store,
[`into_stream`](../core/src/store/persist/serialize.rs#L27) takes that flag
from the subject column's sort stamp. Index descriptors use `sorted: true`.

[`built_stream_to_vortex_writer`](../core/src/io/write.rs#L31) accepts
either a builder's chunk stream or an existing store's parts as
[one chunk](../core/src/store/persist/serialize.rs#L27 "into_stream").
Both produce the same container format.

### Replacing a file

For regular files, [`PendingStore`](../core/src/io/pending.rs#L65) writes
beside the destination and renames the result into place. It never
truncates the file another reader might have mapped.

```mermaid
flowchart TD
    A["Check the destination"] --> B["Create a temporary file beside it"]
    B --> C["Write the complete store"]
    C -->|Success| D["Rename into place"]
    C -->|Write error| E["Remove the temporary file"]
    D -->|Rename error| E
    D -->|Success| F["New readers see the new store"]
    E --> G["Destination unchanged"]
```

- **Space and permissions:** the directory must be writable and have
  room for both files. An existing store must also be writable. The
  writer checks the path before reading input. For a replacement it
  creates a private temporary file (`0600` on Unix) and copies permission
  bits before writing. If that fails, the destination stays unchanged.
  New paths use normal creation permissions.
- **Links and metadata:** a symbolic link stays in place; its target is
  replaced. Other hard links still refer to the original file. Ownership,
  ACLs and extended attributes are not copied to the new file.
- **Open readers:** Unix readers keep their original mapping. On Windows,
  close all mappings before replacing the file.
- **Failed and dropped writes:** the rename happens in the poll that
  completes the write, so a write dropped before that, a cancelled build's
  say, leaves the old file as it was. An I/O error on the way, a full
  volume's say, names the path.
- **Failure limits:** rename is atomic, but the writer does not call
  `fsync`. A power loss can leave an incomplete file. A killed process
  can leave `<store>.write-<uuid>.tmp` behind, and its
  [spill directory](#finding-spill-files) if it had one.
- **Devices and pipes:** the writer sends bytes directly to character
  devices and pipes, without atomic replacement. It rejects other
  non-regular destinations.

---

## 10. Adopting a build in memory

[`from_built`](../core/src/store/construct.rs#L110) skips the file writer.
It [adopts](../core/src/store/construct.rs#L123 "adopt") the completed
arrays as a compressed in-memory store:

1. [Compress integer columns](../core/src/store/resident.rs#L79 "with_compressed_int_children")
   in both the base and indexes. Use `Constant` for a single value,
   `RunEnd` for sorted columns with few runs and bit packing otherwise.
   Preserve the sort stamps.
2. Wrap the base's compressed columns in `vortex.shared`. Probes can
   search the encoded data. A bulk read can decode a primitive buffer
   once and reuse it.
3. [Prepare probes](../core/src/store/probes.rs#L36 "warm") so queries
   do not need to walk the encoding tree for every lookup.

During compression, [`ZoneBuilder`](../core/src/zone_stats/quad_zones.rs#L295)
collects code bounds and graph counts per 8,192 rows. String columns
and the typed object's kind use the [file writer's aggregates](../core/src/zone_stats/quad_zones.rs#L223 "column_map_of").
Each map also provides [whole-column bounds](../core/src/zone_stats/zone_map.rs#L237 "column_bounds").
Queries use these statistics for [residual comparisons](matching.md#63-residual-column-filtering)
and [graph checks inside indexes](matching.md#62-secondary-index-routing).

The string layouts' term columns stay as the build cut them, uncompressed,
where a store loaded from its file or its bytes keeps the file's encodings.
That is memory spent on speed: a Default store built of 1M quads, a 96 MiB
N-Triples document, holds 154 MiB and looks a subject up 25 times as fast as
the same store loaded from its bytes, which holds 9 MiB. `from_bytes` of a
built store's `to_bytes` gives the smaller one.

Loading an existing file differs from building. `from_file_in_memory`
uses [`from_parts`](../core/src/store/construct.rs#L93) to keep supported
integer encodings and decode columns without a suitable probe. It
[reads zone maps](../core/src/zone_stats/quad_zones.rs#L142 "read") from
the file instead of computing them. See [opening files and bytes](file-format.md#8-reading-a-file)
for the differences between resident and mapped stores.

---

## 11. Writing a store back: serialization and export

Serialization produces a Vortex-RDF container. Export produces RDF
text for other tools. Both respect the view's row selection.

### 11.1 Serializing a store (`to_bytes`, `to_serializable_parts`)

For an unchanged mapped store, `to_bytes` copies the original file
bytes, including unknown optional children. It does not decode or
recompress the rows. Other stores are written from their parts.

[`to_serializable_parts`](../core/src/store/persist/serialize.rs#L88) decides what a view's
parts are:

| The view is… | Rows | Components | Dictionary | Predicate counts |
|---|---|---|---|---|
| unnarrowed | its base, as held | passed through; a file view lifts its index children | the store's own | the store's own; counted from its rows when it has none |
| narrowed (a `match_pattern` result) | its selected rows only | none — its rows are renumbered | the store's own | counted from its rows |

Only the Dictionary layout counts. Counting a view's rows
([`of_rows`](../core/src/store/predicate_counts.rs#L88)) sorts their
`(p, o)` pairs, and their `(p, s)` pairs too when the rows are out of
`(s, p, o, g)` order.

A store wanted with another index set is built again from its quads with
that set.

### 11.2 Back to RDF text

[`export_rdf`](../core/src/store/persist/export.rs#L28) powers the CLI's
`deserialize` command. For N-Triples and N-Quads it writes the stored
spellings directly into a buffer of lines, one chunk at a time.
Dictionary stores can reuse text from a recent row with the same code
in the same column. Other formats decode `oxrdf` terms and use the
`oxrdfio` serializer.

---

## 12. Build settings

| Setting | Where | Default | Effect |
|---|---|---|---|
| `--layout` / `layout` | CLI, Python, Java, JavaScript | `dictionary` | [Column layout](#7-columns-per-layout) |
| `--indexes` / `indexes` | CLI, Python, Java, JavaScript | none | [Index families to build](#8-secondary-indexes-at-build-time) |
| `VORTEX_RDF_SPILL_DIR` | environment | unset (caller base, else OS temp) | where spill runs live |
| `VORTEX_RDF_BUILD_MEMORY` | environment | `1G` | an out-of-core build's memory budget, read once as it starts ([§6.1](#61-the-memory-budget)): bytes, or `K`, `M`, `G`, `T`; never changes the file |

The sizes a build uses (`DEFAULT_CHUNK_ROWS`, `DICT_CHUNK_ROWS`, the row block and
the segment target) are constants, tabulated in [file-format.md §11](file-format.md#11-constants).

---

## 13. Source map

| Concern | File |
|---|---|
| `RawQuad`, text parsing, format names | [`core/src/common/quad.rs`](../core/src/common/quad.rs), [`terms.rs`](../core/src/common/terms.rs), [`formats.rs`](../core/src/common/formats.rs) |
| Builder contract, `BuiltArray`/`BuiltStream`, `build_struct_array`, `build_components` | [`core/src/store/builders/mod.rs`](../core/src/store/builders/mod.rs) |
| In-memory sort | [`core/src/store/builders/sorted_in_memory.rs`](../core/src/store/builders/sorted_in_memory.rs) |
| External merge sort, its spill runs and their merges, index spill mergers and their pull-based component source | [`core/src/store/builders/sorted_stream.rs`](../core/src/store/builders/sorted_stream.rs), [`interner.rs`](../core/src/store/builders/interner.rs), [`runs/mod.rs`](../core/src/store/builders/runs/mod.rs), [`runs/quads.rs`](../core/src/store/builders/runs/quads.rs), [`runs/entries.rs`](../core/src/store/builders/runs/entries.rs), [`stream_indexes.rs`](../core/src/store/builders/stream_indexes.rs), [`spill.rs`](../core/src/store/builders/spill.rs) |
| Per-predicate counts, the out-of-core tally and its pair runs | [`core/src/store/predicate_counts.rs`](../core/src/store/predicate_counts.rs), [`builders/predicate_tally.rs`](../core/src/store/builders/predicate_tally.rs), [`runs/pairs.rs`](../core/src/store/builders/runs/pairs.rs) |
| The build's memory budget, its batches of terms, their merge and the runs' rewrite, the string layouts' block store | [`core/src/store/builders/budget.rs`](../core/src/store/builders/budget.rs), [`batches/mod.rs`](../core/src/store/builders/batches/mod.rs), [`batches/term_merge.rs`](../core/src/store/builders/batches/term_merge.rs), [`batches/rewrite.rs`](../core/src/store/builders/batches/rewrite.rs), [`batches/blocks.rs`](../core/src/store/builders/batches/blocks.rs) |
| Layout columns | [`core/src/store/layouts/default.rs`](../core/src/store/layouts/default.rs), [`typed_object.rs`](../core/src/store/layouts/typed_object.rs), [`dictionary/codec/mod.rs`](../core/src/store/layouts/dictionary/codec/mod.rs) |
| Dictionary construction, interning, the term order and its sort, windows trained and built from sorted terms, the value columns, spilled windows, the block store's FSST training sample | [`core/src/store/layouts/dictionary/ingest.rs`](../core/src/store/layouts/dictionary/ingest.rs), [`order/key.rs`](../core/src/store/layouts/dictionary/order/key.rs), [`order/sort.rs`](../core/src/store/layouts/dictionary/order/sort.rs), [`storage/build.rs`](../core/src/store/layouts/dictionary/storage/build.rs), [`sample.rs`](../core/src/store/layouts/dictionary/sample.rs), [`windows.rs`](../core/src/store/layouts/dictionary/windows.rs), [`values.rs`](../core/src/store/layouts/dictionary/values.rs), [`spilled.rs`](../core/src/store/layouts/dictionary/spilled.rs) |
| Index children | [`core/src/store/indexes/copy.rs`](../core/src/store/indexes/copy.rs), [`reference.rs`](../core/src/store/indexes/reference.rs), [`components.rs`](../core/src/store/indexes/components.rs) |
| Write driver and entry points, a store file's atomic replacement at its path | [`core/src/io/write.rs`](../core/src/io/write.rs), [`write/file.rs`](../core/src/io/write/file.rs), [`pending.rs`](../core/src/io/pending.rs) |
| Container write strategy, component sources, the root gate, wire metadata | [`core/src/io/container/write.rs`](../core/src/io/container/write.rs), [`sources.rs`](../core/src/io/container/sources.rs), [`gate.rs`](../core/src/io/container/gate.rs), [`wire.rs`](../core/src/io/container/wire.rs) |
| In-memory adoption, compressed-resident form | [`core/src/store/construct.rs`](../core/src/store/construct.rs), [`resident.rs`](../core/src/store/resident.rs), [`probes.rs`](../core/src/store/probes.rs) |
| Serialization of a store's parts | [`core/src/store/persist/serialize.rs`](../core/src/store/persist/serialize.rs) |
| Export to RDF text | [`core/src/store/persist/export.rs`](../core/src/store/persist/export.rs) |
| Bindings | [`cli/src/main.rs`](../cli/src/main.rs), [`python/src/serialize.rs`](../python/src/serialize.rs), [`java/src/serialize.rs`](../java/src/serialize.rs), [`js/src/store.rs`](../js/src/store.rs), [`js/src/ingest.rs`](../js/src/ingest.rs), [`js/src/options.rs`](../js/src/options.rs) |
