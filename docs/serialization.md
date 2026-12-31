# How a store is built and written

This document traces what runs when RDF quads become a `VortexRdfStore` or a
`.vortex` file: the ingest currency, the two sorting pipelines, how each column
layout and secondary index takes shape, and how the parts are assembled into the
native container. What the resulting file looks like on disk is the subject of
[file-format.md](file-format.md); how a store is queried is
[matching.md](matching.md).

---

## 1. What a build produces

Every build path — whichever binding it starts from and whichever pipeline it
runs — ends in the same parts, and every destination consumes exactly those
parts:

```mermaid
flowchart LR
    A["RDF text<br/>or RDF/JS quads"] --> B["RawQuad stream<br/>(terms in N-Triples spelling)"]
    B --> C["sorted builder<br/>(one global (s, p, o, g) sort)"]
    C --> D["primary quad rows<br/>one struct per chunk"]
    C --> E["index components<br/>one sorted table per family"]
    C --> F["term dictionary<br/>(Dictionary layout only)"]
    C --> K["predicate counts<br/>(Dictionary layout only)"]
    D --> G{"destination"}
    E --> G
    F --> G
    K --> G
    G -- "from_built" --> H["in-memory VortexRdfStore"]
    G -- "write_store" --> I[".vortex file, or the same<br/>bytes from to_bytes"]
```

| Part | In memory | In a file |
|---|---|---|
| Primary quad rows | one `StructArray` in the store's compressed-resident form ([§10](#10-adopting-a-build-in-memory)) | the transparent `quad-source` child of the store root |
| Index components | `IndexComponent`s held beside the base | one auxiliary child per family (`index:posg`, `index:ref-o`, …) |
| Term dictionary | a `TermDictionary` inside the resolved layout: the terms, their type section map and the valued terms' values | the required `dictionary` child, its type section map in its descriptor, and its window bounds in `dictionary:windows` ([file-format.md §5](file-format.md#5-the-dictionary-child)) |
| Predicate counts | `PredicateStats` beside the base, shared by every view | the optional `stats:predicates` child, last ([file-format.md §3.2](file-format.md#32-the-predicate-counts)) |

A builder hands these back in one of two shapes
([`BuiltArray`](../core/src/store/builders/mod.rs#L132) and the crate-private
[`BuiltStream`](../core/src/store/builders/mod.rs#L151)):

- **`BuiltArray`** — everything materialized: the quad array, the components,
  the dictionary, the predicate counts. What `VortexRdfStore::from_built`
  adopts.
- **`BuiltStream`** — the schema dtype, a *lazy* stream of primary chunks, the
  components as writable sources, the dictionary, the predicate counts (an
  out-of-core build's ready once its chunk stream has been read), and the
  `quads_sorted` provenance the writer records. What the container writer drives.

---

## 2. Entry points

| Surface | Call | Pipeline | Produces |
|---|---|---|---|
| CLI | `vortex-rdf-cli serialize -i in.ttl -o out.vortex [--layout <default\|typed-object\|dictionary>] [--indexes secondary-by-copy] [--indexes secondary-by-reference] [-f <format>]` (`--layout` defaults to `dictionary`; [`SerializeArgs`](../cli/src/main.rs#L33)) | out-of-core | file |
| Rust | [`io::quads_stream_to_vortex_file`](../core/src/io/write/file.rs#L100) / [`quads_stream_to_vortex_writer`](../core/src/io/write/file.rs#L40) | out-of-core | file / any `VortexWrite` |
| Rust | [`VortexRdfStore::from_quads`](../core/src/store/construct.rs#L68), or [`SortedStreamBuilder::build_vortex_array`](../core/src/store/builders/sorted_stream.rs#L78) / [`SortedInMemoryBuilder::build_vortex_array`](../core/src/store/builders/sorted_in_memory.rs#L33) then [`VortexRdfStore::from_built`](../core/src/store/construct.rs#L114) to name the builder | either | in-memory store |
| Rust | [`VortexRdfStore::to_bytes`](../core/src/store/persist/serialize.rs#L122) | — (re-serializes a store; one opened from a file and left untouched copies the file) | bytes |
| Rust | [`VortexRdfStore::from_file_in_memory`](../core/src/store/persist/open/file.rs#L84) | — (reads a `.vortex` file whole, then adopts it in memory) | in-memory store |
| Python | `serialize_rdf(input_path, output_path, *, format=None, layout="dictionary", indexes=[])` ([`serialize_rdf`](../python/src/serialize.rs#L41)) | out-of-core | file |
| Python | `VortexRdfStore.from_rdf(data, format, *, layout="dictionary", indexes=[])` ([`from_rdf`](../python/src/serialize.rs#L105)) | out-of-core | in-memory store |
| Python | `VortexRdfStore(path, in_memory=True)` | — (calls `from_file_in_memory`) | in-memory store |
| Python | `store.to_bytes()` / `VortexRdfStore.from_bytes(data)` | — | bytes |
| Java | `VortexRdfStore.serializeRdf(input, output, indexes)`, or `serializeRdf(input, output, format, layout, indexes, cancel)` ([`serialize_rdf`](../java/src/serialize.rs#L32)) | out-of-core | file |
| Java | `VortexRdfStore.fromRdf(data, format, indexes)`, or `fromRdf(data, format, layout, indexes, cancel)` ([`from_rdf`](../java/src/serialize.rs#L72)) | out-of-core | in-memory store |
| JavaScript | `VortexRdfStore.fromQuads(quads \| Stream<Quad>, {layout, indexes})`, `fromString(text, format, options)` ([`fromString`](../js/src/store.rs#L167-L168)), `serializeRdf(text, format, options)` ([`serializeRdf`](../js/src/lib.rs#L39-L40)) | in memory (the only pipeline compiled to wasm) | in-memory store / bytes |
| JavaScript | `store.toBytes()` / `VortexRdfStore.fromBytes(bytes)`; `deserializeRdf(bytes, format)` ([`deserializeRdf`](../js/src/lib.rs#L53-L54)) writes RDF text back | — | bytes |

Every surface defaults to the `dictionary` layout (the CLI's `--layout`,
Python's `layout=`, Java's short `serializeRdf` and `fromRdf`, and the JavaScript `BuildOptions`
([`options.rs`](../js/src/options.rs#L21 "LayoutStrategy::Dictionary"))) and spells layouts and indexes with
the same kebab-case names, which `LayoutStrategy`/`IndexType` parse and print.

---

## 3. The ingest currency: `RawQuad`

Every builder consumes one thing: a stream of
[`RawQuad`](../core/src/common/quad.rs#L116)s, four owned strings in the exact
form the columns store.

| Field | Spelling | Example |
|---|---|---|
| `s` | `<iri>` or `_:id` | `<http://example.org/alice>` |
| `p` | `<iri>` | `<http://xmlns.com/foaf/0.1/name>` |
| `o` | `<iri>`, `_:id`, `"lit"`, `"lit"@lang`, `"lit"^^<dt>` | `"Alice"` |
| `g` | `<iri>`, `_:id`, or **`""` for the default graph** | `""` |

`RawQuad`'s ordering is lexicographic over the four strings, `s` first — this
is the `(s, p, o, g)` order a string layout's build sorts by. A Dictionary
build compares terms in the dictionary's order instead, by type and then by
value ([file-format.md §5.1](file-format.md#51-the-order)), and sorts its
rows as the codes that rank the terms in it. IRIs are spelled directly;
literals go through `oxrdf`'s `Display`, which escapes them.

Where the stream comes from:

- **RDF text** — [`parse_quads_from_reader`](../core/src/common/terms.rs#L359)
  drives an `oxrdfio` parser and converts each parsed quad on the spot, so no
  second copy of the terms outlives the conversion. Formats: N-Triples,
  N-Quads, Turtle, TriG, N3, RDF/XML, JSON-LD — named through
  [`format_from_name`](../core/src/common/formats.rs#L43) (`"nt"`, `"ttl"`,
  `"xml"`, …) or detected from the file extension.
- **RDF/JS quads** ([`ingest.rs`](../js/src/ingest.rs)) — an array is packed
  host-side into one length-prefixed buffer per 65,536 quads and decoded inside
  wasm; an RDF/JS `Stream<Quad>` is drained through its `data`/`end`/`error`
  events into a channel. Under the Dictionary layout an array goes straight
  into the interning sink ([§5](#5-pipeline-a--sorted-in-memory)), so no
  per-quad strings accumulate: each term is spelled into one buffer the sink
  reuses and copied out only the first time it is seen. Both shapes build each term through the same
  validated constructors ([`terms.rs`](../js/src/terms.rs)), so they accept
  and reject the same quads.

**A built store holds each quad once and each term once, in canonical form.**
Every source above reaches the builders through `oxrdf` values, which render
one spelling per RDF term — `"x"^^xsd:string` and `"x"` are the same
`RawQuad` string, a `\u` escape is resolved, a language tag is lower-cased
(`@EN` becomes `@en`) — so interning a spelling interns the term. Both
pipelines then drop repeated quads straight after sorting, before any row id
or index child is derived, so the rows and every index describe the same
deduplicated dataset (an RDF dataset is a set: a quad is in it or is not).
Builders do not parse a term again, so a build's input must come from
one of the canonical sources: `RawQuad::from_quad` (an `oxrdf` quad), the
parser, or [`RawQuad::canonical`](../core/src/common/quad.rs#L141), which
turns four strings into a `RawQuad` and rejects what is no quad (a literal
subject, a malformed IRI). A `RawQuad` written by hand in some other spelling
of the same terms is a different quad.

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

## 4. Sorting is not a knob

Both pipelines put the rows in global `(s, p, o, g)` order, the terms
compared in the order the layout's readers search them: the spellings' byte
order under a string layout, the dictionary's under `Dictionary`
([§3](#3-the-ingest-currency-rawquad)). Which pipeline runs
is a property of the target
([`builders/mod.rs`](../core/src/store/builders/mod.rs#L11 "Which pipeline runs")):

| Target | Builder | Holds |
|---|---|---|
| Anywhere with a filesystem (Rust, CLI, Python, Java) | `SortedStreamBuilder` — external merge sort | its memory budget, 1 GiB by default ([§6.1](#61-the-memory-budget)): a batch of the distinct terms and its buffers, the quads spilled as runs of term ids on disk, and past one batch the terms too |
| `wasm32-unknown-unknown` (JavaScript) | `SortedInMemoryBuilder` — one in-memory sort; the only builder compiled there | the whole dataset |

The order is what the read side is written against: the `s` column carries the
`IsSorted` stamp, which the store trusts as the witness of the whole
`(s, p, o, g)` order ([matching.md §6.1](matching.md#61-prefix-probe)); the
index children are globally sorted, which is what makes them binary-searchable;
and the file's root metadata records `quads_sorted` so a reader can restore the
stamp on rows it materializes. The sort is also where repeated quads are
dropped ([§3](#3-the-ingest-currency-rawquad)): equal quads are adjacent in
the order, and each distinct quad leaves it once.

---

## 5. Pipeline A — sorted in memory

[`SortedInMemoryBuilder`](../core/src/store/builders/sorted_in_memory.rs)
holds everything and sorts once. It has two shapes, because the Dictionary
layout can do better than sorting strings.

```mermaid
flowchart TD
    S["RawQuad stream"] --> L{"layout?"}

    L -- "Default / TypedObject" --> A1["collect every RawQuad in memory"]
    A1 --> A2["sort_unstable, dedup — (s, p, o, g) string order"]
    A2 --> A3["build_struct_array(quads, layout, s_sorted = true)<br/>one struct, s stamped IsSorted"]
    A2 --> A4["build_components<br/>each requested family sorted over the whole dataset"]

    L -- "Dictionary" --> B1["InterningQuadBuilder::push per quad:<br/>intern 4 terms → provisional codes, keep four u64 codes"]
    B1 --> B2["finish: sort the distinct terms by type, then value,<br/>rank_of[provisional] = sorted position"]
    B2 --> B3["freeze the sorted column → TermDictionary<br/>(FSST-compressed in 65,536-term windows,<br/>the valued terms' values beside them)"]
    B2 --> B4["remap every quad's codes to ranks,<br/>sort the 32-byte rows, drop repeats"]
    B4 --> B5["build_array(codes): four u64 columns,<br/>s stamped IsSorted"]
    B4 --> B6["build the index components<br/>from the ranked code rows"]
    B4 --> B7["count each predicate's quads,<br/>distinct subjects and objects"]

    A3 --> R["BuiltArray"]
    A4 --> R
    B3 --> R
    B5 --> R
    B6 --> R
    B7 --> R
```

**String layouts.** The stream is drained into a `Vec<RawQuad>`, sorted, stripped
of its adjacent repeats, and built into one struct of primary columns through
[`build_struct_array`](../core/src/store/builders/mod.rs#L347); the requested
index families are sorted over that same vector ([§8](#8-secondary-indexes-at-build-time)).

**Dictionary layout.** Terms are interned as they arrive
([`InterningQuadBuilder`](../core/src/store/layouts/dictionary/ingest.rs#L199)):
each distinct term is held once (a `Box<str>`-keyed map under hashbrown's
default hasher, seeded per map, so input crafted to collide under one fixed
hash cannot make the ingest quadratic), and each quad is kept as four
provisional `u64` codes. `finish` sorts the distinct terms into the
dictionary's order, by type and then by value
([file-format.md §5.1](file-format.md#51-the-order)), freezes them
into the dictionary, replaces every provisional code by its term's sorted rank —
which *is* the dictionary code — and sorts the coded rows. A term's place in
the order is read off its spelling once, into a 32-byte key kept beside it
([`SortKey`](../core/src/store/layouts/dictionary/order/sort.rs#L31)): the
sort groups the terms by section, puts the sections in order and sorts each
on its keys, reading the spellings only where two keys tie
([`sort_positions`](../core/src/store/layouts/dictionary/order/sort.rs#L152)).
Because a code is its term's rank in that order, sorting `[u64; 4]` rows
sorts the quads by their terms in it, so the sort moves 32-byte rows instead
of four-string structs;
equal rows are then adjacent and the repeats are dropped, since equal codes are
equal terms. The predicate counts come from the same sorted rows
([`of_sorted_codes`](../core/src/store/predicate_counts.rs#L55)): a
predicate's quads and its distinct subjects, a new `(s, p)` pair starting
each, as the rows pass in order, and its distinct objects from its `(p, o)`
pairs, sorted and stripped of repeats apart. The string layouts count
nothing.
[`DictionaryQuadSink`](../core/src/store/layouts/dictionary/ingest.rs#L129) is
the push-based form of the same ingest, for callers that produce quads one at a
time (the wasm array path). Its `push_quad` takes a borrowed `oxrdf` quad and
spells each term into one buffer it reuses, so a term already interned is
looked up without a copy and only a new term is copied in.

---

## 6. Pipeline B — sorted out of core

[`SortedStreamBuilder`](../core/src/store/builders/sorted_stream.rs#L75) is an
external merge sort over term ids that keeps its working memory within a
budget ([§6.1](#61-the-memory-budget)), 1 GiB unless `VORTEX_RDF_BUILD_MEMORY`
says otherwise. The spill holds each quad once, as 16 bytes. The dataset's
distinct terms are held in memory while they fit the budget's term share;
past it they close in *batches*, sorted and spilled, and the build merges the
batches back on disk. No cap binds a build's distinct terms short of its
disk.

```mermaid
flowchart TD
    subgraph P1 ["Phase 1 — ingest into sorted runs of term ids, in batches"]
        I0["intern each term: a u32 id in its batch, the term held once"] --> I1["buffer up to 1,048,576 quads as four ids"]
        I1 --> I2{"buffer full?"}
        I2 -- "no" --> B0{"the batch's terms at the term share?"}
        I2 -- "yes" --> I3["sort it in the terms' order, drop repeats,<br/>spill it as quads_run_N.bin (16 bytes a quad)"]
        I3 --> B0
        B0 -- "yes" --> B1["close the batch: spill its buffer as a run,<br/>write its terms in the build's term order (terms_N.bin) and each id's rank (rank_of_N.bin),<br/>clear the interner"]
        B1 --> I0
        B0 -- "no" --> I0
    end
    P1 --> Q0{"a batch closed?"}
    Q0 -- "no" --> F["freeze one batch: rank the terms in the build's term order (id → rank);<br/>Dictionary layout: the ranked terms become the TermDictionary's windows;<br/>an unspilled buffer is sorted by rank"]
    Q0 -- "yes" --> FB["freeze the batches: merge their term files into global ranks (granks.bin),<br/>the terms written as spilled dictionary windows (Dictionary)<br/>or as a block store (string layouts);<br/>rewrite each batch's runs in global ranks (quads_ranked_N.bin)"]
    F --> PM["more than 128 runs: pre-merge the oldest<br/>into runs of ranks until 128 remain"]
    FB --> PM
    PM --> Q{"indexes requested?"}
    Q -- "no" --> E1["lazy emission: a K-way merge of the runs, read as ranks;<br/>each poll pulls ≤ 100,000 quads and builds one chunk"]
    Q -- "yes" --> E2["merge_feeding_indexes: a first merge to the end,<br/>assign row ids, spill (ranks, row offset) runs per family;<br/>past 128 runs, pre-merge a family's oldest"]
    E2 --> E3["primary chunks off a second merge of the same runs,<br/>then each family's merger streams its child"]
```

**Phase 1 — runs.** Every term is interned as it arrives, under every layout
([`TermInterner`](../core/src/store/builders/interner.rs#L94)): each distinct
term is held once under a provisional `u32` id, in arrival order, and a quad is
kept as its four ids. The buffer holds up to
[`DEFAULT_RUN_ROWS`](../core/src/store/builders/mod.rs#L60) (1,048,576) quads,
16 bytes each; a buffer that would overflow is sorted in its terms' order,
deduplicated and spilled as one run
([`QuadSpiller`](../core/src/store/builders/runs/quads.rs#L49)). Where its terms
repeat (at most one distinct term for two quads), the buffer's distinct terms
are compared once, to rank them among themselves, and the quads sort in place
as tuples of those ranks; otherwise they are compared term by term, a role's
terms read only where the roles before it tie (an equal id is an equal term,
never read). A dataset that fits in a single buffer and a single batch never
touches the filesystem: the buffer *is* the run, kept unsorted until the
freeze has ranked every term, then sorted as rank tuples, integers alone
compared.

**The term order.** Every sort and merge of this pipeline compares terms in
one order, the one the layout's readers search
([`TermOrder`](../core/src/store/builders/interner.rs#L29)): the spellings'
byte order under a string layout, the dictionary's order, by type and then by
value, under the Dictionary layout
([file-format.md §5.1](file-format.md#51-the-order)). In the dictionary's
order the interner reads each term's sort key as the term arrives and keeps
it beside the term, 32 bytes
([`SortKey`](../core/src/store/layouts/dictionary/order/sort.rs#L31)), so a
comparison reads two keys, and the spellings only where the keys tie; a sort
of many terms groups them by section first, as the in-memory pipeline's does
([§5](#5-pipeline-a--sorted-in-memory)).

**Batches.** The distinct terms are what this pipeline holds of the dataset:
the interner holds one batch of them at a time, within the budget's term
share. It keeps a running estimate of what its terms cost at their peak
([`cost`](../core/src/store/builders/interner.rs#L231)): each term's heap block
(its bytes and the allocator's header, in 16-byte steps, at least 32), the id
vector and the hash table at their capacities with the copies their next
growth holds beside them, the spiller's sort scratch (8 bytes an id) and what
the freeze takes (24 bytes a term); under the Dictionary layout also the sort
keys, counted as the id vector is, and what their sort takes (8 bytes a
term). The batch closes after a quad that brings
the estimate to the term share, or once its ids near `u32::MAX`
([`batch_full`](../core/src/store/builders/batches/mod.rs#L50)). Closing it
([`Batches::close`](../core/src/store/builders/batches/mod.rs#L171)) spills its
buffer as a run, full or not, so every run's ids come from one batch; writes
its terms in the build's term order (`terms_N.bin`) and each id's rank among
them (`rank_of_N.bin`); under the string layouts, folds its terms into the
sample the block store's symbol table is trained on (below); and clears the
interner for the next batch, whose ids start again from 0
([`clear`](../core/src/store/builders/interner.rs#L250)). Its allocations are
kept, shrunk to the terms the batch held: the growth that takes a batch past
the share can leave allocations that cost the share by themselves, which
would close a batch at every quad after it. A term larger than the whole term
share is not refused: the quad that brings it closes its batch, and the next
quad opens another. A term past 4 GiB is a `Serialization` error, a spilled
term's length being a `u32`. A build that closes no batch, as every build
whose terms fit the term share, holds its terms until the freeze, as below.

**Freeze, one batch.** The interner's
[`finish`](../core/src/store/builders/interner.rs#L200) sorts the terms once, in
the build's term order, and maps each id to its term's rank. A rank keeps its
term's order — the dictionary's under the Dictionary layout, whose codes the
ranks are, that of `RawQuad`'s derived `Ord` under a string layout — so a run
sorted by its terms is sorted by rank tuple once its ids are read as ranks: no
spilled run is sorted again. The in-memory run of a build that spilled nothing
is sorted here, its ids replaced by their ranks
([`SpilledQuads::ranked`](../core/src/store/builders/runs/quads.rs#L239)), so its
sort compares integers where a spilled run's compares terms. Under the
Dictionary layout the ranked terms stream into the term dictionary's windows
([`WindowBuilder`](../core/src/store/layouts/dictionary/windows.rs#L95)), a
rank's code its position, each term copied into its window and freed as the
windows fill, so the terms are never held twice. The builder reads each
term's key as it takes the term: it counts the term into the type section
map and keeps a valued term's value for the window's value columns
([§7](#7-columns-per-layout)). The string layouts keep the
sorted terms to spell the ranks back from. From here on a rank is a `u64` in memory, and the freeze fixes how many
bytes every spill record that stores one gives it
([`RankWidth`](../core/src/store/builders/runs/mod.rs#L101)): four while every
rank fits a `u32` (at most 2^32 terms), eight past that. The index families'
entries hold their ranks at that width in memory too
([`EntryRank`](../core/src/store/builders/runs/entries.rs#L30)), so their
buffers cost what four-byte ranks always did.

**Freeze, several batches.** A build that closed a batch closes its last one
too, then merges the batches' term files
([`merge_terms`](../core/src/store/builders/batches/term_merge.rs#L519)): a
K-way merge in the build's term order (in the dictionary's order a term's
sort key is read as its record is) gives each distinct term the next global
rank, a `u64` from 0, and records it for every batch the term was in, in `granks.bin`
(a region per batch, 8 bytes per term of the batch, filled in order); a term
in several batches gets one rank. As they are ranked, the terms stream on:
under the Dictionary layout into the dictionary's windows, each spilled with
its valued terms' values to
`dict_windows.bin` ([`SpilledDictionary`](../core/src/store/layouts/dictionary/spilled.rs#L117))
and streamed back to the writer one at a time; under the string layouts into
a block store (below). The count of distinct terms is then known, and with it
the rank width. Each batch's runs are rewritten in global ranks at that width
([`rewrite_batch`](../core/src/store/builders/batches/rewrite.rs#L37)), an id
mapped through its batch's `rank_of` and region of `granks.bin` (12 bytes a
term of that batch, held for its rewrite alone), the original runs and the
batch's `rank_of_N.bin` deleted as it ends; the term files are deleted once
the term merge has read them, and `granks.bin` once every batch is
rewritten. Global ranks keep the terms' order, as a batch's own ranks
do, so a rewritten run stays sorted, and a quad in two batches becomes two
equal records, which the merge keeps once. A build of more batches than the
fan-in pre-merges their term files first, as it does runs. After the freeze
no per-term structure is held in memory: the merges read rank records, and a
Dictionary-layout code is its rank. The dictionary's bytes are the ones a
single batch would have built: its windows hold the same terms, each
window's symbol table is trained on its own terms, and its value columns
hold the same values ([§7](#7-columns-per-layout)).

**The block store.** The string layouts write terms, not codes, so a
string-layout build spells every rank of every row back into its term as it
writes: the quad table's columns and its index children's. One batch keeps
its sorted terms in memory for that; a build of several writes them to a
block store instead ([`BlockStore`](../core/src/store/builders/batches/blocks.rs#L148)):
the terms in rank order, 64 to a block (rank *r* in block *r* / 64), each
block an FSST array compressed with one symbol table, so a term decodes
without its neighbours, and an index of where each block starts. The table
is trained on a sample of the terms
([`TermSample`](../core/src/store/layouts/dictionary/sample.rs#L121)): the
distinct terms of least [`stable_hash`](../core/src/store/layouts/dictionary/sample.rs#L42),
up to 65,536 terms and 16 MiB of them, a set the batches draw identically
however they split the terms, so the store's bytes do not depend on the
build's budget. The files are read with seeks, not mapped (mapped pages
would count in the build's resident memory), through one cache of 8 MiB, and a chunk's ranks are
spelled in rank order, so each block a chunk touches is read once for it:
the subjects' blocks in order, the predicates' and graphs' from a few cached
blocks, the objects' at random. A build whose block store outgrows the
machine's page cache therefore reads its objects' terms at random from disk,
which no cache removes: such a build belongs in the Dictionary layout, which
writes codes and looks no term up.

**Phase 2 — merge.** A binary heap holds the head of every run, its ids read
as ranks (a lone run is read straight through); popping it yields the globally
next quad in `(s, p, o, g)` order. The quads come out *distinct*: a run drops
its repeats as it is sorted, and equal quads are adjacent in the merged order,
so the merge skips any quad equal to the one it emitted last, and a quad that
arrives more than once, in one run or in several, is emitted once. Row ids are
assigned after this, so the index families' records, spilled and merged the
same way, are unique because their row ids are: none equals the one before
it.

**Fan-in.** A merge reads at most
[`DEFAULT_FAN_IN`](../core/src/store/builders/mod.rs#L68) (128) runs at once,
so a build holds at most 128 runs open for reading, whatever its size, well
under the common open-file limits. A build that spilled more pre-merges first
([`pre_merge`](../core/src/store/builders/runs/mod.rs#L386)): each pass merges
the oldest runs into one, 128 or just enough to leave 128, and deletes them.
The quad runs pass right after the freeze
([`SpilledQuads::ranked`](../core/src/store/builders/runs/quads.rs#L239)), into
runs of ranks at the build's width, so the merges then read id runs and rank
runs side by side; each index family's runs pass once the first merge has
ended, into runs that hold each row id whole, as a merged run may span more
rows than a `u32` offset reaches; a build of more than 128 batches passes its
term files the same way before the term merge. A merge yields its quads,
entries or terms sorted and each once, so the passes change nothing the build
writes. A build of up to 128 runs (about 134 million quads at the default run
size) pays nothing; one of 128² runs (about 17 billion quads) passes over its
quads once more.

**Phase 3 — emission.** Without indexes the merge is lazy
([`build_chunk_stream`](../core/src/store/builders/sorted_stream.rs#L331)):
every poll pulls up to a chunk's worth of quads off the heap and builds one
struct, their ranks spelled as dictionary codes
([`build_code_chunk`](../core/src/store/layouts/dictionary/codec/mod.rs#L125)) or,
under the string layouts, as their terms again, from the sorted terms or the
block store
([`build_struct_array`](../core/src/store/builders/mod.rs#L347)). With indexes a
first merge runs to completion
([`merge_feeding_indexes`](../core/src/store/builders/stream_indexes.rs#L165)):
row ids are only known as the merge assigns them, and an index child is a
*globally* sorted table over those ids, so it needs a second external sort.
Each merged quad's ranks are pushed into one spiller per requested family
([`EntrySpiller`](../core/src/store/builders/runs/entries.rs#L170)), each spilling its
own sorted runs:

| Family | Spilled entry | Run files |
|---|---|---|
| `index:ref-o` / `index:ref-p` | `(value rank, row id, graph rank)` | `idx_o_run_N.bin`, `idx_p_run_N.bin` |
| `index:posg` / `index:ospg` | `(four ranks in the family's key order, row id)` | `idx_posg_run_N.bin`, `idx_ospg_run_N.bin` |

The primary chunks then come off a second merge of the same quad runs, and
each family's merger streams its child's chunks in global order through a
pull-based component source, the ranks spelled as the layout's terms as each
chunk is built — no index is ever materialized whole, and the quads are never
written a second time. A family's merger opens at its child's first pull, and
the writer writes the children one at a time after the quad table, so no two
merges read at once.

**Predicate counts.** A Dictionary build counts each predicate as its
primary chunks pass ([`ChunkTally`](../core/src/store/builders/predicate_tally.rs#L27)):
the merge they come off yields every quad once, in `(s, p, o, g)` order, so
a predicate's quads count as they pass and its distinct subjects as its
`(s, p)` pair changes, the pair carried from one chunk to the next. Its
distinct objects are its distinct `(p, o)` pairs, which that order
scatters: each quad's pair is buffered, and a full buffer is sorted and
stripped of its repeats, then spilled as a run (`pairs_run_N.bin`) only
when that left it more than half full
([`PairSpiller`](../core/src/store/builders/runs/pairs.rs#L19)), so pairs
that repeat, as `rdf:type`'s objects do, mostly stay in memory. The writer
opens the counts child last ([§9](#9-writing-the-container)), after the
quad table has taken every chunk: the pair runs then merge, those past 128
pre-merged first, each distinct pair once, and a predicate's objects number
as its pairs do.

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
| `dict_windows.bin` | none | the dictionary's FSST windows, each in Vortex's array serialization, then the values of its valued terms, a column after another: a byte a boolean, 8 an `int`, 16 a `decimal` (units of 10^-18), 4 a `float`, 8 a `double` or a `number` |
| `term_blocks.bin` | none | blocks of 64 terms: their count `u32`, offsets `u32` (one more than the terms), the FSST codes |
| `term_blocks_index.bin` | none | where each block starts, then where the last ends: `u64` |

A run holds at most `DEFAULT_RUN_ROWS` entries numbered consecutively (one per
quad, in row order), so a row offset from the run's first row id fits a `u32`.
The spill peaks at the end of the first merge, when the quad runs and every
index run exist at once: 16 bytes a quad, plus 24 for the reference index and
40 for the copy index (32, 40 and 72 with eight-byte ranks; plus 8 bytes a
run).
A Dictionary build's pair runs join them as the primary chunks pass: at
most 8 bytes a quad (16 with eight-byte ranks), less as pairs repeat, so its
spill peaks once the last chunk has passed.
A build of more than 128 runs adds to that: a pre-merge pass keeps its new run
beside its inputs until it ends, up to 128 runs' worth, and a pre-merged run
holds a quad in 32 bytes with eight-byte ranks and an entry in 4 bytes more,
its row id whole. A build of several batches adds its terms, counted once
per batch a term is in (a predicate in every batch, once in each): its term
files, the term's bytes and 4 more, until the term merge ends; 12 bytes in
`rank_of_N.bin` and `granks.bin`, until the batch's runs are rewritten; the
spilled dictionary or the block store, each term once, FSST-compressed (the
block store with 4 bytes a term and 16 a block beside them); and, while a
batch is rewritten, its runs twice. A record cut off partway, a term file out of the build's term order, or an
id or rank past its table, is a `Deserialization` error.

A build makes its run directory with its first quad run
([`make_run_dir`](../core/src/store/builders/spill.rs#L152)), which every other
file it spills follows. One whose quads fit a run and whose terms fit a batch
leaves the disk alone, and needs no writable place; one that has none fails
only once it spills. A build that writes a file names the directory after
that file (where the links at its path end), `.<file name>.spill-<uuid>`
(`.out.vortex.spill-<uuid>` for `out.vortex`), by default a hidden sibling of
the store, so a directory a crash left behind says which output it belonged
to; a build with no output path (an in-memory store, or
[`quads_stream_to_vortex_writer`](../core/src/io/write/file.rs#L40) into a caller's
writer), or one whose file name would make the directory's name longer than
255 bytes, uses `.vortex-rdf.spill-<uuid>`. The directory goes when the build
ends, however it ends ([`RunsRemoval`](../core/src/store/builders/spill.rs#L165)):
Vortex's file writer reads the runs on a task of its own, which a write that
fails or is dropped can leave running for a moment, and the removal does not
wait for it. The parent directory is resolved in
this order ([`TempRunsGuard::new`](../core/src/store/builders/spill.rs#L117)):
the `VORTEX_RDF_SPILL_DIR` environment variable, a caller-supplied base (a
serialization to a file,
[`quads_stream_to_vortex_file`](../core/src/io/write/file.rs#L100) and so the CLI,
Python's `serialize_rdf` and Java's `serializeRdf`, passes the directory of its
temp file: beside the file it writes or replaces, links followed, on the volume
that takes the store), then the OS temp dir (a build with no output
path, or one writing into a character device or a pipe). A spill write that
fails reports the directory it failed in and suggests setting
`VORTEX_RDF_SPILL_DIR` to a directory with more room (the volume or a quota is
full) or to a writable directory (any other failure). A run a merge cannot
open for want of file descriptors
([`spill_open_error`](../core/src/store/builders/spill.rs#L58)) says that a
merge opens up to 128 runs at once and suggests raising the open-file limit
(`ulimit -n`).

### 6.1 The memory budget

A build reads its budget once, when it starts, from `VORTEX_RDF_BUILD_MEMORY`
([`BUILD_MEMORY_VAR`](../core/src/store/builders/budget.rs#L35)): a whole
number of bytes, optionally followed by a binary multiple, `K`, `M`, `G` or
`T` in any case (`1G`, `512M`, `1073741824`); unset, 1 GiB. A value that is
not a byte count (`1.5G`, `1GiB`, an empty string, a count past `u64::MAX`)
is an `InvalidInput` error naming the variable and the accepted form, never a
silent default, and so is a budget below the build's minimum, which the
error names. Both are reported before any input is read. The budget is per
build: two builds running at once, two threads of one Python or Java process
or two CLI processes, take a budget each.

The build splits it ([`MemoryPlan`](../core/src/store/builders/budget.rs#L172))
into a *reserve* for what does not grow with its distinct terms, and the
*term share* left beside it, which bounds one batch of terms
([`term_share`](../core/src/store/builders/budget.rs#L240)). The reserve's
parts are each estimated at their fullest:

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

The writer's share sets how many chunks each of the writer's column pipelines
compresses at once ([`write_concurrency`](../core/src/store/builders/budget.rs#L259)):
the share split across the widest table's columns, 2 MiB of each column's
for its buffered output and 4 MiB for each chunk in compression, at least
one chunk and at most one a core. At the default budget a four-column table
compresses up to seven chunks a column at once, so a machine of more cores
compresses no faster than seven would; a bigger budget raises that. The root
chunks the merge cuts wait at a gate of two for the quad table to take them
([§9](#9-writing-the-container)). Neither changes a byte of the file.

The least budget a build runs under leaves it a term share of 64 MiB beside
its reserve, the writer's share growing with the budget:

| Build | none | `SecondaryByReference` | `SecondaryByCopy` | both |
|---|---|---|---|---|
| `Dictionary` | 153 MiB | 208 MiB | 244 MiB | 299 MiB |
| `Default` | 299 MiB | 354 MiB | 391 MiB | 446 MiB |
| `TypedObject` | 425 MiB | 480 MiB | 516 MiB | 571 MiB |

A build whose terms fit the term share closes no batch: it spills its quads
alone, as above. A build of more terms closes batches and pays for them on
disk and in time: one sort and write of each batch's terms, the term merge,
one rewrite pass over its quads, and the spill above.

What the budget does not hold:

- **Zone maps.** The writer keeps each table's zone maps until the table is
  written, and the term share leaves them room for the quads seen so far: a
  zone of 8,192 rows takes 48 bytes a code column and 160 a string column,
  the widest table's columns counted, so about 23 MB a billion quads under
  the Dictionary layout, 78 MB under Default and 137 MB under TypedObject.
  The term share stops shrinking at 64 MiB, so past that point the zone maps
  take memory the budget does not hold: at the default budget without
  indexes, past about 34 billion quads under the Dictionary layout, 8.6
  billion under Default and 4 billion under TypedObject.
- **Long terms.** The reserve counts a dictionary window, built whole, at
  16 MiB, about 250 bytes for each of its 65,536 terms all told, and a
  string column's cell at 96 bytes, its view and its term's bytes. A build of
  longer terms holds more than that while a window or a chunk is built, and
  while the term merge holds a long term as a batch's next, or the block
  store reads a block bigger than its cache: it empties the cache first and
  holds that block alone. A merge's buffer that a term past 8 KiB grew gives
  the rest back once a shorter term follows.
- **Very many batches.** The term merge holds each batch's global ranks until
  it writes them, 1 MiB shared out over the batches but at least 512 bytes a
  batch, and 32 bytes of counts a batch beside them: past 2,048 batches they
  grow by 544 bytes a batch. The term share they come out of holds them up
  to its least, 64 MiB: over 120,000 batches.
- **Sections and window bounds.** A Dictionary build holds the type section
  map as it fills, a label and a few integers for each language tag and each
  datatype its terms have, and each dictionary window's first and last term
  until the file is written, two terms in 65,536: a few kilobytes for most
  datasets, more for one of very many tags or datatypes.
- **Distinct predicates.** A Dictionary build counts each predicate in a
  hash table until its counts are written: 32 bytes a predicate and the
  table's slack, at most about 110 bytes a predicate while the table grows.
  That is a few kilobytes for most datasets, and about 110 MB for a million
  predicates, as a container of a million members spells (`rdf:_1`,
  `rdf:_2`, …).
- **A JSON-LD document that is one object.** Its `@context` may come last, so
  the parser holds all of it before it gives the first quad: a build of
  500,000 BSBM quads, an 82 MB document, peaks at 440 MiB, where the same
  quads as N-Triples take 150. A document that is an array of nodes, as
  `vortex-rdf-cli deserialize` writes it, is parsed a node at a time.
- **The store a build into memory leaves.** Under the string layouts it takes
  many times the memory of the same store loaded from its file
  ([§10](#10-adopting-a-build-in-memory)).
- **The process and its allocator.** The budget bounds what the build
  allocates, not the process's resident memory: the process's code and
  runtime are outside it, and an allocator keeps freed memory a while before
  it gives it back. Measured with the release CLI on a build of 4M distinct
  terms, before the predicate counts joined the build, the peak resident
  memory took 59 to 71% of a 256 MiB budget under the Dictionary layout,
  and 105 to 121% of 155 MiB, its floor then; under the
  Default layout at its 299 MiB floor it took 113 to 119%, the CLI's
  allocator, mimalloc, holding freed buffers through its purge delay. Under
  glibc's allocator the same builds took 92 to 98% and 93 to 103% of those
  budgets, and `MIMALLOC_PURGE_DELAY=0` brought the Default build to 57 to
  62%, in about the same wall time and 7% more CPU time. A CLI build whose
  resident memory must stay within its budget is run with
  `MIMALLOC_PURGE_DELAY=0`.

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
| `Dictionary` | `s`, `p`, `o`, `g` — non-nullable `u64` | codes into one dictionary, its terms sorted by type and then by value |

**TypedObject decomposition** ([`decompose_object`](../core/src/store/layouts/typed_object.rs#L67)):

| `o_kind` | Object | `o_value` | `o_datatype` | `o_lang` |
|---|---|---|---|---|
| 0 | IRI | the IRI | null | null |
| 1 | blank node | the id | null | null |
| 2 | plain literal (`xsd:string`) | the value | null | null |
| 3 | language-tagged literal | the value | null | the tag |
| 4 | typed literal | the value | the datatype IRI | null |

**The dictionary** ([`term_dict.rs`](../core/src/store/layouts/dictionary/term_dict.rs))
is the set of every distinct term of the dataset — subjects, predicates,
objects and graph names in one namespace, the default graph's `""` included —
sorted by type and then by value
([file-format.md §5.1](file-format.md#51-the-order)): the terms of one
language tag or of one datatype are a *section* of adjacent codes, and inside
a section the terms that have a value come first, in the value's order. A
term's code is its position, so a bound term resolves to its code by a search
of its section, and the literals of one datatype between two values are a
range of codes. The frozen column is
FSST-compressed at the source ([`compress`](../core/src/store/layouts/dictionary/storage/build.rs#L106))
in independent windows of
[`DICT_CHUNK_ROWS`](../core/src/store/layouts/dictionary/storage/mod.rs#L42)
(65,536) terms, each window a self-contained FSST array
([`compress_window`](../core/src/store/layouts/dictionary/windows.rs#L205)):
its symbol table is trained on its own terms, neighbours in the order that
share more of their substrings with each other than with the column at large, and
its terms' lengths are bit-packed at the width of its longest term, one
bit at least: one node, as a read that rebuilds the window from the file
decodes every node of it. A window depends on its terms alone, so the
dictionary's
bytes do not depend on how a build splits its terms into batches, nor on its
budget.

The builder of the windows
([`WindowBuilder`](../core/src/store/layouts/dictionary/windows.rs#L95)) reads
each term's key as it takes the term, and builds two things beside the
windows. The *type section map* counts each section's terms and those of its
tail, and is written into the dictionary's descriptor
([file-format.md §5.2](file-format.md#52-the-type-section-map)). The *value
columns* take each valued term's value: an `xsd:boolean`'s in `boolean`, an
integer's in `int`, an `xsd:decimal`'s in `decimal`, an `xsd:float`'s in
`float`, an `xsd:double`'s in `double`, and in `number` that of a literal of
any other datatype whose text spells a number. They are written as fields of
the dictionary child beside the terms, a field per column a term fills
([file-format.md §5.3](file-format.md#53-the-value-columns)), the `decimal`
field at the smallest precision and scale that hold the file's decimals. A
window's values go on with the window, to the writer or to the spill file,
so a build holds them no longer than it holds the window.

A file's dictionary has no limit on its terms, and neither has the
out-of-core build ([§6](#6-pipeline-b--sorted-out-of-core)). The in-memory
pipeline ([§5](#5-pipeline-a--sorted-in-memory)) caps them at `i32::MAX`
([`from_sorted_column`](../core/src/store/layouts/dictionary/storage/build.rs#L62)),
and so does an engine that narrows codes to `Int32`, which checks the
dictionary's length first
([interfaces §1](interfaces.md#1-rows-as-columns-without-arrow)).

A term reaches its code during encoding without a lookup: the interning
builds' quads hold term ids, remapped to ranks, and a rank's code is its
position. The mapping exists only for the build; stores keep the columnar
dictionary alone.

---

## 8. Secondary indexes at build time

Indexes never ride inside the quad rows: a builder emits primary-only rows plus
one *component* per requested family, and that is the only form index data ever
takes — in memory as an [`IndexComponent`](../core/src/store/indexes/components.rs#L120),
in a file as an auxiliary child.

| Index | Children | Columns | Sorted by |
|---|---|---|---|
| `secondary-by-copy` | `index:posg`, `index:ospg` | `s`, `p`, `o`, `g`, `rid` | `(p, o, s, g)` and `(o, s, p, g)` |
| `secondary-by-reference` | `index:ref-o`, `index:ref-p` | `val`, `rid`; `g` under `Dictionary` | `val`, then `rid` |

Term columns use the layout's encoding — strings under `Default` and
`TypedObject` (a `TypedObject` object is recomposed to its full N-Triples term
for the index), `u64` codes under `Dictionary` — and `rid` is always the `u64`
position of the quad in the sorted primary rows
([`RowId`](../core/src/store/schema.rs#L78)).

**Row ids never wrap.** A `u64` row id numbers more rows than any store holds,
so row ids do not limit a store. Every build still numbers rows with checked
arithmetic and refuses a store whose ids would run past the last one, rather
than let an id wrap onto row 0:

| Where | Check | Refusal |
|---|---|---|
| in-memory builds | the row count, before any id is assigned ([`check_indexed_rows`](../core/src/store/indexes/mod.rs#L161)) | `Serialization`: the store *would exceed* `u64::MAX` quads |
| the out-of-core merge | each row as the merge numbers it ([`next_row_id`](../core/src/store/indexes/mod.rs#L175)); a refused file build leaves no file | the same |

Opening a file whose index children record row ids of another width is
refused with a deserialization error that says to rebuild the store
([file-format.md §6](file-format.md#6-the-index-children)).

**In memory** ([`build_components`](../core/src/store/builders/mod.rs#L374)) each
family is a permutation of the complete sorted dataset: sort the row ids by the
family's comparator ([`CopyFamily::cmp_quads`](../core/src/store/indexes/copy.rs#L145),
or the code tuple under Dictionary), then gather the columns through that
permutation — the permutation itself is the `rid` column. The lead sort column
is stamped `IsSorted`.

**Out of core**, the same tables come off the spill-run mergers of
[§6](#6-pipeline-b--sorted-out-of-core), a chunk at a time.

Both sort the whole dataset, as every index child must be: a reader
binary-searches a child without consulting its descriptor's `sorted`, which
the writer sets `true` for the term resolvers of 0.14 and earlier
([matching.md §8](matching.md#8-the-index-resolvers)).

---

## 9. Writing the container

Whatever produced the parts, one function writes them:
[`write_store`](../core/src/io/container/write.rs#L155). It installs the store's
own write strategy, [`RdfStoreWriteStrategy`](../core/src/io/container/write.rs#L58),
on a stock Vortex file write:

```mermaid
flowchart TD
    W["write_store(session, writer, quad stream, quads_sorted, components)"] --> S["RdfStoreWriteStrategy::write_stream"]
    S --> Q["quad stream → child 0 (transparent quad-source)<br/>through the default Vortex write strategy,<br/>plain id columns coalesced to ~2 MiB"]
    S --> C["each component → one auxiliary child,<br/>written after the quad table, one at a time"]
    C --> C1["index children: the same default strategy"]
    C --> C2["dictionary: its own strategy —<br/>every FSST window written verbatim as one flat leaf;<br/>a value column a leaf a run of values or of nulls;<br/>then its window bounds, a row a window"]
    C --> C3["predicate counts: the default strategy,<br/>one chunk, taken when the child opens"]
    Q --> R["root layout vortex-rdf.store.v2<br/>metadata: quads_sorted + component inventory"]
    C1 --> R
    C2 --> R
    C3 --> R
    R --> F["Vortex footer, postscript, end-of-file marker"]
```

- **The quad table** goes through [`child_strategy`](../core/src/io/container/sources.rs#L168)
  — Vortex's default `WriteStrategyBuilder` pipeline: split the struct into
  columns, repartition each column into 8,192-row blocks, compute zoned
  statistics per block, dictionary-encode a column where sampling says it pays,
  coalesce chunks toward ~1 MiB segments, compress each chunk with the
  BtrBlocks-style compressor, and write flat leaf layouts. Each id column —
  a `u64` term-code `s`, `p`, `o`, `g` or `val`, or a `u64` row-id `rid` —
  is handed, through the builder's per-field override, to
  [`id_column_strategy`](../core/src/io/container/sources.rs#L375): the same
  per-column pipeline rebuilt step for step from Vortex's layout strategies,
  with the coalescing target split in two. The graph column `g` also records
  each block's graphs with their rows in its zone statistics
  ([`graph_column_aggregates`](../core/src/io/container/sources.rs#L412):
  `vortexrdf.value_counts`, at most 16 graphs, null past). A column that does not
  dictionary-encode coalesces toward ~2 MiB, 262,144 rows per leaf for a
  plain `u64` id column; a dictionary's codes, as narrow as its cardinality
  needs, stay at ~1 MiB. Two stock steps are left out: a column with one
  value in every row (a triples-only store's `g`) is zoned and cut like any
  other rather than written as one constant leaf, and the fallback leaves out
  integer dictionaries, which Vortex orders by frequency, so a sorted column's
  codes keep ascending for the probes. Tests pin the copy to Vortex's
  pipeline: at 1 MiB for both targets it must write the stock bytes for every
  column but `g`, whose zones also record its graphs, and must differ from it
  in exactly those two steps. A table without id columns — the string layouts' quad
  table — gets the stock pipeline unchanged.
- **Concurrency.** Vortex's pipeline compresses, and aggregates zone
  statistics for, a chunk a core at once in each column. A build's write
  compresses as many as its memory budget allows instead
  ([`write_concurrency`](../core/src/store/builders/budget.rs#L259),
  [§6.1](#61-the-memory-budget)), its every column but the id columns
  taking the stock pipeline at that concurrency
  ([`string_column_strategy`](../core/src/io/container/sources.rs#L395)), so
  the bytes are the same; a store's split parts write at Vortex's default.
  The writer also computes each root chunk's file statistics before the quad
  table's strategy takes it, a chunk a core at once, so on a machine of many
  cores it would pull as many chunks off the build's merge while the column
  pipelines are still busy. A build's chunks pass a gate
  ([`gate`](../core/src/io/container/gate.rs#L82)) that lets out at most
  [`ROOT_CHUNKS_AHEAD`](../core/src/io/container/gate.rs#L32) (2) chunks the
  quad table has not taken yet, the count the budget's reserve holds.
- **Index children** take exactly the same strategy, so their encoding is what a
  plain table write produces: plain code columns and `rid` (row ids are
  unique, so never dictionary-encoded) at ~2 MiB, dictionary codes at ~1 MiB,
  term strings under the string layouts at ~1 MiB.
- **The dictionary** takes [`dict_child_strategy`](../core/src/io/container/sources.rs#L448):
  its term column's chunks are already FSST-compressed windows, so they are
  written verbatim as one flat leaf each under a chunked node — no sampling,
  no re-encoding, and no zone map, since the terms are in the dictionary's
  order and not their bytes', so a window's least and greatest bytes would
  bound no search. The leaves are the windows a file-backed dictionary reads.
  Each value column takes
  [`PieceStrategy`](../core/src/io/container/pieces.rs#L34): a chunk reaches
  it cut into the runs of its window, the values of one section's valued
  terms or the nulls of the terms between them, and it writes each run of
  values as a leaf of its own, compressed, and each run of nulls as one
  constant leaf, however many windows the run spans. Every leaf is then all
  values or all nulls, where the stock pipeline would cut the column at its
  own block size and compress nulls and values together.
- **The window bounds** follow the dictionary as a child of their own,
  `dictionary:windows`
  ([`dict_bounds_strategy`](../core/src/io/container/sources.rs#L473)): each
  window's first and last term, a row a window, in one leaf. A file-backed
  dictionary reads them at open to find a term's window without decoding
  one ([file-format.md §5.4](file-format.md#54-how-it-is-stored)).
- **The predicate counts** take the index children's strategy: one chunk, a
  row per predicate, which the child's source takes when the writer opens
  it, after the quad table, whose chunks an out-of-core build counts as the
  writer reads them ([§6](#6-pipeline-b--sorted-out-of-core)).
- **Ordering.** The quad stream owns the first sequence subtree and each
  component an ordered sibling subtree, so the quad table's segments land ahead
  of every component's, in inventory order; the descriptors and `quads_sorted`
  are encoded into the root layout's metadata ([file-format.md §3](file-format.md#3-the-store-root-vortex-rdfstorev2)).
  The children are written in that order too: the quad table to its end, then
  each component in turn, its source opened only then. A component's segments
  therefore never wait in the sink for an earlier child's, so the writer holds
  at most one child's compression in flight, and an out-of-core build's index
  merger opens its run files only after the quad merge has closed its own,
  as its pair merge does.
- **Provenance.** `quads_sorted` is read off the primary's own `s` stamp when a
  store re-serializes ([`into_stream`](../core/src/store/persist/serialize.rs#L27)) and is
  `true` by construction for a builder's stream. Every index child's descriptor
  says `sorted: true`: an index child is in its key order by definition.

One driver feeds this, [`built_stream_to_vortex_writer`](../core/src/io/write.rs#L31):
a builder's chunk stream (files; a file is written through a
[`PendingStore`](../core/src/io/pending.rs#L65) beside its path and renamed
into place, so a failed write leaves no partial file and the previous store
untouched, and on Unix a store that has the old file mapped keeps reading
it), or a store's split parts as one chunk
([`into_stream`](../core/src/store/persist/serialize.rs#L27): `to_bytes`, the
bindings' exchange bytes). On the wire the two are the same container.

**Replacing a file.** [`PendingStore`](../core/src/io/pending.rs#L65) is the one
way a store reaches a path. `create` makes `<store>.write-<uuid>.tmp` beside
the file it replaces *before* any input is read or any row gathered, so a
path that cannot take a store (a missing directory, no permission to write
there, a directory at the path, a store the process cannot write) is
reported at once; then the build fills the temp file and `write` renames it
over the old one, in the poll that completes it, so a write dropped before that,
a cancelled build's say, leaves the old file as it was. An I/O error on the way,
a full volume's say, names the path. What the old file was set up as is kept:
a symbolic link at the path (or a chain of them) is followed and the file it
ends at is replaced, so a `current -> versions/v3.vortex` setup keeps its
link; the temp file for an existing store is created private (`0600` on Unix,
whatever the umask) and the old file's permission bits are set on it before
the first byte is written, so no byte of a private store is ever in a file
others can read (a path with no store yet gets the permissions any new file
does); a path that resolves to a character device or a pipe (`/dev/null`,
`/dev/stdout` behind a pipe) takes the store in place, with no temp file and no
all-or-nothing guarantee, and any other file that is not a regular file is
refused; a filesystem that refuses that `chmod` fails the write, with the temp
file removed and the old store untouched; and a store the process cannot write is
never replaced (a read-only store signals that it should not be overwritten:
the write fails with `PermissionDenied`, or the read-only filesystem's error,
before anything is built).
Owner, ACLs and extended attributes are **not** preserved: the new file
belongs to the process that wrote it, and it has a new inode, so another hard
link to the old file keeps the old store. Two costs follow from the design: a
write needs a **writable directory** (a writable file in a read-only
directory cannot be replaced), and about **twice the disk space** while the old
and the new file coexist (the old file's blocks are freed once the last store
mapping it is dropped). The swap is atomic against a process crash, not
durable against power loss: nothing is `fsync`ed before the rename, so a power
failure right after it can leave a short file on a filesystem that does not
order a file's data before the rename. A process killed while it builds or
writes (`SIGKILL`, a power failure) leaves its `<store>.write-<uuid>.tmp`
beside the store, and its spill directory ([§6](#6-pipeline-b--sorted-out-of-core))
if it had one, and nothing removes them later. And on
Windows the rename is refused while a store has the old file mapped, so a
write over a mapped path fails until that store is closed; on Unix the old
inode stays alive for the mapping.

---

## 10. Adopting a build in memory

A build that is queried in place, without a file, skips the writer:
[`from_built`](../core/src/store/construct.rs#L114) turns a `BuiltArray` into the
store's *compressed-resident* form (through
[`adopt`](../core/src/store/construct.rs#L127), the step it shares with
`from_parts`):

- every non-nullable `u64` code child and row-id child of the base and of
  each component is re-encoded from the bounds the build already
  knows —
  `Constant` for a single-valued column, `RunEnd` for a sorted column with few
  runs, bit-packed at the observed width otherwise
  ([`with_compressed_int_children`](../core/src/store/resident.rs#L79)); the
  `IsSorted` stamps carry across;
- the base's compressed columns are wrapped in a `vortex.shared` node, so the
  match fast paths probe the compressed source while the code-column payload
  path decodes the canonical primitive once into the wrapper's cache;
- the encoded-search probes over every column are resolved up front
  ([`StructProbes::warm`](../core/src/store/probes.rs#L36)), so no query pays the
  encoding-tree walk;
- the smallest and largest code of each 8,192-row zone of every code column
  is taken in the pass that picks the column's encoding, which reads every
  code for the column's own bounds anyway
  ([`ZoneBuilder`](../core/src/zone_stats/quad_zones.rs#L295)), and in the same pass the
  graph column's graphs per zone, counted as the file writer's
  `vortexrdf.value_counts` counts them: the in-memory counterpart of a
  file's zone maps, so a match's residual equality compares only the zones
  that may hold its code
  ([matching.md §6.3](matching.md#63-residual-column-filtering)); each
  component's code columns take their zone maps in the same pass, the graph
  column's with its graphs, so a located run of the component classes its
  checks and keeps by them and a run bound to a graph checks it inside the
  component
  ([matching.md §6.2](matching.md#62-secondary-index-routing));
- under the string layouts, each string column's zone map (each zone's
  smallest and largest value cut to 64 bytes, and its null count) and the
  typed object's kind's are computed with the file writer's own aggregates
  ([`column_map_of`](../core/src/zone_stats/quad_zones.rs#L223)), so a built
  store classes zones as the file it writes does; a copy child's string `g`
  takes its map the same way;
- each zone map keeps its column's smallest and largest value, its zones'
  folded once ([`column_bounds`](../core/src/zone_stats/zone_map.rs#L237)), the
  whole-column level a residual asks first.

The string layouts' term columns stay as the build cut them, uncompressed,
where a store loaded from its file or its bytes keeps the file's encodings.
That is memory spent on speed: a Default store built of 1M quads, a 96 MiB
N-Triples document, holds 154 MiB and looks a subject up 25 times as fast as
the same store loaded from its bytes, which holds 9 MiB. `from_bytes` of a
built store's `to_bytes` gives the smaller one.

The other in-memory adoption, [`from_parts`](../core/src/store/construct.rs#L97)
(crate-private; `from_file_in_memory` calls it), takes a store's split parts:
it keeps each integer child's existing encoding wherever a probe binds it and
decodes only the ones that decline. Its zone maps are the file's own zone
tables, the graph column's recorded graphs included, read at open
([`QuadZones::read`](../core/src/zone_stats/quad_zones.rs#L142)), as `from_bytes` reads
them (under the string layouts, each string column's and the typed
object's kind's, a column written as one constant mapped from its one
segment), its components' the zone tables of their children's code columns
(a string layout's copy child's `g`), read the same way over each child's
table; each keeps its column's whole bounds, as a build's does. Opening
serialized bytes in memory is
[file-format.md §8](file-format.md#8-reading-a-file). Either load,
`from_file_in_memory` or `from_bytes`, holds a dictionary-encoded chunk's
values as the file's dictionary reader hands them out, behind a
`vortex.shared` wrapper: once Vortex decodes the column, the wrapper keeps
the decoded values for the store's lifetime, as a file-backed store's reader
tree keeps its own until it is retired.

---

## 11. Writing a store back: serialization and export

A store never changes once built or opened, so writing it back never rebuilds
its rows, components or dictionary: they are already parts of
[§1](#1-what-a-build-produces). Only predicate counts a view does not hold
are counted as it is written.

### 11.1 Serializing a store (`to_bytes`, `to_serializable_parts`)

A store opened from a mapped file (`from_file`) and left unnarrowed — no
pushed-down filter and an all-rows selection — *is* that file, so `to_bytes`
copies the mapped bytes as they are: no row is read, no part built, no
compression run, and the copy reads back as the file does, unknown children
included. Any other store is written from its parts.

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

The reverse direction is [`export_rdf`](../core/src/store/persist/export.rs#L28) (the
CLI's `deserialize`, the bindings' `toRdf`): N-Triples and N-Quads are written
straight from the raw term columns — the strings *are* the serialization —
each chunk's rows into one buffer of lines with no string per row (under the
Dictionary layout a term whose code a recent row of its role had is copied
from that row's line), handed to the writer a chunk at a time, while every
other format decodes to `oxrdf` terms and drives the `oxrdfio` serializer.

---

## 12. Knobs

| Knob | Where | Default | Effect |
|---|---|---|---|
| `--layout` / `layout` | every surface | `dictionary` | column layout ([§7](#7-columns-per-layout)) |
| `--indexes` / `indexes` | every surface | none | which index families to build ([§8](#8-secondary-indexes-at-build-time)) |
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
