# Anatomy of a `.vortex` store file

This document describes what a vortex-rdf file *is*: the container it sits in,
the root layout that makes it a store, the quad table, the term dictionary,
the index children, the predicate counts, and how each of those pieces maps
onto the in-memory store. How the pieces are produced is [serialization.md](serialization.md); how
they are queried is [matching.md](matching.md).

The same bytes are the bindings' exchange format: what `to_bytes` /
`toBytes()` returns is a complete store file, and `from_bytes` / `fromBytes`
and `from_file` read one grammar.

---

## 1. One picture

```text
┌──────────────────────────────────────────────────────────────┐
│ magic  "VTXF"                                                │
├──────────────────────────────────────────────────────────────┤
│ data segments                                                │
│   ┌────────────────────────────────────────────────────────┐ │
│   │ quad table (child 0, "quad-source")                    │ │
│   │   column s: chunk leaves + zone-map stats              │ │
│   │   column p: …          column o: …        column g: …  │ │
│   ├────────────────────────────────────────────────────────┤ │
│   │ index:posg   {s, p, o, g, rid}   sorted (p, o, s, g)   │ │  only if built with
│   │ index:ospg   {s, p, o, g, rid}   sorted (o, s, p, g)   │ │  secondary-by-copy
│   ├────────────────────────────────────────────────────────┤ │
│   │ index:ref-o  {val, rid, g}       sorted by val         │ │  only if built with
│   │ index:ref-p  {val, rid, g}       g: Dictionary only    │ │  secondary-by-reference
│   ├────────────────────────────────────────────────────────┤ │
│   │ dictionary   {_dict_term, value columns}  terms by     │ │  Dictionary layout only
│   │              type, then value; one FSST window a leaf  │ │
│   ├────────────────────────────────────────────────────────┤ │
│   │ dictionary:windows  {first, last}  a row per window    │ │  Dictionary layout only
│   ├────────────────────────────────────────────────────────┤ │
│   │ stats:predicates  {p, rows, subjects, objects}         │ │  Dictionary layout only
│   └────────────────────────────────────────────────────────┘ │
├──────────────────────────────────────────────────────────────┤
│ DType flatbuffer         the quad table's struct schema      │
├──────────────────────────────────────────────────────────────┤
│ Layout flatbuffer        root "vortex-rdf.store.v2"          │
│                            metadata: JSON inventory          │
│                            child 0  = quad-source (transp.)  │
│                            child 1… = the components above   │
├──────────────────────────────────────────────────────────────┤
│ Statistics flatbuffer    file-level per-column stats         │
├──────────────────────────────────────────────────────────────┤
│ Footer flatbuffer        segment map: offset + length of     │
│                          every segment, by id                │
├──────────────────────────────────────────────────────────────┤
│ Postscript + 8-byte EOF  locators of the four blocks above,  │
│                          format version, magic "VTXF"        │
└──────────────────────────────────────────────────────────────┘
```

A reader opens the file by reading its tail once, parses the postscript and
footer, and from then on fetches only the segments a read touches — a zone-map
table, a chunk leaf, a dictionary window. Nothing about the byte framing is
specific to this crate: it is a [Vortex file](https://docs.vortex.dev/specs/file-format)
whose root layout happens to be ours.

---

## 2. It is a Vortex file

A Vortex file stores a tree of **layouts** — the writer's description of how
an array is cut up — plus the **segments** those layouts reference, and enough
footer metadata to rebuild the tree ([vortex-file docs](https://docs.rs/vortex-file)).
The layouts this store's files contain:

| Layout | Role here |
|---|---|
| `vortex-rdf.store.v2` | the root: this crate's own layout ([§3](#3-the-store-root-vortex-rdfstorev2)) |
| Struct | one child per column of a table — the quad table, an index child, the dictionary, the predicate counts |
| Zoned | a column wrapped with a table of per-block statistics, for filter pruning |
| Dict | a column dictionary-encoded by the writer: a values child and a codes child |
| Chunked | a column cut into row ranges, each a child at a known row offset |
| Flat | a leaf: one serialized array in one segment |

The footer's **segment map** records every segment's offset and length by id,
and a layout names its segments by id, so a read fetches exactly the segments
of the leaves it touches. The file's dtype is embedded, so the file is
self-describing.

The writer is limited to three editions:

- Vortex's frozen `core` edition `CORE_2026_08_3` ([`CORE_EDITION`](../core/src/session.rs#L79)): every encoding, layout, extension dtype and Vortex zone-map aggregate a store file may hold;
- the store edition `vortexrdf2026.10.0` ([`STORE_EDITION`](../core/src/session.rs#L90)), whose one member is the root layout;
- the value-counts edition `vortexrdf2026.11.0` ([`VALUE_COUNTS_EDITION`](../core/src/session.rs#L96)), whose one member is the graph columns' zone aggregate `vortexrdf.value_counts` (§3).

A file of the value-counts edition needs a reader that registers the
aggregate. vortex-rdf 0.14 and earlier refuse it, naming
`vortexrdf.value_counts`, when they load it into memory (`from_bytes`,
`from_file_in_memory`); a mapped open (`from_file`, Java `open(path)`, Python `VortexRdfStore(path)`)
succeeds, and fails at the first read that prunes by a graph column's zones,
such as a pattern with a bound graph. Files written before it keep reading; their graph
columns lack the statistic, and readers skip what it would decide. A store
whose every graph zone holds more than 16 graphs records no value counts, so
0.14 reads it too. The
reference children's `g` column ([§6](#6-the-index-children)) needs no edition of its own: it is a
plain code column with the graph columns' aggregates, and index children stay
version 1.

A frozen edition never changes, so a Vortex
upgrade cannot widen what a store file holds; a wire form outside it, such as
per-chunk frame-of-reference (`fastlanes.for.v2`) or bit-packing with a width
per block (`fastlanes.bitpacked.v2`), is never written. Files from earlier
writers can hold per-chunk frame-of-reference, which the chunk probes read; no
store writer ever wrote per-block widths, which the probes decline.

---

## 3. The store root: `vortex-rdf.store.v2`

The root layout is registered in the crate's Vortex session on every target
([`register`](../core/src/io/container/layout.rs#L173)); its stable
id is [`STORE_LAYOUT_ID`](../core/src/io/container/mod.rs#L31). A file whose
root is any other layout the session registers is refused as "not a
vortex-rdf store file". A file written before 0.12 fails to open inside Vortex
with its unknown-layout error.

A root of the `vortex-rdf.store.` family numbered above `v2` is a store from a
newer vortex-rdf and is refused as such, with an error saying to open it with a
newer version; an index component whose version is above the one this
version reads ([`INDEX_VERSION`](../core/src/io/container/mod.rs#L66)) is
refused the same way, and so is a dictionary component of any version but
the one it reads ([`DICT_VERSION`](../core/src/io/container/mod.rs#L49)): an
earlier one sorts its terms by spelling, so its store is built again
([§5](#5-the-dictionary-child)). A newer predicate-counts child is skipped
([§3.2](#32-the-predicate-counts)), and so is a newer window-bounds child
([§5.4](#54-how-it-is-stored)). Readers rely on three guarantees of the `v2` writers that nothing checks
at open: each quad is stored once, a reference index's children are in
`(val, rid)` order, and a reference child's `g`, where it has one, holds at
each row the graph of the quad its `rid` names
([§10](#10-what-a-file-must-satisfy)).

```mermaid
flowchart TD
    R["<b>vortex-rdf.store.v2</b><br/>dtype = the quad table's struct<br/>row_count = quads<br/>metadata = JSON inventory"]
    R -- "child 0 · transparent" --> Q["<b>quad-source</b><br/>Struct of s, p, o, g …"]
    R -- "child 1 · auxiliary" --> I1["<b>index:posg</b><br/>Struct of s, p, o, g, rid"]
    R -- "child 2 · auxiliary" --> I2["<b>index:ospg</b>"]
    R -- "child 3 · auxiliary" --> D["<b>dictionary</b><br/>Struct of _dict_term and the value columns"]
    R -- "child 4 · auxiliary" --> W["<b>dictionary:windows</b><br/>Struct of first, last"]
    R -- "child 5 · auxiliary" --> C["<b>stats:predicates</b><br/>Struct of p, rows, subjects, objects"]
    Q --> QS["per column:<br/>Zoned → Chunked → Flat leaves"]
    I1 --> IS["per column: the same"]
    D --> DS["_dict_term:<br/>Chunked → one Flat leaf per FSST window<br/>a value column:<br/>Chunked → Flat leaves, each all nulls or all values"]
```

Two kinds of child:

- **Child 0 is transparent** ([`QUAD_SOURCE_NAME`](../core/src/io/container/mod.rs#L36)):
  the root delegates its dtype, row count and scan to it. A plain Vortex reader
  with the layout registered scans the file exactly like a quad table and never
  sees the components in its columns.
- **Every further child is auxiliary**, addressed by the name its descriptor
  carries. Each has its own row space and its own schema. In files this crate
  writes the index children come first, then the dictionary and its window
  bounds, then the predicate counts.

### 3.1 The inventory

The root's metadata is a JSON document ([`WireMetadata`](../core/src/io/container/wire.rs#L314))
carried inside the Layout flatbuffer, so it is read with the footer:

```json
{
  "version": 1,
  "quads_sorted": true,
  "components": [
    { "name": "index:posg", "role": "index",
      "implementation": "secondary-by-copy/posg", "version": 1,
      "required": false, "sorted": true,
      "fields": [ { "name": "s", "kind": "u64" }, { "name": "p", "kind": "u64" },
                  { "name": "o", "kind": "u64" }, { "name": "g", "kind": "u64" },
                  { "name": "rid", "kind": "u64" } ] },
    { "name": "dictionary", "role": "dictionary",
      "implementation": "sorted-terms-fsst-v1", "version": 3,
      "required": true, "sorted": true, "bracketed_iris": true,
      "sections": {
        "runs": [ { "class": "default-graph", "count": 1 },
                  { "class": "numeric", "column": "int", "count": 1 },
                  { "class": "iri", "count": 1 } ],
        "labels": [ "", "http://www.w3.org/2001/XMLSchema#integer", "" ],
        "sizes": [ 1, 2, 5 ], "tails": [ 1, 0, 0 ] },
      "fields": [ { "name": "_dict_term", "kind": "utf8" },
                  { "name": "int", "kind": "nullable-i64", "rule": "xsd-integer" } ] },
    { "name": "dictionary:windows", "role": "other",
      "implementation": "window-bounds", "version": 1,
      "required": false, "sorted": true,
      "fields": [ { "name": "first", "kind": "utf8" }, { "name": "last", "kind": "utf8" } ] },
    { "name": "stats:predicates", "role": "other",
      "implementation": "predicate-counts", "version": 1,
      "required": false, "sorted": true,
      "fields": [ { "name": "p", "kind": "u64" }, { "name": "rows", "kind": "u64" },
                  { "name": "subjects", "kind": "u64" },
                  { "name": "objects", "kind": "u64" } ] }
  ]
}
```

| Field | Meaning |
|---|---|
| `version` | the metadata grammar; readers reject any value but `1` |
| `quads_sorted` | the writer's provenance that the quad rows are in **global `(s, p, o, g)` order** — the only thing a reader may restore the subject `IsSorted` stamp from, since Vortex statistics do not record sortedness |
| `components[i]` | describes child `i + 1` ([`StoreComponentDescriptor`](../core/src/io/container/wire.rs#L150)) |
| `name` | the child's identity; non-empty, unique, never `quad-source` |
| `role` | `dictionary`, `index` or `other`; `change-set`, reserved up to 0.16 and never written, is gone |
| `implementation` | the slug a reader interprets the columns through — the key of the registry behind [`known_component`](../core/src/store/indexes/components.rs#L64) |
| `version` | the implementation's version, positive; an index child above the version a reader reads (`INDEX_VERSION`) fails the open, and so does a dictionary child of any version but `DICT_VERSION` ([§3](#3-the-store-root-vortex-rdfstorev2)); a predicate-counts child above `PREDICATE_COUNTS_VERSION`, or a window-bounds child above `DICT_BOUNDS_VERSION`, is skipped unless `required` ([§3.2](#32-the-predicate-counts)) |
| `required` | a reader that cannot interpret a required component **must fail the open**; an unknown optional component is skipped |
| `sorted` | written `true` for every index child, the dictionary, its window bounds and the predicate counts, which are sorted by definition: readers of this version binary-search an index child in its key order whatever the flag says (a writer that leaves one out of order writes a wrong file, [§10](#10-what-a-file-must-satisfy)), and the term resolvers of 0.14 and earlier only when it is set (their located code runs never read it); absent decodes as false |
| `bracketed_iris` | dictionary children only: the writer's provenance that every IRI term (every term starting with `<`) is spelled `<`, its text, `>` — a reader may then decide a `STR()` prefix over IRIs by a code range ([§5](#5-the-dictionary-child)); written only when true, absent means false |
| `sections` | dictionary children only, and required of them: the type section map ([§5.2](#52-the-type-section-map)) |
| `fields` | the column shape in a closed vocabulary of kinds: the non-nullable `u32`, `u64` and `utf8`, and, for a dictionary's value columns, the nullable `nullable-bool`, `nullable-i16`, `nullable-i32`, `nullable-i64`, `nullable-f32`, `nullable-f64` and `nullable-decimal`, the last with its `precision` and `scale`. A value column's entry also names the `rule` its values follow ([§5.3](#53-the-value-columns)). Two fields of one name and an empty rule are refused |

On open the layout checks that the child count is `1 + components.len()`,
that child 0 has the root's row count, and that every component child's dtype
matches its descriptor ([`deserialize`](../core/src/io/container/layout.rs#L129));
[`classify_component`](../core/src/store/persist/open.rs#L95) then turns each
descriptor into the dictionary, a known index, the predicate counts, or a
skip — an index child or the counts by its implementation slug alone,
whatever its name. The open classifies the
roster once, and every later read reaches a child only through it.

### 3.2 The predicate counts

A Dictionary-layout file this crate writes ends with one more child,
`stats:predicates` ([`PREDICATE_COUNTS_NAME`](../core/src/io/container/mod.rs#L72)):
each predicate's quads, distinct subjects and distinct objects, exact —
VoID's `void:triples`, `void:distinctSubjects` and `void:distinctObjects` of
each property partition, counted over quads. A view whose match binds a
predicate reports them as the distinct counts of its `s` and `o` columns
([interfaces.md §3](interfaces.md#3-what-a-view-promises-before-it-is-read)),
which a join planner reads to tell a key that repeats from one that does
not. A match of the whole store binding only the predicate, its graph
free or every quad's, holds every quad with it: where no index answers the
match, its row count is the predicate's quads, which its statistics report
exactly and its count returns without a read. The child holds one row per
predicate the quads hold, in code order:

| Column | Holds |
|---|---|
| `p` | the predicate's dictionary code, strictly ascending |
| `rows` | the quads with that predicate |
| `subjects` | their distinct subjects, from 1 to `rows` |
| `objects` | their distinct objects, from 1 to `rows` |

Its descriptor says `role: other`, implementation `predicate-counts`
([`PREDICATE_COUNTS_IMPLEMENTATION`](../core/src/io/container/mod.rs#L74)),
version 1 ([`PREDICATE_COUNTS_VERSION`](../core/src/io/container/mod.rs#L79)),
`required: false` and `sorted: true`, each column a `u64`. A reader that
does not know the child skips it, as vortex-rdf 0.16 and earlier do, and a
file without it, as every file they wrote, opens with no counts: its views
report no distinct counts, and a predicate's quads are counted by reading
them. This version classifies the child by its
implementation slug, whatever its name, and reads the first such child whole
at every open ([§8](#8-reading-a-file)), so a view's statistics need no
read. It skips the child, as if absent, when it cannot trust it:

- its version is above 1: a store without counts reads and counts every
  view as one with them does, reading what they would spare, so a newer
  layout is read around rather than refused, unless its writer marked it
  `required`, which fails the open as any required component this version
  cannot interpret does;
- its columns are others, or its rows are ones no writer writes: codes out
  of order, a distinct count of zero or past its rows;
- its rows do not sum to the quad table's: each quad holds one predicate;
- the quad table holds strings: only the Dictionary layout has the codes the
  rows are keyed by.

A child that fails to decode fails the open, as a quad or index child does.
Counts that pass these checks are trusted
([§10](#10-what-a-file-must-satisfy)).

---

## 4. The quad table

Child 0 is a struct of primary columns whose shape is decided by the layout
the store was built with ([serialization.md §7](serialization.md#7-columns-per-layout)).
A reader detects the layout from the dtype alone: a `u64` subject column means
`Dictionary`, an `o_kind` field means `TypedObject`, otherwise `Default`. A
code column of any other integer width is refused at open, in the quad table
and in the index children alike, and so is an index child's row-id column of
any width but `u64` ([§6](#6-the-index-children)): rebuild such a store from
its RDF source.

| Layout | Columns | Each term is… |
|---|---|---|
| `Default` | `s`, `p`, `o`, `g` — non-nullable `Utf8` | its N-Triples spelling: `<iri>`, `_:id`, `"lit"`, `"lit"@lang`, `"lit"^^<dt>`; `g` is `""` for the default graph |
| `TypedObject` | `s`, `p`, `o_kind` (`u8`), `o_value` (`Utf8`), `o_datatype` (nullable `Utf8`), `o_lang` (nullable `Utf8`), `g` | as `Default`, with the object split: kind 0 IRI, 1 blank node, 2 plain literal, 3 language-tagged, 4 typed |
| `Dictionary` | `s`, `p`, `o`, `g` — non-nullable `u64` | a code: the term's position in the `dictionary` child, whose terms are sorted by type and then by value ([§5](#5-the-dictionary-child)); the writer bit-packs each column to the width its codes need |

**Row order.** Every writer of this crate emits the rows in `(s, p, o, g)`
order and records `quads_sorted: true`: the byte order of the spellings under
the string layouts, code order under `Dictionary`. A code ranks its term by
type and then by value ([§5.1](#51-the-order)), so a `Dictionary` store's rows
come in another order than a string layout's of the same quads. Either order
makes a bound prefix of a pattern one contiguous run of rows
([matching.md §6.1](matching.md#61-prefix-probe)).

**How a column is laid out.** The quad table and the index children are
written by Vortex's default write strategy, so each column becomes:

```text
column
 └─ Zoned                 one statistics row per 8,192-row block
     ├─ stats table       min / max (strings: truncated to 64 bytes),
     │                    null count; on a graph column (`g`), also the
     │                    block's graphs with their rows
     │                    (`vortexrdf.value_counts`: at most 16, null past)
     └─ data
         └─ Chunked       row ranges coalesced toward ~1 MiB of data
             ├─ Flat      one compressed array = one segment
             ├─ Flat      (~2 MiB for a plain id column, below)
             └─ …
```

An id column — a `u64` term-code `s`, `p`, `o`, `g` or `val`, or a `u64`
row-id `rid` — takes the same pipeline with one change, through the writer's
per-field override ([`child_strategy`](../core/src/io/container/sources.rs#L168)):
if it does not dictionary-encode (a row-id column never does: its ids are
unique), it coalesces toward ~2 MiB, 262,144 rows per leaf. A code column that
dictionary-encodes keeps its codes at ~1 MiB: they are as narrow as its
cardinality needs, whatever the width of its values (524,288 rows of `u16`
codes). Every other column keeps ~1 MiB.

A column the writer's sampling finds worth it is additionally
dictionary-encoded at the layout level (a `Dict` layout with a values child and
a codes child). The array inside each leaf is whatever the writer's compressor
chose for that chunk — constant, run-end, frame-of-reference and bit-packing,
dictionary, FSST for strings, … — the store pins no encoding for the quad
columns and reads whatever it finds. The file-level Statistics block
additionally carries, for each quad column, its min and max (a string
column's cut to 64 bytes, so they read back as inexact), its null count
and its uncompressed size in bytes.

What the store reads from this structure:

- the **zone-map tables** for pruning: a pushed-down filter is evaluated
  against every block's statistics first, and the surviving blocks' envelope
  bounds the scan ([matching.md §7.2](matching.md#72-zone-map-pruning)). A
  code column's zone map that vortex-rdf decodes itself, for located runs,
  keeps and a file filter's every-row step, and whose zone has its minimum
  above its maximum, as no writer leaves one, fails the read that needs it
  with an `InvalidInput` error;
- on a graph column, each block's **recorded graphs** for counts and zone
  checks, taken only as the store writes them: as many counts as graphs, the
  graphs strictly ascending, the counts summing to the block's rows. A block
  whose record is otherwise is read as recording none
  ([`decode_states`](../core/src/zone_stats/zone_map.rs#L509));
- the **chunk leaves** of the `u64` code and row-id columns as *chunk probes*
  ([`ColumnChunks`](../encoded-search/src/layout/mod.rs)): a leaf's segment is
  fetched and its array rebuilt in the wire encoding — not decompressed — and
  then binary-searched or point-read in place. A column the writer
  dictionary-encoded at the layout level is probed through its codes leaves,
  each composed with the dictionary's values leaf (fetched once, shared), so
  an index child's `p` or `o` column locates its runs whichever shape the
  writer's sampling gave it. This is how a file-backed Dictionary store
  resolves a bound subject to its exact row range, and how index children
  locate a run, touching only the leaves the bisection crosses. Each probed
  column's handle, with the probes of the leaves it fetched, is kept for the
  store's lifetime ([§8](#8-reading-a-file)).

---

## 5. The `dictionary` child

Present under the `Dictionary` layout, and then **required**: the quad columns
are bare codes and cannot be decoded without it. Beside string columns a
`dictionary` child is classified like any other component, so one this version
cannot read is still refused, and is otherwise left unread by every open path:
the dtype alone decides the layout ([§4](#4-the-quad-table)).

| Property | Value |
|---|---|
| `name` / `role` | `dictionary` / `dictionary` |
| `implementation` / `version` | `sorted-terms-fsst-v1` / 3 ([`DICT_VERSION`](../core/src/io/container/mod.rs#L49)); a child of any other version is refused at open: a newer one as a store to open with a newer vortex-rdf, an earlier one, whose terms are sorted by spelling, as a store to build again |
| `required` / `sorted` | `true` / `true` |
| `bracketed_iris` | `true` when every IRI the writer wrote is spelled `<`, its text, `>` (always, from RDF this crate parsed; a term built by hand, as a `RawQuad`'s, may not be): a `STR()` prefix over the IRIs is then the code range of `<` and the prefix ([matching.md §15.4](matching.md#154-predicates-and-the-dictionary-handle)) |
| `sections` | the type section map ([§5.2](#52-the-type-section-map)): the sections the terms fall in, in code order |
| schema | [`_dict_term`](../core/src/store/layouts/dictionary/storage/mod.rs#L35): non-nullable `Utf8`; then one nullable field for each value column the terms fill ([§5.3](#53-the-value-columns)) |
| contents | every distinct term of the dataset — subjects, predicates, objects, graph names and the default graph's `""` in one namespace — each once, sorted by type, then by value ([§5.1](#51-the-order)) |
| codes | implicit: the term at row *i* has code *i* |
| size limit | none in the format, nor in the out-of-core build; the in-memory build caps it at `i32::MAX` terms ([`from_sorted_column`](../core/src/store/layouts/dictionary/storage/build.rs#L62)), and an engine that narrows codes to `Int32` checks the dictionary's length first ([interfaces.md §1](interfaces.md#1-rows-as-columns-without-arrow)) |

### 5.1 The order

A term's place is a key read off its spelling alone
([`TermKey`](../core/src/store/layouts/dictionary/order/key.rs#L280)): its
class, its section, whether it has a value, the value, and the spelling.
Both builds and every lookup compute the same key, so the terms and the type
section map are all a reader needs to find a term again.

| Class | Terms | Sections | A valued term is placed by |
|---|---|---|---|
| `default-graph` | the default graph's `""` | one | nothing: the term is the section's tail |
| `string` | plain literals and `xsd:string` ones | one | its lexical form, escapes decoded |
| `lang-string` | language-tagged literals | one for each tag, as spelled | its lexical form, escapes decoded |
| `boolean` | `xsd:boolean` | one | its value: `false`, then `true` |
| `numeric` | `xsd:decimal`, `xsd:float`, `xsd:double` and the 13 XSD integer types | one for each datatype | its value |
| `temporal` | `xsd:date` and `xsd:dateTime` without a timezone | one for each datatype | a date by its day, a dateTime by its local time |
| `temporal-zoned` | `xsd:date` and `xsd:dateTime` with a timezone | one for each datatype | a date by its first moment, a dateTime by its instant |
| `datatype` | every other datatype | one for each datatype | the number its lexical form spells |
| `malformed` | a literal that does not split into a lexical form and a suffix | one | nothing |
| `iri` | IRIs | one | the text between the brackets |
| `blank` | blank nodes (`_:`) | one | its label |
| `foreign` | any other spelling, which no build of this crate writes | one | nothing |

The classes come in this order ([`TermClass`](../core/src/store/layouts/dictionary/order/key.rs#L26)),
and the sections of one class in the byte order of their labels: the language
tag, or the datatype's IRI. A section is its **valued part**, then its
**tail**:

- the valued part holds the terms the section's rule gives a place, in the
  order of their values, or of their texts as bytes. Terms of one value
  (`"9"` and `"09"`, `"0.0"` and `"-0.0"`) stand together, in the byte order
  of their spellings, and so do the dateTimes of one instant, whatever their
  timezones (`"2008-06-20T00:00:00Z"` and `"2008-06-20T02:00:00+02:00"`).
  A date with a timezone stands by its first moment, in minutes from 1970:
  `day * 1440 - tz_offset`, of the day it spells and its offset in minutes
  east of UTC. An earlier day may so follow a later one
  (`"2008-06-19-12:00"` comes after `"2008-06-20+14:00"`), and two days that
  start at one moment are terms of one value (`"2008-06-19-10:00"` and
  `"2008-06-20+14:00"`);
- the tail holds the section's other terms, in the byte order of their
  spellings: `"x"^^xsd:integer`, an integer past 64 bits or outside its
  type's bounds (`"300"^^xsd:byte`), `"NaN"^^xsd:double`, a string whose
  escapes do not decode, a date whose days from 1970 are past 32 bits, a
  dateTime whose fraction has a non-zero digit past the sixth or whose
  microseconds from 1970 are past 64 bits. A date or a dateTime of a form
  XSD 1.1 allows that has a timezone and no value is in the tail of its
  datatype's `temporal-zoned` section; any other without a value,
  `"yesterday"` and the date `"2008-06-31"` among them, is in the tail of
  the `temporal` one.

So the literals, the IRIs and the blank nodes are three code ranges, the
terms of one language or one datatype are one, or up to two for `xsd:date`
and `xsd:dateTime` (without and with a timezone), and inside a valued part a
range of values is a range of codes. Thirteen terms, with `xsd:` for
`http://www.w3.org/2001/XMLSchema#` (an empty cell is a null):

| code | `_dict_term` | section | part | `boolean` | `int` | `decimal` | `number` | `date` |
|---|---|---|---|---|---|---|---|---|
| 0 | `""` | `default-graph` | tail | | | | | |
| 1 | `"Alice"` | `string` | valued | | | | | |
| 2 | `"Bob"@en` | `lang-string`, `en` | valued | | | | | |
| 3 | `"true"^^<xsd:boolean>` | `boolean` | valued | `true` | | | | |
| 4 | `"9.50"^^<xsd:decimal>` | `numeric`, `xsd:decimal` | valued | | | `9.5` | | |
| 5 | `"09"^^<xsd:integer>` | `numeric`, `xsd:integer` | valued | | `9` | | | |
| 6 | `"9"^^<xsd:integer>` | 〃 | valued | | `9` | | | |
| 7 | `"30"^^<xsd:integer>` | 〃 | valued | | `30` | | | |
| 8 | `"x"^^<xsd:integer>` | 〃 | tail | | | | | |
| 9 | `"2024-05-01"^^<xsd:date>` | `temporal`, `xsd:date` | valued | | | | | `19844` |
| 10 | `"12.5"^^<http://example.org/USD>` | `datatype`, `http://example.org/USD` | valued | | | | `12.5` | |
| 11 | `<http://example.org/alice>` | `iri` | valued | | | | | |
| 12 | `_:b0` | `blank` | valued | | | | | |

### 5.2 The type section map

The descriptor's `sections` lists the sections in code order, as parallel
arrays ([`WireTypeSections`](../core/src/store/layouts/dictionary/order/sections.rs#L726)).
The thirteen terms above are written with:

```json
"sections": {
  "runs":   [ { "class": "default-graph", "count": 1 },
              { "class": "string", "count": 1 },
              { "class": "lang-string", "count": 1 },
              { "class": "boolean", "column": "boolean", "count": 1 },
              { "class": "numeric", "column": "decimal", "count": 1 },
              { "class": "numeric", "column": "int", "count": 1 },
              { "class": "temporal", "column": "date", "count": 1 },
              { "class": "datatype", "column": "number", "count": 1 },
              { "class": "iri", "count": 1 },
              { "class": "blank", "count": 1 } ],
  "labels": [ "", "", "en",
              "http://www.w3.org/2001/XMLSchema#boolean",
              "http://www.w3.org/2001/XMLSchema#decimal",
              "http://www.w3.org/2001/XMLSchema#integer",
              "http://www.w3.org/2001/XMLSchema#date",
              "http://example.org/USD", "", "" ],
  "sizes":  [ 1, 1, 1, 1, 1, 4, 1, 1, 1, 1 ],
  "tails":  [ 1, 0, 0, 0, 0, 1, 0, 0, 0, 0 ]
}
```

| Field | Meaning |
|---|---|
| `runs` | the sections that follow each other with one class and one column: `class`, `column`, the one its terms' values are in (absent where the terms have none), and how many sections (`count`) |
| `labels` | each section's language tag or datatype IRI, as spelled; empty in the classes that have neither (`default-graph`, `string`, `malformed`, `iri`, `blank`, `foreign`) |
| `sizes` | each section's number of terms, one at least. A section's first code is the sum of the sizes before it, so the sections tile the codes without a gap or an overlap |
| `tails` | how many of a section's terms are in its tail: its last ones |
| `long_fractions` | the positions of the `xsd:decimal` sections that hold a valued term with a fraction of more than 15 significant digits, which no double holds exactly; written only when there is one |

A reader refuses at open a map whose arrays differ in length, an empty
section or run, a tail larger than its section, classes out of order, labels
of one class not strictly ascending as bytes, a class or a column it does not
know, and a section that names another column than its class and label give
([`from_wire`](../core/src/store/layouts/dictionary/order/sections.rs#L587)).
It holds the map for the store's lifetime, resident or file-backed: a term's
section and part, a class's or a datatype's codes and the kind ranges are
read off it with no term read. The public form is
[`TypeSectionMap`](../core/src/store/layouts/dictionary/order/sections.rs#L126),
from `DictSnapshot::sections` and `DictReader::sections`
([matching.md §15.4](matching.md#154-predicates-and-the-dictionary-handle)).

### 5.3 The value columns

Beside `_dict_term` the child holds one nullable field for each column its
terms fill, in this order. A column no term fills is not written.

| Field | Type | `kind` in the inventory | `rule` | Row *i* holds, where term *i* is valued |
|---|---|---|---|---|
| `boolean` | `bool` | `nullable-bool` | `xsd-boolean` | the `xsd:boolean` it spells: `true` or `1`, `false` or `0` |
| `int` | `i64` | `nullable-i64` | `xsd-integer` | the integer a literal of one of the 13 XSD integer types spells, within its type's bounds and 64 bits |
| `decimal` | `decimal(p, s)` | `nullable-decimal`, with `precision` and `scale` | `xsd-decimal` | the `xsd:decimal` it spells, of at most 18 fraction digits and below 10^20 in magnitude. `p` and `s` are the smallest that hold the file's decimals, 38 and 18 at most |
| `float` | `f32` | `nullable-f32` | `xsd-float` | the finite `xsd:float` it spells |
| `double` | `f64` | `nullable-f64` | `xsd-double` | the finite `xsd:double` it spells |
| `number` | `f64` | `nullable-f64` | `spelled-number` | the finite number the lexical form of a literal of any other datatype spells in `xsd:double`'s grammar |
| `datetime` | `i64` | `nullable-i64` | `xsd-datetime-micros` | the `xsd:dateTime` it spells, in microseconds from 1970-01-01T00:00:00: the instant in UTC with a timezone, the local time without one |
| `date` | `i32` | `nullable-i32` | `xsd-date` | the day the `xsd:date` it spells names, as written, in days from 1970-01-01, whatever its timezone |
| `tz_offset` | `i16` | `nullable-i16` | `xsd-timezone` | the timezone it spells, in minutes east of UTC, -840 to 840: 0 for `Z`, `+00:00` and `-00:00` |

Row *i* of a column is null unless term *i* is in the valued part of a
section that names the column
([`ValueColumn`](../core/src/store/layouts/dictionary/order/sections.rs#L25)).
No section names `tz_offset`: the valued terms of a `temporal-zoned` section
fill it beside `date` or `datetime`, and no other term does. The values of a
section's column ascend over its valued part, but for the `date` values of a
`temporal-zoned` section, which may descend: what ascends there is the first
moments the two columns give together ([§5.1](#51-the-order)).
The numeric values are the ones a numeric comparison reads from the term
([matching.md §15.4](matching.md#154-predicates-and-the-dictionary-handle)).
The field's `rule` names which terms have a value in the column and what
that value is; with the type section map it is the contract a reader reads
the values by. A reader refuses at open, whether or not it reads the columns
([`declared`](../core/src/store/layouts/dictionary/values.rs#L744)):

- a field beside `_dict_term` that is none of these columns, or of another
  type than its column's;
- a column whose `rule` is not the one above, or is missing;
- a type section map whose valued terms fill a column the child does not
  hold.

### 5.4 How it is stored

The term column is FSST-compressed **at the source**, in independent windows of
65,536 terms ([`DICT_CHUNK_ROWS`](../core/src/store/layouts/dictionary/storage/mod.rs#L42)),
each an FSST array that carries its own symbol table, trained on the
window's terms ([serialization.md §7](serialization.md#7-columns-per-layout)).
A reader decodes every window with the table it carries, so windows that
share one table read the same way. A window's term lengths, the FSST
array's lengths child, are bit-packed at the width of its longest term,
one bit at least (one FastLanes node, no patches), rather than kept as
32-bit integers; this crate's reads find each term through its codes and
never read them. The child is written
through its own strategy ([`dict_child_strategy`](../core/src/io/container/sources.rs#L448)):
a Struct whose every field is a Chunked layout of Flat leaves, written as
handed over.

- **`_dict_term`: one leaf per window, written verbatim** — no sampling, no
  re-encoding, and no zone map: in this order a window's first and last term
  are not the least and the greatest of its bytes.
- **A value column: a leaf is all nulls or all values**
  ([`PieceStrategy`](../core/src/io/container/pieces.rs#L34)). The values of a
  valued part are cut where the part ends and where a term window does, and
  each run is compressed by the store's compressor into one leaf; the nulls
  between two runs, across any number of windows, are one constant leaf of a
  few bytes. A reader accepts leaves cut anywhere, mixed ones included.

**The window bounds.** Beside the child the store holds the optional
`dictionary:windows` component (`role: other`, implementation
`window-bounds`, version 1, `required: false`): a struct of two non-nullable
`Utf8` columns, `first` and `last`, one row per window of the term column, in
one leaf ([`bounds.rs`](../core/src/store/layouts/dictionary/bounds.rs)).
A reader that finds none, or one with another number of rows than the term
column has leaves, reads each window's two terms from the window instead; a
newer version of the component is skipped the same way.

**Reading it from a file.** A file store is memory-mapped
([`from_file`](../core/src/store/persist/open/file.rs#L75)) and the dictionary stays in
its child
([`FileBackedDict`](../core/src/store/layouts/dictionary/file_backed/mod.rs#L203)).
At open the handle reads the window bounds — one small leaf — and keeps, per
window, its leaf and its first and last term, beside the type section map.
Windows whose bounds are not in the dictionary's order fail the open.

- **term → code** (`encode_exact`, `lower_bound`, `prefix_range`): the type
  section map gives the codes the term can be at: its section's valued part
  or its tail, or no code where the dictionary has no such section, and then
  no term is read. A term that has a value is first sought by it: the
  windows' first and last terms give their values with no read, so the
  terms of that value are read off them or lie in one window, where the
  section's value column (a zoned date's two) is searched in the leaves of
  that window's rows
  (the value leaves, below), and only the terms of that value are
  decompressed, to tell their spellings apart. For any other term a binary
  search over the window bounds picks
  one window, which comes from the window cache (below) and is searched in
  two steps, decompressing one term per step (FSST is not order-preserving)
  and comparing it by its key: first its search samples, every 512th term,
  each held decoded once a search has decompressed it while the window's room
  of 128 bytes a sample lasts
  ([`SearchSamples`](../core/src/store/layouts/dictionary/window_search.rs#L231)),
  then the run of at most 511 terms between two. With the samples held, a
  lookup decompresses nine terms at most, where a bisection of a whole
  65,536-term window takes sixteen, and a cold one no more than that
  bisection. A window's first or last term, and a term falling between
  windows, read no leaf. A match resolves its bound terms concurrently
  ([matching.md §3](matching.md#3-stage-a--prepare_pattern)).
- **code → term** (`decode`, `decode_many`): the codes are grouped by
  window in one counting pass, not a sort; each touched window comes from the
  window cache, once per batch in any order and with repeats, and only the
  asked rows are decompressed.
- **A chunk's rows** decode in place, as against a resident dictionary
  ([`decode_file_backed`](../core/src/store/layouts/dictionary/codec/file.rs#L121)):
  each window the chunk's codes fall in is taken once from the window cache,
  rebuilt on a miss by a segment read that completes at once over a mapping,
  and held until the chunk is decoded, and each row's terms are decompressed
  from it, a column's repeated codes remembered as a resident decode
  remembers them. The held windows stay
  within the window cache's budget. A chunk whose codes span more windows
  than that decodes as a code → term batch instead: its distinct codes,
  sorted, read window by window. So does every chunk of a dictionary whose
  segment reads have had to wait, which a mapped file's never do.
- **The window cache** holds the windows a file-backed dictionary rebuilt. A
  window missing from it is rebuilt over its mapped segment (metadata over the
  bytes, nothing decompressed), its FSST code offsets are read once as 32-bit
  values (a 32-bit offsets array is used in place; any other width is
  converted to 32 bits in a copy, where an offset no `u32` holds fails the
  read as a deserialization error), and it is kept; a repeated probe or
  decode of that window skips the rebuild. Its size is bounded per opened file
  (see the table in [§8](#8-reading-a-file)).
- **The value leaves.** The value columns stay in the file, each one's flat
  leaves listed at open with no read. A leaf is decoded where a lookup or
  a verdict needs the values of its rows, or a read by code asks for them:
  the leaf of the window a valued term's search lands in, the leaves where
  the code ranges of a numeric comparison end, the leaf of a candidate its
  own value decides, and the leaves that hold the values of the codes asked
  for, a call reading each leaf it needs once
  ([matching.md §15.4](matching.md#154-predicates-and-the-dictionary-handle)).
  A search of a section's values asks the window bounds first, so it reads
  the leaves of one window's rows at most: one leaf, in a file this crate
  wrote. The dates with a timezone sort by their first moments, so a search
  of them reads the leaves of both `date` and `tz_offset` there: one leaf of
  each. Decoded leaves are kept in a cache of their own, bounded per opened
  file (see the table in [§8](#8-reading-a-file)); a leaf whose values are
  at other rows than its valued terms' fails the read.
- The kind ranges are read off the type section map; the operating system's
  page cache holds the pages the reads touched.

A child whose layout shape the window search cannot address is lifted into
memory at open, as is one whose value columns give no flat leaves of their
values. So is every dictionary of a store loaded whole
(`from_file_in_memory`, Python's `in_memory=True`, `from_bytes`): one scan of
the term column keeps every window FSST-compressed, and one scan of each
value column reads its values, eight bytes a valued term at most (sixteen a
decimal, ten a dateTime with a timezone). The load checks that each column
holds a value at the rows of its valued terms and nowhere else, and as many
values as the map names. A resident dictionary looks a term up as a
file-backed one does, over its chunks' first and last terms and their
samples, a term with a value sought by it in its section's column, held
whole, which gives the run of the terms of that value with no term read.
Code → term is a positional read.

---

## 6. The index children

Each secondary index persists as one or two auxiliary children, all written
`required: false` (a reader that ignores them still answers every query, only
slower) and `sorted: true`. Each child is globally sorted by its row order
below, by definition: readers binary-search it without checking.

| Child | Index | `implementation` | Columns | Row order | Answers |
|---|---|---|---|---|---|
| `index:posg` | `secondary-by-copy` | `secondary-by-copy/posg` | `s`, `p`, `o`, `g`, `rid` | `(p, o, s, g)` | bound `p`; bound `p` **and** `o` in one prefix search |
| `index:ospg` | `secondary-by-copy` | `secondary-by-copy/ospg` | `s`, `p`, `o`, `g`, `rid` | `(o, s, p, g)` | bound `o` |
| `index:ref-o` | `secondary-by-reference` | `secondary-by-reference/o` | `val`, `rid`; `g` under `Dictionary` | `val`, then `rid` | bound `o` |
| `index:ref-p` | `secondary-by-reference` | `secondary-by-reference/p` | `val`, `rid`; `g` under `Dictionary` | `val`, then `rid` | bound `p` |

Shared rules:

- **Term encoding follows the layout**: `Utf8` strings under `Default` and
  `TypedObject` (a `TypedObject` object appears as its full N-Triples term),
  `u64` codes under `Dictionary`. `rid` is always a non-nullable `u64`
  ([`RowId`](../core/src/store/schema.rs#L78)), under every layout; a child
  whose `rid` is an integer of any other width is refused at open
  ([`check_id_columns`](../core/src/store/persist/open.rs#L38)): rebuild such a store
  from its RDF source.
- **Row ids do not limit a store.** A `u64` row id numbers more rows than any
  store holds. The builds still number rows with checked arithmetic — up
  front for the in-memory builds
  ([`check_indexed_rows`](../core/src/store/indexes/mod.rs#L161)), row by row
  in the out-of-core merge ([`next_row_id`](../core/src/store/indexes/mod.rs#L175))
  — and refuse a store whose ids would run past the last one with a
  serialization error, rather than let an id wrap.
- **`rid` is the quad's row id in the quad table.** That is what lets a match
  resolved through an index compose with row selections and further matches
  without renumbering anything ([matching.md §1](matching.md#1-what-a-match-produces)).
- **One row per quad.** A child whose row count differs from the quad table's
  fails the open ([`check_component_rows`](../core/src/store/indexes/components.rs#L76)).
- **A bound graph is never a key an index is searched by** (it is the last
  key of both copy orders, and a reference child's `g` is no key), and neither
  index answers a bound-subject pattern — the sorted quad table is the better
  path there.
- **A `{val, rid}` child is ordered by `(val, rid)`**: inside one value's run
  the row ids ascend, so a window over a located run reads only its own rows
  ([matching.md §15.2](matching.md#152-window-size_capped-exists)), and a
  read of the run takes its row ids as they come, sorting none.
- **Under `Dictionary`, a reference child also holds `g`**: the graph code of
  the quad its `rid` names, the default graph's code included, zoned with the
  recorded graphs (`vortexrdf.value_counts`) as every graph column is. A
  by-reference run checked against a graph reads these contiguous rows
  instead of the quad table's `g` at scattered row ids. Readers find the
  column by name; a child without it holds `{val, rid}`, and a run of it
  checks a bound graph at the quad table's rows, by the quad table's own
  zones there. The string layouts' children hold `{val, rid}`.

Both copy families keep the same column names; the child's *identity* says
which order its rows are in. Inside a lead-column run the next key is itself
sorted — that is what a `(p, o)` prefix search relies on — and the copies hold
whole quads, so a match they resolve can be *served* from the copy's own
contiguous run instead of gathering the quad table at scattered row ids
([matching.md §8.4](matching.md#84-serve-plans-side-by-side)). A served read
takes the copy's `s`, `p`, `o` and `g` only; its `rid` is read where a view
needs base row ids, such as a keep that lists its rows or a chained match. The
`{val, rid}` children hold no quads to serve from; their answer is always the
row ids.

On a file-backed store an index child is never lifted into memory. Under the
`Dictionary` layout its run is located by binary-searching the child's
encoded chunks through the chunk probes of [§4](#4-the-quad-table)
([`locate_component_run`](../core/src/store/indexes/file.rs#L46)): a
located run of at most `LOCATED_POINT_READ_MAX_ROWS` rows is point-read, a wider
one is read as a scan of exactly that row range. A run the probes cannot
locate — a string-keyed child under the other layouts — is answered by a
pushed-down `val == probe` scan of the child
([matching.md §8](matching.md#8-the-index-resolvers)). A count of a reference
child's located run, on a view nothing else restricts, is the run's width: no
row id is read.

---

## 7. A worked example

The four quads

```turtle
@prefix ex: <http://example.org/> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

ex:alice a foaf:Person ;
   foaf:name "Alice" .

ex:bob a foaf:Person ;
   foaf:knows ex:alice .
```

sorted by `(s, p, o, g)` (`<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>`
sorts before `<http://xmlns.com/…>`), are the rows:

| row | s | p | o | g |
|---|---|---|---|---|
| 0 | `ex:alice` | `rdf:type` | `foaf:Person` | `""` |
| 1 | `ex:alice` | `foaf:name` | `"Alice"` | `""` |
| 2 | `ex:bob` | `rdf:type` | `foaf:Person` | `""` |
| 3 | `ex:bob` | `foaf:knows` | `ex:alice` | `""` |

Under the `Default` layout that table *is* the quad-source child. Under the
`Dictionary` layout the `dictionary` child holds the terms in its order (the
default graph's `""`, the literals, then the IRIs by their text:
[§5.1](#51-the-order)), and the quad-source child holds their positions,
sorted as codes:

| code | `_dict_term` |
|---|---|
| 0 | `""` |
| 1 | `"Alice"` |
| 2 | `<http://example.org/alice>` |
| 3 | `<http://example.org/bob>` |
| 4 | `<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>` |
| 5 | `<http://xmlns.com/foaf/0.1/Person>` |
| 6 | `<http://xmlns.com/foaf/0.1/knows>` |
| 7 | `<http://xmlns.com/foaf/0.1/name>` |

| row | s | p | o | g |
|---|---|---|---|---|
| 0 | 2 | 4 | 5 | 0 |
| 1 | 2 | 7 | 1 | 0 |
| 2 | 3 | 4 | 5 | 0 |
| 3 | 3 | 6 | 2 | 0 |

and its `stats:predicates` child counts the three predicates
([§3.2](#32-the-predicate-counts)):

| p | rows | subjects | objects |
|---|---|---|---|
| 4 | 2 | 2 | 1 |
| 6 | 1 | 1 | 1 |
| 7 | 1 | 1 | 1 |

so a view of `(? rdf:type ? ?)` reports two distinct subjects and one
distinct object, exactly: its object repeats in every row.

With `secondary-by-copy`, the two copies (codes shown; strings under the other
layouts):

| `index:posg` | s | p | o | g | rid |   | `index:ospg` | s | p | o | g | rid |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| | 2 | 4 | 5 | 0 | 0 | | | 2 | 7 | 1 | 0 | 1 |
| | 3 | 4 | 5 | 0 | 2 | | | 3 | 6 | 2 | 0 | 3 |
| | 3 | 6 | 2 | 0 | 3 | | | 2 | 4 | 5 | 0 | 0 |
| | 2 | 7 | 1 | 0 | 1 | | | 3 | 4 | 5 | 0 | 2 |

With `secondary-by-reference`:

| `index:ref-o` | val | rid | g |   | `index:ref-p` | val | rid | g |
|---|---|---|---|---|---|---|---|---|
| | 1 | 1 | 0 | | | 4 | 0 | 0 |
| | 2 | 3 | 0 | | | 4 | 2 | 0 |
| | 5 | 0 | 0 | | | 6 | 3 | 0 |
| | 5 | 2 | 0 | | | 7 | 1 | 0 |

The pattern `(? ? ex:alice ?)` becomes: code of `<http://example.org/alice>`
= 2 → binary search `index:ref-o`'s `val` for 2 → position 1 → `rid` 3 → row 3.
Each `g` is the graph of the row its `rid` names, here the default graph's
code, 0: a pattern that also binds the graph checks it at position 1 itself.

---

## 8. Reading a file

| Step | What is read |
|---|---|
| `from_file` | maps the file and reads its tail: postscript, footer, dtype, layout tree with its JSON inventory. Every descriptor is classified; an unknown required one fails here. Under `Dictionary`, the dictionary's type section map comes with the inventory and its window bounds are read ([§5.4](#54-how-it-is-stored)). Index children are not touched; the predicate counts, where read ([§3.2](#32-the-predicate-counts)), are read whole. |
| `from_file_in_memory` | everything, through the file reader rather than a mapping: quad rows, dictionary, index children and predicate counts are loaded into memory, so the store never reads the file again |
| a query | the zone-map tables the filter needs, the chunk leaves a probe bisects, then the leaves of the rows the scan finally decodes — or, on a served match, the index child's own run |
| `size()` on a pending filter | statistics and filter masks only; no row is projected |
| `from_bytes` / `fromBytes` | everything: the quad table is scanned into memory, the subject stamp is restored from `quads_sorted`, the dictionary is lifted (its terms still FSST, its value columns read), and each index child is adopted by its reader with nothing read but its code columns' zone tables — it is scanned and canonicalized on its first use; the predicate counts are read whole |

**The mapping model.** A file store is memory-mapped (`memmap2`, through
Vortex's `open_buffer`): a segment read is a slice of the map, so the pages a
query touches stay in the kernel's page cache — counted as file-backed RSS
(`RssFile`) and reclaimable — while the process's anonymous memory holds what
a call is working on and the bounded structures below. Residency is the
kernel's decision; no segment cache sits in between.

What a file store keeps for its lifetime, and what bounds it. The opened handle
([`NativeStoreFile`](../core/src/store/persist/native_file.rs#L44)) and the file-backed
dictionary handle
([`FileBackedDict`](../core/src/store/layouts/dictionary/file_backed/mod.rs#L203))
keep:

| Kept | Bound |
|---|---|
| the reader tree (the quad table's reader and one reader per component), the quad table's split ranges, its four code columns' exact bounds as the footer keeps them | the file's layout; the reader tree is replaced whenever the bound filter trees below are cleared |
| per-column chunk-probe handles with the probes of the leaves they fetched, so a repeated location skips the layout walk and the leaf rebuilds | one handle per column; per fetched leaf, a probe over mapped bytes |
| pruning envelopes per filter shape | 512 entries, cleared wholesale at the cap |
| the zone maps of the columns located runs check, a reference index's run checks its graph in, a keep's pass tests and a file filter's every-row step reads (each zone's `max` and `min`; a string column's cut to 64 bytes, with the zone's null count, a column written as one constant mapped from its one segment) and, for a graph column (a reference child's `g` among them), each zone's recorded graphs with their rows (`vortexrdf.value_counts`, decoded once), read on first use | two `u64` per 8,192-row zone of each code column read, two bounds of up to 64 bytes and a null count per zone of a string column read; for a graph column, up to 16 `(code, rows)` pairs of 16 bytes per zone and a 16-byte slot per zone, about 270 bytes a zone at most |
| bound filter trees, one per filter shape, so Vortex's identity-keyed reader caches hit | 4,096 entries, cleared wholesale at the cap; a clear retires the reader tree, and the caches go with its readers once no view holds one |
| the dictionary readers in the reader tree (vortex-layout's, one per dictionary layout a read reaches): each keeps its layout's values behind a `vortex.shared` wrapper, whose cache keeps their decoded copy once Vortex decodes the column, and, per filter expression evaluated on the column, that expression's result over the values | per dictionary layout, its values decoded, 8 bytes an entry and at most 65,535 entries a table, once Vortex has decoded the column (a probe read never does). It grows with the dictionary-encoded data the reads decode; nothing caps or reports it, and it goes with the reader tree |
| the dictionary child's reader, the window leaf layouts, the dictionary's window bounds ([§5.4](#54-how-it-is-stored)) and its type section map, with the kind ranges read off it | two terms per 65,536-term window; per section, its label and a few integers |
| the predicate counts, read at open ([§3.2](#32-the-predicate-counts)) | 32 bytes for each predicate the quads hold, shared by every view of the store |
| the rebuilt dictionary windows (FSST, code offsets as 32-bit values), so a repeated probe or decode of a window skips the rebuild | [`WINDOW_CACHE_BYTES`](../core/src/store/layouts/dictionary/file_backed/cache.rs#L20) (4 MiB) per opened file, charging each window its code offsets at 4 bytes each, the most its search samples may take (152 bytes a sample, 127 samples in 65,536 terms: about 19 KiB) and [`WINDOW_ENTRY_OVERHEAD`](../core/src/store/layouts/dictionary/file_backed/cache.rs#L26) (4 KiB); least recently used evicted; an FSST window of 65,536 terms is charged about 280 KiB, so 14 fit. For a memory-mapped file store, which every `from_file` store is, the code bytes are slices of the map, so the charge bounds the heap the cache holds |
| the value leaves a file-backed dictionary decoded for a lookup, a verdict or a read by code ([§5.4](#54-how-it-is-stored)), so a repeated search or read of a column's values skips the read and the decode | [`VALUE_CACHE_BYTES`](../core/src/store/layouts/dictionary/file_backed/values.rs#L46) (4 MiB) per opened file, beside the window cache's, charging each leaf its values' bytes (8 a value; 16 a decimal, 4 a float or a date, 2 a timezone, 1 a boolean) and [`VALUE_ENTRY_OVERHEAD`](../core/src/store/layouts/dictionary/file_backed/values.rs#L51) (256 bytes); least recently used evicted; a leaf holds one window's values at most, 512 KiB of integers or doubles and 1 MiB of decimals, so seven or three fit |

Keeps (`VALUES`, FILTER code sets) never become filter expressions, so the
two memos only see a workload's pattern shapes. Apart from the dictionary
readers' copies, which are Vortex's own, the search samples a dictionary
window holds for its lookups and the value leaves a file-backed dictionary
decoded (§5), no count, decode or predicate result is cached.

An in-memory store (`from_file_in_memory`, `from_bytes`, or a build) keeps
the same statistics of its quad table beside its rows, built once: the zone
map of each code column (`s`, `p`, `o`, `g`: each zone's `min` and `max`,
two `u64` per 8,192-row zone), the graph column's recorded graphs per zone
(up to 16 `(code, rows)` pairs), and each code column's exact smallest and
largest code, its zones' folded. Under the string layouts it keeps each
string column's zone map instead (each zone's bounds cut to 64 bytes and its
null count, as the file's zone table records them, a column written as one
constant mapped from that value) and the typed object's kind's exact
bounds. A load reads them from the file's zone tables, a build takes them in
the pass that compresses its columns ([serialization.md §10](serialization.md#10-adopting-a-build-in-memory)). A
query computes its residual's zone classes from them and keeps nothing.
Each index component keeps the zone maps of its code columns the same way
(a Dictionary store's: `s`, `p`, `o` and `g` of a copy child, `g` of a
reference child that holds one; a string layout's: a copy child's string
`g`), the graph column's with its recorded graphs: a build takes them in
the pass that compresses the component, `from_file_in_memory` reads them
from the child's zone tables, and `from_bytes` reads them at adoption, the
component's rows still unread. A located run of the component classes its checks and keeps
by them, as on file, and a run bound to a graph checks it inside the
component, zone by zone
([matching.md §6.2](matching.md#62-secondary-index-routing)), and keeps only
its matches, with the view's ids. It keeps the predicate counts as a file
store does: a build's counted as it sorts its quads, a load's read from the
file.

**Scans.** A scan read to completion into one array is driven by what its
splits cost. An index child's row-id scan always runs inline on the calling
task: zone maps prune almost every split, and a located run is sliced out of
the row-id column, so there is no work to spread. An exact selection of rows
is first offered to the reads by id: point reads through the chunk probes, or
takes from their leaves for sparse ids; the code reads of one run of rows that
no filter waits on read it through the probes of the leaves it spans, as a
located run is read
([matching.md §11](matching.md#11-what-the-derived-view-costs-at-read-time)).
A row scan — the reads that
materialize a view's rows: serialization and the `from_file_in_memory` load,
and `code_columns_gathered` where those reads decline — filters and decodes
per split: one of a single split ([`MAX_INLINE_SPLITS`](../core/src/store/scan/file_scans.rs#L52))
runs inline, one of two or more is spawned across the runtime's workers.
Without a Tokio runtime these scans run inline. A one-shot read under a
pending filter of code equalities over columns with chunk probes evaluates
the filter's masks first instead, split by split under the same rule, each
split testing the equalities in the order of their observed selectivity (a
prior of `s`, `o`, `p`, `g` until every one has been tested), then reads the
rows they keep point by point, by a take, or by projecting each split at its
mask
([matching.md §11](matching.md#11-what-the-derived-view-costs-at-read-time)).
A filter evaluated over every split it touches, with no order to stop in —
an uncapped count of a filtered view, a `keep`'s pass over a column — spawns its splits from two up: each split's
evaluation decodes and compares its rows, work that outlasts waking a
worker.
The reads that decode quads (`quads_vec`, `shared_quads_vec`, and the
streaming reads: `quads()` and its twins, the N-Triples/N-Quads export) drive
a scan's splits themselves: every split is spawned across the runtime's
workers whatever their count, up to four per core ahead of the consumer, and
polled inline without a Tokio runtime; over a pending filter of code
equalities, the split reads that evaluate its masks a split at a time read
the rows they keep. A split's
task decodes its chunk, except under a file-backed dictionary: there a scan's
chunks leave their split tasks undecoded, as their code columns, and decode
as the stream reaches them, each decode spawned onto the runtime,
[`STREAM_DECODE_AHEAD`](../core/src/store/read/quads/file.rs#L305) (2) of them in
flight ahead of the consumer, or on the stream itself without a runtime. The
splits ahead of the consumer hold codes, so a scan holds at most two chunks of
decoded terms beyond the one the consumer holds, whatever the core count.
The split reads that evaluate a filter's masks await the dictionary's reads
inside the read; there a file-backed chunk of fewer than 1,024 rows decodes
at the consumer, against the windows its core has in cache, where a worker
would gain it no parallelism.

**Platforms and limits.** Mapping works on Linux, macOS and Windows. A store
file is read in place while open: truncating or rewriting it in place is
unsupported (the mapped pages would fault: SIGBUS on Unix). Replacing it by
rename, as every writer of this crate does
([serialization.md §9](serialization.md#9-writing-the-container)), is fine on
Unix — the open store keeps reading the old file — and refused on Windows
while any store maps the file. Network filesystems are unsupported for
mapping.

---

## 9. The in-memory twin

A store in memory holds the same three pieces the file does, in the forms the
read paths are written against: its source (the selection and the in-memory
backend, [`MemoryBase`](../core/src/store/view/mod.rs#L74)) and
its layout:

| In the file | In memory |
|---|---|
| `quad-source` child | `base: ArrayRef` — one struct, columns in the *compressed-resident* form. A build's: each `u64` code column `Constant`, `RunEnd` or bit-packed, behind a `vortex.shared` wrapper whose cache holds the decoded primitive once a bulk read needs it. A load's (`from_file_in_memory`, `from_bytes`): the columns as the file's readers hand them out, in the file's encodings (`from_file_in_memory` decodes the integer columns no probe binds); a dictionary-encoded chunk's values stay behind the `vortex.shared` wrapper vortex-layout's dictionary reader puts them in, whose cache keeps their decoded copy for the store's lifetime once Vortex decodes the column ([§8](#8-reading-a-file)) |
| `quads_sorted` | the `IsSorted` stamp on the `s` column |
| `index:*` children | `components: Arc<[IndexComponent]>` — the same rows under the same column names, in their key order; adopted from bytes they stay deferred until first use |
| `dictionary` child | `ResolvedLayout::Dictionary(DictAccess::Resident \| FileBacked)` — in memory, or read in place for a file store. A resident dictionary keeps its type section map, each chunk's first and last term, its value columns' values (eight bytes a valued term at most, sixteen a decimal), and from a chunk's first lookup its search samples ([§5.4](#54-how-it-is-stored)): at most about 19 KiB a 65,536-term chunk |
| `stats:predicates` child | `predicate_stats: Option<Arc<PredicateStats>>` — each predicate's counts, shared by every view; a view whose match bound a predicate keeps that predicate's |
| footer segment map | the leaves a read slices out of the mapped file |
| — | `probes: StructProbes` — encoded-search probes resolved once over the base's columns, shared by every view |
| — | the source's `selection` and the base's `serve` — a view's restrictions ([matching.md §1](matching.md#1-what-a-match-produces)) |

A file-backed store (its source's `Backend::File`, a
[`FileBase`](../core/src/store/view/file.rs#L19)) holds none of the rows: the
file handle, a pushed-down filter and an optional serve plan, beside the
source's selection. Its index data stays in the index children
and is reached by chunk probes and pushed-down scans; a `FileBase`
structurally cannot carry in-memory components.

---

## 10. What a file must satisfy

The contract a foreign writer has to honor for this crate's readers to answer
correctly — every one of these is something a reader trusts rather than
checks:

1. The root layout id is `vortex-rdf.store.v2`; child 0 is the quad table and
   carries the root's dtype and row count; every further child matches its
   descriptor's dtype, in inventory order.
2. The inventory is JSON with `version: 1`; component names are unique and
   never `quad-source`; field kinds are `u32`, `u64` or `utf8`, all
   non-nullable, and the nullable kinds of a dictionary's value columns
   ([§5.3](#53-the-value-columns)). Under `Dictionary` every code column — `s`, `p`, `o`, `g`
   of the quad table and of the copy children, `val` and `g` of the
   reference children — is `u64`, and under every layout so is each index
   child's `rid`.
3. Terms are spelled in N-Triples form; the default graph is the empty string
   — in the quad columns, the dictionary and the index children alike.
4. `quads_sorted: true` only when the rows are in global `(s, p, o, g)` order
   — a true claim licenses the prefix probe on every bound role; a false one
   returns wrong matches.
5. Every index child's rows are in its key order (§6) globally, not merely
   within each chunk; a reference child's order is `(val, rid)`. Readers
   binary-search them without checking, so a writer that writes one out of
   order writes a wrong file and gets wrong matches. Write `sorted: true`:
   the term resolvers of 0.14 and earlier search a child only when it is
   set.
6. Under `Dictionary`: a `dictionary` child with implementation
   `sorted-terms-fsst-v1`, version 3, `required: true`, holding every code's
   term at its row, each term once, in the order of [§5.1](#51-the-order);
   a type section map that names in code order the section of every term,
   with its size and its tail ([§5.2](#52-the-type-section-map)); and, for
   each value column a valued term fills, a field holding at that term's row
   the value its rule gives the term, and a null at every other row
   ([§5.3](#53-the-value-columns)). Readers find a term by the map and the
   order and check neither against the terms, and a load checks only at
   which rows a column holds values: a term out of order, or in another
   section than the map says, is a term the lookups miss, and so is a
   valued term beside a wrong value. A `dictionary:windows` child, where
   written, says `required: false` and holds each leaf of the term column's
   first and last term, in leaf order; readers check that the bounds ascend
   and trust the rest.
7. Index children hold exactly one row per quad, `rid` addressing quad-table
   rows; unknown index slugs must be `required: false`.
8. The quad table holds each quad once, and a reference index's children are
   in `(val, rid)` order. A reference child may omit `g`; where it holds one
   (under `Dictionary`), its value at each row is the `g` of the quad-table
   row its `rid` names. Readers count and window by these, and take a
   value's row ids in that order, without checking: a wrong `g` gives a
   graph-bound by-reference match wrong rows, and rids out of order within
   a value give wrong matches.
9. On every `g` column (the quad table's and each index child's), each
   zone's `vortexrdf.value_counts` record lists every value the zone holds
   with its rows: values strictly ascending, each count above zero, the
   counts summing to the zone's rows, at most 16 values, and null past them.
   The general match's pruning trusts the values as written (a zone whose
   list lacks a code is skipped); located runs and the in-memory residual
   also check the rest, and leave a record they reject to the zone's bounds.
10. Every `utf8` column holds valid UTF-8, and an FSST term chunk's 32-bit
   code offsets are non-negative: readers take stored terms as UTF-8 and those
   offsets as written, unchecked, so a store file is trusted input, and a
   corrupt or crafted one is outside this contract.
11. A `stats:predicates` child, where written, says `required: false`
   (0.16 and earlier fail the open on a required component they do not
   know) and holds, for each predicate code the quad table holds, that
   predicate's exact quads, distinct subjects and distinct objects.
   Readers check its shape, its codes' order, each count's range and that
   its quads sum to the table's rows; the rest they trust: a wrong count
   misleads a query planner's estimates and can be the count, and the
   statistics' exact rows, of a match no index answers binding only its
   predicate over every quad, but never changes the quads a read returns.

Anything a reader cannot interpret and that is marked `required` fails the
open rather than being read around.

---

## 11. Constants

| Constant | Value | Defined in |
|---|---|---|
| `STORE_LAYOUT_ID` | `vortex-rdf.store.v2` | [`container/mod.rs`](../core/src/io/container/mod.rs#L31) |
| `STORE_METADATA_VERSION` | 1 | [`wire.rs`](../core/src/io/container/wire.rs#L19) |
| row block / zone size | 8,192 rows — the block a written column is repartitioned into, and its zone-map granularity (Vortex's default write strategy, kept) | [`ZONE_ROWS`](../core/src/zone_stats/zone_map.rs#L27) |
| data block target | ~1 MiB (Vortex's default); ~2 MiB for an id column (a term code or a row id) that does not dictionary-encode | [`ONE_MEG`](../core/src/io/container/sources.rs#L113), [`child_strategy`](../core/src/io/container/sources.rs#L168) |
| `DICT_CHUNK_ROWS` | 65,536 terms per FSST window and leaf | [`storage/mod.rs`](../core/src/store/layouts/dictionary/storage/mod.rs#L42) |
| `WHOLE_RUN_MIN_ROWS` | 64 rows — a read of runs of rows (`RunReads`: the runs a keep's searches found, as a window in memory or a batch on file cuts them, planned once for every column read at them) takes each of at least this many rows whole, in one pass (on file a leaf's piece at a time), and each stretch of shorter ones between them at their rows, listed once, in one batched read (on file a leaf's share of them at a time), which unpacks each chunk the stretch touches once, where a whole read costs a call a run ([matching.md §15.1](matching.md#151-keep--a-code-set-or-range-per-column)) | [`runs.rs`](../encoded-search/src/runs.rs#L12) |
| `WINDOW_CACHE_BYTES` | 4 MiB per opened file: what a file-backed dictionary's window cache may hold, and a chunk decode hold in place, each window charged its code offsets, the most its search samples may take, and `WINDOW_ENTRY_OVERHEAD` ([§8](#8-reading-a-file)) | [`cache.rs`](../core/src/store/layouts/dictionary/file_backed/cache.rs#L20) |
| `WINDOW_ENTRY_OVERHEAD` | 4 KiB charged per cached window beyond its chunk's bytes | [`cache.rs`](../core/src/store/layouts/dictionary/file_backed/cache.rs#L26) |
| `VALUE_CACHE_BYTES` | 4 MiB per opened file: what a file-backed dictionary's decoded value leaves may hold, each charged its values' bytes and `VALUE_ENTRY_OVERHEAD` ([§8](#8-reading-a-file)) | [`values.rs`](../core/src/store/layouts/dictionary/file_backed/values.rs#L46) |
| `VALUE_ENTRY_OVERHEAD` | 256 bytes charged per kept value leaf beyond its values' bytes | [`values.rs`](../core/src/store/layouts/dictionary/file_backed/values.rs#L51) |
| `DICT_VERSION` | 3 | [`container/mod.rs`](../core/src/io/container/mod.rs#L49) |
| `DICT_BOUNDS_VERSION` | 1 | [`container/mod.rs`](../core/src/io/container/mod.rs#L62) |
| `INDEX_VERSION` | 1 | [`container/mod.rs`](../core/src/io/container/mod.rs#L66) |
| `PREDICATE_COUNTS_VERSION` | 1 | [`container/mod.rs`](../core/src/io/container/mod.rs#L79) |
| `LOCATED_POINT_READ_MAX_ROWS` | 1,024 rows — rows already located at most this many, on either backend, are read point by point through the cached probes rather than sliced, taken or scanned when a consumer asks for them, each run of consecutive rows in one pass: a served view's run, a located run's row ids and codes. On file a located run's consecutive rows are read through the probes at any length, since the alternative there is a take that decodes each chunk into scratch first, and so are a stream's chunk of the run's rows at their ids, at any count | [`selection.rs`](../core/src/store/view/selection.rs#L251) |
| `EAGER_RID_READ_MAX_ROWS` | 256 rows — a file match of a by-copy index reads a located run's row ids at once, by point reads, only up to this many; it reads them whether or not a consumer needs them (a served read, a window or a count reads none), and a wider run's ids stay deferred ([matching.md §8.2](matching.md#82-secondarybycopy--two-sorted-quad-copies)) | [`indexes/file.rs`](../core/src/store/indexes/file.rs#L34) |
| `SCATTERED_POINT_READ_MAX_ROWS` | 256 rows — rows that may lie anywhere in a base, or that a probe reads one value a call, are read point by point only up to this many, else by one Vortex take, decode or scan: a base gather's selection (`gather_by_point_reads`), whose probes may be resolved for that read alone (a served chunk's, or a store's on its first read after adopting bytes); a file's exact ids, or a range of at most this many rows, more only when few to a split (`POINT_IDS_PER_SPLIT`) ([matching.md §11](matching.md#11-what-the-derived-view-costs-at-read-time)); and an in-memory keep's row tests ([matching.md §15](matching.md#15-narrowing-beyond-a-pattern)) | [`selection.rs`](../core/src/store/view/selection.rs#L262) |
| `POINT_READ_ROWS` | 256 rows — exact row ids at most one per this many rows of the splits holding them check a pending filter by point reads, which cost about what a filtered scan spends on that many rows ([matching.md §7](matching.md#7-the-file-path)) | [`read_plan.rs`](../core/src/store/scan/read_plan.rs#L23) |
| `POINT_KEEP_MAX_ROWS` | 4,096 rows — a keep tests a selection at most this wide, and sparse as `POINT_READ_ROWS` asks, by point reads at its rows rather than a pass over the splits they touch ([matching.md §15](matching.md#15-narrowing-beyond-a-pattern)) | [`rates.rs`](../core/src/store/query/planner/rates.rs#L271) |
| `POINT_IDS_PER_SPLIT` | 16 ids — exact ids at most this many per split they touch are read point by point, where a take through the chunk probes pays a fixed cost per leaf ([matching.md §11](matching.md#11-what-the-derived-view-costs-at-read-time)) | [`read_plan.rs`](../core/src/store/scan/read_plan.rs#L34) |
| `TAKE_ROWS` | 16 rows — exact ids at most one per this many rows of their splits are taken at their rows rather than scanned | [`read_plan.rs`](../core/src/store/scan/read_plan.rs#L29) |
| `PIN_POINT_MIN_ROWS` | 64 rows — a point read of rows that passed a filter of code equalities (the rows its masks keep, the ids a window resolved it into) leaves out the columns the filter pins, as a take or a projection always does, only from this many rows ([matching.md §11](matching.md#11-what-the-derived-view-costs-at-read-time)) | [`file_exprs.rs`](../core/src/store/scan/file_exprs.rs#L101) |
| `MAX_INLINE_SPLITS` | 1 split — a split loop (a row scan, a filter's evaluation) of this many runs inline, a larger one is spawned ([§8](#8-reading-a-file)) | [`file_scans.rs`](../core/src/store/scan/file_scans.rs#L52) |
| `DEFAULT_CHUNK_ROWS` | 100,000 rows per builder chunk: an emitted chunk's size, an index child chunk's size (a producer batch size; the writer re-blocks at 8,192) | [`builders/mod.rs`](../core/src/store/builders/mod.rs#L52) |
| `DEFAULT_RUN_ROWS` | 1,048,576 entries per out-of-core spill run: quads per quad run, entries per index-family run (whose `u32` row offsets this bounds) | [`builders/mod.rs`](../core/src/store/builders/mod.rs#L60) |
| `DEFAULT_FAN_IN` | 128 runs — the most spill runs one out-of-core merge reads at once; a build of more pre-merges its oldest until 128 remain ([serialization.md §6](serialization.md#6-pipeline-b--sorted-out-of-core)) | [`builders/mod.rs`](../core/src/store/builders/mod.rs#L68) |

---

## 12. Source map

| Concern | File |
|---|---|
| Container identity, root layout vtable, component addressing | [`core/src/io/container/mod.rs`](../core/src/io/container/mod.rs), [`layout.rs`](../core/src/io/container/layout.rs) |
| Inventory descriptors and their JSON codec | [`core/src/io/container/wire.rs`](../core/src/io/container/wire.rs) |
| Write strategy, component sources | [`core/src/io/container/write.rs`](../core/src/io/container/write.rs), [`sources.rs`](../core/src/io/container/sources.rs) |
| Opening files (mapped or loaded) and bytes, roster interpretation, scan drivers, exact zone maps | [`core/src/store/persist/open.rs`](../core/src/store/persist/open.rs), [`open/file.rs`](../core/src/store/persist/open/file.rs), [`core/src/io/file.rs`](../core/src/io/file.rs), [`read.rs`](../core/src/io/read.rs), [`zone_map.rs`](../core/src/zone_stats/zone_map.rs) |
| The opened-file handle and its bounded memos | [`core/src/store/persist/native_file.rs`](../core/src/store/persist/native_file.rs), [`memo.rs`](../core/src/store/persist/memo.rs) |
| Primary column names | [`core/src/store/schema.rs`](../core/src/store/schema.rs), [`layouts/typed_object.rs`](../core/src/store/layouts/typed_object.rs) |
| Term dictionary: the order and the type section map, storage, FSST windows, value columns, window bounds, file-backed reads | [`core/src/store/layouts/dictionary/order/key.rs`](../core/src/store/layouts/dictionary/order/key.rs), [`sections.rs`](../core/src/store/layouts/dictionary/order/sections.rs), [`storage/mod.rs`](../core/src/store/layouts/dictionary/storage/mod.rs), [`values.rs`](../core/src/store/layouts/dictionary/values.rs), [`bounds.rs`](../core/src/store/layouts/dictionary/bounds.rs), [`pieces.rs`](../core/src/io/container/pieces.rs), [`term_dict.rs`](../core/src/store/layouts/dictionary/term_dict.rs), [`handles.rs`](../core/src/store/layouts/dictionary/handles.rs), [`file_backed/mod.rs`](../core/src/store/layouts/dictionary/file_backed/mod.rs), [`cache.rs`](../core/src/store/layouts/dictionary/file_backed/cache.rs), [`held.rs`](../core/src/store/layouts/dictionary/file_backed/held.rs), [`open.rs`](../core/src/store/layouts/dictionary/file_backed/open.rs) |
| Index children: schemas, sort orders, registry, adoption | [`core/src/store/indexes/copy.rs`](../core/src/store/indexes/copy.rs), [`reference.rs`](../core/src/store/indexes/reference.rs), [`components.rs`](../core/src/store/indexes/components.rs) |
| Per-predicate counts: counting, the `stats:predicates` child, the out-of-core tally and its pair runs | [`core/src/store/predicate_counts.rs`](../core/src/store/predicate_counts.rs), [`builders/predicate_tally.rs`](../core/src/store/builders/predicate_tally.rs), [`runs/pairs.rs`](../core/src/store/builders/runs/pairs.rs) |
| Chunk probes over wire-encoded leaves | [`encoded-search/src/layout/mod.rs`](../encoded-search/src/layout/mod.rs), [`bounds.rs`](../encoded-search/src/layout/bounds.rs), [`reads.rs`](../encoded-search/src/layout/reads.rs), [`leaves.rs`](../encoded-search/src/layout/leaves.rs), [`lib.rs`](../encoded-search/src/lib.rs) |
| Locating and point-reading index runs on file | [`core/src/store/indexes/file.rs`](../core/src/store/indexes/file.rs), [`rid_reads.rs`](../core/src/store/indexes/rid_reads.rs), [`scan/gather.rs`](../core/src/store/scan/gather.rs) |
| In-memory forms: compressed-resident columns, probes, view state | [`core/src/store/resident.rs`](../core/src/store/resident.rs), [`probes.rs`](../core/src/store/probes.rs), [`view/mod.rs`](../core/src/store/view/mod.rs) |
| Session: registered encodings and zone aggregates | [`core/src/session.rs`](../core/src/session.rs) |
