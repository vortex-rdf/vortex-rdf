# Anatomy of a `.vortex` store file

[Guide index](README.md) · [Building a store](serialization.md) · [Source map](#12-source-map)

A store is one Vortex file containing a quad table and, depending on the
build options, a term dictionary, predicate counts and secondary indexes.
The bytes returned by `to_bytes` or `toBytes()` are a complete store file.

Start with the [four-quad example](#7-a-worked-example) to see the same
data as terms, codes and index entries. For a reader implementation, see
[opening a file](#8-reading-a-file) and [what a writer must guarantee](#10-what-a-file-must-satisfy).
**Only open files and bytes from a trusted writer.** Opening a store
checks its structure, not every stored value.

---

## 1. One picture

Read this diagram from top to bottom for the physical format. To open a
file, start at the **bottom**: the postscript locates the metadata blocks
and the footer tells the reader where to find each data segment.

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

The diagram groups segments by purpose. Readers use segment ids rather
than assuming that a table occupies a contiguous region of the file.

---

## 2. It is a Vortex file

The [Vortex file format](https://docs.vortex.dev/specs/file-format) separates
the logical structure from the bytes. A **layout** describes how to read
an array. A **segment** is a range of bytes in the file. The layout tree
points to segments by id; the footer maps each id to an offset and length.
The file also stores its schema (`dtype`).

| Layout | Role here |
|---|---|
| `vortex-rdf.store.v2` | the root: this crate's own layout ([§3](#3-the-store-root-vortex-rdfstorev2)) |
| Struct | one child per column of a table — the quad table, an index child, the dictionary, the predicate counts |
| Zoned | a column wrapped with a table of per-block statistics, for filter pruning |
| Dict | a column dictionary-encoded by the writer: a values child and a codes child |
| Chunked | a column cut into row ranges, each a child at a known row offset |
| Flat | a leaf: one serialized array in one segment |

The writer uses three editions. An edition specifies which features a
reader needs to understand:

- Vortex's frozen `core` edition `CORE_2026_08_3` ([`CORE_EDITION`](../core/src/session.rs#L79)): every encoding, layout, extension dtype and Vortex zone-map aggregate a store file may hold;
- the store edition `vortexrdf2026.10.0` ([`STORE_EDITION`](../core/src/session.rs#L90)), whose one member is the root layout;
- the value-counts edition `vortexrdf2026.11.0` ([`VALUE_COUNTS_EDITION`](../core/src/session.rs#L96)), whose one member is the graph columns' zone aggregate `vortexrdf.value_counts` (§3).

Readers must register `vortexrdf.value_counts` to use graph counts.
Without counts, readers use zone bounds. The `g` column in a
[reference index](#6-the-index-children) uses the same aggregates.

The writer excludes encodings outside the frozen editions, including
`fastlanes.for.v2` and `fastlanes.bitpacked.v2`. Chunk probes can read
per-chunk frames of reference but not per-block bit widths.

---

## 3. The store root: `vortex-rdf.store.v2`

The root identifies a Vortex-RDF store. Core
[registers it](../core/src/io/container/layout.rs#L173 "register") on
every target under [`STORE_LAYOUT_ID`](../core/src/io/container/mod.rs#L31).
An ordinary Vortex file with a different root is not a Vortex-RDF store.

The example below uses the Dictionary layout and a by-copy index. Only
child 0 contributes rows and columns to a scan of the root.

```mermaid
flowchart TD
    R["vortex-rdf.store.v2"] -->|Child 0| Q["quad-source"]
    Q --> Columns["s, p, o, g"]
    R -->|Children 1 and 2| I["index:posg and index:ospg"]
    I --> Copies["Quad columns and rid"]
    R -->|Child 3| D["dictionary"]
    D --> Terms["Sorted terms and value columns"]
    R -->|Child 4| W["dictionary:windows"]
    W --> Bounds["First and last term of each window"]
    R -->|Child 5| C["stats:predicates"]
    C --> Counts["Counts by predicate"]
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

**Compatibility.** A higher root or index version requires a newer
reader ([`INDEX_VERSION`](../core/src/io/container/mod.rs#L66)). The
dictionary must have the exact version the reader supports
([`DICT_VERSION`](../core/src/io/container/mod.rs#L49)). Earlier versions
sort terms by spelling, so build such a store again from its RDF source.
Newer [predicate counts](#32-the-predicate-counts) and
[window bounds](#54-how-it-is-stored) can be skipped. The reader trusts
the writer to remove duplicates, sort reference entries by `(val, rid)`
and copy each referenced quad's graph correctly.

### 3.1 The inventory

The root's metadata is a JSON document ([`WireMetadata`](../core/src/io/container/wire.rs#L310))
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
| `role` | `dictionary`, `index` or `other` |
| `implementation` | the slug a reader interprets the columns through — the key of the registry behind [`known_component`](../core/src/store/indexes/components.rs#L64) |
| `version` | the implementation's version, positive; an index child above the version a reader reads (`INDEX_VERSION`) fails the open, and so does a dictionary child of any version but `DICT_VERSION` ([§3](#3-the-store-root-vortex-rdfstorev2)); a predicate-counts child above `PREDICATE_COUNTS_VERSION`, or a window-bounds child above `DICT_BOUNDS_VERSION`, is skipped unless `required` ([§3.2](#32-the-predicate-counts)) |
| `required` | a reader that cannot interpret a required component **must fail the open**; an unknown optional component is skipped |
| `sorted` | `true` for indexes, the dictionary, its window bounds and predicate counts. Defaults to `false` when absent. Indexes must be sorted regardless of the flag ([§10](#10-what-a-file-must-satisfy)). |
| `bracketed_iris` | dictionary children only: the writer's provenance that every IRI term (every term starting with `<`) is spelled `<`, its text, `>` — a reader may then decide a `STR()` prefix over IRIs by a code range ([§5](#5-the-dictionary-child)); written only when true, absent means false |
| `sections` | dictionary children only, and required of them: the type section map ([§5.2](#52-the-type-section-map)) |
| `fields` | the column shape in a closed vocabulary of kinds: the non-nullable `u32`, `u64` and `utf8`, and, for a dictionary's value columns, the nullable `nullable-bool`, `nullable-i16`, `nullable-i32`, `nullable-i64`, `nullable-f32`, `nullable-f64` and `nullable-decimal`, the last with its `precision` and `scale`. A value column's entry also names the `rule` its values follow ([§5.3](#53-the-value-columns)). Two fields of one name and an empty rule are refused |

On open the layout checks that the child count is `1 + components.len()`,
that child 0 has the root's row count, and that every component child's dtype
matches its descriptor ([`deserialize`](../core/src/io/container/layout.rs#L129));
[`classify_component`](../core/src/store/persist/open.rs#L95) then turns each
descriptor into the dictionary, a known index, the predicate counts, the
window bounds, or a skip. It classifies every child but the dictionary by its
implementation slug alone, whatever its name. The open classifies the
roster once, and every later read reaches a child only through it.

### 3.2 The predicate counts

A Dictionary-layout file this crate writes ends with one more child,
`stats:predicates` ([`PREDICATE_COUNTS_NAME`](../core/src/io/container/mod.rs#L71)):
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
([`PREDICATE_COUNTS_IMPLEMENTATION`](../core/src/io/container/mod.rs#L73)),
version 1 ([`PREDICATE_COUNTS_VERSION`](../core/src/io/container/mod.rs#L78)),
`required: false` and `sorted: true`, each column a `u64`. At
[open](#8-reading-a-file), the reader loads the first child with this
implementation, regardless of its name. Without usable counts, it reports
no distinct counts and reads rows to count matches. It skips the child if:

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

Both metadata columns must be present in `TypedObject`. A language-tagged
literal requires a language tag; a typed literal requires a datatype IRI.
Decoding reports an error if the required value is missing.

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

The reader uses this structure in three ways:

- **Skip blocks.** [Zone-map pruning](matching.md#72-zone-map-pruning)
  checks statistics before reading values. When Vortex-RDF decodes a
  code zone map, a minimum greater than the maximum causes `InvalidInput`.
- **Count graphs.** A complete graph record has one count per graph,
  strictly increasing graph codes and counts that sum to the block size.
  [`decode_states`](../core/src/zone_stats/zone_map.rs#L507) ignores
  inconsistent records. Writers must still supply correct statistics
  because other pruning paths [trust the records](#10-what-a-file-must-satisfy).
- **Search encoded values.** A [chunk probe](../encoded-search/src/layout/mod.rs)
  searches or reads `u64` values directly from an encoded leaf. For a
  dictionary-encoded column it combines the codes with a shared values
  leaf. A binary search for a subject or index run loads only the leaves
  it crosses. The [file handle](#8-reading-a-file) retains the probes.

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
([`TermKey`](../core/src/store/layouts/dictionary/order/key.rs#L303)): its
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
arrays ([`WireTypeSections`](../core/src/store/layouts/dictionary/order/sections.rs#L731)).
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
([`from_wire`](../core/src/store/layouts/dictionary/order/sections.rs#L592)).
It holds the map for the store's lifetime, resident or file-backed: a term's
section and part, a class's or a datatype's codes and the kind ranges are
read off it with no term read. The public form is
[`TypeSectionMap`](../core/src/store/layouts/dictionary/order/sections.rs#L131),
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
([`declared`](../core/src/store/layouts/dictionary/values.rs#L746)):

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
([`FileBackedDict`](../core/src/store/layouts/dictionary/file_backed/mod.rs#L204)).
At open the handle reads the window bounds — one small leaf — and keeps, per
window, its leaf and its first and last term, beside the type section map.
Windows whose bounds are not in the dictionary's order fail the open.

```mermaid
flowchart TD
    T["Term to code"] --> M["Find its section in the type section map"]
    M -->|No such section| N["Not in the dictionary"]
    M -->|Term with a value| V["Search window bounds, then the value column"]
    M -->|Any other term| B["Search window bounds"]
    V --> E["Compare the spellings of that value"]
    B -->|Boundary or gap| A["Answer from bounds"]
    B -->|Inside a window| W["Search samples, then nearby terms"]
    E --> R["Code or insertion point"]
    A --> R
    W --> R
    C["Code to term"] --> P["Find window and row by position"]
    P --> D["Decode that term"]
```

- **term → code** (`encode_exact`, `lower_bound`, `prefix_range`): the type
  section map gives the codes the term can be at: its section's valued part or
  its tail, or no code where the dictionary has no such section, and then no
  term is read. A term that has a value is first sought by it: the windows'
  first and last terms give their values with no read, so the terms of that
  value are read off them or lie in one window, where the section's value
  column (a zoned date's two) is searched in the leaves of that window's rows
  (the value leaves, below), and only the terms of that value are
  decompressed, to tell their spellings apart. For any other term a binary
  search over the window bounds picks one window, which comes from the window
  cache (below) and is searched in two steps, decompressing one term per step
  (FSST is not order-preserving) and comparing it by its key: first its search
  samples, every 512th term, each held decoded once a search has decompressed
  it whole while the window's room of 128 bytes a sample lasts
  ([`SearchSamples`](../core/src/store/layouts/dictionary/window_search.rs#L279)),
  then the run of at most 511 terms between two. With the samples held, a
  lookup decompresses nine terms at most, where a bisection of a whole
  65,536-term window takes sixteen, and a cold one no more than that
  bisection. Strings and language-tagged strings are compared by their
  spelling: the first byte two of them differ at gives the order of their
  keys, unless it is part of an escape
  ([`TextOrder`](../core/src/store/layouts/dictionary/order/key.rs#L586)).
  For a long one, a step decompresses only its start (its first 16 codes),
  and the whole term only where the start does not tell the order; a sample
  compared by its start alone is not held. A window's first or last term, and
  a term falling between windows, read no leaf. A match resolves its bound
  terms concurrently ([matching.md §3](matching.md#3-stage-a--prepare_pattern)).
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
  the code ranges of a comparison end, the leaf of a candidate its own
  value decides, and the leaves that hold the values of the codes asked for,
  a call reading each leaf it needs once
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

A **copy** index stores complete quads in a different order. A **reference**
index points back to the primary table. Both are optional (`required: false`).
The reader trusts `sorted: true` and uses the order below for binary search.

| Child | Index | `implementation` | Columns | Row order | Answers |
|---|---|---|---|---|---|
| `index:posg` | `secondary-by-copy` | `secondary-by-copy/posg` | `s`, `p`, `o`, `g`, `rid` | `(p, o, s, g)` | bound `p`; bound `p` **and** `o` in one prefix search |
| `index:ospg` | `secondary-by-copy` | `secondary-by-copy/ospg` | `s`, `p`, `o`, `g`, `rid` | `(o, s, p, g)` | bound `o` |
| `index:ref-o` | `secondary-by-reference` | `secondary-by-reference/o` | `val`, `rid`; `g` under `Dictionary` | `val`, then `rid` | bound `o` |
| `index:ref-p` | `secondary-by-reference` | `secondary-by-reference/p` | `val`, `rid`; `g` under `Dictionary` | `val`, then `rid` | bound `p` |

### Shared rules

- **One entry per quad.** The [row count](../core/src/store/indexes/components.rs#L76 "check_component_rows")
  must match the quad table. `rid` identifies the original base row,
  not the position in the index. [Chained matches](matching.md#10-chained-matches)
  use those ids without renumbering them.
- **Row ids are non-nullable `u64` values** in every layout.
  The reader [rejects other widths](../core/src/store/persist/open.rs#L38 "check_id_columns")
  at open. Rebuild such a file from its RDF source. Both builders
  [check for overflow](serialization.md#8-secondary-indexes-at-build-time).
- **Term values** are `u64` codes under `Dictionary` and `Utf8` strings
  under `Default` and `TypedObject`. A copy of a typed object stores
  its complete N-Triples spelling.
- **Lookup keys** start with the predicate or object, not the graph.
  A bound subject can use the sorted quad table instead.

### Reading an index

**Copy.** Both children use the same column names. Their names identify
their sort order. Within one predicate in `index:posg`, objects are
sorted, so the reader can search for `(p, o)` together. A
[serve plan](matching.md#84-serve-plans-side-by-side) reads matching
quads directly from the copy. It only needs `rid` for operations that
require base ids.

**Reference.** Within a value, base ids are ascending. This lets a
[window](matching.md#152-window-size_capped-exists) read just its own
ids. A count can use the run's width if no further restriction applies.
The reader must return to the base for complete quads.

Dictionary builds include the graph code `g` in reference children.
The reader can check a graph against adjacent index entries instead
of scattered base rows. If the child lacks `g`, as in the string
layouts, the reader checks the graph in the base.

**Mapped files.** The reader does not load a whole index to query it.
It [locates a run](../core/src/store/indexes/file.rs#L46 "locate_component_run")
with chunk probes where possible. It can then fetch individual values
or scan the matching range. If the probes cannot locate the run, the
reader [scans the child with a filter](matching.md#8-the-index-resolvers).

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
`Dictionary` layout the `dictionary` child holds the terms in its own order
([§5.1](#51-the-order)): the default graph's `""`, the literals, then the
IRIs by their text. The quad-source child holds their positions, sorted as
codes:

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

The `stats:predicates` child counts the three predicates
([§3.2](#32-the-predicate-counts)):

| p | rows | subjects | objects |
|---|---|---|---|
| 4 | 2 | 2 | 1 |
| 6 | 1 | 1 | 1 |
| 7 | 1 | 1 | 1 |

For `(? rdf:type ? ?)`, look at `p = 4`: both rows have the same object
(`foaf:Person`) but different subjects (`ex:alice` and `ex:bob`).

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

**Follow a reference.** To find `(? ? ex:alice ?)`, look up `ex:alice`
in the dictionary, then search the object index for its code. The index
position, term code and base row id are three different numbers:

```mermaid
flowchart LR
    A["Dictionary<br/>ex:alice = 2"] -->|Search val = 2| I["index:ref-o<br/>Position 1"]
    I -->|rid = 3| B["Base row 3<br/>ex:bob foaf:knows ex:alice"]
```

If the pattern also specifies the default graph, the reader can check
`g = 0` in the index entry before looking up the base row.

---

## 8. Reading a file

Choose how to open the store based on how long the file can stay
available and how much data you want to keep in memory.

| Entry point | Work at open | Work on later reads |
|---|---|---|
| `from_file` | Map the file. Read the footer, layout tree, inventory with its type section map, dictionary [window bounds](#54-how-it-is-stored) and applicable predicate counts. Reject unknown required components. | Read the columns, index ranges and statistics needed by each query. |
| `from_file_in_memory` | Read the quad table, dictionary, index children and counts into memory. | Query the resident data. No further file access. |
| `from_bytes` / `fromBytes` | Load the base, restore the sort stamp, adopt the compressed dictionary, read its value columns and read index zone tables and counts. | Decode each deferred index component on first use. |

### What a mapped query reads

```mermaid
flowchart TD
    Open["Map file and read metadata"] --> Q["Match a pattern"]
    Q --> C["Count a known run"]
    Q --> I["Read a by-copy run"]
    Q --> B["Filter the base"]
    C --> Width["Use its width"]
    I --> Rows["Read index columns"]
    B --> Zones["Skip impossible zones"]
    Zones --> Test["Test remaining candidates"]
    Test --> Count["Count matches"]
    Test --> Read["Read selected rows"]
```

Mapping a file does not load the whole dataset into the heap. Vortex
reads segments as slices of the mapping. The operating system decides
which pages stay resident and can reclaim them. There is no separate
segment cache. Buffers and decoded values still use process memory.

**Do not truncate or rewrite a mapped file in place.** Accessing a
truncated mapping can cause `SIGBUS` on Unix. On Linux and macOS,
[replacing the path by rename](serialization.md#replacing-a-file) leaves
existing readers on the original file. On Windows close all mappings
before replacement. Mapping network filesystems is unsupported.

### What stays in memory

The [file handle](../core/src/store/persist/native_file.rs#L44 "NativeStoreFile")
and [dictionary reader](../core/src/store/layouts/dictionary/file_backed/mod.rs#L204 "FileBackedDict")
share these structures across a store's views:

| Structure | Lifetime or limit |
|---|---|
| Reader tree, split ranges and column bounds | Depend on the file layout. The tree includes a reader for each component. |
| Column probes | One handle per column. Each visited leaf can retain a probe over mapped bytes. |
| Pruning ranges | Up to 512 filter shapes. Clear the cache at the limit. |
| Bound filter trees | Up to 4,096 shapes. Clearing the cache replaces the reader tree. Existing views may still hold the old readers. |
| Zone maps | Load on first use, by column. See below. |
| [Predicate counts](#32-the-predicate-counts) | 32 bytes per predicate when present. |
| Term dictionary bounds | First and last term per window, plus the [type section map](#52-the-type-section-map): a label and a few integers per section. |
| [Rebuilt dictionary windows](#54-how-it-is-stored) | [4 MiB per open file](../core/src/store/layouts/dictionary/file_backed/cache.rs#L21 "WINDOW_CACHE_BYTES"), evicting the least recently used window first. |
| [Decoded value leaves](#54-how-it-is-stored) | Another [4 MiB per open file](../core/src/store/layouts/dictionary/file_backed/values.rs#L46 "VALUE_CACHE_BYTES"), evicting the least recently used leaf first. |

The window cache charges space for search samples and
[4 KiB of overhead](../core/src/store/layouts/dictionary/file_backed/cache.rs#L27 "WINDOW_ENTRY_OVERHEAD")
per window. Compressed code bytes and 32-bit code offsets are slices of
the mapping; offsets of another width are converted, and the copy is
charged. A full 65,536-term window costs about 23 KiB of cache space, so
179 windows fit, those of 11.7 million terms. The value cache
charges each leaf its decoded values and [256 bytes of overhead](../core/src/store/layouts/dictionary/file_backed/values.rs#L51 "VALUE_ENTRY_OVERHEAD").
A leaf holds the values of one window at most: 512 KiB of integers or
doubles, or 1 MiB of decimals.

These budgets do **not** cover Vortex's own column dictionaries.
Their readers can retain decoded values and expression results until
the reader tree is released. A decoded integer table uses eight bytes
per value, up to 65,535 entries per table. A point probe does not
populate that decoded copy. Code sets passed to `keep` do not become
filter expressions.

### Zone maps

A **zone** normally covers 8,192 rows. Its statistics let a reader
[skip comparisons](matching.md#72-zone-map-pruning) without reading
all the values.

| Column | Statistics per zone |
|---|---|
| Dictionary code | Minimum and maximum, two `u64` values |
| String | Bounds truncated to 64 bytes each and a null count |
| Graph code | Code bounds plus up to 16 `(code, row count)` pairs, when recorded |

Resident stores build these maps during [compression](serialization.md#10-adopting-a-build-in-memory)
or read them from the file's zone tables. They also keep whole-column
bounds and, for `TypedObject`, bounds for the object kind. A copy index
has its own maps. A reference child with a graph column can use its map
to [check the graph inside a run](matching.md#62-secondary-index-routing).
Opening bytes can load these maps before reading the index rows.

### Scans

An exact selection may need only point reads or a gather. If it needs a
scan, the reader divides the work into **splits**, ranges of rows that
can be processed independently. A split can cover several zones.

| Operation | With a Tokio runtime |
|---|---|
| Read index row ids, or rows without a filter | Run on the calling task. Without a filter a split only slices its columns, and the reader decodes them. |
| Read every row a filter keeps | Run a few splits on the calling task and use workers for more. The [limit](../core/src/store/scan/file_scans.rs#L89 "most_inline") is 32 splits for a filter on the predicate or the graph alone, 8 for one on the subject, the object or several columns, and 42 for one on a string layout's text. |
| Count a filter, apply a keep, or decode the quads a filter keeps | Run one split on the calling task. Use workers for two or more. |
| Find a filter's first matches, for a window, a capped count or an existence check | Run up to 42 splits on the calling task. Use workers for more. |
| Stream a filter's rows or quads | Start on the calling task whatever the limit. Above it, use workers after the first split with a match, or after the first split of more than 42. |
| Scan quads, without a filter or with one on a string layout's text | Schedule split tasks ahead of the consumer, up to four per unit of available parallelism. |

Waking the workers takes as long as comparing the codes of several
splits. A small store's reads and a stream's first rows therefore don't
wait for them, and a stream dropped after its first rows leaves no work
behind.

Without a runtime these operations run on the calling task. For code
equalities the reader can [evaluate masks first](matching.md#11-what-the-derived-view-costs-at-read-time),
then read the rows they select. A count can stop at the masks, without
projecting any result columns.

With a file-backed dictionary, a quad scan keeps codes rather than
decoded strings in the queue. At most
[two chunks](../core/src/store/read/quads/file.rs#L297 "STREAM_DECODE_AHEAD")
decode ahead of the consumer. For small masked reads (fewer than 1,024
rows), the consumer can decode the terms itself.

---

## 9. The in-memory twin

A resident store uses [`MemoryBase`](../core/src/store/view/mod.rs#L74).
Its data corresponds to the file's children, but it also holds the
selection and probes needed to query them.

| In the file | In memory |
|---|---|
| `quad-source` child | `base: ArrayRef` holds the columns in one struct. A build [compresses integer columns](serialization.md#10-adopting-a-build-in-memory); a load can reuse the file encodings. Shared wrappers can retain decoded values for later bulk reads. |
| `quads_sorted` | the `IsSorted` stamp on the `s` column |
| `index:*` children | `components: Arc<[IndexComponent]>` — the same rows under the same column names, in their key order; adopted from bytes they stay deferred until first use |
| `dictionary` child | A resident dictionary keeps the compressed terms, chunk bounds, type section map and [value columns](#53-the-value-columns): up to eight bytes per term with a value, sixteen for a decimal, or ten for a dateTime with a timezone. The first lookup in a chunk builds its [search samples](#54-how-it-is-stored). |
| `stats:predicates` child | `PredicateStats` holds counts shared by every view. |
| — | `probes: StructProbes` — encoded-search probes resolved once over the base's columns, shared by every view |
| — | the source's `selection` and the base's `serve` — a view's restrictions ([matching.md §1](matching.md#1-what-a-match-produces)) |

By contrast, [`FileBase`](../core/src/store/view/file.rs#L19) holds a file
handle, a filter and an optional serve plan. Its rows and indexes stay
in the file. Reads reach them through probes or scans.

---

## 10. What a file must satisfy

Writers must meet the following requirements. Readers check the container
structure and some metadata at open, but do not verify every value,
sort order or index entry. Only open stores from trusted sources.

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
4. Set `quads_sorted: true` only for global `(s, p, o, g)` order.
   Claiming that unsorted rows are sorted can give incorrect prefix matches.
5. Every index child's rows are in its key order (§6) globally, not merely
   within each chunk; a reference child's order is `(val, rid)`. Readers
   binary-search them without checking, so a writer that writes one out of
   order gets wrong matches. Write `sorted: true`.
6. Under `Dictionary`: a `dictionary` child with implementation
   `sorted-terms-fsst-v1`, version 3 and `required: true`, which holds:
   - every code's term at its row, each term once, in the order of
     [§5.1](#51-the-order);
   - a type section map that names the section of every term in code order,
     with its size and its tail ([§5.2](#52-the-type-section-map));
   - for each value column a valued term fills, the value its rule gives
     the term at that term's row and a null at every other row
     ([§5.3](#53-the-value-columns)).

   Readers find terms by the map and the order without checking either
   against the terms. Loading checks only which rows of a value column hold
   values. Lookups miss a term that is out of order, in another section than
   the map says or beside a wrong value. Where written, a
   `dictionary:windows` child says `required: false` and holds the first and
   last term of each leaf of the term column, in leaf order. Readers check
   that these bounds ascend and trust the rest.
7. Index children hold exactly one row per quad, `rid` addressing quad-table
   rows; unknown index slugs must be `required: false`.
8. The quad table holds each quad once. A reference child may omit `g`.
   If present, it must contain the graph code of the base row identified
   by `rid`. Counts and windows rely on these codes and on row-id order
   within each value.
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
   and holds, for each predicate code the quad table holds, that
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
| `WHOLE_RUN_MIN_ROWS` | 64 rows. Read longer or equal runs as blocks and batch shorter runs as point reads. | [`runs.rs`](../encoded-search/src/runs.rs#L7) |
| `WINDOW_CACHE_BYTES` | 4 MiB per opened file: what a file-backed dictionary's window cache may hold, and a chunk decode hold in place, each window charged the most its search samples may take, its code offsets where they had to be converted, and `WINDOW_ENTRY_OVERHEAD` ([§8](#8-reading-a-file)) | [`cache.rs`](../core/src/store/layouts/dictionary/file_backed/cache.rs#L21) |
| `WINDOW_ENTRY_OVERHEAD` | 4 KiB charged per cached window beyond its chunk's bytes | [`cache.rs`](../core/src/store/layouts/dictionary/file_backed/cache.rs#L27) |
| `VALUE_CACHE_BYTES` | 4 MiB per opened file: what a file-backed dictionary's decoded value leaves may hold, each charged its values' bytes and `VALUE_ENTRY_OVERHEAD` ([§8](#8-reading-a-file)) | [`values.rs`](../core/src/store/layouts/dictionary/file_backed/values.rs#L46) |
| `VALUE_ENTRY_OVERHEAD` | 256 bytes charged per kept value leaf beyond its values' bytes | [`values.rs`](../core/src/store/layouts/dictionary/file_backed/values.rs#L51) |
| `DICT_VERSION` | 3 | [`container/mod.rs`](../core/src/io/container/mod.rs#L49) |
| `DICT_BOUNDS_VERSION` | 1 | [`container/mod.rs`](../core/src/io/container/mod.rs#L62) |
| `INDEX_VERSION` | 1 | [`container/mod.rs`](../core/src/io/container/mod.rs#L66) |
| `PREDICATE_COUNTS_VERSION` | 1 | [`container/mod.rs`](../core/src/io/container/mod.rs#L78) |
| `LOCATED_POINT_READ_MAX_ROWS` | 1,024 rows. Use probes for short located runs. File reads of consecutive positions, and a `Probe`'s in memory, can use probes at any length. | [`selection.rs`](../core/src/store/view/selection.rs#L251) |
| `EAGER_RID_READ_MAX_ROWS` | 256 rows. A [file-backed copy](matching.md#82-secondarybycopy--two-sorted-quad-copies) reads ids immediately up to this width and defers them above it. | [`indexes/file.rs`](../core/src/store/indexes/file.rs#L34) |
| `SCATTERED_POINT_READ_MAX_ROWS` | 256 rows. Use point reads for small scattered selections. [File reads](matching.md#11-what-the-derived-view-costs-at-read-time) can also use them for sparse ids per split. | [`selection.rs`](../core/src/store/view/selection.rs#L262) |
| `POINT_READ_ROWS` | 256 rows — exact row ids at most one per this many rows of the splits holding them check a pending filter by point reads, which cost about what a filtered scan spends on that many rows ([matching.md §7](matching.md#7-the-file-path)) | [`read_plan.rs`](../core/src/store/scan/read_plan.rs#L23) |
| `POINT_KEEP_MAX_ROWS` | 4,096 rows — a keep tests a selection at most this wide, and sparse as `POINT_READ_ROWS` asks, by point reads at its rows rather than a pass over the splits they touch ([matching.md §15](matching.md#15-narrowing-beyond-a-pattern)) | [`rates.rs`](../core/src/store/query/planner/rates.rs#L99) |
| `POINT_IDS_PER_SPLIT` | 16 ids — exact ids at most this many per split they touch are read point by point, where a take through the chunk probes pays a fixed cost per leaf ([matching.md §11](matching.md#11-what-the-derived-view-costs-at-read-time)) | [`read_plan.rs`](../core/src/store/scan/read_plan.rs#L34) |
| `TAKE_ROWS` | 16 rows — exact ids at most one per this many rows of their splits are taken at their rows rather than scanned | [`read_plan.rs`](../core/src/store/scan/read_plan.rs#L29) |
| `DENSE_MATCHES` | 65,536 rows — a probe's read of every row past an offset finds the matches of a pending filter until it has this many, more than one per `TAKE_ROWS` rows from the first of them on, then reads on by the filter; fewer or sparser matches are all found first and read by their ids ([matching.md §15.2](matching.md#152-window-size_capped-exists)) | [`window/file.rs`](../core/src/store/query/window/file.rs#L28) |
| `PIN_POINT_MIN_ROWS` | 64 rows — a point read of rows that passed a filter of code equalities (the rows its masks keep, the ids a window resolved it into) leaves out the columns the filter pins, as a take or a projection always does, only from this many rows ([matching.md §11](matching.md#11-what-the-derived-view-costs-at-read-time)) | [`file_exprs.rs`](../core/src/store/scan/file_exprs.rs#L107) |
| `SplitWork` | 1, 8, 32 or 42 splits — the most a loop over a filter's splits runs on its calling task, by what it does in each, before it spreads them over the runtime's workers ([§8](#8-reading-a-file)) | [`file_scans.rs`](../core/src/store/scan/file_scans.rs#L58) |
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
