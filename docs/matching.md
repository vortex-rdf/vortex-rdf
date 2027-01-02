# How a quad pattern is resolved

[Guide index](README.md) · [Query engine interfaces](interfaces.md) · [Source map](#16-source-map)

[`VortexRdfStore::match_pattern`](../core/src/store/query/matching/mod.rs)
matches a subject, predicate, object and graph. Leave any position unbound
to accept every value there. The store chooses a search or scan based on
the bound positions, [layout and indexes](file-format.md), and whether
the data is in memory or on disk.

| Question | Where to look |
|---|---|
| What does a pattern select? | [Worked example](#11-the-running-example) and [chained matches](#10-chained-matches) |
| Which lookup can answer it? | [Pattern cheat sheet](#9-pattern-shape-cheat-sheet) and [index rules](#8-the-index-resolvers) |
| What does each backend read? | [In memory](#6-the-in-memory-path), [on disk](#7-the-file-path) and [reading a view](#11-what-the-derived-view-costs-at-read-time) |
| Why did a query take this path? | [Decision points](#12-decision-points-at-a-glance), [costs](#13-what-each-path-costs) and [tracing](#14-watching-a-match-happen) |
| How do I restrict results? | [Code sets and ranges](#151-keep--a-code-set-or-range-per-column), [windows](#152-window-size_capped-exists) and [batches](#153-batches) |

---

## 1. What a match produces

`match_pattern` returns another `VortexRdfStore` without constructing any
RDF quads. This **view** shares the base data and records which rows to
read. Finding those rows can still require looking up terms, searching an
index or comparing columns.

| Backend | Restrictions a match can compose |
|---|---|
| In memory | a `RowSelection` over base row ids (`All` / `Range` / `Ids`), plus an optional serve plan |
| File | a pushed-down filter `Expression`, a `RowSelection` over file row ids, plus an optional serve plan |

Views and secondary indexes use the same **base row ids**: positions in
the original quad columns. This lets you chain matches without rebuilding
indexes or renumbering rows.

Three types describe the result:

- **`RowSelection`** ([`selection/rows.rs`](../core/src/store/view/selection/rows.rs)) — `All`,
  a contiguous `Range`, or an ascending unique `Ids` list. A range and an id
  list are mutually exclusive by construction.
- **`ViewSelection`** records how much of the selection is known:
  - `Exact(RowSelection)` identifies the rows directly.
  - `Pending { ids, matches }` identifies an index run. The store computes
    the full list of row ids only if a read needs it. For example, it can
    count a by-reference run by its width or read just one window of ids.
    For some matches over the whole base, `matches` also records the
    pattern so the next match can [reuse it](#10-chained-matches).
  - `Residual(PendingResidual)` defers an in-memory comparison. A binary
    search can narrow the candidates first. Counts and windows stop when
    they have enough matches. Other reads compute and cache the selection.
- A [**serve plan**](../core/src/store/indexes/serve/mod.rs) lets a view
  read quads directly from a by-copy index instead of gathering scattered
  base rows. Both the [memory](../core/src/store/indexes/serve/memory.rs)
  and [file](../core/src/store/indexes/serve/file.rs) plans preserve the
  index's row order.

### 1.1 The running example

The examples in this document all match against the four-quad store of
[file-format.md §7](file-format.md#7-a-worked-example):

```turtle
@prefix ex: <http://example.org/> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

ex:alice a foaf:Person ;
   foaf:name "Alice" .

ex:bob a foaf:Person ;
   foaf:knows ex:alice .
```

In `(s, p, o, g)` order — the order every builder writes — its base rows are:

| row | s | p | o | g |
|---|---|---|---|---|
| 0 | `ex:alice` | `rdf:type` | `foaf:Person` | `""` |
| 1 | `ex:alice` | `foaf:name` | `"Alice"` | `""` |
| 2 | `ex:bob` | `rdf:type` | `foaf:Person` | `""` |
| 3 | `ex:bob` | `foaf:knows` | `ex:alice` | `""` |

Terms are written in their prefixed form throughout; the string layouts store
and compare the full N-Triples term (`<http://example.org/alice>`), and `""` is
the default graph.

Under the `Dictionary` layout every column holds the term's
position in the dictionary instead, whose terms are sorted by type and then
by value ([file-format.md §5.1](file-format.md#51-the-order)): the default
graph's `""` first, then the literals, then the IRIs in the order of their
text. The examples quote those codes wherever a probe value is one:

| code | term |
|---|---|
| 0 | `""` |
| 1 | `"Alice"` |
| 2 | `ex:alice` |
| 3 | `ex:bob` |
| 4 | `rdf:type` |
| 5 | `foaf:Person` |
| 6 | `foaf:knows` |
| 7 | `foaf:name` |

Row 0 in the base quads is then encoded as: `2 4 5 0`.

Patterns are written as four slots with `?` for unbound: `(ex:alice ? ? ?)`,
`(? a foaf:Person ?)`, `(ex:bob foaf:knows ex:alice "")`. In the predicate slot
`a` is Turtle's keyword for `rdf:type` (code 4). In the patterns below,
`?` means any value, including in the graph position. `""` selects only the
default graph. Row ids start at zero. A range `[lo, hi)` excludes `hi`.

For example, `(? a foaf:Person ?)` binds `p = 4` and `o = 5`.
Rows 0 and 2 match. A **run** is a contiguous group of rows in one table.
These two rows are separated in the base but form one run in the
[predicate-first copy](file-format.md#7-a-worked-example).

---

## 2. Top level: one match over the base

The store first tries to combine a [chained match](#10-chained-matches)
with a pending pattern. It then prepares the terms, rules out impossible
matches and chooses the backend. Both backends return a view.

```mermaid
flowchart TD
    A["Quad pattern"] --> B["A. Prepare bound terms"]
    B --> C{"B. Missing dictionary term?"}
    C -->|Yes| E["Empty view"]
    C -->|No| D{"C. Where are the rows?"}
    D -->|Memory| M["Narrow the selection"]
    D -->|File| F["Plan a selection and filter"]
    M --> V["Matching view"]
    F --> V
```

---

## 3. Stage A — `prepare_pattern`

[`ResolvedLayout::prepare_pattern`](../core/src/store/layouts/pattern.rs)
translates the bound terms into values the columns can compare. The result
is `PatternCodes`, called the **witness** below, or `Prepared::Empty` if
a required term has no code. Only a file-backed dictionary needs I/O here.

| Layout | Residency | What the prelude does | Probe value |
|---|---|---|---|
| `Default` | either | No lookup | N-Triples string |
| `TypedObject` | either | No lookup | N-Triples string for indexes; separate object fields in the base |
| `Dictionary` | in memory | Search for each bound term in its [section of the dictionary](file-format.md#52-the-type-section-map), in `(s, p, o, g)` order. Stop at the first missing term. | `u64` code |
| `Dictionary` | file-backed | Search for all bound terms concurrently, each in its section and then in one [window of the dictionary](file-format.md#5-the-dictionary-child). | `u64` code |

`PatternCodes` caches each resolved code so different indexes can reuse it.
String layouts reuse a scratch buffer to spell terms. Both backends use
`PatternCodes::constraints` to build equality tests for bound positions only.

**Example:** `(ex:alice ? "Alice" ?)` binds the subject and object.

| Layout | What the prelude resolves | Emitted equalities |
|---|---|---|
| `Default` | nothing | `s = "<http://example.org/alice>"`, `o = "\"Alice\""` |
| `TypedObject` | nothing | `s = "<http://example.org/alice>"`, `o_kind = 2u8`, `o_value = "Alice"` |
| `Dictionary` | `s → 2`, `o → 1` — two searches of the dictionary, each inside its term's section | `s = 2u64`, `o = 1u64` |

For a language-tagged literal such as `"Alice"@en`, `TypedObject` checks
the language as well as the kind and value. For a typed literal, it checks
the datatype instead.

---

## 4. Stage B — the provable-emptiness gate

```rust
let Prepared::Codes(mut codes) = self.layout.prepare_pattern(pattern).await? else {
    return Ok(self.empty_view());
};
```

If any bound term is missing from the dictionary, no row can match. The
store returns an empty view before it searches the quad table or indexes.
String layouts have no dictionary, so they check the columns instead.

For `(ex:carol ? ? ?)`, the example dictionary has no code for `ex:carol`.
On the same data in the `Default` layout, an in-memory subject search
finds the empty range `[4, 4)` because `ex:carol` sorts after `ex:bob`.

---

## 5. Stage C — backend dispatch

`match_base` checks the [`Backend`](../core/src/store/view/mod.rs#L47)
of the view's [`QuadsSource`](../core/src/store/view/mod.rs#L36).

- [In memory](#6-the-in-memory-path), it narrows the selection synchronously.
- [On disk](#7-the-file-path), it can fetch index or data segments and
  leave a filter for the next read.

Before choosing a path, the store removes a graph constraint if **every**
base row has the requested graph. It compares the graph code to both
[column bounds](../core/src/store/view/mod.rs#L59 "column_bounds") using
[`eq_on_bounds`](../core/src/zone_stats/zone_map.rs#L418). In the example,
all quads are in the default graph, so `(? a ? "")` and `(? a ? ?)` are
equivalent. String layouts retain the graph check.

---

## 6. The in-memory path

[`match_base_in_memory`](../core/src/store/query/matching/memory.rs#L45)
starts with the current selection. Each stage removes the conditions it
has already checked. The [base array](../core/src/store/construct.rs#L123 "adopt")
can keep its columns compressed: cached probes search supported encodings
directly. Only the remaining conditions need a
[residual comparison](#63-residual-column-filtering).

```mermaid
flowchart TD
    A{"1. Searchable subject?"} -->|Yes| B["Narrow by sorted prefix"]
    A -->|No| C{"2. Use an index?"}
    B --> C
    C -->|Yes| D["Find matching index rows"]
    D -->|No matches| X["Empty view"]
    D -->|Candidates| E["3. Check remaining conditions"]
    C -->|No| E
    E --> F["4. Keep a valid serve plan or use base rows"]
    F --> V["Derived view"]
```

Each stage in the code, and where the details are below:

| Stage | Code | Details |
|---|---|---|
| Prelude | [`memory.rs:53-79`](../core/src/store/query/matching/memory.rs#L53-L79 "MemoryBase") | [§6](#6-the-in-memory-path) |
| 1 · prefix probe | [`prefix_probe`](../core/src/store/query/matching/memory.rs#L210), [`search_sorted_bounds`](../core/src/store/array.rs#L233) | [§6.1](#61-prefix-probe) |
| 2 · secondary-index routing | [`memory.rs:82-162`](../core/src/store/query/matching/memory.rs#L82-L162 "Secondary-index routing"), [`resolve_indexes_in_memory`](../core/src/store/indexes/mod.rs#L527), [`fold_row_ids`](../core/src/store/query/matching/mod.rs#L278) | [§6.2](#62-secondary-index-routing) |
| 3 · residual column filtering | [`memory.rs:164-179`](../core/src/store/query/matching/memory.rs#L164-L179 "residual column filtering"), [`residual_narrow`](../core/src/store/query/matching/memory.rs#L291), [`typed_residual_ids`](../core/src/store/scan/typed_eq.rs#L230), [`mask_for`](../core/src/store/scan/residual/compare.rs#L141) | [§6.3](#63-residual-column-filtering) |
| 4 · finalize | [`memory.rs:181-188`](../core/src/store/query/matching/memory.rs#L181-L188 "Keep the serving plan") | [§6.4](#64-keeping-or-dropping-the-serve-plan) |

### 6.1 Prefix probe

The store searches a prefix when the subject is bound and `s` carries
the `IsSorted` stamp. The stamp promises **global `(s, p, o, g)` order**,
not just sorted subjects. If a file declares `quads_sorted: false`,
[`with_subject_stamp`](../core/src/store/array.rs#L106) leaves the stamp
off. Rebuilding from quads restores the sort order.

When it engages, the **subject** resolves to its exact `[lo, hi)` run in
`O(log n)`:

- through the store's **cached encoded-search probe**
  (`probes.by_name(base, "s")`) when the column resolves one and the probe value
  is an integer — the Dictionary layout's code column;
- otherwise through the per-call
  [`search_sorted_bounds`](../core/src/store/array.rs#L233), which also handles the
  string layouts' `VarBinView` subject columns.

Then the **roles behind it narrow the run in sort order** — `p` inside the
subject's run, `o` inside that, `g` inside that — each by a windowed binary
search (`bounds_in`, which consults only the window's order: a sub-run of the
sorted base is sorted by its next key) through the cached probe of that column.
The prefix ends at the first role that is unbound, or that has no code or
cached probe (the string layouts stop after the subject; a chained view whose
selection is an id list rather than a range has no window to search). Every
answered role is cleared from the pattern; whatever is still bound falls to
the stages below. So `S???`, `SP??`, `SPO?` and `SPOG` each become one exact
`Range` with nothing residual, while `S?O?` narrows by the subject and leaves
`o` to stage 3.

Unlike its file counterpart, the in-memory subject fast path works under
**every** layout; the deeper prefix needs the Dictionary layout's code
columns.

**Examples** (Dictionary layout; the subject searches the `s` column, every
further role only the run the previous one left):

| Pattern | Subject search | Roles behind it | Leaves |
|---|---|---|---|
| `(ex:alice ? ? ?)` | `s = 2` → `[0, 2)` | `p` unbound — the prefix ends | `Range [0, 2)`, nothing residual |
| `(ex:alice a ? ?)` | `[0, 2)` | `p = 4` within `[0, 2)` → `[0, 1)` | `Range [0, 1)` |
| `(ex:bob foaf:knows ex:alice "")` | `s = 3` → `[2, 4)` | `p = 6` → `[3, 4)`; `o = 2` → `[3, 4)`. Every row is in the default graph. | `Range [3, 4)` |
| `(ex:alice foaf:knows ? ?)` | `[0, 2)` | `p = 6` within `[0, 2)` → empty: `foaf:knows` exists, but not under `ex:alice` | an empty range; stages 2 and 3 skip |
| `(ex:alice ? "Alice" ?)` | `[0, 2)` | `p` unbound — `o` is not consulted, the probe cannot skip a role | `Range [0, 2)` with `o` still bound, for [stage 3](#63-residual-column-filtering) |

Under `Default` or `TypedObject`, `(ex:alice a ? ?)` still finds `[0, 2)` —
through `search_sorted_bounds` on the string column — but `p` stays bound and
stage 3 compares it over those two rows.

**Cost.** A prefix-answered match is a fixed handful of binary searches, so it
does not grow with the run it finds. The string layouts pay a per-call search
instead of a cached probe, plus a compare over the run per residual role.

### 6.2 Secondary-index routing

An index can answer a predicate or object lookup. It declines a pattern
that still binds the subject: the sorted base already provides that
access path. A successful [prefix search](#61-prefix-probe) clears the
bindings it resolved, so the remaining pattern may qualify.

Skip the indexes if no rows or no bindings remain. Otherwise:

- If the prefix search narrowed the selection to fewer than 4,096 rows,
  compare those rows directly. An index lookup might return every row in
  the store with that predicate, not just the rows of the subject.
- Without a prefix restriction, even a small view can use an index.
- Try `SecondaryByCopy` before `SecondaryByReference`. Stop at the first
  index that answers the pattern.

| `IndexResolution` | Meaning | What the stage does |
|---|---|---|
| `Empty` | the probed term is absent from the index's data | returns `empty_view()` immediately |
| `Declined` | no index accelerates this pattern shape | nothing; the residual falls to stage 3 |
| `Resolved` | exact base row ids, plus the components they answer and an optional serve plan | clears those components from the pattern and folds the ids in |

In memory the resolver answers `Lazy` ids for both indexes: the run's slice
of the `rid` column, decoded and sorted only when a consumer needs them. They
stay **uncomputed** — becoming the view's `Pending` selection — when that
resolution is this view's sole restriction (the view started as `All`, no
subject search narrowed it, nothing is left bound). A count then takes the
run's width, and reads go through the serve plan that came with it; with
none (by reference) a window decodes only its own rows, a keep of a few
subjects locates them in the base
([§15.1](#151-keep--a-code-set-or-range-per-column)), and the first read that
needs every id decodes them, once for every clone of the view. In every other
case the ids are materialized and intersected immediately.

**A bound graph, checked inside the run.** With zones on (`VORTEX_RDF_ZONES`
not `0`), the in-memory resolver checks a pattern's bound graph inside the
run it located when the probed component keeps a zone map of its graph
column ([`keeps`](../core/src/zone_stats/quad_zones.rs#L77): the Dictionary
layout's components and a string layout's copy children, built or loaded).
The run's rows are contiguous in the component, so the component's own `g`
column decides them a zone at a time
([`GraphCheck`](../core/src/store/indexes/graph_check.rs#L45)) instead of
stage 3 comparing the graph at the base rows the run lists:

- a zone whose bounds or recorded graphs rule the graph out is skipped, and
  a zone of the graph alone is taken whole;
- a mixed zone is counted from its recorded graphs when the run holds the
  whole zone, else on the graph column's encoding (`count_eq`), else by
  comparing its graphs; its matching rows are found on the encoding too. A
  string graph column's map records each zone's bounds alone, so its mixed
  zones are compared.

Once the index handles a graph, the residual filter need not check it
again. What happens next depends on the result the caller needs:

| Request | Work inside the run |
|---|---|
| Count | Add zone counts without decoding row ids. A capped count can stop at the zone that reaches the cap. |
| Window | For ascending ids, skip earlier zones by count. A [served window](../core/src/store/indexes/graph_check.rs#L174 "window_span") keeps index order and checks only through its last matching zone. |
| Keep | [Check just the rows found](../core/src/store/indexes/graph_check.rs#L153 "served_span_in") when cheaper than checking the whole run. A [lookup in the base](#151-keep--a-code-set-or-range-per-column) can bypass the index check entirely. |
| Full read or partition | Find matching positions and row ids once and share them across the view's reads. |

If a copy run is the view's only restriction, its serve plan can defer
the graph check. Until the check runs, the run's width is an upper bound.
Extra restrictions can require base order instead. In that case a
limited read can leave the graph to the residual filter rather than
sorting all the matching ids first.

If the dictionary lacks the graph, the result is empty. With zones
disabled or no graph map (for example, a string layout's reference
index), the residual filter checks the graph.

**Examples** (what each index holds for the running example is laid out
where the index is described: [§8.2](#82-secondarybycopy--two-sorted-quad-copies)
for the sorted copies, [§8.3](#83-secondarybyreference--sorted-val-rid-pairs)
for the `{val, rid}` pairs).

| Pattern | With `SecondaryByCopy` | With `SecondaryByReference` |
|---|---|---|
| `(? a ? ?)` | `choose` picks the POSG family; `p = 4` bounds `index:posg` to `[0, 2)` (rids `0, 2`) → `Resolved`, `Lazy` rids, plan over that run. The view started `All`, stage 1 never ran, nothing is left bound → the ids stay **pending** and the plan is kept | `ref-p`, `val = 4` → `[0, 2)` → `Lazy` rids, no plan; the run is the view's sole restriction, as by copy → the ids stay **pending** until a read needs them (`Ids [0, 2]`, already in base order) |
| `(? a foaf:Person ?)` | the `(p, o)` prefix: `p = 4` → `[0, 2)`, then `o = 5` within it → `[0, 2)`; both components resolved, nothing residual | the object is preferred: `ref-o`, `val = 5` → `[2, 4)` → rids `[0, 2]`; `p` stays bound, and stage 3 tests it on those two rows |
| `(? ? ? "")` | every quad is in `""`: the prelude drops `g`, and nothing is left to route. Over a base of several graphs no family sorts by `g` → `Declined`; stage 3 scans `g` | same |
| `(? a ? "")` | Same as `(? a ? ?)` here. With several graphs, the plan can check `g` inside `index:posg`. | Same as `(? a ? ?)` here. With several graphs, check `g` in `index:ref-p` if available. |
| `(ex:alice ? "Alice" ?)` | stage 1 cut the view to 2 rows, under `INDEX_ROUTING_MIN_ROWS` → routing skipped (`worth_indexing` is false); on the 1M store a subject run is 10 rows, so the same | same |
| `(? ? "Carol" ?)`, `Default` layout | the dictionary cannot prove absence, the index can: the `index:ospg` run for `"Carol"` is empty → `Empty` → empty view | `ref-o` run empty → `Empty` |

**Cost.** A by-copy resolution slices its run's rids without decoding them,
whatever the run's width, and so does a by-reference one that is the view's
sole restriction: its rids are decoded by the first read that needs them, in
proportion to the run. One the view restricts further (a residual term)
decodes them at match time. Without an index the same shapes fall to stage
3's scan of the column.

### 6.3 Residual column filtering

The **residual** is the set of bindings the prefix search and indexes
did not answer. If there are no bindings or no candidates left, this
stage does nothing. Otherwise, it compares only selected rows.

**Use bounds before comparing values.** For more than 8,192 candidates,
the store first checks [whole-column bounds](../core/src/store/scan/residual/statistics.rs#L54 "ask_statistics").
For `p = 4`, a minimum of 5 rules out every row. If both bounds are 4
and there are no nulls, the comparison is unnecessary. The same
[equality rule](../core/src/zone_stats/zone_map.rs#L418 "eq_on_bounds")
works on a smaller block of rows, called a **zone**.

```mermaid
flowchart TD
    Z["Check the zone's statistics"] --> N{"Any binding impossible?"}
    N -->|Yes| S["Skip the zone"]
    N -->|No| A{"All bindings guaranteed?"}
    A -->|Yes| K["Keep selected rows"]
    A -->|No| T["Test unresolved columns"]
```

The [zone maps](file-format.md#8-reading-a-file) store code bounds,
string bounds and null counts, and sometimes exact graph counts.
For example, a zone may contain graph codes 2 and 8 but no 5. Bounds
alone cannot exclude 5; a complete record of the graphs can.

The [classifier](../core/src/store/scan/residual/statistics.rs#L117 "Classes")
groups adjacent zones that need the same comparisons. When several
mixed groups cover more than half the selection, comparing the selection
once can avoid decoding many slices. The same applies to a comparison
over the entire base. A single mixed group in a narrower range can be
[compared on its own](../core/src/store/scan/residual.rs#L367 "rows").

Without zone maps, compare the candidates directly. With
`VORTEX_RDF_ZONES=0`, [bounds can still exclude rows](../core/src/store/scan/residual/statistics.rs#L83 "unasked_classes"),
but they cannot accept whole zones or answer counts from graph records.

**Compare the remaining rows.** The store tries two implementations in order:

1. **Typed residual** ([`scan/typed_eq.rs`](../core/src/store/scan/typed_eq.rs))
   — a direct row loop yielding exact base ids, no slice/compare/mask pipeline.
   It binds each residual equality to a typed column view:
   - canonical non-nullable `u64` code primitives → slice loads (and, when
     every constraint is a code compare, a branch-free `(&[u64], u64)` loop);
   - other non-nullable unsigned ints whose encoding resolves an encoded-search
     probe → per-row point reads, through the probe the store resolved for its
     base column (`StructProbes`), so a match resolves none;
   - canonical non-nullable Utf8 `VarBinView` → length-first view-level compare.

   It **declines** when any column is nullable or unsupported, when a lone
   constraint faces a wide selection (`> 4096` rows — SIMD wins there), or when
   a probe-bound (wire-encoded) column faces more than 256 rows: read a row at
   a time, such a column costs more than the mask scan's whole call by then.

2. **Mask scan** (`mask_for`) — the general vectorized fallback: take the
   gathered rows as a struct (again only the struct, not its columns),
   broadcast each probe to a `ConstantArray`, `Eq`-compare per column, `And`
   them together, then `RowSelection::refine` translates the positional mask
   back into base row ids. Each `Eq` kernel decides for itself how much of its
   column it has to decode, and it sees only the gathered rows.

Both in-memory scans can split large selections into blocks of at most
[`MORSEL_ROWS`](../core/src/store/scan/spread.rs#L55) rows. Workers take
one block at a time. The caller joins the [row IDs](../core/src/store/scan/spread.rs#L93 "spread_ids")
or [masks](../core/src/store/scan/spread.rs#L75 "spread_mask") in block order,
so parallel execution preserves the order of a sequential scan.

The typed loop needs at least four blocks. A mask scan needs at least
`max(2, ceil(16 / number of equalities))` blocks. The caller processes a
quarter block first. If no other scan is running, it can use up to seven
helpers from a process-wide budget. Helpers yield between blocks when
other scans need the threads. Set `VORTEX_RDF_SPREAD=0` to disable helpers.
A file's filters [use the runtime's workers](file-format.md#scans) instead.

**When does the comparison run?** The store [compares up to 8,192 rows
immediately](../core/src/store/view/pending.rs#L45 "residual_selection").
Larger selections keep a
[`PendingResidual`](../core/src/store/view/pending.rs#L76). Until the rows
are known, [view statistics](interfaces.md#3-what-a-view-promises-before-it-is-read)
report a pending filter and an upper bound, unless predicate counts
already give the exact answer.

| Next operation | What it does |
|---|---|
| [Keep](#151-keep--a-code-set-or-range-per-column) | A search can narrow the candidates before the comparison. Otherwise the keep can still rule out entire zones. |
| Read rows, chain another match or split into several partitions | Compute the full selection once. Clones share the matching ids. |
| [Window](../core/src/store/scan/residual.rs#L305 "window") | Skip zones by count until the offset, then find rows one zone at a time until the window fills. A zero limit reads nothing. |
| [Count](../core/src/store/scan/residual/count.rs#L26 "count") | Skip impossible zones and add the selected rows in guaranteed zones. A capped count can stop early. |

In a mixed zone with one equality left, a count can use the recorded
graph counts for a whole zone or `count_eq` on contiguous encoded values.
Otherwise it compares the remaining columns. A full comparison can cache
the matching ids for later reads.

A window and a keep's pass search a mixed zone on the columns' encodings
([`ZoneSearch`](../core/src/store/scan/residual/search.rs#L23 "ZoneSearch")),
as does a capped count with more than one equality left. An `eq_search` marks
the zone's rows that hold one column's code. Each further column is then
searched only in the blocks of 1,024 rows where one is still marked. A column
whose code is missing from a block goes first in the next zone. Finding a
zone's matches costs about as much as counting them, so these reads take one
zone at a time and stop at the zone that holds their last row. They use no
helpers, even when they search the whole selection.

String columns and rows listed by id are compared instead: a capped count
still goes zone by zone, and the other two compare runs of zones, 8,192 rows
first and four times as many each time. Without zone classes, a limited read
works in [growing pieces](../core/src/store/scan/residual/statistics.rs#L135 "Pieces")
of the same sizes.

**Shortcut for a single predicate.** If the view covers the whole base
and only the predicate restricts the result, the store can use
[predicate counts](file-format.md#32-the-predicate-counts) instead of
running a pending comparison or file filter. A graph shared by every
row does not change this answer.

**Examples** (no index unless stated):

| Pattern | Residual | Selection on entry | Which implementation | Result |
|---|---|---|---|---|
| `(ex:alice ? "Alice" ?)` | `o = 1` | `Range [0, 2)` from stage 1 | typed: one equality over 2 rows (≤ 4,096) | row 0 has `o = 5`, row 1 has `o = 1` → `Ids [1]` |
| `(? ? "Alice" "")` | `o = 1`; every quad is in `""`, so the prelude dropped `g` | `All` (4 rows) | typed: 4 rows are under the gate | `Ids [1]` |
| `(? a foaf:Person ?)`, `SecondaryByReference` | `p = 4` — the index answered `o` | `Ids [0, 2]` | typed | both hold → `Ids [0, 2]` |
| `(ex:alice a ? ?)`, `Default` layout | `p = "<…#type>"` | `Range [0, 2)` | typed: a `VarBinView` compare, length first | `Ids [0]` |
| `(? p0 ? ?)` on the 1M store | `p = code` | `All` (1,048,576 rows) | **mask scan** — a lone equality over a wide selection declines the typed loop | 31,776 ids |
| `(? p0 o0 ?)` on the 1M store | `p = code`, `o = code` | `All` | typed: two code columns, the branch-free loop | 1 id |
| `(? ? o0 ?)` on the 1M store, `TypedObject` | `o_kind = 2u8`, `o_value = "…"` | `All` | mask scan — the `u8` column binds only through a probe, which declines over a wide selection | 2 ids |
| `(? ? o0 ?)` on the 1M store, `Dictionary` | `o = code` | `All` | zone bounds keep the one zone of 128 that may hold the code (the column's smallest); the mask scan compares its rows | 2 ids |

**Cost.** Both implementations read every row they are handed, so a wide
residual whose codes every zone may hold is the one stage whose cost tracks
the store, not the result; a string column costs more per row than a code
column. A code few zones hold costs those zones' rows, a narrow residual
behind a subject run compares a handful of rows, a keep a binary search
locates compares only the rows it admits, and a count or a window compares
the pieces up to the one that holds its rows.

### 6.4 Keeping (or dropping) the serve plan

A serving plan describes a contiguous run of the index's own columns. It is only
valid when that run **is** the whole result, so it survives only if:

```
unrefined (the view started as All)  AND  nothing else narrowed the view
```

Deferred (`Pending`) ids are kept under a strictly stronger condition, which
stage 2 checks as it folds them: additionally nothing may be left bound
([§6.2](#62-secondary-index-routing)). So a pending selection rides with the
plan its index handed back, whatever the view is built for (a count, a
window, keeps, a read of every row), and alone where the index serves no plan
(by reference).

**Examples** (`SecondaryByCopy`): `(? a ? ?)` keeps its plan — the view
started `All` and only the index narrowed it — and its ids stay pending, so
`size()` answers from the run's width and `quads()` reads `index:posg[0, 2)`
without ever computing `[0, 2]`. So does `(? a ? "")`, as every quad is in
`""`; over a base of several graphs it keeps one over the run's rows of the
graph, which its check inside the run found ([§6.2](#62-secondary-index-routing)),
but loses it with zones off: stage 3 ran for `g`, so `residual_narrowed` is
set. `(ex:alice a ? ?)` never had one —
the prefix probe answered, and the indexes were not consulted. A second match
on the `(? a ? ?)` view loses it too, however it resolves: either it is one
match of both patterns, whose ids are read in base order, or the view no
longer starts `All` ([§10](#10-chained-matches)).

A narrowing of a served view keeps the plan, narrowed: a window cuts its
range, a keep or a chained match keeps the rows it admits (as child
positions beside their row ids, in the index's order), and a partition is a
window. Such a view still reads off the index in its order, its ids pending
and never sorted ([§10](#10-chained-matches),
[§15](#15-narrowing-beyond-a-pattern)). A set of subjects kept of a whole
`?p??` or `?p?g` view and located in the base drops the plan: that keep is a
view on the base, read in base order
([§15.1](#151-keep--a-code-set-or-range-per-column)).

---

## 7. The file path

[`match_base_file`](../core/src/store/query/matching/file.rs#L29) starts
with the view's selection and filter. It uses sorted columns, indexes and
statistics to narrow the rows the next read must visit. It can read
individual values while planning, but does not fetch all matching quads.

```mermaid
flowchart TD
    A["1. Locate a usable subject prefix"] --> B["2. Try applicable indexes"]
    B -->|No possible match| X["Empty view"]
    B -->|Otherwise| C["3. Combine remaining filters"]
    C --> D["4. Narrow by ids, range or zone bounds"]
    D -->|No rows| X
    D --> E{"5. Sparse ids and a filter?"}
    E -->|Yes| P["Test the filter at those ids"]
    E -->|No| S["Leave any filter for the scan"]
    P --> V["Derived file view"]
    S --> V
```

Each stage in the code, and where the details are below:

| Stage | Code | Details |
|---|---|---|
| Prelude | [`file.rs:39-41`](../core/src/store/query/matching/file.rs#L39-L41 "existing_filter") | [§7](#7-the-file-path) |
| 1 · subject chunk probe and prefix | [`file.rs:42-49`](../core/src/store/query/matching/file.rs#L42-L49 "A bound subject on a sorted file"), [`locate_subject`](../core/src/store/query/matching/file.rs#L224), [`locate_subject_run`](../core/src/store/scan/subject_runs.rs#L23), [`narrow_subject_run`](../core/src/store/scan/subject_runs.rs#L46) | [§7.1](#71-subject-chunk-probe) |
| 2 · secondary-index routing | [`file.rs:50-63`](../core/src/store/query/matching/file.rs#L50-L63 "With the subject already resolved"), [`resolve_indexes_file`](../core/src/store/indexes/mod.rs#L553) | [§8](#8-the-index-resolvers) |
| 3 · pushed-down filter | [`file.rs:20-89`](../core/src/store/query/matching/file.rs#L20-L89 "match resolution"), [`build_file_filter`](../core/src/store/scan/file_exprs.rs#L30) | [§7.3](#73-what-ends-up-on-the-view) |
| 4 · selection and serve plan | [`file.rs:68-69`](../core/src/store/query/matching/file.rs#L68-L69 "keep_serve"), [`fold_row_ids`](../core/src/store/query/matching/mod.rs#L278) and [`file.rs:153-167`](../core/src/store/query/matching/file.rs#L153-L167 "match resolved_selection"), [`prune_by_filter`](../core/src/store/query/matching/file.rs#L255), [`row_range_from_pruning`](../core/src/store/scan/file_filter.rs#L511) | [§7.2](#72-zone-map-pruning), [§7.3](#73-what-ends-up-on-the-view) |
| 5 · filter at sparse ids | [`file.rs:169-184`](../core/src/store/query/matching/file.rs#L169-L184 "Exact ids sparse in their splits"), [`point_filter_ids`](../core/src/store/scan/file_reads.rs#L240) | [§7.3](#73-what-ends-up-on-the-view) |

Why check sparse ids early? If only a few candidate rows fall in each
file split, a point read can test just those rows. A scan would evaluate
the filter over each split they touch.

### 7.1 Subject chunk probe

The file mirror of the in-memory subject binary search
([`locate_subject_run`](../core/src/store/scan/subject_runs.rs#L23)): it
binary-searches the subject column's **encoded chunks** through cached chunk
probes, reading only the chunks the bisection touches. It requires `u64::try_from(&probe)` to succeed, so
it engages **only under the Dictionary layout** — a string-subject file falls
through to zone-map pruning.

It also declines for a missing chunk handle, an unsupported chunk encoding, or a
file whose `quads_sorted` provenance is false — which, as in
[§6.1](#61-prefix-probe), no writer of ours produces. Each index's `choose`
declines bound-subject patterns, so this fast path takes an uncontested route.

Then, as the in-memory prefix probe does, it narrows the run by the roles
behind the subject in sort order
([`narrow_subject_run`](../core/src/store/scan/subject_runs.rs#L46)): each bound
role whose term has a code is binary-searched inside the run through its
column's chunk probes (`ColumnChunks::bounds_in`) and leaves the pattern. The
first role that is unbound, has no code or whose chunks decline ends the
prefix, and whatever is still bound rides the narrowed range as filter
conjuncts.

**Examples** (Dictionary file): `(ex:alice ? ? ?)` bisects the subject column's
chunks for `s = 2` and finds `[0, 2)`; the view carries that range and no
filter. `(ex:alice a ? ?)` then searches `p = 4` inside it and carries `[0, 1)`
with no filter, as the in-memory path does. `(ex:alice foaf:knows ? ?)`
narrows to an empty range at match time. `(ex:alice ? "Alice" ?)` stops at the
unbound predicate: it carries `[0, 2)` plus `o = 1` as a filter.

**Cost.** A handful of binary searches over the chunks' last values and the
leaves they reach, and one more search inside the run per answered role. The first probe of a freshly opened file rebuilds the leaves it
bisects; the column's handle keeps them for later probes
([file-format.md §8](file-format.md#8-reading-a-file)).

### 7.2 Zone-map pruning

When neither an index nor a subject search finds a range,
[`row_range_from_pruning`](../core/src/store/scan/file_filter.rs#L511)
checks the filter conditions against statistics, without reading rows.
It returns the smallest range enclosing all candidate zones. A scan
skips any gaps inside that range using the same zone masks.

For example, if only zones 1 and 3 can match, the range includes zones
1 through 3, but the scan skips zone 2. `Some(0..0)` means no zone can
match. `None` means the bounds did not narrow the file. The file handle
caches the result by filter expression.

The [zone decision](#63-residual-column-filtering) also applies within
a file split. Three cases are worth distinguishing:

1. **Exclude a graph.** A zone with at most 16 graph codes can record
   all of them in `vortexrdf.value_counts`. The
   [`ValueCountsFalsifier`](../core/src/zone_stats/rules.rs#L26) rules
   out missing codes even inside the minimum and maximum. If the record
   is absent, only bounds can exclude a graph.
2. **Accept every selected row.** If each equality is guaranteed by the
   [zone maps](../core/src/zone_stats/file_maps.rs#L53 "ZoneMaps"), the
   reader [skips the comparisons](../core/src/store/scan/file_zones.rs#L134 "every_row_zones").
   For strings this requires a zone without nulls. String-layout counts
   and windows use this shortcut for selections larger than one zone;
   ordinary string row scans use Vortex's pruning.
3. **Count without locating rows.** Suppose all rows in a zone match
   `p = 4`, but only some match `g = 2`. A [count](../core/src/store/scan/file_zones.rs#L163 "unread_zones")
   can add the recorded number for graph 2 if the entire zone is
   selected. The record cannot identify *which* rows match. A partial
   zone or a read of the rows still requires testing. Where possible,
   [count splits](../core/src/store/scan/file_zones.rs#L100 "count_ranges")
   align with zone boundaries.

`VORTEX_RDF_ZONES=0` disables these shortcuts, not bounds-based pruning.

**Example.** Without indexes, `(? a ? ?)` on the four-row file leaves
`p = 4` for the scan. Its only zone spans predicate codes 4 through 7.
The reader cannot discard the zone or accept every row, so it checks
the predicate column and keeps rows 0 and 2.

### 7.3 What ends up on the view

- **Filter.** Combine the remaining bindings with any earlier filter
  using `AND`. Do not retest bindings the index resolved. For sparse
  ids (at most one per 256 rows in the affected splits), the reader can
  [check code equalities immediately](../core/src/store/scan/file_reads.rs#L240 "point_filter_ids")
  and drop the filter.
- **Selection.** Intersect the incoming selection with any subject
  range and index ids. Without either, use the range from zone pruning
  if available. An exact empty selection gives `empty_view()`.
- **Serve plan.** Keep a new plan only if the incoming view selected
  every row, had no filter and the match found no subject range.
  Otherwise the copy's run alone cannot describe the answer.

Lazy ids can stay `Pending` when a serve plan can answer reads or a
[located reference run](#83-secondarybyreference--sorted-val-rid-pairs)
fully describes the answer. A count can use the width of a known run;
a window can read just its own ids. Pending does not mean empty.

**Examples** — what the view holds after a match on the Dictionary file with
`SecondaryByCopy`:

| Pattern | Filter | Selection | Serve plan |
|---|---|---|---|
| `(ex:alice ? ? ?)` | none | `Range [0, 2)` from the chunk probe | none (a subject range) |
| `(ex:alice a ? ?)` | none — the prefix answered `p` | `Range [0, 1)` | none |
| `(? a ? ?)` | none — the index answered `p` | `Ids [0, 2]`, **eager**: the located run is 2 rows, under `EAGER_RID_READ_MAX_ROWS`. On the 1M file `P`'s run is 31,776 rows and the ids stay `Pending` | over the `index:posg` run |
| `(? a ? "")` | none: [every graph code is 0](#5-stage-c--backend-dispatch) | `Ids [0, 2]` | over the `index:posg` run |
| `(? ? ? "")` | none: every graph code is 0 | `All` | none |
| `(? ? foaf:Person ?)` then `(? a ? ?)` | none: each index answered its binding | intersection of the two selections: `Ids [0, 2]` | dropped: the incoming selection was not `All` |

---

## 8. The index resolvers

Each index chooses what to probe for a pattern — an `IndexProbe`: the child,
the sort keys and terms to search, the roles a hit resolves, any residual
terms, whether the child serves reads, and whether a run's rids ascend — and
one resolver per backend executes every index's probe
([`resolve.rs`](../core/src/store/indexes/resolve.rs) in memory,
[`file.rs`](../core/src/store/indexes/file.rs) on file). Both answer in one
shared currency: `IndexResolution` — `Declined`, `Empty`, or
`Resolved { row_ids, resolves, serve }`, where `row_ids` are ascending unique
**base** row ids.

### 8.1 Which index handles which shape

`choose()` in each index module, independent of backend:

| Pattern (s, p, o) | `SecondaryByCopy` | `SecondaryByReference` |
|---|---|---|
| subject bound (any shape) | **declines** | **declines** |
| `p` bound, `o` bound | `index:posg`, `(p, o)` prefix probe → resolves **PredicateObject** | `index:ref-o` on the object → resolves **Object** |
| `p` bound only | `index:posg` lead probe → resolves **Predicate** | `index:ref-p` → resolves **Predicate** |
| `o` bound only | `index:ospg` lead probe → resolves **Object** | `index:ref-o` → resolves **Object** |
| neither bound | **declines** | **declines** |

A bound **graph** never routes: neither index sorts by it. Where an index's
own rows hold `g`, they can decide it: an in-memory run checks its graph
inside the run ([§6.2](#62-secondary-index-routing)), a `FileServePlan`
carries a graph equality of its own (see 8.4), and a by-reference run on file
narrows to its rows of the graph (see 8.3). Anywhere else the graph stays in
the residual (a mask scan in memory, a filter conjunct on file).

### 8.2 `SecondaryByCopy` — two sorted quad copies

Children: `index:posg` (quads sorted by p, o, s, g) and `index:ospg` (sorted by
o, s, p, g), each `{s, p, o, g, rid}`, term strings or `u64` codes.

**In memory:** requires the family's component to exist
(`IndexComponent::find`); its rows are globally sorted, as every index child's are.
Binary-searches the lead column for the probe run, then — for a `(p, o)` pattern
— re-searches the second key **within** that run (valid because the family's full
comparator makes the second column sorted inside each lead run). It returns:

- `Empty` if the probe term is absent from the dictionary, or the run is empty;
- `Declined` if the component is missing or probe-incompatible;
- otherwise `Resolved` with **`Lazy` row ids** (the rid slice, decoded and
  re-sorted only on demand) and **always a serve plan** over the matched run.

**On file:** locates the run by binary-searching the child's cached chunk probes
([`locate_component_run`](../core/src/store/indexes/file.rs#L46): lead,
then a windowed second-key search), integers only. Then:

| Located run | Row ids |
|---|---|
| empty | `IndexResolution::Empty` |
| ≤ 256 rows (`EAGER_RID_READ_MAX_ROWS`) | **Eager**, via [`rid_point_reads`](../core/src/store/indexes/rid_reads.rs#L40) |
| wider, or unlocated | **Lazy** — a deferred rid-only pushed-down scan |

The 256-row eager threshold applies **during matching**. A consumer
that later requests a located run can use point reads for up to 1,024
rows (`LOCATED_POINT_READ_MAX_ROWS`). A served read or count may not
need any ids.

The serve plan is built from *every* bound non-subject component (p, o, **g**).
Its `row_range` is kept only when the graph is unbound, since the location
searched sort keys only. A bound residual term with no dictionary code matches
nothing, so the resolution is `Empty`.

**Example.** The same base rows occupy different positions in the two
[sorted copies](file-format.md#7-a-worked-example):

| Pattern | Search | Index positions | Base ids |
|---|---|---|---|
| `(? a ? ?)` | `index:posg`, `p = 4` | `[0, 2)` | 0, 2 |
| `(? a foaf:Person ?)` | Inside that range, search `o = 5` | `[0, 2)` | 0, 2 |
| `(? ? foaf:Person ?)` | `index:ospg`, `o = 5` | `[2, 4)` | 0, 2 |

In memory the reader defers the ids. On file it reads these two ids
immediately. Both can serve the quads from the copy. A wide located
file run can instead defer ids and [stream the range](file-format.md#scans)
without a filter when every binding is resolved.

### 8.3 `SecondaryByReference` — sorted `{val, rid}` pairs

Children: `index:ref-o` and `index:ref-p`. Stores no whole quads, so it **never
supplies a serve plan**.

**In memory:** binary-search the sorted `val` column and slice the paired
`rid` run: `Lazy` ids, which `sorted_row_ids` puts back in base row order when
a consumer needs them; a count takes the run's width, a window cuts its own
rows out of the run before decoding them (the rows of one value are in row
id order), and a keep of a few subjects of the whole run locates their rows
in the base without them
([§15.1](#151-keep--a-code-set-or-range-per-column)). Declines when the
component is absent or probe-incompatible.

**On file:** [`locate_component_run`](../core/src/store/indexes/file.rs#L46)
binary-searches the value column's chunk probes (an integer probe required;
every index child is sorted by its keys). A located run's ids are `Lazy`
([`read_located_rids`](../core/src/store/indexes/rid_reads.rs#L118)): a count
takes the run's width, a window reads only its own rows, and materialized, a
run ≤ 1,024 rows uses [`rid_point_reads`](../core/src/store/indexes/rid_reads.rs#L40)
and a wider one a rid-only scan restricted to the range — neither pays filter
evaluation, and neither sorts the ids: the rows of one value hold them in
order ([file-format.md §6](file-format.md#6-the-index-children)). Anything
the probes decline falls back to
[`scan_index_row_ids`](../core/src/store/indexes/rid_reads.rs#L77), an eager
pushed-down `val == probe` scan that answers whatever the order.

**Bound graph.** For `?P?G`, `??OG` or `?POG`, the reader can
[narrow the run inside the child](../core/src/store/indexes/file.rs#L199 "resolve_located_run")
if the child holds `g`. On runs wider than 8,192 rows, zone maps can
skip impossible zones and accept zones containing only that graph.
The reader compares the remaining graph codes directly.

The matching positions can form several runs. A count adds their widths,
a window reads only its ids and a full read can gather sparse positions
instead of reading the entire span. No surviving run means an empty
result. Without `g`, the base filter handles the graph.

**Example.** For the running example `index:ref-o` holds
`(1→1) (2→3) (5→0) (5→2)` and `index:ref-p` `(4→0) (4→2) (6→3) (7→1)` —
`{val, rid}` pairs sorted by value. `(? ? foaf:Person ?)`: `val = 5` bounds `[2, 4)`
in `ref-o`, the paired rids are `0, 2`, already in base order. `(? a ? ?)`
bounds `val = 4` in `ref-p` to `[0, 2)`, rids `0, 2`. `(? a foaf:Person ?)` takes
the object's route — the preferred side — and leaves `p` for the residual
stage, which tests it on rows 0 and 2; on file that is stage 5, which reads
`p` at those rows through the chunk probes once they are sparse in their
splits. On the
1M file a `P` run of 31,776 pairs is over the point-read cap: its ids, once
needed, come from a rid-only scan of exactly that range, where `O`'s two
pairs are point-read; a count of either is its run's width.

**Cost.** The rids are decoded when a consumer needs them, and every read
is a gather of the primaries at those ids, where a copy serves a contiguous
run. The trade is size: `{val, rid}` pairs are a fraction of a second sorted
copy of every quad.

Putting a run's rids in base row order costs little either way: a reference
run's rids already ascend, so an in-memory run's decode is its base order as
it is, neither copied nor checked
([`materialized`](../core/src/store/indexes/lazy_ids.rs)), and a file run's
are checked, not sorted
([`sorted_row_ids`](../core/src/store/indexes/row_ids.rs)); a copy run's scatter
over a window of the base, and while that window holds under 64 rows per
rid they are set as bits of a bitmap over it and read back in order, two
linear passes where a comparison sort costs `n log n`; rids spread wider
that come in two ascending runs, or in up to four from 2,048 rids (a
listing's codes laid end to end), are merged as they come, a linear pass a
level, and only the rest are compared. Intersecting the ids with a
selection far smaller than they are (a match chained on a view of a few
ids) searches the longer list for each of the shorter's instead of merging
the two.

### 8.4 Serve plans, side by side

| | `InMemoryServePlan` | `FileServePlan` |
|---|---|---|
| Acquisition | slice the component's `[start, end)` run, or point-read it through cached probes when ≤ 1,024 rows; a stream slices a wider run ahead, in pieces of whole chunks growing fourfold from the first chunk to 65,536 rows | a located run's codes: [read whole](../core/src/store/scan/file_reads.rs#L487 "component_run_codes") through the cached probes at any width, a stream's wider run ahead in the same pieces; its quads and rows: [`component_point_rows`](../core/src/store/scan/file_reads.rs#L526) point reads when ≤ 1,024 rows, else a projected scan of exactly its row range, split by row count so that the workers share the decode of its quads ([`FileServePlan::read`](../core/src/store/indexes/serve/file/scan.rs#L118)); unlocated: the pushed-down projected+filtered scan of the index child, or of the keys' located run filtered on the residual terms alone |
| Constraints | implicit in the run's bounds (lead ± second key) | explicit `p`/`o`/`g` term equalities, bound lazily on first read |
| Dropped at match time when | anything else narrowed the view (including a bound graph a residual scan compares; one checked inside the run keeps it, over the run's rows of the graph) | an earlier filter/selection exists, or a subject range applies |
| Kept by | a window, keep, partition or chained match of the served view, narrowed, but a set of subjects located in the base, which drops it ([§6.4](#64-keeping-or-dropping-the-serve-plan)) | the same, its residual filter resolved |

Both plans use `ServeDecode` to read `(s, p, o, g)`. Copies store
Dictionary codes or complete N-Triples strings. Even a `TypedObject`
copy decodes as `Default` because its object is a single string.

- **Point reads of codes or quads** can skip columns fixed by the
  pattern and fill in their known codes. In-memory code and row streams
  can do the same when slicing or gathering a copy.
- **File scans** can read all four columns but decode only requested
  code columns. A [file row read](../core/src/store/indexes/serve/file.rs#L287 "rows_at")
  still needs all four.
- **Base row ids** are separate. A chained match, partition or base
  gather can need the `rid` column. Counting known ranges does not.
  [Windows](#152-window-size_capped-exists) can reuse decoded ids.

---

## 9. Pattern-shape cheat sheet

Assuming a store built with sorted subjects and (where stated) secondary
indexes. `→` reads "then".

### 9.1 In memory

| Pattern | Dictionary layout, `SecondaryByCopy` | Dictionary layout, `SecondaryByReference` | No indexes |
|---|---|---|---|
| `????` (nothing bound) | no work: selection stays `All` | same | same |
| `S???` | prefix probe → `Range` | same | same |
| `?P??` | POSG lead probe → lazy ids **+ serve plan** | ref-p probe → lazy ids, no plan, pending until a read needs them | typed/mask scan of `p` over all rows |
| `??O?` | OSPG lead probe → lazy ids **+ serve plan** | ref-o probe → same as above | typed/mask scan of `o` |
| `?PO?` | POSG `(p, o)` prefix probe → both resolved, lazy ids **+ serve plan** | ref-o probe (object preferred) → ids → residual `p` scan | typed/mask scan of `p ∧ o` |
| `???G` | indexes decline → residual `g`: the column's whole bounds (a graph no row holds settles here), then the zone classes, "none" zones skipped, "all" zones taken, mixed ones compared; a count takes mixed zones from their recorded graphs or the encoding (§6.3) | same | same |
| `?P?G` | POSG lead probe → `g` checked inside the run, zone by zone: zones' records, the encoding, else a compare of the run's own `g` (§6.2); read row by row, its matching rows found now **+ serve plan** over them; counted, kept or windowed without a limit, its ids lazy, no plan. A window with a limit, or zones off: residual `g` over the ids, as above, **drops the plan** | ref-p probe → `g` checked inside the run, as by copy; a window skips the zones before it by their counts. Zones off: residual `g`, as above | residual `p ∧ g`, as above |
| `?POG` / `??OG` | POSG `(p, o)` prefix probe, or OSPG lead probe → `g` checked inside the run, as above | ref-o probe → `g` checked inside the run; for `?POG`, residual `p` over its ids | residual over the bound columns, as above |
| `SP??` / `SPO?` / `SPOG` (`contains`) | prefix probe → exact `Range`, nothing residual; indexes never consulted (nothing left bound) | same | same |
| `S?O?` / `S??G` | prefix probe narrows by the subject; residual scan of `o` (or `g`) over the range — index routing skipped entirely if the range is < 4096 rows | same | same |

A bound graph that every quad of the base is in leaves the pattern first
([§5](#5-stage-c--backend-dispatch)): on a one-graph store `???G`, `?P?G`, `?POG`
and `??OG` are matched as `????`, `?P??`, `?PO?` and `??O?`, and `S??G` as
`S???`.

Under the string layouts (`Default`, `TypedObject`) the prefix probe stops after
the subject (their columns resolve no probe), so `SP??`…`SPOG` become subject
range → residual scan; the probe values change too (strings instead of codes),
and the object of a `TypedObject` store expands into 2–4 residual equalities.

### 9.2 File-backed

| Pattern | Dictionary layout, `SecondaryByCopy` | Dictionary layout, `SecondaryByReference` | No indexes |
|---|---|---|---|
| `????` | selection `All`, no filter | same | same |
| `S???` | subject chunk probe → exact `Range`, no filter | same | same |
| `?P??` | POSG located run → eager ids (≤ 256) or lazy ids **+ serve plan** | ref-p located run → lazy ids, no plan, pending until a read needs them; filter empty | filter `p = code` → pruning envelope |
| `??O?` | OSPG located run → same as above | ref-o located run → same as above | filter `o = code` → pruning envelope |
| `???G` | filter `g = code` → pruning envelope, from the zones' bounds and their recorded graphs; per split, the zones of the graph alone taken unevaluated, and a count takes a zone its recorded graphs count, unread (§7.2) | same | same |
| `?PO?` | POSG `(p, o)` windowed location → both resolved, **serve plan** | ref-o located run → ids; `p` read at them by point reads when they are sparse in their splits, else the filter keeps `p` | filter `p ∧ o` → pruning envelope |
| `?POG` | as above; plan carries `g` too, but its `row_range` is dropped | ref-o located run narrowed to its rows of `g` on the child's own `g` (§8.3), then its ids; `p` read at them as above, else the filter keeps it | filter `p ∧ o ∧ g` |
| `SP??` … `SPOG` | subject chunk probe, then the prefix behind it → exact `Range`, nothing residual; index routing skipped when the range is < 4096 rows | same | same |

A bound graph that every quad of the file is in leaves the pattern first
([§5](#5-stage-c--backend-dispatch)): on a one-graph file `???G` and `?POG` are matched
as `????` and `?PO?`.

Under the string layouts the subject chunk probe and both indexes' `locate_component_run`
decline (they need integer probes), so a file match reduces to *pushed-down
filter + zone-map pruning* — plus, for `SecondaryByCopy`, a filtered index-child
scan that still supplies a serve plan.

The code lookups (probes of codes and `locate_codes`;
[interfaces.md §4](interfaces.md#4-narrowing-natively)) answer a bound graph
after a free slot, `?POG` on `index:posg` or `SP?G` on the quad table, from
the bound prefix's run on a Dictionary store, mapped or in memory, and by
reference `?P?G` or `??OG`
from the reference child's run, its graph read from the child's own `g`
column (a child written without one checks the quad table's `g` at the run's
rows, row by row). The graph is checked a zone at a
time: zones whose bounds or recorded graphs rule it out are skipped, zones of
it alone taken whole, and a mixed zone lying whole within the run counted
from its recorded graphs (`zone_recorded`), else on the graph column's
encoding (`zone_counted`). A count reads no rows of a mixed zone; a window
or a stream reads its graph column.

---

## 10. Chained matches

Each `match_pattern` narrows the current view. It never resets a
previous restriction or renumbers the base rows.

**Example.** Match `(? a ? ?)` and then `(? ? foaf:Person ?)`.
Both conditions must hold, so the answer is the same as
`(? a foaf:Person ?)`: rows 0 and 2. Insert a window between the calls
and the second match can only select rows inside that window.

The implementation depends on what the first match recorded:

| Current view | How the next match runs |
|---|---|
| Pending ids with the original pattern | [Combine compatible bindings](../core/src/store/query/matching/mod.rs#L232 "match_both") and match once against the base. A by-copy index can resolve `(p, o)` together without reading the first run's ids. Conflicting bindings are handled sequentially. |
| Narrowed view served by a copy | [Filter the copy](../core/src/store/query/served.rs) at the selected positions. Keep its order and serve plan. |
| Other in-memory view | Resolve any pending ids, then intersect the selections in base order. |
| Other file view | Combine the filters with `AND` and intersect the selections. |

The first shortcut requires a match over the whole base, built for
reading rows or applying a probe's keeps. The store records its pattern
for a run of at least 1,024 rows (`CHAIN_MIN_ROWS`) or one of unknown
width. The four-row example is below that threshold: with copy indexes,
the reader intersects the two sets of ids rather than combining the
patterns. A combined match built for reading rows returns base order;
counts and windows can use the combined match's plan.

---

## 11. What the derived view costs at read time

The first question is **where the rows come from**. A served view
follows the by-copy index's order. Other views read in base row order.
An operation that only needs a count may never read row ids or RDF terms.

| Request | With a serve plan | Without a serve plan |
|---|---|---|
| `size()` | Use the known width or count matches inside the run. | Use the selection length, applicable predicate counts or the remaining filter. |
| `quads()` / `quads_vec()` | Decode the copy's rows. | Gather or scan base rows, then decode terms. |
| `code_columns()` / `code_columns_gathered()` | Read codes in index order. | Slice or gather the base columns. The gathered form can also drive a file read. |
| `row_chunks()` / `code_chunks()` | Read index positions or gather the corresponding base rows, preserving their order. | Slice, gather or scan the selection in chunks. |
| `nquad_line_chunks()` | Write lines in index order. | Write lines in base order. |

`shared_quads_vec()` and `shared_quad_chunks()` also reuse decoded
terms. Dictionary stores share one `Arc<str>` per distinct term in a
chunk. String layouts share a term across consecutive repeats.

The [quad](../core/src/store/read/quads.rs), [row](../core/src/store/read/rows.rs)
and [count](../core/src/store/read/count.rs) readers share an important
property: `LazyRowIds` computes the full id list once, only if a consumer
needs it. All clones can reuse it.

### Reading a copy or an encoded base

- A located copy run of up to 1,024 rows supports point reads. A larger
  run is sliced in memory. On disk its codes are read whole through the
  chunk probes, only the columns the pattern leaves free, and its quads
  and rows by range. If the file reader could not locate the run, it can
  scan the index child with a filter. A file-backed `TypedObject` row
  stream gathers from the base.
- For runs found by a keep, read each run of at least 64 rows as a
  block. Batch the shorter runs between them as point reads. On file,
  split the work by leaf so a batch unpacks each leaf once.
- For scattered ids in an encoded in-memory base,
  [`listed_codes`](../core/src/store/scan/column_pieces.rs#L221) handles
  one column at a time. It reads sparse positions through a probe and
  decodes dense pieces of up to 65,536 rows.

### Choosing a file read

The [file planner](../core/src/store/read/file_plan.rs) distinguishes
one-shot reads (`CollectedPlan`) from streams (`StreamedPlan`).
For exact selections, [`ExactRead`](../core/src/store/scan/read_plan.rs#L37)
chooses among these paths:

| Selection | Read |
|---|---|
| At most 256 rows, or at most 16 ids per split touched, with column probes and no filter other than code equalities | **Point read:** fetch values at the selected positions. |
| No pending filter and at most one id per 16 rows in the affected splits | **Take:** gather rows from [each leaf](../encoded-search/src/layout/reads.rs#L241 "take") or split, without scanning all of its rows. |
| Pending code equalities with suitable probes and no direct read by id | **Masks first:** evaluate the filter, then read only the rows it accepts. |
| Other selections | **Scan:** filter and project each split. |

A **mask** is a bit per row indicating whether the row matches. A
one-shot read evaluates all the required masks, then chooses point reads,
a take or a projection according to the density of matches. A
[stream](../core/src/store/scan/file_reads/masked.rs#L127 "masks_first_split_reads")
makes that choice per split. Stopping the stream early can avoid later
splits.

For example, every row that passes `p = 4` already has a known predicate.
The reader can [fill in the constant](../core/src/store/scan/file_exprs.rs#L140 "CodeEqs")
instead of reading `p` again. Point reads below 64 rows read all columns
to avoid setting up constants. A [window](#152-window-size_capped-exists)
can retain the [known codes](../core/src/store/view/file.rs#L70 "FileFilter")
even after resolving the filter.

**One contiguous base run.** A code read of an unfiltered run, such as
the rows for one subject, can [read the requested columns directly](../core/src/store/query/located/view.rs).
It needs neither a row struct nor a split scan. On file these reads run
on the polling task. A one-shot read of a long run
[yields periodically](../core/src/store/scan/column_reads.rs) so that one
that is dropped stops and its worker can run other tasks. In memory a
resident primitive buffer can be sliced without copying.

---

## 12. Decision points at a glance

| # | Where | Condition | Consequence |
|---|---|---|---|
| 1 | `match_base` | `Prepared::Empty` — a bound role resolved to no code | `empty_view()`, no backend work |
| 1b | both | `g` bound and the base's graph bounds both equal its code | no graph check needed |
| 2 | in memory | `s` bound ∧ `s` stamped sorted ∧ probe casts | binary-search `[lo, hi)`; subject cleared |
| 2b | in memory | selection is a `Range` ∧ next role in (p, o, g) bound ∧ it has a code and a cached probe | `bounds_in` narrows the run; that role cleared; repeat until a role declines |
| 3 | in memory | selection non-empty ∧ something bound ∧ (`!prefix_narrowed` ∨ `len ≥ 4096`) | try index routing |
| 4 | in memory | resolution `Lazy` ∧ unrefined ∧ untouched ∧ nothing bound | defer the ids (`Pending`): behind the plan, else until a read needs them |
| 4b | in memory | the serving run is the only restriction and can check `g` | keep the plan; it can defer the graph check |
| 5 | in memory | selection non-empty ∧ something still bound | residual filtering |
| 5b | in memory | more than 8,192 candidates | defer the residual; a keep can narrow it and a window or capped count can stop early |
| 6 | in memory | every residual column typed-bindable ∧ not (single eq over > 4096 rows) ∧ no probe-bound column over > 256 rows | typed row loop, else mask scan |
| 6b | in memory | [enough blocks for parallel work](#63-residual-column-filtering) and no competing comparison | use up to seven helpers and join results in base order |
| 7 | in memory | `unrefined ∧ !prefix_narrowed ∧ !residual_narrowed` | keep the serve plan |
| 8 | file | `s` bound ∧ `quads_sorted` ∧ integer probe ∧ chunk probes resolve | exact subject row range; subject cleared |
| 8b | file | subject run found ∧ next role in (p, o, g) bound ∧ it has a code and chunk probes | `bounds_in` narrows the run; that role cleared; repeat until a role declines |
| 9 | file | no subject range ∨ range ≥ 4096 rows | try index routing |
| 10 | file | no existing filter ∧ existing selection `All` ∧ no subject range | `keep_serve` |
| 11 | file | resolution `Lazy` ∧ (plan kept ∨ (located width ∧ no residual ∧ unrestricted view)) | selection stays `Pending` |
| 12 | file | no index resolution ∧ no subject range ∧ filter present | zone-map pruning envelope |
| 12b | file | `Exact` ids ∧ filter of code equalities ∧ at most one id per 256 rows of their splits ∧ chunk probes resolve | filter checked at the ids by point reads; no filter left |
| 13 | file | `Exact` selection empty | `empty_view()` |

### Tuning constants

| Constant | Value | Defined in | Meaning |
|---|---|---|---|
| `INDEX_ROUTING_MIN_ROWS` | 4096 | [`matching/mod.rs`](../core/src/store/query/matching/mod.rs#L303) | skip index routing below this size after a prefix search narrows the view |
| `TYPED_EQ_MAX_ROWS` | 4096 | [`typed_eq.rs`](../core/src/store/scan/typed_eq.rs#L216) | selection size above which the typed row loop declines to the vectorized mask scan for a lone residual equality |
| `TYPED_PROBE_MAX_ROWS` | 256 | [`typed_eq.rs`](../core/src/store/scan/typed_eq.rs#L225) | maximum typed-loop selection when any column needs point reads through an encoded-search probe |
| `MORSEL_ROWS` | 131,072 | [`spread.rs`](../core/src/store/scan/spread.rs#L55) | the rows of a morsel of an in-memory compare spread over the cores ([§6.3](#63-residual-column-filtering)) |
| `TYPED_LOOP_MIN_MORSELS` | 4 | [`spread.rs`](../core/src/store/scan/spread.rs#L63) | the morsels from which the typed row loop spreads |
| `MASK_SCAN_MIN_MORSELS` | 16 | [`spread.rs`](../core/src/store/scan/spread.rs#L60) | the morsels from which a mask scan of one equality spreads; one of more equalities spreads from this many divided by them, rounded up, and from 2 at least |
| `MAX_HELPERS` | 7 | [`spread.rs`](../core/src/store/scan/spread.rs#L141) | the most helper threads one spread compare leases, eight threads with its caller's |
| `FIRST_PIECE_PART` | 4 | [`spread.rs`](../core/src/store/scan/spread.rs#L145) | the part of a morsel a spreading compare's caller answers alone before leasing helpers |
| `FIRST_PIECE_ROWS` | 8192 | [`pieces.rs`](../core/src/store/scan/pieces.rs#L21) | the first piece of a residual compare left pending, of a file filter's early-exit loop, of a window of an unlocated served file run's first rows, and of the pass a window or capped count of a kept served view runs, each piece after four times the one before (a pass up to the most rows it reads at once); a compare over this many rows or fewer runs at once, at the match or at the keep that narrows it |
| `CHAIN_MIN_ROWS` | 1024 | [`matching/mod.rs`](../core/src/store/query/matching/mod.rs#L297) | the narrowest pending run whose match, built for its rows or a probe's keeps, names its pattern, so that a match chained on its view is one match of both patterns, and a subject set kept on a by-reference run is located in the base ([§10](#10-chained-matches)) |
| `ROWS_PER_SEARCHED_CODE` | 750 | [`located/aggregate.rs`](../core/src/store/query/located/aggregate.rs#L193) | the rows a code from which a sorted run's value counts are taken from its boundaries: a search a code, about 0.65 µs, costs less than a pass over its rows, about 0.9 ns each ([§15.6](#156-a-columns-bounds-and-value-counts)) |

The point-read thresholds (`LOCATED_POINT_READ_MAX_ROWS`,
`SCATTERED_POINT_READ_MAX_ROWS`, `EAGER_RID_READ_MAX_ROWS`, `POINT_READ_ROWS`,
`POINT_KEEP_MAX_ROWS`, `POINT_IDS_PER_SPLIT`, `TAKE_ROWS`) are in
[file-format.md §11](file-format.md#11-constants).

### Memory on Linux with glibc

Keeping freed buffers available for the next read can increase resident memory.
The CLI uses mimalloc. The Python module tunes glibc on import unless you
already configured it. To use the same settings in a Rust program or JVM,
set this variable before starting the process:

```sh
export GLIBC_TUNABLES=glibc.malloc.trim_threshold=67108864:glibc.malloc.top_pad=16777216:glibc.malloc.mmap_threshold=33554432
```

---

## 13. What each path costs

The larger examples use the [benchmark dataset](../core/benches/support/dataset.rs)
at 1,048,576 quads (the **1M store**). It has 104,858 subjects, 33
predicates, 524,291 objects and 17 named graphs. `s0`, `p0` and `o0`
denote the first subject, predicate and object. The first two are IRIs;
`o0` is a string literal. Binding these values gives the following
result sizes:

| Probe shape | `S` | `SP` | `SPO` | `SPOG` | `P` | `O` | `PO` | `G` |
|---|---|---|---|---|---|---|---|---|
| rows matched | 10 | 1 | 1 | 1 | 31,776 | 2 | 1 | 61,681 |

Separate **finding the match** from **reading its rows**:

- A prefix search or by-copy lookup can find both ends of a run by
  binary search. Finding the bounds does not require decoding the rows
  between them. Counting a run with no other filters uses its width.
- A scan depends on how many rows survive pruning, even if very few
  match. For example, the `O` lookup above returns two rows, but a
  scan may still have to rule out many candidates.
- A reference index gives base row ids. Reading the answers means
  gathering those rows. A copy can supply the matching terms directly,
  often in one contiguous run.
- For large results, both paths must decode the requested values. For
  sparse results, the number of chunks touched matters. A file's first
  read may also need to load statistics and build probes.

[`match_lazy.rs`](../core/benches/match_lazy.rs) measures just the match;
[`benchmark.rs`](../core/benches/benchmark.rs) includes `quads_vec()`.

---

## 14. Watching a match happen

Every stage logs the decision it took at `debug` level under its module's
target in `vortex_rdf_core`, stamped with the time since the match began. The
timers ask whether debug logging is on for the `vortex_rdf_core::debug`
target, and a stage logs only with a timer running, so a filter must enable
that module as well as the stage's: `vortex_rdf_core=debug` enables the whole
crate, while `vortex_rdf_core::store::query=debug` alone logs no stage line.
The CLI installs `env_logger`, so on the Dictionary + `SecondaryByCopy` file
of the running example:

```sh
RUST_LOG=vortex_rdf_core=debug vortex-rdf-cli match --input alice.vortex \
  --subject http://example.org/alice \
  --predicate http://www.w3.org/1999/02/22-rdf-syntax-ns#type
```

prints

```
[match_pattern] Prepared pattern codes at …
[match_pattern] File subject bounded by chunk probe at …
[match_pattern] File index declined at …
[match_pattern] File view built (filter: true, serve: false, pending ids: false) at …
```

— the prelude, the subject chunk probe finding `[0, 2)`, index routing not
taken (a subject range under 4,096 rows reports as a decline on the file
path), and a view carrying the range plus `p = 4` as a filter. Any embedder
that installs a `log` logger sees the same lines; what each one means:

| Line | Stage |
|---|---|
| `Prepared pattern codes` | [§3](#3-stage-a--prepare_pattern) — the witness is built, bound terms resolved |
| `Layout proved the pattern unmatchable` | [§4](#4-stage-b--the-provable-emptiness-gate) — a term has no code; the match ends |
| `Graph of every base quad dropped` | [§5](#5-stage-c--backend-dispatch) — the bound graph constrains nothing |
| `In-memory subject bounded by binary search` / `File subject bounded by chunk probe` | [§6.1](#61-prefix-probe) / [§7.1](#71-subject-chunk-probe) |
| `File prefix of N more roles bounded by chunk probes` | [§7.1](#71-subject-chunk-probe) — `p`, `o`, `g` narrowed inside the subject run |
| `In-memory prefix of N more roles bounded by binary search` | [§6.1](#61-prefix-probe) — `p`, `o`, `g` narrowed inside the subject run |
| `… index resolved` (`eager ids` / `served, ids pending` / `ids materialized` on file), `File index located a run (ids pending for a count)`, `… index declined`, `… index proved empty` | [§6.2](#62-secondary-index-routing) / [§8](#8-the-index-resolvers) |
| `In-memory narrowed by typed residual scan` / `… by mask scan` | [§6.3](#63-residual-column-filtering) — which implementation ran |
| `File narrowed by zone-map pruning (range: …)` | [§7.2](#72-zone-map-pruning) — whether an envelope was found |
| `File filter checked by point reads` | [§7.3](#73-what-ends-up-on-the-view) — stage 5 read the filter at sparse ids |
| `File selection proved empty` | [§7.3](#73-what-ends-up-on-the-view) |
| `In-memory view built (serve, pending ids)` / `File view built (filter, serve, pending ids)` | [§6.4](#64-keeping-or-dropping-the-serve-plan) / [§7.3](#73-what-ends-up-on-the-view) — what the view carries |
| `Chained match answered as one match of both patterns` (`ids in base order` for a view built for its rows) | [§10](#10-chained-matches) |

The same store in memory, timings elided:

```
(? a ? ?)                   (ex:alice ? "Alice" ?)            (? a ? "")
Prepared pattern codes      Prepared pattern codes            Prepared pattern codes
In-memory index resolved    In-memory subject bounded by      In-memory graph of every
In-memory view built          binary search                     quad dropped
  (serve: true,             In-memory narrowed by typed       In-memory index resolved
   pending ids: true)         residual scan                   In-memory view built
                            In-memory view built                (serve: true,
                              (serve: false,                     pending ids: true)
                               pending ids: false)
```

`(? a ? ?)` is answered by `index:posg` alone and keeps both the plan and
its deferred ids; `(ex:alice ? "Alice" ?)` is a subject run plus a residual
compare; `(? a ? "")` is `(? a ? ?)` once its graph, which every quad is in,
is dropped. A second match on the
first view — `(? ? foaf:Person ?)` — logs `index resolved` again but builds its view
with `serve: false, pending ids: false`: the view it started from was no longer
unrestricted ([§10](#10-chained-matches)). On a store wide enough that the
first view's run names its pattern, the second match logs the combined
match's lines instead, the view built with `serve: true, pending ids: true`,
then `Chained match answered as one match of both patterns (ids in base
order)`.

---

## 15. Narrowing beyond a pattern

A pattern binds one value per position. A **keep** accepts a set of term
codes, or one or more ranges of them. A **window** selects positions in
the result. A [probe](../core/src/store/query/batch.rs) applies them in
that order:

```mermaid
flowchart TD
    A["All four example rows"] -->|Match rdf:type| B["Rows 0 and 2"]
    B -->|Keep subject code 3| C["Row 2: ex:bob"]
    C -->|Offset 0, limit 1| D["Row 2: ex:bob"]
```

Order matters. Taking the first row **before** the keep would select
`ex:alice`, then discard her row and leave an empty result.

| Goal | Operation |
|---|---|
| Restrict a column to allowed terms | [`keep` or `keep_many`](../core/src/store/query/keep/mod.rs) |
| Take a page after filtering | [`window`](../core/src/store/query/window.rs) |
| Stop after enough matches, or the first one | [`size_capped` or `exists`](../core/src/store/read/count.rs) |
| Evaluate several patterns | [Batches](#153-batches) |
| Take the bounds or the value counts of one column | [`probe_code_bounds` or `probe_value_counts`](#156-a-columns-bounds-and-value-counts) |
| Test term values without decoding every row | [Dictionary predicates](#154-predicates-and-the-dictionary-handle) |

### 15.1 `keep` — a code set or range per column

`keep(column, &Keep)` applies to Dictionary stores. Choose a **set** for
individual codes (`Keep::set` sorts and removes duplicates), a **range**
for `[lo, hi)` or [several ranges](#several-ranges). Codes rank terms
[by type, then by value](file-format.md#51-the-order), so many
restrictions need no list of codes:

| Restriction | Keep | Where the codes come from |
|---|---|---|
| A term kind, a language tag or a datatype | One range, or two for `xsd:date` and for `xsd:dateTime` (without and with a timezone) | `DictReader::kind_ranges`, `DictReader::sections` |
| An IRI namespace | One range | `DictReader::prefix_range` |
| A term filter over the whole dictionary | Several ranges, such as a numeric comparison's one in each numeric type's section | `DictReader::filter_ranges` ([§15.4](#154-predicates-and-the-dictionary-handle)) |
| A term filter over the codes a query found | A set | `DictReader::filter_codes` |

**Check bounds first.** [`settled_by_bounds`](../core/src/store/query/keep/zones.rs#L199)
uses the [view's code bounds](interfaces.md#3-what-a-view-promises-before-it-is-read)
when available, otherwise the whole column's minimum and maximum.

- No allowed code in the bounds: return an empty view.
- Every possible code allowed: reuse the view.
- Partial overlap: search or test the candidates.

The same [rule](../core/src/zone_stats/codes.rs#L55 "on_bounds") applies to
individual zones. With `VORTEX_RDF_ZONES=0`, whole-column bounds can rule
out a match but cannot accept all rows. For several keeps,
[`settled_keeps`](../core/src/store/query/keep/zones.rs#L219) checks all
bounds before starting any searches.

**Choose a read path.** A [served view](../core/src/store/query/served/keep.rs#L153 "served_keep")
normally keeps its index order. Locating subjects in the base or listing
predicates from another index can switch the result to base order. The
[planner](../core/src/store/query/planner/rules.rs#L34 "cheaper_than_pass")
compares lookup costs with a pass over the selected rows.

#### Views served by a copy

Read the index key from left to right. After fixing a prefix, the next
column is sorted within that prefix. For example, `index:posg` orders
objects within a predicate, then subjects within each `(p, o)` pair.

| Situation | Example | Strategy |
|---|---|---|
| The pattern fixes the column | Keep `p` on `?p??` | Test the fixed code once. Return the view or an empty view. |
| The keep targets the next sorted column | Keep `o` on `?p??` or `s` on `?po?` | Search the copy. Keep the matching runs in index order. |
| The whole copy run is ordered by another column | Keep `s` on `?p??` | For a selective set, look up those subjects and the predicate in the base. A selective subject range can also move to the base. |
| Another index leads with the requested key | Keep `p` on `??o?` | Consider [listing from `index:posg`](#155-a-set-or-range-listed-from-its-slots-own-index) if the base order is compatible. |
| No cheaper lookup applies | Keep `g` on an unbound graph | Test the selected index rows in order, skipping zones where possible. |

**Searching the copy.** A range or a set of consecutive codes needs
two lower bounds. For a sparse set, search once per code if that beats
a pass. The usual budget is 64 codes plus one per 128 covered rows.
When the run's matches are pending, it is 51 plus one per 160 rows.
If a graph check remains, the reader can [check just the hits](../core/src/store/query/served.rs#L192 "lookup_rows")
or [intersect with the resolved run](../core/src/store/query/served.rs#L217 "rows_in").
The choice depends on how much of the run the search found.

**Moving to the base.** For `?p??`, looking up a few subjects in
`(s, p, o, g)` order can avoid scanning all objects of `p`. On `?p?g`
the reader must also check the graph. This path requires the whole run:
it cannot discard an earlier window or restriction. For a subject
range, `RunToBase` considers runs larger than 512 rows and compares the
cost of checking the base candidates with a pass over the copy. A keep
that can narrow the copy's sorted key first can make the move unnecessary.

The result of a move is **in base order**, even if a file probe cannot
complete the lookup and a pass must find the rows. A
[full count](../core/src/store/query/served/keep.rs#L512 "served_moved_count")
can count the moved run without gathering the rows. Repeated windows
can reuse the resolved selection.

#### Views in base order

| Candidates | How the keep narrows them |
|---|---|
| Whole reference run with the pattern recorded | A [small subject set](../core/src/store/query/keep/subjects.rs#L80 "located_keep") can be found in the base without decoding the run's ids. Check any remaining object or graph bindings there. |
| Reference run with other keeps | Use fixed codes or [sorted ids](../core/src/store/query/keep/reference.rs#L127 "ids_read") where possible. A read can otherwise use the pattern's [located run](../core/src/store/query/keep/reference.rs#L146 "pattern_kept") or resolve its ids first. |
| Sorted base range | Search the target column if every earlier key is constant. For example, search `p` inside one subject, or `o` inside one `(s, p)` pair. |
| Subject keep on scattered ids | Search the sorted subject column and intersect the resulting runs with those ids. |
| Sparse file selection | [Point reads](../core/src/store/scan/file_reads.rs#L288 "kept_point_ids") can check a pending filter and then test up to 4,096 candidates at a density of at most one per 256 rows in the affected splits. |
| Predicate or object with its own index | [List the rows](../core/src/store/query/keep/listed.rs#L28 "listed_keep") if cheaper than testing the selection. |
| Other cases | Test the selected rows in one pass, preserving base order. |

On file, a [sorted search](../core/src/store/query/keep/file.rs#L309 "keep_sorted_run_file")
reads only the leaves it crosses. If an earlier key is not known to be
constant, the reader can check its first and last values in the run
before falling back to a pass. In memory, a search can narrow a
[pending residual](#63-residual-column-filtering) before it runs.

#### What a pass reads

For more than one zone of candidates, [classify the zones](../core/src/store/query/keep/zones.rs#L254 "keep_by_zones")
before testing values. Skip impossible zones and accept guaranteed
ones. A keep can also [exclude zones from a pending comparison](../core/src/store/query/keep/zones.rs#L143 "compare_narrowed_by_zones").

- **In memory:** read resident codes directly. For encoded columns use
  [point reads or decode a dense piece](#11-what-the-derived-view-costs-at-read-time).
  A consecutive set becomes a range. Other sets use a bitmap when
  dense or binary search when sparse.
- **On file:** [drop empty splits](../core/src/store/scan/file_keeps.rs#L181 "without_runs"),
  evaluate any pending filter, then [test the surviving rows](../core/src/store/scan/file_keeps.rs#L201 "kept_in_split").
  A range uses Vortex's `between` operation. Other sets and several
  ranges test decoded codes. Code lists are not installed as Vortex
  filter expressions.
- **On a copy:** use the [index's zones](../core/src/store/indexes/serve/zones.rs#L46 "zone_parts")
  and columns. In memory, read [ids for matching positions](../core/src/store/indexes/serve/memory/keep.rs#L49 "rows_admitted")
  rather than gathering every candidate from the base. On file, read the
  [relevant parts of the child](../core/src/store/indexes/serve/file/keep.rs#L124 "pass_pieces")
  through its chunk probes, at most
  [32,768 rows at a time](../core/src/store/indexes/serve/file/keep.rs#L38 "PASS_READ_ROWS").
  Where a residual term filters the run, [find its rows first](../core/src/store/indexes/serve/file/run.rs#L112 "run_rows_in"):
  one read of the run for all of them, or growing pieces of it for a
  window or capped count.

#### Several ranges

[`Keep::ranges`](../core/src/store/query/keep/codes.rs#L100) accepts ranges
in any order. It joins those that overlap or touch and drops empty ones.
One remaining range becomes `Keep::Range`. Ranges of one or two codes each
become a set, because a set takes one search per code and a range takes
two. Any others are **one keep**, `Keep::Ranges`: its rows come from one
read, in the order of the run they are read from.

| Step | What several ranges do |
|---|---|
| Check bounds | Bounds inside one range hold only allowed codes. Bounds between two ranges, or outside them all, hold none. |
| Search a sorted column | Search twice per range, each range from the run before it. [Cost rules](../core/src/store/query/keep/codes.rs#L208 "searched_codes") count two codes per range. |
| Narrow a [located run](interfaces.md#4-narrowing-natively) | Cut it to the span from the first range's start to the last one's end, then test the rows in it. The general match takes over where its searches cost less than that test. |
| Restrict the subjects of a copy sorted by another key | Wait for the pass. A set can be located in the base and one range can move the run there, but several ranges do neither. |
| [List from an index](#155-a-set-or-range-listed-from-its-slots-own-index) | Read one slice per range. |
| Test a row | Compare its code with the span, then binary-search the bounds of the ranges. |

#### Combining keeps

Prefer `keep_many` when all restrictions are known. It checks bounds
first, then applies keeps in [column order](../core/src/store/query/keep/mod.rs#L592 "in_column_order"):
subject, predicate, object, graph. Keeps on the same column keep their
input order. The order of the calls does not change which rows satisfy
all the restrictions, but it can affect the order in which they are read.

For example, on `?p??`, a subject lookup can move the whole run to
base order. If a separate object keep has already narrowed the copy,
the subject keep may instead test those positions in index order.
The store can replan waiting keeps when an earlier column is added to
a served view, but it does not undo a completed search.

**Deferred work.** A keep that needs a pass normally waits for a read.
A later search can narrow the candidates first. Some large sets (at
least 128 codes) on whole runs can also defer their lookups. Until the
result is known, [statistics](interfaces.md#3-what-a-view-promises-before-it-is-read)
report `pending_filter` and the previous upper bound.

- A window or capped count can stop as soon as it has enough matches
  in result order. If it runs out of candidates, the complete result
  is available for reuse.
- A full read, export, chained match or split into multiple partitions
  resolves waiting keeps once for the view and its clones.
- A [probe](#153-batches) can turn a single allowed code on a free
  subject, predicate or object into a [pattern binding](../core/src/store/query/batch.rs#L626 "keep_bindings")
  only when that preserves both rows and order. It can apply lookups
  before testing the remaining keeps together. An early stop is valid
  only after all conditions on the rows have been checked.

### 15.2 `window`, `size_capped`, `exists`

| Operation | Answer | When can the reader stop? |
|---|---|---|
| `window(offset, limit)` | A view that skips `offset` matches and keeps up to `limit` more | After finding `offset + limit` matches in result order |
| `size_capped(limit)` | `min(size, limit)` | As soon as the count reaches `limit` |
| `exists()` | `size_capped(1) > 0` | At the first match |
| `size()` | The exact count | Once every candidate is accounted for, possibly from statistics |

These operations work on all layouts. **A zero limit needs no rows**,
even with a nonzero offset. The reader does not scan preceding matches
just to skip them.

A window counts **matches**, not positions in the base. For the running
example, `(? a foaf:Person ?)` returns base ids `[0, 2]`. Its
`window(1, 1)` contains row 2, not row 1. A served view uses its
index order; any other view uses base order. Paging through the same
view preserves that order.

#### How the reader finds a page

| Current view | Work needed |
|---|---|
| Exact selection, no filter | Slice the selection by position without reading columns. |
| Pending reference run | Read just the window's ids from the run. Within a value they are already in base order. |
| Served copy | Slice the index range, runs or kept positions. The page keeps its serve plan. |
| Pending comparison or filter | Check candidates in order, stopping at the block containing the last needed match. |
| Waiting keeps | Apply them together until enough rows pass. If the required length saturates, resolve the full selection. |

With zero offset and a limit covering the known upper bound, the store
can usually reuse the view unchanged. Predicate counts are not a basis
for dropping rows. Pending in-memory comparisons and file reads that
need filter masks can still run to determine the exact selection.

**Served runs.** A window can count its positions without reading
their ids. When a consumer does need ids, an in-memory plan can decode
the entire run once if at least a quarter of it is requested. Later
pages reuse that decode.

If a file run's width is unknown, for example because of a remaining
graph check, the [first page](../core/src/store/indexes/serve/file/run.rs#L178 "first_rows")
starts with 8,192 rows and grows the pieces fourfold. A page with an
offset resolves the whole run once. The plan retains either one
continuous range or the matching positions. A
[count](../core/src/store/indexes/serve/file/run.rs#L262 "count")
can check the residual columns without reading ids. A
[capped count](../core/src/store/indexes/serve/file/run.rs#L282 "count_capped")
can stop after the first piece that reaches its cap.

**Filtered base rows.** In memory, the reader can skip zones by
[counting their matches](#63-residual-column-filtering). On file,
it consumes splits in file order, even where more than 42 of them make
[workers evaluate several](file-format.md#scans) at once.
Small limits use [growing pieces](../core/src/store/scan/pieces.rs#L31 "growing_pieces")
within each split, so a successful `exists()` need not scan the split
to the end. Full counts have no ordering requirement and can add split
counts as they finish.

**Every row past an offset.** A window past an offset knows its rows
exactly, so `window(offset, usize::MAX)` finds every match before it
answers. A probe's read with an offset and no limit needs no such
window. On file, over a pending filter, it
[evaluates splits](../core/src/store/scan/file_filter.rs#L421 "matches_past")
until it has found 65,536 matches past the offset, more than one in 16
of the rows from the first of them on. It then reads on from there by
the filter, so its first rows need not wait for the last match. Fewer or
sparser matches are all found first and read by their ids, which takes
less time in all.

If a first page with no offset reaches the end before filling up, the
reader knows the exact result. For an exact selection with a pending
file filter, it can keep the matching ids or, for supported code
equalities, [filter masks](#11-what-the-derived-view-costs-at-read-time)
if they take less space. Later reads need not repeat the filter.

### 15.3 Batches

`run_probe` returns a view for one pattern, its keeps and its window.
`count_probe` counts that result. Construct a probe with `Probe::parse`
for text or `Probe::from_slots` for a mixture of text and codes.
Invalid text produces `InvalidInput` with the slot name.

Batches return answers **in input order**. `lookahead` bounds how many
probes can be in progress. The native default is twice the available
parallelism, with a minimum of 64.

| API | Execution |
|---|---|
| Rust `count_many` | Polls a bounded group on the calling task. File reads can overlap; in-memory counts run one at a time. The first failure in input order ends the batch. |
| Python `count_quads_many`, Java `countMany` | Spawn one task per active probe and collect answers in order. Each answer frees a slot. |
| Python `match_codes_many` | Yields one answer per pull. The driver can also buffer `lookahead` answers, so at most `2 * lookahead` probes are running or waiting for the consumer. |
| JavaScript `matchCodesMany`, `countQuadsMany` | Run sequentially in WebAssembly. The iterator checks its optional `AbortSignal` before each pull. The count call returns an array. |

### 15.4 Predicates and the dictionary handle

`DictReader` (`VortexRdfStore::dict_reader`) is the term ↔ code surface
under either residency: a resident dictionary answers in place, a
file-backed one reads the windows it needs from the mapped child, through a
bounded cache of rebuilt windows
([file-format.md §5](file-format.md#5-the-dictionary-child)). `decode_many`
decodes a batch of codes in any order, with repeats, a file-backed one reading
each window that holds a code once; `decode_many_with(codes, visit)` hands every
position its term, borrowed for the call, instead of building a `String` per
position. `decode_terms_with(codes, visit)` visits the same positions in the
same order with the `oxrdf::Term` each spelling names, read as `quads()` reads
the store's spellings; the default graph's code names no term and is an
`InvalidInput` error.
`filter_codes(&TermPredicate, codes)` evaluates the predicate over the
*candidate* codes a query produced — sorted and unique — and answers
`(passed, undecided)`, both subsets of the candidates; a candidate in
neither fails. The dictionary's order decides a candidate before any term
is read, in the first way that applies
([`verdicts.rs`](../core/src/store/layouts/dictionary/verdicts.rs)):

- **Its type section.** A section holds the terms of one class and of one
  language tag or datatype, split into the valued part and the tail
  ([file-format.md §5.2](file-format.md#52-the-type-section-map)), so the
  part a candidate is in gives the verdict wherever every term of the part
  gets the same one: a kind, a datatype, a language tag or a `langMatches`
  range for every term; a numeric comparison for every term that is no
  number (an IRI or a blank node fails it, and passes `!=`; a literal of
  no numeric datatype fails it, and is undecided under `!=`); a comparison
  with a date or a dateTime in the same way for every term that is no
  literal of the constant's datatype (an `xsd:dateTimeStamp` is undecided
  against a dateTime), and, of the literals that are, for every value with a
  timezone where the constant has none, or without one where it has one, for
  every value where the constant is out of the columns' range, and for every
  allowed form with a timezone that the columns do not hold (all undecided);
  a string test for every term it reads no text of (an IRI or a blank node
  outside `STR()`, a literal that is no string and whose lexical form
  decodes).
- **Its code, among the valued terms of a section a comparison's constant is
  compared with.** These are the numeric sections for a number, and for a
  date or a dateTime the section of its datatype whose values have a
  timezone where the constant has one and none where it has none. A
  section's valued part ascends by value (a date with a timezone by its
  first moment), so the values a comparison passes are one run of its codes,
  or two under `!=`, and those it leaves undecided (an integer from 2^53 on
  against a double, say, or the microseconds either side of a dateTime
  constant that is between two) are runs of their own. The runs' ends are
  found by binary searches of the section's values in its columns
  ([file-format.md §5.3](file-format.md#53-the-value-columns)), a few
  values read however many candidates the section holds, and a candidate
  takes the verdict of the run its code is in. Where the verdicts do not
  ascend with the values (a decimal section holding fractions of more than
  15 significant digits, against a float or a double), each candidate's
  own value is read from the column and compared.
- **Its code, among the IRIs.** A `STR()` prefix — `str_prefix`, or
  `strstarts` with a plain string, with no `case` and no `>` in the prefix
  — passes the one run of IRIs whose text starts with it, found by a
  search of the terms, and fails the IRIs before and after, when the
  dictionary records its IRIs bracketed (`bracketed_iris`,
  [file-format.md §3](file-format.md#3-the-store-root-vortex-rdfstorev2)).

Every other candidate's spelling is read and evaluated, each once: a numeric
section's tail (a lexical form with no value in the column) under a numeric
comparison, the tail of the dates or of the dateTimes without a timezone
(which holds the forms the datatype does not allow) under a comparison with a
constant of their datatype, and the terms a string test reads the text of. No
verdict is memoized. A conjunction (`TermPredicate::All`, built from
predicates, never parsed) is one predicate: false when a member is, else
undecided when a member is, else true. Its members cut a section's codes one
by one, so a range such as `?x > 5 && ?x < 10` passes the one run of codes
between its bounds, and a candidate a member fails by its section or its code
is never read; any other is read once and evaluated member by member, stopping
at the first that fails it.

`filter_ranges(&TermPredicate)` answers the same question for every code of
the dictionary at once, with no candidate and no term read but the few a
prefix's bounds are searched among
([`FilterRanges`](../core/src/store/layouts/dictionary/verdicts.rs#L362)): the
code ranges whose terms pass and the ranges left undecided, each list
ascending with a code between any two of its ranges, and every other code
failing. The passed ranges are the runs above with a true verdict: whole
sections, a numeric comparison's run in each numeric section, a date
comparison's in its one section (so a window of dates,
`?x >= from && ?x < to`, is one code range), a prefix's IRIs. The undecided
ones are the codes `filter_codes` reads a term or a value for, and those it
leaves to the engine. An engine keeps its rows by the passed ranges
(`Keep::ranges`, [§15.1](#151-keep--a-code-set-or-range-per-column)) and asks
`filter_codes` only about the codes its rows hold in the undecided ranges. A
file-backed dictionary reads, of a value column, only the leaves where a
comparison's runs end, kept decoded in a cache of their own
([file-format.md §5.4](file-format.md#54-how-it-is-stored)).

Kinds:
`is_literal`, `is_iri`, `is_blank`, `datatype`, `lang`,
`lang_matches`, `num_*`, `date_*`, `datetime_*`, and the string kinds
`str_prefix`, `contains`, `strstarts`, `strends`, `regex` with `TextOptions`
(`case`, `as_str`, regex `flags`). Verdicts are conservative: a candidate
passes or fails only where the native rule is certain, and is undecided
wherever the engine may read it differently.

The handle also gives the order the codes rank the terms in. `sections()` is
the dictionary's type section map
([`TypeSectionMap`](../core/src/store/layouts/dictionary/order/sections.rs#L131),
[file-format.md §5.2](file-format.md#52-the-type-section-map)), which both
residencies hold, so no call on it reads a term: the sections in code order,
each the terms of one class and of one language tag or datatype
([`TypeSection`](../core/src/store/layouts/dictionary/order/sections.rs#L152):
its `class`, its `label`, its `codes`, split into the `valued` part, in the
value's order, and the `tail`, and the value `column` its valued terms fill,
which `columns` gives with the `tz_offset` of a section of dates or dateTimes
with a timezone). `find(class, label)` gives the section of a tag or a
datatype in a class (`xsd:date` and `xsd:dateTime` have one each in `Temporal`
and in `TemporalZoned`), `codes_of_class` the range of a class,
`section_of_code` the section a code is in, and `lang_range(range)` the
sections whose tags `langMatches` matches against a range, beside those it
leaves undecided. `kind_ranges()` is read off the same map.
`lower_bound(term)` is the code of the first term not below `term` in the
order, `term` standing where its own type and value put it;
`prefix_range(prefix)` is the range of a term kind (`"`, `<`, `_`) or of the
IRIs or blank nodes spelled with a longer prefix, which sort by their text.
The literals spelled with a longer prefix are not one range, since literals
sort by type and value: an `InvalidInput` error. A lookup first bounds its
term to its section's part, read off the map, and searches there: a term that
has a value is found by the value, in its section's column (a date with a
timezone by its first moment, in `date` and `tz_offset`), and terms are
decompressed only among those of that value, to tell their spellings apart;
any other term is searched by the terms, in the windows the part spans
([file-format.md §5.4](file-format.md#54-how-it-is-stored)).

The handle reads a value column by code, so an aggregate or an expression
takes a literal's value with no term decoded. `values_of_codes(column, codes)`
answers for a list of codes, a row a code in the list's order, in any order
and with repeats; `values_of_range(column, codes)` answers for a range of
codes, a row for every code, ascending. `column` is a `ValueColumn`, the one
`TypeSection::column` names for a section or `tz_offset`. Both answer a
[`CodeValues`](../core/src/store/layouts/dictionary/values/by_code.rs#L25):
the values in the column's type, a
[`ValueBuffer`](../core/src/store/layouts/dictionary/values/by_code.rs#L35),
beside their validity. `boolean` reads as `bool`, `int` as `i64`, `float` as
`f32`, `double` and `number` as `f64`, `decimal` as `i128` whole numbers of
10^-`scale`, at the column's precision and scale, `datetime` as `i64`
microseconds from 1970, `date` as `i32` days from 1970, the day as written,
and `tz_offset` as `i16` minutes east of UTC. A code is null where it has no
value in the column: a code in a tail, a code in a section of another column
or of none, and every code for a column the dictionary does not hold. A null
row's value is 0 or `false`. Inside a section's `valued` range every row of
the section's `column` is set and none descends, so a caller can search it,
but in a section of dates with a timezone: their days may descend, and what
ascends is the first moment, `date * 1440 - tz_offset` in minutes. The
timezones beside a column are set and in no order; a range over anything else
is the column's slice, with a row per code. Equal values keep separate codes
(the integers `"10"` and `"010"`, one instant in two timezones), so a read by
code is exact per term. A code outside the dictionary is an `InvalidInput`
error, where `decode_many` answers `None`; so is a range that is reversed or
leaves the dictionary. A file-backed dictionary reads only the leaves that
hold the asked codes' values, each once per call, through the cache of decoded
value leaves ([file-format.md §5.4](file-format.md#54-how-it-is-stored)), and
no term; a resident one copies from the columns it holds.

The `num_*` kinds follow SPARQL 1.1, which maps `<`, `<=`, `>`, `>=`, `=` and
`!=` between numbers to XPath's `op:numeric-*` operators: an `xsd:float` is a
single-precision value, an integer or a decimal meets a float as a float and a
double as a double, and a float meets a double as a double. Ordering a literal
without a numeric value (a string, a language-tagged literal, another
datatype, a lexical form its numeric datatype's grammar rejects) is a type
error, so it fails, and so does `=` (the spec's type error, Oxigraph's false);
`!=` leaves such a literal undecided, where Oxigraph answers that the terms
differ. A value an engine may hold apart from the spec is undecided under
every operator: one outside its integer type's range, an integer past 64 bits,
a decimal past 18 fractional digits or of magnitude about 1.7 × 10^20 or more
(Oxigraph's limits), `INF`, `NaN` and the other spellings of a special float,
and a float lexical form past its type's range. So is an integer (or a decimal
without a fraction) from 2^53 on against a float or a double, a decimal with a
fraction and more than 15 significant digits against one, and a decimal
against a float where rounding it once (as the spec does) and through a double
(as Oxigraph does) give different verdicts; a constant past 64 bits or 18
fractional digits leaves every number undecided. A definite verdict is also
the one Oxigraph gives.

The `date_*` and `datetime_*` kinds (`_lt`, `_le`, `_gt`, `_ge`, `_eq`, `_ne`)
compare a term with an `xsd:date` or an `xsd:dateTime` constant, given as an
N-Triples literal of that datatype or as its bare lexical form. Two values of
the datatype that both have a timezone compare as instants, a date by its
first moment, and two that both have none compare in local time; where only
one of the two has a timezone, every operator is undecided. The allowed forms
are XSD 1.1's, with no surrounding whitespace: a year of four digits or more,
padded with zeros to four at most, with an optional `-`, `0000` being 1 BCE; a
month and a day the proleptic Gregorian calendar has; in a dateTime a time to
the second with an optional fraction, `24:00:00` being the next day's first
moment; and an optional timezone, `Z` or up to 14 hours either way. An
allowed value is not held where a dateTime's microseconds from 1970 are past
64 bits (in UTC when it has a timezone) or its fraction has a non-zero digit
past the sixth, and where a date's days from 1970 are past 32 bits: such a
term is undecided against any constant of its datatype, and a constant out of
that range leaves every allowed value undecided. A dateTime constant with
such a fraction, as an engine's `NOW()` can be, is compared all the same: it
is between two microseconds, a reader that keeps microseconds takes it for
one of them, and a term at either is decided only where both readings give
one verdict. Ordering a literal of another datatype (a date against a
dateTime included) or one whose form its datatype does not allow fails, and
so does `=`; `!=` leaves both undecided. An `xsd:dateTimeStamp` is undecided
against a dateTime constant under every operator, and so are a lexical form
of the constant's datatype whose escapes do not decode, a datatype IRI
spelled with escapes and a literal that does not split. An IRI or a blank
node passes `!=` and fails the rest.

The other kinds follow rdflib 7.6 where it reads a term in its own way.
The rules are in the
[`predicates`](../core/src/store/layouts/dictionary/predicates/mod.rs) module,
its [`numeric.rs`](../core/src/store/layouts/dictionary/predicates/numeric.rs),
[`temporal.rs`](../core/src/store/layouts/dictionary/predicates/temporal.rs)
and [`regex_filter/mod.rs`](../core/src/store/layouts/dictionary/predicates/regex_filter/mod.rs),
the numeric, date and dateTime kinds checked against Oxigraph and the string
and term kinds against rdflib by `python/tests/test_filter_codes_differential.py`.

---

### 15.5 A set or range listed from its slot's own index

Suppose a view fixes a subject and you want to keep a few objects.
Objects need not be adjacent in the subject's rows because `p` comes
before `o`. Instead of testing every object, the store can **list** the
rows of each requested object from an object-first index.

1. [Choose an index](../core/src/store/query/located/listed/listing.rs#L38 "Listing")
   led by the kept column: `index:ospg` for objects or `index:posg` for
   predicates. If absent, try `index:ref-o` or `index:ref-p`.
2. Find each code's run. Narrow a copy by the next bound keys, then
   check any remaining bindings. A reference child with a graph column
   can check a bound graph itself.
3. Restrict the runs to the view's span. When ids ascend within a run,
   binary search can cut off the ends.
4. Merge ids in base order and intersect them with the selection.
   [As with a reference index](#83-secondarybyreference--sorted-val-rid-pairs),
   the merge can use a bitmap for dense ids or merge sorted runs.

This works only when base order preserves the expected order. For a
served `??o?` view in `index:ospg` order, that requires a base sorted
by `(s, p, o, g)`. Otherwise the reader tests the keep in place.

**Range or individual codes?** Consecutive codes can be treated as one
range. Two searches delimit a slice from its lower bound to its exclusive
upper bound. Searching each code separately can be better when another
binding or a span of row ids cuts each run down further. Ids need not
ascend across code boundaries, so a slice may need sorting. Several ranges
list one slice each, merged by row id.

**When does a listing pay off?** The planner compares estimated work
with testing the candidates. The following weights are in units of
rows tested, not elapsed time. A slice costs two searches, so several
ranges cost two each.

| Alternative | Listing cost | Compare with |
|---|---|---|
| [Test a located run](../core/src/store/query/planner/rules.rs#L274 "listing_pays") | 64 per search + 2 per listed row | Rows to test, accounting for the window |
| [Pass over a view](../core/src/store/query/planner/rules.rs#L326 "view_listing_pays") | 256 per search + 12 per listed row | View size + 8,192 for a served view or 2,048 otherwise |

The planner checks the estimate before searching and updates it after
each search. From the 16th search it uses the observed rate to estimate
the remaining rows. A located run can switch from testing to listing
if testing costs more than expected. A `keep` on a view makes the
choice before a later `window` is known.

A full count does not need rows in order. If no checks remain, it adds
the lengths of the [listed runs](../core/src/store/query/located/listed/listing.rs#L492 "listed_rows")
without reading or sorting row IDs. Otherwise, it can
[check runs separately](../core/src/store/query/located/run/window.rs#L383 "runs_worth_walking")
when they average at least 64 rows, or 128 when a bitmap can merge them.
It merges shorter runs first. Runs still in the index can be read in place
if they average at least
[`WALKED_IN_PLACE_RUN_ROWS`](../core/src/store/query/located/run/window.rs#L524)
rows. This avoids building a list of row IDs.

For a reference index slice, an in-memory count can
[split it by code](../core/src/store/query/located/listed/listing.rs#L682 "split")
and check runs in place when they average at least 512 rows. On file,
merging first avoids reading the same base leaves for many runs. A
window, stream or capped count also merges first to preserve order.

### 15.6 A column's bounds and value counts

[`probe_code_bounds`](../core/src/store/query/batch.rs#L346)`(&Probe, column)`
answers the least and the greatest code of one column over a probe's rows,
its keeps and window applied: those of the column `probe_codes` reads,
`None` where it has no row. Codes rank the terms by type and then by value
([file-format.md §5.1](file-format.md#51-the-order)), so over the valued codes
of one type section this is a `MIN` and a `MAX`, with no term decoded. Every
probe, keep, window and column has an answer; the probe and the column decide
what it costs. A window of no row answers `None` at once, nothing looked up.
Otherwise the first of these that applies answers:

| The probe and the column | Read | Cost |
|---|---|---|
| the pattern binds the column, to a term or a code, or a keep of one code bound to it does ([§15.1](#combining-keeps)) | `count_probe` of the window cut to one row: the bound code twice where that row is there | the count's, as far as the window's first row, beside the lookup of a term |
| a sorted table's run with nothing left to check, the column the one it sorts, the key after its bound prefix (`o` of `?p??` in `index:posg`, `p` of `s???` and `o` of `sp??` in the quad table) | the codes at the two ends of the window ([`end_codes`](../core/src/store/query/located/aggregate.rs#L215)) | the searches that locate the run, and two rows of one column, whatever the run's length |
| a reference run with nothing left to check over a base sorted by subject, the column `s` | the row ids at the two ends of the window, then the subjects at those two rows | the same, and two row ids |
| anything else | a pass over that column alone ([`bounds`](../core/src/store/query/batch/column_pass.rs#L16)), in chunks of 65,536 rows ([`PASS_ROWS`](../core/src/store/query/located/aggregate.rs#L25)): a located run's, as `probe_code_chunks` streams it, or the general match's view's | every row of the window, one column of it, beside the checks and keeps that find the rows |

A probe's terms are looked up as codes only on a view a located run can read,
one that selects every row. On a view narrowed to some rows, or with locating
off (`VORTEX_RDF_LOCATE=0`), the match takes the terms as they are given, and
the code of a bound column is looked up on its own. The count keeps the terms
because a view that still holds its pattern's pending matches answers a probe
binding the same term as one match of both patterns; with the term's code in
its place, it would read the view's rows.

A run has nothing left to check where its bound slots are a prefix of its
table's key and its keeps are applied whole. A range, or a set of one code or
of consecutive codes, on the slot the run sorts narrows it to a shorter run,
and a subject range over a base sorted by subject cuts a reference run to the
positions listing the range's rows; the ends of what is left are then the
answer's. A run that ascends in the column, with no keep left to test, asks
the base's statistics before its ends are given up, so a check every row
passes (a bound graph that every quad is in) leaves it its ends too. Any other
run asks them only as its pass needs them, as `probe_code_chunks` does: a
first window its first rows fill asks nothing. A keep left to test, a check
its rows decide, or a list of rows merged from another index takes the pass.

A reference index has ends for subjects alone
([`ascends_in`](../core/src/store/query/located/aggregate.rs#L202)).
`index:ref-p` lists a predicate's rows by row id, which is the quad table's
order: over a base sorted by subject the run's first row holds the least
subject and its last the greatest, but its objects start again with each
subject, and no table a reference store holds sorts a predicate's objects. So
the objects' bounds of `?p??` take a pass by reference, and two rows' codes by
copy.

[`probe_value_counts`](../core/src/store/query/batch.rs#L401)`(&Probe, column)`
answers the distinct codes of the column over the same rows, ascending, each
beside the number of rows holding it: the kernel `value_counts` of the column
`probe_codes` reads, sorted by code, and two empty columns where it has no
row. That is a `COUNT` by value, with no row handed out. It opens as the
bounds do: a window of no row is answered at once, and a column the pattern
binds holds the bound code alone, its rows counted by `count_probe`. A run
with nothing left to check that ascends in the column along a sorted table is
read at its boundaries or passed over, whichever costs less, and any other
probe's rows are passed over:

| The run and the column | Read | Cost |
|---|---|---|
| a sorted table's run with nothing left to check, the column the one it sorts, of `ROWS_PER_SEARCHED_CODE` (750) rows or more for each code it may hold | from the window's first position, the end of the code's rows by a search of the rest of the window, then the code there, to the window's end ([`searched_counts`](../core/src/store/query/located/aggregate.rs#L246)) | a search and a row a code, whatever the rows |
| anything else, a reference run's subjects too | a pass over that column alone ([`value_counts`](../core/src/store/query/batch/column_pass.rs#L34)), in chunks of 65,536 rows | every row of the window, one column of it, beside the checks and keeps that find the rows |

The codes a run may hold are not counted first, but bounded
([`counts_at_boundaries`](../core/src/store/query/located/aggregate.rs#L133)):
by the window's rows, by the codes from the one at its first position to the
one at its last, and, for `s` or `o` under a bound predicate, by the subjects
or objects the store counts for that predicate, where it holds the counts. A
window of fewer rows than one code's search is worth takes the pass at once,
with no end read and no statistics asked; a longer one asks them first, as
the bounds do, and passes where they leave a check. So 9,000 rows of 9 objects
by copy take 9 searches, 2,000 rows of 4 objects a pass once their ends are
read, and 300 rows of 100 objects a pass at once. A search that
crosses a leaf without a probe leaves the whole window to the pass, which
answers the same.

The pass counts a run of equal codes at a time, across the ends of its
chunks. While the codes ascend, each run goes on with the last code or
follows it, and nothing is hashed: a sorted run's column, or a predicate's
subjects by reference. From the first code that descends (a predicate's
objects by reference, its subjects by copy) the codes so far move to a hash
map, the later runs are added to it, and the end sorts it by code. Its memory
follows the distinct codes, not the rows.

On a file-backed store both reads yield to the runtime as they go, for a
mapped file's segments never keep one waiting: a pass between chunks, once it
has passed 65,536 rows since its last yield
([`paced`](../core/src/store/scan/column_reads.rs#L136)), whether the chunks are
a located run's or the general match's, and the boundaries between codes, each
code counted as `ROWS_PER_SEARCHED_CODE` rows. A read that is dropped stops
there, and its worker runs other tasks. The rows a pass counts are the
match's, those it is handed: the rows a run's checks test and reject are not
counted, so a located run whose checks pass few of the rows they test is walked
with few yields or none, as `probe_codes` and the counts walk it. A read of one
block or less returns on its first poll, and in memory no read yields, whatever
its size.

## 16. Source map

| Concern | File |
|---|---|
| `match_pattern`, `match_base`, `match_both`, `fold_row_ids`, `contains` | [`core/src/store/query/matching/mod.rs`](../core/src/store/query/matching/mod.rs) |
| The in-memory backend and its steps (`prefix_probe`, `residual_narrow`) | [`core/src/store/query/matching/memory.rs`](../core/src/store/query/matching/memory.rs) |
| The file backend and its steps (`locate_subject`, `prune_by_filter`) | [`core/src/store/query/matching/file.rs`](../core/src/store/query/matching/file.rs) |
| `ResidualCompare`; its compares and `mask_for`; its counts; what the statistics settle first (`ask_statistics`, `Classes`) | [`core/src/store/scan/residual.rs`](../core/src/store/scan/residual.rs), [`residual/compare.rs`](../core/src/store/scan/residual/compare.rs), [`residual/count.rs`](../core/src/store/scan/residual/count.rs), [`residual/statistics.rs`](../core/src/store/scan/residual/statistics.rs) |
| Layouts | [`core/src/store/layouts/mod.rs`](../core/src/store/layouts/mod.rs) |
| `QuadPattern`, `PatternCodes`, `Constraints`, `prepare_pattern` | [`core/src/store/layouts/pattern.rs`](../core/src/store/layouts/pattern.rs) |
| Dictionary residency and the async prelude | [`core/src/store/layouts/dictionary/handles.rs`](../core/src/store/layouts/dictionary/handles.rs) |
| `RowSelection` / `ViewSelection`, `LOCATED_POINT_READ_MAX_ROWS`, `SCATTERED_POINT_READ_MAX_ROWS` | [`core/src/store/view/selection.rs`](../core/src/store/view/selection.rs), [`selection/rows.rs`](../core/src/store/view/selection/rows.rs) |
| Gathering selected rows, point reads through cached probes | [`core/src/store/scan/gather.rs`](../core/src/store/scan/gather.rs) |
| `IndexResolution`, `ResolvedRowIds`, planners | [`core/src/store/indexes/mod.rs`](../core/src/store/indexes/mod.rs) |
| `LazyRowIds`, the in-memory `ComponentRun` they share with a serve plan, and a file's `FileRowIds` | [`core/src/store/indexes/lazy_ids.rs`](../core/src/store/indexes/lazy_ids.rs), [`lazy_ids/memory.rs`](../core/src/store/indexes/lazy_ids/memory.rs), [`lazy_ids/file.rs`](../core/src/store/indexes/lazy_ids/file.rs) |
| `IndexProbe` and the in-memory resolver | [`core/src/store/indexes/resolve.rs`](../core/src/store/indexes/resolve.rs) |
| The file resolver, locating index runs on file, rid point reads and scans | [`core/src/store/indexes/file.rs`](../core/src/store/indexes/file.rs), [`rid_reads.rs`](../core/src/store/indexes/rid_reads.rs) |
| Sorted quad copies (POSG / OSPG) | [`core/src/store/indexes/copy.rs`](../core/src/store/indexes/copy.rs) |
| Sorted `{val, rid}` pairs | [`core/src/store/indexes/reference.rs`](../core/src/store/indexes/reference.rs) |
| Serve plans and the shared decode tail | [`core/src/store/indexes/serve/`](../core/src/store/indexes/serve/mod.rs): [`memory.rs`](../core/src/store/indexes/serve/memory.rs) (`InMemoryServePlan`), [`file.rs`](../core/src/store/indexes/serve/file.rs) (`FileServePlan`), [`span.rs`](../core/src/store/indexes/serve/span.rs) (`ServedSpan`), [`read.rs`](../core/src/store/indexes/serve/read.rs) (`RowsRead`, `PointRead`) |
| Pushed-down filters, `eq_conjunction` | [`core/src/store/scan/file_exprs.rs`](../core/src/store/scan/file_exprs.rs) |
| Row-scan drivers, `restrict_scan` | [`core/src/store/scan/file_scans.rs`](../core/src/store/scan/file_scans.rs) |
| Subject runs located through the chunk probes | [`core/src/store/scan/subject_runs.rs`](../core/src/store/scan/subject_runs.rs) |
| How an exact selection is read (`ExactRead`, `MaskedRead`) | [`core/src/store/scan/read_plan.rs`](../core/src/store/scan/read_plan.rs) |
| Point reads and takes by id | [`core/src/store/scan/file_reads.rs`](../core/src/store/scan/file_reads.rs) |
| Split evaluation, pruning | [`core/src/store/scan/file_filter.rs`](../core/src/store/scan/file_filter.rs), [`split_filter.rs`](../core/src/store/scan/file_filter/split_filter.rs) (`SplitFilter`, `ConjunctOrder`) |
| The keep pass over a filter's splits | [`core/src/store/scan/file_keeps.rs`](../core/src/store/scan/file_keeps.rs) |
| Wide in-memory compares spread over the cores (`spread_mask`, `spread_ids`, the process's thread budget) | [`core/src/store/scan/spread.rs`](../core/src/store/scan/spread.rs) |
| Typed residual equality loops | [`core/src/store/scan/typed_eq.rs`](../core/src/store/scan/typed_eq.rs) |
| What a keep admits (`Keep`, `CodeRanges`) and the per-row test it compiles to (`KeepTest`) | [`core/src/store/query/keep/codes.rs`](../core/src/store/query/keep/codes.rs) |
| `Keep`, `keep` | [`core/src/store/query/keep/mod.rs`](../core/src/store/query/keep/mod.rs), [`memory/mod.rs`](../core/src/store/query/keep/memory/mod.rs), [`file.rs`](../core/src/store/query/keep/file.rs) |
| A set listed from its slot's own index: the listing (`Listing`), a run's and a view's | [`core/src/store/query/located/listed.rs`](../core/src/store/query/located/listed.rs), [`listed/listing.rs`](../core/src/store/query/located/listed/listing.rs), [`keep/listed.rs`](../core/src/store/query/keep/listed.rs) |
| `window` | [`core/src/store/query/window.rs`](../core/src/store/query/window.rs), [`window/file.rs`](../core/src/store/query/window/file.rs) |
| `empty_view` | [`core/src/store/mod.rs`](../core/src/store/mod.rs) |
| `size`, `size_capped`, `exists`, `selection_count` | [`core/src/store/read/count.rs`](../core/src/store/read/count.rs) |
| `Probe` (with `Probe::parse`, `Probe::from_slots`), `count_many`, `default_lookahead`, `run_probe`, `count_probe` | [`core/src/store/query/batch.rs`](../core/src/store/query/batch.rs), [`batch/probe.rs`](../core/src/store/query/batch/probe.rs) |
| `probe_code_bounds`, `probe_value_counts`: a run's two ends and its boundaries (`LocatedColumn`), and the passes over a column | [`core/src/store/query/batch.rs`](../core/src/store/query/batch.rs), [`located/aggregate.rs`](../core/src/store/query/located/aggregate.rs), [`batch/column_pass.rs`](../core/src/store/query/batch/column_pass.rs) |
| `DictReader`, `DictSnapshot`, `sections`, `prefix_range`, tolerant `encode` | [`core/src/store/layouts/dictionary/handles.rs`](../core/src/store/layouts/dictionary/handles.rs), [`order/sections.rs`](../core/src/store/layouts/dictionary/order/sections.rs), [`order/key.rs`](../core/src/store/layouts/dictionary/order/key.rs), [`term_dict.rs`](../core/src/store/layouts/dictionary/term_dict.rs) |
| `TermPredicate`, `Verdict`, `KindRanges`, the verdict rules, the regex subset | [`core/src/store/layouts/dictionary/predicates/mod.rs`](../core/src/store/layouts/dictionary/predicates/mod.rs), [`numeric.rs`](../core/src/store/layouts/dictionary/predicates/numeric.rs), [`temporal.rs`](../core/src/store/layouts/dictionary/predicates/temporal.rs), [`literal.rs`](../core/src/store/layouts/dictionary/predicates/literal.rs), [`text.rs`](../core/src/store/layouts/dictionary/predicates/text.rs), [`regex_filter/mod.rs`](../core/src/store/layouts/dictionary/predicates/regex_filter/mod.rs) |
| The RDF/XSD datatype IRIs the predicates and the TypedObject layout share | [`core/src/common/vocab.rs`](../core/src/common/vocab.rs) |
| Column kernels (`distinct_first_seen`, `value_counts`, `take`, `group_ids`, `fold_by_group`, `sum_selections`, `equi_join_indices`) | [`core/src/columns/mod.rs`](../core/src/columns/mod.rs), [`group.rs`](../core/src/columns/group.rs), [`fold.rs`](../core/src/columns/fold.rs), [`fold/selections.rs`](../core/src/columns/fold/selections.rs), [`join.rs`](../core/src/columns/join.rs) |
| `join_count`: a join's pair count, from the counting pass alone, no pair allocated | [`core/src/columns/join.rs`](../core/src/columns/join.rs) |
| The `max_pairs` cap of `equi_join_indices` and `CodeGroups`: a pair count past it is refused before any output is allocated, as `Err(pairs)` (`JoinTooLarge` in Python) | [`core/src/columns/join.rs`](../core/src/columns/join.rs) |
| `CodeGroups` (`build`, `count`, `join`): the right key column grouped by code once and probed by any number of left slices | [`core/src/columns/join.rs`](../core/src/columns/join.rs) |
| `CodeGroups::for_join`, `costly_to_group`: a one-shot join's right rows grouped by a much smaller left column's codes when grouping them by their own would be costly (a table wider than 65,536 slots, or a map of mostly distinct codes) | [`core/src/columns/join.rs`](../core/src/columns/join.rs) |
| `CodeGroups::gather`: the joined columns filled as the pairs are found, with no pair index columns built | [`core/src/columns/join.rs`](../core/src/columns/join.rs) |
| View state (`QuadsSource`, its accessors, view constructors and `located_window`), a file base and its filter (`FileBase`, `FileFilter`) | [`core/src/store/view/mod.rs`](../core/src/store/view/mod.rs), [`file.rs`](../core/src/store/view/file.rs) |
| Read paths consuming the view | [`core/src/store/read/quads.rs`](../core/src/store/read/quads.rs), [`quads/file.rs`](../core/src/store/read/quads/file.rs), [`core/src/store/read/rows.rs`](../core/src/store/read/rows.rs), [`core/src/store/read/count.rs`](../core/src/store/read/count.rs) |
