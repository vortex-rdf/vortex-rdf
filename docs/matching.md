# How a quad pattern is resolved

This document traces what actually runs when a caller asks
[`VortexRdfStore::match_pattern`](../core/src/store/query/matching/mod.rs) for the quads
matching a `(subject, predicate, object, graph)` pattern — every stage, every
decision point, and how the answer changes with the pattern shape, the storage
backend (in memory or file), the column layout and the secondary indexes
present; see [file-format.md](./file-format.md) for more details of the data structure. Every stage is illustrated on one small
store ([§1.1](#11-the-running-example)); how the paths' costs scale is in
[§13](#13-what-each-path-costs), and how to watch a match make its decisions
in [§14](#14-watching-a-match-happen).

---

## 1. What a match produces

`match_pattern` **materializes no rows**. It returns another
`VortexRdfStore` — a *derived view* over the same base data, carrying the
restrictions the pattern implies (what a file match reads to compose them is
in [§7](#7-the-file-path)):

| Backend | Restrictions a match can compose |
|---|---|
| In memory | a `RowSelection` over base row ids (`All` / `Range` / `Ids`), plus an optional serve plan |
| File | a pushed-down filter `Expression`, a `RowSelection` over file row ids, plus an optional serve plan |

Everything a view names is a **base row id** (i.e., row positions in the base quad columns). That is
what lets secondary indexes (whose `rid` columns address base rows) survive a
match, and what lets matches be chained.

Three pieces of vocabulary recur below:

- **`RowSelection`** ([`selection/rows.rs`](../core/src/store/view/selection/rows.rs)) — `All`,
  a contiguous `Range`, or an ascending unique `Ids` list. A range and an id
  list are mutually exclusive by construction.
- **`ViewSelection`** — `Exact(RowSelection)`, `Pending { ids, matches }` or
  `Residual(PendingResidual)`. Pending means an index resolved the match but
  the exact ids (`LazyRowIds`) were never computed: a serve plan answers
  reads without them, and with none (a by-reference run) a count takes the
  run's width, a window reads only its own rows and the first read that needs
  every id computes them;
  `matches` names the pattern they are the matches of when a match over
  every base row left them. Residual is an in-memory residual compare left
  pending until a read needs it: a keep a binary search locates narrows it
  first, a count or a window runs it only as far as it reaches, and any other
  read runs it once and keeps the matches.
- **Serve plan** ([`indexes/serve/`](../core/src/store/indexes/serve/mod.rs):
  `InMemoryServePlan` in
  [`memory.rs`](../core/src/store/indexes/serve/memory.rs), `FileServePlan` in
  [`file.rs`](../core/src/store/indexes/serve/file.rs)) — the
  matched quads read straight out of the answering index's own columns (a
  contiguous run) instead of gathering the primary columns at scattered row
  ids. Purely an optimization; the row ids alone are always sufficient.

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
`a` is Turtle's keyword for `rdf:type` (code 4). Row ids are base row ids,
and a range `[lo, hi)` excludes `hi`.

---

## 2. Top level: one match over the base

```mermaid
flowchart TD
    A["match_pattern(s, p, o, g)"] --> B["match_base(pattern, need)"]
    B --> C{"view holds the pending matches<br/>of a pattern over every row?"}
    C -- yes --> D["one match of both patterns"]
    C -- no --> E["stages A–C"]
    D --> F["return matched view"]
    E --> F
```

A store never changes once built or opened, so a match narrows its base
alone: `match_base` composes the pattern's restrictions into the derived
view through the stages below ([§3](#3-stage-a--prepare_pattern) to
[§5](#5-stage-c--backend-dispatch)), or, on a view that still holds the
pending matches of a pattern over every base row, matches both patterns as
one ([§10](#10-chained-matches)).

---

## 3. Stage A — `prepare_pattern`

Every match begins with
[`ResolvedLayout::prepare_pattern`](../core/src/store/layouts/pattern.rs), which
returns a `PatternCodes` **witness** — the object every later stage probes for a
term's column value — or `Prepared::Empty` when a bound term has no code
(§4). All three layouts produce a witness; only `Dictionary` does any work to
build it, and only it can answer empty. This is the single point in a match where a dictionary may
perform I/O, and the only reason the prelude is async at all.

| Layout | Residency | What the prelude does | Probe value |
|---|---|---|---|
| `Default` | — | nothing: the witness only holds the layout (never suspends) | the N-Triples string |
| `TypedObject` | — | nothing: the witness only holds the layout (never suspends) | the N-Triples string; the object decomposes into `o_kind`/`o_value`/`o_datatype`/`o_lang` |
| `Dictionary` | in-memory | seeds the role cache by an in-memory search of each term's section of the dictionary ([§15.4](#154-predicates-and-the-dictionary-handle)), role by role in `s`, `p`, `o`, `g` order, stopping at the first term the dictionary lacks: the pattern is then provably empty, and no stage reads the roles after it | `u64` code |
| `Dictionary` | file-backed | one search per bound role, bounded to the term's section and then to a window of the mapped dictionary child, all **concurrent** (`join_all`), seeding every bound role | `u64` code |

What the witness saves is likewise layout-dependent. Its **role cache holds
codes**, so under `Dictionary` a fully-bound pattern costs one dictionary search
per term however many stages and indexes ask for the same probe. The string
layouts have no code to cache: each probe re-renders the term's N-Triples form,
into a scratch buffer the witness owns so the render does not allocate.

`PatternCodes::constraints(...)` lowers the pattern into per-column equalities —
shared by both the in-memory mask scan and the pushed-down
file filter. **Only bound roles emit an equality**. The right-hand side of
each equality is the layout's probe value: the rendered N-Triples string for the
string layouts, the dictionary code for `Dictionary`.

**Example.** For `(ex:alice ? "Alice" ?)` — subject and object bound, predicate
and graph free — the prelude resolves what is bound and exists, and the equalities come out
as:

| Layout | What the prelude resolves | Emitted equalities |
|---|---|---|
| `Default` | nothing | `s = "<http://example.org/alice>"`, `o = "\"Alice\""` |
| `TypedObject` | nothing | `s = "<http://example.org/alice>"`, `o_kind = 2u8`, `o_value = "Alice"` |
| `Dictionary` | `s → 2`, `o → 1` — two searches of the dictionary, each inside its term's section | `s = 2u64`, `o = 1u64` |

The string layouts compare one column per bound role; `TypedObject` is the
exception, expanding a bound object into the 2–4 sub-column equalities its
decomposition implies — `"Alice"@en` would add `o_lang = "en"`, a typed
literal `o_datatype`. `Dictionary` compares `u64` codes, and short-circuits the
whole pattern to **`Constraints::AlwaysFalse`** the moment any bound term is
absent from the dictionary: for `(ex:carol ? ? ?)` the subject resolves to no
code, and nothing below ever runs.

---

## 4. Stage B — the provable-emptiness gate

```rust
let Prepared::Codes(mut codes) = self.layout.prepare_pattern(pattern).await? else {
    return Ok(self.empty_view());
};
```

Only the Dictionary layout can reach this: a term missing from the dictionary
cannot match any base row. `empty_view()` returns a view selecting nothing, with its indexes and components dropped (so a chained match on it runs no pointless lookups).

The prelude decides it from its own role cache (`roles[r] == Some(None)`)
rather than compiling `Constraints` just to test for `AlwaysFalse`: the string
layouts are never empty, and every stage below compiles its own constraints
over whatever the fast paths leave residual. A witness the prelude hands back
has every bound role resolved, so no probe below reads a role it left
unresolved: a resident dictionary's prelude stops at the first absent term
only when it answers empty.

The string layouts (`Default`, `TypedObject`) never prove emptiness here; an
unknown term simply matches zero rows later on.

**Example.** `(ex:carol ? ? ?)` on the Dictionary store ends here on either
backend: `ex:carol` has no code, and the empty view comes back
without a search, an index lookup or a scan. On a
`Default` store the same pattern is not provably empty: the subject search of
stage 1 finds the empty run `[4, 4)` (`ex:carol` sorts after `ex:bob`), and the
later stages see an empty selection and skip.

---

## 5. Stage C — backend dispatch

Here it is decided **where the base rows live**. `match_base` matches on the
[`Backend`](../core/src/store/view/mod.rs#L47) of the store's
[`QuadsSource`](../core/src/store/view/mod.rs#L36) and hands that backend's
base and the prelude's witness to the matching backend. `InMemory` holds the
base array (and any index components) resident (i.e., loaded into RAM), so its stages narrow a
`RowSelection` directly and run synchronously. `File` leaves the rows on disk,
so its stages can only *define* a filter and a selection for the next scan
([§7](#7-the-file-path)), and the arm is async because its chunk probes and
index locates may fetch segments.

Before it dispatches, `match_base` drops **a graph every quad of the base is
in** from the pattern: it constrains nothing. The backend keeps the exact
bounds of the base's graph column
([`column_bounds`](../core/src/store/view/mod.rs#L59): an in-memory base's
zone map, a file's footer), and when both are the bound graph's code
([`eq_on_bounds`](../core/src/zone_stats/zone_map.rs#L420)), every row of the
base is in that graph, whatever rows the view selects.
Kept, the graph would be a term an index's run does not answer: in memory it
is checked inside a serving index's run or compared by stage 3, which costs
the view its serve plan ([§6.4](#64-keeping-or-dropping-the-serve-plan)); on
file a copy's serve plan drops its `row_range` and filters the index child
([§8.2](#82-secondarybycopy--two-sorted-quad-copies)). Every quad of the
running example is in `""`, so there `(? a ? "")` is matched as `(? a ? ?)`
and `(? ? ? "")` as `(? ? ? ?)`. The string layouts keep no bounds for
their graph column, and keep the graph.

```mermaid
flowchart LR
    A["match_base"] --> G["drop a bound graph<br/>every base quad is in"] --> B{"Backend"}
    B -- "InMemory" --> C["match_base_in_memory (sync)"]
    B -- "File" --> D["match_base_file (async)"]
```

---

## 6. The in-memory path

[`match_base_in_memory`](../core/src/store/query/matching/memory.rs#L45) runs four stages
over the base `StructArray`. Each one asks the same two questions — *can I answer
part of this pattern cheaply?* and *which rows survive?* — narrowing the shared
`RowSelection` and clearing whatever pattern components it answered, so the next
stage only sees what is left.

Only the *struct* is canonical. Its columns stay in the compressed encodings
every in-memory construction gives them
([`adopt`](../core/src/store/construct.rs#L127)), and the stages below
search them in place through the cached encoded-search probes. No stage
decompresses a column; a match decodes nothing but the rows a mask scan has to
compare ([§6.3](#63-residual-column-filtering)).

```mermaid
flowchart TD
    S0["<b>Prelude</b> — take the base as a struct, materialize a chained view's deferred ids (those that name<br/>no pattern, §10), and remember whether this view started unrestricted"] --> S1

    S1{"<b>Stage 1</b><br/>Is the subject bound?"}
    S1 -- "yes — binary-search its rows, then each further bound role in<br/>(p, o, g) order inside it, and keep only those rows" --> S2
    S1 -- "no — proceed to Stage 2" --> S2

    S2{"<b>Stage 2</b><br/>Are there indexes for this pattern?<br/>"}
    S2 -- "no — nothing left bound, an empty selection, or under 4,096 rows" --> S3
    S2 -- "yes — ask the indexes to resolve what is still bound" --> S2r

    S2r{"What did the indexes answer?"}
    S2r -- "the term is absent from the indexed data" --> X
    S2r -- "declined — no index fits this pattern shape" --> S3
    S2r -- "resolved — fold its row ids into the selection (or leave<br/>them deferred) and hold onto the serve plan it offered" --> S3

    S3{"<b>Stage 3</b><br/>Any bound term the fast paths did not answer,<br/>and any row left to test it on?"}
    S3 -- "no — nothing left to compare, or nothing left to compare it against" --> S4
    S3 -- "yes — compare those columns, over the selected rows only" --> S4

    S4["<b>Stage 4</b> — drop the serve plan unless the index's own resolution is<br/>the only thing that narrowed this view"] --> S5["the derived in-memory view"]

    X["empty view — no rows, indexes and components dropped"]
```

Each stage in the code, and where the details are below:

| Stage | Code | Details |
|---|---|---|
| Prelude | [`memory.rs:53-79`](../core/src/store/query/matching/memory.rs#L53-L79 "MemoryBase") | [§6](#6-the-in-memory-path) |
| 1 · prefix probe | [`prefix_probe`](../core/src/store/query/matching/memory.rs#L210), [`search_sorted_bounds`](../core/src/store/array.rs#L233) | [§6.1](#61-prefix-probe) |
| 2 · secondary-index routing | [`memory.rs:82-162`](../core/src/store/query/matching/memory.rs#L82-L162 "Secondary-index routing"), [`resolve_indexes_in_memory`](../core/src/store/indexes/mod.rs#L529), [`fold_row_ids`](../core/src/store/query/matching/mod.rs#L278) | [§6.2](#62-secondary-index-routing) |
| 3 · residual column filtering | [`memory.rs:164-179`](../core/src/store/query/matching/memory.rs#L164-L179 "residual column filtering"), [`residual_narrow`](../core/src/store/query/matching/memory.rs#L291), [`typed_residual_ids`](../core/src/store/scan/typed_eq.rs#L230), [`mask_for`](../core/src/store/scan/residual/compare.rs#L139) | [§6.3](#63-residual-column-filtering) |
| 4 · finalize | [`memory.rs:181-188`](../core/src/store/query/matching/memory.rs#L181-L188 "Keep the serving plan") | [§6.4](#64-keeping-or-dropping-the-serve-plan) |

### 6.1 Prefix probe

Engages when the subject is bound **and** the base's `s` column carries the
`IsSorted` stamp. The stamp witnesses more than the subject column's order: the
rows are in global `(s, p, o, g)` order — nothing this crate writes lacks it:
every builder sorts, and a gather preserves the order it inherits. So the
stage is skipped only for rows that arrived without the provenance — a
foreign writer's file, whose `quads_sorted: false` keeps
[`with_subject_stamp`](../core/src/store/array.rs#L106) from inventing a stamp
those rows never earned. Building such a store again from its quads restores
the fast path.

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
| `(ex:bob foaf:knows ex:alice "")` | `s = 3` → `[2, 4)` | `p = 6` → `[3, 4)`; `o = 2` → `[3, 4)`; `g = 0` → `[3, 4)` | `Range [3, 4)` — what `contains` runs |
| `(ex:alice foaf:knows ? ?)` | `[0, 2)` | `p = 6` within `[0, 2)` → empty: `foaf:knows` exists, but not under `ex:alice` | an empty range; stages 2 and 3 skip |
| `(ex:alice ? "Alice" ?)` | `[0, 2)` | `p` unbound — `o` is not consulted, the probe cannot skip a role | `Range [0, 2)` with `o` still bound, for [stage 3](#63-residual-column-filtering) |

Under `Default` or `TypedObject`, `(ex:alice a ? ?)` still finds `[0, 2)` —
through `search_sorted_bounds` on the string column — but `p` stays bound and
stage 3 compares it over those two rows.

**Cost.** A prefix-answered match is a fixed handful of binary searches, so it
does not grow with the run it finds. The string layouts pay a per-call search
instead of a cached probe, plus a compare over the run per residual role.

### 6.2 Secondary-index routing

Each index's `choose` **declines any pattern with a bound subject** — the
sorted `s` column is the better access path — so this stage only ever answers
predicate/object shapes.

The gate `worth_indexing = !prefix_narrowed || selection.len() >= 4096`
(`INDEX_ROUTING_MIN_ROWS`) exists because an index lookup costs
`O(rows matching that component)` regardless of how few rows the view still
holds. Once the subject search has cut the view to a handful of rows, filtering
those rows column-wise is cheaper. Nothing is lost by skipping: a view narrowed
by something else discards any serving plan anyway.

Note the disjunction: `prefix_narrowed` is **stage 1's answer** — whether a
subject search narrowed the view — so the row count is consulted only after a
successful subject search. A pattern with no bound subject never runs stage 1,
and so reaches the indexes whatever the view's size — chained or not.

That leaves one case for the count to guard, and it is the reason the stage
sees such patterns at all: stage 1 clears `pat.subject` when it succeeds, so an
`s`-and-`p`-bound pattern arrives here as a bare predicate the indexes *would*
resolve — at a cost proportional to every row carrying that predicate, to
narrow a view the binary search has already cut to a handful of rows. Below the
threshold, filtering those rows in stage 3 is cheaper. Two further guards sit
beside `worth_indexing`: the selection must still be non-empty, and something
must still be bound (`pat.any_bound()`) — a pattern the prefix probe answered
in full leaves the indexes nothing to resolve, so they are never consulted.

`resolve_indexes_in_memory` tries the store's indexes **in preference order**
(`SecondaryByCopy` before `SecondaryByReference`; the in-memory index set is
taken from `ALL_INDEX_TYPES` in that order) and takes the first that does not
decline. It answers with one of three resolutions:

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
([`GraphCheck`](../core/src/store/indexes/graph_check.rs#L44)) instead of
stage 3 comparing the graph at the base rows the run lists:

- a zone whose bounds or recorded graphs rule the graph out is skipped, and
  a zone of the graph alone is taken whole;
- a mixed zone is counted from its recorded graphs when the run holds the
  whole zone, else on the graph column's encoding (`count_eq`), else by
  comparing its graphs; its matching rows are found on the encoding
  (`eq_offsets`). A string graph column's map records each zone's bounds
  alone, so its mixed zones are compared.

The resolution marks the graph resolved with its keys (`ResolvedRoles`), so
stage 3 has nothing left to compare it on, and the run's ids are its matching
rows: a count adds the zones' counts and decodes no id; a window of a run
whose ids ascend (by reference) skips the zones before it by their counts and
reads the rest in growing runs of zones until it fills, as a window of a
compare left pending does ([§6.3](#63-residual-column-filtering)); a capped
count (an ASK) stops at the zone that meets its cap.
A run whose ids follow its copy's order (by copy) serves the view whose sole
restriction it is, whatever the match is for (`IdsNeed`): the view keeps a
serve plan over the run with its check still pending, shared with the view's
pending ids, so the match tests no row and every read of the view comes in the
component's order. A count adds the zones' counts; a window checks only the
zones up to its last row
([`window_span`](../core/src/store/indexes/graph_check.rs#L174)), so each
window of the match is a slice of its whole read; a keep the run's searches
answer checks the graph only at the rows they find, each run of them compared
on its own, where that costs less than checking the run whole (else the run is
checked once, as below, and they are cut from its rows), and one located in
the base checks none
([`served_span_in`](../core/src/store/indexes/graph_check.rs#L153),
[§15.1](#151-keep--a-code-set-or-range-per-column)); the first partition, read
of every row or keep a pass answers finds the run's matching rows once, for
the plan and the ids alike: their positions in the component beside their row
ids (one range of the component when they are contiguous), read in the
component's order, the graph pinned beside the keys for a keep; its ids stay
pending, never sorted. Until then the view's statistics bound its rows by the
run's width. A view a chained match or the prefix probe narrowed too keeps no
plan ([§6.4](#64-keeping-or-dropping-the-serve-plan)) and reads in base order,
which such a run's ids do not follow: its window with a limit or capped count
leaves the graph to stage 3, whose zones over the run's ids in base order
reach the window without finding every match first, and its other reads check
the run, its ids sorted when a consumer needs them. A graph absent from the
dictionary answers `Empty`. Without a graph zone map (a
string layout's reference children hold no graph column) or with zones off,
the graph is left to stage 3.

**Examples** (what each index holds for the running example is laid out
where the index is described: [§8.2](#82-secondarybycopy--two-sorted-quad-copies)
for the sorted copies, [§8.3](#83-secondarybyreference--sorted-val-rid-pairs)
for the `{val, rid}` pairs).

| Pattern | With `SecondaryByCopy` | With `SecondaryByReference` |
|---|---|---|
| `(? a ? ?)` | `choose` picks the POSG family; `p = 4` bounds `index:posg` to `[0, 2)` (rids `0, 2`) → `Resolved`, `Lazy` rids, plan over that run. The view started `All`, stage 1 never ran, nothing is left bound → the ids stay **pending** and the plan is kept | `ref-p`, `val = 4` → `[0, 2)` → `Lazy` rids, no plan; the run is the view's sole restriction, as by copy → the ids stay **pending** until a read needs them (`Ids [0, 2]`, already in base order) |
| `(? a foaf:Person ?)` | the `(p, o)` prefix: `p = 4` → `[0, 2)`, then `o = 5` within it → `[0, 2)`; both components resolved, nothing residual | the object is preferred: `ref-o`, `val = 5` → `[2, 4)` → rids `[0, 2]`; `p` stays bound, and stage 3 tests it on those two rows |
| `(? ? ? "")` | every quad is in `""`: the prelude drops `g`, and nothing is left to route. Over a base of several graphs no family sorts by `g` → `Declined`; stage 3 scans `g` | same |
| `(? a ? "")` | every quad is in `""`: the prelude drops `g`, and this is `(? a ? ?)`. Over a base of several graphs `p` resolves as above, and `g` is checked inside the run, on `index:posg`'s own `g` column: the run's matching rows are found now, and the plan serves them in `index:posg`'s order, their ids pending. Zones off: the lazy ids materialize, stage 3 tests `g` on them, and stage 4 drops the plan | as `(? a ? ?)`; over several graphs `ref-p` → `[0, 2]`, `g` checked on `index:ref-p`'s own `g` column; zones off, stage 3 tests `g` |
| `(ex:alice ? "Alice" ?)` | stage 1 cut the view to 2 rows, under `INDEX_ROUTING_MIN_ROWS` → routing skipped (`worth_indexing` is false); on the 1M store a subject run is 10 rows, so the same | same |
| `(? ? "Carol" ?)`, `Default` layout | the dictionary cannot prove absence, the index can: the `index:ospg` run for `"Carol"` is empty → `Empty` → empty view | `ref-o` run empty → `Empty` |

**Cost.** A by-copy resolution slices its run's rids without decoding them,
whatever the run's width, and so does a by-reference one that is the view's
sole restriction: its rids are decoded by the first read that needs them, in
proportion to the run. One the view restricts further (a residual term)
decodes them at match time. Without an index the same shapes fall to stage
3's scan of the column.

### 6.3 Residual column filtering

Whatever no fast path answered is compiled to constraints ([§3](#3-stage-a--prepare_pattern))
and compared column-wise, over **only the rows the view still selects**. The
compile can in principle answer `AlwaysFalse` — an empty view — but not here:
the residual binds a subset of roles the [stage B gate](#4-stage-b--the-provable-emptiness-gate)
already resolved, so that arm exists for totality.

First, over a selection wider than a zone, the **whole bounds** of the
base's columns settle what they can: each code column's zone map (below)
keeps its exact smallest and largest code (a string column's, the least and
greatest of its zones' bounds,
[`StringZones::on_column`](../core/src/zone_stats/strings.rs#L196))
([`column_bounds`](../core/src/zone_stats/zone_map.rs#L237)). A code outside
its column's bounds leaves the selection no row; bounds that are both the
code drop the equality from the compare; with no equality left the
selection is the answer, compared nowhere
([`ask_statistics`](../core/src/store/scan/residual/statistics.rs#L54)). The rule for
`x = c` on exact bounds is one function, which a file's located runs apply
too, at the footer and zone by zone
([`eq_on_bounds`](../core/src/zone_stats/zone_map.rs#L420)): it refutes where
Vortex's own falsifier of `x = c` does and proves where its satisfier does
(on a column without nulls). It reads the bounds directly: building and evaluating
Vortex's proofs costs tens of µs per residual, more than many whole
compares. (A graph equality on a one-graph store never gets here: the
prelude drops it.) The view
still counts as narrowed by the residual (a serve plan is dropped, the rows
read in base order), and a selection the statistics empty keeps the view's
indexes.

Then the **zone classes** narrow the rows to compare. An in-memory base keeps
a zone map of each code column's 8,192-row zones (their exact bounds, and
for `g` the graphs each zone holds with their rows,
[`QuadZones`](../core/src/zone_stats/quad_zones.rs#L49)), and under the
string layouts one of each string column (each zone's smallest and largest
value cut to 64 bytes and its null count, as Vortex's writer records them,
[`StringZones`](../core/src/zone_stats/strings.rs#L79)) and of the typed
object's kind. A build takes them in the pass that compresses its columns,
and a store loaded from a file (`from_file_in_memory`, `from_bytes`) reads
them from the file's zone tables, so no query pays for them. A base without
them (one loaded from a file written in flat leaves) skips this step. Over a
selection wider than a zone, the zones it touches are classed against the
equalities left ([`Classes`](../core/src/store/scan/residual/statistics.rs#L117),
[`ColumnZones::holds`](../core/src/zone_stats/zone_map.rs#L263),
[`StringZones::holds`](../core/src/zone_stats/strings.rs#L183)): "none"
where a value lies outside a zone's bounds (a term below its smallest value
or above a known largest) or the zone's recorded graphs lack it, "all" where
every bound column's zone bounds are its value (a term's, in a zone with no
null), mixed otherwise (a test pins the classes to Vortex's falsifier on
each zone). The
selection's rows in "none" zones are skipped, those in "all" zones taken
uncompared, and those in a mixed zone compared on the columns it leaves
unsettled, adjacent zones of one class as one run
([`ResidualCompare::rows`](../core/src/store/scan/residual.rs#L333)); when
the runs to compare hold more than half the selection, the whole selection is
compared once instead if they are several, or if the selection is every row
of the base: Vortex compares the whole base on its encodings, but decodes the
bit-packed chunks of a run, a slice of it, before comparing them. One run of
a range the sort prefix leaves, a slice either way, or of an index component,
compared on its encoding either way, is compared alone. Each compare decides
whether to decode its columns on the residual's whole selection, so a
residual over every row decodes them once for all its runs. A residual left
pending (below) keeps its classes, and counts and windows by them.

With zones off (`VORTEX_RDF_ZONES=0`) only the bounds are read
([`unasked_classes`](../core/src/store/scan/residual/statistics.rs#L83)): past a zone's
rows, the zones whose bounds leave a code out are skipped and the rest
compared, adjacent ones as one run, no zone taken whole and none counted
from a record or an encoding. A code most zones may hold (a predicate or
graph spread over every zone) leaves everything to compare.

Then two implementations, in order:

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

Over a wide selection either one spreads over the host's cores
([`spread_ids`](../core/src/store/scan/spread.rs#L101), [`spread_mask`](../core/src/store/scan/spread.rs#L83)): the selection
is cut into morsels of at most [`MORSEL_ROWS`](../core/src/store/scan/spread.rs#L55) (131,072)
rows in base order, which the calling thread and the helper threads it
leases take one at a time, and their answers are joined in morsel order (the
typed loop's ids end to end, the mask scan's masks into one before
`RowSelection::refine`), so that they are the one-thread compare's. The
helpers are scoped threads of the call. Only a compare running alone
spreads: queries running at once keep the cores busy with more than their
compares, and a spread compare costs more CPU than one on a thread, so a
compare starting while another runs stays on its caller's thread. A wide
compare's caller counts its thread into one budget for the process, the
host's cores, whether or not one is free. Finding no other compare running,
it answers a first piece alone, a quarter morsel
([`FIRST_PIECE_PART`](../core/src/store/scan/spread.rs#L159)), in which compares starting with it count in,
then leases up to [`MAX_HELPERS`](../core/src/store/scan/spread.rs#L152) (seven) of the other threads if none
has. Else it answers the rest itself, as one more piece, but a mask scan of
every row of the base compares the whole base again instead, on its encodings
([`Scan::whole_again`](../core/src/store/scan/spread.rs#L142)). A helper hands its thread back between
morsels to a compare starting after it was leased and finding every thread
held. Four queries started together on
four cores so run as they do on one thread each, where compares leasing the
threads left to them ran them 1.2 to 1.5 times slower. A host of one core
(wasm) never spreads, and `VORTEX_RDF_SPREAD=0` (an ablation switch, read
once) keeps every compare on its caller's thread. A morsel is a slice of the
base, so a mask scan of every row, spread, gives up the compare of the whole
base on its encodings (above); the typed loop reads a morsel's rows as it
reads the base's. A file-backed scan needs none of this: it
spreads its splits over the runtime's workers already.

The typed loop spreads from four morsels (524,288 rows), which it tests for
two equalities in 0.7 to 0.9 ms on one thread and in about 0.6 times that
spread. The mask scan compares one column after another, and a lone
equality's scan is bound by memory more than by the cores, so it spreads
from sixteen morsels divided by its equalities, rounded up, and from two at
least: two million rows for one equality, a million for two, 786,432 for
three, 262,144 for eight or more. Short of these gates, starting and joining the
helpers costs about what they save: one equality's scan of a million rows
takes 0.4 to 0.9 ms on one thread, and from 0.8 to 1.2 times that spread,
the morsels' slicing included.

The whole stage is skipped unless **both** halves of its gate hold: some term
is still bound (stages 1 and 2 clear the components they answer, so a pattern
they fully resolved arrives with nothing to compare) and the selection is still
non-empty (nothing to compare it against). Skipping on the first half is a real
saving, not just a formality: `mask_for` would return `None` without reading a
row, but its arguments — `selection.apply` through the array optimizer, plus a
struct canonicalization — are exactly the per-call cost the gate avoids.

**Left pending until a read needs it.** A compare over more rows than one
8,192-row piece holds is left pending
([`PendingResidual`](../core/src/store/view/pending.rs#L72)) as the view's
selection (`ViewSelection::Residual`), whatever the caller does next, as a
file view's filter is pushed down and left pending; a selection no wider
than one piece is compared at once and its matches kept as the view's ids
([`residual_selection`](../core/src/store/view/pending.rs#L41)). A keep a
binary search locates in the rows still to compare
([§15.1](#151-keep--a-code-set-or-range-per-column)) narrows them and leaves
the compare pending over them, compared at once where they fit a piece; any
other keep compares first, skipping the zones holding none of its codes
where the compare goes zone by zone. A read of rows (`quads`, the chunk streams, a
chained match, `partitions` of more than one part) compares the whole
selection once and keeps the matches, shared by every clone of the view, so
a later read compares nothing. Until then the view's statistics describe
the compare as a pending filter's: `pending_filter`, the rows it compares
as the bound, unless the store's predicate counts count the view (below)
([interfaces §3](interfaces.md#3-what-a-view-promises-before-it-is-read)).

A count or a window compares only as far as it reaches. Once the matches are
kept, counts and windows read them. Before, a window of one row or more whose
offset and limit reach every selected row takes the compare whole, as a read
does, and so does a count at such a cap without zone classes; with them it
counts zone by zone, as a count without a limit does (below). A window of no
rows reads nothing, wherever it starts. Short of every row, with zone classes,
`size_capped` counts the zones in base order until the cap, each unread where
it can be (below). `window` skips the zones whose matches all lie before its
offset, counting each unread while matches are left to skip, then reads the
matches from the zone holding its first in runs of zones, until it fills
([`ResidualCompare::window`](../core/src/store/scan/residual.rs#L271)). The
runs grow as the pieces below do, in the rows they read: a run takes zones
while they fit in its size, a zone's rows first and four times as many each
run after, a zone no row of which can match reading none and starting or
ending no run. Each run is read as a read of rows reads a selection: "none"
zones skipped, "all" zones taken and adjacent mixed zones compared as one.
Nothing is counted first, as a compare finds a zone's matches, or none, for
about a count's cost. A window its first zone fills stops in that zone, and
one its matches never fill makes a handful of compares.
Without zone classes (zones off, or no zone map for its columns), both compare
the selection in pieces, in base row order, a zone's rows first and four times
as many each piece after, and stop at the piece that brings the rows they
need ([`Classes::Pieces`](../core/src/store/scan/residual/statistics.rs#L135)). The
bindings' ASK (`count_probe` at a limit of one, where no located run or
predicate count answers it) and `LIMIT` (`run_probe` with a limit) go
through these: an ASK over a
pattern every zone holds compares the first piece, not the store; the first
piece is above the typed residual's caps, so the mask scan compares it.

A count of a match binding only a predicate over every row, its graph free
or every base quad's, runs none of this where the store counts its
predicates (every Dictionary-layout build, and a file that carries the
counts, [file-format.md §3.2](file-format.md#32-the-predicate-counts)) and
the match left its compare or filter to run: the view holds every quad
with the predicate, and the counts are its count, capped or not. A match
an index answers is counted by its run, and rows compared as they matched
(fewer than one piece's, in memory) by their compare.

A count without a limit (`size`, through `count_probe` too where no located
run answers it) counts a compare not yet run zone by zone
([`ResidualCompare::count`](../core/src/store/scan/residual/count.rs#L25)): a
"none" zone counts nothing, an "all" zone its selected rows, and a mixed zone
with one column left to compare counts from the zone's recorded graphs when
the selection holds the whole zone, else on the column's encoding over
contiguous rows (the store's probe's `count_eq`); any other zone is compared,
adjacent ones on the same columns as one run. When the runs to compare hold
more than half the selection, the count compares the whole selection once
instead, as a read does, if they are several or if the selection is every row
of the base, and it keeps the matches, so a later count or read compares
nothing; otherwise it materializes no match. With zones off, or without zone
maps, the count compares the whole selection once and keeps the matches.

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

[`match_base_file`](../core/src/store/query/matching/file.rs#L29) composes the same
restrictions as the in-memory path, but **leaves the rows to the next scan**:
each stage decides what that scan will do, and the result is a filter
expression plus a row selection. The match itself reads only what those
decisions need: the chunk probes that locate a bound subject's run, what an
index resolution reads (its run's location, and its ids unless they stay
deferred), a chained view's pending ids (unless they name their pattern,
[§10](#10-chained-matches)), the zone-map statistics that prune, and stage
5's point reads.

```mermaid
flowchart TD
    F0["<b>Prelude</b> — take the filter and selection this view already<br/>carries from earlier matches; every stage below only adds to them"] --> F1

    F1{"<b>Stage 1</b><br/>Is the subject bound, on a sorted file, and does it probe as a code?"}
    F1 -- "yes — binary-search the subject column's encoded chunks for its exact<br/>row range, then each bound role behind it inside that range, and drop<br/>what was answered from the pattern" --> F2
    F1 -- "no — see §7.1 for when it engages" --> F2

    F2{"<b>Stage 2</b><br/>Worth asking the indexes?<br/>Only a subject range stage 1 already cut small says no"}
    F2 -- "no — fewer rows left than an index lookup would have to read" --> F3
    F2 -- "yes — ask the indexes to resolve what is still bound" --> F2r

    F2r{"What did the indexes answer?"}
    F2r -- "the term is absent from the indexed data" --> X
    F2r -- "declined — no index fits this pattern shape" --> F3
    F2r -- "resolved — take its row ids (or leave them deferred) and the serve<br/>plan it offered, and drop what it answered from the pattern" --> F3

    F3["<b>Stage 3</b> — lower whatever is still bound into a pushed-down filter,<br/>ANDed onto the filter this view already carried"] --> F4

    F4{"<b>Stage 4</b><br/>What names the rows the scan will read?"}
    F4 -- "an index resolved them — its ids, folded into the existing selection" --> F4b
    F4 -- "stage 1 bounded the subject — that row range" --> F4b
    F4 -- "neither, but there is a filter — the envelope its zone maps prune to" --> F4b
    F4 -- "neither — whatever the view already selected" --> F4b

    F4b{"<b>Stage 5</b><br/>Exact row ids, sparse in their splits, and a filter?"}
    F4b -- "yes — check the filter at those rows through the chunk probes:<br/>keep the ids that pass, drop the filter" --> F5
    F4b -- "no — the filter waits for the scan" --> F5

    F5{"Is the selection now provably empty?"}
    F5 -- yes --> X
    F5 -- "no — keep the serve plan only if this match is the view's sole restriction" --> F6["the derived file view: a filter plus a selection,<br/>both applied by the next scan"]

    X["empty view — no rows, indexes and components dropped"]
```

Each stage in the code, and where the details are below:

| Stage | Code | Details |
|---|---|---|
| Prelude | [`file.rs:39-41`](../core/src/store/query/matching/file.rs#L39-L41 "existing_filter") | [§7](#7-the-file-path) |
| 1 · subject chunk probe and prefix | [`file.rs:42-49`](../core/src/store/query/matching/file.rs#L42-L49 "A bound subject on a sorted file"), [`locate_subject`](../core/src/store/query/matching/file.rs#L224), [`locate_subject_run`](../core/src/store/scan/subject_runs.rs#L23), [`narrow_subject_run`](../core/src/store/scan/subject_runs.rs#L46) | [§7.1](#71-subject-chunk-probe) |
| 2 · secondary-index routing | [`file.rs:50-63`](../core/src/store/query/matching/file.rs#L50-L63 "With the subject already resolved"), [`resolve_indexes_file`](../core/src/store/indexes/mod.rs#L555) | [§8](#8-the-index-resolvers) |
| 3 · pushed-down filter | [`file.rs:20-89`](../core/src/store/query/matching/file.rs#L20-L89 "match resolution"), [`build_file_filter`](../core/src/store/scan/file_exprs.rs#L29) | [§7.3](#73-what-ends-up-on-the-view) |
| 4 · selection and serve plan | [`file.rs:68-69`](../core/src/store/query/matching/file.rs#L68-L69 "keep_serve"), [`fold_row_ids`](../core/src/store/query/matching/mod.rs#L278) and [`file.rs:153-167`](../core/src/store/query/matching/file.rs#L153-L167 "match resolved_selection"), [`prune_by_filter`](../core/src/store/query/matching/file.rs#L255), [`row_range_from_pruning`](../core/src/store/scan/file_filter.rs#L454) | [§7.2](#72-zone-map-pruning), [§7.3](#73-what-ends-up-on-the-view) |
| 5 · filter at sparse ids | [`file.rs:169-184`](../core/src/store/query/matching/file.rs#L169-L184 "Exact ids sparse in their splits"), [`point_filter_ids`](../core/src/store/scan/file_reads.rs#L238) | [§7.3](#73-what-ends-up-on-the-view) |

The two paths differ in what a stage produces, not in what it asks. In memory a
stage narrows a `RowSelection` directly; here stage 3 can only *describe* the
residual as a filter, and stage 4 turns whatever remains into row bounds the
scan can honour, from statistics alone. Stage 5 is the one that tests the
filter before the scan: exact ids sparse in their splits check it at their own
rows, point by point, because the scan's filter evaluation decodes every row of
each split they touch.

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

When no index resolved anything and no subject range was found,
[`row_range_from_pruning`](../core/src/store/scan/file_filter.rs#L454) runs one
`pruning_evaluation` per filter conjunct over the whole file — statistics only,
no row data — stopping at the first conjunct that leaves no row (the conjuncts
after it are never bound), and collapses the surviving mask to its enclosing
contiguous range. Interior gaps are kept (the scan's own per-split pruning skips them from
the same cached zone masks); only outer dead space is trimmed. The envelope is
memoized on the shared file handle, keyed by the filter expression.

Results: `Some(0..0)` when nothing can match, `None` when statistics exclude
nothing.

**Graph conjuncts.** A graph column's zones also record their graphs, each
with its rows (`vortexrdf.value_counts`, at most 16 per zone:
[file-format.md §3](file-format.md#3-the-store-root-vortex-rdfstorev2)). The
store registers a falsifier of `g = c` over them,
[`ValueCountsFalsifier`](../core/src/zone_stats/rules.rs#L26), which Vortex's
pruning applies beside the bounds. A zone whose bounds contain `c` but whose
recorded graphs don't is excluded too. So graphs spread across the zones (many
graphs, each zone holding a few, their codes interleaved) prune as well as
graphs sorted by zone. A zone holding more than 16 graphs records none and is
kept, as its bounds say. `VORTEX_RDF_ZONES=0` (an ablation switch, read once)
turns the falsifier off, and the bounds alone prune.

**Every-row zones.** A filter of equalities (`col = v` alone: the
Dictionary layout's codes, a string layout's terms) also takes the zones
where every row holds every value without evaluating it: a zone whose bounds
in each equality's column are both `v` (a string column's, with no null)
cannot hold a differing row, the rule Vortex's pruning of `col != v`
applies. Each split takes them off the quad table's zone maps for its own
zones ([`every_row_zones`](../core/src/store/scan/file_zones.rs#L134)): the
maps the file reads once per table and column
([`ZoneMaps`](../core/src/zone_stats/file_maps.rs#L53)), shared with the
located runs, a string column's read from its zone table, or for a column
written as one constant from its one segment
([`quad_check`](../core/src/zone_stats/file_maps.rs#L89)), and the
equalities' zone checks over them, built once per evaluation. The filter is
then evaluated only over the split's other rows, after their own pruning.
Counts and reads alike take them, but a string layout reads its rows by the
restricted scan, which leaves the zones to Vortex's pruning: its counts and
windows take them. A string layout's filter leaves the step out over a
selection of one zone's rows or fewer, as an in-memory residual asks no zone
below them ([`asks_statistics`](../core/src/store/scan/residual/statistics.rs#L22)): a
string column records nothing, so such a selection could take only a zone
one value fills, and a point read, which pruning narrows to the zone holding
its subject, evaluates its filter at once. `VORTEX_RDF_ZONES=0` leaves the
step out too.

**Recorded zones.** A count of such a filter also takes a zone that one
equality alone leaves mixed, every other one holding every row of it, where
that equality's column recorded the zone's values: the record's rows for the
code are the zone's matches, unread
([`unread_zones`](../core/src/store/scan/file_zones.rs#L163)). Only the
graph column records values, so this counts a graph's zones: those of
`???G`, or of a pattern binding more beside the graph (`?P?G`, `??OG`, …)
where every row of the zone holds each other code. A record says how many of
a zone's rows hold a code, not which, so the zone has to lie whole in the
split and every row of it be selected. Vortex cuts a long run of rows into
even splits whatever its zones, so a count moves each boundary two of its
splits share down to the start of its zone, where an equality's column
records values ([`count_ranges`](../core/src/store/scan/file_zones.rs#L100));
a zone a capped count's pieces cut (only in a range starting inside a zone,
as a window's first can), or one a keep or a window selects in part, is
evaluated, and reads evaluate every mixed zone. `VORTEX_RDF_ZONES=0` leaves
this step out too.

**Example.** `(? a ? ?)` on the Dictionary file without indexes pushes
`p = 4` down. The four-row file is one zone whose `p` statistics span `4..7`,
so nothing is excluded: the result is `None`, the selection stays `All`, and
the filter waits for the read. On the 1M file (128 zones of 8,192 rows) the
predicate `p0` occurs every 33 rows, so every zone keeps it (the log says
`range: false`) and the read evaluates the filter over the whole file.
`(? ? o0 ?)` matches two rows whose object the statistics of most zones rule
out, so pruning collapses the scan to the zones that can hold it
(`range: true`). Pruning matters most where the subject cannot be bisected: a
`Default` file's `(s0 ? ? ?)` has no chunk probe (string subject), but
subjects are sorted, so every zone's statistics but one exclude `s0` and the
read touches one zone rather than the file.

### 7.3 What ends up on the view

- **Filter** — the residual pattern, ANDed onto whatever earlier matches left.
  Components an index resolved are *excluded*: the row ids already are exactly
  their matches, so re-filtering would only re-read and re-compare that column.
  When the selection is exact row ids at most one per `POINT_READ_ROWS` (256)
  rows of the splits holding them, stage 5 reads the filter's columns at those
  ids through the chunk probes, keeps the ids that pass and leaves no filter
  ([`point_filter_ids`](../core/src/store/scan/file_reads.rs#L238)) — the
  in-memory residual step ([§6.3](#63-residual-column-filtering)) on file. A
  denser selection, or a filter that is not code equalities, keeps the filter.
- **Selection** — the first of these that applies: an index's row ids folded
  into what the view already selected, stage 1's subject range, the envelope
  zone-map pruning collapses the filter to, or the selection the view arrived
  with. An index's ids stay **`Pending`** — never computed — when the serve
  plan below survives, because the plan answers reads without them, and when
  they cover a located run (or the runs of it a bound graph left,
  [§8.3](#83-secondarybyreference--sorted-val-rid-pairs)) with nothing
  residual on an otherwise unrestricted view (a by-reference run), because
  the run's width is the count, a window reads only its own rows and the
  first read that needs every id reads them; in every other case they
  materialize here.
- **Serve plan** — kept only when this match is the view's sole restriction: no
  filter carried in, the incoming selection was `All`, and stage 1 found no
  subject range. The plan reads a contiguous run of the index's own columns,
  which stops being exactly the result the moment anything else narrows the
  view.

An `Exact` selection that is provably empty normalizes to `empty_view()` before
the view is built. A `Pending` one is left alone: its coverage is unknown by
design, and it may still materialize to nothing later, which every consumer
handles like any other narrow selection.

**Examples** — what the view holds after a match on the Dictionary file with
`SecondaryByCopy`:

| Pattern | Filter | Selection | Serve plan |
|---|---|---|---|
| `(ex:alice ? ? ?)` | none | `Range [0, 2)` from the chunk probe | none (a subject range) |
| `(ex:alice a ? ?)` | none — the prefix answered `p` | `Range [0, 1)` | none |
| `(? a ? ?)` | none — the index answered `p` | `Ids [0, 2]`, **eager**: the located run is 2 rows, under `EAGER_RID_READ_MAX_ROWS`. On the 1M file `P`'s run is 31,776 rows and the ids stay `Pending` | over the `index:posg` run |
| `(? a ? "")` | `g = 0` | `Ids [0, 2]` | **kept** — on file the plan carries the `g` equality itself; the in-memory twin drops it |
| `(? ? ? "")` | `g = 0` | `All` — pruning excluded nothing | none |
| `(? ? foaf:Person ?)` then `(? a ? ?)` on that view | `p = 4` ANDed onto nothing | the second match's `Ids [0, 2]` intersected into the first's | dropped: `existing_selection` was no longer `All` |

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

The match reads these ids whether or not a consumer then needs them (a
served read, a window or a count reads none), so it reads them at once only
up to 256 rows, a quarter of the 1,024 rows that a read a consumer asks for
takes point by point (`LOCATED_POINT_READ_MAX_ROWS`).

The serve plan is built from *every* bound non-subject component (p, o, **g**).
Its `row_range` is kept only when the graph is unbound, since the location
searched sort keys only. A bound residual term with no dictionary code matches
nothing, so the resolution is `Empty`.

**Example.** `(? a ? ?)`: the lead probe `p = 4` on `index:posg` — rows
`(2 4 5 0 · 0)`, `(3 4 5 0 · 2)`, `(3 6 2 0 · 3)`, `(2 7 1 0 · 1)` in that
order — bounds `[0, 2)`, whose `rid` column reads `0, 2`. In memory that slice
is handed back lazily with a plan over `index:posg[0, 2)`; on file the run is
located through the child's chunk probes and, being 2 rows, its rids are
point-read now (`Eager`) while the plan still serves the quads.
`(? a foaf:Person ?)` adds the windowed second search, `o = 5` inside
`[0, 2)`, and resolves both roles in one probe. `(? ? foaf:Person ?)` goes to
`index:ospg` — rids
`1, 3, 0, 2` — where `o = 5` bounds `[2, 4)`, rids `0, 2`. On the 1M file
`P`'s located run is 31,776 rows: past the ids a match reads at once, so they become a
deferred rid-only pushed-down scan and reads stream the run through the plan
— a scan of exactly that row range, no filter, split by row count into about
two splits per worker rather than the single leaf-chunk split the child's own
layout would make of the run. A stream of the quads runs its splits on the
runtime's workers and decodes there, except under a file-backed dictionary,
whose chunks decode two at a time ahead of the consumer
([file-format.md §8](file-format.md#8-reading-a-file)); a code read spawns
its splits from two up, as every split loop does.

**Cost.** Locating a run is a handful of binary searches on either backend,
whatever its width. Reading through the plan is what differs: a copy serves
a contiguous run of its own columns, where a by-reference or filter-only
match gathers the primaries at scattered ids or scans them through a filter;
narrow runs are point-read either way.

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

A bound graph (`?P?G`, `??OG` or `?POG` over a file of several graphs)
narrows the located run first, to the runs of its rows whose own `g` holds the graph
([`resolve_located_run`](../core/src/store/indexes/file.rs#L199)): with zones
on, over a run wider than a zone (8,192 rows), the child's zone map of `g`
skips the zones that rule the graph out and takes those of it alone whole,
and the rest of the run's `g` is read and compared. The graph is resolved
with the key, so no base row's graph is compared, and the runs' ids stay
`Lazy` as one run's do: a count adds their widths, a keep of a few subjects
locates them in the base ([§15.1](#151-keep--a-code-set-or-range-per-column)),
a window reads only its own rows' ids, and reading them all reads every
run's in one pass (their span a piece at a time, or, where they hold fewer
than one row in 16 of it, their rows alone). No run left, or a graph the
dictionary lacks, is `Empty`; a child written without `g` leaves the graph
to stage 5.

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
| Acquisition | slice the component's `[start, end)` run, or point-read it through cached probes when ≤ 1,024 rows; a stream slices a wider run ahead, in pieces of whole chunks growing fourfold from the first chunk to 65,536 rows | a located run: [`component_point_rows`](../core/src/store/scan/file_reads.rs#L490) point reads when ≤ 1,024 rows, else a projected scan of exactly its row range, split by row count across the workers ([`FileServePlan::read`](../core/src/store/indexes/serve/file/scan.rs#L98)); unlocated: the pushed-down projected+filtered scan of the index child, or of the keys' located run filtered on the residual terms alone |
| Constraints | implicit in the run's bounds (lead ± second key) | explicit `p`/`o`/`g` term equalities, bound lazily on first read |
| Dropped at match time when | anything else narrowed the view (including a bound graph a residual scan compares; one checked inside the run keeps it, over the run's rows of the graph) | an earlier filter/selection exists, or a subject range applies |
| Kept by | a window, keep, partition or chained match of the served view, narrowed, but a set of subjects located in the base, which drops it ([§6.4](#64-keeping-or-dropping-the-serve-plan)) | the same, its residual filter resolved |

Both decode through the shared `ServeDecode` tail, reading the copy's
`(s, p, o, g)` columns, which carry the primary names, and decoding them through
the layout the copies store (`Dictionary` codes, else `Default` strings — even a
TypedObject store's copies decode as `Default`). A serve read takes those four
columns only: a file plan's scan and its rows at positions project them, and an
in-memory plan slices or takes a struct of them. A point read of a `Dictionary`
copy (its kept rows, the runs a keep's searches found, or a run within the
point-read cap) reads only the columns the view's terms leave free, straight
into code buffers, and fills each pinned one with its code: every such read in
memory, and on file the code reads and the decoded reads (`quads()` and its
chunks). An in-memory plan's streams decode only the free columns off a slice
or a take too, `row_chunks` as `code_chunks`, and fill the pinned ones; a file
plan's scan, or its take where a probe declines, reads all four and decodes
only the columns its code chunks ask for. A file
plan's `row_chunks()` still reads all four at the rows
([`rows_at`](../core/src/store/indexes/serve/file.rs#L268)). The copy's `rid`
column is read
where a view needs its base row ids, at its rows alone: a keep that tests its
rows, a partition or chained match, a read that gathers the base at the ids.
In memory, rows that take a quarter of the run or more decode the run's ids
whole instead, once, and later narrowings cut theirs from that decode
([§15.2](#152-window-size_capped-exists)). A narrowing that holds its rows
unlisted (a range, or the runs a keep's searches found) counts them without
reading any.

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

`match_pattern` on an already-derived view composes rather than rebases:

- A view whose base selection is still the `Pending` ids a match left over
  every base row is exactly that pattern's matches: the ids, with the filter
  the match left beside them on file. When the match was built for its rows,
  or for a probe's keeps, and its run is at least 1,024 rows wide, or of
  unknown width (a file run the resolver did not locate), the pending
  selection names the pattern
  (`ViewSelection::Pending`'s `matches`; a narrower run costs less to compute than
  the pattern's terms cost to copy, `CHAIN_MIN_ROWS`). A match chained on such
  a view is **one match of both patterns** over every base row
  ([`match_both`](../core/src/store/query/matching/mod.rs#L232)): the pending ids
  are never computed, and two roles one index orders together are one run of
  it. A view built for its rows gets the ids in base order with no serve plan,
  as a chained match on an un-narrowed view leaves them; one only counted or
  windowed keeps what the match left. Two patterns that bind a role to
  different terms are matched one after the other, as below.
- A **narrowed served view** (a window, keep or partition of a served match,
  or such a view chained before; a subject set kept of the whole match and
  located in the base is a view on the base instead, which composes as any
  other) is filtered in place
  ([`served_chain`](../core/src/store/query/served.rs)): each bound
  term's probe value, as the copy spells it (a code, or an N-Triples string),
  is compared with the copy's own column at the view's rows, read in the
  index's order (the component's columns in memory, the child's on file), and
  the matching rows are kept on the plan. The result stays served, in the
  index's order, filtered; its ids stay pending and unsorted.
- Any other view composes. In memory, a still-`Pending` selection
  **materializes** at the top of `match_base_in_memory`
  (`selection.materialized()`); `unrefined` is then false, so no serve plan can
  be kept. On file, `existing_filter` is ANDed with the new one and
  `existing_selection` is intersected; `keep_serve` is false the moment either
  is non-trivial.
- The base array / file handle and the index components are **shared**, not
  rebuilt: the selection names base row ids, which no narrowing renumbers.

**Example.** `(? a ? ?)` on the in-memory `SecondaryByCopy` store gives a
view whose ids are pending with a plan over `index:posg[0, 2)` (a store this
small names no pattern, its run being two rows wide; take it as wider).
Calling `match_pattern(? ? foaf:Person ?)` on that view matches
`(? a foaf:Person ?)` over every base row: `index:posg` resolves the `(p, o)`
prefix to its run `[0, 2)`, whose rids are read in base order (`Ids [0, 2]`)
and whose plan is dropped. The first view's ids are never read. On the file
view the same happens, the combined match leaving no filter (an index answered
both roles). Over the four-row store itself, where no pattern is named, the
pending ids materialize first (`[0, 2]`); nothing narrowed the view *in this
call*, so the indexes are consulted and `index:ospg` resolves `o = 5` to rids
`0, 2`, materialized and intersected: `Ids [0, 2]`, the plan the second index
offered dropped.

---

## 11. What the derived view costs at read time

The match's decisions show up here
([`quads.rs`](../core/src/store/read/quads.rs),
[`rows.rs`](../core/src/store/read/rows.rs),
[`count.rs`](../core/src/store/read/count.rs)), a file view's base read
planned once for all of them
([`file_plan.rs`](../core/src/store/read/file_plan.rs): `CollectedPlan` for
a one-shot read, `StreamedPlan` for a stream):

| Consumer | With a serve plan | Without |
|---|---|---|
| `quads()` / `quads_vec()` | decode the plan's run (in memory: slice or point reads, a stream 65,536 rows a chunk; file: point reads ≤ 1,024 rows, else a range scan of the located run (`FileServePlan::read`); a projected+filtered scan of the child only when the run was not located) — the pending ids are never touched | gather the selection from the primaries (in memory a stream 65,536 rows a chunk, an id list over a base whose columns stay encoded read as `code_columns()` reads one); on file, read it by id or scan it as `ExactRead` chooses (below) |
| `shared_quads_vec()` / `shared_quad_chunks()` | as `quads()`, through the plan's shared-term decode twins — under the Dictionary layout one `Arc<str>` per distinct term of a chunk, under the string layouts one per run of rows repeating a term, each read in place, handed to every row that holds it | the same gather or file read, decoded to shared terms |
| `size()` | in memory a lazy component run knows its width without decoding, and a narrowing of it (a window, or a keep's searched runs) its rows' count without reading their ids; on file a located run's width, or the rows of the runs a narrowing kept, answers outright when no filter applies; a served view's plan counts a run its residual terms filter (a graph left after a free slot) inside its keys' run, its residual columns read by row range and compared, no row id read, the count kept on the plan, and rows a narrowing located answer unread; otherwise the ids materialize (then filter masks are counted if a filter is pending) | the store's counts, for a match binding only a predicate over every row that left its compare or filter to run, which then never runs; else selection length — a located reference run left pending answers with its width — or `count_matching_rows` over the filter, a zone its size or its recorded graphs count taken unread ([§7.2](#72-zone-map-pruning)) |
| `code_columns()` / `code_columns_gathered()` | read the four `u64` code columns straight off the index's own columns, in the index's order as `quads()` reads them: in memory point reads through its probes, at any count, as on file, for kept rows at their positions and for the runs a keep's searches found, each run of 64 rows or more as the window cuts it whole and the shorter ones between them at their rows in one batched read (`WHOLE_RUN_MIN_ROWS`), and for a run of at most 1,024 rows, else the component sliced to the run and each column decoded whole; on file a run whose ids are still deferred through the plan's scan ([`code_columns`](../core/src/store/indexes/serve/file.rs#L401)) | materialize the selection, then slice/gather the base's buffers — `code_columns_gathered` runs the full read pipeline where the zero-copy path declines (file-backed or non-canonical views), on file read by id or scanned as `ExactRead` chooses, a point read filling the code buffers straight from the chunk probes; in memory over a base whose columns stay encoded (read off a file or adopted from bytes) an id list of more than 256 rows read a column at a time, at most 65,536 rows of one chunk at a time, as the keep pass reads its column ([§15.1](#151-keep--a-code-set-or-range-per-column)): a piece with more than 16 of the ids, at least one per 16 rows from its first to its last (per 8 in a run-end piece), decoded across them, any other's ids read through the column's cached probe in one batched read, the codes straight into their buffers ([`listed_codes`](../core/src/store/scan/column_pieces.rs#L228)) |
| `row_chunks()` / `code_chunks()` | the plan's rows in the index's order, the ids never sorted: in memory gathered off the base at the run's ids, one window of ids per chunk, or, over a Dictionary base whose columns stay encoded (read off a file or adopted from bytes), read off the index component, per chunk a window of the run read point by point through its probes while the run is at most 1,024 rows, else slices of the run read ahead, growing fourfold from one chunk to as many whole chunks as 65,536 rows hold, each decoded once, its free columns only, and cut into its chunks, or a window of its kept rows read point by point, or of its runs read as runs (each of 64 rows or more whole, shorter ones at their rows), as on file; on file the index child's own chunks (the located range, the kept rows' positions, the runs a keep's searches found, read through the probes of the leaves they span, each run of 64 rows or more whole, a leaf's piece at a time, and shorter ones at their rows, a leaf's share at a time, or the filtered scan) cut to the cap, except TypedObject's rows, taken from the base a window of ids at a time | the selection's rows in base row order: sliced or gathered in memory, a window of more than 1,024 ids over a base whose columns stay encoded read as `code_columns()` reads an id list; on file read by id, by a pending filter's masks, or scanned |
| `nquad_line_chunks()` (the N-Triples/N-Quads export) | as `quads()`, in the index's order, each chunk written as N-Quads lines | as `quads()`, in base row order, each chunk written as N-Quads lines: gathered in memory; on file read by id or scanned as `ExactRead` chooses |

An exact file selection is read the cheapest way
([`ExactRead`](../core/src/store/scan/read_plan.rs#L37)): point by point
through the chunk probes when it has at most 256 rows (`SCATTERED_POINT_READ_MAX_ROWS`),
or ids at most 16 per split they touch (`POINT_IDS_PER_SPLIT`), and every
column has chunk probes; taken at its ids when they number at most one per 16
rows of their splits (`TAKE_ROWS`) and no filter is pending — each column
from its chunk probes' leaves, else split by split; scanned otherwise. A take
runs the in-memory gather's kernels over the wire-encoded leaves, where the
scan's row mask would filter a run-end column run by run over every split it
touches. A take whose
ids span leaves decodes each leaf's share on its own
([`ColumnChunks::take`](../encoded-search/src/layout/reads.rs#L241)): decoded as one
chunk, each share would decode its whole leaf before gathering its rows.

A one-shot read (`code_columns_gathered`, `quads_vec`, `shared_quads_vec`,
and the whole-base read a serialization makes) of a view whose pending filter is code equalities over columns with
chunk probes,
at a selection those reads decline, reads the filter's masks first
(`ExactRead::Masks`): the per-split filter loop a window runs
([§15.2](#152-window-size_capped-exists)), every split evaluated, in file order.
The rows the masks keep are then read the same way, by their density over the
splits holding them (`MaskedRead`): point by point, by one take, or, denser
than a take, each split projected at its own mask, the filter not evaluated
again. Each read reads only the columns the filter leaves free: every row
the masks keep holds the bound code in each column the filter pins, so the
read fills those in, a constant column of a quad read or a repeated code of
a code read ([`CodeEqs`](../core/src/store/scan/file_exprs.rs#L134), the
filter's equalities, read out of it once when the view is built). A point
read of fewer than 64 rows (`PIN_POINT_MIN_ROWS`) reads every column
instead: filling costs it a few thousand instructions, more than the values
so few rows skip. A window over such a filter
([§15.2](#152-window-size_capped-exists)), whether it keeps the filter's
masks or resolves the filter into its matches' ids, keeps the filter's
equalities ([`FileFilter`](../core/src/store/view/file.rs#L70)): its reads
by id, one-shot or streamed, read only the free columns and fill the pinned
ones in the same way, a point read only from 64 rows. `quads_vec` and `shared_quads_vec` read and decode a take or a
projection split by split, spawning the split reads when there is more than
one and a tokio runtime is current.

The streams (`quads()` and its twins, `nquad_line_chunks`, `row_chunks`,
`code_chunks`) read such a view by its masks first too, but a split at a time
as they are pulled
([`masks_first_split_reads`](../core/src/store/scan/file_reads/masked.rs#L127)): each
split's future evaluates the filter over the split, then reads the rows its
mask keeps as `MaskedRead` chooses for that split alone, so a stream stopped
early has evaluated only the splits it reached. The futures run as every
split loop's do: spawned from two splits up, four per unit of available
parallelism in flight, inline for one. `row_chunks` and `code_chunks` read only
their own columns at the kept rows, each split's read filling the ones the
filter pins as above; the filter's columns are read to evaluate it.

A code read (`code_chunks`, `code_columns_gathered`) of a view whose rows are
one run of base rows, neither served nor left to a filter — a subject's match
over a base sorted by subject, a window of such a view, the whole store —
reads them as a probe reads its located run
([`located/view.rs`](../core/src/store/query/located/view.rs)): through the
quad table's chunk probes, only the columns asked, a block of rows a pull for
a stream and the whole run for the one-shot read, cut from the run's
positions unread, since no position needs a check. On file it reads on the
polling task, with no split scan spawned and no row struct built to read the
codes back out of, and yields to the runtime every 65,536 rows a column's
read decodes, as every located read of a long run does, so a cancel raced
with it lands mid-read
([`column_reads.rs`](../core/src/store/scan/column_reads.rs)); in memory it
reads a base whose columns stay encoded (read off a file or adopted from
bytes), the shared cache's primitives still sliced zero-copy. The quad reads
and `row_chunks`, which decode terms or hand out rows, read such a view as
the table has it.

`LazyRowIds` caches into a shared `OnceLock`, so the first consumer that needs
the ids pays for them once and every clone of the view reads them back for free.

**What a read costs.** Decoding rows is what a wide read pays for, per row; a
served read decodes a contiguous run of the index's columns, a gather the
primaries at scattered ids. The match in front of it is a handful of binary
searches with an index and a column scan without. `size()` on a pending view
costs nothing when the run's width is known (an in-memory run, a located
file run) and a rid-only scan of the index child otherwise.

---

## 12. Decision points at a glance

| # | Where | Condition | Consequence |
|---|---|---|---|
| 1 | `match_base` | `Prepared::Empty` — a bound role resolved to no code | `empty_view()`, no backend work |
| 1b | in memory | `g` bound ∧ the base's `g` bounds are both its code | graph cleared |
| 2 | in memory | `s` bound ∧ `s` stamped sorted ∧ probe casts | binary-search `[lo, hi)`; subject cleared |
| 2b | in memory | selection is a `Range` ∧ next role in (p, o, g) bound ∧ it has a code and a cached probe | `bounds_in` narrows the run; that role cleared; repeat until a role declines |
| 3 | in memory | selection non-empty ∧ something bound ∧ (`!prefix_narrowed` ∨ `len ≥ 4096`) | try index routing |
| 4 | in memory | resolution `Lazy` ∧ unrefined ∧ untouched ∧ nothing bound | defer the ids (`Pending`): behind the plan, else until a read needs them |
| 4b | in memory | `g` checked inside a serving run ∧ read row by row ∧ the run the view's sole restriction | its matching rows found now, the plan over them kept; otherwise the plan dropped |
| 5 | in memory | selection non-empty ∧ something still bound | residual filtering |
| 5b | in memory | the selection > 8,192 rows | the residual left pending (`Residual`) until a read needs it: a located keep narrows it first; a count or window, a probe's kept one or one over keeps waiting on the view included, compares as far as it reaches; a keep's pass, whole or so bounded, compares it skipping the zones holding none of the keep's codes; and any other read compares it once and keeps the matches |
| 6 | in memory | every residual column typed-bindable ∧ not (single eq over > 4096 rows) ∧ no probe-bound column over > 256 rows | typed row loop, else mask scan |
| 6b | in memory | the compare's selection fills its gate's morsels of 131,072 rows (the typed loop's 4, the mask scan's 16 divided by its equalities, rounded up, 2 at least) ∧ no other compare runs, as it starts nor once its caller has answered a first quarter morsel | the compare spread over its caller's thread and up to seven helpers, its answers joined in base order |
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
| `INDEX_ROUTING_MIN_ROWS` | 4096 | [`matching/mod.rs`](../core/src/store/query/matching/mod.rs#L305) | an already-narrowed view below this skips index routing |
| `TYPED_EQ_MAX_ROWS` | 4096 | [`typed_eq.rs`](../core/src/store/scan/typed_eq.rs#L216) | selection size above which the typed row loop declines to the vectorized mask scan for a lone residual equality |
| `TYPED_PROBE_MAX_ROWS` | 256 | [`typed_eq.rs`](../core/src/store/scan/typed_eq.rs#L225) | the same for any set that binds a column through an encoded-search probe, read a row at a time: the mask scan costs less from about 256 rows of a range and 512 of scattered ids |
| `MORSEL_ROWS` | 131,072 | [`spread.rs`](../core/src/store/scan/spread.rs#L55) | the rows of a morsel of an in-memory compare spread over the cores ([§6.3](#63-residual-column-filtering)) |
| `TYPED_LOOP_MIN_MORSELS` | 4 | [`spread.rs`](../core/src/store/scan/spread.rs#L71) | the morsels from which the typed row loop spreads |
| `MASK_SCAN_MIN_MORSELS` | 16 | [`spread.rs`](../core/src/store/scan/spread.rs#L66) | the morsels from which a mask scan of one equality spreads; one of more equalities spreads from this many divided by them, rounded up, and from 2 at least |
| `MAX_HELPERS` | 7 | [`spread.rs`](../core/src/store/scan/spread.rs#L152) | the most helper threads one spread compare leases, eight threads with its caller's |
| `FIRST_PIECE_PART` | 4 | [`spread.rs`](../core/src/store/scan/spread.rs#L159) | the part of a morsel a spreading compare's caller answers alone before leasing helpers |
| `FIRST_PIECE_ROWS` | 8192 | [`pieces.rs`](../core/src/store/scan/pieces.rs#L19) | the first piece of a residual compare left pending, of a file filter's early-exit loop, and of a window of an unlocated served file run's first rows, each piece after four times the one before; a compare over this many rows or fewer runs at once, at the match or at the keep that narrows it |
| `CHAIN_MIN_ROWS` | 1024 | [`matching/mod.rs`](../core/src/store/query/matching/mod.rs#L299) | the narrowest pending run whose match, built for its rows or a probe's keeps, names its pattern, so that a match chained on its view is one match of both patterns, and a subject set kept on a by-reference run is located in the base ([§10](#10-chained-matches)) |
| `ROWS_PER_SEARCHED_CODE` | 750 | [`located/aggregate.rs`](../core/src/store/query/located/aggregate.rs#L198) | the rows a code from which a sorted run's value counts are taken from its boundaries: a search a code, about 0.65 µs, costs less than a pass over its rows, about 0.9 ns each ([§15.6](#156-a-columns-bounds-and-value-counts)) |

The point-read thresholds (`LOCATED_POINT_READ_MAX_ROWS`,
`SCATTERED_POINT_READ_MAX_ROWS`, `EAGER_RID_READ_MAX_ROWS`, `POINT_READ_ROWS`,
`POINT_KEEP_MAX_ROWS`, `POINT_IDS_PER_SPLIT`, `TAKE_ROWS`) are in
[file-format.md §11](file-format.md#11-constants).

---

## 13. What each path costs

The examples that say "the 1M store", `s0`, `p0` or `o0` use the internals
benchmarks' dataset at 1,048,576 quads: 104,858 subjects, 33 predicates,
524,291 objects, 17 named graphs, 629,199 dictionary terms. Its terms are
generated IRIs, not the running example's — `s0`, `p0` and `o0` are its first
subject, predicate and object
(`<http://data.example.org/ontology/2026/property/0000>` and the like), which
no prefixed name abbreviates — and its probe shapes match:

| Probe shape | `S` | `SP` | `SPO` | `SPOG` | `P` | `O` | `PO` | `G` |
|---|---|---|---|---|---|---|---|---|
| rows matched | 10 | 1 | 1 | 1 | 31,776 | 2 | 1 | 61,681 |

How the paths' costs scale:

- **Answering by search does not grow with the result.** The prefix probe and
  a by-copy resolution are a handful of binary searches, in memory or through
  a file's chunk probes, whatever the run's width.
- **Answering by scan grows with the rows scanned**, whatever the result, and
  a string column costs more per row than a code column.
- **By-reference reads gather, by-copy reads serve.** A by-reference match
  leaves its run's rids to the first read that needs them (one with a
  residual term decodes them at once), which decodes them once for every
  read of the view, and every read gathers the primaries at those ids; a
  by-copy match slices its rids, and reads serve the copy's contiguous run —
  on file through a range scan split by row count across the workers. A
  count takes the run's width on both, and narrow runs are point-read either
  way.
- **Wide reads are decode-bound**: their cost is per row decoded, served or
  gathered. A run of at most `LOCATED_POINT_READ_MAX_ROWS` rows is
  point-read, as are a served view's kept rows and the runs a keep's
  searches found (each run of 64 rows or more whole, shorter ones at their
  rows, a stretch of them in one batched read) at any count on either
  backend, and a
  selection of at most
  `SCATTERED_POINT_READ_MAX_ROWS` (256) rows, in memory or on file; on
  file, so are ids few per split, sparse ids are taken and the rest
  scanned.
  In memory over a base whose columns stay encoded, more ids are read a
  column and a piece of a chunk at a time, a piece decoded where they are
  dense and read through the column's probe where sparse, so a list's cost
  follows the pieces it touches, not the base's rows.
- **A file adds fixed costs, not proportional ones**: the chunk probes of a
  location, a floor for any filtered scan, and on the first query after
  opening the leaves and statistics it reads.

[`core/benches/match_lazy.rs`](../core/benches/match_lazy.rs) times
`match_pattern` alone, and [`core/benches/benchmark.rs`](../core/benches/benchmark.rs)
the match plus `quads_vec()` over every matched row, on this dataset
(`BENCH_SIZE=1048576 cargo bench --bench match_lazy`); the dashboard
`scripts/refresh.sh` renders carries their figures.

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

A pattern binds whole terms. A query engine also pushes restrictions a
pattern cannot express — a `VALUES` block, a `FILTER` on a term predicate,
`LIMIT`/`OFFSET`, `ASK` — and the store applies those as derived views too,
so they compose with `match_pattern` in either order and read through the
same paths (`size`, `code_columns_gathered`, `quads`). `keep` lives in
[`core/src/store/query/keep/`](../core/src/store/query/keep/mod.rs) (its
in-memory and file backends in `memory/` and `file.rs`), `window` in
[`core/src/store/query/window.rs`](../core/src/store/query/window.rs) (what
it reads of a file view's filter in `window/file.rs`),
`size_capped` and `exists` with the other counts in
[`core/src/store/read/count.rs`](../core/src/store/read/count.rs); the
batch form in [`core/src/store/query/batch.rs`](../core/src/store/query/batch.rs).

### 15.1 `keep` — a code set or range per column

`keep(column, &Keep)` narrows a Dictionary-layout view to the rows whose code
in `column` the keep admits — `Keep::Set` (ascending, unique),
`Keep::Range(lo, hi)` or `Keep::Ranges`, several ascending ranges with a code
between any two ([`Keep::ranges`](../core/src/store/query/keep/codes.rs#L100),
below). Codes rank the dictionary's terms by type and then by value
([file-format.md §5.1](file-format.md#51-the-order)), so a term kind
(literals, IRIs, blank nodes), the literals of one language tag or of one
datatype (`DictReader::sections`) and an IRI namespace
(`DictReader::prefix_range`) are each one range, or two for the literals of
`xsd:date` and of `xsd:dateTime` (without and with a timezone), the codes a
predicate passes over the whole dictionary (`DictReader::filter_ranges`,
[§15.4](#154-predicates-and-the-dictionary-handle)) are several ranges, a
numeric comparison's one in each numeric type's section, and the passed codes
of a predicate evaluated over candidates (`DictReader::filter_codes`) are a
set. The keep is applied *after* the pattern, never through the pattern
compiler. A served view (a `secondary-by-copy` index's match, or a window,
keep, partition or chained match of one) keeps the admitted rows in its
index's order and stays served ("index order, filtered"), the admitted rows
kept on the plan beside their row ids, unsorted, but for a subject set located
in the base or a predicate set listed from its own index (below), each kept as
a view on the base, in base order. Its rows lie in the run of the sort keys
its terms pin from the first (`p` of `?p??`, `p` and `o` of `?po?`, `o` of
`??o?`), which the copy sorts by the keys after them, so the keep takes the
first of these that applies
([`served_keep`](../core/src/store/query/served/keep.rs#L159)). A set is
searched or located only while its lookups cost less than testing every row. A
search's limit below, and a location's, is about the set size at which the two
were measured to cost the same (over runs of 31,776 and 212,342 rows, a
location's graph reads over graph-bound views of 20,096 and 200,096), in
memory and on file
([`cheaper_than_pass`](../core/src/store/query/planner/rules.rs#L34)).

Before any of the ways below, served or not, the keep asks for its
column's bounds: the **view's own** where they are free to know, the code
an unserved view's match resolved for a column its named pattern binds
(`p` of a by-reference `?p??` run, say: [§10](#10-chained-matches)), the
code a file view's pushed-down equality binds the column to, or a
subject-sorted in-memory run's first and last subjects (its `code_bounds`,
[interfaces §3](interfaces.md#3-what-a-view-promises-before-it-is-read)),
else the column's **whole bounds**, the exact smallest and largest code a
file's footer or an in-memory base's zone maps keep
([`settled_by_bounds`](../core/src/store/query/keep/zones.rs#L199)). Bounds
holding none of its codes (a range that misses them, a set whose every code
lies outside them) answer the empty view; bounds holding only its codes (a
range that covers them, a set holding every code from the smallest to the
largest) the view as it is; neither reads a row. A keep and a zone's bounds
are settled by one rule, `x = c`'s generalized to a set or a range of codes
([`ZoneCodes::on_bounds`](../core/src/zone_stats/codes.rs#L55)). With zones
off (`VORTEX_RDF_ZONES=0`) the whole bounds only refute: a keep they hold
whole goes on below, where the view's own settle it as a pinned code does.
A list of keeps, `keep_many`'s or a probe's ([§15.3](#153-batches)), is
settled whole before any of its keeps runs
([`settled_keeps`](../core/src/store/query/keep/zones.rs#L219)): one the
bounds hold none of answers the empty view before any other keep is looked
up or passed, and one they hold whole is dropped.

Several ranges are one keep on every way below, so the ranges a predicate
passes ([§15.4](#154-predicates-and-the-dictionary-handle)) keep a
column's rows in one read, in the order of the run they are read from.
`Keep::ranges` takes them in any order, joins those that overlap or abut
and drops one of no code; one range is kept as `Keep::Range`, and ranges
of one or two codes each as the set of their codes, which a search finds a
code at a time where a range takes two searches. Bounds, a view's or a
zone's, settle them as they settle a range: bounds inside one range hold
only its codes, and bounds between two ranges, or outside them all, hold
none. Where a way below searches a sorted column for a range, it searches
each range in turn, two searches a range, each from the run before it, and
where a rule counts a set's codes it counts two a range
([`Keep::searched_codes`](../core/src/store/query/keep/codes.rs#L206)). A
located run narrows to the ranges' span on the
slot it sorts, from the first one's first code to the last one's end, and
tests them on it, or leaves them to the general match where their searches
cost less than that test, as a set's do
([interfaces.md §4](./interfaces.md#4-narrowing-natively)); a listing reads
a slice a range
([§15.5](#155-a-set-or-range-listed-from-its-slots-own-index)). The
subjects of a served view whose run sorts another key first, which a set
locates in the base and one range moves its run to, wait for the pass as
several ranges. A row is tested against the ranges' span first, then by a
binary search of their bounds.

| Keep on | How |
|---|---|
| a column the view's terms pin (`p` of `?p??`, `p` and `o` of `?po?`, `o` of `??o?`; a bound graph too, on file and checked inside an in-memory run) | the pinned code answers: the view as it is, or the empty view |
| the first sort key the terms leave free (`o` of `?p??`, `s` of `?po?` and `??o?`): a range or a set of consecutive codes (searched, and priced, as the range it fills: `Keep::as_searched`), or any other set of at most 64 codes plus one per 128 rows the view covers (over a run whose rows are pending, below, 51 codes plus one per 160 of its rows, the rows each code's search finds checked too) | binary search of the rows the view covers, from the first to the last, through the copy's probes (the component's in memory; on file the child's chunk probes, which fetch only the leaves the searches cross); a run a graph pinned past a free key filters, whose rows no read has found yet (its graph check pending in memory, unlocated on file), is searched whole, for every code, and its graph checked only at the rows the searches find where that costs fewer rows than finding the run's rows whole (a row found costing a row of the run's check in memory and three of its location on file, where the residual columns are read point by point and the run's by range, and each run found 48 more), else the run's rows found whole, once for the view's later reads, and the found rows cut from them ([`rows_in`](../core/src/store/query/served.rs#L217)), so a keep under a bound graph costs what it costs on the predicate's union, plus that check ([`lookup_rows`](../core/src/store/query/served.rs#L192)): a search per code, two lower bounds for a range or a set of consecutive codes, a probe's window or capped count stopping the searches at the rows it reaches, as does a view's where a set of at least 128 codes, not consecutive, is kept of its whole run (below), but not over a run whose rows are pending. A run stays a range while point-sized (at most 1,024 rows), on either backend; a longer one, or several, is kept as those runs and read as runs through the probes (on file those of the leaves they span), where a range that long would be sliced or scanned: each run of 64 rows or more, as a window (in memory) or batch (on file) cuts it, is read whole (on file a leaf's piece at a time), and each stretch of shorter ones between them at their rows, listed once for every column, in one batched read that unpacks each chunk it touches once (`WHOLE_RUN_MIN_ROWS`), so a window holding long runs and short ones takes both ways. No row id is read but those a graph check reads beside the graph, at the rows the searches find: the kept view counts the runs' rows, or the rows that check keeps, and a read that needs the ids reads them off the rid column at those rows alone, on first need (in memory, runs that take a quarter of the run or more decode its ids whole, once: [§15.2](#152-window-size_capped-exists)) |
| `s` of a whole view whose run sorts another key first (`?p??` by `index:posg`, and `?p?g`, its graph pinned past the object): a set of at most 64 codes plus one per 128 rows the view covers, and for `?p?g` whose subjects hold at most 2,730 rows of the predicate in every graph plus one per 3 rows the view covers (its whole run, while the run's rows are pending) | located in the base where it is sorted by subject and its columns have probes (else kept as the next row keeps it): each subject's run and the view's predicate inside it by binary search, each row's graph read off the base where the view pins one (a row of another graph left out); where it pins none, a probe's window or capped count stops at the subject whose rows bring them to its reach, as does a view's where a set of at least 128 subjects is kept of its whole run (below), and on file a search that reaches a chunk whose encoding the probes decline gives up there: the view's rows are then tested once, when the keep runs, and the kept rows read off the base, in base order, as a location reads them (where it pins one, every read searches every subject, and such a search takes the last row). The kept view is a view on the base: an exact selection of those rows, unserved, read in base order (`sort_order` `Spog`), its file filter resolved, since finding the rows in the copy would cost a search a row. None of the view's rows is read, nor its graph checked: an unlocated run on file stays unlocated, and a graph check pending in memory stays pending. A window, keep, partition or chained match of the view, and a set kept behind a waiting keep of the subject (below), takes the last row instead; one kept behind a waiting keep of a later column is planned again with it, as when kept first (below) |
| `s` of the same whole view, over a base sorted by subject, while no keep a pass answers waits on it but one of a later column, planned again with it (below): a range, the view's run more than 512 rows | moved to the base's rows of the range where checking the view's terms at them costs less than testing the range at the run's rows, at 6 rows of the run's test each and 512 more (`RunToBase`): the range's rows found by two binary searches of the base's subjects, each row checked against the view's predicate (and graph) at the base's columns, as a probe's run moves ([interfaces.md §4](./interfaces.md#4-narrowing-natively)). It is asked when called, of the run's rows the view's plan located, none of the view's rows read, the run located then only where it may not answer unread (its graph checked row by row past the gap, or no probe reading `index:posg`), and alike by each read, so every read takes the same rows in the same order: the kept view is a view on the base, in base order, which waits as a lookup, a window or capped count reading the moved rows only to its last row, and a count of every row counting the run each read takes, as a probe's count counts it, none of its rows gathered, the count kept for the view's later counts and a window past the first row then reading the moved rows whole, once, for the windows after it ([`served_moved_count`](../core/src/store/query/served/keep.rs#L518)). Where the run does not move, the pass below answers the range, in the index's order. A keep on the column the run is sorted by, kept with the range or after it while its move waits, searches first instead, and the pass answers the range over the rows that search leaves, the run not moved: the move is weighed against the whole run, which the search narrows |
| `p` of `??o?` (by `index:ospg`, which sorts it after `s`), a bound graph too, over a base in global `(s, p, o, g)` order: a set or range whose codes and the rows they list cost no more than the view's pass ([§15.5](#155-a-set-or-range-listed-from-its-slots-own-index)) | listed from `index:posg`: each code's run narrowed to the view's object by binary search, its graph checked in place (a range whose codes cost more, its one slice with the object checked in place too), the runs merged by row id into a view on the base, in base order, which is the view's own order over such a base. It is weighed before the view's run is located or its graph checked, so a view that passes reads none of its rows ([`served_keep_without_pass`](../core/src/store/query/served/keep.rs#L225)). A view a window or an earlier keep narrowed waits instead (below) |
| anything else | waits on the view (below); run over every row, the column is read at the view's rows in that order, and each row tested. Over a view of more than a zone's rows (8,192), the index's zone map of the column (the component's in memory; on file the child's, read on first use) classes the view's rows by the zones of the index rows they lie in first: the rows of a zone whose bounds, or recorded graphs, hold none of the keep's codes are skipped, unread, those of a zone holding only its codes kept untested, and the rest tested ([`zone_parts`](../core/src/store/indexes/serve/zones.rs#L46)); with zones off the bounds alone skip zones and none is taken. In memory: the component's column through its probe at the rows tested, 65,536 rows a read (a range's, and each long run's, in one pass, kept rows' and short runs' in one batched point read), and then the ids of the rows it keeps alone, off the rid column at those rows ([`rows_admitted`](../core/src/store/indexes/serve/memory/keep.rs#L48)): whether the base's codes are resident or encoded, this costs less than reading each row's code off the base at its row id, which takes every row's id. On file: the child's over its located range or at its kept rows, each run of the rows between skipped ones read at once, its column only where it holds rows to test ([`pass_parts`](../core/src/store/indexes/serve/file/keep.rs#L116)), an unlocated run read once by row index first. A window or capped count tests the rows only as far as it reaches (below) |

Any other view is narrowed in the first way that applies:

| Backend | Shape | How |
|---|---|---|
| either | `s` of a by-reference index's whole run whose ids the match left pending and whose match names its pattern ([§10](#10-chained-matches): built for its rows or a probe's keeps, the run at least 1,024 rows wide), as `?p??` by `index:ref-p` or `??o?` by `index:ref-o` leave, a bound graph too (in memory checked inside the run, on file the run narrowed to its rows of the graph): a set of at most 64 codes plus one per 128 rows of the run, and where the pattern pins a column past the predicate (the object of `??o?`, a graph) whose subjects hold at most 2,730 rows plus one per 3 rows of the run | located in the base as a served view's whole run is (above): each subject's run and the pattern's predicate inside it by binary search, a column pinned past the predicate read off the base at those rows ([`located_keep`](../core/src/store/query/keep/subjects.rs#L80)). None of the run's ids is read; the kept view is an exact selection in base order |
| either | `p`, `o` or `g` of the same by-reference run (its pattern binding no subject, whose run may be the subject-sorted base's own), or a range on its `s` over a base sorted by subject, but for a slot its pattern binds, which the code its match resolved settles when called (above), and for a file run of at most `POINT_KEEP_MAX_ROWS` (4,096) rows: its ids are read and the point reads below keep it when called, where a waiting keep would walk the run again for every window (one they decline waits, its reads passing over the ids read where the run would test every keep at every row), and for a range on its `s` once a read of the view or a clone has sorted its ids, which a binary search of them keeps when called, as the rows below keep it ([`ids_read`](../core/src/store/query/keep/reference.rs#L127)) | waits on the view, none of the run's ids read, and a read runs the waiting keeps on the pattern's located run, found by the codes its match resolved, as a probe's keeps run ([§15.3](#153-batches)): a subject range cutting the run by two searches to the positions listing the range's rows, the rows of the base holding them, a set or range on the other reference slot listed from that slot's own index where its codes (a wide range's two searches) and rows cost less than the run's test, any other tested at the run's rows as its blocks are read. A window or capped count walks the run only to its last row. A count of subject ranges that leave the cut run nothing to check or test is the cut's length, no row id read, the cut kept for the view and its clones: a later count is its length, and a later read starts from it, the run neither located nor cut again ([`pattern_counted`](../core/src/store/query/keep/reference.rs#L206)). A read of every row takes the run only where it lists a set or range, a subject range cuts it, or it tests nothing at its rows by row id, neither a keep nor a bound slot, and otherwise passes over the run's ids, on either backend: testing every row of the run by id costs more (about 1.6 times, measured in memory on a 200,000-row run). Where no keep is a set or range on `p` or `o`, the read passes before the pattern's codes or run are looked up, and otherwise once the run has weighed its keeps, before it sets up their test. Where the run declines its keeps for the general match, they run as the rows below run them, the ids read first, and no later read of the view or its clones asks the run again ([`pattern_kept`](../core/src/store/query/keep/reference.rs#L146)). The kept view is an exact selection in base order |
| memory | a residual compare left pending ([§6.3](#63-residual-column-filtering)) whose rows still to compare take either shape below | the binary search below, over those rows, a set's searches priced as bounded ones whichever search runs, against a pass over every row still to compare: the compare stays pending over the rows it admits, compared at once where they fit one piece; a keep of any other shape compares it first when it runs (below), its zone checks (the last memory row) vetoing the zones holding none of its codes from the compare's own zone walk, which skips them where it goes zone by zone. The compare's rows stay as they are, so a compare of every row of the base still compares the whole base where it compares most of it, and it is narrowed only where the keep rules out a zone of its rows, else left the view's own, its matches shared by every clone ([`compare_narrowed_by_zones`](../core/src/store/query/keep/zones.rs#L143)) |
| memory | the selection is a run of the sorted base that `column` orders — every earlier column of the `(s, p, o, g)` order is constant over it, as a subject-bound match leaves; every row of a base sorted by subject is one such run for a keep on `s` | binary search inside the run through the base's cached probe: two lower bounds for a range or a set of consecutive codes (the range it fills), one bounded sub-run per code for any other set whose searches cost less than the pass below, counted in probe reads (⌊log2 rows⌋ + 1 a code) against the pass's rows (one read a row up to 256 rows, else one per 16 rows decoded) and its fixed cost (64 reads, 384 when it decodes): the keep waiting on the view, then the pass set up at its first read. A run of every row is searched by the column's encoding instead, at the same price: its pass costs less a row than an id list's |
| memory | `s` of a base sorted by it, over an id list (a predicate-bound match's rows, say) | binary search over the whole sorted column by its encoding (a set of consecutive codes as the range it fills), any other set's searches priced at 8 probe reads a code against the pass below, counted by its rows alone, the admitted runs then intersected with the ids: no selected row is read |
| memory | a set or range on `p` or `o` that no row above answers, on a store with a copy whose key leads with the slot or with the slot's reference index | listed from that index ([§15.5](#155-a-set-or-range-listed-from-its-slots-own-index)): each code's run cut to the view's first to last row, or a range's one slice where its codes cost more, the runs merged by row id and intersected with the view's rows, where its codes and the rows they list cost no more than the pass below; a compare left pending stays pending over them ([`listed_keep`](../core/src/store/query/keep/listed.rs#L28)) |
| memory | anything else | one pass over the selected rows of the column, run when a read of the view needs it (below), its zones classed first over a selection wider than a zone (8,192 rows), as the residual compare classes them ([§6.3](#63-residual-column-filtering)): the rows of a zone whose bounds, or recorded graphs, hold none of the keep's codes are skipped, those of a zone holding only its codes taken untested, and the rest passed: a run of rows (every row, or a range) a run of mixed zones at a time, so none of its rows is listed to be tested, an id list at once; the kept rows merged in base order ([`keep_by_zones`](../core/src/store/query/keep/zones.rs#L254)); with zones off the bounds alone skip zones and none is taken. The column is read in place from its canonical primitive when one is materialized; else a piece at a time (at most 65,536 rows of one chunk, a shared wrapper's source decoded, never its cache filled), a piece with more than 16 selected rows, at least one per 16 rows from its first to its last (per 8 in a run-end piece or a window of one), decoded and compared, any other's selected rows read through the cached probe in one batched read, as is a selection of at most `SCATTERED_POINT_READ_MAX_ROWS` (256) rows whole; a set of consecutive codes compares as the range it fills, any other set tests a bitmap over its span when dense (the span within 8 bits per member, or within 256 codes per selected row up to 2^23 codes), a binary search when sparse |
| file | `s` of a file sorted by it: a range or a set of consecutive codes (the range it fills), or any other set of at most one code per 16 selected rows or, if fewer, 64 codes plus one per 24 of the first 87,382 selected rows and one per 128 past them | located: the admitted rows are runs of the sorted column, found by binary search over its chunks' last values and then in a chunk through its probe, and intersected with the selection — no column is read, and a pending filter stays pending |
| file | the selection is a run of a file sorted by `(s, p, o, g)` that `column` orders, as in memory, every earlier column known constant over it with no read: the run lies inside the rows a match located for a bound subject and the roles behind it that it narrowed the run by (`<hub> ? ?` kept on `p`, `<hub> <hp3> ?` on `o`), or it is every row and the footer's bounds hold one value a column: a range or a set of consecutive codes (the range it fills), or any other set of at most one code per 16 rows of the run or, if fewer, 64 codes plus one per 24 of its first 87,382 rows and one per 128 past them | searched: one bounded search per code inside the run through the column's chunk probes, which fetch only the leaves the searches cross (two lower bounds for a range or a set of consecutive codes), the runs intersected with the selection — no other column is read, and a pending filter stays pending ([`keep_sorted_run_file`](../core/src/store/query/keep/file.rs#L309)) |
| file | a selection of at most `POINT_KEEP_MAX_ROWS` (4,096) rows, at most one per `POINT_READ_ROWS` (256) rows of the splits holding them, as a keep after a located one leaves | point reads: a pending filter is checked at the rows first, as stage 5 checks it ([§7.3](#73-what-ends-up-on-the-view)), then the column is read at the rows that pass through its chunk probes and each tested ([`kept_point_ids`](../core/src/store/scan/file_reads.rs#L286)): no split is spawned, masked or decoded. A filter point reads cannot test, or a column without chunk probes, declines to the pass below |
| file | a set or range on `p` or `o` that no row above answers | listed as in memory (above), a pending filter left pending over the rows listed |
| file | a run of a file sorted by `(s, p, o, g)` as the search above takes, but an earlier column not known constant over it (the predicate of `<catalog> ? ?` kept on `o`) | searched as above once the column's first and last rows, read through its chunk probes, show it constant: two reads a column, made only where a pass is all that is left, so a keep the point reads or the listing above answer (`<hub> ? ?` kept on `o` with an index, the hub's predicates varying) reads none of them |
| file | any other keep | one pass over the splits the view's rows touch, run when a read of the view needs it (below), spawned onto the runtime's workers from two splits up: each split, as the pass takes it, clears its rows in the zones holding none of the keep's codes, a split left with none dropped before it is spawned ([`without_runs`](../core/src/store/scan/file_keeps.rs#L181)), and its task evaluates the view's pending filter (zone pruning, then its conjuncts) over the rest, reads the column at the rows the filter left, and tests them — a range, or a set of consecutive codes, with Vortex's `between` kernel over the chunk as it is encoded, any other set against the decoded codes (a bitmap or a binary search, as in memory) — so the column is read only where the filter kept rows and no id list of the filter's own matches is built. Past a zone's rows, the column's zone map classes each split's rows first, as in memory: those of a zone holding none of the keep's codes are dropped and those of a zone holding only them kept, both unread, and the column is read and tested at the rest ([`kept_in_split`](../core/src/store/scan/file_keeps.rs#L201)); a file whose code columns have no zone map (one written as flat leaves) tests every row. The keep is never pushed to the scan as an expression, so Vortex's identity-keyed caches never see a per-query code list |

On an unserved view, a pending selection neither by-reference row above
keeps (a narrower run, a larger set of subjects, a keep on another column of
a pattern binding the subject) materializes its ids first, as does one whose
waiting keeps the pattern's run declines, once a read runs them. The result
is an exact selection in base order (`Ids`, a `Range`, or in memory the
selection itself when the keep admits every selected row), so a chained
`match_pattern` narrows it exactly as [§10](#10-chained-matches) describes.

Those passes wait on the view, served or not. `keep` tests no row for a
keep only a pass answers (a pending selection's ids still materialize
first, as above): the view it returns holds the keep, waiting, and a later
keep the rows above answer without a pass (a binary search, a location,
point reads, a served view's pinned code or search) narrows the rows
beneath it at once, so the kept rows are those the keeps leave run when
called, in the same order: base order, or a served view's index's order.
But on a served view a keep of a column `keep_many` runs before a waiting
keep's plans them all as `keep_many` does, over the rows beneath them,
whether or not a read ran them: its subject set kept after keeps waiting on
it is located in the base, in base order, as when kept first (on any other
view, by reference, with no index or of a pattern no copy serves, a subject
set is located or searched beneath waiting keeps, so nothing is planned
again). Each such keep plans every keep waiting before it again, none of
their rows read, so a chain alternating a column with an earlier one (`g`,
then `o`, then `g`, ...) plans in time growing with the square of its
length, where `keep_many` plans the same keeps once. Keeps called one at
a time so read alike in any order but behind a keep that ran when called,
which is not planned again: a few objects searched in the run, then
subjects, pass the subjects over the rows the search left, in the index's
order, where `keep_many` locates them first. Where a read ran them, the
keep narrows their run instead wherever planning again would only pass the
rows beneath them, every one tested again for the run's fewer: where every
keep would wait again as a pass, the same rows in the same order, and in
memory for a column no probe of the serving component reads, kept now (as
below). A keep of their column or a later one, kept after a read, narrows
the run as well, so a keep planned again after it is planned over that
run. In memory a keep on a column
no probe of the serving component reads runs when called, with the keeps
waiting before it. `keep_many` runs its
keeps in column order, the subject's first, then the predicate's, the
object's and the graph's (one column's in the order given), whatever order
it is given them in
([`in_column_order`](../core/src/store/query/keep/mod.rs#L592)): a subject
set it is given is kept before any keep that waits, located in the base as
it is when kept first, and every order of a list keeping each column once
reads alike (two keeps of one column keep the same rows in either order). A
served view's set of at least 128 codes kept of its whole run with no keep
waiting before it (but for one of consecutive codes in the column its copy
is sorted by, searched as the range it fills),
searched in the copy (the second row of its table above) in a column a pass
reads, behind no column pinned past a free one, or located in the base (the
third, a base it can search) behind no column pinned past the base's
prefix, waits too, not looked up: a window or capped
count stops its lookups once they have found the rows it reaches, as a
probe's do (below), any other read runs them over every code, as below, and
a later keep runs them first, as they ran when called, but one of an earlier
column, which plans them with it (above). Its order and
serving copy are known before it runs, a located set's those of a view on
the base (base order, none): a location that declines when the read runs
it (weighed against the rows the view holds, or at a file chunk its
searches cross that has no probe) leaves the pass to keep the rows, read
off the base by their ids, in base order. Its rows are bounded as below. A
smaller set is looked up when called: waiting costs about half of one
code's search, which a read of every row pays on top of the lookups. A window of the view, or a capped
count, runs the waiting keeps only as far as it reaches, in one pass, as a
probe's kept read does (below); a pass that keeps fewer rows than it
reaches for has gone through every row, and its rows are kept as the keeps' run,
as below. A window that cannot cut a row
([§15.2](#152-window-size_capped-exists)) is the view as it is, its keeps
still waiting. Any other read (a count, a chunk stream, an export, a
partition into more than one view, a chained match) runs them over every
row first, in the order they were kept, each as the tables above run it,
once for the view and its clones: their run is kept on the view, and every
later read, window and count reads it. Until a read runs them,
`view_statistics` bounds the rows by those before the keeps, with
`pending_filter` set
([interfaces §3](interfaces.md#3-what-a-view-promises-before-it-is-read)).

A probe's keeps ([§15.3](#153-batches)) are kept as these are, but for one
of a single code on a free `s`, `p` or `o`, which binds its slot instead
where the probe so bound reads the same rows in the same order (in the reads
that answer a probe from a run, of a view that selects every row:
[interfaces.md §4](./interfaces.md#4-narrowing-natively),
[`keep_bindings`](../core/src/store/query/batch.rs#L586)), and a window
or a capped count takes only the first `offset + limit` rows of the kept
match, as it does of a view whose keeps wait. On a by-reference run whose
match names its pattern, `run_probe`'s keeps on `p`, `o` and `g` wait as a
view's do (the table above), for its read to run them on the pattern's
located run; a read that asks that run first and saw it decline the probe
(`probe_codes`, `probe_code_chunks`, `probe_code_bounds`,
`probe_value_counts`, `count_probe`) keeps them as below, without asking it
again. Such a read takes the keeps in column order, as `keep_many` does, and
applies first the keeps answered without a pass over the rows, in that order
(a view's keep applied them when called): the binary searches, locations and
listings above (a served view's subjects only while no keep a pass answers is
before them), and on file the point reads. The last of them, no keep a pass
answers before it, stops once it has found the rows the read reaches where it
finds them in the kept match's order: a served view's searches of a range of its
index (its whole run, or a window of it), and its subjects located with no
column pinned past the base's prefix. On file such a location's search that
reaches a chunk whose encoding the probes decline gives up there, after as many
subjects as the reach let it locate: the view's rows are then all tested once
and the kept ones read off the base, in base order, as a read that locates them
all reads them, so every read of the probe comes in one order. Any other finds
every row it keeps, the rows a later keep, a pass, an earlier keep's runs or a
bound graph narrows included. It then tests every other keep in one pass over
the view's rows, which stops at the kept row its window reaches: a served view's
in its index's order (below), any other's in base order. Over an unserved view,
on file the pass consumes the splits in file order, a split's pending filter
evaluated with the keeps over the rows of the zones they leave, its zones
classed only once the pass takes it, and where the reach is under a zone's rows
it evaluates them in growing pieces, a zone's rows first and four times as many
each after, as a filter's early-exit fold does
([§15.2](#152-window-size_capped-exists)). Its evaluations are spawned onto the
runtime's workers as the whole pass's are, at first only as many in flight as
the workers run at once, then twice as many after each split or piece that
leaves the window short, up to the whole pass's window, so a read its first rows
fill reads little past them and one they never fill runs as fast as the whole
pass. In memory the pass walks a compare left pending
([§6.3](#63-residual-column-filtering)) as a window does, in growing runs of
zones or growing pieces of its rows, from the first zone the keeps' zone checks
leave, found zone by zone, and skipping those they rule out where it goes zone
by zone, comparing each part as it goes, or compares it whole where a window
would, and any other selection in growing pieces from a zone's rows, so it
compares and tests rows only as far as the window reaches. Over a served view
the pass reads the keeps' columns at the view's rows in its index's order, in
growing pieces, a zone's rows first and four times as many each after, and stops
at the piece that brings the kept rows to the window's reach: in memory through
the component's probes (at most 65,536 rows a read, the kept rows' ids then read
off the rid column at those rows alone), on file through the child's columns
over its located range or at its kept rows. Past the first piece, the keeps'
zone checks against the index's zone maps, built then (on file the maps read
then, on first use), class each piece as a pass over every row classes the
view's rows (above): no row of a zone that holds none of a keep's codes is read,
the rows of a zone every keep takes whole are kept untested as far as the window
reaches, and the rest are tested, so a window answered by its first piece builds
no zone check. A run bound to a graph is checked only as far as the pass
reaches: in memory a graph check not yet run is walked in growing runs of zones,
each run's matches tested as found, and on file an unlocated run's rows are
found in growing pieces of its bound, each piece's tested as found, the run kept
as located once the pieces reach the bound's end. The window stays served, its
rows kept on the plan. A window of no row reads nothing, whatever its offset.
The kept rows are in one order whichever keeps answer them (base order, or a
served view's index's order), so the window holds the rows of the whole kept
match, and the match itself, its path included, never depends on the window. A
read of every row keeps its keeps in order, as above.

### 15.2 `window`, `size_capped`, `exists`

`window(offset, limit)` is the view's rows after skipping `offset` and
taking `limit` (available on every layout). A window that cannot cut a row
is the view as it is: serve plan, pending filter and row order included, so
it reads its rows in the order the view itself reads them. It cannot cut
one when `offset` is 0 and `limit` is at least the view's row count, or a
bound on it, known without reading: the base's selected rows (a pending
run's width; under a pending file filter, the rows it has yet to test),
which decodes nothing. That is the `rows.upper_bound` of `view_statistics`
([interfaces §3](interfaces.md#3-what-a-view-promises-before-it-is-read))
before a bound predicate's counts cap it: the counts answer statistics
and counts, never which rows a read returns, so no window trusts them to
leave rows out. A by-reference
run whose ids the match left pending is cut only by a window shorter than
the run, or with an offset, and is otherwise left as it is, its ids to the
first read that needs them. An in-memory residual compare left pending is
windowed as below whatever the limit: the window's rows are the plain
match's rows in base order, compared only as far as the window reaches
(`QuadsSource::located_window`). So is a file
view whose reads take its pending filter by the masks first
(`ExactRead::Masks`: no serve plan, a filter of code equalities over
columns with chunk probes, at an exact selection the reads by id decline):
those reads would evaluate the filter anyway, so with no offset its window
evaluates the filter's split masks, as below, and finds whether it cuts,
the view's statistics exact from then on.

A window of a served view (a `secondary-by-copy` index's match, or a window,
keep, partition or chained match of one, but a set of subjects located in
the base, [§15.1](#151-keep--a-code-set-or-range-per-column)) is served too:
rows `offset..offset + limit` of the view in its index's order, read off the
index as the view's are, its ids pending and never sorted. In memory it
narrows the plan's range or runs of the component (or slices its kept rows);
on file it narrows the located run of the index child. A range's or runs'
ids are read on first need, off those rows of the rid column alone (in
memory through the component's probe), the run's other rows never decoded:
the window counts without them. In memory, rows that take a quarter of the
run or more (a deep window, each of four partitions) decode the run's ids
whole instead, once, since reading that many through the probe costs a good
part of the whole decode; every later narrowing of the view, of any size,
cuts its ids from that decode, so a view paged or partitioned again decodes
its run once.
A file run whose width is
unknown until it is read (an index child the resolver could not locate:
under the Default and TypedObject layouts, a Dictionary leaf without a chunk
probe, or a run a residual graph term filters, whose reads take only the
keys' located run) is read by row index, the child position beside the row
id of each of its rows. Within the keys' run, whose every row holds the keys,
those rows' residual columns and row ids are read by row range and the
residual terms compared in them, with no filter pushed down: a filter's zone
maps cost more to consult than a piece of the run costs to read. Elsewhere
the rows are read under the plan's filter. A window of its first rows (no
offset) reads it in pieces ([`first_rows`](../core/src/store/indexes/serve/file/run.rs#L181)), a
zone's rows first and four times as many each after, and stops at the piece
that holds its last row. Any other narrowing reads it whole, once, as do
pieces that reach its end, kept on the plan for every narrowing of the view:
a run whose rows are contiguous in the child is then a located range, a
residual-filtered one kept rows. The order is the same on every call, so
paging by repeated windows reads each row once. While the view's filter is
pending, a count of the run (`size`) reads the same rows without their row
ids: within the keys' run, its
residual columns by row range, the rows that hold the residual terms counted
([`FileServePlan::count`](../core/src/store/indexes/serve/file/run.rs#L264)),
and the count kept on the plan for every count after; a run a narrowing
located counts its rows unread. A capped count (`size_capped`, and `exists`
at one) reads the growing pieces a window of the run's first rows reads, in
the same way
([`FileServePlan::count_capped`](../core/src/store/indexes/serve/file/run.rs#L285)),
and stops at the piece that brings its count to the cap; pieces that reach
the run's end have counted it, and keep the count as `size` does. A cap of
at least the keys' run's rows, which no piece meets before the end, reads
the run once, as `size` does. A view
with no filter pending counts its selection instead, as any view does (a
match that read a short run's ids checks the graph at them, and leaves
none).

Any other window is a position range over base order, in read order — base
rows in base row order — with no serve plan. In
memory and on an unfiltered file view it is a position range over the
selection, no I/O (`RowSelection::window`). On a view
whose selection is a located reference run
left pending, it reads only the run's rows the
window takes (`QuadsSource::located_window`): the run is in `(val, rid)` order,
so those rows hold the window's ids — in memory cut out of the run's rid column
before it is decoded, on file read from the child. On an in-memory view whose
residual compare the match left pending
([§6.3](#63-residual-column-filtering)), it compares the selection in pieces,
a zone's rows first and four times as many each after, and stops at the piece
that brings its matches to `offset + limit`. On a file view with a
pending filter it is
`first_matching_rows`: the per-split filter loop of
[§7](#7-the-file-path), run *in file order* with a few splits in flight, and
stopped at the first split that fills `offset + limit` rows — so `LIMIT`
over a filtered scan costs the matching prefix of the file, not all of it.
A loop that stops at fewer matches than a zone has rows (8,192: an
`exists`, a small `LIMIT`) evaluates the splits in pieces
([`growing_pieces`](../core/src/store/scan/pieces.rs#L29)): the
first zone, then pieces four times the one before inside a split, which
reach whole splits within the first, so matches in the first rows end the
loop there; a loop that runs to the end evaluates its first split in a few
pieces rather than one. The loop's splits are spawned from two up, as a
row scan's are, inline for one. The window's view carries exact ids
and no filter, only the codes the filter's equalities pin, which its reads
by id fill in rather than read (a point read from 64 rows)
([§11](#11-what-the-derived-view-costs-at-read-time)).

With no offset over such a view, an exact selection and no serve plan, the
loop is the filter's split masks (`split_masks_until`, a split's pieces
joined into its one mask), and the window looks at what it found. Enough
matches are the window's first `limit` ids. Fewer mean it cuts no row, which
no bound could tell before reading: the view keeps its rows and keeps the
evaluation. Its filter's masks are kept when the filter is code
equalities over columns with chunk probes, the filter `ExactRead::Masks`
reads, and the masks take less memory than the matches' ids (a bit a row of
each split a mask keeps some rows of, against 64 a match); otherwise those
ids are kept, with the filter dropped. Either way `view_statistics` reports
the rows exactly and no filter pending, and no read, count or window runs
the filter again: a window of a view with its masks kept cuts the masks,
its first ids read off their bits, and keeps them when it cuts no row.
With the masks kept, the one-shot reads take the rows from them as
they read any filter's masks
([§11](#11-what-the-derived-view-costs-at-read-time)) and the streams read
the ids the masks keep; with the ids kept, every read reads those. Either
way a read by id fills in the codes the filter's equalities pin rather than
reading them, a point read from 64 rows
([§11](#11-what-the-derived-view-costs-at-read-time)). Ids are
read as `ExactRead` reads exact ids: a point-sized set, or one of at most 16
ids a split, at once; a set at a take's density by takes, one window of ids
per pull for `code_chunks` and `row_chunks`, the whole set as one chunk for
`quads()` and `shared_quad_chunks`; anything denser by a scan of those ids.

A window of a view whose keeps wait
([§15.1](#151-keep--a-code-set-or-range-per-column)) runs them only as far
as its last row: the one pass of a probe's kept window, over the view's rows
in base order, stopped once `offset + limit` rows are kept, and the window
is a position range over the rows it kept. A window of no row reads nothing;
one that cannot cut a row (above) is the view as it is, its keeps still
waiting; one whose `offset + limit` saturates, or of a view whose keeps a
read has run, is a position range over their run, which the first such read
runs over every row and keeps for the view and its clones.

`size_capped(limit)` is `min(size, limit)` by the same loop
(`count_matching_rows_capped`), by the same pieces over a residual compare
left pending, or by the same pass over keeps waiting on the view, stopped
once `limit` rows are kept, and `exists()` is `size_capped(1) > 0` —
what `contains` reads, so a membership test over a filtered file view
stops at its first matching block. The loop's splits count a zone unread
where its size or its recorded graphs answer
([§7.2](#72-zone-map-pruning)). An uncapped count (`size()`) has nothing
to stop at: it counts every split the selection touches the same way
(`count_matching_rows`), the splits spawned onto the runtime's workers from
two up, four per unit of available parallelism in flight, and counted as
they finish.

### 15.3 Batches

`count_many(&[Probe])` counts a pattern plus its keeps and window per probe
(`count_probe`) and answers in input order, through an ordered window of at
most `default_lookahead()` probes counted at a time on the calling task
(twice the machine's parallelism, and at least 64): a file-backed store
overlaps their reads, an in-memory count is CPU work and runs probe by
probe. The first probe in input order that fails ends the batch, and no
probe past the window runs. `run_probe` and `count_probe` are the one-probe
forms. `Probe::parse` builds a probe from the four term spellings a person
types, and a spelling it refuses is an `InvalidInput` error naming the slot
(`pattern subject: …`); `Probe::from_slots` takes each position as a
spelling or a term code, as the bindings do.

The bindings' batches drive the one-probe forms themselves. Their futures
are `Send`, so the Python and Java bindings spawn one task per probe onto
their runtime, through an ordered window of at most `lookahead` probes
(`Batch`, in core's `blocking` module, behind the `blocking` feature they
enable; `lookahead` defaults to `default_lookahead()`). `count_quads_many`
and Java's `countMany` collect the answers in one pull (`Batch::collect`),
the window refilling as each answer is taken. `match_codes_many` answers
through an iterator, one probe's answer per pull (`Batch::spawn`): a driver
task, spawned with the call, keeps the window running and forwards its
answers in input order into a channel of `lookahead` answers, so at most
2 × `lookahead` probes are running or answered but not yet pulled. The JS
bindings run a batch sequentially on wasm's single thread: `matchCodesMany`
answers one probe per pull of its iterable, checking the `AbortSignal` its
options may carry before each pull and throwing its reason once it has
aborted, and `countQuadsMany` answers an array through `count_many`, each
count completing in turn.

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

A set or range on `p` or `o` that a run or view neither pins nor orders (`o`
of a subject's run in the quad table or of a predicate's in `index:ref-p`,
`p` of an object's in `index:ospg` or `index:ref-o`, either over every row)
can be read from that slot's own index instead of tested at every row
([`Listing`](../core/src/store/query/located/listed/listing.rs#L38)): a copy whose
key leads with the slot (`index:posg` for `p`, `index:ospg` for `o`), else
the slot's reference index (`index:ref-p`, `index:ref-o`). Each code's run
there holds every row with the code in that slot. A copy's run is narrowed
by binary search to the codes the pattern pins after the slot in its key
order, its other pins checked in place on its own columns; a reference
run's graph, where the pattern pins one, is checked on its child's own `g`.
Each run is cut to the rows from the run's or view's first to its last, by
binary search where its row ids ascend (a reference run's to the quad
table's rows of a subject range that cut it, and an uncut one's not at all,
as the run checks the rows listed by row id), and the runs merge by row id
into the kept rows, in base order, sorted as a copy run's rids are
([§8.3](#83-secondarybyreference--sorted-val-rid-pairs)): as the bits of a
bitmap over their span where it holds under 64 rows per rid, merged as they
come where they spread wider in two ascending runs, or in up to four from
2,048 rids (as two to four codes' ascending rows do), compared otherwise.

A range lists one of two ways, as does a set of two or more consecutive
codes, listed, and priced, as the range it fills (`Keep::as_searched`),
but within a reference run's cut, where each of its codes' runs is cut as
a set's code's is. Where the index narrows each code's run past
its search (a copy's later key the pattern pins, or a span its row ids
ascend in: a sorted run's positions, a view's first to last row) and its
codes pay before any search, it lists as the set of its codes, each searched
and narrowed as a set's code is; a range of one or two codes always does.
Otherwise it lists as its one slice: the index's rows from the start of its
low code's run to the start of its high code's, two searches, its length
known before any row is read. A slice of a copy checks the pattern's pins
after the slot in place, and keeps a span's rows as it reads them rather
than cutting it by binary search, since its row ids ascend only within each
code; the merge sorts them. The questions below count the codes a listing
searches where they count a set's: the range's codes, or 2 for its slice,
asked first with the fewest searches any listing of the keep makes.
Several ranges list a slice each, found and read as one range's slice is
and merged by row id with the others: two searches a range, asked first
with them all and again after each slice with the searches made and the
rows listed so far.

That order is the run's or view's own where it reads rows in row-id order:
a quad-table run, a reference run and an unserved view, whatever the base.
A run or served view read in `index:ospg`'s order reads them so only over a
base in global `(s, p, o, g)` order (`subject_sorted`), and over any other
tests its set or range instead. Two questions weigh the listing against what
it replaces, each asked before the first search and again after each, from
the 16th on with the rows the codes not yet searched would list at the rate
so far:

- a located run's (`Listing`), against the run's test of the kept slot at
  every row, or as far as a window's last row: its codes (a slice's two
  searches) at 64 rows of the test each and the rows they list at 2 each
  ([`listing_pays`](../core/src/store/query/planner/rules.rs#L285)). A window
  the estimate leaves to the test lists the rest of the run once the test
  has cost as much (`Relisting`). A probe's keeps ask it, and a
  by-reference view's waiting keeps, which run on the pattern's run;
- a view's (`ViewListing`), against a pass over its rows: its codes (a
  slice's two searches) at 256 rows each and the rows they list at 12 each,
  against its rows and the pass's fixed cost, 8,192 rows for a served view's
  pass and 2,048 for any other's
  ([`view_listing_pays`](../core/src/store/query/planner/rules.rs#L337)).
  Measured over views of 200,000 and 2,000,000 rows (a store's every row,
  a subject's, a graph's, and served; built in memory, on file and read
  into memory from file) kept to 1 to 4,096 codes listing 1 to 64 rows
  each, the rule took 0.7% to 2.3% longer than always taking the faster
  way; over unserved views of 4 to 16,000 rows, 5.9%, where a served
  pass's fixed cost took 9.3%, listing up to 30 codes for a view of a few
  hundred rows that lists faster only to 2 to 8. A served `??o?` view
  asks it before its run is located, any other view (`run_probe`'s among
  them) once the searches and point reads of
  [§15.1](#151-keep--a-code-set-or-range-per-column) decline the set, but
  for one whose match names its pattern ([§10](#10-chained-matches)): its
  keeps, `run_probe`'s too, take the by-reference run's path of
  [§15.1](#151-keep--a-code-set-or-range-per-column), waiting for the
  pattern's located run, but for the general match a probe's count or
  codes fall back to once its located run gave no answer (the run
  declined it, or none applies), which passes over the run's ids.

A view weighs its listing when the keep is called, against a pass over
every row: a window read later stops a pass at its last row, but never
switches to a listing the keep passed up.

A located run's count of every match keeps no row, so it needs none in
row-id order: where each code's run ascends (a reference index's, or a
copy's that ascends in base order) but the runs come out of row-id order,
the listing leaves them as they come, with where each that the checks in
place leave rows of ends
([`listed_rows`](../core/src/store/query/located/listed/listing.rs#L492)).
Where it checks none of their rows in place, it leaves them unread in the
index, every row of each run a row listed, and reads them into one list
only for a read that needs it. A count with nothing left to check counts
them unread and unsorted, however short. One that checks rows walks them
as they come, no block past a run's end, where they hold 64 rows or more on
average, or 128 where their rows lie under 64 rows of span apart, close
enough for the merge to set them as a bitmap's bits
([`runs_worth_walking`](../core/src/store/query/located/run/window.rs#L396)),
and merges shorter ones first: a block costs about what comparing 60 rows
in the merge does (on file 0.2 µs against 3.5 ns a row), and a bitmap
costs less a row. Runs left in the index that hold 512 rows or more on
average are walked in place, a run at a time whatever their order, each
block's row ids read from the index as a probe of that one code reads
them, and no list is built; shorter ones are read into one list first,
which tells whether they come in row-id order and how close their rows
lie. In memory, with glibc tuned as the Python bindings tune it, runs in
row-id order of 256 rows took 1.15 times as long to walk a run at a time
as to read and walk as one, and of 512 rows 0.96 times
([`WALKED_IN_PLACE_RUN_ROWS`](../core/src/store/query/located/run/window.rs#L554)).
A range's slice of a reference index, its codes' runs one after another,
is left unread in the index too where no row of it is checked in place or
dropped outside a span. A count in memory that checks rows splits it into
those runs, a search a run, where the range's codes hold 512 rows or more
on average, and walks them in place
([`split`](../core/src/store/query/located/listed/listing.rs#L684)). On
file, and in memory over fewer rows a code, the count reads and merges the
slice first, as any other read does: on file, each run, spread over the
base, would read the leaves of the columns its rows are checked on, which
the merged rows read once, which pays over a few runs but not over many.
A window or stream of the run, a count with a limit too, lists and merges
them first, and runs read that ascend in row-id order as they come are
taken as one ascending run, unsorted, whatever their length.

### 15.6 A column's bounds and value counts

[`probe_code_bounds`](../core/src/store/query/batch.rs#L333)`(&Probe, column)`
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
| the pattern binds the column to a code, given as one or looked up from its term, or a keep of one code bound to it does ([interfaces.md §4](./interfaces.md#4-narrowing-natively)) | `count_probe` of the window cut to one row: the bound code twice where that row is there | the count's, as far as the window's first row |
| a sorted table's run with nothing left to check, the column the one it sorts, the key after its bound prefix (`o` of `?p??` in `index:posg`, `p` of `s???` and `o` of `sp??` in the quad table) | the codes at the two ends of the window ([`RunEnds`](../core/src/store/query/located/aggregate.rs#L229)) | the searches that locate the run, and two rows of one column, whatever the run's length |
| a reference run with nothing left to check over a base sorted by subject, the column `s` | the row ids at the two ends of the window, then the subjects at those two rows | the same, and two row ids |
| anything else | a pass over that column alone ([`bounds`](../core/src/store/query/batch/column_pass.rs#L16)), in chunks of 65,536 rows ([`PASS_ROWS`](../core/src/store/query/located/aggregate.rs#L26)): a located run's, as `probe_code_chunks` streams it, or the general match's view's | every row of the window, one column of it, beside the checks and keeps that find the rows |

A probe's terms are looked up as codes only on a view a located run can read,
one that selects every row. On a view narrowed to some rows, or with locating
off (`VORTEX_RDF_LOCATE=0`), a probe binding a term keeps it and takes the
pass whether or not it binds the column: every row of its window is read, not
the first alone.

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
([`ends_in`](../core/src/store/query/located/aggregate.rs#L208)).
`index:ref-p` lists a predicate's rows by row id, which is the quad table's
order: over a base sorted by subject the run's first row holds the least
subject and its last the greatest, but its objects start again with each
subject, and no table a reference store holds sorts a predicate's objects. So
the objects' bounds of `?p??` take a pass by reference, and two rows' codes by
copy.

[`probe_value_counts`](../core/src/store/query/batch.rs#L385)`(&Probe, column)`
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
| a sorted table's run with nothing left to check, the column the one it sorts, of `ROWS_PER_SEARCHED_CODE` (750) rows or more for each code it may hold | from the window's first position, the end of the code's rows by a search of the rest of the window, then the code there, to the window's end ([`counts`](../core/src/store/query/located/aggregate.rs#L264)) | a search and a row a code, whatever the rows |
| anything else, a reference run's subjects too | a pass over that column alone ([`value_counts`](../core/src/store/query/batch/column_pass.rs#L34)), in chunks of 65,536 rows | every row of the window, one column of it, beside the checks and keeps that find the rows |

The codes a run may hold are not counted first, but bounded
([`counts_at_boundaries`](../core/src/store/query/located/aggregate.rs#L137)):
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
([`paced`](../core/src/store/scan/column_reads.rs#L132)), whether the chunks are
a located run's or the general match's, and the boundaries between codes, each
code counted as `ROWS_PER_SEARCHED_CODE` rows. A cancel raced with the read
lands there, and its worker runs other tasks. The rows a pass counts are the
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
| `TermPredicate`, `Verdict`, `KindRanges`, the verdict rules, the regex subset | [`core/src/store/layouts/dictionary/predicates/mod.rs`](../core/src/store/layouts/dictionary/predicates/mod.rs), [`numeric.rs`](../core/src/store/layouts/dictionary/predicates/numeric.rs), [`literal.rs`](../core/src/store/layouts/dictionary/predicates/literal.rs), [`text.rs`](../core/src/store/layouts/dictionary/predicates/text.rs), [`regex_filter/mod.rs`](../core/src/store/layouts/dictionary/predicates/regex_filter/mod.rs) |
| The RDF/XSD datatype IRIs the predicates and the TypedObject layout share | [`core/src/common/vocab.rs`](../core/src/common/vocab.rs) |
| Column kernels (`distinct_first_seen`, `value_counts`, `take`, `group_ids`, `fold_by_group`, `sum_selections`, `equi_join_indices`) | [`core/src/columns/mod.rs`](../core/src/columns/mod.rs), [`group.rs`](../core/src/columns/group.rs), [`fold.rs`](../core/src/columns/fold.rs), [`fold/selections.rs`](../core/src/columns/fold/selections.rs), [`join.rs`](../core/src/columns/join.rs) |
| `join_count`: a join's pair count, from the counting pass alone, no pair allocated | [`core/src/columns/join.rs`](../core/src/columns/join.rs) |
| The `max_pairs` cap of `equi_join_indices` and `CodeGroups`: a pair count past it is refused before any output is allocated, as `Err(pairs)` (`JoinTooLarge` in Python) | [`core/src/columns/join.rs`](../core/src/columns/join.rs) |
| `CodeGroups` (`build`, `count`, `join`): the right key column grouped by code once and probed by any number of left slices | [`core/src/columns/join.rs`](../core/src/columns/join.rs) |
| `CodeGroups::for_join`, `costly_to_group`: a one-shot join's right rows grouped by a much smaller left column's codes when grouping them by their own would be costly (a table wider than 65,536 slots, or a map of mostly distinct codes) | [`core/src/columns/join.rs`](../core/src/columns/join.rs) |
| `CodeGroups::gather`: the joined columns filled as the pairs are found, with no pair index columns built | [`core/src/columns/join.rs`](../core/src/columns/join.rs) |
| View state (`QuadsSource`, its accessors, view constructors and `located_window`), a file base and its filter (`FileBase`, `FileFilter`) | [`core/src/store/view/mod.rs`](../core/src/store/view/mod.rs), [`file.rs`](../core/src/store/view/file.rs) |
| Read paths consuming the view | [`core/src/store/read/quads.rs`](../core/src/store/read/quads.rs), [`quads/file.rs`](../core/src/store/read/quads/file.rs), [`core/src/store/read/rows.rs`](../core/src/store/read/rows.rs), [`core/src/store/read/count.rs`](../core/src/store/read/count.rs) |
