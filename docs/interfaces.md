# Query engine interfaces

[Guide index](README.md) · [Pattern matching](matching.md) · [Source map](#7-source-map)

The query engine parses queries, plans joins and evaluates expressions.
Vortex-RDF finds matching quads, applies restrictions and returns rows,
columns or counts. You can use the Rust API without Arrow or a specific
query engine.

```mermaid
sequenceDiagram
    participant S as Store
    participant E as Query engine
    participant V as Matching view
    E->>S: Match a quad pattern
    S-->>E: View sharing the store's base
    E->>V: Request statistics
    V-->>E: Row bounds and sort order
    alt Only a count is needed
        E->>V: Count matches
        V-->>E: Number of rows
    else Rows are needed
        E->>V: Open a chunk stream
        loop Until done or the engine stops
            E->>V: Pull the next chunk
            V-->>E: Rows or selected code columns
        end
    end
```

| What the engine needs | What it calls |
|---|---|
| A result it can narrow again, count or read | `match_pattern`, `run_probe` |
| Rows as columns, without Arrow | [`row_chunks`](../core/src/store/read/chunks.rs#L80), [`code_chunks`](../core/src/store/read/chunks.rs#L126) |
| Row counts, distinct counts, sort order, code bounds, partitions, what answered a match | [`view_statistics`](../core/src/store/read/metadata.rs#L202), [`index_components`](../core/src/store/read/metadata.rs#L315), [`partitions`](../core/src/store/query/partitions.rs#L29) |
| Term ↔ code, term predicates, the order of the codes (kind ranges, type sections), a value column's values by code, the default graph's code | [`DictReader`](../core/src/store/layouts/dictionary/handles.rs#L336) (from [`dict_reader`](../core/src/store/mod.rs#L182)), see [matching.md §15.4](./matching.md#154-predicates-and-the-dictionary-handle) |
| Term-level constraints pushed below a pattern | `keep`, `window`, `size_capped`, `exists`, `count_many` — [matching.md §15](./matching.md#15-narrowing-beyond-a-pattern) |
| When codes and plans stop applying | [`generation`](../core/src/store/read/metadata.rs#L189), [`DictReader::dictionary_id`](../core/src/store/layouts/dictionary/handles.rs#L360) |
| A store file through vortex's own reader | [`vortex_session`](../core/src/lib.rs#L83) ([§6](#6-a-store-file-through-vortexs-reader)) |
| The Vortex types those calls take and return | core's re-export of Vortex, [`vortex`](../core/src/lib.rs#L99) |

Import [`vortex_rdf_core::vortex`](../core/src/lib.rs#L99) to use the same
Vortex types as core without adding a separate dependency.

## 1. Rows as columns, without Arrow

Both streams start work on the first poll and return up to `batch_rows`
rows per chunk. A view served by a `secondary-by-copy` index follows the
index order. Other views use base row order. A keep can move a view back
to the base, so check `sort_order` in
[`view_statistics`](#3-what-a-view-promises-before-it-is-read) after narrowing.

- `row_chunks(batch_rows)` returns struct chunks in the layout's primary
  schema. A Dictionary store returns codes, not strings.
- `code_chunks(columns, batch_rows)` returns one `Buffer<TermCode>` of
  `u64` codes per requested `QuadColumn`, in request order. Dictionary
  layout only.

**In memory**, only the last chunk can be shorter than `batch_rows`.
The reader slices contiguous selections without copying canonical code
columns. For scattered rows, it gathers one chunk of ids at a time and
reads only the requested columns. If the Dictionary columns stay encoded,
windows above 1,024 ids are read column by column. The reader decodes
dense regions and probes sparse ones.

**On disk**, scans follow file splits, capped at `batch_rows`, with
[bounded read-ahead](#2-which-runtime-a-read-needs). Reads by id gather
one window per chunk, except small point reads, which run on the first
poll. Scans and reads by id with no pending filter project only the
requested columns.

**Index reads** preserve index order without sorting row ids. In memory
the reader gathers base rows by id. If the Dictionary base stays encoded,
it reads the index directly, using point reads for short runs and decoding
larger runs in blocks of up to 65,536 rows. On disk it reads the index
child directly, codes in the same blocks through its chunk probes, except
for TypedObject `row_chunks`, which gather base rows by id.

**Whole results.** Use `code_columns_gathered` for all four columns at
once. Contiguous selections share canonical code buffers. For unfiltered
base runs on disk or in encoded columns, the reader uses
[chunk probes](../core/src/store/query/located/view.rs). If a pending
file filter cannot be resolved by id, the reader computes a mask per split
and reads only the selected rows. Streams apply the same masks as needed.

### Reading a probe

A `Probe` combines a pattern, optional code restrictions and a result
window. Convert a `CodePattern` for codes alone, or use
[`Probe::from_slots`](../core/src/store/query/batch/probe.rs#L95) for
mixed terms and codes.

[`probe_code_chunks`](../core/src/store/query/batch.rs#L299) streams selected
columns in `probe_codes` order. If the probe resolves to a contiguous run,
the stream walks it once, applying [keeps](#4-narrowing-natively) block by
block up to the end of the requested window. It buffers unused matches
between pulls. For sparse results it can return a partial chunk after
examining at least `max(batch_rows, 4096)` rows rather than scanning the
entire run. Other probes use the view's `code_chunks`.

[`probe_row_chunks`](../core/src/store/query/batch.rs#L479) works on every
layout. It returns `QuadRows`: code columns with a `DictReader` if all
rows use the dictionary, or `SharedQuad`s otherwise.
[`decode_row_chunk`](../core/src/store/read/chunks.rs#L156) decodes each
distinct term once per chunk.

| Read | Python | Java | JavaScript |
|---|---|---|---|
| Code chunks | `match_code_chunks` | `matchCodeChunks` | `matchCodeChunks` |
| Term chunks | `iter_quads`, `match_column_chunks` | `iterateQuads` | `match` |
| All terms (`probe_rows`) | `get_quads`, `match_columns` | `quads` | `getQuads` |

A Python or Java call waits until its read is done, and nothing stops it from
another thread. A Python call releases the GIL while it reads, but for the
shortest: a lookup of a few rows ([`lookups.rs`](../python/src/lookups.rs)), or
of a few terms in a dictionary in memory, takes less time than the GIL takes to
change hands. An engine that cancels a query checks between calls. It stops a
long read by taking it in chunks and letting go of the stream: a dropped Python
iterator or a closed Java one ends its read. In Rust, dropping a read's future
ends it where it waits. A long read on file yields to the runtime about every
65,536 matching rows, so that it can be dropped in between
([matching.md §15.6](./matching.md#156-a-columns-bounds-and-value-counts)).

### Converting to Arrow

For a row chunk, create an execution context with
`vortex_session().create_execution_ctx()` (`vortex::array::VortexSessionExecute`).
Then call `chunk.execute_arrow(None, &mut ctx)` (`vortex::arrow::ExecuteArrowExt`).
The result is a `StructArray` with `UInt64` code columns and `Utf8View`
strings. Use `RecordBatch::from(struct_array)` for a batch, or
`vortex_session().arrow().to_arrow_schema(chunk.dtype())` for the schema
(`ArrowSessionExt`).

For code chunks, choose a representation that fits the engine:

- **Integer ids:** `into_byte_buffer().into_arrow_buffer()` lets you use
  the bytes as a `ScalarBuffer<i64>` without copying. Codes below 2^63
  preserve their numeric value. Narrowing to `Int32` requires a copy.
  Check `DictReader::len` first: a file-backed dictionary can exceed
  `i32::MAX` terms.
- **Strings:** collect distinct codes, call `DictReader::decode_many`,
  then build a dictionary array with batch-local keys or a plain string
  array. Preserve the original row order when mapping codes back to terms.
- **Default graph:** its spelling is the empty string, which the
  dictionary's order puts first. Check
  `DictReader::kind_ranges().default_graph` before mapping code `0` to
  `NULL`. If the store has no default-graph quads, code `0` names a
  different term.

### The order of the codes

A code ranks its term by type, then by value
([file-format.md §5.1](file-format.md#51-the-order)). **Do not take the
order of two codes for the byte order of their spellings.** The types come
in this order: the default graph's `""`, plain strings, language-tagged
strings by tag, booleans, numbers by datatype, dates and then dateTimes
without a timezone (`TermClass::Temporal`), dates and then dateTimes with
one (`TermClass::TemporalZoned`), literals of every other datatype, literals
no datatype can be read off, IRIs, blank nodes, then any other spelling.

A read sorted by object, such as one served by `index:posg`, therefore
returns one predicate's objects a type at a time. The numbers of one
datatype come in the order of their values, followed by the literals its
grammar rejects. `DictReader::sections` returns the type section map, which
tells an engine which codes are of which type without reading a term. See
[dictionary predicates](matching.md#154-predicates-and-the-dictionary-handle).

**In the bindings.** The section map, its lookups, a predicate's code ranges,
a value column's values by code, a keep of several ranges and the kernels of
a grouped aggregate go by these names. Term classes and value columns cross
by core's names (`TermClass::name`, `ValueColumn::name`), and every lookup
answers sections, each of which has its `index`.

| Rust | Python | Java | JavaScript |
|---|---|---|---|
| `DictReader::sections` | `TermDict.sections()` → `TypeSections` (sized, iterable) | `TermDictionary.sections()` → `TypeSections` (`list()`) | `TermDict.sections()` → `TypeSection[]` |
| `TypeSectionMap::section_of_code` | `TypeSections.section_of_code(code)` | `TypeSections.sectionOfCode(code)` | `TermDict.sectionOfCode(code)` |
| `TypeSectionMap::find` | `TypeSections.find(term_class, label)` | `TypeSections.find(termClass, label)` | `TermDict.findSection(termClass, label)` |
| `TypeSectionMap::sections_of_class` | `TypeSections.sections_of_class(term_class)` | `TypeSections.sectionsOfClass(termClass)` | `TermDict.sectionsOfClass(termClass)` |
| `TypeSectionMap::lang_range` | `TypeSections.lang_range(range)` | `TypeSections.langRange(range)` | `TermDict.langRange(range)` |
| `DictReader::filter_ranges` | `TermDict.filter_ranges(kind, arg, …)`, `TermDict.filter_ranges_all(predicates)` | `TermDictionary.filterRanges(predicate)`, `TermDictionary.filterRangesAll(predicates)` | `TermDict.filterRanges(predicate)`, of one predicate or an array of them |
| `DictReader::values_of_codes` | `TermDict.values_of_codes(column, codes)` → `CodeValues` (a buffer, `validity`, `to_list()`) | `TermDictionary.valuesOfCodes(column, codes)` → `CodeValues` (an array by the column's type, `validity()`, `decimal(row)`) | `TermDict.valuesOfCodes(column, codes)` → `CodeValues` (a typed array by the column's type, `validity`) |
| `DictReader::values_of_range` | `TermDict.values_of_range(column, codes)` → `CodeValues` | `TermDictionary.valuesOfRange(column, range)` → `CodeValues` | `TermDict.valuesOfRange(column, range)` → `CodeValues` |
| `Keep::ranges` | a list of ranges in `keep` | `Probe.keepRanges(position, ranges)` | an array of ranges in `keep` |
| `columns::group_ids` | `U64Column.group_ids(*others)` → `(ids, first_rows)` | `Columns.groupIds(columns...)` → `GroupIds` (`ids()`, `firstRows()`, `groups()`) | `groupIds(columns)` → `{ ids, firstRows }` |
| `columns::fold_by_group` | `fold_by_group(values, group_ids, groups, *, validity=None)` → `GroupFold` (`sums` a `ValueSums`, or `None`) | `Columns.foldByGroup(values, groupIds, groups)`, of an array `(values, validity, groupIds, groups)` → `GroupFold` (`sums()` an `Optional<ValueSums>`) | `foldByGroup(values, groupIds, groups, validity?)` → `GroupFold` (`sums` a typed array, or `null`) |
| `columns::sum_selections` | `sum_selections(values, rows, offsets, *, all_but=False, validity=None)` → `SelectionSums` | `Columns.sumSelections(values, rows, offsets, allBut)`, of an array `(values, validity, rows, offsets, allBut)` → `SelectionSums` | `sumSelections(values, rows, offsets, { allBut, validity })` → `SelectionSums` |
| `VortexRdfStore::probe_code_bounds` | `match_code_bounds(s, p, o, g, *, column, …)` → `(least, greatest)`, or `None` | `matchCodeBounds(probe, position)` → `Optional<CodeBounds>` | `matchCodeBounds(column, s, p, o, g, options)` → `{ least, greatest }`, or `null` |
| `VortexRdfStore::probe_value_counts` | `match_value_counts(s, p, o, g, *, column, …)` → `(codes, counts)` | `matchValueCounts(probe, position)` → `ValueCounts` (`codes()`, `counts()`, `length()`) | `matchValueCounts(column, s, p, o, g, options)` → `{ codes, counts, length }` |

## 2. Which runtime a read needs

In-memory chunk streams run on the polling task. File streams can also
run without Tokio. If a read starts spawning tasks, **keep polling it
inside a Tokio runtime until it finishes**. Vortex looks up the current
runtime at each spawn, not just when you create the stream. A stream can
spawn its first task after it has returned its first rows.

| File operation | With a current Tokio runtime | Without Tokio |
|---|---|---|
| Point reads, reads by id and located code runs | Inline | Inline |
| Row scans without a filter | Inline | Inline |
| Filter evaluation | Inline for a few splits, workers for more | Inline |
| Streams over a filter | Inline for the first splits, then workers | Inline |
| Scans that decode quads, including N-Triples and N-Quads export and a text layout's filtered quads | Workers even for one split; file-backed dictionary decoding can run separately | Inline |

How many splits are a few [depends on the work in each](file-format.md#scans).
The [scan driver](../core/src/store/scan/file_scans.rs#L30 "ScanDriver")
looks for a runtime at the first poll. See
[file reads](file-format.md#8-reading-a-file) for read-ahead and decoding
limits.

## 3. What a view promises before it is read

`view_statistics()` does no I/O. It reports what the store already knows,
not a sample of the data. **Use `exact` for an answer and `upper_bound`
for planning.** A pending filter can still reject every candidate.

| Field | How to use it |
|---|---|
| `rows` | `exact` is present when the row count is known. Otherwise `upper_bound` limits the number of rows the remaining checks could accept. |
| `sort_order` | `Spog` means subject, predicate, object, graph. `Posg` means predicate, object, subject, graph. `None` means no guaranteed sort. |
| `code_bounds[4]` | Inclusive bounds for each position, if known. They can rule out a code but cannot prove a match. Even an empty view can report bounds. |
| `distinct_counts[4]` | Hints for subjects and objects when the pattern binds a predicate with stored counts. Other entries are `None`. |
| `selection` | `All`, `Range`, `Ids` or `PendingIndexRun`. This describes candidate rows, not necessarily the final matches. |
| `served_component` | The copy index supplying rows, if any. A reference index can locate rows without serving them. |
| `pending_filter` | A file filter, in-memory comparison or deferred keep still needs evaluation. |
| `file_backed`, `generation` | Where the base lives and [which snapshot it belongs to](#5-snapshots). |

**Example.** In the [four-quad store](file-format.md#7-a-worked-example),
`(? rdf:type ? ?)` matches two subjects and one distinct object. The
[predicate counts](file-format.md#32-the-predicate-counts) give exact
counts for the full predicate. After further filtering, those counts are
upper bounds, capped by the view's row bound, unless the view still
contains every row for that predicate.

`probe_statistics` builds the view before inspecting it. Python's
`view_statistics` and Java's `viewStatistics` use this path. Unlike
`view_statistics()` on an existing Rust view, it can perform lookups and
evaluate filters to fill a window.

### Indexes and partitions

`index_components()` lists recognized index children with their names,
types, sort orders and row counts. Each has one row per **base** quad.
Copy indexes report `Posg` or `Ospg`; reference indexes use `(val, rid)`
and report no quad sort order. A proven-empty in-memory view can drop
its indexes. A file view still lists the file's components.

`partitions(n)` returns at most `n` disjoint views. Read them in parallel
and concatenate results **in partition order** to reproduce the view.

- A served view splits in index order. Other views split in base order.
- The pieces are roughly equal **before** pending file filters run, so
  workers may return different numbers of rows.
- Splitting resolves pending keeps first. With `n = 1` the view is
  returned unchanged. An empty selection also yields one partition.

## 4. Narrowing natively

Push a restriction into the store when it preserves the query's semantics.
For example, an engine can filter a single pattern by a list of allowed
subjects before reading object strings. It cannot push a final `LIMIT`
past a join or an unresolved filter if doing so could change the answer.

| Query task | Store operation |
|---|---|
| Match a pattern, keeping the view for reuse | `match_pattern` or `run_probe` |
| Restrict a Dictionary column to `VALUES`, a namespace, a datatype or a filter's passing codes | `keep` or `keep_many` with a code set, a half-open range or several ranges |
| Skip and take matching rows | `window(offset, limit)` |
| Test `ASK` or stop counting at a threshold | `exists` or `size_capped` |
| Count one probe or a batch in input order | `count_probe` or `count_many` |
| Read a join's matching ids without building RDF terms | `probe_codes` or `probe_code_chunks` |
| Learn whether a count or a read of ids is short before making it | `find_probe` |
| Take the least and the greatest code of a column | `probe_code_bounds` ([aggregates](#aggregates)) |
| Count the rows of each code of a column | `probe_value_counts` ([aggregates](#aggregates)) |

### Evaluating a term filter

The dictionary handle turns terms and term filters into codes, with its
`encode_many`, `prefix_range`, `filter_codes`, `filter_ranges`,
`values_of_codes`, `values_of_range`, `kind_ranges` and `sections`.
`encode_many` looks its terms up in the dictionary's order, each search
bounded to its term's section and running only past the one before, and
reads each window of a file-backed dictionary once for all the terms it
holds.

`filter_codes(predicate, candidates)` answers `(passed, undecided)`, both
ascending subsets of the candidate codes: a candidate is decided only where
the native rule is certain
([matching.md §15.4](./matching.md#154-predicates-and-the-dictionary-handle)),
and one in neither set fails. An engine keeps `passed` (as a `keep`),
evaluates `undecided` itself, and drops the rest. A `FILTER` holding several
conjuncts on one variable, such as the two bounds of a range, is one
predicate (`TermPredicate::All`; Python's `filter_codes_all` and Java's
`TermDictionary.filterCodesAll` over `TermPredicate`s), which reads each
candidate once for all of them.

The candidates must ascend with no repeats. **Undecided does not mean
false:** the engine still has to evaluate those terms.

```mermaid
flowchart TD
    Codes["Candidate codes"] --> Test["DictReader.filter_codes"]
    Test -->|Passed| Keep["Keep the code"]
    Test -->|Undecided| Engine{"Engine accepts the term?"}
    Test -->|Neither| Drop["Drop the code"]
    Engine -->|Yes| Keep
    Engine -->|No| Drop
    Keep --> Apply["Restrict the view to all accepted codes"]
```

`filter_ranges(predicate)` answers for the whole dictionary, with no
candidates: `FilterRanges`, the code ranges whose terms pass (`passed`) and
those the dictionary's order leaves undecided (`undecided`), each list
ascending with a code between any two of its ranges; every other code
fails. A kind, a datatype or a language tag passes whole type sections, a
numeric comparison one range of each numeric section, a date or dateTime
comparison (`TermPredicate::Temporal`, of a `Temporal` constant) one range of
the one section of its datatype whose values have a timezone as the constant
does, or have none as it has none, each found by searching the section's value
columns, and a `STR()` prefix the one range of its IRIs
([matching.md §15.4](./matching.md#154-predicates-and-the-dictionary-handle)).
An engine keeps `passed` as one keep (`Keep::ranges`, on the rows of any
run, in the run's order) before it holds a candidate, and asks
`filter_codes` only about the codes its rows hold in `undecided`.

`values_of_codes(column, codes)` and `values_of_range(column, codes)` hand the
operands of an aggregate or an expression by code, with no term decoded: the
values of one value column in its native type, with their validity, a row a
code, null where the code has no value in the column
([matching.md §15.4](./matching.md#154-predicates-and-the-dictionary-handle)).
An engine reads the column `TypeSection::column` names for a section, and
where `TypeSection::columns` names `tz_offset` after it, the values' timezones
from that one. `ValueColumn::Datetime` reads as `ValueBuffer::Datetime`, `i64`
microseconds from 1970, `ValueColumn::Date` as `ValueBuffer::Date`, `i32` days
from 1970, and `ValueColumn::TzOffset` as `ValueBuffer::TzOffset`, `i16`
minutes east of UTC. The days of the dates with a timezone are as written and
may descend with the code: those dates sort by their first moments,
`date * 1440 - tz_offset` in minutes. A null row says only that the dictionary
holds no value for the code in that column: a section's tail holds the terms
whose values the column cannot (an integer past 64 bits, a date whose days
from 1970 are past 32 bits, a dateTime finer than a microsecond), and an
engine reads those from their spellings. Each binding has `filter_ranges` and
the reads of values under its own names
([§1](#1-rows-as-columns-without-arrow)); JavaScript has no `filter_codes`,
so a JavaScript engine decodes the codes a predicate leaves undecided and
tests them itself.

The engine's rule of thumb: resolve the pattern with `match_pattern`, turn
term-level constraints into `keep`s (a `VALUES` block, the ranges a
predicate's `filter_ranges` passes or the codes its `filter_codes` does, a
namespace's `prefix_range`, a language tag's section off `sections`, a
datatype's, or its two for `xsd:date` and `xsd:dateTime`, without and with a
timezone), apply `window` for `LIMIT`/`OFFSET` (the keeps a pass answers wait
for it, and run only as far as its last row), and read the resulting view's
chunks ([§1](#1-rows-as-columns-without-arrow)), filtering only what is left.

### Aggregates

Three kernels of `vortex_rdf_core::columns` turn the values
`values_of_codes` and `values_of_range` read into the partials of a grouped
aggregate. `group_ids(columns)` numbers the rows of one or more key columns
of codes by group, in first-seen order, and gives each group's first row,
where the key columns hold its key.
`fold_by_group(values, validity, group_ids, groups)` answers, a row a group,
the count of values and of nulls, the rows of the least and the greatest
value (the first of equal ones, `u64::MAX` for a group with no value) and the
sum. A row is null where its validity is false or its value is NaN, and
counts in the nulls alone. `f32` and `f64` sums start at `+0` and add in row
order in their own type, rounding at each addition; `i64` and `i128` sums
wrap, and `overflowed` says where the exact sum does not fit; booleans, `i16`
and `i32` have no sum. A least or a greatest value's term is that of the code
its row holds. `sum_selections(values, validity, rows, offsets, all_but)`
answers the counts and the sum, by the same rules, of row selections, which
may overlap where groups do not. Each is a list of rows, added in the order
listed, or, with `all_but`, every row but a strictly ascending list (each listed
row is above the one before it), added in row order. A list costs its length.
With `all_but` that holds after one pass over the values, except for `f32` and
`f64`: a rounded sum cannot be taken back, so a selection also adds the rows it
keeps. It does so side by side with others where that takes less time, and one
pass over the values then serves up to 32 selections of `f32`, or 16 of `f64`.
These are partials: numeric promotion between a group's datatypes, the division
of an `AVG`, what an unbound or ill-typed operand does to its group, and
`DISTINCT` are the engine's.

A `MIN` or a `MAX` over a pattern's column needs no fold.
[`probe_code_bounds`](../core/src/store/query/batch.rs#L346)`(probe, column)`
answers the least and the greatest code of one column over a probe's rows, its
keeps and window applied, or `None` where it has no row; a sorted run with
nothing left to check that ascends in the column is read at its two ends alone,
whatever its length, and any other probe's rows are passed over, that column
alone
([matching.md §15.6](./matching.md#156-a-columns-bounds-and-value-counts)).
Codes rank the terms by type first, so the two codes bound values where both lie
inside one section's `valued` codes: there they are its least and its greatest
value among the rows (a date with a timezone by its first moment). A column
whose rows hold several sections is asked a section at a time, the probe kept to
the section's range of codes on that column, which gives that section's bounds.
A store whose rows are not all in its term dictionary refuses the read.

A `COUNT` by value, or an exact `SUM`, needs no fold either.
[`probe_value_counts`](../core/src/store/query/batch.rs#L401)`(probe, column)`
answers the distinct codes of the column over the same rows, ascending, each
beside the number of rows holding it, two empty columns where there is no
row; a sorted run with nothing left to check that ascends in the column and
holds many rows a code is read at the boundaries between its codes, and any
other probe's rows are passed over
([matching.md §15.6](./matching.md#156-a-columns-bounds-and-value-counts)). A
sum of integers or decimals is then each code's value (`values_of_codes`) times
its count, added up; floats added so round otherwise than row by row. The counts
are of rows, which are quads: a triple in two graphs counts twice unless the
pattern binds the graph. The counts of a section are those whose codes lie in
its range, and the read refuses the stores `probe_code_bounds` does.

### How a probe finds rows

For `(? rdf:type foaf:Person ?)` a copy sorted by `(p, o, s, g)` puts all
matches in one contiguous **run**. A reference index instead gives a
sorted list of base row ids for one value. The reader checks any remaining
positions at those rows. When two reference runs apply, it can start with
the shorter one. A term absent from the dictionary matches nothing.

| Restriction | How the store can apply it |
|---|---|
| A code fixed by the pattern | Accept the whole run or reject it without reading rows. |
| A range on the next sorted column | Binary-search its two boundaries. Consecutive codes form one range. |
| Several ranges on the next sorted column | Binary-search the start of the first and the end of the last, then test the rows between them. |
| A subject range | Find its base rows and intersect a reference run, or switch from a copy to the base if that requires less work. |
| A set, a range or several ranges of predicates or objects | [List rows from that column's index](matching.md#155-a-set-or-range-listed-from-its-slots-own-index) when cheaper than testing the run. |
| Other checks | Use [zone statistics](matching.md#72-zone-map-pruning) to skip impossible regions, accept definite matches and inspect the rest. |

`count_probe` and the probe read methods can use a located run directly.
They fall back to the general match if no run fits or another strategy
costs less. Windows of the same probe preserve its order. A stream keeps
its place; independent calls can repeat work. Prefer a stream when reading
successive pages from start to finish.

`locate_codes(CodePattern, offset, limit)` is the lower-level operation
for an unrestricted Dictionary store. It returns the total match count
and the requested rows when a run can answer. `None` means **use another
path**, not zero matches. See the [run planner](../core/src/store/query/located/plan.rs),
[keep rules](matching.md#151-keep--a-code-set-or-range-per-column) and
[window rules](matching.md#152-window-size_capped-exists).

### Inspecting a query plan

Set these environment variables before starting the process. The store
reads each switch once.

| Setting | Effect |
|---|---|
| `VORTEX_RDF_LOCATE=0` | Use general matching instead of the located-run path. |
| `VORTEX_RDF_ZONES=0` | Check located rows directly. General matching can still prune using bounds. |
| `VORTEX_RDF_SPREAD=0` | Keep in-memory comparisons on the caller's thread. |
| `VORTEX_RDF_COUNTERS=1` | Record engine counters. For located runs, `zone_column`, `zone_none`, `zone_all`, `zone_recorded` and `zone_counted` distinguish how statistics answered a check. `check_read` counts rows examined. |

See [tracing a match](matching.md#14-watching-a-match-happen) for logs
and examples.

## 5. Snapshots

Each build or open creates a new snapshot, even if you reopen the same
path. Derived views, windows and partitions share their base. Use the
right identity for each cache:

| Identity | What equality guarantees | When it changes |
|---|---|---|
| `generation()` | The same base rows and codes, **not** the same selection | Recompute base-specific plans and statistics. The generation is process-local, not stored in the file. |
| `DictReader::dictionary_id()` or `DictSnapshot::dictionary_id()` | The same term-to-code mapping | Re-encode constants. Different ids give no guarantee that codes agree. |

**Never truncate or rewrite a mapped file in place.** A
[`from_file`](../core/src/store/persist/open/file.rs#L75) mapping can outlive
the original handle through a view, partition or stream. Unix allows a
rename over the path and existing readers keep the original file. Windows
refuses the rename while the file is mapped.
[`from_file_in_memory`](../core/src/store/persist/open/file.rs#L84) loads
the whole file and needs no further access to it.

## 6. A store file through vortex's reader

Use [`vortex_session`](../core/src/lib.rs#L83) to register the store layout
and encodings with the Vortex reader. A scan of the
[root](file-format.md#3-the-store-root-vortex-rdfstorev2) reads the **base
quad table**, not a filtered view or its auxiliary indexes. The schema
depends on the [layout](file-format.md#4-the-quad-table). Dictionary
columns are `UInt64` codes; use `DictReader` to decode them.

For a narrowed result, use the [view streams](#1-rows-as-columns-without-arrow)
instead. Engines using Vortex's DataFusion integration can register a file
with `VortexFile::data_source`. The [mapping tests](../core/src/tests/mapping.rs)
cover opening and scanning the file, not the DataFusion integration.

## 7. Source map

| Concern | File |
|---|---|
| `Probe`, `count_probe`, `probe_statistics`, `probe_codes`, `probe_code_chunks`, `probe_code_bounds`, `probe_value_counts`, `probe_rows`, `probe_row_chunks`, `QuadRows` | [`core/src/store/query/batch.rs`](../core/src/store/query/batch.rs), [`batch/probe.rs`](../core/src/store/query/batch/probe.rs), [`batch/column_pass.rs`](../core/src/store/query/batch/column_pass.rs), [`located/aggregate.rs`](../core/src/store/query/located/aggregate.rs) |
| `locate_codes`, `CodePattern`, `LocatedCodes` | [`core/src/store/query/located/mod.rs`](../core/src/store/query/located/mod.rs) |
| `find_probe`, `FoundProbe` | [`core/src/store/query/located/found.rs`](../core/src/store/query/located/found.rs) |
| `row_chunks`, `code_chunks`, `decode_row_chunk` | [`core/src/store/read/chunks.rs`](../core/src/store/read/chunks.rs) |
| `view_statistics`, `index_components`, `generation` | [`core/src/store/read/metadata.rs`](../core/src/store/read/metadata.rs) |
| `partitions` | [`core/src/store/query/partitions.rs`](../core/src/store/query/partitions.rs) |
| The scan driver of a file view's reads | [`core/src/store/scan/file_scans.rs`](../core/src/store/scan/file_scans.rs) |
| `RowSelection::split` | [`core/src/store/view/selection/rows.rs`](../core/src/store/view/selection/rows.rs) |
| `DictReader`, `DictSnapshot`, `dictionary_id`, `filter_codes`, `filter_ranges` (`FilterRanges`), `values_of_codes`, `values_of_range` (`CodeValues`) | [`core/src/store/layouts/dictionary/handles.rs`](../core/src/store/layouts/dictionary/handles.rs), [`verdicts.rs`](../core/src/store/layouts/dictionary/verdicts.rs), [`values/by_code.rs`](../core/src/store/layouts/dictionary/values/by_code.rs), [`term_dict.rs`](../core/src/store/layouts/dictionary/term_dict.rs), [`file_backed/mod.rs`](../core/src/store/layouts/dictionary/file_backed/mod.rs), [`file_backed/values.rs`](../core/src/store/layouts/dictionary/file_backed/values.rs) |
| `vortex_session` | [`core/src/lib.rs`](../core/src/lib.rs) |
| The interfaces' tests | [`core/src/tests/chunks.rs`](../core/src/tests/chunks.rs), [`metadata.rs`](../core/src/tests/metadata.rs), [`mapping.rs`](../core/src/tests/mapping.rs) |
