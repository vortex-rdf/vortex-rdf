# The interfaces a query engine reads the store through

This document is the contract between `vortex-rdf-core` and a query engine
built outside this repository — a SPARQL planner on Apache DataFusion, say,
that treats a store as a set of tables of term codes. The engine owns
parsing, algebra, planning and execution; this crate owns the data: how a
view's rows stream out as columns, which runtime a read needs, what a view
promises about itself before it is read, which identities tell the engine
when its cached codes and plans stop applying, and how a store file opens
through vortex's own reader. Nothing here depends on DataFusion; core's own
tests pin each interface
([`tests/chunks.rs`](../core/src/tests/chunks.rs),
[`tests/metadata.rs`](../core/src/tests/metadata.rs),
[`tests/mapping.rs`](../core/src/tests/mapping.rs)).

| What the engine needs | What it calls |
|---|---|
| Rows as columns, without Arrow | [`row_chunks`](../core/src/store/read/chunks.rs#L78), [`code_chunks`](../core/src/store/read/chunks.rs#L125) |
| Row counts, distinct counts, sort order, code bounds, partitions, what answered a match | [`view_statistics`](../core/src/store/read/metadata.rs#L202), [`index_components`](../core/src/store/read/metadata.rs#L315), [`partitions`](../core/src/store/query/partitions.rs#L29) |
| Term ↔ code, term predicates, the order of the codes (kind ranges, type sections), a value column's values by code, the default graph's code | [`DictReader`](../core/src/store/layouts/dictionary/handles.rs#L336) (from [`dict_reader`](../core/src/store/mod.rs#L182)), see [matching.md §15.4](./matching.md#154-predicates-and-the-dictionary-handle) |
| Term-level constraints pushed below a pattern | `keep`, `window`, `size_capped`, `exists`, `count_many` — [matching.md §15](./matching.md#15-narrowing-beyond-a-pattern) |
| When codes and plans stop applying | [`generation`](../core/src/store/read/metadata.rs#L189), [`DictReader::dictionary_id`](../core/src/store/layouts/dictionary/handles.rs#L360) |
| A store file through vortex's own reader | [`vortex_session`](../core/src/lib.rs#L83) ([§6](#6-a-store-file-through-vortexs-reader)) |
| The Vortex types those calls take and return | core's re-export of Vortex, [`vortex`](../core/src/lib.rs#L99) |

An engine names the Vortex types in these calls (a row chunk's `ArrayRef`,
a code column's `Buffer<TermCode>`, the `ByteBuffer` a store opens from, the
`VortexError` inside `VortexRdfError::Vortex`, the `VortexSession`, the
`VortexWrite` a store file is written to) through core's re-export of
Vortex's facade crate, such as `vortex_rdf_core::vortex::buffer::Buffer`,
and reaches vortex's own reader ([§6](#6-a-store-file-through-vortexs-reader))
and its Arrow export (**To Arrow** in [§1](#1-rows-as-columns-without-arrow))
the same way, as `vortex::file` and `vortex::arrow`. They are always the
Vortex version core is built on, and the engine needs no Vortex dependency
of its own to move in step with core's.

---

## 1. Rows as columns, without Arrow

Two streams read a view's rows as chunks, lazily (nothing is gathered or
scanned until the first poll), in the view's order, every chunk holding at
most `batch_rows` rows: a served view's (a match a `secondary-by-copy`
index answers, and every window, keep, partition and chained match of one,
but a set of subjects kept of its whole run, or after keeps of it waiting
on the view, read or not, and located in the base, and a subject range
whose run moves to the base) in that index's order, any other view's in
base row order. `sort_order` in
`view_statistics` says which ([§3](#3-what-a-view-promises-before-it-is-read)):

- `row_chunks(batch_rows)` — struct chunks in the layout's primary dtype.
- `code_chunks(columns, batch_rows)` — `u64` code columns
  (`Buffer<TermCode>`), one buffer per requested `QuadColumn` in the
  requested order; Dictionary layout. In memory only the
  requested columns are read: decoded into their shared caches, or gathered
  from the base cut to them.

In memory, chunks are exactly `batch_rows` long but the last; a
file-backed view's scan chunks follow the file's
splits, cut to the cap. In memory a contiguous selection is sliced from the
base, zero-copy over its canonical code columns, and any other selection is
gathered one window of `batch_rows` ids per pulled chunk, both reading only
the requested columns; over a Dictionary base whose columns stay encoded (a
store read off a file or adopted from bytes), a window of more than 1,024
ids is read a column at a time, a piece of the column decoded where the ids
are dense and read through its probe where they are sparse, never by a take
that decodes each column whole. On file a selection taken
by id is taken one window of ids per pulled chunk; the scan reads the file
split by split, a bounded window of splits in flight ahead of the pulls
([§2](#2-which-runtime-a-read-needs)); and a selection small enough for
point reads is read at once, at the first poll. The scan, and a read by id
with no filter pending, read only the requested columns. A served view's
chunks come in its index's order, and its row ids are never sorted: in
memory they are gathered off the base at the run's row ids, one window of
ids per chunk, or, over a Dictionary base whose columns stay encoded (a
store read off a file or adopted from bytes, which every take decodes
again), read off the index component: rows read point by point a window
per chunk, and a run past the point-read cap ahead, in pieces of whole
chunks growing from the first chunk to 65,536 rows, each decoded once and
cut into its chunks; on file they are the index child's own chunks (its located
range, its kept rows' positions, the runs a keep's searches found, or its
filtered scan), except a TypedObject store's `row_chunks`, taken from the
base a window of ids at a time.

`code_columns_gathered` is the one-shot form, for a match the caller has
counted and will consume whole: one call answers all four columns,
zero-copy over the base's canonical code columns for a contiguous
selection. Rows that are one run of base rows no filter waits on, on file
or over columns that stay encoded, it reads as a probe reads its located
run, through the quad table's chunk probes, and the streams read them so a
block at a time
([`located/view.rs`](../core/src/store/query/located/view.rs)). On a file
view whose pending filter no read by id
serves, it evaluates the filter's masks split by split first and then reads
only the rows they keep, point by point, by one take, or by projecting each
split at its mask. The streams read such a view the same way, a split at a
time as they are pulled. The chunk stream is the form for a match consumed
incrementally or of unknown size, and the bindings reach it through
`match_code_chunks` (Python) and `matchCodeChunks` (JS and Java), and
Java's `iterateQuads`, Python's `iter_quads` and `match_column_chunks` and
JS's `match()` as terms, a chunk decoded at a time. A Python `match_codes`
or Java `matchCodes` call given a cancel token returns its result when its
gather completes before the cancel is observed, and raises `Cancelled`
(Java: `CancellationException`) when the token is cancelled before the
call, while the call waits for data, or, on file, while a read through the
chunk probes yields between blocks of 65,536 rows; both bindings race their
tokens, and run their batches of probes, through core's `blocking` module
(the `blocking` feature). Python's `match_code_bounds` and
`match_value_counts`, and Java's `matchCodeBounds` and `matchValueCounts`,
given a token raise `Cancelled` (Java: `CancellationException`) when it is
cancelled before the call, while the call waits for data, or, on file,
between blocks of 65,536 matching rows of a pass, or of the codes whose
searches cost as much (the value counts alone search)
([matching.md §15.6](./matching.md#156-a-columns-bounds-and-value-counts)); on
a store in memory the read runs in one step, so a cancel stops it only before
it starts.

A `Probe` binds each position to a term or to its code (`Slot`; a
`CodePattern` converts to a probe of codes, and
[`Probe::from_slots`](../core/src/store/query/batch/probe.rs#L95) parses one
from the spelled terms and codes the bindings take), and streams through
[`probe_code_chunks`](../core/src/store/query/batch.rs#L286):
`probe_codes`' rows in its order, as chunks of the code columns asked for.
A probe that a located run answers (its terms looked up as codes first,
on a store whose rows are all in its term dictionary, and its keeps
applied to the run, [§4](#4-narrowing-natively)) walks the run as
`probe_codes` walks it for the same window, a block at a time, the rows
each block keeps checked as it is read, so the run is read once up to the
window's last row whatever `batch_rows` is; the stream holds its place in
the walk and the rows kept but not yet handed out, reads the next block
only once those run short of a chunk, and hands them out in chunks of
`batch_rows` rows but the last, but where a pull has read as many rows of
the run, and 4,096 at least, without filling one: it then hands out the
rows it holds, so a run whose matches are sparse streams its first rows
without being read to its end. A chunk's columns are read at its rows as
it is handed out, on file through the leaves' probes however many they
are, each leaf's in one read, where a whole read of more than 1,024 takes
them by Vortex, decoding each chunk they touch; any other probe streams
its view's `code_chunks`. Every binding's code chunks are built on
it (`match_code_chunks`, `matchCodeChunks`).
[`probe_row_chunks`](../core/src/store/query/batch.rs#L460) reads a probe of
any store in chunks (`QuadRows`): a store whose rows are all in its
dictionary as code columns beside the `DictReader` that spells them, any
other as `SharedQuad`s, each chunk of its
view's `row_chunks` decoded by
[`decode_row_chunk`](../core/src/store/read/chunks.rs#L155), each distinct
term of the chunk once, as `shared_quads_vec` decodes it (a Dictionary
store's chunks hold codes, which `dict_reader` decodes). The bindings'
chunked term reads are built on it (Java's `iterateQuads`, Python's
`iter_quads` and `match_column_chunks`, JS's `match()`), and their whole
term reads on `probe_rows` (Java's `quads`, Python's `get_quads` and
`match_columns`, JS's `getQuads`), the same rows read whole, which takes a
short match faster than chunks do.

**To Arrow.** vortex converts a chunk through its own session: with
`let mut ctx = vortex_session().create_execution_ctx()` (the
`VortexSessionExecute` of `vortex::array`), `chunk.execute_arrow(None, &mut ctx)`
(the `ExecuteArrowExt` of `vortex::arrow`) yields an Arrow `StructArray` whose
code columns are `UInt64` (a canonical column converts without a copy) and
whose `utf8` columns are `Utf8View`;
`vortex_session().arrow().to_arrow_schema(chunk.dtype())` (its
`ArrowSessionExt`) gives the matching schema, and
`RecordBatch::from(struct_array)` the batch.
An engine also builds two encodings *from* codes:

- **Codes as ids.** `Int64` is the zero-copy id form: a `code_chunks`
  buffer reinterprets as an Arrow `Int64` column without a copy
  (`into_byte_buffer().into_arrow_buffer()`, from vortex-buffer's `arrow`
  feature, which core turns on, as a `ScalarBuffer<i64>`), bit-identical
  to the codes below
  2^63. `Int32` ids cost a narrowing copy, valid only while the dictionary
  holds at most `i32::MAX` terms: neither the format nor the out-of-core
  build caps a dictionary's terms (the in-memory build does), so an engine
  that narrows checks `DictReader::len` first and keeps `Int64` past it.
- **Terms.** `DictReader::decode_many(codes)` decodes a batch's distinct
  codes once; the engine builds a dictionary-encoded Arrow array (keys = the
  batch's code ranks, values = the decoded spellings) or a plain string
  array.

**The default graph.** Its spelling is the empty string, which the
dictionary's order puts first, so it is the dictionary's first code exactly
when any quad is in the default graph
(`DictReader::kind_ranges().default_graph`); an engine that wants `NULL`
for it maps that code.

**The order of the codes.** A code ranks its term by type and then by value
([file-format.md §5.1](file-format.md#51-the-order)), not by spelling: the
default graph's `""`, the plain strings, the language-tagged strings a tag at
a time, the booleans, the numbers a datatype at a time, the dates and then the
dateTimes without a timezone (`TermClass::Temporal`), the dates and then the
dateTimes with one (`TermClass::TemporalZoned`), every other datatype's
literals, the literals no datatype can be read off, the IRIs and the blank
nodes by their text, then any other spelling. A read in an order that sorts by
object, such as `index:posg`'s, therefore yields one predicate's objects a
type at a time, and the numbers of one datatype in the order of their values,
the literals its grammar rejects after them. An engine reads which codes are
of which type off the type section map (`DictReader::sections`,
[matching.md §15.4](./matching.md#154-predicates-and-the-dictionary-handle))
without reading a term, and must not take the order of two codes for the byte
order of their spellings.

**In the bindings.** The section map, its lookups, a predicate's code ranges,
a value column's values by code, a keep of several ranges and the kernels of a
grouped aggregate go by these names. Term classes and value columns cross by
core's names (`TermClass::name`, `ValueColumn::name`), and every lookup answers
sections, each of which has its `index`.

| Rust | Python | Java | JS |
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

Every read is lazy, and a stream's first poll decides how it runs:

- An in-memory view's reads — `row_chunks`, `code_chunks` — are CPU work on
  the polling task, and need no runtime.
- A file-backed view reads its rows by id or scans the file's splits, as
  it decides at that first poll; a code read of one run of base rows that no
  filter waits on reads it through the chunk probes instead, inline on the
  polling task, as a probe's located run is read. A read by id, a scan of one split
  ([`MAX_INLINE_SPLITS`](../core/src/store/scan/file_scans.rs#L52)), and a
  scan first polled where no tokio runtime is current run inline on the
  polling task. Any other scan spawns its splits
  ([`ScanDriver`](../core/src/store/scan/file_scans.rs#L27)) onto the tokio
  runtime it is polled in, and vortex looks that runtime up
  (`Handle::current()`) at every spawn, so every later poll of the stream
  must run inside a tokio runtime too. The reads that decode quads from a
  scan — `quads()` and its twins, `quads_vec`, `shared_quads_vec` and the
  N-Triples/N-Quads export — spawn every split, however few, and under a
  file-backed dictionary every chunk's decode, whenever that first poll
  finds a runtime, and run inline without one
  ([file-format.md §8](file-format.md#8-reading-a-file)). A filtered file view's capped count,
  window and one-shot reads evaluate the filter split by split under the
  same rule. Its uncapped count and a `keep`'s pass spawn their splits, as
  `quads_vec` and `shared_quads_vec` spawn their split reads, whenever there
  is more than one and a runtime is current: each such call, once it has
  spawned, must be polled to completion inside that runtime.

An engine that polls on tokio, as DataFusion does, meets every one of
these. A consumer polling outside tokio gets the inline driver on a view's
scan.

## 3. What a view promises before it is read

`view_statistics()` answers without I/O and cannot fail; a count that
would need a scan is a bound, a code range that would need a read is
`None`.

| Field | Meaning |
|---|---|
| `rows: RowCountHint` | `exact` when the count is known without reading: every in-memory view without a compare or graph check still to run, and every file view without a pending filter except one whose index run is unread and of unknown width, neither with keeps waiting on it; a match no index answers binding only a predicate the store has counts of, over every row, its graph free or every base quad's, whatever it has still to run, which those counts count; a filter a window has evaluated, finding it cuts no row, counts as none. Otherwise `upper_bound` only: the rows a pending filter, compare, graph check or waiting keep has yet to test, or an unread index run's width, or the base's rows when that width is unknown; for a view whose match bound a predicate the store has counts of, at most that predicate's quads. |
| `sort_order` | The order every read of the view follows (`quads`, `row_chunks`, `code_chunks`, the exports), when it is a known sort. `Some(Posg)` for a view the `index:posg` copy serves with the object unbound (`?p??`, and `?p?g` on file or with its graph checked inside an in-memory run) and for its windows, keeps, partitions and chained matches, but a subject set kept of its whole run, or after keeps of it waiting on the view, read or not (planned with them as `keep_many` plans them), which is located in the base, and a subject range whose run moves to the base; `Some(Spog)` for any other view over a globally sorted base (every base this crate writes), that keep among them, a served one's index order being base order within its bound terms. `None` otherwise. |
| `code_bounds[4]` | Per column, the inclusive `TermCode` range the view's base rows lie in when it is free to know: the single code of each column an unserved view's named pattern binds, which its match resolved (a run left pending, at least 1,024 rows wide, as by-reference `?p??` leaves); a subject run's first and last code (in memory, over a contiguous run of a sorted base); the single code of each column a file view's pushed-down filter binds by equality, while the view still carries the filter (pending, or evaluated by a window that kept its masks). A `keep` on the column is settled by them, as by a pinned code, before anything else ([matching §15.1](./matching.md#151-keep--a-code-set-or-range-per-column)), so a caller need not drop a keep they cover. They are a range the rows lie in, not codes they are known to hold: a view with no rows may still report them. |
| `distinct_counts[4]` | Per column, a `DistinctCountHint` (`exact`, or an `upper_bound` only, as `rows`) of the distinct values the view's rows hold, when it is free to know. Known for `s` and `o` of a view whose match bound a predicate the store has counts of — every Dictionary-layout build, and a file that carries them ([file-format.md §3.2](file-format.md#32-the-predicate-counts)) — and of its windows, keeps, partitions and chained matches: the predicate's distinct subjects and objects, `exact` when `rows` is exact and counts every quad with the predicate, else an `upper_bound`, the lesser of those and of `rows`' bound. `None` for `p` and `g`, and for every column of any other view. |
| `selection` | `All`, one `Range`, explicit `Ids`, or a `PendingIndexRun` an index resolved but never materialized. A view whose filter or compare is pending, or whose keeps wait, reads as the rows it tests. |
| `served_component` | The index child that answered the match, if any (`index:posg`, …): every read of the view, and of its windows, keeps, partitions and chained matches, follows that child's order. A subject set kept of the view's whole run and located in the base is a view on the base, with none. |
| `pending_filter` | Whether every read runs a pushed-down file filter, or the view holds an in-memory compare not yet run (the equalities no prefix search or index answered, over more rows than one piece holds; the first read runs it and keeps its matches), or keeps wait on the view (keeps only a pass over its rows answers, and a served view's search or location of a set of at least 128 codes kept of its whole run, [§4](#4-narrowing-natively): a window or capped count runs them only as far as it reaches, any other read over every row first, once for the view and its clones). A filter a window has evaluated over every row, finding it cuts none, is not pending: its matches are counted exactly and read without running it again, and the view's selection reads as `Ids`. |
| `file_backed`, `generation` | Where the base lives, and the data's identity ([§5](#5-snapshots)). |

The bindings answer a probe's `rows` and `distinct_counts` in one call,
Python's `view_statistics` and Java's `viewStatistics`, each hint an
`upper_bound` and an `exact` or none: core's `probe_statistics`, the
statistics of the view `match_pattern`, `keep_many` and `window` chain for
the probe, so a keep only a pass over the rows answers waits on it as
above, and its window runs the waiting keeps only as far as it reaches.
Unlike `view_statistics()`, the call is not free: it builds the view, so
a keep that runs, or a window over a waiting keep or filter, costs about
what counting the view does.

`index_components()` lists the store's index children, each with its
component name, its `IndexType`, its sort order (`Posg`, `Ospg`, or none
for the reference pairs, whose rows are in `(val, rid)` order), and `rows: usize`, the
base's row count, since every index child holds one row per base quad. It returns a `Result`, and it classifies
a child by its implementation slug, leaving out one under a slug this
version does not know. On a view a match or a narrowing proved empty the
backends differ: in memory the view holds no children and lists none; on
file it lists the file's children, as every file view does.

`partitions(n)` cuts a view into at most `n` views over disjoint,
contiguous pieces of its rows, in the view's order: reading them in turn
reads the view. A served view is cut in its index's order into served
windows of about equal rows, each keeping the view's `sort_order`.
Any other view is cut in base order, each partition keeping the view's
order and applying the view's filter to its own rows only,
its size about equal *before* filtering. A view whose keeps wait is cut
once they have run over every row, once for the view and its clones. For
`n` = 1 the one partition is the view itself, its serve plan, pending
selection and waiting keeps included; a view
selecting no base row is its own one partition. Each partition is an ordinary view, so
an engine reads one per worker through its chunk streams.

## 4. Narrowing natively

Everything in [matching.md §15](./matching.md#15-narrowing-beyond-a-pattern)
is the engine's pushdown vocabulary: `keep`/`keep_many` (a code set, a range
or several ranges per column, a list planned together: settled first by the
view's bounds,
then run in column order, whatever order it is given in; each keep
searched or located through the store's sorted runs and
probes, else tested in one pass over the view's rows that waits for its
first read, so a `window` or capped count after it stops the pass where it
does, as it stops a served view's search, or location of subjects in the
base, of a set of at least 128 codes kept of its whole run, which waits the
same way, but for a search of consecutive codes, taken as the range they
fill), `window`/`size_capped`/`exists` (`LIMIT`, `OFFSET`, `ASK` without
reading past the answer), `count_many` (a batch of probes counted;
`run_probe`/`count_probe` for one), and the dictionary handle's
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
([§1](#1-rows-as-columns-without-arrow)); JS has no `filter_codes`, so a JS
engine decodes the codes a predicate leaves undecided and tests them itself.

Three kernels of `vortex_rdf_core::columns` turn the values of such a read into
the partials of a grouped aggregate. `group_ids(columns)` numbers the rows of one
or more key columns of codes by group, in first-seen order, and gives each
group's first row, where the key columns hold its key.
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
`f64`, where a selection costs the rows it keeps, since a rounded sum cannot be
taken back. These are partials: numeric promotion between a group's datatypes,
the division of an `AVG`, what an unbound or ill-typed operand does to its
group, and `DISTINCT` are the engine's.

A `MIN` or a `MAX` over a pattern's column needs no fold.
[`probe_code_bounds`](../core/src/store/query/batch.rs#L333)`(probe, column)`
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
[`probe_value_counts`](../core/src/store/query/batch.rs#L385)`(probe, column)`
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

The engine's rule of thumb: resolve the pattern with `match_pattern`, turn
term-level constraints into `keep`s (a `VALUES` block, the ranges a
predicate's `filter_ranges` passes or the codes its `filter_codes` does, a
namespace's `prefix_range`, a language tag's section off `sections`, a
datatype's, or its two for `xsd:date` and `xsd:dateTime`, without and with a
timezone), apply `window` for `LIMIT`/`OFFSET` (the keeps a pass answers wait
for it, and run only as far as its last row), and read the resulting view's
chunks ([§1](#1-rows-as-columns-without-arrow)), filtering only what is left.

An engine that already holds term codes, as a nested-loop join's
per-binding probe does, asks `count_probe` and `probe_codes` of a probe of
those codes (`Probe::from(CodePattern)`, windowed by `window(offset,
limit)`). When the bound codes are a
prefix of a sorted table's key order (the quad table's `(s, p, o, g)`, the
copy index's `index:posg` `(p, o, s, g)` or `index:ospg` `(o, s, p, g)`),
one located run answers the match's size and the window's code columns, with
no dictionary search, view or gather, in that table's order. With the
reference index, a bound `p` or `o` is a run of `index:ref-p` or
`index:ref-o` listing quad-table rows: the shorter one answers, in
quad-table order, and any other bound slot is checked at its rows. A bound
graph is checked on the reference child's own rows, where the child holds
each row's graph (`g`, in files written from this version on), a zone at a
time from those rows' zone maps and recorded graphs, as below; in files
written before, at the quad table's rows, whose own zones decide it there:
the rows in a zone holding none of the graph are dropped, those in a zone
holding only it taken unread, and only the rest read. A predicate or object
checked at the quad table's rows is read at each. A run whose only check is
its child's own graph answers at any length; one checked at the quad
table's rows answers up to 8,388,608 rows (`GAP_ROWS`). A window with a
limit reads a run checked at the quad table's rows a block at a time: first
the rows it reaches rounded up to a power of two, 64 at least, then four
times as many each block up to 4,096 rows, and twice as many after, so a
count capped at one row reads 64 rows of a run whose first rows match.
With a free predicate, a bound
subject's run of a subject-sorted quad table (below) is read instead unless
a shorter reference run answers in its place, so `s?o` reads the subject's
few rows rather than a common object's many, and a rare object's few rather
than a hub subject's many.
A probe that binds terms, alone or beside codes, takes the same run,
after one dictionary search per term, on a store whose rows are all in its
term dictionary; a term the dictionary lacks matches nothing. A keep that
admits one code alone (a set of that code, however often it names it, or
the range of it alone) on a subject, predicate or object the pattern leaves
free binds that slot to the code first, the first such keep on its column
if there are several, the keep dropped and any other on its column checked
as before, wherever the probe so bound reads its rows in the order the keep
keeps them: on a store without a copy index, and on one with a copy index
whose quad table is sorted by subject, a predicate there only beside a
bound subject or object (`? p ? ?` reads `index:posg`'s run, sorted by
object, where a keep on `p` of `? ? ? ?` keeps the quad table's rows in
their order). A graph is never bound so. Only a probe of a view that
selects every row binds (a store, or a view whose match on file left every
row to a filter), and only in the reads that answer a probe from a run:
`count_probe`, `count_many`, `probe_codes`, `probe_code_chunks`,
`probe_code_bounds`, `probe_value_counts`, and `probe_rows` and
`probe_row_chunks` on a store whose rows are all in its dictionary. `run_probe`
and `probe_statistics`, which build the probe's view, bind none. A probe's keeps
apply to its run: a keep on a slot the pattern binds keeps the run or none of
it, by the bound code; one on the slot the run is sorted by (the key after its
bound prefix: `o` of `s p ? ?`, `s` of `? p o ?` in `index:posg`) narrows the
run by binary search, a range, a set of one code or a set of consecutive codes
(the range it fills) wholly, and several ranges to their span, from the first
one's first code to the last one's end, tested on it; a range on `s` of another
run, over a quad table sorted by subject, which holds the range's rows as one
run of its own, is found there by two binary searches: a reference run, whose
row ids ascend, is cut by two more to the positions listing those rows, and a
copy index's run moves to them, checked against the pattern's bound slots at the
quad table's columns, where, at 6 rows of the run's test each and 512 more, they
cost less than that test (`RunToBase`) and the moved run answers as a planned
one does (past `GAP_ROWS` rows only where zones decide its checks), its rows
then in base order; a set or range on `p` or `o` that the run neither binds nor
is sorted by (`o` of a subject's run in the quad table or of a predicate's in
`index:ref-p`, `p` of an object's in `index:ospg` or `index:ref-o`) becomes the
rows its codes' runs list (a range whose codes cost more, its one slice: the
rows from the start of its low code's run to the start of its high code's) in
that slot's own index (a copy whose key leads with it, else its reference index;
an `index:ospg` run only over a quad table in global `(s, p, o, g)` order, its
own order then; a reference run cut to a subject range only within the range's
rows), merged by row id and checked against the pattern, where its codes (a
slice's two searches), at 64 rows of the test each (`LISTED_CODE_TEST_ROWS`),
and the rows they list, at 2 each (`LISTED_ROW_TEST_ROWS`), cost fewer rows than
the test reads: the whole run, or for a window as far as its last row, the
keep's rows taken as spread evenly over the run. A window that estimate leaves
to the test lists the rest of the run once its test has read more rows than the
listing costs, having searched the codes once it read more than their searches
cost (`relisting_pays`), or kept the slice it found as it passed the listing up,
so a set whose rows the run seldom holds costs a window about twice the cheaper
way at most, not a read of every row. Any other keep is tested on the run's rows
as they are read, after its checks, as far as the statistics (below) leave it
to: the column's whole bounds empty the run where no row can admit the keep and
drop the keep where every row does, and the zone maps of the table the rows are
read from (a sorted table's own, the quad table's at a reference or listed run's
row ids) class those rows' zones against it, as they class a check's. The
general match takes the probe instead, before any set or range is listed, where
it looks a keep's rows up for less than the run's test costs: a keep on the slot
the run is sorted by, or on the subject of a reference run that does not cut it
out (above), whose rows come in the quad table's order, which it searches (a set
code by code, a range by its bounds, several ranges by the bounds of each, two
searches a range), past 64 rows of the run a search (`SEARCHED_TEST_ROWS`), a
set of consecutive codes on the slot the run is sorted by not weighed where the
run's search applies it whole, as the range it fills; and a set of subjects,
which it locates in the subject-sorted quad table, past 64 rows a subject
(`LOCATED_TEST_ROWS`); on a copy index's run, only where it looks the keep up
rather than pass over the view (`cheaper_than_pass`), a pass costing more than
the run's test (a location's reads of its subjects' rows in every graph, which
the run cannot count, taken to fit). A copy index's run checked against a slot
past its prefix (below) weighs only the first keep it would test, in column
order: that match checks the slot only at the rows its lookups find
([matching.md §15](./matching.md#15-narrowing-beyond-a-pattern)), but a read of
every row takes the probe's keeps in column order, each when called, and a keep
only a pass answers, first, would check the slot at every row of its view before
any lookup (a window looks the keeps up first, and passes the others over the
rows they find). A set on the slot it is sorted by, subjects included, but for
one of consecutive codes the run's search applies whole, declines where that
match's searches, over a run whose rows it leaves pending, and its checks of the
rows they find cost less than the run's test of the rows the set spans: 2,048
rows of that test, 64 a code and 3 a row found (`copy_gap_declines`), and only
where those searches cost less than a pass over the view at 160 rows of it a
code; several ranges there, whose rows no count tells before they are searched,
are tested on their span. The rows found are the predicate's rows an object on
`index:posg`'s runs sorted by object; else the fewer rows either end code of the
set holds, a code, which overstates a set whose other codes hold far fewer rows
than its ends (the run then tests the span where that match costs less) and
understates one whose other codes hold far more (that match then checks the run
whole once the rows it finds are dense); else, with neither, every row of the
run, so the set never declines. A set of subjects on a run sorted by another
slot it weighs as a run with the slot free does, then, where that declines it
but not over every view (more than 64 subjects), reads the run's statistics and
declines only where locating the set also costs less than a pass over the run's
rows in the zones the check leaves to read (`left_rows`): every row of a zone it
passes whole or leaves mixed, none of one it rules out, of the rows the run
holds once its other keeps narrow it. The locations cost the same wherever those
rows lie, but the run's test reads no zone the statistics rule out. The general
match also takes the probe of a run longer than a checked run is read row by row
(2^23 rows, `GAP_ROWS`). Any other probe goes through the general match, a code
slot taken as its own resolution (no dictionary search). Which of the two
answers, and the order the general match reads its rows in, depend on the store
and the probe alone, never on its window, so every window of one probe comes in
the same order. A code past the dictionary, or one no quad holds at its
position, matches nothing.

A view of a pattern binding no subject takes a subject range the way a
probe of that pattern does, over a quad table sorted by subject: the
reference run its match left unread waits with the range, and a read cuts
it to the positions listing the range's rows; a copy index's whole run
that sorts the subject behind its key (`?p??` and `?p?g` on `index:posg`)
moves to the quad table's rows of the range where `RunToBase` says they
cost less than testing the range at the run's rows, decided when `keep`
is called and alike by each read. Either way the kept view is a view on
the quad table, in its order, and a `window` or capped count reads the
range's rows only to its last row. A count of every row counts the moved
run as a probe's count does, none of its rows gathered into a view, and
the view and its clones keep the count for later counts; a `window` past
the first row then reads the range's rows whole, once, for later windows
to cut. Where the run
does not move, the view's pass tests the range in the index's order. A keep on the column the copy
run is sorted by, kept with the range or after it, searches the run first,
and the pass tests the range at the rows it leaves, the run not moved.

Bound slots that are no such prefix, a bound slot after a free one
(`(? p o g)` on `index:posg`, `(s p ? g)` or `(s ? o ?)` on the quad table),
are the run of the table's longest bound prefix, its rows checked against
the slots past it, unless a reference run is strictly shorter. Those checks
are decided a zone at a time, by the checked columns' exact zone bounds (no
row holds a code outside them, every row holds one both equal) and, for the
graph, by the graphs each zone records. A zone where no row can hold the
checked code is
skipped, a zone where every row holds it is taken whole without reading
the column, and only the zones holding it among other codes are read. A
count takes such a zone's count from the graphs it records when the graph is
the one slot left in it, checked or, on a sorted table's run, kept, and the
zone lies whole within the run, counts it on the column's encoding otherwise
when one checked slot is left, reading no rows either way, and reads its
rows otherwise; a window finds
its first zone from those counts and reads from there. A graph column
records each zone's graphs with their rows up to 16 of them (files written
since the `vortexrdf 2026.11.0` edition); a zone of more, or a file written
before, keeps its bounds alone. In memory the zone maps are those kept
beside the base, of its quad columns, and beside each index component, of
its code columns, as on file; a check of a column without one (a string
column), or a keep on it, is made row by row. A run shorter than a zone
checks and tests its few rows
directly, as a join's probe of
a row or two is answered faster that way. A longer run asks the statistics
only when a read needs them: a first window of at most 4,096 rows, such as
a 64-row first page, is read from the run's first rows without them, and
asks them only once its walk has read 4,096 rows (on a run checked by row
id, which it reads in growing pieces, up to 6,784: 5,440 for that page),
going on from those rows,
zone by zone where the statistics class the run.
The general match, which no located run answers, uses the same statistics.
On file, a filter of code equalities takes the zones where every row holds
every code without evaluating itself, and prunes the rest by the zones'
bounds and recorded graphs. In memory, the residual compare asks the
columns' whole bounds first, then classes the zones it touches once:
it skips the zones that cannot hold its codes, takes the zones that hold
only them, and compares the rest; a count takes a mixed zone from its
recorded graphs or the column's encoding, and a window skips the zones
before it by their counts, then reads the rest in growing runs of zones.
A `keep`, on either backend, asks the view's own bounds, or else its
column's whole bounds, before anything else, which answer the empty view
where they hold none of its codes and the view as it is where they hold
only them (a list of keeps is settled whole before any keep runs); its pass over more rows than a
zone's then skips the zones holding none of its codes and takes, untested,
those holding only them.
`VORTEX_RDF_ZONES=0` (read once)
checks every row instead, and leaves the general match's zone pruning, and a
keep's, to the bounds, without the recorded graphs.
With `VORTEX_RDF_COUNTERS=1` the engine counters count a located run's
decisions, not the general match's or the residual compare's: the slots the
whole-column bounds settle (`zone_column`: a file's footer, an in-memory
base's zone maps), the zones settled none and all (`zone_none`,
`zone_all`), the mixed zones counted from their recorded graphs
(`zone_recorded`) or on their encoding (`zone_counted`) and the rows read to
check (`check_read`: a run's span at its first check, the rows kept so far at
each later one, and a reference run's rows at the quad table), each with its
rows.

A wide in-memory compare running alone spreads over the host's cores: the
residual's typed loop from half a million rows, its mask scan from two
million divided by its equalities (in whole morsels of 131,072 rows, two at
least), on at most eight threads, its caller's among them. A compare
starting while another runs stays on its caller's thread, and one already
spread hands it a helper's thread where it found every thread taken. With
`VORTEX_RDF_SPREAD=0` (read once) every compare stays on its caller's
thread.

`locate_codes(CodePattern, offset, limit)` is the located run alone: it
answers only a whole Dictionary store (no narrowing),
mapped from a file or held in memory, and returns `None` otherwise. Both
locate the same run, so a store answers a pattern with the same rows in the
same order however it was opened; in memory the run reads the base's and the
index components' probes, and builds without the `file-io` feature (wasm)
locate in memory as native ones do.

## 5. Snapshots

A `VortexRdfStore` value is a snapshot: views share an immutable base, and
every read of a view sees the same rows. A store never changes once built or
opened.

- `generation()` identifies the data behind a view. Views derived by
  `match_pattern`, `keep`, `window` and `partitions` keep it; a build and an
  open each take a new one from one process-wide counter, so two opens of one
  file have different generations. Views of one generation select from the
  same base rows and codes — the key for cached plans and statistics. A
  generation is never persisted.
- `DictReader::dictionary_id()` (and `DictSnapshot::dictionary_id`)
  identifies the code vocabulary. Every view of one store shares it; another
  build, or opening the file again, gives a new one. Equal ids promise equal
  codes; different ids promise nothing, so an engine that interns codes
  re-encodes its constants when the id changes.
- A store opened by [`from_file`](../core/src/store/persist/open/file.rs#L75)
  reads its memory-mapped file in place, and so does every view, partition
  and stream derived from it: the file must not be truncated or rewritten
  while any of them lives. Replacing it by a rename
  (as the file writers do) is fine on Unix, where the mapping
  keeps the old file; Windows refuses to rename over a mapped file.
  [`from_file_in_memory`](../core/src/store/persist/open/file.rs#L84) loads the
  file whole instead and never reads it again.

## 6. A store file through vortex's reader

[`vortex_session`](../core/src/lib.rs#L83) holds this crate's store layout,
encodings and write editions. vortex's own reader opens a store file through
it, and the file scans as the quad table: the root hands its dtype, row
count and scan to child 0
([file-format.md §3](./file-format.md#3-the-store-root-vortex-rdfstorev2)),
so a scan reads `{s, p, o, g}` in base row order, `UInt64` codes under the
Dictionary layout, which the
[`DictReader`](../core/src/store/layouts/dictionary/handles.rs#L336) decodes.
That is the file's base alone: a view's narrowing lives in the store, and
its rows come out through the streams of
[§1](#1-rows-as-columns-without-arrow). An engine on vortex's DataFusion
integration can register the file through vortex's own data source over it
(`VortexFile::data_source`); this repository tests the open and the scan
([`tests/mapping.rs`](../core/src/tests/mapping.rs)), not the integration.

## 7. Source map

| Concern | File |
|---|---|
| `Probe`, `count_probe`, `probe_statistics`, `probe_codes`, `probe_code_chunks`, `probe_code_bounds`, `probe_value_counts`, `probe_rows`, `probe_row_chunks`, `QuadRows` | [`core/src/store/query/batch.rs`](../core/src/store/query/batch.rs), [`batch/probe.rs`](../core/src/store/query/batch/probe.rs), [`batch/column_pass.rs`](../core/src/store/query/batch/column_pass.rs), [`located/aggregate.rs`](../core/src/store/query/located/aggregate.rs) |
| `locate_codes`, `CodePattern`, `LocatedCodes` | [`core/src/store/query/located/mod.rs`](../core/src/store/query/located/mod.rs) |
| `row_chunks`, `code_chunks`, `decode_row_chunk` | [`core/src/store/read/chunks.rs`](../core/src/store/read/chunks.rs) |
| `view_statistics`, `index_components`, `generation` | [`core/src/store/read/metadata.rs`](../core/src/store/read/metadata.rs) |
| `partitions` | [`core/src/store/query/partitions.rs`](../core/src/store/query/partitions.rs) |
| The scan driver of a file view's reads | [`core/src/store/scan/file_scans.rs`](../core/src/store/scan/file_scans.rs) |
| `RowSelection::split` | [`core/src/store/view/selection/rows.rs`](../core/src/store/view/selection/rows.rs) |
| `DictReader`, `DictSnapshot`, `dictionary_id`, `filter_codes`, `filter_ranges` (`FilterRanges`), `values_of_codes`, `values_of_range` (`CodeValues`) | [`core/src/store/layouts/dictionary/handles.rs`](../core/src/store/layouts/dictionary/handles.rs), [`verdicts.rs`](../core/src/store/layouts/dictionary/verdicts.rs), [`values/by_code.rs`](../core/src/store/layouts/dictionary/values/by_code.rs), [`term_dict.rs`](../core/src/store/layouts/dictionary/term_dict.rs), [`file_backed/mod.rs`](../core/src/store/layouts/dictionary/file_backed/mod.rs), [`file_backed/values.rs`](../core/src/store/layouts/dictionary/file_backed/values.rs) |
| `vortex_session` | [`core/src/lib.rs`](../core/src/lib.rs) |
| The interfaces' tests | [`core/src/tests/chunks.rs`](../core/src/tests/chunks.rs), [`metadata.rs`](../core/src/tests/metadata.rs), [`mapping.rs`](../core/src/tests/mapping.rs) |
