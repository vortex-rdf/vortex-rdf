# Vortex-RDF for Python
[![PyPI](https://img.shields.io/pypi/v/vortex-rdf.svg)](https://pypi.org/project/vortex-rdf/)

Python bindings for [Vortex-RDF](https://github.com/vortex-rdf/vortex-rdf), a columnar RDF store format built on Vortex. Stores are opened memory-mapped from `.vortex` files and queried in place, without loading the dataset into memory. The bindings are read-only, with no in-memory build: build `.vortex` files with `serialize_rdf` (file → file), then open and query them.

A separate [`vortex-rdflib`](https://pypi.org/project/vortex-rdflib/) package builds an rdflib integration on these bindings; see its own documentation.

## Install

```bash
pip install vortex-rdf
```

## Quick start

```python
from vortex_rdf import VortexRdfStore, serialize_rdf

serialize_rdf("data.nt", "data.vortex", layout="dictionary")   # RDF file -> .vortex file
store = VortexRdfStore("data.vortex")                            # lazy open; layout auto-detected
store.count_quads(p="<http://xmlns.com/foaf/0.1/name>")          # match count, no terms materialized
store.get_quads(p="<http://xmlns.com/foaf/0.1/name>")            # [(s, p, o, g), ...]
```

## Reading quads

Every read takes a pattern as the keyword arguments `s`, `p`, `o`, `g`; an omitted position is a wildcard. Terms cross the boundary as N-Triples strings (`<iri>`, `_:b0`, `"lit"@en`, `"3"^^<http://www.w3.org/2001/XMLSchema#integer>`); the graph of a quad in the default graph is the empty string, which is also how a pattern selects it. A position may instead be an int, the code of a term in the store's dictionary (`store.term_dict().encode(term)`), read as that term would be: a code past the dictionary matches nothing, as does `VortexRdfStore.ABSENT`, the code `encode` answers for a term the dictionary lacks, so its answer can be bound to a position as it is; an int outside 0 to 2\*\*64 - 1 raises `ValueError`, and a position of any other type (a `bool` included) raises `TypeError`. A malformed term or an invalid argument (an unknown format, layout or index name, an unknown predicate kind, a bad option, candidate codes out of order) raises `ValueError`, and a malformed pattern term's message names the position that held it (`Invalid input: pattern subject: invalid IRI "…": …`); an I/O failure raises the `OSError` subclass its kind names; anything else raises `VortexRdfError`: a store that does not read, or an operation the store refuses, such as `keep` or a code position on a non-Dictionary store.

```python
len(store)                                                   # number of quads
store.layout()                                               # "dictionary" | "default" | "typed-object"
store.indexes()                                              # e.g. ["secondary-by-reference"]
store.count_quads(p="<http://xmlns.com/foaf/0.1/name>")      # int
store.get_quads(p="<http://xmlns.com/foaf/0.1/name>")        # [(s, p, o, g), ...]
store.iter_quads(p="<http://xmlns.com/foaf/0.1/name>")       # iterator of (s, p, o, g), a chunk at a time
store.match_columns(p="<http://xmlns.com/foaf/0.1/name>")    # (subjects, predicates, objects, graphs)
store.match_column_chunks(p="<http://xmlns.com/foaf/0.1/name>", columns=("s", "o"))  # iterator of ([s, ...], [o, ...])
```

`get_quads` returns whole quads; `match_columns` returns the same rows transposed into four parallel columns, for callers that work a position at a time. Both, like `iter_quads` and `match_column_chunks`, take the narrowing of `match_codes` (`keep`, `limit` and `offset`, below). Both are served from the term-code columns whenever the store can (Dictionary layout) and from the matched quads otherwise; results are identical. On the code path a term that repeats down a column is usually one shared Python string: a small cache of recently decoded codes serves the repeats, and a code it has dropped is decoded again as an equal, separate string.

`iter_quads` yields `get_quads`' rows, in its order and spelling, from an iterator (`QuadIterator`) that reads the match `batch_rows` rows at a time (8,192 by default), holding about one chunk's terms: a Dictionary store's chunks are code columns decoded through its dictionary, any other store's rows decoded to terms. The call matches the pattern; a `__next__` that has used up its chunk reads the next with the GIL released, racing a `cancel=` token (below). Several threads may pull one iterator: they take turns, and each quad goes to one of them.

`match_column_chunks` is `match_columns` in chunks: an iterator (`ColumnChunks`) whose `__next__` reads the match's next chunk of at most `batch_rows` rows (8,192 by default) and returns them as a tuple of lists of N-Triples strings, one per name in `columns` (any of `"s"`, `"p"`, `"o"`, `"g"`, in the order given; all four by default), in `match_columns`' order and spelling. It reads the store as `iter_quads` does but builds no tuple per row, and a Dictionary store decodes only the named columns. A chunk's lists keep all of its strings until the chunk is let go, and a loop over the chunks holds one while it reads the next, where `iter_quads` lets each row's strings go as it yields the row: at the same `batch_rows` a read peaks up to about twice as high. A pull runs with the GIL released, racing a `cancel=` token (below); several threads may pull one iterator, and each chunk goes to one of them.

## Term codes (low-level)

For Dictionary-layout stores, `match_codes` returns the matched rows as four **zero-copy** `u64` term-code columns (`U64Column`) — `memoryview(col).cast("Q")` views the Rust memory directly — decodable through a `term_dict()` handle. A dictionary holds at most 2**31 - 1 terms; a code is a Python int from 0 to 2**64 - 1, and anything else is refused (`OverflowError` or `ValueError`), never narrowed:

```python
cols = store.match_codes(p="<http://xmlns.com/foaf/0.1/name>")  # (s, p, o, g) or None
dictionary = store.term_dict()                                    # TermDict or None
subjects = memoryview(cols[0]).cast("Q")
dictionary.decode(subjects[0])                       # N-Triples string for that code
dictionary.decode_many(cols[0])                      # bulk-decode a whole column
dictionary.encode("<http://xmlns.com/foaf/0.1/name>")  # its code, or VortexRdfStore.ABSENT
```

`decode_many` decodes a batch in one GIL-released call. A column straight from `match_codes` is shared, not copied. Other buffer-protocol inputs — `memoryview(col).cast("Q")`, an `array("Q", ...)`, a `uint64` or non-negative `int64` NumPy array — are read in a single bulk copy with no per-element int conversion; a raw-byte buffer whose length is a multiple of 8 (`memoryview(col)` itself, before the `cast`) is read as native-endian `u64`s; a buffer of any other items (a `cast("I")` view, a `uint32` array) raises `ValueError` rather than being read element by element. Any sequence of ints works too. `encode` is the inverse of `decode` and tolerant of spelling: an IRI with or without angle brackets, a literal with an explicit `xsd:string` type or an upper-case language tag, and the default graph as `""`, `default` or `[]` all resolve to the stored form's code (a malformed term raises `ValueError`). `encode_many` encodes a batch, in order: a resident dictionary answers up to 64 terms in place, with the GIL held, as `encode` answers one; a longer batch, and any batch on a file-backed dictionary, is encoded in one GIL-released call. Both `term_dict()` and `match_codes` return `None` when the code path does not apply (a non-Dictionary layout). A file store's dictionary is read from the mapped file on demand — `TermDict.file_backed` says so — with the same calls.

Consumers can join, count, and de-duplicate entirely in code space and decode each distinct term once, never materializing a term string for a row they discard. The handle and the columns carry the pieces a query layer pushes below a pattern:

```python
from vortex_rdf import TermPredicate

NAME = "<http://xmlns.com/foaf/0.1/name>"
d = store.term_dict()
lo, hi = d.prefix_range("<http://xmlns.com/foaf/0.1/")   # codes of one namespace: one range
literals = d.prefix_range('"')                            # codes of every literal

# A FILTER over the candidates a query produced: sorted, unique codes.
cols = store.match_codes(p=NAME)
codes = sorted(memoryview(cols[2].distinct()).cast("Q"))
passed, undecided = d.filter_codes("num_lt", "42", codes)
passed, undecided = d.filter_codes("regex", "^ali", codes, flags="i")
passed, undecided = d.filter_codes("contains", '"bob"', codes, case="lower", as_str=True)
# A range, ?x > 5 && ?x < 10, in one call that reads each candidate once.
passed, undecided = d.filter_codes_all([TermPredicate("num_gt", "5"), TermPredicate("num_lt", "10")], codes)

# The same FILTERs over the whole dictionary, as code ranges, with no candidates:
# keep the passed ranges, and test only the undecided codes the rows hold.
passed_ranges, undecided_ranges = d.filter_ranges("num_lt", "42")
n = store.count_quads(p=NAME, keep={"o": passed_ranges})
rows = store.match_codes(p=NAME, keep={"o": undecided_ranges})
to_test = sorted(memoryview(rows[2].distinct()).cast("Q"))
also_passed, left_to_you = d.filter_codes("num_lt", "42", to_test)

# Which codes are of which type, read without a term.
for section in d.sections():
    section.term_class, section.label, section.codes      # "numeric", "http://...#integer", (lo, hi)

# The values of codes, read without a term: a row a code, null where the code has no value in the column.
values = d.values_of_codes("int", cols[2])
values.to_list()                            # [None, 42, ...]
raw = memoryview(values).cast(values.format)              # zero-copy, 0 at a null row
is_set = values.validity                    # one byte a row, 1 where the row holds a value
for section in d.sections():
    if section.column is not None:
        d.values_of_range(section.column, section.valued)     # a whole section's values, in value order

# Narrow inside the store, before a row is gathered: a code set, a range or a list of ranges per position.
cols = store.match_codes(p=NAME, keep={"o": range(lo, hi)})
cols = store.match_codes(p=NAME, keep={"o": passed, "g": [0]}, limit=100, offset=20)
n = store.count_quads(p=NAME, keep={"o": passed}, limit=1)   # an existence test

# One column of a match, with no row read out: its least and greatest code, and its codes with their rows.
bounds = store.match_code_bounds(p=NAME, column="o")              # (least, greatest), or None for a match with no row
codes, counts = store.match_value_counts(p=NAME, column="o")      # two U64Columns, the codes ascending

# Many probes, answered in input order, at most `lookahead` in flight (and, iterated, `lookahead` answers waiting).
for answer in store.match_codes_many([(None, NAME, None, None), {"s": "<http://ex.org/bob>", "limit": 5}]):
    ...                                     # one probe's (s, p, o, g), or None
counts = store.count_quads_many([{"p": NAME, "keep": {"o": literals}}])

# A match of any size in chunks of at most batch_rows rows: in memory each is sliced or
# gathered when it is pulled, and a file scan reads a bounded window of splits ahead.
for subjects, objects in store.match_code_chunks(p=NAME, columns=("s", "o")):
    ...

# One token per query stops its long calls from any thread.
from vortex_rdf import CancelToken
token = CancelToken()
chunks = store.match_code_chunks(p=NAME, cancel=token)
n = store.count_quads(p=NAME, cancel=token)
token.cancel()                              # the next pull with it raises Cancelled

# Column kernels, order-preserving: first-seen distinct values, nested-loop joins.
s, p, o, g = cols
s.distinct(); o.value_counts()
left_idx, right_idx = o.join_indices(s)     # rows where o == s, as index pairs
o.take(left_idx)                            # gather a joined column
o.join_count(s)                             # the number of pairs, none built
s.run_starts(p, o)                          # one row of each run of equal (s, p, o): a union's distinct triples
o.join_indices(s, max_pairs=1_000_000)      # JoinTooLarge (.pairs is the count) rather than more pairs
groups = s.groups()                         # the join's right side, built once
x, z = groups.gather(o, [s], [o])           # rows where o == s: the left s, the right o, no index pairs
for start in range(0, len(o), 65536):       # a large join, one zero-copy left slice at a time
    left_idx, right_idx = groups.join(o.slice(start, min(start + 65536, len(o))))

# The partials of a grouped aggregate: SELECT ?s (SUM(?o) AS ?sum) (MIN(?o) AS ?min) ... GROUP BY ?s
from vortex_rdf import fold_by_group, sum_selections
ids, first_rows = s.group_ids()             # the group of each row; s.group_ids(g) groups by (s, g)
keys = s.take(first_rows)                   # each group's key
values = d.values_of_codes("int", o)
fold = fold_by_group(values, ids, len(first_rows))
fold.counts, fold.nulls, fold.least, fold.greatest         # a U64Column each, a row a group
fold.sums.to_list(), fold.overflowed        # [42, ...], and one byte a group, 1 where the sum does not fit
# Sums over lists of rows, which may overlap, or over every row but each list.
all_but_first = sum_selections(values, first_rows, range(len(first_rows) + 1), all_but=True)
```

`filter_codes(kind, arg, codes, *, flags="", case=None, as_str=False)` evaluates a FILTER predicate over the candidate `codes` (sorted and unique, else `ValueError`) and answers `(passed, undecided)`, both subsets of `codes`; a candidate in neither fails, and the undecided ones are left to the caller's own evaluator. No verdict is memoized. Kinds: `is_literal`, `is_iri`, `is_blank`; `datatype <iri>`, `lang <tag>`, `lang_matches <range>`; `num_lt`/`num_le`/`num_gt`/`num_ge`/`num_eq`/`num_ne <number>` (SPARQL 1.1: a value comparison after XPath's numeric type promotion, an `xsd:float` being single precision; ordering a literal without a numeric value, or testing it with `=`, fails, and `!=` leaves it undecided; a value an engine may hold apart from the spec, such as one outside its integer type's range, an integer past 64 bits or `NaN`, is undecided; a non-literal fails the orderings and `=`, passes `!=`); `date_lt`/`date_le`/`date_gt`/`date_ge`/`date_eq`/`date_ne` and `datetime_lt`/`datetime_le`/`datetime_gt`/`datetime_ge`/`datetime_eq`/`datetime_ne`, of an N-Triples literal of the datatype or its bare lexical form (two values that both have a timezone compare as instants, a date by its first moment, and two that both have none in local time; where only one has a timezone, every operator is undecided; a value the dictionary does not hold (a dateTime finer than a microsecond, a date or dateTime out of the stored range) is undecided, and a constant out of that range leaves every value undecided; a dateTime constant between two microseconds, as an engine's `NOW()` can be, leaves a term at either decided only where both give one verdict; ordering a literal of another datatype, a date against a dateTime included, or one whose form its datatype does not allow fails, and so does `=`, while `!=` leaves both undecided; an `xsd:dateTimeStamp` is undecided against a dateTime; a non-literal fails the orderings and `=`, passes `!=`); and the string kinds `str_prefix <p>`, `contains`/`strstarts`/`strends <constant's N-Triples spelling>`, `regex <pattern>` with `flags`. String kinds follow rdflib 7.6: the text is a string literal's lexical form (with `as_str=True`, SPARQL `STR()`: an IRI's string or a literal's lexical form; a blank node, or a literal whose datatype rdflib normalizes, is undecided), `case="lower"|"upper"` wraps that text (Python's `str.lower()`/`str.upper()`, decided on ASCII text only), a language-tagged constant needs the same tag on the text, and `regex` decides only patterns from an allow-listed subset that agrees with Python's `re`; the stub's docstring has the exact rules.

`filter_codes_all(predicates, codes)` is the conjunction of several predicates on one variable, such as the two bounds of a range: each `TermPredicate(kind, arg, *, flags="", case=None, as_str=False)` is built and checked as `filter_codes` takes its arguments (the same `ValueError`) and keeps them, readable as its `kind`, `arg`, `flags`, `case` and `as_str`; the call answers as `filter_codes` would for their SPARQL `&&`: a candidate every predicate passes passes, one a predicate fails fails, the rest are undecided. It reads each candidate once for all the predicates, where a `filter_codes` call per predicate reads the candidates each one passes again.

`filter_ranges(kind, arg, *, flags="", case=None, as_str=False)` and `filter_ranges_all(predicates)` decide the same predicates for the whole dictionary with no candidate list, from the order of its codes: `(passed, undecided)`, two ascending lists of half-open code ranges `(lo, hi)`. Every code of a passed range passes and every code in neither list fails, so `passed` goes into `keep` as it is, an empty list keeping nothing. An undecided code is one whose term or value has to be read, or that a full SPARQL engine must judge: test the undecided codes your rows hold with `filter_codes`, and those it leaves undecided with your own evaluator.

`sections()` answers the dictionary's `TypeSections`: its codes ordered by type, a `TypeSection` per term class and language tag or datatype, each with its `index`, `term_class`, `label` (the tag or the datatype IRI), `codes`, the `valued` part of them in value order and the `tail` of terms without a value, the value `column` and `columns` they fill, and `has_long_fractions`. It is sized and iterable, and finds a section by code (`section_of_code`), by class and label (`find`), by class (`sections_of_class`) and by language range (`lang_range`, which answers `(passed, undecided)` as `langMatches` does). It is held in memory under either residency, so no lookup reads the file.

`values_of_codes(column, codes)` and `values_of_range(column, codes)` read a value column by code with no term decoded, GIL released: a `CodeValues` with a row per code, in the order of the list (which may repeat and need not ascend) or ascending over a range (a `range` with step 1 or a 2-tuple `(lo, hi)`). An unknown column, a code outside the dictionary or a reversed range raises `ValueError`. A row is null where the code has no value in the column. `memoryview(v).cast(v.format)` views the raw values without a copy, 0 or `False` at a null row, and `v.validity` is one byte a row, 1 where the row holds a value; `v.to_list()` gives Python objects, `None` at a null row. With NumPy, `numpy.frombuffer(v, dtype)` with the dtype below is the same view, and `numpy.frombuffer(v.validity, "?")` its mask. The view keeps the values alive after the `CodeValues` and the store are gone.

| Column | `format` | NumPy dtype | Value |
|---|---|---|---|
| `boolean` | `?` | `bool` | the truth value |
| `int` | `q` | `int64` | the integer |
| `decimal` | `q`, two items a row | `int64`, two items a row | a signed 128-bit whole number of 10^-`v.scale`, in the host's byte order (the low word first on a little-endian host); `to_list()` gives exact `decimal.Decimal`s, and `v.precision` is the most digits one has |
| `float` | `f` | `float32` | the number |
| `double`, `number` | `d` | `float64` | the number; `number` is the one another datatype's text spells |
| `datetime` | `q` | `int64` | microseconds from 1970, in UTC where the dateTime has a timezone, else in local time |
| `date` | `i` | `int32` | days from 1970, the day as written |
| `tz_offset` | `h` | `int16` | the timezone, in minutes east of UTC |

`U64Column.group_ids(*others)` numbers the rows of one or more key columns by group, as first seen, and `fold_by_group(values, group_ids, groups, *, validity=None)` folds a value a row into the partials of each group, a `GroupFold`: `counts` and `nulls`, `least` and `greatest`, `sums` and `overflowed`. They are partials: promoting one datatype to another, dividing an `AVG` and what an unbound operand does to its group stay with the caller. `values` is a `CodeValues`, whose own validity applies, or a buffer of the formats above or of `l` (an `array`, a NumPy array, a cast `memoryview`), with a `validity` of one byte a row, 0 at a null, if some rows hold no value; a `CodeValues` is passed itself, as its uncast view raises `ValueError`. A decimal is folded only as its `CodeValues`: a cast view of one is its 64-bit words, which a fold would take for integers. A row is null where its validity is 0 or its value is NaN, and counts in `nulls` alone. `least` and `greatest` are rows, the first of equal values, so `o.take` of them gives the codes of a `MIN` and a `MAX`; a group with no value has `2**64 - 1` in both, which `take` refuses, so leave out the groups whose count is 0 first. `sums` is a `ValueSums`, or `None` for booleans and for integers of 2 or 4 bytes: a view as `CodeValues` is one, `memoryview(sums).cast(sums.format)`, with a decimal's `scale` and `to_list()`. A float sum adds in row order in the values' own type; an integer sum wraps, and `overflowed` is 1 where the exact sum does not fit, so sum that group again in Python's integers. `sum_selections(values, rows, offsets, *, all_but=False, validity=None)` answers the counts, nulls and sums, by the same rules, of selections of rows: selection `i` is the rows `rows[offsets[i]:offsets[i + 1]]`, or with `all_but` every row but those, which then strictly ascend (each listed row is above the one before it). A float sum of a selection adds its rows in the order they are listed, so in row order only with `all_but`. With NumPy, `numpy.frombuffer(fold.counts, "uint64")` views a column of partials, `numpy.frombuffer(sums, sums.format)` the sums and `numpy.frombuffer(fold.overflowed, "?")` the flags. What does not fit together (lengths that differ, a group id not below `groups`, a row the values do not have) raises `ValueError`.

`keep` takes a dict from position (`"s"`, `"p"`, `"o"`, `"g"` or 0–3) to a code set, a code range or a list of code ranges. A set is a `U64Column`, a u64 buffer or a list of ints. A range is a `range` with step 1 (a stepped `range` raises `ValueError`) or a 2-tuple `(lo, hi)`, the half-open codes `lo <= code < hi`. A 2-tuple is always a range, so a set of codes is passed as a list or a `U64Column`, never as `tuple(codes)`. A list of ranges, such as `filter_ranges` answers, may hold them in any order and overlapping; a list holds codes or ranges, not both (`ValueError`). `limit`/`offset` window the rows (`count_quads` counts the same window): a window that cuts rows takes them in the match's order (a `secondary-by-copy` index's for a pattern it serves, else base order, as for a set of subjects kept of such a pattern that the store locates in its base), and a filtered file scan stops at the first block that fills it, while a `limit` that cannot cut a row (no `offset`, and at least the match's row count, or a bound on it, known without reading its rows: an index-served file match of unknown width reads its rows once to know it) returns the match's rows in the order the call without a limit returns. With no `offset`, a `limit` that a filtered file match's rows turn out to fall short of returns the match as it is too, read from the window's evaluation of the filter, which a match whose reads evaluate the filter before reading a row makes even when its bound fits the limit. A probe of the `*_many` calls is an `(s, p, o, g)` tuple or a dict with keys `s`, `p`, `o`, `g`, `keep`, `limit`, `offset`; every probe is parsed before any is evaluated.

`match_codes_many` returns an iterator whose probes start with the call and keep running between pulls, at most `lookahead` of them in flight (by default twice the CPU count, and at least 64; pass a smaller one for heavy scan probes) and at most `lookahead` answers waiting to be pulled; dropping it aborts the probes still running. `match_code_chunks` takes the narrowing of `match_codes`, plus `columns` (any of `"s"`, `"p"`, `"o"`, `"g"`, in the order the chunks hold them) and `batch_rows` (8,192 by default): in memory each chunk is sliced or gathered when it is pulled, and on file a view whose rows are one run of base rows reads each chunk through the chunk probes when it is pulled, and a scan reads a bounded window of splits ahead of the pulls ([docs/interfaces.md §1](https://github.com/vortex-rdf/vortex-rdf/blob/main/docs/interfaces.md#1-rows-as-columns-without-arrow)); chunks cut off one read share its buffers, so a column held keeps them all: `U64Column(memoryview(col))` copies one to keep it on its own. A `CancelToken` passed as `cancel=` to `match_codes`, `count_quads`, the `*_many` calls, `match_code_chunks`, `iter_quads`, `match_column_chunks`, `view_statistics`, `match_code_bounds` or `match_value_counts` stops them from any thread: a call or pull waiting when it is cancelled stops at its next wait for data (on file, the next split boundary or block of 65,536 rows) and raises `Cancelled`, a `VortexRdfError`, as does every later call or pull given the token, while a result already complete is returned (`iter_quads` and `match_column_chunks` read a chunk's terms within the raced pull but build its Python strings unraced, so a cancel then is raised by the next pull); without a token the calls run unraced on the calling thread. A cancel of `match_code_bounds` or `match_value_counts` lands before the call, while the call waits for data, or, on file, between blocks of 65,536 matching rows of a pass, or of the codes whose searches cost as much (the value counts alone search); on a store in memory the read runs in one step, so a cancel stops it only before it starts. `join_count` counts a join's pairs without building them, and `join_indices(other, max_pairs=n)` raises `JoinTooLarge` (`.pairs` is the pair count) before building more than `n`. `groups()` builds a column's side of a join once; `CodeGroups.join` of consecutive `slice`s of the other column, each offset by its start, concatenates to the one-shot `join_indices`, and `CodeGroups.gather` returns the joined columns themselves, filled as the pairs are found, with no index pairs written in between.

## View statistics

`view_statistics` takes a pattern and its narrowing as `count_quads` does and answers what the store promises about that view before reading it, for a planner that orders joins or sizes its tables: a `ViewStatistics` whose `rows` is a `CountHint` of the view's rows and whose `distinct_counts` holds one per position, in `(s, p, o, g)` order, of the distinct terms the rows hold there, or `None` where the store knows nothing without reading. A `CountHint` is an `upper_bound` and, where the count is known, an `exact` equal to it (else `None`). Both are immutable and compare and hash by value.

```python
stats = store.view_statistics(p="<http://xmlns.com/foaf/0.1/name>")
stats.rows                                  # CountHint(exact=..., upper_bound=...): the quads with that predicate
s, p, o, g = stats.distinct_counts          # hints of its distinct subjects and objects; p and g are None
store.view_statistics(p="<http://xmlns.com/foaf/0.1/name>", limit=10).rows.upper_bound  # at most 10
```

The view is the one `count_quads` counts, built as Rust chains `match_pattern`, `keep_many` and `window` (core's `probe_statistics`): its terms are looked up, and each `keep` runs or waits as Rust's `keep` decides. One that waits, such as a keep only a scan over the rows answers, leaves the rows before it as the bound of the count, as a filter still to test them does; a `limit` or `offset` window runs waiting keeps and filters only as far as its last row, and counts the rows it keeps. Building the view is that chain's work, so a keep that runs, or a window over a keep or filter that waits, costs about what `count_quads` does for the same view. A view whose pattern binds a predicate, on a Dictionary store with predicate counts (every one this version builds, and a file that carries them: [file format §3.2](https://github.com/vortex-rdf/vortex-rdf/blob/main/docs/file-format.md#32-the-predicate-counts)), holds the hints of its subjects and objects: exact while its row count is exact and is every quad with that predicate (a predicate a `secondary-by-copy` index serves as one run, say), otherwise bounds, the lesser of the predicate's counts and the view's row bound, so a pattern binding the predicate alone has the predicate's own counts as its bounds even where `rows.exact` is `None`. No other view and no other position has one ([docs/interfaces.md §3](https://github.com/vortex-rdf/vortex-rdf/blob/main/docs/interfaces.md#3-what-a-view-promises-before-it-is-read)). A `cancel=` token races the call as it does `count_quads`'.

## Build options

```python
serialize_rdf(input_path, output_path, *, format=None, layout="dictionary", indexes=[])
```

`serialize_rdf` writes beside `output_path` and renames the finished file into place, so a build that fails (a parse error halfway through the input, say) leaves no partial file and an existing store untouched. A store file the process cannot write (a read-only file) is never replaced: `serialize_rdf` raises `PermissionError`. On Linux and macOS rebuilding a path that an open `VortexRdfStore` has mapped is safe: the open store keeps reading the file it mapped. On Windows the rename is refused while a store has the file mapped, so the rebuild fails with an `OSError` until that store, and every `TermDict` and `U64Column` taken from it, is dropped. Every option after the two paths is keyword-only. `format` is an RDF format name (`"ntriples"`, `"nquads"`, `"turtle"`, `"trig"`, `"n3"`, `"rdfxml"`, `"jsonld"`, or the short aliases `nt`, `nq`, `ttl`, `rdf`, `xml`), detected from the input file extension when omitted. Opening auto-detects the layout and indexes — `VortexRdfStore` takes no layout argument; `store.layout()` and `store.indexes()` report the same names.

**`layout`** — how terms are encoded into columns. `"dictionary"` is the default in every vortex-rdf frontend (Python, JS and the CLI):

| Value | Notes |
| --- | --- |
| `"dictionary"` (default) | Terms replaced by codes into a term dictionary sorted by type and then by value. Most compact and fastest to query; backs `match_codes`/`term_dict` |
| `"default"` | All four terms as N-Triples strings |
| `"typed-object"` | Object split into kind/value/datatype/language columns |

**`indexes`** — secondary access paths, each costing extra space:

| Value | Notes |
| --- | --- |
| `"secondary-by-reference"` | Sorted predicate/object columns plus row-id back-references, so predicate-only and object-only patterns use a binary search instead of a full scan |
| `"secondary-by-copy"` | Two complete extra copies of the quad columns — one sorted by `(p, o, s, g)`, one by `(o, s, p, g)` — giving predicate- and object-bound patterns (including predicate+object prefix lookups) the same sorted access path subjects have |

## Bytes & files

A file store is **memory-mapped**: opening reads only the footer (and, under the Dictionary layout, the dictionary's window bounds), and every query reads the pages it touches straight from the file. What stays in RAM is the operating system's page cache, which shows up as file-backed RSS (`RssFile`) and is reclaimable, plus at most 4 MiB of rebuilt dictionary windows per memory-mapped store, which every `VortexRdfStore(path)` is — the process's own (anonymous) memory stays small whatever the store's size. The mapping lives as long as the store, or any `TermDict` or `U64Column` taken from it, does. Never truncate or rewrite a store file in place while it is open (`serialize_rdf` replaces it by rename instead); network filesystems are not supported. `VortexRdfStore(path, in_memory=True)` loads the whole store into memory instead, so each subsequent match skips the file. On Linux with glibc, importing the module raises the allocator's trim threshold, top pad and mmap threshold (64 MiB, 16 MiB, 32 MiB), so the buffers one large read frees are kept for the next instead of being returned to the kernel and faulted in again; set `GLIBC_TUNABLES` or any `MALLOC_*_` variable and your own settings stand.

Stores also round-trip through bytes: `store.to_bytes()` serializes to the native container (the same exchange format as the `.vortex` file, the CLI and the JS bindings), and `VortexRdfStore.from_bytes(data)` opens such a buffer — `bytes` or `bytearray` — as a fully in-memory store. `from_bytes` trusts its input as any `.vortex` reader does: it takes stored terms as UTF-8 and their offsets as written, unchecked, so open only bytes a trusted writer produced ([file format §10](https://github.com/vortex-rdf/vortex-rdf/blob/main/docs/file-format.md#10-what-a-file-must-satisfy)).

The bindings start their worker threads on first use. A process that forks after calling into them (opening a store, `serialize_rdf`) leaves the child without them, and batch calls in the child hang. Call into the bindings only after forking, or use the `spawn` or `forkserver` start method.

## Development

Managed with [uv](https://docs.astral.sh/uv/); maturin runs under the hood as the build backend:

```bash
cd python
uv sync                      # creates .venv, builds + installs the extension
uv run pytest tests          # run the test suite
uv run maturin develop --uv  # fast rebuild while iterating on Rust code
```

Rust source changes are picked up by `uv sync` automatically (see `[tool.uv] cache-keys` in pyproject.toml). Without uv: `python -m venv .venv && pip install maturin pytest "rdflib>=7.6,<8" "pyoxigraph>=0.5,<0.6" && maturin develop && pytest tests` (rdflib and pyoxigraph are the oracles of `tests/test_filter_codes_differential.py`).

Benchmarks live in [bench/](https://github.com/vortex-rdf/vortex-rdf/blob/main/python/bench/README.md).

## License

MIT
