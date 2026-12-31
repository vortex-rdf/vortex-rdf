# Vortex-RDF for Python
[![PyPI](https://img.shields.io/pypi/v/vortex-rdf.svg)](https://pypi.org/project/vortex-rdf/)

Convert RDF files to [Vortex-RDF](../README.md) stores and query them without loading the whole dataset into memory. `VortexRdfStore.from_rdf` builds a store in memory from RDF already in memory, with no file. An open store is read-only: to change a dataset, build its store anew.

To run SPARQL queries through rdflib, use [`vortex-rdflib`](https://pypi.org/project/vortex-rdflib/), a separate package built on these bindings.

### Contents

- [Install](#install)
- [Quick start](#quick-start)
- [Reading quads](#reading-quads)
- [Building a store](#building-a-store)
- [Files and memory](#files-and-memory)
- [Term codes](#term-codes-low-level)
- [View statistics](#view-statistics)
- [Cancelling](#cancelling-a-call)
- [Development](#development)

## Install

```bash
pip install vortex-rdf
```

You need Python 3.11 or later.

## Quick start

Save this small dataset as `people.ttl`. All the examples on this page use it.

```turtle
@prefix ex:   <http://ex.org/> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .

ex:alice foaf:name "Alice" ; 
   foaf:age 42 ; 
   foaf:knows ex:bob .

ex:bob foaf:name "Bob" ;   
   foaf:age 25 .
```

Convert it to a store file, then open that file and query it:

```python
from vortex_rdf import VortexRdfStore, serialize_rdf

serialize_rdf("people.ttl", "people.vortex")
store = VortexRdfStore("people.vortex")

NAME = "<http://xmlns.com/foaf/0.1/name>"
for s, p, o, g in store.iter_quads(p=NAME):
    print(s, o)

# <http://ex.org/alice> "Alice"
# <http://ex.org/bob> "Bob"
```

This page covers the main features. For the exact rules of a method, read its docstring in your editor or run `help(VortexRdfStore)`.

## Reading quads

A pattern has four positions: `s` (subject), `p` (predicate), `o` (object) and `g` (graph). Give the ones you know. The others match anything.

| To match | Write |
| --- | --- |
| an IRI | `"<http://ex.org/alice>"` |
| a blank node | `"_:b0"` |
| a plain literal | `'"Alice"'` |
| a literal with a language | `'"Alice"@en'` |
| a literal with a datatype | `'"42"^^<http://www.w3.org/2001/XMLSchema#integer>'` |
| the default graph | `""` |

Pick the method that returns what you need:

| Method | Returns |
| --- | --- |
| `count_quads` | the number of matches |
| `get_quads` | a list of `(s, p, o, g)` tuples |
| `iter_quads` | an iterator over the same tuples |
| `match_columns` | four lists: subjects, predicates, objects and graphs |
| `match_column_chunks` | an iterator over shorter lists, for the columns you choose |

All of them accept `limit` and `offset`:

```python
store.count_quads(p=NAME)                      # 2
store.count_quads(p=NAME, limit=1) > 0         # True: there is at least one match
store.get_quads(p=NAME, offset=1, limit=10)    # skip one match, then take up to 10

for subjects, names in store.match_column_chunks(p=NAME, columns=("s", "o")):
    print(subjects, names)

# ['<http://ex.org/alice>', '<http://ex.org/bob>'] ['"Alice"', '"Bob"']
```

For large results, use one of the two iterators. They read up to 8,192 rows at a time, which you can change with `batch_rows`.

A store can also describe itself:

```python
len(store)         # 5
store.layout()     # 'dictionary'
store.indexes()    # []
```

When something goes wrong:

| Exception | Cause |
| --- | --- |
| `ValueError` | a malformed term, or an unknown format, layout or index |
| `TypeError` | a pattern value that is not a string, a term code or `None` |
| `OSError` | a file that can't be opened, read or written |
| `VortexRdfError` | RDF that doesn't parse, a file that isn't a store, or a call this store can't answer |

## Building a store

`serialize_rdf` takes three options:

```python
serialize_rdf(
    "people.ttl",
    "people.vortex",
    format="turtle",
    layout="dictionary",
    indexes=["secondary-by-copy"],
)
```

| Option | What it sets | Default |
| --- | --- | --- |
| `format` | `ntriples`, `nquads`, `turtle`, `trig`, `n3`, `rdfxml` or `jsonld` | taken from the file extension |
| `layout` | how terms are stored | `dictionary` |
| `indexes` | extra data that speeds up certain types of lookups | none |

### Layouts

| Layout | How terms are stored |
| --- | --- |
| `dictionary` | Each distinct term is stored once, and quads refer to it by number. The most compact and the fastest to query. |
| `default` | Every quad holds its terms as text. |
| `typed-object` | Like `default`, but with the object split into kind, value, datatype and language. |

### Indexes

Quads are sorted by subject, so finding a subject is always fast. Add an index if you often search by predicate or object alone:

| Index | What it adds |
| --- | --- |
| `secondary-by-reference` | Sorted lists of predicates and objects that point to their quads. |
| `secondary-by-copy` | Two more copies of the quads, sorted by predicate and by object. Usually faster to read, but larger. |

You choose these only once: a store file remembers its layout and indexes.

### Rebuilding

`serialize_rdf` replaces an existing file only after the new one is complete:

| If | Then |
| --- | --- |
| the build fails | the old file stays as it was |
| the old file is open on Linux or macOS | the open store keeps reading the old data |
| the old file is open on Windows | you get an `OSError`: first release the store, its dictionary and its columns |
| the old file is read-only | you get a `PermissionError` |

### Building in memory

```python
VortexRdfStore.from_rdf(data, format, *, layout="dictionary", indexes=[])   # RDF in memory -> open store
```

`from_rdf` builds an open store from an RDF document already in memory, the answer to a `CONSTRUCT` query or a test's data say, with no file in between. It answers as the file `serialize_rdf` writes of the same document does once `VortexRdfStore(path, in_memory=True)` has loaded it, but for the labels of blank nodes the document leaves unnamed (Turtle's `[]`), which every parse draws anew:

```python
store = VortexRdfStore.from_rdf(response.content, "turtle")                 # UTF-8 bytes, or a str
store = VortexRdfStore.from_rdf(graph.serialize(format="nt"), "ntriples")   # an rdflib graph
```

`data` is a `str`, `bytes` or a `bytearray`, and `format` is required. Python keeps a `str` that is not all ASCII a second time, as UTF-8, once it is read: give the bytes where you have them. To keep the store, write `store.to_bytes()` to a file: that is its `.vortex` file.

### Input, memory and disk

Build only from documents you trust, with either call: a few kilobytes of JSON-LD or RDF/XML made for it can end the process. A document's IRIs must be absolute, or relative to a base the document names itself; [docs/serialization.md §3.1](../docs/serialization.md#31-what-a-document-must-be) has what else it must be.

Both calls keep a build's memory within a budget of 1 GiB, or of what the environment variable `VORTEX_RDF_BUILD_MEMORY` sets (`512M`, say); a JSON-LD document that is one object, rather than an array of nodes, comes on top of it ([§6.1](../docs/serialization.md#61-the-memory-budget)). A build of more than 1,048,576 quads, or of more terms than the budget holds, sorts them on disk, in files gone when the call ends: beside `output_path` for `serialize_rdf`, in the system's temporary directory for `from_rdf`, or in the directory `VORTEX_RDF_SPILL_DIR` names. A Ctrl-C during either call is raised only once the build is done.

The budget does not bound the store `from_rdf` leaves. A `"default"` or `"typed-object"` one holds its terms uncompressed, which reads faster and takes many times the memory of the same store loaded from its file; `VortexRdfStore.from_bytes(store.to_bytes())` gives that smaller one.

## Files and memory

```python
VortexRdfStore("people.vortex")                    # reads from the file when needed
VortexRdfStore("people.vortex", in_memory=True)    # loads the whole file first

data = store.to_bytes()                            # the same content as a .vortex file
VortexRdfStore.from_bytes(data)                    # a store in memory
```

- **Never edit a file while it is open.** Replace it with a new one, as `serialize_rdf` does.
- **Only open data you trust.** The content of a file or of bytes is [not fully checked](../docs/file-format.md#10-what-a-file-must-satisfy).
- **Use a local disk.** For a file on a network drive, set `in_memory=True`.
- **Avoid forking.** A process forked after the first call into this module can hang. With `multiprocessing`, use the `spawn` or `forkserver` start method.
- **Linux memory settings.** Importing the module sets some [glibc allocator defaults](../docs/matching.md#memory-on-linux-with-glibc), unless you already set `GLIBC_TUNABLES` or a `MALLOC_*_` variable.

## Term codes (low-level)

You don't need this section to read quads. It is for query engines and other programs that work through many matches.

A `dictionary` store gives each distinct term a number, its **code**. Its quads hold only codes. This is what `people.vortex` looks like inside:

```text
Dictionary            Quads (s p o g)

0  default graph      5 7 4 0    ex:alice  foaf:age    42
1  "Alice"            5 8 6 0    ex:alice  foaf:knows  ex:bob
2  "Bob"              5 9 1 0    ex:alice  foaf:name   "Alice"
3  25                 6 7 3 0    ex:bob    foaf:age    25
4  42                 6 9 2 0    ex:bob    foaf:name   "Bob"
5  ex:alice
6  ex:bob
7  foaf:age
8  foaf:knows
9  foaf:name
```

Numbers are faster to compare than text. You can match, filter and join with codes, and decode only the terms you need at the end.

- Codes are sorted by the type of the term, then by its value. That is why 25 comes before 42.
- A code only has a meaning in its own store.
- The other layouts have no codes: `term_dict()` and `match_codes()` return `None`.

### Matching with codes

```python
KNOWS = "<http://xmlns.com/foaf/0.1/knows>"

terms = store.term_dict()
knows = terms.encode(KNOWS)                # 8
terms.decode(knows)                        # '<http://xmlns.com/foaf/0.1/knows>'

s, p, o, g = store.match_codes(p=knows)    # one column of codes per position
terms.decode_many(o)                       # ['<http://ex.org/bob>']
```

- Patterns accept a code wherever they accept a term.
- A term that isn't in the store gets the code `VortexRdfStore.ABSENT`, which matches nothing.
- To read a column as integers without copying it, use `memoryview(o).cast("Q")` or `numpy.frombuffer(o, dtype="uint64")`.
- For large results, `match_code_chunks` returns the same columns in chunks.

### Narrowing a match with `keep`

`keep` lists the codes you accept in a position. Use it to let the result of one match narrow the next:

```python
# Alice's friends, then the names of those friends
friends = store.match_codes(s="<http://ex.org/alice>", p=KNOWS)[2]
store.get_quads(p=NAME, keep={"s": friends})

# [('<http://ex.org/bob>', '<http://xmlns.com/foaf/0.1/name>', '"Bob"', '')]
```

| Value | Accepts |
| --- | --- |
| a column, or a list such as `[5, 6]` | exactly these codes |
| `range(5, 7)` or `(5, 7)` | the codes from 5 up to, but not including, 7 |
| `[(1, 3), (5, 7)]` | the codes in any of these ranges, such as [`filter_ranges`](#filters-over-code-ranges) answers |

A pair in parentheses is always a range, so write a set of two codes as a list. A list of ranges may hold them in any order and overlapping; a list holds codes or ranges, not both (`ValueError`). `terms.prefix_range("<http://ex.org/")` returns the range of all IRIs in a namespace, here `(5, 7)`.

### Filtering codes

`filter_codes` tests a condition, like a SPARQL `FILTER`, on a sorted list of codes without duplicates:

```python
AGE = "<http://xmlns.com/foaf/0.1/age>"

ages = store.match_codes(p=AGE)[2]
candidates = sorted(memoryview(ages.distinct()).cast("Q"))

passed, undecided = terms.filter_codes("num_gt", "30", candidates)
store.get_quads(p=AGE, keep={"o": passed})    # only Alice, who is 42
```

| A code in | Means | So |
| --- | --- | --- |
| `passed` | the term meets the condition | keep it |
| `undecided` | the store can't tell for certain | test the term yourself |
| neither | the term doesn't meet the condition | drop it |

These are the conditions:

| Condition | Argument |
| --- | --- |
| `is_iri`, `is_literal`, `is_blank` | none: pass `""` |
| `datatype` | a datatype IRI |
| `lang` | a language tag, such as `"en"` |
| `lang_matches` | a language: `"en"` also matches `en-gb`, and `"*"` matches any |
| `num_lt`, `num_le`, `num_gt`, `num_ge`, `num_eq`, `num_ne` | a number, such as `"30"` |
| `date_lt`, `date_le`, `date_gt`, `date_ge`, `date_eq`, `date_ne` | an `xsd:date`, such as `"2024-05-01"`, or the whole literal |
| `datetime_lt`, `datetime_le`, `datetime_gt`, `datetime_ge`, `datetime_eq`, `datetime_ne` | an `xsd:dateTime`, such as `"2024-05-01T12:00:00Z"`, or the whole literal |
| `contains`, `strstarts`, `strends` | a literal in quotes, such as `'"li"'` |
| `str_prefix` | plain text, such as `"Al"` |
| `regex` | a pattern. Add `flags="i"` to ignore case. |

The text conditions (the last three rows) have two more options. `case="lower"`, or `"upper"`, changes the text to that case first. `as_str=True` reads any term as text, like SPARQL's `STR()`.

Two dates, or two dateTimes, that both have a timezone compare as instants, a date by its first moment. Two that both have none compare in local time. Where only one has a timezone, the term is undecided.

`filter_codes_all` tests several conditions together, such as both ends of a range, and reads each term only once:

```python
from vortex_rdf import TermPredicate

in_twenties = [TermPredicate("num_ge", "20"), TermPredicate("num_lt", "30")]
passed, undecided = terms.filter_codes_all(in_twenties, candidates)
terms.decode_many(passed)    # ['"25"^^<http://www.w3.org/2001/XMLSchema#integer>']
```

### Filters over code ranges

`filter_ranges(kind, arg, *, flags="", case=None, as_str=False)` and `filter_ranges_all(predicates)` decide the same conditions for the whole dictionary with no candidate list, from the order of its codes: `(passed, undecided)`, two ascending lists of half-open code ranges `(lo, hi)`.

```python
# Keep the passed ranges
passed_ranges, undecided_ranges = terms.filter_ranges("num_lt", "42")
store.count_quads(p=AGE, keep={"o": passed_ranges})    # 1: Bob, who is 25

# Test only the undecided codes the rows hold
rows = store.match_codes(p=AGE, keep={"o": undecided_ranges})
to_test = sorted(memoryview(rows[2].distinct()).cast("Q"))
also_passed, left_to_you = terms.filter_codes("num_lt", "42", to_test)
```

Every code of a passed range passes and every code in neither list fails, so `passed` goes into `keep` as it is, an empty list keeping nothing. An undecided code is one whose term or value has to be read, or that a full SPARQL engine must judge: test the undecided codes your rows hold with `filter_codes`, and those it leaves undecided with your own evaluator.

### Type sections

`sections()` tells which codes are of which type, read without a term:

```python
for section in terms.sections():
    print(section.term_class, section.label, section.codes)

# one of the lines: numeric http://www.w3.org/2001/XMLSchema#integer (3, 5)
```

It answers the dictionary's `TypeSections`: its codes ordered by type, a `TypeSection` per term class and language tag or datatype, each with its `index`, `term_class`, `label` (the tag or the datatype IRI), `codes`, the `valued` part of them in value order and the `tail` of terms without a value, the value `column` and `columns` they fill, and `has_long_fractions`. It is sized and iterable, and finds a section by code (`section_of_code`), by class and label (`find`), by class (`sections_of_class`) and by language range (`lang_range`, which answers `(passed, undecided)` as `langMatches` does). It is held in memory whether or not the store is, so no lookup reads the file.

### Values by code

`values_of_codes(column, codes)` and `values_of_range(column, codes)` read a value column by code with no term decoded, GIL released:

```python
objects = store.match_codes()[2]
values = terms.values_of_codes("int", objects)
values.to_list()                                 # [42, None, None, 25, None]
raw = memoryview(values).cast(values.format)     # zero-copy, 0 at a null row
is_set = values.validity                         # one byte a row, 1 where the row holds a value

# A whole section's values, in value order
for section in terms.sections():
    if section.column is not None:
        terms.values_of_range(section.column, section.valued)
```

- They answer a `CodeValues` with a row per code, in the order of the list (which may repeat and need not ascend) or ascending over a range (a `range` with step 1 or a 2-tuple `(lo, hi)`). An unknown column, a code outside the dictionary or a reversed range raises `ValueError`.
- A row is null where the code has no value in the column. `memoryview(v).cast(v.format)` views the raw values without a copy, 0 or `False` at a null row, and `v.validity` is one byte a row, 1 where the row holds a value; `v.to_list()` gives Python objects, `None` at a null row.
- With NumPy, `numpy.frombuffer(v, dtype)` with the dtype below is the same view, and `numpy.frombuffer(v.validity, "?")` its mask. The view keeps the values alive after the `CodeValues` and the store are gone.

| Column | `format` | NumPy dtype | Value |
| --- | --- | --- | --- |
| `boolean` | `?` | `bool` | the truth value |
| `int` | `q` | `int64` | the integer |
| `decimal` | `q`, two items a row | `int64`, two items a row | a signed 128-bit whole number of 10^-`v.scale`, in the host's byte order (the low word first on a little-endian host); `to_list()` gives exact `decimal.Decimal`s, and `v.precision` is the most digits one has |
| `float` | `f` | `float32` | the number |
| `double`, `number` | `d` | `float64` | the number; `number` is the one another datatype's text spells |
| `datetime` | `q` | `int64` | microseconds from 1970, in UTC where the dateTime has a timezone, else in local time |
| `date` | `i` | `int32` | days from 1970, the day as written |
| `tz_offset` | `h` | `int16` | the timezone, in minutes east of UTC |

### Aggregates

`U64Column.group_ids(*others)` numbers the rows of one or more key columns by group, as first seen, and `fold_by_group(values, group_ids, groups, *, validity=None)` folds a value a row into the partials of each group, a `GroupFold`: `counts` and `nulls`, `least` and `greatest`, `sums` and `overflowed`. This is `SELECT ?s (SUM(?o) AS ?sum) (MIN(?o) AS ?min) ... GROUP BY ?s` over integers:

```python
from vortex_rdf import fold_by_group, sum_selections

s, _, o, g = store.match_codes()
ids, first_rows = s.group_ids()                     # the group of each row; s.group_ids(g) groups by (s, g)
keys = s.take(first_rows)                           # each group's key: the codes of Alice and Bob
values = terms.values_of_codes("int", o)
fold = fold_by_group(values, ids, len(first_rows))
fold.counts, fold.nulls, fold.least, fold.greatest  # a U64Column each, a row a group
fold.sums.to_list(), fold.overflowed                # [42, 25], and one byte a group, 1 where the sum does not fit

# Sums over lists of rows, which may overlap, or over every row but each list
all_but_first = sum_selections(values, first_rows, range(len(first_rows) + 1), all_but=True)
all_but_first.sums.to_list()                        # [25, 42]
```

- `values` is a `CodeValues`, whose own validity applies, or a buffer of the formats above or of `l` (an `array`, a NumPy array, a cast `memoryview`), with a `validity` of one byte a row, 0 at a null, if some rows hold no value; a `CodeValues` is passed itself, as its uncast view raises `ValueError`. A decimal is folded only as its `CodeValues`: a cast view of one is its 64-bit words, which a fold would take for integers.
- A row is null where its validity is 0 or its value is NaN, and counts in `nulls` alone. `least` and `greatest` are rows, the first of equal values, so `o.take` of them gives the codes of a `MIN` and a `MAX`; a group with no value has `2**64 - 1` in both, which `take` refuses, so leave out the groups whose count is 0 first.
- `sums` is a `ValueSums`, or `None` for booleans and for integers of 2 or 4 bytes: a view as `CodeValues` is one, `memoryview(sums).cast(sums.format)`, with a decimal's `scale` and `to_list()`. A float sum adds in row order in the values' own type; an integer sum wraps, and `overflowed` is 1 where the exact sum does not fit, so sum that group again in Python's integers.
- `sum_selections(values, rows, offsets, *, all_but=False, validity=None)` answers the counts, nulls and sums, by the same rules, of selections of rows: selection `i` is the rows `rows[offsets[i]:offsets[i + 1]]`, or with `all_but` every row but those, which then strictly ascend (each listed row is above the one before it). A float sum of a selection adds its rows in the order they are listed, so in row order only with `all_but`.
- They are partials: promoting one datatype to another, dividing an `AVG` and what an unbound operand does to its group stay with the caller.
- With NumPy, `numpy.frombuffer(fold.counts, "uint64")` views a column of partials, `numpy.frombuffer(sums, sums.format)` the sums and `numpy.frombuffer(fold.overflowed, "?")` the flags.
- What does not fit together (lengths that differ, a group id not below `groups`, a row the values do not have) raises `ValueError`.

### A column's bounds and value counts

`match_code_bounds` and `match_value_counts` read one column of a match, with no row read out: its least and greatest code, and its codes with their rows:

```python
bounds = store.match_code_bounds(p=AGE, column="o")            # (3, 4): (least, greatest), or None for a match with no row
codes, counts = store.match_value_counts(p=AGE, column="o")    # two U64Columns, the codes ascending
```

On a store without codes both raise `VortexRdfError`.

### Joining columns

```python
# Who knows whom, by name
people, _, friends, _ = store.match_codes(p=KNOWS)
subjects, _, names, _ = store.match_codes(p=NAME)

left, right = friends.join_indices(subjects)    # the rows where both hold the same code
terms.decode_many(people.take(left))            # ['<http://ex.org/alice>']
terms.decode_many(names.take(right))            # ['"Bob"']
```

| Method | Returns |
| --- | --- |
| `a.distinct()` | each code once |
| `a.value_counts()` | the distinct codes, and how often each occurs |
| `a.group_ids(b, c)` | the [group](#aggregates) of each row, and the first row of each group |
| `a.take(rows)` | the codes in these rows |
| `a.slice(start, stop)` | a part of the column, without copying it |
| `a.join_indices(b)` | the pairs of rows where `a` and `b` hold the same code |
| `a.join_count(b)` | the number of those pairs |
| `b.groups()` | `b` prepared for several joins |
| `a.run_starts(b, c)` | the first row of each run of equal rows |

A join can be much larger than its inputs. Set `max_pairs` to get a `JoinTooLarge` error instead of running out of memory.

### Many patterns at once

The store can work on several patterns in parallel. Results come back in the order you asked:

```python
patterns = [{"p": NAME}, {"s": "<http://ex.org/alice>", "limit": 10}]

store.count_quads_many(patterns)                   # [2, 3]
for s, p, o, g in store.match_codes_many(patterns):
    print(len(s))                                  # 2, then 3
```

The API calls a pattern written this way a **probe**.

## View statistics

`view_statistics` tells you how large a result can be before you read it. Query planners use this to decide what to run first:

```python
stats = store.view_statistics(p=NAME)

stats.rows.upper_bound      # 2: there are at most this many matches
stats.rows.exact            # 2, or None if only the upper bound is known

subjects = stats.distinct_counts[0]
subjects.upper_bound        # 2: at most this many different subjects
```

`distinct_counts` has one entry per position. An entry is `None` when the store knows nothing without reading. See [what a view promises](../docs/interfaces.md#3-what-a-view-promises-before-it-is-read) for the details.

## Cancelling a call

A `CancelToken` stops a call from another thread. This stops a count that takes longer than five seconds:

```python
import threading
from vortex_rdf import CancelToken, Cancelled

token = CancelToken()
timer = threading.Timer(5, token.cancel)
timer.start()
try:
    print(store.count_quads(p=NAME, cancel=token))    # 2
except Cancelled:
    print("took too long")
finally:
    timer.cancel()
```

One token can stop any number of calls. All reads accept one, except `get_quads` and `match_columns`: use `iter_quads` or `match_column_chunks` instead.

A cancel of `match_code_bounds` or `match_value_counts` lands before the call, while the call waits for data, or, on file, between blocks of 65,536 matching rows of a pass, or of the codes whose searches cost as much (the value counts alone search); on a store in memory the read runs in one step, so a cancel stops it only before it starts.

## Development

The bindings are managed with [uv](https://docs.astral.sh/uv/) and built with maturin:

```bash
cd python
uv sync                      # creates .venv, builds and installs the extension
uv run pytest tests          # runs the tests
uv run maturin develop --uv  # rebuilds quickly after a change in the Rust code
```

`uv sync` also rebuilds when the Rust sources have changed. Without uv:

```bash
python -m venv .venv && source .venv/bin/activate
pip install maturin pytest "rdflib>=7.6,<8" "pyoxigraph>=0.5,<0.6"
maturin develop
pytest tests
```

Benchmarks live in [bench/](bench/README.md).

## License

MIT
