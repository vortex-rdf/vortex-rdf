# Vortex-RDF for Python
[![PyPI](https://img.shields.io/pypi/v/vortex-rdf.svg)](https://pypi.org/project/vortex-rdf/)

Use `serialize_rdf` to convert RDF text to a [Vortex-RDF](../README.md)
file. Open it with `VortexRdfStore` to query it without loading the whole
dataset into memory. Open stores are read-only.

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

Pass `s`, `p`, `o` and `g` as keyword arguments for subject, predicate,
object and graph. Omit a position or pass `None` to match any value.
Use N-Triples strings such as `<http://ex/s>`, `_:b0`, `"lit"@en` or
`"3"^^<http://www.w3.org/2001/XMLSchema#integer>`. Use `g=""` for the
default graph.

With the Dictionary layout, you can also pass a term code from
`store.term_dict().encode(term)`. Unknown codes and `VortexRdfStore.ABSENT`
match nothing.

- `ValueError`: invalid term, out-of-range code or invalid option.
- `TypeError`: invalid pattern type, including `bool`.
- `OSError`: file or device error.
- `VortexRdfError`: store errors, including code operations on a layout without a dictionary.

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

`get_quads` returns rows. `match_columns` returns the same data as four
parallel columns. Both methods and their iterators accept `keep`, `limit`
and `offset` (see `match_codes` below). Dictionary stores cache recently
decoded strings. Compare terms by value, not object identity.

`iter_quads` yields the same rows in the same order as `get_quads` without
holding the entire result. Its `QuadIterator` reads up to `batch_rows`
rows at a time (default 8,192). Each chunk read releases the GIL and
supports `cancel=`. Threads sharing an iterator take turns, so each quad
goes to just one thread.

`match_column_chunks` yields up to `batch_rows` rows at a time (default
8,192). Each chunk is a tuple of lists of N-Triples strings, in the order
requested by `columns` (default: `s`, `p`, `o`, `g`). Dictionary stores
decode only those columns. A chunk retains its strings until released.
Reads release the GIL and accept `cancel=`. Threads sharing an iterator
receive separate chunks.

## Term codes (low-level)

For Dictionary stores, `match_codes` returns four `U64Column` objects.
`memoryview(col).cast("Q")` views the Rust buffer without copying it.
Use `term_dict()` to decode the codes. Codes are integers from `0` to
`2**64 - 1`.

```python
cols = store.match_codes(p="<http://xmlns.com/foaf/0.1/name>")  # (s, p, o, g) or None
dictionary = store.term_dict()                                    # TermDict or None
subjects = memoryview(cols[0]).cast("Q")
dictionary.decode(subjects[0])                       # N-Triples string for that code
dictionary.decode_many(cols[0])                      # bulk-decode a whole column
dictionary.encode("<http://xmlns.com/foaf/0.1/name>")  # its code, or VortexRdfStore.ABSENT
```

`term_dict()` and `match_codes` return `None` for non-Dictionary layouts.
`TermDict.file_backed` tells you whether the dictionary reads the mapped
file on demand. The API is the same in either case.

`decode_many` releases the GIL while decoding a batch. It accepts:

- A column from `match_codes`, without copying.
- A 64-bit integer buffer such as `array("Q", ...)` or a NumPy `uint64`
  or non-negative `int64` array, copied in bulk.
- Raw bytes in multiples of eight, read as native-endian `u64` values.
- A sequence of integers. Buffers with other item types, such as `uint32`,
  raise `ValueError` rather than falling back to element-by-element conversion.

`encode` accepts IRIs with or without angle brackets, explicit `xsd:string`
types, upper-case language tags and `""`, `default` or `[]` for the default
graph. Malformed terms raise `ValueError`. `encode_many` preserves input
order and releases the GIL for file-backed dictionaries or batches of
more than 64 terms.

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

# Narrow inside the store, before a row is gathered: a code set or range per position.
cols = store.match_codes(p=NAME, keep={"o": range(lo, hi)})
cols = store.match_codes(p=NAME, keep={"o": passed, "g": [0]}, limit=100, offset=20)
n = store.count_quads(p=NAME, keep={"o": passed}, limit=1)   # an existence test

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
```

`filter_codes(kind, arg, codes, *, flags="", case=None, as_str=False)` evaluates a FILTER predicate over the candidate `codes` (sorted and unique, else `ValueError`) and answers `(passed, undecided)`, both subsets of `codes`; a candidate in neither fails, and the undecided ones are left to the caller's own evaluator. No verdict is memoized. Kinds: `is_literal`, `is_iri`, `is_blank`; `datatype <iri>`, `lang <tag>`, `lang_matches <range>`; `num_lt`/`num_le`/`num_gt`/`num_ge`/`num_eq`/`num_ne <number>` (SPARQL 1.1: a value comparison after XPath's numeric type promotion, an `xsd:float` being single precision; ordering a literal without a numeric value, or testing it with `=`, fails, and `!=` leaves it undecided; a value an engine may hold apart from the spec, such as one outside its integer type's range, an integer past 64 bits or `NaN`, is undecided; a non-literal fails the orderings and `=`, passes `!=`); and the string kinds `str_prefix <p>`, `contains`/`strstarts`/`strends <constant's N-Triples spelling>`, `regex <pattern>` with `flags`. String kinds follow rdflib 7.6: the text is a string literal's lexical form (with `as_str=True`, SPARQL `STR()`: an IRI's string or a literal's lexical form; a blank node, or a literal whose datatype rdflib normalizes, is undecided), `case="lower"|"upper"` wraps that text (Python's `str.lower()`/`str.upper()`, decided on ASCII text only), a language-tagged constant needs the same tag on the text, and `regex` decides only patterns from an allow-listed subset that agrees with Python's `re`; the stub's docstring has the exact rules.

`filter_codes_all(predicates, codes)` is the conjunction of several predicates on one variable, such as the two bounds of a range: each `TermPredicate(kind, arg, *, flags="", case=None, as_str=False)` is built and checked as `filter_codes` takes its arguments (the same `ValueError`) and keeps them, readable as its `kind`, `arg`, `flags`, `case` and `as_str`; the call answers as `filter_codes` would for their SPARQL `&&`: a candidate every predicate passes passes, one a predicate fails fails, the rest are undecided. It reads each candidate once for all the predicates, where a `filter_codes` call per predicate reads the candidates each one passes again.

`keep` takes a dict from position (`"s"`, `"p"`, `"o"`, `"g"` or 0–3) to a code set or a code range. A set is a `U64Column`, a u64 buffer or a list of ints. A range is a `range` with step 1 (a stepped `range` raises `ValueError`) or a 2-tuple `(lo, hi)`, the half-open codes `lo <= code < hi`. A 2-tuple is always a range, so a set of codes is passed as a list or a `U64Column`, never as `tuple(codes)`. `limit`/`offset` window the rows (`count_quads` counts the same window): a window that cuts rows takes them in the match's order (a `secondary-by-copy` index's for a pattern it serves, else base order, as for a set of subjects kept of such a pattern that the store locates in its base), and a filtered file scan stops at the first block that fills it, while a `limit` that cannot cut a row (no `offset`, and at least the match's row count, or a bound on it, known without reading its rows: an index-served file match of unknown width reads its rows once to know it) returns the match's rows in the order the call without a limit returns. With no `offset`, a `limit` that a filtered file match's rows turn out to fall short of returns the match as it is too, read from the window's evaluation of the filter, which a match whose reads evaluate the filter before reading a row makes even when its bound fits the limit. A probe of the `*_many` calls is an `(s, p, o, g)` tuple or a dict with keys `s`, `p`, `o`, `g`, `keep`, `limit`, `offset`; every probe is parsed before any is evaluated.

`match_codes_many` returns an iterator whose probes start with the call and keep running between pulls, at most `lookahead` of them in flight (by default twice the CPU count, and at least 64; pass a smaller one for heavy scan probes) and at most `lookahead` answers waiting to be pulled; dropping it aborts the probes still running. `match_code_chunks` takes the narrowing of `match_codes`, plus `columns` (any of `"s"`, `"p"`, `"o"`, `"g"`, in the order the chunks hold them) and `batch_rows` (8,192 by default): in memory each chunk is sliced or gathered when it is pulled, and on file a view whose rows are one run of base rows reads each chunk through the chunk probes when it is pulled, and a scan reads a bounded window of splits ahead of the pulls ([docs/interfaces.md §1](https://github.com/vortex-rdf/vortex-rdf/blob/main/docs/interfaces.md#1-rows-as-columns-without-arrow)); chunks cut off one read share its buffers, so a column held keeps them all: `U64Column(memoryview(col))` copies one to keep it on its own. A `CancelToken` passed as `cancel=` to `match_codes`, `count_quads`, the `*_many` calls, `match_code_chunks`, `iter_quads`, `match_column_chunks` or `view_statistics` stops them from any thread: a call or pull waiting when it is cancelled stops at its next wait for data (on file, the next split boundary or block of 65,536 rows) and raises `Cancelled`, a `VortexRdfError`, as does every later call or pull given the token, while a result already complete is returned (`iter_quads` and `match_column_chunks` read a chunk's terms within the raced pull but build its Python strings unraced, so a cancel then is raised by the next pull); without a token the calls run unraced on the calling thread. `join_count` counts a join's pairs without building them, and `join_indices(other, max_pairs=n)` raises `JoinTooLarge` (`.pairs` is the pair count) before building more than `n`. `groups()` builds a column's side of a join once; `CodeGroups.join` of consecutive `slice`s of the other column, each offset by its start, concatenates to the one-shot `join_indices`, and `CodeGroups.gather` returns the joined columns themselves, filled as the pairs are found, with no index pairs written in between.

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

`VortexRdfStore(path)` memory-maps a local file. The operating system can
reclaim cached file pages. A `TermDict` or `U64Column` can keep the mapping
alive after you release the store. Never truncate or rewrite a mapped file
in place. `serialize_rdf` replaces files by rename. Network filesystems
are not supported. Use `in_memory=True` to load the whole store instead.

On Linux the module sets [glibc allocator defaults](../README.md#memory-on-linux-with-glibc)
on import. It leaves your settings alone if you set `GLIBC_TUNABLES` or a
`MALLOC_*_` variable.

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
