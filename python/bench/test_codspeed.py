"""CodSpeed benchmark for the Python bindings — library-only.

The Python counterpart of `js/bench/codspeed.bench.ts`, which is itself the
counterpart of the Rust suite (`core/benches/benchmark.rs`): the same "star"
(one-factor-at-a-time) design over layout x secondary index, swept across the
query routing patterns, plus the build and read-back paths. Task
names and dataset shapes match the JavaScript suite wherever the binding
surfaces line up, so the two are read side by side on CodSpeed.

Unlike `run.py` (wall-clock, comparative against other libraries, feeds the
Pages dashboard, NEVER uploaded), THIS file IS uploaded: it runs under
`pytest --codspeed` in instrumentation mode, so every task gets deterministic
instruction counts. Without the plugin `pytest` just runs them as tests, which
also keeps them honest.

Where the two suites cannot correspond:

* `mutate::*` has no Python counterpart — the bindings expose no add/delete.
* `readback::toRdf_*` has none — there is no export API.
* `readpath::match_stream` has no exact counterpart: the bindings stream a
  match as quads (`iter_quads`), as string columns in chunks
  (`test_readpath_column_chunks`) or as code chunks (`test_pushdown_chunks`).
* Building takes a *file*, so every `build::*` task is parse-and-build. That
  makes it the analogue of the JS suite's `build::fromString_nquads` as much as
  of its `fromQuads` variants, and the two are not comparable in absolute
  terms — only against themselves over time.
* `match_columns` is a Python-only read path and has no JavaScript row.

Run locally (after `maturin develop`):
    uv run pytest bench/test_codspeed.py --codspeed
    CODSPEED_BENCH_DIM=48 uv run pytest bench/test_codspeed.py --codspeed
"""

from __future__ import annotations

import os
import sys
from array import array
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from datasets import (  # noqa: E402
    FULL_SCAN_PATTERN,
    Pat,
    dataset_probes,
    nn,
    write_dataset,
    write_literal_triples,
    write_quads_cube,
    write_triples_cube,
)

from vortex_rdf import VortexRdfStore, serialize_rdf  # noqa: E402

# ─── Dataset shape (env-tunable, same knobs and defaults as the JS suite) ────
# Small by default: instrumentation runs under Valgrind, and a representative
# size catches regressions on every path while a larger one only multiplies
# cost.
#
# Two shapes, per task sensitivity: the dense cube for tasks measuring routing
# and boundary cost, and the cardinality-realistic generator for the
# term-handling-sensitive tasks, where the cube's few distinct terms would make
# dictionary build and per-distinct-term decode invisible.
#
# The defaults are the size all three CodSpeed suites share -- 32**3 = 32,768,
# which core/benches/support/mod.rs takes as its BENCH_SIZE default -- so one
# shared-core regression lands in all three tabs at comparable magnitude. It
# is also 4 zones of 8,192 rows, the smallest round size at which zone pruning
# has anything to prune.
DIM = int(os.environ.get("CODSPEED_BENCH_DIM", 32))  # triples: DIM**3 rows
DIM_QUADS = int(os.environ.get("CODSPEED_BENCH_DIM_QUADS", 13))  # quads: DIM_QUADS**4 rows

# ─── Query patterns (probe terms fixed at index 0, so they always hit rows) ──
T0 = nn(0)
G0 = nn(0)
TRIPLE_PATTERNS = [
    Pat("S", T0, None, None, None),
    Pat("P", None, T0, None, None),
    Pat("O", None, None, T0, None),
    Pat("SP", T0, T0, None, None),
    Pat("PO", None, T0, T0, None),
    Pat("SPO", T0, T0, T0, None),
]
QUAD_PATTERNS = [
    Pat("G", None, None, None, G0),
    Pat("SPOG", T0, T0, T0, G0),
]

# ─── Store variants (mirror the Rust and JS star-design axes) ───────────────
#: Build (write) path, one factor at a time around a Dictionary baseline.
#: Same set and same slugs as the JS suite's BUILD_VARIANTS.
BUILD_VARIANTS = {
    "dict": dict(layout="dictionary"),
    "default": dict(layout="default"),
    "typedobject": dict(layout="typed-object"),
    "dict_byref": dict(layout="dictionary", indexes=["secondary-by-reference"]),
    "dict_bycopy": dict(layout="dictionary", indexes=["secondary-by-copy"]),
}

#: Query (read) path: the two representative configs the JS suite uses — the
#: unindexed Dictionary baseline and the fully-indexed (secondary-by-copy)
#: fast path.
QUERY_VARIANTS = ("dict", "dict_bycopy")


def _build(source: Path, out: Path, variant: str) -> str:
    serialize_rdf(str(source), str(out), **BUILD_VARIANTS[variant])
    return str(out)


@pytest.fixture(scope="session")
def data(tmp_path_factory) -> dict[str, Path]:
    """The four source datasets, written once per session.

    `cube`/`quads`/`literals` are the dense-cube shapes; `realistic` has the
    same row count as the cube but term cardinality that scales with it.
    """
    root = tmp_path_factory.mktemp("codspeed-data")
    cube = root / "cube.nt"
    quads = root / "cube.nq"
    literals = root / "literals.nt"
    realistic = root / "realistic.nt"
    write_triples_cube(str(cube), DIM)
    write_quads_cube(str(quads), DIM_QUADS)
    write_literal_triples(str(literals), DIM)
    write_dataset(str(realistic), DIM**3)
    return {"cube": cube, "quads": quads, "literals": literals, "realistic": realistic}


@pytest.fixture(scope="session")
def store_paths(tmp_path_factory, data) -> dict[str, str]:
    """The `.vortex` artifacts, written once per session. Separate from
    `stores` because the cold query tasks need the path to reopen, not an
    already-opened handle."""
    root = tmp_path_factory.mktemp("codspeed-stores")
    paths: dict[str, str] = {}
    for variant in QUERY_VARIANTS:
        paths[f"triples::{variant}"] = _build(
            data["cube"], root / f"t-{variant}.vortex", variant
        )
        paths[f"quads::{variant}"] = _build(
            data["quads"], root / f"q-{variant}.vortex", variant
        )
    paths["realistic"] = _build(data["realistic"], root / "realistic.vortex", "dict")
    paths["literals"] = _build(data["literals"], root / "literals.vortex", "dict")
    return paths


@pytest.fixture(scope="session")
def stores(store_paths) -> dict[str, VortexRdfStore]:
    """Stores opened once per session for the warm read-path tasks (build is
    timed separately, so it must not be paid inside a read measurement)."""
    return {key: VortexRdfStore(path) for key, path in store_paths.items()}


# ─── build::<config> ────────────────────────────────────────────────────────


@pytest.mark.benchmark
@pytest.mark.parametrize("variant", list(BUILD_VARIANTS))
def test_build(benchmark, tmp_path_factory, data, variant):
    """Parse an RDF file and write the `.vortex` store, per star variant.

    `dict` runs over the cardinality-realistic dataset, not the cube, as in
    the JS suite: it is the guard on dictionary construction, and on
    the cube the dictionary is a few dozen terms and its build cost invisible.
    Its number is therefore NOT comparable with the cube variants beside it.
    """
    source = data["realistic"] if variant == "dict" else data["cube"]
    out = tmp_path_factory.mktemp("build") / "out.vortex"
    benchmark(lambda: _build(source, out, variant))


@pytest.mark.benchmark
def test_build_literals(benchmark, tmp_path_factory, data):
    """Build over literal-bearing data — the escaping path on ingest."""
    out = tmp_path_factory.mktemp("build-lit") / "out.vortex"
    benchmark(lambda: _build(data["literals"], out, "dict"))


# ─── query_<config>::<pattern> ──────────────────────────────────────────────


@pytest.mark.benchmark
@pytest.mark.parametrize("variant", QUERY_VARIANTS)
@pytest.mark.parametrize(
    "pattern", TRIPLE_PATTERNS + [FULL_SCAN_PATTERN], ids=lambda p: p.name
)
def test_query_warm_triples(benchmark, stores, variant, pattern):
    """A repeat query on an open store — the steady state of a long-lived
    process, with probes resolved and chunk/dictionary caches populated."""
    store = stores[f"triples::{variant}"]
    benchmark(lambda: store.get_quads(pattern.s, pattern.p, pattern.o, pattern.g))


@pytest.mark.benchmark
@pytest.mark.parametrize("variant", QUERY_VARIANTS)
@pytest.mark.parametrize("pattern", QUAD_PATTERNS, ids=lambda p: p.name)
def test_query_warm_quads(benchmark, stores, variant, pattern):
    store = stores[f"quads::{variant}"]
    benchmark(lambda: store.get_quads(pattern.s, pattern.p, pattern.o, pattern.g))


def _cold_query(benchmark, path: str, pattern: Pat) -> None:
    """The FIRST query on a freshly opened store — nothing decoded, no probe
    resolved, no dictionary memo. The counterpart of the Rust suite's
    `match_cold_*` groups and the JS suite's `query_cold_*` tasks.

    The open is outside the measured callable, so this isolates the query
    against empty caches, excluding the open; opening is
    its own task (`test_open`). That works because instrumentation measures a
    single invocation — which is genuinely the store's first query. Under a
    harness that called the function repeatedly the later calls would be warm,
    so read this task only from an instrumented run.
    """
    store = VortexRdfStore(path)
    benchmark(lambda: store.get_quads(pattern.s, pattern.p, pattern.o, pattern.g))


@pytest.mark.benchmark
@pytest.mark.parametrize("variant", QUERY_VARIANTS)
@pytest.mark.parametrize(
    "pattern", TRIPLE_PATTERNS + [FULL_SCAN_PATTERN], ids=lambda p: p.name
)
def test_query_cold_triples(benchmark, store_paths, variant, pattern):
    _cold_query(benchmark, store_paths[f"triples::{variant}"], pattern)


@pytest.mark.benchmark
@pytest.mark.parametrize("variant", QUERY_VARIANTS)
@pytest.mark.parametrize("pattern", QUAD_PATTERNS, ids=lambda p: p.name)
def test_query_cold_quads(benchmark, store_paths, variant, pattern):
    _cold_query(benchmark, store_paths[f"quads::{variant}"], pattern)


@pytest.mark.benchmark
@pytest.mark.parametrize("variant", QUERY_VARIANTS)
def test_open(benchmark, store_paths, variant):
    """Opening the artifact into a queryable store, with no query behind it —
    the other half of a cold start, so the cold query tasks above can be read
    without their number silently containing this one."""
    path = store_paths[f"triples::{variant}"]
    benchmark(lambda: VortexRdfStore(path))


# ─── readpath::<variant> ────────────────────────────────────────────────────


@pytest.mark.benchmark
@pytest.mark.parametrize("op", ["get_quads", "match_codes", "match_columns"])
def test_readpath(benchmark, stores, op):
    """The read entry points on the unindexed store for one selective pattern
    (S), isolating the boundary cost each carries.

    `match_codes` is the lazy one — u64 columns, no term strings — so it is the
    Python analogue of the JS suite's `readpath::matchCodes`. The other two
    materialize terms, which in JS is `readpath::getQuads_decoded`; the
    bindings have no lazy quad object, so there is no undecoded `get_quads`.
    """
    store = stores["triples::dict"]
    p = TRIPLE_PATTERNS[0]  # S
    call = getattr(store, op)
    benchmark(lambda: call(p.s, p.p, p.o, p.g))


@pytest.mark.benchmark
def test_readpath_column_chunks(benchmark, stores):
    """The chunked twin of `readpath[match_columns]`: the same store and
    pattern, the match drained through `match_column_chunks` (one chunk at
    the default size) with a `zip` over each chunk's columns, as a caller
    walking the rows does."""
    store = stores["triples::dict"]
    p = TRIPLE_PATTERNS[0]  # S

    def drain():
        for chunk in store.match_column_chunks(p.s, p.p, p.o, p.g):
            for _ in zip(*chunk):
                pass

    benchmark(drain)


@pytest.mark.benchmark
def test_readpath_full_decoded(benchmark, stores):
    """Every row, every term — every distinct code resolved once.

    Runs over the cardinality-realistic dataset for the same reason the JS suite
    does: on the cube it would resolve a few dozen codes and the per-distinct-
    term dictionary cost it exists to guard would be invisible. Do not compare
    it row-for-row with the selective cube tasks.
    """
    store = stores["realistic"]
    f = FULL_SCAN_PATTERN
    benchmark(lambda: store.get_quads(f.s, f.p, f.o, f.g))


@pytest.mark.benchmark
def test_readpath_full_decoded_literals(benchmark, stores):
    """The same worst case over literal-bearing data: every literal's
    serialized form is rebuilt on the way out."""
    store = stores["literals"]
    f = FULL_SCAN_PATTERN
    benchmark(lambda: store.get_quads(f.s, f.p, f.o, f.g))


# ─── decode::<shape> (Python-only) ──────────────────────────────────────────
#
# No JavaScript counterpart: these guard `decode_slice`'s (python/src/dict.rs)
# sharing of one Python string across repeats of a code. The three shapes are
# not variations on one workload — each is a different way a column can repeat,
# and the sharing covers them unequally:
#
#   constant  — a bound position, one code for every row.
#   distinct  — no repetition at all, where sharing can only cost.
#   scattered — a small vocabulary spread across rows. This is the one that
#               matters: a decoder that only coalesces adjacent repeats scores
#               like `distinct` here while one that tracks recent codes scores
#               near `constant`, and nothing else tells the two apart.

RDF_TYPE = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"


def _assert_shape(shape: str, codes) -> None:
    """Fail if a column is not the repetition shape its task name claims.

    Each task exists to measure one shape, and a dataset or ordering change can
    quietly turn one into another — a column labelled `distinct` that is really
    clustered measures sharing instead of its absence, and the task keeps
    reporting a plausible number.
    """
    rows, distinct = len(codes), len(set(codes))
    runs = 1 + sum(1 for a, b in zip(codes, codes[1:]) if a != b)
    if shape == "constant":
        assert distinct == 1, f"constant column has {distinct} distinct codes"
    elif shape == "distinct":
        assert distinct == rows, f"distinct column repeats: {distinct} of {rows}"
    elif shape == "scattered":
        assert distinct * 10 < rows, f"scattered column is not low-cardinality: {distinct}/{rows}"
        assert runs > rows // 2, f"scattered column is clustered: {runs} runs over {rows} rows"
    assert rows > 0


@pytest.fixture(scope="session")
def scattered_store(tmp_path_factory) -> VortexRdfStore:
    root = tmp_path_factory.mktemp("codspeed-typed")
    source = root / "typed.nt"
    classes = 20
    source.write_text(
        "".join(
            f"<http://ex.org/s{i:08d}> {RDF_TYPE} <http://ex.org/Class{i % classes:02d}> .\n"
            for i in range(DIM**3)
        ),
        encoding="utf-8",
    )
    out = root / "typed.vortex"
    serialize_rdf(str(source), str(out), layout="dictionary")
    return VortexRdfStore(str(out))


@pytest.mark.benchmark
@pytest.mark.parametrize("shape", ["constant", "distinct"])
def test_decode_many(benchmark, stores, shape):
    """Runs over the cardinality-realistic dataset, not the cube: a P match on
    the cube draws its subjects from DIM values in runs, so `distinct` would
    hold DIM distinct codes over DIM**2 rows and measure sharing rather than
    the absence of it."""
    store = stores["realistic"]
    dictionary = store.term_dict()
    p = next(x for x in dataset_probes(DIM**3)["triples"] if x.name == "P")
    columns = store.match_codes(p.s, p.p, p.o, p.g)
    codes = array("Q", memoryview(columns[1 if shape == "constant" else 0]).cast("Q"))
    _assert_shape(shape, codes)
    benchmark(lambda: dictionary.decode_many(codes))


@pytest.mark.benchmark
def test_decode_many_scattered(benchmark, scattered_store):
    codes = array(
        "Q", memoryview(scattered_store.match_codes(None, RDF_TYPE, None, None)[2]).cast("Q")
    )
    _assert_shape("scattered", codes)
    benchmark(lambda: scattered_store.term_dict().decode_many(codes))


# ─── encode::<residency>-<terms> (Python-only) ──────────────────────────────
#
# No JavaScript counterpart: these guard `encode_many`'s (python/src/dict.rs)
# cost on the batches a query layer sends it — a pattern's constants, an IRI
# keep — which hold a term or two. A resident dictionary answers such a batch
# in place, the GIL held, as `encode` answers one term; a file-backed one is
# asked detached. The batch is that small, so a call's fixed cost (argument
# extraction, the GIL release, the runtime) weighs as much as its lookups.


@pytest.mark.benchmark
@pytest.mark.parametrize("terms", [1, 2])
@pytest.mark.parametrize("residency", ["file", "memory"])
def test_encode_many(benchmark, store_paths, residency, terms):
    store = VortexRdfStore(store_paths["realistic"], in_memory=residency == "memory")
    dictionary = store.term_dict()
    assert dictionary.file_backed == (residency == "file")
    n = len(dictionary)
    codes = [n // 3, 2 * n // 3][:terms]
    batch = [dictionary.decode(code) for code in codes]
    assert dictionary.encode_many(batch) == codes
    benchmark(lambda: dictionary.encode_many(batch))


# ─── readback::<op> ─────────────────────────────────────────────────────────


@pytest.mark.benchmark
def test_readback_to_bytes(benchmark, stores):
    store = stores["triples::dict_bycopy"]
    benchmark(store.to_bytes)


@pytest.mark.benchmark
def test_readback_from_bytes(benchmark, stores):
    data = stores["triples::dict_bycopy"].to_bytes()
    benchmark(lambda: VortexRdfStore.from_bytes(data))


@pytest.mark.benchmark
def test_readback_open(benchmark, tmp_path_factory, data):
    """Opening an already-built file — the operation with no JS counterpart,
    since the wasm bindings have no file-backed store.

    Measures the same operation as `test_open[dict_bycopy]` on a file built
    inside the task; both ids are tracked on CodSpeed and kept for continuity.
    """
    out = _build(data["cube"], tmp_path_factory.mktemp("open") / "out.vortex", "dict_bycopy")
    benchmark(lambda: VortexRdfStore(out))


# ─── pushdown::<op> (Python-only) ───────────────────────────────────────────
#
# The native primitives a query layer pushes below a pattern — a `keep`
# applied inside the store, a windowed match, a batch of probes, a term
# predicate over the dictionary, and the column kernels — on the unindexed
# Dictionary store, so the cost of each primitive is read against the plain
# `match_codes` of `readpath`.


@pytest.mark.benchmark
def test_pushdown_keep(benchmark, stores):
    """A P match narrowed to the first half of the subjects by a code range on
    `s` — what a FILTER on a namespace or a VALUES block becomes."""
    store = stores["triples::dict"]
    dictionary = store.term_dict()
    p = TRIPLE_PATTERNS[1]  # P
    lo, hi = dictionary.prefix_range("<")
    keep = {"s": range(lo, lo + (hi - lo) // 2)}
    benchmark(lambda: store.match_codes(p.s, p.p, p.o, p.g, keep=keep))


@pytest.mark.benchmark
def test_pushdown_limit(benchmark, stores):
    """`LIMIT 64` over a P match: the filtered scan stops at the first block
    that fills the window."""
    store = stores["triples::dict"]
    p = TRIPLE_PATTERNS[1]  # P
    benchmark(lambda: store.match_codes(p.s, p.p, p.o, p.g, limit=64))


@pytest.mark.benchmark
def test_pushdown_exists(benchmark, stores):
    """An ASK over a P match: `count_quads(limit=1)` reads up to the first
    matching block."""
    store = stores["triples::dict"]
    p = TRIPLE_PATTERNS[1]  # P
    benchmark(lambda: store.count_quads(p.s, p.p, p.o, p.g, limit=1))


@pytest.mark.benchmark
def test_pushdown_many(benchmark, stores):
    """64 subject probes through one `match_codes_many`, consumed whole — a
    nested-loop join's probe batch, answered through the bounded window."""
    store = stores["triples::dict"]
    probes = [(nn(i * 7 % DIM), None, None, None) for i in range(64)]
    benchmark(lambda: list(store.match_codes_many(probes)))


@pytest.mark.benchmark
def test_pushdown_many_scans(benchmark, stores):
    """64 object probes through one `match_codes_many`, consumed whole: on
    the store without indexes each probe is a scan of the whole store, so
    this is the batch the bounded window keeps from running all at once."""
    store = stores["triples::dict"]
    probes = [(None, None, nn(i % DIM), None) for i in range(64)]
    benchmark(lambda: list(store.match_codes_many(probes)))


@pytest.mark.benchmark
@pytest.mark.parametrize(
    "residency, batch_rows",
    [("file", None), ("memory", None), ("file", 64), ("memory", 64)],
    ids=["file", "memory", "file-64", "memory-64"],
)
def test_pushdown_chunks(benchmark, stores, store_paths, residency, batch_rows):
    """A P match streamed whole through `match_code_chunks`, over the mapped
    file and over the same store loaded whole. At the default chunk size the
    match (DIM**2 rows) is one chunk, the chunked twin of
    `readpath[match_codes]`; at 64 rows a chunk it is DIM**2 / 64 pulls (16
    at the default DIM), so the per-chunk path is what is measured."""
    if residency == "file":
        store = stores["triples::dict"]
    else:
        store = VortexRdfStore(store_paths["triples::dict"], in_memory=True)
    p = TRIPLE_PATTERNS[1]  # P
    options = {} if batch_rows is None else {"batch_rows": batch_rows}

    def stream():
        for _ in store.match_code_chunks(p.s, p.p, p.o, p.g, **options):
            pass

    benchmark(stream)


@pytest.mark.benchmark
@pytest.mark.parametrize("kind", ["is_iri", "str_prefix"])
def test_pushdown_filter_codes(benchmark, store_paths, kind):
    """A term predicate over candidate codes spread across the dictionary —
    the per-query FILTER evaluation: a kind test reads nothing, and so does a
    string prefix over `STR()` of an IRI (an IRI is a text only there), which
    its code range decides since the build records the IRIs bracketed; the
    candidates neither decides are read."""
    from vortex_rdf import U64Column

    term_dict = VortexRdfStore(store_paths["triples::dict"]).term_dict()
    arg = "http://" if kind == "str_prefix" else ""
    options = {"as_str": True} if kind == "str_prefix" else {}
    codes = U64Column(range(0, len(term_dict), max(1, len(term_dict) // 4096)))
    benchmark(lambda: term_dict.filter_codes(kind, arg, codes, **options))


@pytest.fixture(scope="session")
def numeric_store_path(tmp_path_factory) -> str:
    """A Dictionary store of DIM**3 distinct `xsd:integer` values, one a
    subject: the numeric property a range FILTER reads, as BSBM's
    `productPropertyNumeric`."""
    root = tmp_path_factory.mktemp("codspeed-numeric")
    source = root / "numeric.nt"
    integer = "<http://www.w3.org/2001/XMLSchema#integer>"
    source.write_text(
        "".join(
            f'<http://ex.org/s{i:08d}> <http://ex.org/value> "{3 * i}"^^{integer} .\n'
            for i in range(DIM**3)
        ),
        encoding="utf-8",
    )
    out = root / "numeric.vortex"
    serialize_rdf(str(source), str(out), layout="dictionary")
    return str(out)


@pytest.mark.benchmark
@pytest.mark.parametrize("way", ["calls", "all"])
@pytest.mark.parametrize("residency", ["file", "in-memory"])
def test_pushdown_filter_codes_range(benchmark, numeric_store_path, residency, way):
    """A numeric range, `?x > lo && ?x < hi`, over 4,096 candidate integer
    literals spread across the dictionary — a BSBM Q5 FILTER: by two
    `filter_codes` calls, the second over the first's survivors, as an
    engine evaluating one conjunct at a time asks, or by one
    `filter_codes_all` call, which reads each candidate once for both
    bounds. Both answer alike."""
    from vortex_rdf import TermPredicate, U64Column

    store = VortexRdfStore(numeric_store_path, in_memory=residency == "in-memory")
    term_dict = store.term_dict()
    lo, hi = term_dict.prefix_range('"')
    codes = U64Column(range(lo, hi, max(1, (hi - lo) // 4096)))
    bounds = [("num_gt", "30000"), ("num_lt", "70000")]
    predicates = [TermPredicate(kind, arg) for kind, arg in bounds]

    def calls():
        passed, _ = term_dict.filter_codes(*bounds[0], codes)
        return term_dict.filter_codes(*bounds[1], passed)

    def one_call():
        return term_dict.filter_codes_all(predicates, codes)

    passed, undecided = calls()
    assert 0 < len(passed) < len(codes) and len(undecided) == 0
    assert [list(memoryview(c).cast("Q")) for c in one_call()] == [
        list(memoryview(c).cast("Q")) for c in (passed, undecided)
    ]
    benchmark(calls if way == "calls" else one_call)


# How each numeric datatype of `typed_numeric_store_paths` spells a value `v`:
# the integer types as `v`, the decimal and double as `v / 100`, with two
# decimals ("123.45") and in scientific notation ("1.2345E+02").
NUMERIC_SPELLINGS = {
    "integer": str,
    "int": str,
    "decimal": lambda v: f"{v // 100}.{v % 100:02d}",
    "double": lambda v: f"{v / 100:.4E}",
}


@pytest.fixture(scope="session")
def typed_numeric_store_paths(tmp_path_factory) -> dict[str, str]:
    """For each datatype of `NUMERIC_SPELLINGS`, a Dictionary store of 4,096
    distinct values of it, objects of one predicate: `(i * 7919) % 100000`
    for subject `i`, distinct as 7,919 is prime to 100,000."""
    root = tmp_path_factory.mktemp("codspeed-typed-numeric")
    paths = {}
    for datatype, spell in NUMERIC_SPELLINGS.items():
        source = root / f"{datatype}.nt"
        typed = f"<http://www.w3.org/2001/XMLSchema#{datatype}>"
        source.write_text(
            "".join(
                f"<http://ex.org/s{i:08d}> <http://ex.org/value> "
                f'"{spell(i * 7919 % 100000)}"^^{typed} .\n'
                for i in range(4096)
            ),
            encoding="utf-8",
        )
        out = root / f"{datatype}.vortex"
        serialize_rdf(str(source), str(out), layout="dictionary")
        paths[datatype] = str(out)
    return paths


@pytest.mark.benchmark
@pytest.mark.parametrize(
    ("datatype", "constant"),
    [
        ("integer", "500"),
        ("int", "500"),
        ("decimal", "500"),
        ("double", "500"),
        ("integer", "500.5"),
    ],
    ids=["integer", "int", "decimal", "double", "integer-vs-decimal"],
)
def test_pushdown_filter_codes_numeric(
    benchmark, typed_numeric_store_paths, datatype, constant
):
    """`?x < c` over the 4,096 literals of a store of one numeric datatype,
    each read once: `xsd:integer`, `xsd:int`, `xsd:decimal` and `xsd:double`
    spellings against the integer `500`, and `xsd:integer` spellings against
    the decimal `500.5`. BSBM's numbers are all `xsd:integer`, compared with
    integers (`test_pushdown_filter_codes_range`)."""
    from vortex_rdf import U64Column

    term_dict = VortexRdfStore(typed_numeric_store_paths[datatype]).term_dict()
    lo, hi = term_dict.prefix_range('"')
    codes = U64Column(range(lo, hi))
    passed, undecided = term_dict.filter_codes("num_lt", constant, codes)
    assert len(codes) == 4096 and 0 < len(passed) < len(codes)
    assert len(undecided) == 0
    benchmark(lambda: term_dict.filter_codes("num_lt", constant, codes))


@pytest.mark.benchmark
@pytest.mark.parametrize(
    "op",
    ["distinct", "value_counts", "join_indices", "join_count", "groups_join", "groups_gather"],
)
def test_pushdown_kernels(benchmark, stores, op):
    """The column kernels over a P match's subject column (the joins join it
    with itself: the self-join shape of a star query). `join_count` counts
    that join's pairs without building them, and `groups_join` probes the
    column's groups, built once outside the measurement, as a join over
    slices of a large left column does for each slice; `groups_gather`
    fills that join's subject and object columns of both sides instead of
    its pair indices."""
    store = stores["triples::dict"]
    p = TRIPLE_PATTERNS[1]  # P
    subjects, _, objects, _ = store.match_codes(p.s, p.p, p.o, p.g)
    if op == "join_indices":
        benchmark(lambda: subjects.join_indices(subjects))
    elif op == "join_count":
        benchmark(lambda: subjects.join_count(subjects))
    elif op == "groups_join":
        groups = subjects.groups()
        benchmark(lambda: groups.join(subjects))
    elif op == "groups_gather":
        groups = subjects.groups()
        both = [subjects, objects]
        benchmark(lambda: groups.gather(subjects, both, both))
    else:
        benchmark(getattr(subjects, op))


@pytest.mark.benchmark
@pytest.mark.parametrize("right", ["one_code", "every_code", "sparse"])
def test_pushdown_join_hashed(benchmark, stores, right):
    """`join_indices` on its hash path, which `pushdown_kernels[join_indices]`
    never takes: its column is ascending, so that self-join merges. Here the
    left column is a full match's predicate column, which is not ascending,
    joined with one predicate code from the middle of its range, with every
    predicate code (a `GROUP BY ?p` gathering its groups), and with those
    codes among 4,096 spread too far apart for a table, so the right side is
    hashed. Over the cardinality-realistic store, whose predicate codes sit
    well above 0, as a large store's do."""
    from vortex_rdf import U64Column

    f = FULL_SCAN_PATTERN
    predicates = stores["realistic"].match_codes(f.s, f.p, f.o, f.g)[1]
    values = memoryview(predicates).cast("Q")
    assert any(a > b for a, b in zip(values, values[1:])), "the column is ascending: it merges"
    codes = sorted(set(values))
    if right == "one_code":
        other = U64Column([codes[len(codes) // 2]])
    elif right == "every_code":
        other = U64Column(codes)
    else:
        spread = [(1 << 40) + (i << 24) for i in range(4096 - len(codes))]
        other = U64Column(spread + codes)
    benchmark(lambda: predicates.join_indices(other))
