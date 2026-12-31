"""Pattern positions and narrowing on every read: an int at a position is the
code of the term there, read as that term would be, and `keep`, `limit` and
`offset` narrow `get_quads`, `iter_quads`, `match_columns` and
`match_column_chunks` as they narrow `match_codes`."""

import pytest

from vortex_rdf import VortexRdfError, VortexRdfStore

from conftest import NAME, PATTERNS, u64_rows

ALICE = "<http://ex.org/alice>"


def coded(store, pattern):
    """`pattern` with each bound position's term replaced by its code."""
    terms = store.term_dict()
    return {position: terms.encode(term) for position, term in pattern.items()}


def every_read(store, **narrowed):
    """What each read of `store` returns for `narrowed` (a pattern and its
    narrowing), by read: `get_quads`' rows, `iter_quads`' rows,
    `match_columns`' columns, `match_column_chunks`' chunks joined into
    columns, `count_quads`' count, and `match_codes`' and
    `match_code_chunks`' code rows."""
    chunks = store.match_column_chunks(**narrowed, batch_rows=1)
    columns = [[], [], [], []]
    for chunk in chunks:
        for column, terms in zip(columns, chunk):
            column.extend(terms)
    code_chunks = store.match_code_chunks(**narrowed, batch_rows=1)
    return {
        "get_quads": store.get_quads(**narrowed),
        "iter_quads": list(store.iter_quads(**narrowed, batch_rows=1)),
        "match_columns": [list(column) for column in store.match_columns(**narrowed)],
        "match_column_chunks": columns,
        "count_quads": store.count_quads(**narrowed),
        "match_codes": u64_rows(store.match_codes(**narrowed)),
        "match_code_chunks": [row for chunk in code_chunks for row in u64_rows(chunk)],
    }


def test_a_code_reads_as_its_term(dictionary_store):
    """Each read answers a pattern of codes, or of a term and a code, as it
    answers the pattern of their terms."""
    store = dictionary_store
    mixed = {"s": ALICE, "p": NAME}
    for pattern in (*PATTERNS, mixed):
        want = every_read(store, **pattern)
        assert every_read(store, **coded(store, pattern)) == want, pattern
    half = {"s": ALICE, "p": store.term_dict().encode(NAME)}
    assert every_read(store, **half) == every_read(store, **mixed)


def test_a_code_past_the_dictionary_matches_nothing(dictionary_store):
    store = dictionary_store
    past = len(store.term_dict()) + 7
    reads = every_read(store, p=past)
    assert reads.pop("count_quads") == 0
    assert all(not rows or rows == [[], [], [], []] for rows in reads.values()), reads


def test_batch_probes_take_codes(dictionary_store):
    store = dictionary_store
    name = store.term_dict().encode(NAME)
    probes = [(None, NAME, None, None), {"s": ALICE}]
    with_codes = [(None, name, None, None), {"s": store.term_dict().encode(ALICE)}]
    assert store.count_quads_many(with_codes) == store.count_quads_many(probes)
    answers = [u64_rows(columns) for columns in store.match_codes_many(with_codes)]
    assert answers == [u64_rows(columns) for columns in store.match_codes_many(probes)]


def test_a_code_needs_a_dictionary(vortex_files):
    """A store without a term dictionary refuses a code where it reads terms,
    and answers None where it reads codes."""
    strings = VortexRdfStore(vortex_files["default"])
    for read in (strings.get_quads, strings.match_columns, strings.count_quads):
        with pytest.raises(VortexRdfError, match="a code slot"):
            read(p=0)
    with pytest.raises(VortexRdfError, match="a code slot"):
        list(strings.iter_quads(p=0))
    assert strings.match_codes(p=0) is None
    assert list(strings.match_codes_many([(None, 0, None, None)])) == [None]


class Index:
    """An int-like object: one with `__index__`, as a NumPy integer is."""

    def __init__(self, value):
        self.value = value

    def __index__(self):
        return self.value


def test_a_code_may_be_any_int_like(dictionary_store):
    """A position takes any object with `__index__` as a code, as Python's
    own indexing does, so a code taken out of a NumPy array needs no cast."""
    store = dictionary_store
    name = store.term_dict().encode(NAME)
    assert store.get_quads(p=Index(name)) == store.get_quads(p=NAME)
    assert store.count_quads_many([(None, Index(name), None, None)]) == [3]


def test_code_preserves_index_failure(dictionary_store):
    class BrokenIndex:
        def __index__(self):
            raise RuntimeError("code unavailable")

    with pytest.raises(RuntimeError, match="code unavailable"):
        dictionary_store.count_quads(s=BrokenIndex())


@pytest.mark.parametrize("value", [-1, 1 << 64, Index(-1)])
def test_a_code_out_of_range_raises_value_error(dictionary_store, value):
    store = dictionary_store
    for read in (store.get_quads, store.count_quads, store.match_codes, store.iter_quads):
        with pytest.raises(ValueError, match="code"):
            read(s=value)
    with pytest.raises(ValueError, match="code"):
        store.count_quads_many([(value, None, None, None)])


@pytest.mark.parametrize("value", [True, 1.5, b"<http://ex.org/alice>"])
def test_a_position_of_another_type_raises_type_error(dictionary_store, value):
    """A position is a term string, a code int or None: a bool is not a
    code."""
    store = dictionary_store
    for read in (store.get_quads, store.count_quads, store.match_codes, store.iter_quads):
        with pytest.raises(TypeError, match="position"):
            read(s=value)
    with pytest.raises(TypeError, match="position"):
        store.count_quads_many([{"s": value}])


def test_term_reads_take_a_window(vortex_files, layout):
    """`limit` and `offset` take a term read's rows in its order, on every
    layout."""
    store = VortexRdfStore(vortex_files[layout])
    rows = store.get_quads(p=NAME)
    assert len(rows) == 3
    for offset, limit in [(1, 1), (0, 2), (2, None), (3, 5), (0, 0)]:
        want = rows[offset:] if limit is None else rows[offset : offset + limit]
        narrowed = every_term_read(store, p=NAME, offset=offset, limit=limit)
        assert narrowed == [want] * len(narrowed), (layout, offset, limit)


def test_term_reads_take_a_keep(dictionary_store):
    store = dictionary_store
    alice = store.term_dict().encode(ALICE)
    rows = store.get_quads(p=NAME)
    want = [row for row in rows if row[0] == ALICE]
    assert want
    for keep in ({"s": [alice]}, {0: (alice, alice + 1)}):
        narrowed = every_term_read(store, p=NAME, keep=keep)
        assert narrowed == [want] * len(narrowed), keep


def every_term_read(store, **narrowed):
    """The rows each term read returns for `narrowed`: `get_quads`',
    `iter_quads`', and `match_columns`' and `match_column_chunks`' columns
    as rows."""
    chunked = [[], [], [], []]
    for chunk in store.match_column_chunks(**narrowed, batch_rows=1):
        for column, terms in zip(chunked, chunk):
            column.extend(terms)
    return [
        store.get_quads(**narrowed),
        list(store.iter_quads(**narrowed, batch_rows=1)),
        list(zip(*store.match_columns(**narrowed))),
        list(zip(*chunked)),
    ]
