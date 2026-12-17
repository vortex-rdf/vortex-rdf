"""The code chunk iterator, the quad iterator, the column chunk iterator and
the per-query cancel token: a match's chunks concatenate to its one-shot
`match_codes` columns on every backend, `iter_quads` yields `get_quads`' rows
a chunk at a time, `match_column_chunks`' chunks concatenate to
`match_columns`' columns, and a cancelled token stops chunk pulls, batch
pulls and the one-shot calls."""

import gc
import threading

import pytest

from vortex_rdf import (
    CancelToken,
    Cancelled,
    ColumnChunks,
    QuadIterator,
    VortexRdfError,
    VortexRdfStore,
)

from conftest import PATTERNS, serialized, u64_rows, u64s

ROWS = 1_000
#: A predicate on every seventh row: 143 rows spread over the store.
P3 = "<http://ex.org/p/3>"


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    """One source as a Dictionary file, the same with a by-copy index, and
    as a Default-layout file, keyed by those names."""
    directory = tmp_path_factory.mktemp("streaming")
    rows = [
        f"<http://ex.org/s/{i % 97}> <http://ex.org/p/{i % 7}> <http://ex.org/o/{i}> ."
        for i in range(ROWS)
    ]
    return {
        name: serialized(directory, name, rows, layout=layout, indexes=indexes)
        for name, layout, indexes in (
            ("dictionary", "dictionary", []),
            ("served", "dictionary", ["secondary-by-copy"]),
            ("default", "default", []),
        )
    }


@pytest.fixture(scope="module", params=["file", "in-memory", "bytes", "served"])
def backend(request, files):
    """`(name, store)`: the Dictionary file mapped, loaded whole, or adopted
    from its bytes, or the by-copy-indexed file, whose index serves `P3`."""
    if request.param == "bytes":
        return request.param, VortexRdfStore.from_bytes(files["dictionary"].read_bytes())
    path = files["served" if request.param == "served" else "dictionary"]
    return request.param, VortexRdfStore(path, in_memory=request.param == "in-memory")


@pytest.fixture(scope="module")
def store(files):
    return VortexRdfStore(files["dictionary"])


@pytest.mark.parametrize("batch_rows", [7, 65536])
def test_chunks_concatenate_to_match_codes(backend, batch_rows):
    name, store = backend
    keep = {"o": store.term_dict().prefix_range("<http://ex.org/o/1")}
    for narrowing in ({}, {"keep": keep}, {"limit": 50, "offset": 13}):
        whole = [u64s(col) for col in store.match_codes(p=P3, **narrowing)]
        assert whole[0], narrowing
        for columns in (("o",), ("s", "p", "o", "g")):
            chunks = store.match_code_chunks(
                p=P3, **narrowing, columns=columns, batch_rows=batch_rows
            )
            assert iter(chunks) is chunks
            assert (chunks.columns, chunks.batch_rows) == (columns, batch_rows)
            got = [[] for _ in columns]
            sizes = []
            for chunk in chunks:
                assert len(chunk) == len(columns)
                sizes.append(len(chunk[0]))
                for values, column in zip(got, chunk):
                    values.extend(u64s(column))
            assert got == [whole["spog".index(c)] for c in columns], (narrowing, columns)
            assert all(0 < size <= batch_rows for size in sizes), sizes
            if name in ("in-memory", "bytes"):
                assert sizes[:-1] == [batch_rows] * (len(sizes) - 1), sizes
            for _ in range(2):
                with pytest.raises(StopIteration):
                    next(chunks)


def test_chunks_are_none_without_codes_and_refuse_bad_arguments(files, store):
    default = VortexRdfStore(files["default"])
    assert default.match_code_chunks() is None
    for bad in ({"batch_rows": 0}, {"columns": ()}, {"columns": ("x",)}):
        for each in (store, default):
            with pytest.raises(ValueError):
                each.match_code_chunks(**bad)


def test_cancel_before_the_first_pull(store):
    token = CancelToken()
    chunks = store.match_code_chunks(p=P3, batch_rows=7, cancel=token)
    assert not token.cancelled
    token.cancel()
    assert token.cancelled
    with pytest.raises(Cancelled):
        next(chunks)


def test_cancel_after_exhaustion_still_stops(store):
    token = CancelToken()
    chunks = store.match_code_chunks(p=P3, batch_rows=7, cancel=token)
    assert sum(len(chunk[0]) for chunk in chunks) == store.count_quads(p=P3)
    token.cancel()
    with pytest.raises(StopIteration):
        next(chunks)


def test_next_after_an_error_stops(store):
    """`Cancelled` is the error a chunk pull raises on a store the bindings
    cannot change; once raised, the iterator is spent."""
    token = CancelToken()
    chunks = store.match_code_chunks(p=P3, batch_rows=7, cancel=token)
    assert 0 < len(next(chunks)[0]) <= 7
    token.cancel()
    with pytest.raises(Cancelled):
        next(chunks)
    for _ in range(2):
        with pytest.raises(StopIteration):
            next(chunks)


def test_a_shared_token_ends_chunks_and_batch(store):
    token = CancelToken()
    chunks = store.match_code_chunks(p=P3, batch_rows=7, cancel=token)
    answers = store.match_codes_many([(None, P3, None, None)] * 4, cancel=token)
    columns = store.match_column_chunks(p=P3, batch_rows=7, cancel=token)
    next(chunks)
    next(answers)
    next(columns)
    canceller = threading.Thread(target=token.cancel)
    canceller.start()
    canceller.join()
    assert token.cancelled
    for pulled in (chunks, answers, columns):
        with pytest.raises(Cancelled):
            next(pulled)
        with pytest.raises(StopIteration):
            next(pulled)


def test_one_shot_calls_race_a_token(store):
    assert issubclass(Cancelled, VortexRdfError)
    live = CancelToken()
    probes = [(None, P3, None, None), {"s": "<http://ex.org/s/5>"}]
    assert u64_rows(store.match_codes(p=P3, cancel=live)) == u64_rows(store.match_codes(p=P3))
    assert store.count_quads(p=P3, cancel=live) == store.count_quads(p=P3)
    assert store.count_quads_many(probes, cancel=live) == store.count_quads_many(probes)
    assert list(store.iter_quads(p=P3, cancel=live)) == store.get_quads(p=P3)
    assert concatenated(store.match_column_chunks(p=P3, cancel=live), 4, 65536) == list(
        store.match_columns(p=P3)
    )

    cancelled = CancelToken()
    cancelled.cancel()
    for call in (
        lambda: store.match_codes(p=P3, cancel=cancelled),
        lambda: store.count_quads(p=P3, cancel=cancelled),
        lambda: store.count_quads_many(probes, cancel=cancelled),
        lambda: store.match_code_chunks(p=P3, cancel=cancelled),
        lambda: store.iter_quads(p=P3, cancel=cancelled),
        lambda: store.match_column_chunks(p=P3, cancel=cancelled),
    ):
        with pytest.raises(Cancelled):
            call()
    # A call without the token ignores its state.
    assert store.count_quads(p=P3) == len(store.match_codes(p=P3)[0])


#: Every row, P3's (served on "served"), one subject's, and none.
QUAD_PATTERNS = ({}, {"p": P3}, {"s": "<http://ex.org/s/5>"}, {"p": "<http://ex.org/p/none>"})


@pytest.mark.parametrize("batch_rows", [7, 65536])
def test_iter_quads_yields_get_quads(backend, batch_rows):
    """On every backend and chunk size, the iterator yields `get_quads`' rows
    in its order, is its own iterator, and stays stopped once spent."""
    name, store = backend
    for pattern in QUAD_PATTERNS:
        quads = store.iter_quads(**pattern, batch_rows=batch_rows)
        assert isinstance(quads, QuadIterator) and iter(quads) is quads
        assert list(quads) == store.get_quads(**pattern), (name, pattern)
        for _ in range(2):
            with pytest.raises(StopIteration):
                next(quads)


def test_iter_quads_yields_get_quads_on_every_layout(layout, vortex_files, quad_files, indexed_files):
    """Every layout, file or in-memory or adopted bytes, yields `get_quads`' rows."""
    for path in (vortex_files[layout], quad_files[layout], indexed_files[(layout, "secondary-by-copy")]):
        for store in (VortexRdfStore(path), VortexRdfStore(path, in_memory=True),
                      VortexRdfStore.from_bytes(path.read_bytes())):
            for pattern in PATTERNS:
                assert list(store.iter_quads(**pattern, batch_rows=2)) == store.get_quads(**pattern), (path.name, pattern)


def test_iter_quads_reads_a_chunk_at_a_time(backend):
    """A cancel after a chunk was pulled leaves that chunk's rows; the pull
    for the next raises, and the iterator is then spent."""
    name, store = backend
    token = CancelToken()
    quads = store.iter_quads(p=P3, batch_rows=7, cancel=token)
    rows = [next(quads)]
    token.cancel()  # the rest of the chunk still comes; the next pull raises
    with pytest.raises(Cancelled):
        while True:
            rows.append(next(quads))
    assert rows == store.get_quads(p=P3)[: len(rows)]
    if name in ("in-memory", "bytes"):
        assert len(rows) == 7
    else:
        assert 1 <= len(rows) <= 7, len(rows)
    for _ in range(2):
        with pytest.raises(StopIteration):
            next(quads)


def test_iter_quads_pulled_from_two_threads(store):
    """Two threads draining one iterator get every row once between them,
    neither raising nor waiting forever on the other."""
    quads = store.iter_quads(batch_rows=1)
    pulled = [[], []]
    raised = []

    def drain(out):
        try:
            out.extend(quads)
        except Exception as error:  # noqa: BLE001 - the test reports it
            raised.append(error)

    threads = [threading.Thread(target=drain, args=(out,)) for out in pulled]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    assert not any(thread.is_alive() for thread in threads)
    assert raised == []
    assert sorted(pulled[0] + pulled[1]) == sorted(store.get_quads())


def test_iter_quads_cancelled_before_its_first_pull(store):
    """A token cancelled after the call and before the first pull raises
    `Cancelled` there, and the iterator is then spent."""
    token = CancelToken()
    quads = store.iter_quads(p=P3, batch_rows=7, cancel=token)
    token.cancel()
    with pytest.raises(Cancelled):
        next(quads)
    with pytest.raises(StopIteration):
        next(quads)


def test_iter_quads_refuses_a_zero_batch(files, store):
    """`batch_rows=0` raises `ValueError` on a Dictionary and a Default store."""
    for each in (store, VortexRdfStore(files["default"])):
        with pytest.raises(ValueError, match="batch_rows must be at least 1"):
            each.iter_quads(batch_rows=0)


#: Column choices: all four, one, two out of order, one repeated.
COLUMN_CHOICES = (("s", "p", "o", "g"), ("o",), ("g", "s"), ("o", "o"))
POSITION = {"s": 0, "p": 1, "o": 2, "g": 3}


def projected(columns, names):
    """`match_columns`' columns picked by name, in the order named."""
    return [columns[POSITION[name]] for name in names]


def concatenated(chunks, width, batch_rows):
    """The chunks joined column by column, each chunk checked: a tuple of
    `width` lists of one length, at most `batch_rows`."""
    joined = [[] for _ in range(width)]
    for chunk in chunks:
        assert isinstance(chunk, tuple) and len(chunk) == width
        assert all(isinstance(column, list) for column in chunk)
        assert len({len(column) for column in chunk}) == 1
        assert len(chunk[0]) <= batch_rows
        for column, part in zip(joined, chunk):
            column.extend(part)
    return joined


@pytest.mark.parametrize("batch_rows", [7, 65536])
def test_column_chunks_concatenate_to_match_columns(backend, batch_rows):
    """On every backend and chunk size, any choice of columns concatenates
    to `match_columns`' columns picked in that order, and the iterator stays
    stopped once spent."""
    name, store = backend
    for pattern in QUAD_PATTERNS:
        whole = store.match_columns(**pattern)
        for names in COLUMN_CHOICES:
            chunks = store.match_column_chunks(**pattern, columns=names, batch_rows=batch_rows)
            assert isinstance(chunks, ColumnChunks) and iter(chunks) is chunks
            assert chunks.columns == names and chunks.batch_rows == batch_rows
            assert concatenated(chunks, len(names), batch_rows) == projected(whole, names), (
                name,
                pattern,
                names,
            )
            for _ in range(2):
                with pytest.raises(StopIteration):
                    next(chunks)


def test_column_chunks_on_every_layout(layout, vortex_files, quad_files, indexed_files):
    """Every layout, file or in-memory or adopted bytes, chunks
    `match_columns`' columns, all four or two out of order."""
    for path in (vortex_files[layout], quad_files[layout], indexed_files[(layout, "secondary-by-copy")]):
        for store in (VortexRdfStore(path), VortexRdfStore(path, in_memory=True),
                      VortexRdfStore.from_bytes(path.read_bytes())):
            for pattern in PATTERNS:
                whole = store.match_columns(**pattern)
                for names in (("s", "p", "o", "g"), ("g", "o")):
                    chunks = store.match_column_chunks(**pattern, columns=names, batch_rows=2)
                    assert concatenated(chunks, len(names), 2) == projected(whole, names), (
                        path.name,
                        pattern,
                        names,
                    )


def distinct_objects(columns):
    """The number of distinct string objects in each column."""
    return [len(set(map(id, column))) for column in columns]


def test_column_chunks_share_terms_as_match_columns_does(files):
    """A chunk holding the whole match shares its terms' Python strings as
    `match_columns` does, on the code path and the string path."""
    for key in ("dictionary", "default"):
        for in_memory in (False, True):
            store = VortexRdfStore(files[key], in_memory=in_memory)
            for pattern in ({}, {"p": P3}):
                whole = store.match_columns(**pattern)
                (chunk,) = list(store.match_column_chunks(**pattern))
                assert distinct_objects(chunk) == distinct_objects(whole), (key, in_memory, pattern)


def test_column_chunks_read_a_column_named_twice_once(files):
    """A column named twice is read once: its two lists are separate, and
    hold the same strings, `match_columns`' own, on the code path and the
    string path."""
    for key in ("dictionary", "default"):
        for in_memory in (False, True):
            store = VortexRdfStore(files[key], in_memory=in_memory)
            subjects, _, objects, _ = store.match_columns()
            chunks = store.match_column_chunks(columns=("o", "s", "o"), batch_rows=300)
            assert chunks.columns == ("o", "s", "o")
            chunks = list(chunks)
            for first, _, again in chunks:
                assert first is not again
                assert all(a is b for a, b in zip(first, again, strict=True)), (key, in_memory)
            assert concatenated(chunks, 3, 300) == [objects, subjects, objects], (key, in_memory)


def test_column_chunks_let_go_mid_scan_leave_the_store_whole(files):
    """An iterator let go after its first chunk of a file-backed store ends
    its scan: the store then answers in full, a new iterator included."""
    for key in ("dictionary", "default"):
        store = VortexRdfStore(files[key])
        whole = store.match_columns()
        chunks = store.match_column_chunks(batch_rows=7)
        next(chunks)
        del chunks
        gc.collect()
        assert store.match_columns() == whole
        assert store.count_quads() == ROWS
        assert concatenated(store.match_column_chunks(batch_rows=7), 4, 7) == list(whole)


def test_column_chunks_take_columns_as_any_sequence(store):
    """`columns` may be a list; the iterator reports it as a tuple."""
    chunks = store.match_column_chunks(p=P3, columns=["o", "s"])
    assert chunks.columns == ("o", "s")
    assert concatenated(chunks, 2, 65536) == projected(store.match_columns(p=P3), ("o", "s"))


def test_column_chunks_pulled_from_two_threads(store):
    """Two threads draining one iterator get every chunk once between them,
    and neither waits forever on the other."""
    chunks = store.match_column_chunks(columns=("o",), batch_rows=7)
    pulled = [[], []]

    def drain(out):
        for (objects,) in chunks:
            out.extend(objects)

    threads = [threading.Thread(target=drain, args=(out,)) for out in pulled]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    assert not any(thread.is_alive() for thread in threads)
    assert sorted(pulled[0] + pulled[1]) == sorted(store.match_columns()[2])


def test_column_chunks_cancelled_before_the_first_pull(store):
    """A token cancelled after the call and before the first pull raises
    `Cancelled` there, and the iterator is then spent."""
    token = CancelToken()
    chunks = store.match_column_chunks(p=P3, batch_rows=7, cancel=token)
    token.cancel()
    with pytest.raises(Cancelled):
        next(chunks)
    with pytest.raises(StopIteration):
        next(chunks)


def test_column_chunks_read_a_chunk_at_a_time(backend):
    """A cancel after a chunk was pulled leaves that chunk whole; the next
    pull raises, and the iterator is then spent."""
    name, store = backend
    token = CancelToken()
    chunks = store.match_column_chunks(p=P3, batch_rows=7, cancel=token)
    first = next(chunks)
    token.cancel()
    with pytest.raises(Cancelled):
        next(chunks)
    rows = len(first[0])
    assert list(first) == [column[:rows] for column in store.match_columns(p=P3)]
    if name in ("in-memory", "bytes"):
        assert rows == 7
    else:
        assert 1 <= rows <= 7, rows
    for _ in range(2):
        with pytest.raises(StopIteration):
            next(chunks)


def test_column_chunks_stop_after_exhaustion_whatever_the_token(store):
    """A spent iterator stays stopped when its token is cancelled after."""
    token = CancelToken()
    chunks = store.match_column_chunks(p=P3, batch_rows=7, cancel=token)
    assert sum(len(chunk[0]) for chunk in chunks) == store.count_quads(p=P3)
    token.cancel()
    with pytest.raises(StopIteration):
        next(chunks)


def test_column_chunks_refuse_bad_arguments(files, store):
    """`batch_rows=0`, no column, an unknown column and a malformed term
    raise `ValueError` on a Dictionary and a Default store."""
    default = VortexRdfStore(files["default"])
    for each in (store, default):
        with pytest.raises(ValueError, match="batch_rows must be at least 1"):
            each.match_column_chunks(batch_rows=0)
        with pytest.raises(ValueError, match="columns names no column"):
            each.match_column_chunks(columns=())
        with pytest.raises(ValueError, match="unknown column"):
            each.match_column_chunks(columns=("x",))
        with pytest.raises(ValueError, match="pattern subject"):
            each.match_column_chunks(s="<not an iri>")


def test_streams_default_to_8192_row_chunks(tmp_path):
    """Without `batch_rows`, each stream cuts 8,192-row chunks."""
    rows = [f"<http://ex.org/s/{i}> <http://ex.org/p> <http://ex.org/o/{i}> ." for i in range(10_000)]
    store = VortexRdfStore(serialized(tmp_path, "long", rows, layout="dictionary"), in_memory=True)
    assert [len(chunk[0]) for chunk in store.match_code_chunks()] == [8192, 1808]
    assert [len(chunk[0]) for chunk in store.match_column_chunks()] == [8192, 1808]
    token = CancelToken()
    quads = store.iter_quads(cancel=token)
    rows_read = [next(quads)]
    token.cancel()  # the rest of the first chunk still comes; the next pull raises
    with pytest.raises(Cancelled):
        while True:
            rows_read.append(next(quads))
    assert len(rows_read) == 8192
