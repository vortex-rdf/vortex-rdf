"""A single lookup of a few rows keeps the interpreter lock, which takes
longer to hand to another thread and back than the lookup does; a lookup of
many rows releases it, and on file so do a store's first lookups and those
after one that took long."""

import sys
import threading
import time

import pytest

from vortex_rdf import VortexRdfStore

from conftest import serialized, u64_rows

#: The most rows a lookup reads with the lock kept, by the index that finds
#: them: side by side in a copy, and wherever a reference index says.
SHORT = {"secondary-by-copy": 4096, "secondary-by-reference": 256}
SUBJECTS = [f"<http://ex.org/s{i:03}>" for i in range(1000)]
P0 = "<http://ex.org/p0>"
#: A subject of a megabyte, which takes long to find on any machine.
LONG = f"<http://ex.org/{'long' * 2**18}>"


@pytest.fixture(scope="module", params=SHORT)
def index(request):
    return request.param


@pytest.fixture(scope="module")
def short(index):
    return SHORT[index]


@pytest.fixture(scope="module")
def path(index, tmp_path_factory):
    """A store of eight quads a subject: five of the predicate `p0`, and one
    of each of `p1` to `p3`."""
    lines = [
        f'{s} <http://ex.org/p{max(0, k - 4)}> "{(i + k) % 50}" .'
        for i, s in enumerate([*SUBJECTS, LONG])
        for k in range(8)
    ]
    return serialized(tmp_path_factory.mktemp("lookups"), index, lines, indexes=[index])


@pytest.fixture
def turns():
    """Counts how often another thread gets its turn while a call runs here.
    It waits for one all the time, and the interpreter is set to give it none
    of its own accord, so each is one that the call gave it."""
    taken = 0
    done = threading.Event()

    def take_turns():
        nonlocal taken
        while not done.is_set():
            taken += 1
            time.sleep(0)

    def during(call):
        before = taken
        call()
        return taken - before

    interval = sys.getswitchinterval()
    other = threading.Thread(target=take_turns)
    other.start()
    sys.setswitchinterval(60)
    try:
        yield during
    finally:
        sys.setswitchinterval(interval)
        done.set()
        other.join()


def short_lookups(store, rows):
    """The count and the rows of each of 1,000 subjects; then, 200 times, a
    predicate's first `rows` rows, and its count, which reads no row."""
    for s in SUBJECTS:
        store.count_quads(s)
        store.match_codes(s)
    for _ in range(200):
        store.match_codes(p=P0, limit=rows)
        store.count_quads(p=P0)


def test_short_lookups_in_memory_keep_the_lock(path, short, turns):
    store = VortexRdfStore(path, in_memory=True)
    assert [turns(lambda: short_lookups(store, short)) for _ in range(10)] == [0] * 10


def test_short_lookups_on_file_keep_the_lock(path, turns):
    """All but a few do: one that the machine held up is taken for one that
    waited for the file, and the more rows it reads the likelier that is.
    Releasing it each time gives sixty turns and more."""
    store = VortexRdfStore(path)
    assert min(turns(lambda: short_lookups(store, 8)) for _ in range(20)) < 10


def test_the_first_lookup_on_file_releases_the_lock(path, turns):
    """Nothing of the file may be in memory yet."""

    def first():
        store = VortexRdfStore(path)
        return turns(lambda: store.count_quads(SUBJECTS[0]))

    assert any(first() for _ in range(1_000))


def test_lookups_on_file_after_one_that_took_long_release_the_lock(path, turns):
    """It may have waited for the file, and the next may have to as well."""
    store = VortexRdfStore(path)

    def few():
        return turns(lambda: [store.count_quads(s) for s in SUBJECTS[:64]])

    def only_after_a_long_one():
        kept = few() == 0
        store.count_quads(LONG)
        return few() > 0 and kept

    assert any(only_after_a_long_one() for _ in range(200))


@pytest.mark.parametrize("lookup", ["count", "rows", "every row"])
def test_a_lookup_of_many_rows_releases_the_lock(path, short, turns, lookup):
    store = VortexRdfStore(path, in_memory=True)
    one_more = {"p": P0, "limit": short + 1}
    call = {
        "count": lambda: store.count_quads(**one_more),
        "rows": lambda: store.match_codes(**one_more),
        "every row": store.match_codes,
    }[lookup]
    assert any(turns(call) for _ in range(20_000))


@pytest.mark.parametrize("in_memory", [True, False], ids=["in memory", "on file"])
def test_lookups_of_any_length_answer_as_a_batch_does(path, short, in_memory):
    store = VortexRdfStore(path, in_memory=in_memory)
    limits = (0, 1, short, short + 1, None)
    probes = [{"p": P0, "limit": limit, "offset": 3} for limit in limits]
    answers = [u64_rows(codes) for codes in store.match_codes_many(probes)]
    # More lookups than the first ones on file, which release the lock.
    for _ in range(10):
        for probe, rows in zip(probes, answers):
            assert u64_rows(store.match_codes(**probe)) == rows
            assert store.count_quads(**probe) == len(rows)
