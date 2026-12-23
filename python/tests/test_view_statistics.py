"""`VortexRdfStore.view_statistics`: what a store promises about a
pattern's view before reading it, as core's `ViewStatistics` holds it -- a
hint of the view's rows and, per position, of the distinct terms there."""

from pathlib import Path

import pytest

from conftest import NAME
from vortex_rdf import Cancelled, CancelToken, CountHint, ViewStatistics, VortexRdfStore

#: A Dictionary store written before files counted each predicate's quads
#: (core's 0.12.0 fixture), whose views have no distinct-count hints.
BEFORE_COUNTS = (
    Path(__file__).resolve().parents[2]
    / "core/src/tests/fixtures/store-dictionary-both-indexes.vortex"
)
NONE = (None, None, None, None)


def exact(count):
    return CountHint(count, count)


@pytest.fixture(params=[False, True], ids=["file", "in-memory"])
def copy_store(request, indexed_files):
    """The fixture's Dictionary store with a by-copy index, whose copies
    serve a bound predicate as one run."""
    return VortexRdfStore(
        indexed_files[("dictionary", "secondary-by-copy")], in_memory=request.param
    )


def test_a_predicate_an_index_serves_counts_its_rows_subjects_and_objects(copy_store):
    stats = copy_store.view_statistics(p=NAME)
    assert isinstance(stats, ViewStatistics)
    assert stats.rows == exact(3)
    assert stats.distinct_counts == (exact(3), None, exact(3), None)
    assert copy_store.view_statistics(None, NAME, None, None) == stats


def test_a_window_bounds_the_rows_and_their_distinct_terms(copy_store):
    stats = copy_store.view_statistics(p=NAME, limit=1)
    assert stats.rows.upper_bound == 1
    assert stats.distinct_counts[0] == CountHint(None, 1)


def test_a_keep_narrows_the_view_the_statistics_describe(copy_store):
    """A keep of one row's subject: whether a lookup answers it, so that it
    runs, or it waits for a read is core's call, but the hints describe the
    kept view either way: its one row, whose count bounds its distinct
    terms, or the predicate's three bounding all three counts."""
    alice = copy_store.term_dict().encode("<http://ex.org/alice>")
    stats = copy_store.view_statistics(p=NAME, keep={"s": [alice]})
    ran = (exact(1), (CountHint(None, 1), None, CountHint(None, 1), None))
    waits = (CountHint(None, 3), (CountHint(None, 3), None, CountHint(None, 3), None))
    assert (stats.rows, stats.distinct_counts) in (ran, waits)


def test_a_keep_only_a_scan_answers_waits_and_bounds_the_rows(dictionary_store):
    """A keep on the objects of a store with no index: no lookup answers it,
    so it waits for a read, as Rust's `keep` leaves it, and the hints bound
    the one row it keeps by the predicate's three."""
    name = dictionary_store.term_dict().encode('"Alice"')
    assert dictionary_store.count_quads(p=NAME, keep={"o": [name]}) == 1
    kept = dictionary_store.view_statistics(p=NAME, keep={"o": [name]})
    assert kept.rows == CountHint(None, 3)
    assert kept.distinct_counts == (CountHint(None, 3), None, CountHint(None, 3), None)


def test_a_pattern_binding_no_predicate_has_no_distinct_counts(dictionary_store):
    stats = dictionary_store.view_statistics()
    assert stats.rows == exact(5)
    assert stats.distinct_counts == NONE
    assert dictionary_store.view_statistics(s="<http://ex.org/bob>").distinct_counts == NONE


@pytest.mark.parametrize("layout", ["default", "typed-object"])
def test_a_store_without_codes_has_no_distinct_counts(vortex_files, layout):
    stats = VortexRdfStore(vortex_files[layout]).view_statistics(p=NAME)
    assert stats.rows.upper_bound >= 3
    assert stats.distinct_counts == NONE


@pytest.mark.parametrize("in_memory", [False, True], ids=["file", "in-memory"])
def test_a_file_written_before_predicate_counts_has_no_distinct_counts(in_memory):
    store = VortexRdfStore(BEFORE_COUNTS, in_memory=in_memory)
    assert store.layout() == "dictionary"
    predicate = store.match_columns(limit=1)[1][0]
    stats = store.view_statistics(p=predicate)
    assert stats.rows.upper_bound >= 1
    assert stats.distinct_counts == NONE


def test_a_cancelled_token_stops_the_call(dictionary_store):
    token = CancelToken()
    token.cancel()
    with pytest.raises(Cancelled):
        dictionary_store.view_statistics(cancel=token)


def test_statistics_print_and_compare_by_value(copy_store, dictionary_store):
    stats = copy_store.view_statistics(p=NAME)
    assert repr(stats) == (
        "ViewStatistics(rows=CountHint(exact=3, upper_bound=3), distinct_counts="
        "(CountHint(exact=3, upper_bound=3), None, CountHint(exact=3, upper_bound=3), None))"
    )
    assert repr(CountHint(None, 9)) == "CountHint(exact=None, upper_bound=9)"
    again = copy_store.view_statistics(p=NAME)
    assert again == stats and hash(again) == hash(stats)
    assert stats != dictionary_store.view_statistics()
    assert {exact(3), CountHint(3, 3), CountHint(None, 3)} == {exact(3), CountHint(None, 3)}


def test_a_hint_past_its_bound_is_refused():
    with pytest.raises(ValueError, match="exact count 4 is past its upper bound 3"):
        CountHint(4, 3)
