"""Term codes are u64: a code past ``u32::MAX`` crosses the Python boundary
unchanged in both directions, and what is no u64 is refused.

The fixture's dictionary holds a handful of terms, so a code past
``u32::MAX`` names none of them — ``code + 2**32`` is the code a 32-bit
binding would narrow back onto term ``code``, which makes every check below a
truncation detector: a narrowed code would decode, filter or keep a real
term. The Rust core runs the full round trip, with dictionaries numbered past
``u32::MAX`` by a test hook (``core/src/tests/wide_codes.rs``).
"""

import ctypes
import re
from array import array

import pytest

import vortex_rdf
from vortex_rdf import U64Column, fold_by_group, sum_selections

from conftest import u64s

#: Past ``u32::MAX``, and 5 modulo 2**32.
WIDE = (1 << 32) + 5
#: The largest u64.
TOP = (1 << 64) - 1
#: Out of the u64 range on either side.
OUT_OF_RANGE = [-1, 1 << 64]


def test_the_column_type_is_u64_and_has_no_u32_alias():
    assert not hasattr(vortex_rdf, "U32Column")
    assert "U64Column" in vortex_rdf.__all__


def test_u64_column_carries_codes_past_u32():
    col = U64Column([WIDE, 0, TOP, WIDE])
    assert len(col) == 4
    assert memoryview(col).nbytes == 32
    assert u64s(col) == [WIDE, 0, TOP, WIDE]
    # Every accepted input form keeps the values whole.
    for form in (col, memoryview(col).cast("Q"), array("Q", [WIDE, 0, TOP, WIDE]), bytes(memoryview(col))):
        assert u64s(U64Column(form)) == [WIDE, 0, TOP, WIDE]
    # The kernels carry them through.
    assert u64s(col.distinct()) == [WIDE, 0, TOP]
    values, counts = col.value_counts()
    assert (u64s(values), u64s(counts)) == ([WIDE, 0, TOP], [2, 1, 1])
    assert u64s(col.take([2, 0, 3])) == [TOP, WIDE, WIDE]
    left, right = col.join_indices(U64Column([TOP, WIDE, 5]))
    assert list(zip(u64s(left), u64s(right))) == [(0, 1), (2, 0), (3, 1)]
    assert col.join_count(U64Column([TOP, WIDE, 5])) == 3
    left, right = U64Column([TOP, WIDE, 5]).groups().join(col)
    assert list(zip(u64s(left), u64s(right))) == [(0, 1), (2, 0), (3, 1)]
    keys = U64Column([TOP, WIDE, 5])
    gathered = keys.groups().gather(col, [col], [keys])
    assert [u64s(c) for c in gathered] == [[WIDE, TOP, WIDE]] * 2
    # A code that narrows to 5 does not join 5.
    left, _ = U64Column([5]).join_indices([WIDE])
    assert len(left) == 0
    assert U64Column([5]).join_count([WIDE]) == 0
    assert U64Column([WIDE]).groups().count([5]) == 0


#: Every refusal of a buffer whose items are no u64s names the view to use.
CAST_Q = re.escape('cast("Q")')


def _code_takers(store):
    """Each binding that takes codes or indices, as a call on them."""
    term_dict = store.term_dict()
    column = U64Column([1, 2, 3])
    groups = column.groups()
    values = array("q", [1, 2, 3])
    return {
        "U64Column": U64Column,
        "decode_many": term_dict.decode_many,
        "filter_codes": lambda codes: term_dict.filter_codes("is_iri", "", codes),
        "values_of_codes": lambda codes: term_dict.values_of_codes("int", codes),
        "keep": lambda codes: store.count_quads(keep={"s": codes}),
        "take": column.take,
        "join_indices": column.join_indices,
        "join_count": column.join_count,
        "groups.count": groups.count,
        "groups.join": groups.join,
        "groups.gather": lambda codes: groups.gather(codes, [], []),
        "group_ids": column.group_ids,
        "fold_by_group.group_ids": lambda ids: fold_by_group(values, ids, 3),
        "sum_selections.rows": lambda rows: sum_selections(values, rows, [0, 2]),
        "sum_selections.offsets": lambda offsets: sum_selections(values, [0, 1], offsets),
    }


#: Buffers whose items are no u64 codes — the stale ``cast("I")`` view of a
#: column, which splits each code in two, other 4-byte items, 2-byte items,
#: 8-byte floats and signed bytes — each built fresh.
NOT_U64 = {
    "cast-I-view": lambda: memoryview(U64Column([WIDE, 1])).cast("I"),
    "array-I": lambda: array("I", [1, 2]),
    "array-i": lambda: array("i", [1, 2]),
    "array-f": lambda: array("f", [1.0, 2.0]),
    "array-H": lambda: array("H", [1, 2]),
    "array-h": lambda: array("h", [1, 2]),
    "array-d": lambda: array("d", [1.0, 2.0]),
    "array-b": lambda: array("b", bytes(8)),
}


@pytest.mark.parametrize("form", NOT_U64)
def test_code_inputs_refuse_buffers_of_other_items(dictionary_store, form):
    # Refused outright: a buffer is never read element by element.
    for name, take in _code_takers(dictionary_store).items():
        with pytest.raises(ValueError, match=CAST_Q):
            take(NOT_U64[form]())
            pytest.fail(f"{name} took {form}")


def test_code_inputs_take_u64s_non_negative_i64s_and_raw_bytes(dictionary_store):
    # Below 2**63, so the signed forms hold them too; a tuple of four is a
    # code set even as a keep.
    values = [WIDE, 0, (1 << 63) - 1, 5]
    raw = array("Q", values).tobytes()
    forms = {
        "U64Column": U64Column(values),
        "cast-Q-view": memoryview(U64Column(values)).cast("Q"),
        "raw-view": memoryview(U64Column(values)),
        "array-Q": array("Q", values),
        "array-q": array("q", values),
        "bytes": raw,
        "bytearray": bytearray(raw),
        "list": list(values),
        "tuple": tuple(values),
    }
    # `L` and `l` are 8 bytes where a C long is.
    if array("L").itemsize == 8:
        forms["array-L"] = array("L", values)
        forms["array-l"] = array("l", values)
    term_dict = dictionary_store.term_dict()
    decoded = term_dict.decode_many(values)
    kept = dictionary_store.count_quads(keep={"s": values})
    for name, form in forms.items():
        assert u64s(U64Column(form)) == values, name
        assert term_dict.decode_many(form) == decoded, name
        assert dictionary_store.count_quads(keep={"s": form}) == kept, name
    assert u64s(U64Column(range(WIDE, WIDE + 3))) == [WIDE, WIDE + 1, WIDE + 2]


def test_code_buffers_read_strided_views_and_either_byte_order():
    values = [WIDE, 2, 3]
    assert u64s(U64Column(memoryview(array("Q", [WIDE, 9, 2, 9, 3]))[::2])) == values
    assert u64s(U64Column(memoryview(array("Q", values[::-1]))[::-1])) == values
    for item in (ctypes.c_uint64.__ctype_le__, ctypes.c_uint64.__ctype_be__):
        view = memoryview((item * 3)(*values))
        assert u64s(U64Column(view)) == values, view.format
    # A ctypes array exports no strides: refused, pointing at the memoryview.
    with pytest.raises(ValueError, match=re.escape("memoryview(obj)")):
        U64Column((ctypes.c_uint64 * 3)(*values))


def test_signed_code_buffers_refuse_a_negative():
    with pytest.raises(ValueError, match="-1"):
        U64Column(array("q", [5, -1]))
    with pytest.raises(ValueError, match=str(-(1 << 63))):
        U64Column(array("q", [-(1 << 63)]))


def test_u64_column_take_refuses_indices_that_would_wrap():
    col = U64Column([10, 20])
    for index in ((1 << 32) + 1, TOP):
        with pytest.raises(IndexError):
            col.take([0, index])


@pytest.mark.parametrize("bad", OUT_OF_RANGE)
def test_u64_column_refuses_values_outside_u64(bad):
    with pytest.raises((ValueError, OverflowError)):
        U64Column([1, bad])
    with pytest.raises((ValueError, OverflowError)):
        U64Column([1]).take([bad])
    with pytest.raises((ValueError, OverflowError)):
        U64Column([1]).join_indices([bad])


def test_u64_column_refuses_a_partial_code():
    # The raw byte view is read as whole u64s.
    with pytest.raises(ValueError, match="u64"):
        U64Column(b"\x01\x02\x03\x04")


def test_match_codes_hands_out_u64_columns(dictionary_store):
    cols = dictionary_store.match_codes()
    assert all(isinstance(col, U64Column) for col in cols)
    assert all(memoryview(col).nbytes == 8 * len(col) for col in cols)
    term_dict = dictionary_store.term_dict()
    rows = sorted(zip(*(term_dict.decode_many(memoryview(col).cast("Q")) for col in cols)))
    assert rows == sorted(dictionary_store.get_quads())


def test_term_dict_takes_codes_past_u32(dictionary_store):
    term_dict = dictionary_store.term_dict()
    n = len(term_dict)
    every = list(range(n))
    wide = [code + (1 << 32) for code in every]
    for code in wide:
        assert term_dict.decode(code) is None
    assert term_dict.decode(TOP) is None
    assert term_dict.decode_many(wide) == [None] * n
    assert term_dict.decode_many(U64Column(wide)) == [None] * n
    assert term_dict.decode_many(array("Q", wide)) == [None] * n
    # The narrow codes still decode, beside the wide ones.
    assert term_dict.decode_many(every + wide) == term_dict.decode_many(every) + [None] * n
    for code in (WIDE, TOP):
        with pytest.raises(ValueError, match=str(code)):
            term_dict.filter_codes("is_iri", "", [code])
        with pytest.raises(ValueError, match=str(code)):
            term_dict.filter_codes("is_iri", "", U64Column([0, code]))


@pytest.mark.parametrize("bad", OUT_OF_RANGE)
def test_term_dict_refuses_codes_outside_u64(dictionary_store, bad):
    term_dict = dictionary_store.term_dict()
    with pytest.raises((ValueError, OverflowError)):
        term_dict.decode(bad)
    with pytest.raises((ValueError, OverflowError)):
        term_dict.decode_many([0, bad])
    with pytest.raises(ValueError):
        term_dict.filter_codes("is_iri", "", [0, bad])


def test_keeps_take_codes_past_u32(dictionary_store):
    term_dict = dictionary_store.term_dict()
    alice = term_dict.encode("<http://ex.org/alice>")
    rows = dictionary_store.count_quads(keep={"s": [alice]})
    assert rows == 2
    wide = alice + (1 << 32)
    for keep in (
        {"s": [wide]},
        {"s": U64Column([wide])},
        {"s": array("Q", [wide])},
        {"s": range(wide, wide + 1)},
        {"s": (wide, wide + 1)},
        {0: (wide, TOP)},
    ):
        assert all(len(col) == 0 for col in dictionary_store.match_codes(keep=keep)), keep
        assert dictionary_store.count_quads(keep=keep) == 0, keep
    # A wide code beside a narrow one admits the narrow one's rows only.
    assert dictionary_store.count_quads(keep={"s": [alice, wide]}) == rows
    assert dictionary_store.count_quads_many([{"keep": {"s": [wide]}}, {"keep": {"s": [alice]}}]) == [0, rows]
    [cols] = dictionary_store.match_codes_many([{"keep": {"s": U64Column([wide])}}])
    assert all(len(col) == 0 for col in cols)


@pytest.mark.parametrize("bad", OUT_OF_RANGE)
def test_keeps_refuse_codes_outside_u64(dictionary_store, bad):
    for keep in ({"s": [0, bad]}, {"s": (0, bad)}, {"s": (bad, 1)}):
        with pytest.raises(ValueError):
            dictionary_store.match_codes(keep=keep)
        with pytest.raises(ValueError):
            dictionary_store.count_quads(keep=keep)
