"""The kernels of a grouped aggregate: the group ids of key columns, the fold
of a value column by them, and sums over row selections. The rules are core's;
these tests pin what crosses the boundary: every value type in, every partial
and sum out, and the refusals. Then the two reads of a pattern's column, its
code bounds and its value counts."""

import ctypes
import decimal
import gc
import sys
from array import array
from collections import Counter
from decimal import Decimal

import pytest

from vortex_rdf import (
    CancelToken,
    Cancelled,
    GroupFold,
    SelectionSums,
    U64Column,
    ValueSums,
    VortexRdfError,
    VortexRdfStore,
    fold_by_group,
    sum_selections,
)

from conftest import REPEATS, serialized, u64s

#: The predicate of every triple of `REPEATS` and of the typed terms.
V = "<http://ex.org/v>"
#: The least and the greatest row of a group with no value.
NO_ROW = 2**64 - 1


def partials(fold):
    """The counts, nulls, least and greatest rows of a `GroupFold`."""
    return tuple(u64s(column) for column in (fold.counts, fold.nulls, fold.least, fold.greatest))


def in_one_group(values, **options):
    """`values`, of a known length, folded as one group."""
    return fold_by_group(values, [0] * len(values), 1, **options)


def test_group_ids_number_the_groups_as_first_seen():
    column = U64Column([5, 3, 5, 9, 3, 5])
    ids, first_rows = column.group_ids()
    assert isinstance(ids, U64Column) and isinstance(first_rows, U64Column)
    assert (u64s(ids), u64s(first_rows)) == ([0, 1, 0, 2, 1, 0], [0, 1, 3])
    ids, first_rows = column.group_ids([1, 1, 2, 1, 1, 1])
    assert (u64s(ids), u64s(first_rows)) == ([0, 1, 2, 3, 1, 0], [0, 1, 2, 3])
    ids, first_rows = U64Column([]).group_ids([])
    assert (len(ids), len(first_rows)) == (0, 0)
    with pytest.raises(ValueError, match="^group_ids columns differ in length$"):
        column.group_ids([1, 2])


#: A fold of each value column: the column, its codes, a group id a row, the
#: number of groups, then the counts, nulls, least rows, greatest rows and
#: sums, and the sums' buffer format.
FOLDS = [
    (
        "int",
        (14, 20),
        [0, 1, 0, 1, 0, 1],
        3,
        ([3, 2, 0], [0, 1, 0], [0, 1, NO_ROW], [4, 3, NO_ROW]),
        [9007199254740996, 19, 0],
        "q",
    ),
    (
        "decimal",
        (8, 11),
        [0] * 3,
        1,
        ([3], [0], [0], [2]),
        [Decimal("100000000000000000000.25")],
        "q",
    ),
    ("boolean", (5, 8), [0] * 3, 1, ([2], [1], [0], [1]), None, None),
    ("date", (20, 25), [0] * 5, 1, ([3], [2], [2], [0]), None, None),
    ("tz_offset", (20, 25), [0] * 5, 1, ([3], [2], [2], [3]), None, None),
    ("datetime", (20, 25), [0] * 5, 1, ([2], [3], [1], [1]), [2427840000000000], "q"),
    ("double", (11, 13), [0] * 2, 1, ([1], [1], [0], [0]), [15.0], "d"),
    ("float", (13, 14), [0], 1, ([1], [0], [0], [0]), [2.5], "f"),
]


@pytest.mark.parametrize(
    ("column", "codes", "group_ids", "groups", "expected", "sums", "fmt"),
    FOLDS,
    ids=[row[0] for row in FOLDS],
)
def test_a_fold_of_each_value_column(
    typed_store, column, codes, group_ids, groups, expected, sums, fmt
):
    values = typed_store.term_dict().values_of_range(column, codes)
    fold = fold_by_group(values, group_ids, groups)
    assert isinstance(fold, GroupFold)
    assert partials(fold) == expected
    assert fold.overflowed == bytes(groups)
    assert len(fold) == groups
    assert repr(fold) == f"GroupFold(len={groups})"
    if sums is None:
        assert fold.sums is None
        return
    assert isinstance(fold.sums, ValueSums)
    with decimal.localcontext() as context:
        context.prec = 3
        listed = fold.sums.to_list()
    assert listed == sums
    assert list(map(type, listed)) == list(map(type, sums))
    assert fold.sums.format == fmt
    assert fold.sums.scale == values.scale == (2 if column == "decimal" else None)
    assert len(fold.sums) == groups
    assert repr(fold.sums) == f'ValueSums(format="{fmt}", len={groups})'
    with memoryview(fold.sums) as view:
        assert view.readonly
        if column == "decimal":
            words = [1864712049423024153, 542]  # The low word, then the high.
            assert view.cast("q").tolist() == (words if sys.byteorder == "little" else words[::-1])
        else:
            assert view.cast(fmt).tolist() == sums


@pytest.mark.parametrize("item", ["q", "l", "d", "f", "i", "h"])
def test_a_fold_takes_a_buffer_of_each_format(item):
    values = array(item, [3, 1, 2])
    fold = in_one_group(values)
    assert partials(fold) == ([3], [0], [1], [0])
    if item in "qdf" or (item == "l" and values.itemsize == 8):
        assert fold.sums.to_list() == [6]
        assert fold.sums.format == ("q" if item == "l" else item)
    else:
        assert fold.sums is None


def test_a_fold_takes_booleans_strided_views_and_either_byte_order():
    flags = in_one_group(memoryview(b"\0\1").cast("?"))
    assert (partials(flags), flags.sums) == (([2], [0], [0], [1]), None)
    reverse = in_one_group(memoryview(array("q", [3, 1, 2]))[::-1])
    assert (partials(reverse), reverse.sums.to_list()) == (([3], [0], [1], [2]), [6])
    for item, sums in [
        (ctypes.c_int64, [6]),
        (ctypes.c_double, [6.0]),
        (ctypes.c_float, [6.0]),
        (ctypes.c_int32, None),
        (ctypes.c_int16, None),
    ]:
        for ordered in (item.__ctype_le__, item.__ctype_be__):
            view = memoryview((ordered * 3)(3, 1, 2))
            fold = in_one_group(view)
            assert partials(fold) == ([3], [0], [1], [0]), view.format
            assert (fold.sums and fold.sums.to_list()) == sums, view.format


def test_a_fold_of_no_row():
    fold = fold_by_group(array("d"), [], 2)
    assert partials(fold) == ([0, 0], [0, 0], [NO_ROW] * 2, [NO_ROW] * 2)
    assert fold.sums.to_list() == [0.0, 0.0]
    fold = fold_by_group(array("q"), [], 0)
    assert (len(fold), fold.sums.to_list(), fold.overflowed) == (0, [], b"")


def test_validity_marks_the_nulls_of_a_buffer():
    values = array("q", [0, 5])
    # Any non-zero byte marks a value.
    for validity in (b"\0\1", bytearray(b"\0\2"), memoryview(b"\0\1").cast("?"), array("b", [0, -1])):
        fold = in_one_group(values, validity=validity)
        assert partials(fold) == ([1], [1], [1], [1])
        sums = sum_selections(values, [0, 1], [0, 2], validity=validity)
        assert (u64s(sums.counts), u64s(sums.nulls), sums.sums.to_list()) == ([1], [1], [5])


def test_a_nan_is_a_null():
    fold = in_one_group(array("d", [float("nan"), 5.0]))
    assert (partials(fold), fold.sums.to_list()) == (([1], [1], [1], [1]), [5.0])


def test_selections_sum_a_list_or_every_row_but_one(typed_store):
    values = typed_store.term_dict().values_of_range("int", (14, 20))
    listed = sum_selections(values, [0, 2, 2, 5], [0, 2, 3, 4, 4])
    assert isinstance(listed, SelectionSums)
    assert (u64s(listed.counts), u64s(listed.nulls)) == ([2, 1, 0, 0], [0, 0, 1, 0])
    assert listed.sums.to_list() == [3, 10, 0, 0]
    assert listed.overflowed == b"\0\0\0\0"
    assert (len(listed), repr(listed)) == (4, "SelectionSums(len=4)")

    others = sum_selections(values, [4, 5, 0], [0, 2, 3, 3], all_but=True)
    assert (u64s(others.counts), u64s(others.nulls)) == ([4, 4, 5], [0, 1, 1])
    assert others.sums.to_list() == [22, 9007199254741022, 9007199254741015]


def test_selections_of_a_decimal_keep_its_scale(typed_store):
    values = typed_store.term_dict().values_of_range("decimal", (8, 11))
    sums = sum_selections(values, [0, 1], [0, 2]).sums
    assert (sums.scale, sums.to_list()) == (2, [Decimal("0.75")])


def test_an_overflow_is_flagged():
    values = array("q", [2**63 - 1, 1])
    for partial in (in_one_group(values), sum_selections(values, [0, 1], [0, 2])):
        assert partial.sums.to_list() == [-(2**63)]
        assert partial.overflowed == b"\1"


THREE = array("q", [1, 2, 3])
SIX = array("q", range(6))


@pytest.mark.parametrize(
    ("call", "message"),
    [
        (
            lambda: fold_by_group(THREE, [0] * 3, 1, validity=b"\1\1"),
            "the validity has 2 rows, the values 3",
        ),
        (lambda: fold_by_group(THREE, [0, 0], 1), "the group ids have 2 rows, the values 3"),
        (
            lambda: fold_by_group(THREE, [0, 3, 1], 3),
            "row 1 has group id 3, where there are 3 groups",
        ),
        (
            lambda: fold_by_group(array("q"), [], 2**62),
            "cannot hold the partials of 4611686018427387904 groups",
        ),
        (
            lambda: sum_selections(SIX, [], []),
            "the offsets are empty: n selections have n + 1 offsets",
        ),
        (lambda: sum_selections(SIX, [0], [1, 1]), "the offsets start at 1, not at 0"),
        (
            lambda: sum_selections(SIX, [0, 1], [0, 2, 1, 2]),
            "the offset at position 2 is below the one before it",
        ),
        (
            lambda: sum_selections(SIX, [0, 1, 2, 3], [0, 3]),
            "the offsets end at 3, where 4 rows are listed",
        ),
        (
            lambda: sum_selections(SIX, [0, 6], [0, 2]),
            "the listed row at position 1 is 6, where the values have 6 rows",
        ),
        (
            lambda: sum_selections(SIX, [2, 2], [0, 2], all_but=True),
            "the listed row at position 1 is not above the one before it, "
            "as every row but a list needs",
        ),
    ],
)
def test_folds_refuse_what_core_refuses(call, message):
    with pytest.raises(ValueError) as refusal:
        call()
    assert str(refusal.value) == message


def test_folds_refuse_what_is_no_column_of_values(typed_store):
    code_values = typed_store.term_dict().values_of_range("int", (14, 20))
    calls = [
        lambda values, **options: fold_by_group(values, [0], 1, **options),
        lambda values, **options: sum_selections(values, [0], [0, 1], **options),
    ]
    for call in calls:
        # Unsigned items, the raw view of a `CodeValues` first, and widths no
        # value has.
        for values in (
            memoryview(code_values),
            b"\1",
            array("I", [1]),
            array("Q", [1]),
            array("b", [1]),
        ):
            with pytest.raises(ValueError, match="pass a CodeValues itself, or a buffer of format"):
                call(values)
        # A ctypes array exports no strides.
        with pytest.raises(ValueError, match=r"memoryview\(obj\)"):
            call((ctypes.c_int64 * 1)(1))
        with pytest.raises(TypeError, match="list"):
            call([1])
        with pytest.raises(ValueError, match="a CodeValues has its own validity"):
            call(code_values, validity=bytes(6))
        with pytest.raises(ValueError, match="2-byte items"):
            call(array("q", [1]), validity=array("h", [1]))
        with pytest.raises(TypeError, match="list"):
            call(array("q", [1]), validity=[1])


def test_a_fold_outlives_its_values(typed_file):
    for in_memory in (False, True):
        store = VortexRdfStore(typed_file, in_memory=in_memory)
        d = store.term_dict()
        values = d.values_of_range("int", (14, 20))
        fold = fold_by_group(values, [0, 1, 0, 1, 0, 1], 3)
        view = memoryview(fold.sums).cast("q")
        least = memoryview(fold.least).cast("Q")
        del store, d, values, fold
        gc.collect()
        assert view.tolist() == [9007199254740996, 19, 0]
        assert least.tolist() == [0, 1, NO_ROW]


def counted(store, *pattern, **options):
    """`match_value_counts` as two lists, the codes and their counts."""
    codes, counts = store.match_value_counts(*pattern, **options)
    assert isinstance(codes, U64Column) and isinstance(counts, U64Column)
    return u64s(codes), u64s(counts)


def test_bounds_and_value_counts_of_the_typed_terms(typed_store):
    store = typed_store
    assert store.match_code_bounds(None, V, column="o") == (1, 53)
    assert counted(store, None, V, column="o") == ([*range(1, 26), 53], [1] * 26)
    assert store.match_code_bounds(None, V, column="o", keep={"o": range(14, 19)}) == (14, 18)
    assert store.match_code_bounds(None, V, column="s") == (26, 51)
    assert store.match_code_bounds(None, V, column="p") == (52, 52)
    assert counted(store, None, V, column="p") == ([52], [26])


def test_bounds_and_value_counts_of_repeated_objects(repeats_store):
    store = repeats_store
    assert store.match_code_bounds(None, V, column="o") == (1, 3)
    assert counted(store, None, V, column="o") == ([1, 2, 3], [4, 4, 4])
    assert store.match_code_bounds(None, V, column="s") == (4, 15)
    kept = {"o": range(2, 4)}
    assert store.match_code_bounds(None, V, column="o", keep=kept) == (2, 3)
    assert counted(store, None, V, column="o", keep=kept) == ([2, 3], [4, 4])
    assert counted(store, None, V, column="o", keep={"s": [5, 7]}) == ([2, 3], [1, 1])
    assert store.match_code_bounds(None, V, column="o", limit=0) is None
    assert counted(store, None, V, column="o", limit=0) == ([], [])


@pytest.mark.parametrize(
    "narrowed",
    [
        {},
        {"p": V},
        {"s": "<http://ex.org/s03>"},
        {"p": V, "offset": 2, "limit": 5},
        {"p": V, "keep": {"o": [(1, 2), (3, 4)]}},
    ],
    ids=["every-quad", "predicate", "subject", "window", "keep"],
)
def test_the_reads_agree_with_match_codes(repeats_store, narrowed):
    rows = repeats_store.match_codes(**narrowed)
    for column, codes in zip("spog", rows):
        expected = sorted(Counter(u64s(codes)).items())
        assert expected, "a case with no row compares nothing"
        bounds = repeats_store.match_code_bounds(**narrowed, column=column)
        assert bounds == (expected[0][0], expected[-1][0]), column
        assert list(zip(*counted(repeats_store, **narrowed, column=column))) == expected, column


def test_a_sum_from_the_value_counts(repeats_store):
    d = repeats_store.term_dict()
    codes, counts = repeats_store.match_value_counts(None, V, column="o")
    values = d.values_of_codes("int", codes).to_list()
    assert sum(value * count for value, count in zip(values, u64s(counts))) == 12
    rows = d.values_of_codes("int", repeats_store.match_codes(None, V)[2])
    assert in_one_group(rows).sums.to_list() == [12]


@pytest.mark.parametrize("read", ["match_code_bounds", "match_value_counts"])
def test_the_reads_refuse(repeats_files, tmp_path, read):
    call = getattr(VortexRdfStore(repeats_files["no-index"]), read)
    with pytest.raises(TypeError, match="column"):
        call(None, V)
    with pytest.raises(ValueError) as refusal:
        call(None, V, column="x")
    assert str(refusal.value) == 'unknown column "x": expected "s", "p", "o" or "g"'
    token = CancelToken()
    token.cancel()
    with pytest.raises(Cancelled):
        call(None, V, column="o", cancel=token)
    strings = VortexRdfStore(serialized(tmp_path, "strings", REPEATS, layout="default"))
    with pytest.raises(VortexRdfError, match="needs the Dictionary layout"):
        getattr(strings, read)(None, V, column="o")
