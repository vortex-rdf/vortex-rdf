"""The dictionary's order read through `TermDict`: its type sections, a
predicate's verdicts as code ranges, those ranges as a keep, and the value
columns by code. Every literal is worked out by hand from the typed terms
(`conftest.TYPED_TERMS`) and docs/file-format.md section 5.1; core's
`dictionary_handle` tests hold the Rust handle to the same ones."""

import decimal
import gc
import io
import sys
import threading
from array import array
from concurrent.futures import ThreadPoolExecutor

import pytest

from vortex_rdf import TermPredicate, U64Column, VortexRdfStore

from conftest import u64s

XSD = "http://www.w3.org/2001/XMLSchema#"
V = "<http://ex.org/v>"

#: Each section's index, class, label, columns, codes, valued codes, tail and
#: whether a fraction is long.
SECTIONS = [
    (0, "default-graph", "", (), (0, 1), (0, 0), (0, 1), False),
    (1, "string", "", (), (1, 2), (1, 2), (2, 2), False),
    (2, "lang-string", "en", (), (2, 3), (2, 3), (3, 3), False),
    (3, "lang-string", "en-gb", (), (3, 4), (3, 4), (4, 4), False),
    (4, "lang-string", "ko", (), (4, 5), (4, 5), (5, 5), False),
    (5, "boolean", XSD + "boolean", ("boolean",), (5, 8), (5, 7), (7, 8), False),
    (6, "numeric", XSD + "decimal", ("decimal",), (8, 11), (8, 11), (11, 11), True),
    (7, "numeric", XSD + "double", ("double",), (11, 13), (11, 12), (12, 13), False),
    (8, "numeric", XSD + "float", ("float",), (13, 14), (13, 14), (14, 14), False),
    (9, "numeric", XSD + "integer", ("int",), (14, 20), (14, 19), (19, 20), False),
    (10, "temporal", XSD + "date", ("date",), (20, 21), (20, 21), (21, 21), False),
    (11, "temporal", XSD + "dateTime", ("datetime",), (21, 22), (21, 22), (22, 22), False),
    (
        12,
        "temporal-zoned",
        XSD + "date",
        ("date", "tz_offset"),
        (22, 24),
        (22, 24),
        (24, 24),
        False,
    ),
    (
        13,
        "temporal-zoned",
        XSD + "dateTime",
        ("datetime", "tz_offset"),
        (24, 25),
        (24, 25),
        (25, 25),
        False,
    ),
    (14, "datatype", "http://ex.org/USD", ("number",), (25, 26), (25, 26), (26, 26), False),
    (15, "iri", "", (), (26, 53), (26, 53), (53, 53), False),
    (16, "blank", "", (), (53, 54), (53, 54), (54, 54), False),
]

#: Ranges of codes read from each value column of plain numbers: the column,
#: the codes, the buffer's format, the raw values and which rows hold one.
VALUES = [
    ("boolean", (5, 8), "?", [False, True, False], [1, 1, 0]),
    ("int", (14, 20), "q", [-7, 9, 10, 10, 9007199254740993, 0], [1, 1, 1, 1, 1, 0]),
    ("double", (11, 13), "d", [15.0, 0.0], [1, 0]),
    ("float", (13, 14), "f", [2.5], [1]),
    ("number", (25, 26), "d", [12.5], [1]),
    ("date", (20, 25), "i", [14050, 0, 14049, 14050, 0], [1, 0, 1, 1, 0]),
    ("datetime", (20, 25), "q", [0, 1213920000000000, 0, 0, 1213920000000000], [0, 1, 0, 0, 1]),
    ("tz_offset", (20, 25), "h", [0, 0, -600, 840, 120], [0, 0, 1, 1, 1]),
]


def fields(section):
    """A `TypeSection` as a row of `SECTIONS`."""
    return (
        section.index,
        section.term_class,
        section.label,
        section.columns,
        section.codes,
        section.valued,
        section.tail,
        section.has_long_fractions,
    )


def indexes(sections):
    return [section.index for section in sections]


def codes_of(ranges):
    """The codes of a list of half-open ranges, as a set."""
    return {code for lo, hi in ranges for code in range(lo, hi)}


def test_sections_are_the_dictionarys(typed_store):
    sections = typed_store.term_dict().sections()
    assert [fields(s) for s in sections] == SECTIONS
    assert len(sections) == 17
    for s in sections:
        assert s.column == (s.columns[0] if s.columns else None)


def test_a_section_is_a_value(typed_store):
    """Two reads of a section are equal and hash alike, two sections differ,
    and a section and the list of them print their class and state."""
    sections = typed_store.term_dict().sections()
    first, again = list(sections), list(typed_store.term_dict().sections())
    assert first == again
    assert len(set(first + again)) == 17
    assert first[0] != first[1]
    assert repr(sections) == "TypeSections(len=17)"
    assert repr(first[9]) == (
        f'TypeSection(index=9, term_class="numeric", label="{XSD}integer", columns=("int",), '
        "codes=(14, 20), valued=(14, 19), tail=(19, 20), has_long_fractions=False)"
    )
    assert 'columns=("date", "tz_offset")' in repr(first[12])
    assert "columns=()" in repr(first[0])


def test_a_section_is_found_by_code_label_class_and_language(typed_store):
    sections = typed_store.term_dict().sections()
    assert sections.section_of_code(18).index == 9
    assert sections.section_of_code(54) is None
    assert sections.section_of_code(VortexRdfStore.ABSENT) is None
    for code in (-1, 1 << 64):
        with pytest.raises(OverflowError):
            sections.section_of_code(code)

    assert sections.find("temporal-zoned", XSD + "date").index == 12
    assert sections.find("numeric", XSD + "byte") is None
    assert indexes(sections.sections_of_class("numeric")) == [6, 7, 8, 9]
    assert sections.sections_of_class("foreign") == []
    for name, lookup in [
        ("numbers", lambda: sections.find("numbers", "")),
        ("Numeric", lambda: sections.sections_of_class("Numeric")),
    ]:
        with pytest.raises(ValueError) as refusal:
            lookup()
        # Every class core has: the stub's `TypeSections` lists them too.
        assert str(refusal.value) == (
            f'unknown term class "{name}": expected default-graph, string, lang-string, boolean, '
            "numeric, temporal, temporal-zoned, datatype, malformed, iri, blank or foreign"
        )

    for language, passed, undecided in [
        ("en", [2, 3], []),
        ("EN", [2, 3], []),
        ("*", [2, 3, 4], []),
        ("en-*", [], [2, 3, 4]),
    ]:
        matched = sections.lang_range(language)
        assert tuple(map(indexes, matched)) == (passed, undecided), language


def test_filter_ranges_are_the_dictionarys(typed_store):
    d = typed_store.term_dict()
    assert d.filter_ranges("num_lt", "10") == ([(8, 10), (13, 16)], [(0, 1), (12, 13), (19, 20)])
    assert d.filter_ranges("date_ge", "2008-06-20") == ([(20, 21)], [(0, 1), (22, 24)])
    assert d.filter_ranges("datetime_eq", "2008-06-20T00:00:00Z") == (
        [(24, 25)],
        [(0, 1), (21, 22)],
    )
    assert d.filter_ranges("lang_matches", "en") == ([(2, 4)], [(0, 1)])
    assert d.filter_ranges("strstarts", '"http://ex.org/s"', as_str=True) == (
        [(26, 52)],
        [(0, 26), (53, 54)],
    )

    bounds = [TermPredicate("num_ge", "2"), TermPredicate("num_lt", "10")]
    both = ([(13, 14), (15, 16)], [(0, 1), (12, 13), (19, 20)])
    assert d.filter_ranges_all(bounds) == both
    assert d.filter_ranges_all(bound for bound in bounds) == both


@pytest.mark.parametrize(
    ("kind", "arg"),
    [
        ("num_lt", "10"),
        ("num_ne", "10"),
        ("date_ge", "2008-06-20"),
        ("datetime_ne", "2008-06-20T00:00:00Z"),
        ("is_literal", ""),
        ("is_iri", ""),
        ("lang", "en"),
        ("lang_matches", "*"),
        ("contains", '"o"'),
        ("regex", "^c"),
    ],
)
def test_filter_ranges_decide_as_filter_codes_does(typed_store, kind, arg):
    """A code in a passed range passes `filter_codes`, one in neither list
    fails it, and what `filter_codes` leaves undecided is in an undecided
    range."""
    d = typed_store.term_dict()
    passed_codes, undecided_codes = map(codes_of, d.filter_ranges(kind, arg))
    passed, undecided = (set(u64s(col)) for col in d.filter_codes(kind, arg, range(54)))
    assert passed_codes <= passed
    assert undecided <= undecided_codes
    assert passed - undecided_codes == passed_codes


def test_filter_ranges_refuse_what_filter_codes_refuses(typed_store):
    d = typed_store.term_dict()
    for kind, arg, options in [
        ("num_about", "5", {}),
        ("num_lt", "abc", {}),
        ("num_lt", "5", {"flags": "i"}),
    ]:
        with pytest.raises(ValueError) as of_codes:
            d.filter_codes(kind, arg, [], **options)
        with pytest.raises(ValueError) as of_ranges:
            d.filter_ranges(kind, arg, **options)
        assert str(of_ranges.value) == str(of_codes.value)

    with pytest.raises(ValueError, match="filter_ranges_all needs at least one predicate"):
        d.filter_ranges_all([])
    for predicates in ("num_lt", ["num_lt"]):
        with pytest.raises(TypeError):
            d.filter_ranges_all(predicates)


def test_a_filter_is_kept_from_its_ranges_alone(typed_store):
    store = typed_store
    passed, _ = store.term_dict().filter_ranges("num_lt", "10")
    assert sorted(u64s(store.match_codes(p=V, keep={"o": passed})[2])) == [8, 9, 13, 14, 15]
    assert store.count_quads(p=V, keep={"o": passed}) == 5
    assert store.count_quads_many([{"p": V, "keep": {"o": passed}}]) == [5]


def test_a_keep_takes_ranges_in_any_order(typed_store):
    for keep, count in [
        ([range(13, 16), (8, 10)], 5),
        ([(8, 9), (8, 10), (13, 16), (20, 20)], 5),
        ([(13, 16), (8, 10)], 5),
        ([(10, 8), (13, 16)], 3),
        ([], 0),
        ([(5, 5)], 0),
        ((8, 10), 2),
    ]:
        assert typed_store.count_quads(p=V, keep={"o": keep}) == count, keep


def raw(values):
    """The raw values of a `CodeValues`, a null row's 0 or `False` included."""
    return memoryview(values).cast(values.format).tolist()


@pytest.mark.parametrize(
    ("column", "codes", "fmt", "items", "validity"), VALUES, ids=[row[0] for row in VALUES]
)
def test_values_of_a_range_are_the_columns(typed_store, column, codes, fmt, items, validity):
    d = typed_store.term_dict()
    for spelled in (codes, range(*codes)):
        v = d.values_of_range(column, spelled)
        assert v.column == column
        assert v.format == fmt
        assert raw(v) == items
        assert list(map(type, raw(v))) == list(map(type, items))
        assert isinstance(v.validity, bytes)
        assert list(v.validity) == validity
        assert len(v) == len(items)
        listed = [item if valid else None for item, valid in zip(items, validity)]
        assert v.to_list() == listed
        assert list(map(type, v.to_list())) == list(map(type, listed))
        assert v.precision is None
        assert v.scale is None
        assert repr(v) == f'CodeValues(column="{column}", len={len(items)})'
        with memoryview(v) as view:
            assert view.readonly
        with pytest.raises(TypeError, match="read-write bytes-like object"):
            io.BytesIO(bytes(64)).readinto(v)
        assert raw(v) == items


def test_values_of_codes_follow_the_list(typed_store):
    d = typed_store.term_dict()
    codes = [18, 14, 18, 19, 0]
    for form in (codes, U64Column(codes), array("Q", codes)):
        v = d.values_of_codes("int", form)
        assert v.to_list() == [9007199254740993, -7, 9007199254740993, None, None]
        assert raw(v) == [9007199254740993, -7, 9007199254740993, 0, 0]
        assert list(v.validity) == [1, 1, 1, 0, 0]

    none = d.values_of_codes("int", [])
    assert len(none) == 0
    assert (none.to_list(), raw(none), none.validity) == ([], [], b"")


def test_a_decimal_is_exact(typed_store):
    """A decimal past 64 bits crosses whole, as two words a row and as a
    `Decimal`, whatever the precision of the caller's decimal context."""
    v = typed_store.term_dict().values_of_range("decimal", (8, 11))
    assert (v.column, v.format, len(v)) == ("decimal", "q", 3)
    assert (v.precision, v.scale) == (22, 2)
    assert list(v.validity) == [1, 1, 1]
    spelled = ["-0.50", "1.25", "99999999999999999999.50"]
    assert [str(x) for x in v.to_list()] == spelled
    with decimal.localcontext() as context:
        context.prec = 3
        assert [str(x) for x in v.to_list()] == spelled
    assert len(bytes(v)) == 48
    assert int.from_bytes(bytes(v)[32:48], sys.byteorder, signed=True) == 9999999999999999999950


@pytest.mark.skipif(sys.byteorder == "big", reason="the words are in the host's byte order")
def test_a_decimal_is_two_words_low_first(typed_store):
    v = typed_store.term_dict().values_of_range("decimal", (8, 11))
    assert raw(v) == [-50, -1, 125, 0, 1864712049423024078, 542]


def test_a_column_no_term_fills_is_all_null(dictionary_store):
    d = dictionary_store.term_dict()
    v = d.values_of_range("decimal", (0, len(d)))
    assert v.to_list() == [None] * len(d)
    assert (v.precision, v.scale) == (1, 0)
    assert raw(v) == [0, 0] * len(d)

    v = d.values_of_range("tz_offset", (0, len(d)))
    assert v.to_list() == [None] * len(d)
    assert (v.precision, v.scale) == (None, None)


def test_values_refuse_what_the_dictionary_refuses(typed_store):
    d = typed_store.term_dict()
    # Core's own messages, under the prefix its `InvalidInput` prints.
    outside = "Invalid input: code 54 is outside the dictionary (54 terms)"
    reversed_range = "Invalid input: the code range 5..3 ends before it starts"
    shape = "codes is a code range: a range with step 1, or a 2-tuple (lo, hi)"
    # Every column core has: the stub's `CodeValues` lists them too.
    unknown = (
        'unknown value column "ints": expected boolean, int, decimal, float, double, number, '
        "datetime, date or tz_offset"
    )
    for read, message in [
        (lambda: d.values_of_codes("int", [54]), outside),
        (lambda: d.values_of_range("int", (0, 55)), outside),
        (lambda: d.values_of_range("int", (5, 3)), reversed_range),
        (lambda: d.values_of_codes("ints", []), unknown),
        (lambda: d.values_of_range("ints", (0, 0)), unknown),
        (lambda: d.values_of_range("int", [1, 2]), shape),
        (lambda: d.values_of_range("int", "12"), shape),
        (lambda: d.values_of_range("int", (1, 2, 3)), shape),
        (lambda: d.values_of_range("int", range(0, 4, 2)), "a code range must have step 1"),
    ]:
        with pytest.raises(ValueError) as refusal:
            read()
        assert str(refusal.value) == message
    with pytest.raises(ValueError, match="codes is a U64Column"):
        d.values_of_codes("int", [-1])

    past = d.values_of_range("int", (54, 54))
    assert (len(past), past.to_list()) == (0, [])


def test_values_outlive_their_store(typed_file):
    """The dictionary, its sections, the values and a view of them each keep
    what they read alive."""
    for in_memory in (False, True):
        store = VortexRdfStore(typed_file, in_memory=in_memory)
        d = store.term_dict()
        sections = d.sections()
        del store
        gc.collect()
        assert [fields(s) for s in sections] == SECTIONS
        assert sections.section_of_code(18).index == 9
        assert d.filter_ranges("date_ge", "2008-06-20") == ([(20, 21)], [(0, 1), (22, 24)])

        numbers = d.values_of_range("int", (14, 20))
        flags = d.values_of_range("boolean", (5, 8))
        del d, sections
        gc.collect()
        assert numbers.to_list() == [-7, 9, 10, 10, 9007199254740993, None]
        views = [memoryview(v).cast(v.format) for v in (numbers, flags)]
        del numbers, flags
        gc.collect()
        assert views[0].tolist() == [-7, 9, 10, 10, 9007199254740993, 0]
        assert views[1].tolist() == [False, True, False]


def test_threads_share_a_dictionary(typed_store):
    d = typed_store.term_dict()
    start = threading.Barrier(8)

    def rounds(_):
        start.wait()
        return [
            (d.values_of_range("int", (14, 20)).to_list(), d.filter_ranges("num_lt", "10"))
            for _ in range(50)
        ]

    expected = (
        [-7, 9, 10, 10, 9007199254740993, None],
        ([(8, 10), (13, 16)], [(0, 1), (12, 13), (19, 20)]),
    )
    with ThreadPoolExecutor(max_workers=8) as pool:
        for answers in pool.map(rounds, range(8)):
            assert answers == [expected] * 50
