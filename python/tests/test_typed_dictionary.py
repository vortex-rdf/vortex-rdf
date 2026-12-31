"""The dictionary's order read through `TermDict`: its type sections, a
predicate's verdicts as code ranges, and those ranges as a keep. Every
literal is worked out by hand from the typed terms (`conftest.TYPED_TERMS`)
and docs/file-format.md section 5.1; core's `dictionary_handle` tests hold
the Rust handle to the same ones."""

import pytest

from vortex_rdf import TermPredicate, VortexRdfStore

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
        ([], 0),
        ([(5, 5)], 0),
        ((8, 10), 2),
    ]:
        assert typed_store.count_quads(p=V, keep={"o": keep}) == count, keep
