"""`TermDict.filter_codes_all`: a conjunction of `TermPredicate`s over
candidate codes in one call, answering what the members' own `filter_codes`
answers give combined code by code."""

import itertools

import pytest

from vortex_rdf import TermPredicate, U64Column, VortexRdfStore

from conftest import serialized, u64s

XSD = "http://www.w3.org/2001/XMLSchema#"

#: `(kind, arg, options)` of the members the conjunctions combine: numeric
#: bounds, `num_ne` (which passes IRIs), a language tag, a datatype, a kind
#: and string kinds under their options, a `STR()` prefix among them.
SPECS = [
    ("num_gt", "5", {}),
    ("num_lt", "10", {}),
    ("num_ne", "7", {}),
    ("num_le", f'"12"^^<{XSD}integer>', {}),
    ("num_ge", "1e1", {}),
    ("lang", "en", {}),
    ("datatype", f"{XSD}integer", {}),
    ("is_iri", "", {}),
    ("str_prefix", "http://ex.org/o", {"as_str": True}),
    ("contains", '"b"', {"case": "lower"}),
]


@pytest.fixture(scope="module")
def numbers_path(tmp_path_factory):
    """A Dictionary store whose objects are integers on both sides of the
    members' bounds, numbers of other datatypes, an integer past 64 bits,
    an ill-typed one, strings, tagged literals, IRIs and a blank node."""
    objects = [f'"{i}"^^<{XSD}integer>' for i in range(-3, 40)]
    objects += [
        f'"7.5"^^<{XSD}decimal>',
        f'"1e1"^^<{XSD}double>',
        f'"12"^^<{XSD}int>',
        f'"99999999999999999999"^^<{XSD}integer>',
        f'"x"^^<{XSD}integer>',
        '"abc"',
        '"abc"@en',
        '"Abc"@en-us',
        "<http://ex.org/o1>",
        "<http://ex.org/zz>",
        "_:b0",
    ]
    lines = [f"<http://ex.org/s> <http://ex.org/p{i}> {o} ." for i, o in enumerate(objects)]
    directory = tmp_path_factory.mktemp("filter-codes-all")
    return serialized(directory, "numbers", lines, layout="dictionary")


@pytest.fixture(params=["file", "in-memory"])
def term_dict(request, numbers_path):
    store = VortexRdfStore(numbers_path, in_memory=request.param == "in-memory")
    return store.term_dict()


def _verdicts(term_dict, spec, codes):
    """`{code: True | False | None}` from `filter_codes` over `codes`, None
    for undecided."""
    kind, arg, options = spec
    passed, undecided = (set(u64s(c)) for c in term_dict.filter_codes(kind, arg, codes, **options))
    return {c: True if c in passed else None if c in undecided else False for c in codes}


def _conjunction(answers, codes):
    """`(passed, undecided)` of the three-valued conjunction of `answers`."""
    passed, undecided = [], []
    for code in codes:
        verdicts = [answer[code] for answer in answers]
        if any(v is False for v in verdicts):
            continue
        (undecided if any(v is None for v in verdicts) else passed).append(code)
    return passed, undecided


def test_filter_codes_all_is_the_conjunction_of_filter_codes(term_dict):
    every = list(range(len(term_dict)))
    for codes in (every, every[1::2]):
        answers = {spec[:2]: _verdicts(term_dict, spec, codes) for spec in SPECS}
        groups = itertools.chain(
            itertools.permutations(SPECS, 1),
            itertools.permutations(SPECS, 2),
            itertools.combinations(SPECS, 3),
        )
        for specs in groups:
            predicates = [TermPredicate(kind, arg, **options) for kind, arg, options in specs]
            passed, undecided = term_dict.filter_codes_all(predicates, codes)
            want = _conjunction([answers[spec[:2]] for spec in specs], codes)
            assert (u64s(passed), u64s(undecided)) == want, predicates


def test_a_range_in_one_call(term_dict):
    """`?x > 5 && ?x < 10`: the numbers between, by value; the default
    graph's name, no term, and an integer past 64 bits are undecided, every
    other term fails."""
    every = U64Column(range(len(term_dict)))
    range_ = [TermPredicate("num_gt", "5"), TermPredicate("num_lt", "10")]
    passed, undecided = term_dict.filter_codes_all(range_, every)
    assert sorted(term_dict.decode_many(u64s(passed))) == sorted(
        [f'"{i}"^^<{XSD}integer>' for i in (6, 7, 8, 9)] + [f'"7.5"^^<{XSD}decimal>']
    )
    assert term_dict.decode_many(u64s(undecided)) == [
        "",
        f'"99999999999999999999"^^<{XSD}integer>',
    ]


@pytest.mark.parametrize(
    "kind, arg, options",
    [
        ("no_such_kind", "", {}),
        ("datatype", "", {}),
        ("num_lt", "abc", {}),
        ("lang_matches", "", {}),
        ("contains", "not a spelling", {}),
        ("contains", '"a"', {"case": "title"}),
        ("num_lt", "5", {"as_str": True}),
        ("lang", "en", {"case": "lower"}),
        ("contains", '"a"', {"flags": "i"}),
    ],
)
def test_term_predicate_refuses_what_filter_codes_refuses(term_dict, kind, arg, options):
    with pytest.raises(ValueError) as refused:
        term_dict.filter_codes(kind, arg, [], **options)
    with pytest.raises(ValueError) as built:
        TermPredicate(kind, arg, **options)
    assert str(built.value) == str(refused.value)


def test_filter_codes_all_argument_errors(term_dict):
    every = U64Column(range(len(term_dict)))
    gt, lt = TermPredicate("num_gt", "5"), TermPredicate("num_lt", "10")
    with pytest.raises(ValueError):
        term_dict.filter_codes_all([], every)
    # Only TermPredicate objects: no kind name, no mix, no bare str or
    # predicate, nothing that is not iterable.
    for predicates in (["num_lt"], [gt, "x"], [gt, None], "num_lt", "", gt, 5, None):
        with pytest.raises(TypeError):
            term_dict.filter_codes_all(predicates, every)
    # Candidates are checked as `filter_codes` checks them.
    n = len(term_dict)
    for codes in ([3, 1], [1, 1], [n], [n - 1, 0], [-1], "abc", None):
        with pytest.raises(ValueError) as refused:
            term_dict.filter_codes("num_gt", "5", codes)
        with pytest.raises(ValueError) as all_refused:
            term_dict.filter_codes_all([gt, lt], codes)
        assert str(all_refused.value) == str(refused.value)
    # No candidates are two empty columns.
    assert [len(c) for c in term_dict.filter_codes_all([gt, lt], [])] == [0, 0]
    # Any iterable of predicates: a tuple, a generator.
    want = [u64s(c) for c in term_dict.filter_codes_all([gt, lt], every)]
    for predicates in ((gt, lt), (p for p in (gt, lt))):
        got = term_dict.filter_codes_all(predicates, every)
        assert [u64s(c) for c in got] == want


@pytest.mark.parametrize(("kind", "arg", "options"), SPECS)
def test_a_term_predicate_reads_back_its_arguments(term_dict, kind, arg, options):
    """A predicate keeps its arguments as given, read-only, so a recorded
    call can be built again: the same predicate, the same answers."""
    predicate = TermPredicate(kind, arg, **options)
    given = {"flags": "", "case": None, "as_str": False, **options}
    assert (predicate.kind, predicate.arg) == (kind, arg)
    assert (predicate.flags, predicate.case, predicate.as_str) == (
        given["flags"],
        given["case"],
        given["as_str"],
    )
    with pytest.raises(AttributeError):
        predicate.kind = "num_gt"  # ty: ignore[invalid-assignment]
    again = TermPredicate(
        predicate.kind,
        predicate.arg,
        flags=predicate.flags,
        case=predicate.case,
        as_str=predicate.as_str,
    )
    codes = U64Column(range(len(term_dict)))
    assert repr(again) == repr(predicate)
    assert [u64s(c) for c in term_dict.filter_codes_all([again], codes)] == [
        u64s(c) for c in term_dict.filter_codes_all([predicate], codes)
    ]


def test_term_predicate_repr():
    assert repr(TermPredicate("num_lt", "5")) == f'TermPredicate(num_lt("5"^^<{XSD}integer>))'
    assert (
        repr(TermPredicate("contains", '"b"', case="upper", as_str=True))
        == 'TermPredicate(contains("b" [upper] [str]))'
    )
