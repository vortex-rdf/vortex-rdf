import io
import os
import pathlib
import pickle
import re
import shutil
from array import array

import pytest

import vortex_rdf
from vortex_rdf import (
    CancelToken,
    Cancelled,
    JoinTooLarge,
    U64Column,
    VortexRdfError,
    VortexRdfStore,
    serialize_rdf,
)

from conftest import INDEXES, NAME, PATTERNS, serialized, u64s


def test_open_len_and_layout(vortex_files, layout):
    store = VortexRdfStore(vortex_files[layout])
    assert store.layout() == layout
    assert len(store) == 5


def test_open_accepts_str_and_pathlib_path(vortex_files, tmp_path, fixture_nt_path):
    path = vortex_files["default"]
    assert isinstance(path, pathlib.Path)
    assert len(VortexRdfStore(path)) == len(VortexRdfStore(str(path))) == 5
    out = tmp_path / "from-path.vortex"
    serialize_rdf(pathlib.Path(fixture_nt_path), out)
    assert len(VortexRdfStore(out)) == 5


def test_get_quads_patterns(vortex_files, layout):
    store = VortexRdfStore(vortex_files[layout])

    assert len(store.get_quads()) == 5

    names = store.get_quads(p=NAME)
    assert len(names) == 3
    assert all(p == NAME for _, p, _, _ in names)
    # Fixture data is in the default graph, spelled as the empty string.
    assert all(g == "" for *_, g in names)

    bob = store.get_quads(s="<http://ex.org/bob>")
    assert sorted(o for _, _, o, _ in bob) == [
        '"42"^^<http://www.w3.org/2001/XMLSchema#integer>',
        '"Bob"@en',
    ]

    by_object = store.get_quads(o='"Alice"')
    assert by_object == [("<http://ex.org/alice>", NAME, '"Alice"', "")]

    # Language-tagged and typed literal object patterns must match exactly.
    assert store.get_quads(o='"Bob"@en') == [("<http://ex.org/bob>", NAME, '"Bob"@en', "")]
    assert store.get_quads(o='"Bob"') == []
    typed = store.get_quads(o='"42"^^<http://www.w3.org/2001/XMLSchema#integer>')
    assert len(typed) == 1 and typed[0][1] == "<http://ex.org/age>"

    assert store.get_quads(s="<http://ex.org/nobody>") == []


@pytest.mark.parametrize("in_memory", [False, True])
def test_count_quads_agrees_with_get_quads(vortex_files, layout, in_memory):
    """`count_quads` answers from the match's row selection alone -- on a
    file-backed store an object pattern is a pushed-down filter it must still
    evaluate -- and has to agree with materializing the same match."""
    store = VortexRdfStore(vortex_files[layout], in_memory=in_memory)
    for pattern in PATTERNS + (
        {"o": '"Bob"'},
        {"s": "<http://ex.org/bob>", "p": NAME},
        {"s": "<http://ex.org/nobody>"},
    ):
        assert store.count_quads(**pattern) == len(store.get_quads(**pattern)), pattern
    assert store.count_quads() == len(store) == 5


def test_encode_inverts_decode(vortex_files):
    store = VortexRdfStore(vortex_files["dictionary"])
    dictionary = store.term_dict()
    cols = store.match_codes()
    assert dictionary is not None and cols is not None
    for col in cols:
        for code in u64s(col):
            term = dictionary.decode(code)
            assert term is not None
            assert dictionary.encode(term) == code
    assert dictionary.encode("<http://ex.org/nobody>") == VortexRdfStore.ABSENT
    # The default graph is the empty string, a term of the dictionary too.
    assert dictionary.decode(dictionary.encode("")) == ""


@pytest.mark.parametrize("layout", ["default", "typed-object"])
def test_code_path_unavailable_on_other_layouts(vortex_files, layout):
    store = VortexRdfStore(vortex_files[layout])
    assert store.term_dict() is None
    assert store.match_codes() is None


def test_u64_column_buffer_is_zero_copy_view(vortex_files):
    store = VortexRdfStore(vortex_files["dictionary"])
    cols = store.match_codes()
    view = memoryview(cols[0])
    assert view.readonly
    codes = view.cast("Q").tolist()
    with pytest.raises(TypeError, match="read-write bytes-like object"):
        io.BytesIO(bytes(64)).readinto(cols[0])
    assert view.cast("Q").tolist() == codes
    assert view.nbytes == 8 * len(cols[0])
    typed = view.cast("Q")
    assert len(typed) == len(cols[0]) == 5
    # Two views over the same column expose identical memory.
    assert typed.tolist() == memoryview(cols[0]).cast("Q").tolist()


def test_mapped_bulk_reads_decode_through_the_dictionary_handle(tmp_path):
    """A default (mapped) open decodes a bulk result through its file-backed
    dictionary handle, as the in-memory open does: one Python string per
    distinct term across the whole result. The matched-quads fallback decodes
    chunk by chunk, so on a file wider than one chunk (100,000 rows) it would
    hand back one string per chunk for a term spanning them."""
    rows = 100_100  # past one chunk of the file
    lines = [f"<http://ex.org/s{i}> <http://ex.org/p> <http://ex.org/o{i % 7}> ." for i in range(rows)]
    path = serialized(tmp_path, "wide", lines, layout="dictionary")

    # The premise: the file spans more than one chunk. A string-layout store of
    # the same rows is read by the matched-quads fallback, which decodes chunk
    # by chunk and so hands back one predicate string per chunk.
    strings = serialized(tmp_path, "wide-strings", lines, layout="default")
    assert len({id(quad[1]) for quad in VortexRdfStore(strings).get_quads()}) >= 2

    mapped = VortexRdfStore(path)
    loaded = VortexRdfStore(path, in_memory=True)
    assert mapped.term_dict().file_backed and not loaded.term_dict().file_backed

    quads = mapped.get_quads()
    assert len(quads) == rows
    assert len({id(quad[1]) for quad in quads}) == 1  # the one predicate
    assert len({id(quad[2]) for quad in quads}) == 7  # the seven objects
    columns = mapped.match_columns()
    assert [len({id(term) for term in column}) for column in columns[1:3]] == [1, 7]
    assert set(quads) == set(loaded.get_quads())
    assert set(zip(*columns)) == set(quads)


def _assert_file_backed_dictionary(mapped, loaded):
    assert mapped.layout() == "dictionary"
    # The dictionary stays in the file, but the code path still applies:
    # the handle reads the file on demand.
    file_backed = mapped.term_dict()
    assert file_backed is not None and file_backed.file_backed
    in_memory = loaded.term_dict()
    assert in_memory is not None and not in_memory.file_backed
    assert len(file_backed) == len(in_memory)
    assert [u64s(c) for c in mapped.match_codes(p=NAME)] == [
        u64s(c) for c in loaded.match_codes(p=NAME)
    ]
    for pattern in PATTERNS:
        assert sorted(mapped.get_quads(**pattern)) == sorted(loaded.get_quads(**pattern))
        assert mapped.match_columns(**pattern) == loaded.match_columns(**pattern)
        assert mapped.count_quads(**pattern) == loaded.count_quads(**pattern)


def test_file_store_dictionary_is_file_backed(vortex_files):
    """A file store's dictionary stays in the mapped file: the string
    matchers and the code path both decode through a file-backed handle —
    answering like the in-memory load."""
    mapped = VortexRdfStore(vortex_files["dictionary"])
    loaded = VortexRdfStore(vortex_files["dictionary"], in_memory=True)
    _assert_file_backed_dictionary(mapped, loaded)


def test_residency_knobs_are_gone(vortex_files, monkeypatch):
    path = vortex_files["dictionary"]
    with pytest.raises(TypeError):
        VortexRdfStore(path, max_resident_bytes=0)
    with pytest.raises(TypeError):
        VortexRdfStore(path, True)  # in_memory is keyword-only
    monkeypatch.setenv("VORTEX_RDF_DICT_MAX_RESIDENT_BYTES", str(1 << 40))
    assert VortexRdfStore(path).term_dict().file_backed


def test_indexes_round_trip(vortex_files, indexed_files, layout):
    assert VortexRdfStore(vortex_files[layout]).indexes() == []
    for index in INDEXES:
        store = VortexRdfStore(indexed_files[(layout, index)])
        assert store.indexes() == [index]
        assert VortexRdfStore.from_bytes(store.to_bytes()).indexes() == [index]


def test_blank_node_round_trip(vortex_files):
    store = VortexRdfStore(vortex_files["dictionary"])
    rows = store.get_quads(o='"Anon"')
    assert len(rows) == 1
    assert rows[0][0].startswith("_:")


@pytest.mark.parametrize("layout", ["default", "dictionary"])
@pytest.mark.parametrize("matcher", ["get_quads", "iter_quads", "count_quads", "match_columns", "match_codes"])
def test_bad_term_raises_value_error(vortex_files, layout, matcher):
    """All four pattern slots validate on every matcher: a malformed term
    raises ValueError, carrying core's invalid-input message and the slot
    that held the term."""
    match = getattr(VortexRdfStore(vortex_files[layout]), matcher)
    for position, pattern in (
        ("subject", {"s": "not a term"}),
        ("predicate", {"p": '"literals-cannot-be-predicates"'}),
        ("object", {"o": "<http://ex.org/not a valid iri>"}),
        ("object", {"o": '"Bob"@not a language tag'}),
        ("graph", {"g": "<http://ex.org/not a valid iri>"}),
    ):
        with pytest.raises(ValueError, match=rf"^Invalid input: pattern {position}: "):
            match(**pattern)


@pytest.mark.parametrize("in_memory", [False, True], ids=["mapped", "in-memory"])
@pytest.mark.parametrize(
    ("kind", "error"),
    [("missing", FileNotFoundError), ("directory", IsADirectoryError)],
)
def test_an_unopenable_path_raises_its_io_kind_naming_the_path(tmp_path, kind, error, in_memory):
    """Core's `Io` error keeps the kind and the path, whichever way the store opens;
    the binding raises the `OSError` subclass the kind names."""
    path = tmp_path / f"{kind}.vortex"
    if kind == "directory":
        path.mkdir()
    with pytest.raises(error, match=re.escape(path.name)):
        VortexRdfStore(path, in_memory=in_memory)


def test_serialize_rejects_unknown_options(fixture_nt_path, tmp_path):
    """An unknown name is core's invalid input, raised as ValueError."""
    out = tmp_path / "out.vortex"
    with pytest.raises(ValueError, match=r'^Invalid input: unknown layout strategy "nope"'):
        serialize_rdf(fixture_nt_path, out, layout="nope")
    with pytest.raises(ValueError, match=r'^Invalid input: unknown index type "nope"'):
        serialize_rdf(fixture_nt_path, out, indexes=["nope"])
    with pytest.raises(
        ValueError,
        match=r'^Invalid input: unknown RDF format "nope"; expected one of: ntriples, nt,',
    ):
        serialize_rdf(fixture_nt_path, out, format="nope")


def test_serialize_options_are_keyword_only(fixture_nt_path, tmp_path):
    out = tmp_path / "out.vortex"
    with pytest.raises(TypeError):
        serialize_rdf(fixture_nt_path, out, "nquads")
    with pytest.raises(TypeError):
        serialize_rdf(fixture_nt_path, out, None, "dictionary")


def test_serialize_defaults_to_dictionary_layout(fixture_nt_path, tmp_path):
    out = tmp_path / "out.vortex"
    serialize_rdf(fixture_nt_path, out)
    store = VortexRdfStore(out)
    assert store.layout() == "dictionary"
    assert len(store) == 5


def test_serialize_format_and_detect_failure(fixture_nt_path, tmp_path):
    source = tmp_path / "data"
    shutil.copyfile(fixture_nt_path, source)
    out = tmp_path / "out.vortex"
    with pytest.raises(ValueError):
        serialize_rdf(source, out)
    serialize_rdf(source, out, format="ntriples")
    assert len(VortexRdfStore(out)) == 5


def test_serialize_to_a_missing_directory_fails_and_creates_nothing(fixture_nt_path, tmp_path):
    missing = tmp_path / "missing"
    with pytest.raises(FileNotFoundError):
        serialize_rdf(fixture_nt_path, missing / "out.vortex")
    assert not missing.exists()
    assert list(tmp_path.iterdir()) == []


def test_serialize_onto_a_directory_fails_and_leaves_it_alone(fixture_nt_path, tmp_path):
    out = tmp_path / "out.vortex"
    out.mkdir()
    (out / "keep.txt").write_text("keep")
    with pytest.raises(OSError, match="is a directory"):
        serialize_rdf(fixture_nt_path, out)
    assert [p.name for p in tmp_path.iterdir()] == ["out.vortex"]
    assert [p.name for p in out.iterdir()] == ["keep.txt"]


def test_serialize_raises_the_kind_of_a_failed_read(tmp_path):
    folder = tmp_path / "data.nt"
    folder.mkdir()
    with pytest.raises(IsADirectoryError):
        serialize_rdf(folder, tmp_path / "out.vortex")
    assert [p.name for p in tmp_path.iterdir()] == ["data.nt"]


@pytest.mark.skipif(not os.path.exists("/dev/full"), reason="a full device is Linux's")
def test_serialize_to_a_full_device_is_an_os_error_naming_it(fixture_nt_path):
    with pytest.raises(OSError, match="/dev/full"):
        serialize_rdf(fixture_nt_path, "/dev/full")


def test_decode_many_shares_one_object_per_repeated_code(vortex_files):
    """Repeats of a code decode once and share the resulting string object.

    Asserts identity, not equality: values stay correct whether or not the
    sharing happens, so only identity distinguishes them.

    Both orderings are checked. Adjacent repeats come from a bound position;
    scattered ones from a small vocabulary spread across rows, such as an
    `rdf:type` column under subject ordering.
    """
    dictionary = VortexRdfStore(vortex_files["dictionary"]).term_dict()
    assert dictionary is not None and len(dictionary) >= 2

    for label, codes in (
        ("adjacent", [0, 0, 0, 0, 1, 1, 1, 1]),
        ("scattered", [0, 1, 0, 1, 0, 1, 0, 1]),
    ):
        terms = dictionary.decode_many(array("Q", codes))
        assert [id(t) for t in terms] == [
            id(terms[codes.index(c)]) for c in codes
        ], f"{label}: repeated codes did not share one object"
        assert len({id(t) for t in terms}) == 2, f"{label}: expected 2 distinct objects"
        # ...and the shared objects are still the right terms.
        assert terms == [dictionary.decode(c) for c in codes]


def test_term_dict_decode_edges(vortex_files):
    store = VortexRdfStore(vortex_files["dictionary"])
    dictionary = store.term_dict()
    cols = store.match_codes()
    assert dictionary is not None and cols is not None
    end = len(dictionary)

    assert dictionary.decode(end) is None
    assert dictionary.decode_many([end]) == [None]
    assert dictionary.decode_many(array("Q", [2**63])) == [None]
    # A u32 buffer is no u64 codes: refused, naming the u64 view.
    with pytest.raises(ValueError, match=re.escape('cast("Q")')):
        dictionary.decode_many(array("I", [2**31]))

    # Every accepted input shape decodes the same column identically.
    codes = u64s(cols[0])
    expected = [dictionary.decode(c) for c in codes]
    assert dictionary.decode_many(cols[0]) == expected
    assert dictionary.decode_many(memoryview(cols[0])) == expected
    assert dictionary.decode_many(memoryview(cols[0]).cast("Q")) == expected
    assert dictionary.decode_many(codes) == expected

    # The raw view is read as whole u64s: 12 bytes is three u32s, but no
    # whole number of u64s.
    for size in (5, 12):
        with pytest.raises(ValueError, match="whole number of u64"):
            dictionary.decode_many(bytes(size))

    # A plain int list shares one object per repeated code too.
    shared = dictionary.decode_many([0, 0])
    assert shared[0] is shared[1]


def test_get_quads_agrees_across_layouts(vortex_files):
    """The code path and the quad path return identical rows.

    `get_quads` is served from term codes on a Dictionary-layout store and
    by re-serializing matched quads otherwise. A Dictionary store never reaches
    the second path, so only a cross-layout comparison exercises both.
    """
    fallback = VortexRdfStore(vortex_files["default"])
    codes = VortexRdfStore(vortex_files["dictionary"])
    assert codes.match_codes() is not None and fallback.match_codes() is None

    for pattern in PATTERNS:
        assert sorted(fallback.get_quads(**pattern)) == sorted(
            codes.get_quads(**pattern)
        ), f"paths disagree for {pattern}"


def test_match_columns_transposes_get_quads(vortex_files, layout):
    """`match_columns` returns the same result as `get_quads`, by position.

    Available on every layout, unlike `match_codes`, so both the code path and
    the re-serializing fallback are covered by the parametrization.
    """
    store = VortexRdfStore(vortex_files[layout])
    for pattern in PATTERNS:
        columns = store.match_columns(**pattern)
        rows = store.get_quads(**pattern)
        assert len(columns) == 4
        assert all(len(c) == len(rows) for c in columns)
        assert list(zip(*columns)) == rows


def test_get_quads_carries_named_graphs(quad_files, layout):
    """The graph position is part of the result, not dropped.

    The `.nt` fixture is entirely in the default graph, so the named-graph
    fixture is what distinguishes "graph reported" from "graph always empty".
    """
    store = VortexRdfStore(quad_files[layout])

    graphs = sorted(g for *_, g in store.get_quads())
    assert graphs == ["", "<http://ex.org/g1>", "<http://ex.org/g2>"]

    # A returned graph feeds straight back in as a pattern, including the
    # empty string for the default graph.
    for graph in graphs:
        selected = store.get_quads(g=graph)
        assert len(selected) == 1 and selected[0][3] == graph, graph


def test_package_ships_typing_files():
    pkg = pathlib.Path(vortex_rdf.__file__).parent
    assert (pkg / "py.typed").exists()
    assert (pkg / "_native.pyi").exists()
    assert any(
        p.name.startswith("_native.") and p.suffix in (".so", ".pyd") for p in pkg.iterdir()
    )


def _cancelled_count(files):
    token = CancelToken()
    token.cancel()
    VortexRdfStore(files["default"]).count_quads(cancel=token)


@pytest.mark.parametrize(
    "error, raise_it",
    [
        (VortexRdfError, lambda files: VortexRdfStore.from_bytes(b"not a vortex file")),
        (JoinTooLarge, lambda files: U64Column([1, 1]).join_indices([1], max_pairs=1)),
        (Cancelled, _cancelled_count),
    ],
    ids=["VortexRdfError", "JoinTooLarge", "Cancelled"],
)
def test_errors_name_their_module_and_pickle(vortex_files, error, raise_it):
    """Each error class names the extension module as its `__module__`, so
    an error the binding raised pickles: the copy has its class and its
    args, and a `JoinTooLarge` its pair count."""
    assert error.__module__ == "vortex_rdf._native"
    with pytest.raises(error) as raised:
        raise_it(vortex_files)
    copy = pickle.loads(pickle.dumps(raised.value))
    assert type(copy) is type(raised.value) is error
    assert copy.args == raised.value.args
    if error is JoinTooLarge:
        assert copy.pairs == raised.value.pairs == 2
