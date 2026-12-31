"""`VortexRdfStore.from_rdf`: a store built in memory from an RDF document
already there. It holds what `serialize_rdf` writes of the same document, takes
the document as text or bytes, and raises as `serialize_rdf` does."""

from pathlib import Path

import pytest

from vortex_rdf import VortexRdfError, VortexRdfStore, serialize_rdf

from conftest import FIXTURE_NQ, FIXTURE_NT, INDEXES, PATTERNS, u64_rows

#: The two fixtures as one N-Quads document, its statements out of the order a
#: store keeps and one of them there twice.
DOCUMENT = "".join(reversed((FIXTURE_NT + FIXTURE_NQ + FIXTURE_NT).splitlines(keepends=True)))

#: The same three triples in each syntax, a character of two, three and four
#: UTF-8 bytes among them.
SYNTAXES = {
    "ntriples": """\
<http://ex.org/s> <http://ex.org/p> "Zoë" .
<http://ex.org/s> <http://ex.org/p> "猫"@ja .
<http://ex.org/s> <http://ex.org/q> "🐈" .
""",
    "turtle": """\
@prefix ex: <http://ex.org/> .
ex:s ex:p "Zoë", "猫"@ja ; ex:q "🐈" .
""",
    "rdfxml": """\
<?xml version="1.0"?>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:ex="http://ex.org/">
  <rdf:Description rdf:about="http://ex.org/s">
    <ex:p>Zoë</ex:p>
    <ex:p xml:lang="ja">猫</ex:p>
    <ex:q>🐈</ex:q>
  </rdf:Description>
</rdf:RDF>
""",
    "jsonld": """\
[{"@id": "http://ex.org/s",
  "http://ex.org/p": [{"@value": "Zoë"}, {"@value": "猫", "@language": "ja"}],
  "http://ex.org/q": [{"@value": "🐈"}]}]
""",
}
SYNTAX_QUADS = [
    ("<http://ex.org/s>", "<http://ex.org/p>", '"Zoë"', ""),
    ("<http://ex.org/s>", "<http://ex.org/p>", '"猫"@ja', ""),
    ("<http://ex.org/s>", "<http://ex.org/q>", '"🐈"', ""),
]


@pytest.mark.parametrize("indexes", [[], *([index] for index in INDEXES), INDEXES], ids="+".join)
def test_a_built_store_reads_as_its_file_does(layout, indexes, tmp_path):
    """The rows, their order and their codes are those of the file
    `serialize_rdf` writes of the document, loaded whole."""
    source, path = tmp_path / "in.nq", tmp_path / "out.vortex"
    source.write_text(DOCUMENT, encoding="utf-8")
    serialize_rdf(source, path, layout=layout, indexes=indexes)
    written = VortexRdfStore(path, in_memory=True)

    built = VortexRdfStore.from_rdf(DOCUMENT, "nquads", layout=layout, indexes=indexes)

    assert built.layout() == layout
    assert built.indexes() == written.indexes()
    assert len(built) == len(written) == 8
    for pattern in (*PATTERNS, {"g": "<http://ex.org/g1>"}, {"g": ""}):
        assert built.get_quads(**pattern) == written.get_quads(**pattern)
        assert built.count_quads(**pattern) == written.count_quads(**pattern)
        if layout == "dictionary":
            codes = u64_rows(built.match_codes(**pattern))
            assert codes == u64_rows(written.match_codes(**pattern))


def test_defaults_to_the_dictionary_layout_without_indexes():
    store = VortexRdfStore.from_rdf(FIXTURE_NT, "ntriples")
    assert store.layout() == "dictionary"
    assert store.indexes() == []
    assert not store.term_dict().file_backed
    assert repr(store) == 'VortexRdfStore(layout="dictionary")'


@pytest.mark.parametrize("form", [str, str.encode, lambda text: bytearray(text, "utf-8")])
@pytest.mark.parametrize("syntax", SYNTAXES)
def test_text_and_bytes_are_one_document_in_every_syntax(syntax, form):
    store = VortexRdfStore.from_rdf(form(SYNTAXES[syntax]), syntax)
    assert store.get_quads() == SYNTAX_QUADS


def test_a_short_format_name_is_its_format():
    assert VortexRdfStore.from_rdf(SYNTAXES["turtle"], "ttl").get_quads() == SYNTAX_QUADS


@pytest.mark.parametrize("empty", ["", b"", "# nothing said\n"])
def test_a_document_without_quads_is_an_empty_store(empty, layout):
    store = VortexRdfStore.from_rdf(empty, "turtle", layout=layout)
    assert len(store) == 0
    assert store.get_quads() == []


def test_a_long_document_is_read_to_its_end():
    """More than one read of the parser's largest buffer, 16 MiB."""
    rows = 90_000
    filler = "x" * 200
    lines = (
        f'<http://ex.org/s{row:06}> <http://ex.org/p> "{filler}" .\n' for row in range(rows)
    )
    document = "".join(lines).encode()
    assert len(document) > 16 << 20
    store = VortexRdfStore.from_rdf(document, "ntriples")
    assert len(store) == rows
    assert store.count_quads(s=f"<http://ex.org/s{rows - 1:06}>") == 1


def test_a_built_store_can_be_written_and_opened(tmp_path, layout):
    built = VortexRdfStore.from_rdf(FIXTURE_NT, "ntriples", layout=layout, indexes=INDEXES)
    path = tmp_path / "saved.vortex"
    path.write_bytes(built.to_bytes())
    opened = VortexRdfStore(path)
    assert opened.layout() == layout
    assert opened.indexes() == built.indexes()
    assert opened.get_quads() == built.get_quads()


def test_a_small_build_leaves_the_disk_alone(tmp_path, monkeypatch):
    """A document whose quads fit one sorted run needs no place to spill."""
    nowhere = tmp_path / "missing"
    monkeypatch.setenv("VORTEX_RDF_SPILL_DIR", str(nowhere))
    assert len(VortexRdfStore.from_rdf(FIXTURE_NT, "ntriples", indexes=INDEXES)) == 5
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"format": "nope"}, r'unknown RDF format "nope"; expected one of: ntriples, nt,'),
        ({"layout": "nope"}, r'unknown layout strategy "nope"'),
        ({"indexes": ["nope"]}, r'unknown index type "nope"'),
    ],
)
def test_an_unknown_name_is_refused_before_the_document_is_read(options, message):
    """The document does not parse either, which would be another error."""
    with pytest.raises(ValueError, match=f"^Invalid input: {message}"):
        VortexRdfStore.from_rdf("no RDF", **{"format": "ntriples", **options})


def test_a_document_that_does_not_parse():
    """What parsed before the error is no store either."""
    with pytest.raises(VortexRdfError, match="Parse error"):
        VortexRdfStore.from_rdf(FIXTURE_NT + "no RDF", "ntriples")
    with pytest.raises(VortexRdfError, match="Parse error"):
        VortexRdfStore.from_rdf(b'<http://ex.org/s> <http://ex.org/p> "\xff" .', "ntriples")


def test_text_utf8_cannot_spell_is_refused():
    with pytest.raises(UnicodeEncodeError):
        VortexRdfStore.from_rdf('<http://ex.org/s> <http://ex.org/p> "\ud800" .', "ntriples")


@pytest.mark.parametrize("data", [None, 5, [FIXTURE_NT], Path("data.nt"), memoryview(b"")])
def test_anything_but_text_or_bytes_is_a_type_error(data):
    """A path among them: `serialize_rdf` reads files."""
    kind = type(data).__name__
    with pytest.raises(TypeError, match=f"a str, bytes or bytearray, not {kind}"):
        VortexRdfStore.from_rdf(data, "ntriples")


def test_the_format_is_required_and_the_options_are_keyword_only():
    with pytest.raises(TypeError):
        VortexRdfStore.from_rdf(FIXTURE_NT)
    with pytest.raises(TypeError):
        VortexRdfStore.from_rdf(FIXTURE_NT, "ntriples", "dictionary")
