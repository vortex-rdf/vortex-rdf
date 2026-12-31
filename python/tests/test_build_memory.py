"""A build that outgrows its memory budget: what does not fit is sorted on
disk, in the directory `VORTEX_RDF_SPILL_DIR` names, and gone when the call
ends, however it ends. `from_rdf` and `serialize_rdf` build alike."""

import re

import pytest

from vortex_rdf import VortexRdfError, VortexRdfStore, serialize_rdf

#: A budget little over the least a Dictionary build without indexes takes, and
#: quads of more terms than it holds: two of each quad's three are its own.
BUDGET = "160M"
ROWS = 150_000


@pytest.fixture(scope="module")
def document():
    return "".join(
        f"<http://ex.org/s{row}> <http://ex.org/p> <http://ex.org/o{row}> .\n"
        for row in range(ROWS)
    ).encode()


@pytest.fixture(params=["from_rdf", "serialize_rdf"])
def build(request, tmp_path):
    """The call under test: takes a document and gives its store's bytes."""
    source, output = tmp_path / "in.nt", tmp_path / "out.vortex"

    def in_memory(document):
        return VortexRdfStore.from_rdf(document, "ntriples").to_bytes()

    def to_a_file(document):
        source.write_bytes(document)
        serialize_rdf(source, output)
        return output.read_bytes()

    return in_memory if request.param == "from_rdf" else to_a_file


@pytest.fixture
def place(tmp_path, monkeypatch):
    """Where a build under `BUDGET` sorts what does not fit. The first that
    needs it makes it."""
    place = tmp_path / "place"
    monkeypatch.setenv("VORTEX_RDF_BUILD_MEMORY", BUDGET)
    monkeypatch.setenv("VORTEX_RDF_SPILL_DIR", str(place))
    return place


def test_a_build_sorted_on_disk_gives_the_same_store(build, document, place, monkeypatch):
    sorted_on_disk = build(document)
    assert list(place.iterdir()) == []
    place.rmdir()
    monkeypatch.delenv("VORTEX_RDF_BUILD_MEMORY")
    assert build(document) == sorted_on_disk
    assert not place.exists(), "the default budget holds this document"


def test_a_failed_build_leaves_nothing_behind(build, document, place, tmp_path):
    with pytest.raises(VortexRdfError, match="Parse error"):
        build(document + b"no RDF")
    assert list(place.iterdir()) == []
    assert {path.name for path in tmp_path.iterdir()} <= {"in.nt", "place"}


def test_a_place_that_cannot_be_used_is_an_os_error_naming_it(build, document, place):
    place.write_text("no directory")
    with pytest.raises(OSError, match=re.escape(str(place))):
        build(document)


@pytest.mark.parametrize(
    ("budget", "message"),
    [("lots", '"lots" is not a byte count'), ("1M", "below this build's minimum")],
)
def test_a_budget_no_build_can_keep_is_a_value_error(build, budget, message, monkeypatch):
    """It is refused before the document is read, which does not parse."""
    monkeypatch.setenv("VORTEX_RDF_BUILD_MEMORY", budget)
    with pytest.raises(ValueError, match=message):
        build(b"no RDF")
