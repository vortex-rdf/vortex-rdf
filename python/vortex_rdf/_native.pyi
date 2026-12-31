"""Type stubs for the private native extension module."""

import os
import sys
from decimal import Decimal
from typing import (
    Any,
    ClassVar,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    Optional,
    Sequence,
    Tuple,
    Union,
)

if sys.version_info >= (3, 12):
    from collections.abc import Buffer
else:
    from typing_extensions import Buffer

__version__: str

# Path arguments are `PathBuf` on the Rust side, so any `os.PathLike[str]` is
# accepted alongside `str`.
_StrPath = Union[str, "os.PathLike[str]"]
# Codes or indices: a U64Column, a buffer of u64 (or non-negative int64)
# items (``memoryview``, ``array``, a NumPy array, the raw byte view a
# U64Column exports), or any sequence of ints from 0 to 2**64 - 1. A buffer of
# other items (a ``cast("I")`` view, a u32 array) raises ``ValueError``.
_U64s = Union["U64Column", Sequence[int], Buffer]
# The values of a fold: a CodeValues, or a buffer of signed 2-, 4- or 8-byte
# integers, 4- or 8-byte floats or booleans (``array``, a NumPy array, a cast
# ``memoryview``). A buffer of other items, the uncast view of a CodeValues
# among them, raises ``ValueError``.
_Values = Union["CodeValues", Buffer]
# A code range: ``range`` with step 1, or a 2-tuple ``(lo, hi)``, the
# half-open codes ``lo <= code < hi``.
_CodeRange = Union[range, Tuple[int, int]]
# A keep per position: a code set (U64Column, u64 buffer, or a list of ints),
# a code range, or a list of code ranges, in any order, which may overlap. A
# 2-tuple is always a range, never a set: pass ``list(codes)``, not
# ``tuple(codes)``, for a set. An empty list keeps nothing.
# The lists are spelled one per kind of range because ``List`` is invariant:
# `TermDict.filter_ranges` answers a ``List[Tuple[int, int]]``.
_KeepSpec = Dict[
    Union[str, int],
    Union[_U64s, _CodeRange, List[Tuple[int, int]], List[range], List[_CodeRange]],
]
# A bound pattern position: a term's N-Triples string, or an int, the code
# of a term in the store's dictionary (as `TermDict.encode` gives it; for a
# term the dictionary lacks, `VortexRdfStore.ABSENT`, which matches nothing).
# None is a wildcard.
_Position = Union[str, int]
# A probe of the batch calls: ``(s, p, o, g)`` or a dict with keys s, p, o,
# g, keep, limit, offset.
_Probe = Union[
    Tuple[Optional[_Position], Optional[_Position], Optional[_Position], Optional[_Position]],
    Dict[str, Any],
]

class VortexRdfError(Exception):
    """Raised when a Vortex-RDF store operation fails: a store that does not
    read, an operation the store refuses. An invalid argument raises
    ``ValueError`` instead, and an I/O failure ``OSError``."""

class JoinTooLarge(VortexRdfError):
    """Raised when a join would make more row pairs than its ``max_pairs``
    allows, before any pair is built. ``pairs`` is the join's pair count;
    ``args`` is ``(message, pairs)``, the message naming the count and the
    cap."""

    @property
    def pairs(self) -> int:
        """The join's pair count (``args[1]``)."""
        ...

class Cancelled(VortexRdfError):
    """Raised by a call or a pull whose `CancelToken` was cancelled before it
    completed: the work it had in flight is dropped, and an iterator that
    raises it stops."""

class TermDict:
    def decode(self, code: int) -> Optional[str]:
        """The N-Triples string for `code`, or None when the code is out of
        this dictionary's range. A code is an int from 0 to 2**64 - 1: a
        negative one, or one of 2**64 or more, raises ``OverflowError``."""
        ...
    def encode(self, term: str) -> int:
        """The code of the term `term`, or `VortexRdfStore.ABSENT` when the
        dictionary does not hold it: a code past every dictionary, so the
        answer can be bound to a position as it is, where a term the
        dictionary lacks matches no quad. The inverse of `decode`.

        Tolerant of spelling: an IRI with or without angle brackets, a
        literal with escape variants or an explicit ``xsd:string`` type, an
        upper-case language tag, and the default graph as ``""``,
        ``default`` or ``[]`` resolve to the stored form's code. A malformed
        term raises ``ValueError``."""
        ...
    def encode_many(self, terms: Sequence[str]) -> List[int]:
        """`encode` over a sequence of terms, in order. A resident
        dictionary answers a batch of up to 64 terms in place, with the GIL
        held, as `encode` answers one; a longer batch, and any batch on a
        file-backed dictionary, is encoded in one GIL-released call. A
        malformed term raises ``ValueError``, and a term with no UTF-8 form
        (a lone surrogate) ``UnicodeEncodeError``."""
        ...
    def filter_codes(
        self,
        kind: str,
        arg: str,
        codes: _U64s,
        *,
        flags: str = "",
        case: Optional[str] = None,
        as_str: bool = False,
    ) -> Tuple[U64Column, U64Column]:
        r"""`kind` over the candidate `codes`: ``(passed, undecided)``, both
        ascending subsets of `codes`; a candidate in neither fails, and no
        candidates give two empty columns. `codes` must be sorted, unique and
        inside the dictionary, else ``ValueError`` (a code past the end
        included).

        String kinds (``str_prefix``, ``contains``, ``strstarts``,
        ``strends``, ``regex``) test a term's text. By default that is
        rdflib's ``string()`` of the term (string literals only: an IRI or a
        blank node fails); with `as_str` it is SPARQL ``STR()`` (an IRI's
        string, a literal's lexical form; a blank node, or a literal whose
        datatype rdflib normalizes, is undecided). `case` (``"lower"`` or
        ``"upper"``) then wraps that text, so ``contains`` with ``as_str=True,
        case="lower"`` is ``CONTAINS(LCASE(STR(?x)), c)``: ``STR()`` is read
        first and the case wrapper applies to its result (``LCASE`` of an IRI
        itself raises in SPARQL, which is why the order matters). The wrapper
        is Python's ``str.lower()``/``str.upper()``, decided on ASCII text
        only; a non-ASCII text is undecided.

        `arg` is the raw prefix for ``str_prefix``. For ``contains``,
        ``strstarts`` and ``strends`` it is the constant's strict N-Triples
        spelling (``"text"``, ``"text"@tag``, ``"text"^^<datatype>``,
        ``<iri>`` or ``_:label``): a malformed spelling raises
        ``ValueError``, a language-tagged constant needs the same tag on the
        text (compared as written), and a constant that is no string literal
        matches nothing. For ``regex`` it is the pattern as written, and
        `flags` (the one kind that takes them) are the SPARQL flags: as in
        rdflib, ``i``, ``s`` and ``m`` apply and any other letter is ignored,
        and the test is Python's ``re.search``.

        Only a subset of patterns is evaluated natively: literals, ``.``,
        classes (``[a-z]``, ``[^...]``), the shorthands ``\d \w \s \D \W \S
        \b \B``, the anchors ``^``, ``$`` and ``\A``, groups ``(...)`` and
        ``(?:...)``, alternation, and the quantifiers ``* + ? {n} {n,}
        {n,m}`` with their lazy forms. Any other pattern (backreferences,
        lookaround, inline flags, named groups, other escapes, whatever
        Python rejects or reads differently from the native engine, and any
        pattern whose compiled program is large, such as counted repetitions
        that multiply) leaves every text undecided, as does flag ``i`` on a
        pattern with a non-ASCII character. A pattern using the shorthands,
        ``\b``/``\B`` or flag ``i`` decides ASCII texts only; a pattern with
        ``$`` and without flag ``m`` leaves a text ending in a newline
        undecided; a pattern with ``\B`` leaves the empty text undecided.

        The numeric kinds ``num_lt``, ``num_le``, ``num_gt``, ``num_ge``,
        ``num_eq`` and ``num_ne`` follow SPARQL 1.1. `arg` is an N-Triples
        numeric literal (``"5"^^<http://www.w3.org/2001/XMLSchema#integer>``)
        or a bare number typed by its syntax (``5`` an integer, ``1.5`` a
        decimal, ``1e3`` a double). A number compares by value after XPath's
        type promotion: an integer or a decimal meets an ``xsd:float``, a
        single-precision value, as a float and an ``xsd:double`` as a
        double, and a float meets a double as a double. Ordering a literal
        without a numeric value (a string, a language-tagged literal,
        another datatype, or a lexical form its numeric datatype's grammar
        rejects) is a type error, so it fails, and so does ``num_eq``,
        which Oxigraph answers false; ``num_ne`` leaves such a literal
        undecided, where Oxigraph answers true. A non-literal fails every
        numeric kind but ``num_ne``, which it passes.

        A value an engine may hold apart from the spec is undecided under
        every numeric kind: one outside its integer type's range, an integer
        past 64 bits, a decimal past 18 fractional digits or of magnitude
        about 1.7e20 or more (Oxigraph's limits), a special float (``INF``,
        ``NaN``, and spellings such as ``inf``), and a float lexical form
        past its type's range. So is an integer (or a decimal without a
        fraction) from 2**53 on against a float or a double, a decimal with
        a fraction and more than 15 significant digits against one, and a
        decimal against a float where rounding it once (as the spec does)
        and through a double (as Oxigraph does) give different verdicts. A
        constant past 64 bits or 18 fractional digits leaves every number
        undecided; one past 128 bits, or no value of its datatype (such as
        ``"300"^^xsd:byte`` or ``"INF"^^xsd:double``), raises ``ValueError``.
        Every definite verdict is the one Oxigraph gives.

        The date and dateTime kinds ``date_lt``, ``date_le``, ``date_gt``,
        ``date_ge``, ``date_eq``, ``date_ne``, ``datetime_lt``,
        ``datetime_le``, ``datetime_gt``, ``datetime_ge``, ``datetime_eq``
        and ``datetime_ne`` compare a term with an ``xsd:date`` or an
        ``xsd:dateTime`` constant. `arg` is an N-Triples literal of that
        datatype or its bare lexical form (``2008-06-20``,
        ``2008-06-20T00:00:00Z``), one the datatype allows, else
        ``ValueError``. Two values of the datatype that both have a timezone
        compare as instants, a date by its first moment, and two that both
        have none compare in local time; where only one of the two has a
        timezone, every operator is undecided. A value is not held, and is
        undecided against any constant of its datatype, where a dateTime's
        microseconds from 1970 are past 64 bits (in UTC when it has a
        timezone) or its fraction has a non-zero digit past the sixth, and
        where a date's days from 1970 are past 32 bits; a constant out of
        that range leaves every allowed value undecided. A dateTime constant
        with such a fraction, as an engine's ``NOW()`` can be, is compared
        all the same: it is between two microseconds, a reader that keeps
        microseconds takes it for one of them, and a term at either is
        decided only where both readings give one verdict. Ordering a
        literal of another datatype (a date against a dateTime included) or
        one whose form its datatype does not allow fails, and so does
        ``_eq``; ``_ne`` leaves both undecided. An ``xsd:dateTimeStamp`` is
        undecided against a dateTime constant under every operator, and so
        are a lexical form of the constant's datatype whose escapes do not
        decode, a datatype IRI spelled with escapes and a literal that does
        not split. An IRI or a blank node passes ``_ne`` and fails the rest.

        Other kinds: ``is_literal``, ``is_iri``, ``is_blank``, ``datatype``,
        ``lang``, ``lang_matches``. ``lang_matches`` is BCP 47 basic
        filtering, decided for ``*`` and for a range of ASCII letters, digits
        and hyphens (``en``, ``en-GB``); any other range, which rdflib may
        read differently (``en-*``, padding whitespace), leaves the
        language-tagged literals undecided. An unknown kind, an invalid
        argument or an option that does not apply to the kind raises
        ``ValueError``. No verdict is memoized."""
        ...
    def filter_codes_all(
        self, predicates: Iterable["TermPredicate"], codes: _U64s
    ) -> Tuple[U64Column, U64Column]:
        """The conjunction of `predicates` over the candidate `codes`, as
        `filter_codes` answers one predicate: ``(passed, undecided)``, a
        candidate every predicate passes passing, one a predicate fails
        failing, the rest undecided (the three-valued ``&&`` of SPARQL).
        One GIL-released call reads each candidate the kinds leave open
        once for all the predicates, so a range such as
        ``[TermPredicate("num_gt", "5"), TermPredicate("num_lt", "10")]``
        costs one read of its candidates, where a `filter_codes` call per
        bound reads them twice.

        `predicates` is an iterable of `TermPredicate` (a list, a tuple, a
        generator), not empty, else ``ValueError``; a str, or anything in
        it that is no `TermPredicate`, raises ``TypeError``. `codes` is
        taken and checked as `filter_codes` takes it."""
        ...
    def sections(self) -> "TypeSections":
        """The dictionary's type sections: which codes are of which term
        class, language tag or datatype, in code order. Held in memory
        whether or not the terms are, so reading them reads no file."""
        ...
    def filter_ranges(
        self,
        kind: str,
        arg: str,
        *,
        flags: str = "",
        case: Optional[str] = None,
        as_str: bool = False,
    ) -> Tuple[List[Tuple[int, int]], List[Tuple[int, int]]]:
        """The codes `kind` decides over the whole dictionary by the order
        of the codes, with no candidates: ``(passed, undecided)``, two lists
        of half-open code ranges ``(lo, hi)``, each ascending with a code
        between any two of its ranges. Every code of a passed range passes,
        and every code in neither list fails.

        `passed` is a keep as it stands (``keep={"o": passed}``), an empty
        list keeping nothing. An undecided code is one whose term or value
        must be read, or that is left to the caller's own evaluator: test
        those the caller's rows hold with `filter_codes`, whose own
        undecided codes are the caller's to evaluate.

        `kind`, `arg` and the options are `filter_codes`', and what it
        refuses raises the same ``ValueError``. The call releases the GIL;
        on a file-backed dictionary it reads only where a comparison's
        ranges end in the value columns, and the terms a prefix's IRIs are
        searched among."""
        ...
    def filter_ranges_all(
        self, predicates: Iterable["TermPredicate"]
    ) -> Tuple[List[Tuple[int, int]], List[Tuple[int, int]]]:
        """The conjunction of `predicates` as code ranges, as
        `filter_ranges` answers one predicate: a code every predicate passes
        passes, one a predicate fails fails, the rest are undecided.
        `predicates` is taken as `filter_codes_all` takes it: an empty one
        raises ``ValueError``, and a str, or anything in it that is no
        `TermPredicate`, ``TypeError``."""
        ...
    def values_of_codes(self, column: str, codes: _U64s) -> "CodeValues":
        """The values `column` holds for `codes`, a row a code in the list's
        order, with no term decoded. `codes` may come in any order and
        repeat, and is taken as `filter_codes` takes it; a code outside the
        dictionary raises ``ValueError``, as an unknown column name does
        (`CodeValues` lists the columns).

        A row is null where the code has no value in the column: a code in a
        section's `TypeSection.tail`, one in a section of another column or
        of none, and every code for a column no term fills. The call
        releases the GIL; on a file-backed dictionary it reads only the
        parts of the column that hold the codes' values."""
        ...
    def values_of_range(self, column: str, codes: _CodeRange) -> "CodeValues":
        """The values `column` holds for the code range `codes`
        (``range(lo, hi)`` or ``(lo, hi)``, as `TypeSection.codes` and
        `TypeSection.valued` give it), a row for every code, ascending, as
        `values_of_codes` answers a list. Over a section's `valued` codes
        every row of the section's column is set and none descends, but for
        the days of dates with a timezone, which are ordered by their first
        moments (``date * 1440 - tz_offset``, in minutes). A range that is
        reversed or leaves the dictionary raises ``ValueError``, as does
        anything that is no code range; an empty range has no row."""
        ...
    def prefix_range(self, prefix: str) -> Tuple[int, int]:
        """The half-open code range ``(lo, hi)`` of the terms whose
        N-Triples spelling starts with `prefix`: a term kind (``"``,
        ``<``, ``_:``), or the IRIs or the blank nodes spelled with a
        longer prefix (an IRI namespace), which sort by their text. Codes
        rank the literals by type and then by value, so the literals
        spelled with a longer prefix are not one range: ``ValueError``."""
        ...
    def lower_bound(self, term: str) -> int:
        """The code of the first term not below `term` in the
        dictionary's order, by type and then by value, `term` standing
        where its own type and value put it: a present term's own code,
        where an absent one would sort, or ``len(self)`` when every term
        is below it."""
        ...
    @property
    def file_backed(self) -> bool:
        """Whether terms are read from the store's file on demand rather
        than held in memory. A read of the file that fails raises
        ``VortexRdfError`` (``OSError`` for an I/O failure)."""
        ...
    def decode_many(self, codes: _U64s) -> List[Optional[str]]:
        """Decode a batch of codes in one GIL-released call.

        A `U64Column` is shared, not copied. A u64 buffer
        (``memoryview(col).cast("Q")``, ``array("Q", ...)``, a uint64 NumPy
        array), a non-negative int64 buffer or the raw byte view a
        `U64Column` exports is read in one copy; a buffer of other items (a
        ``cast("I")`` view, a u32 array) raises ``ValueError``. Any int
        sequence works element by element.
        A repeated code usually shares one string object: a small cache of
        recently decoded codes serves repeats, and a code it has dropped is
        decoded again as an equal, separate string."""
        ...
    def __len__(self) -> int: ...
    def __repr__(self) -> str: ...

class TermPredicate:
    """A predicate of `TermDict.filter_codes_all` and `filter_ranges_all`:
    `filter_codes`' `kind`, `arg` and options, checked when it is built.
    Immutable; it keeps its arguments as given, readable, so a recorded call
    can be built again."""

    @property
    def kind(self) -> str:
        """The predicate's kind, as given."""
        ...
    @property
    def arg(self) -> str:
        """Its argument, as given."""
        ...
    @property
    def flags(self) -> str:
        """Its REGEX flags, as given."""
        ...
    @property
    def case(self) -> Optional[str]:
        """``"lower"``, ``"upper"`` or ``None``, as given."""
        ...
    @property
    def as_str(self) -> bool:
        """Whether its text is ``STR()`` of the term, as given."""
        ...
    def __init__(
        self,
        kind: str,
        arg: str,
        *,
        flags: str = "",
        case: Optional[str] = None,
        as_str: bool = False,
    ) -> None:
        """`kind` of `arg` under the options, as `TermDict.filter_codes`
        reads them (its docstring has the kinds and their rules): what
        `filter_codes` refuses raises the same ``ValueError``."""
        ...
    def __repr__(self) -> str: ...

class TypeSections:
    """A dictionary's sections in code order (`TermDict.sections`), a section
    being the terms of one class and one language tag or datatype. Sized and
    iterable; the lookups answer sections, each of which has its `index`.

    A term class is named ``default-graph``, ``string``, ``lang-string``,
    ``boolean``, ``numeric``, ``temporal`` (dates and dateTimes without a
    timezone), ``temporal-zoned`` (those with one), ``datatype`` (every other
    datatype), ``malformed`` (a literal no datatype can be read off),
    ``iri``, ``blank`` or ``foreign`` (any other spelling); any other name
    raises ``ValueError``."""

    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator["TypeSection"]: ...
    def section_of_code(self, code: int) -> Optional["TypeSection"]:
        """The section holding `code`, or ``None`` for a code no term has. A
        code is an int from 0 to 2**64 - 1: a negative one, or one of 2**64
        or more, raises ``OverflowError``."""
        ...
    def find(self, term_class: str, label: str) -> Optional["TypeSection"]:
        """The section of `term_class` labelled `label`: a language tag or a
        datatype IRI (without angle brackets) as spelled, or ``""`` in a
        class of one section. ``None`` where the dictionary has no such
        section."""
        ...
    def sections_of_class(self, term_class: str) -> List["TypeSection"]:
        """The sections of `term_class`, in code order: an empty list for a
        class no term has."""
        ...
    def lang_range(self, range: str) -> Tuple[List["TypeSection"], List["TypeSection"]]:
        """``(passed, undecided)``: the sections of the language tags
        SPARQL's ``langMatches`` matches against the language range `range`
        (``en``, ``*``), and those it leaves undecided, a tag or the range
        holding anything but ASCII letters, digits and hyphens (``en-*``)."""
        ...
    def __repr__(self) -> str: ...

class TypeSection:
    """One section of a dictionary: its terms' class and label, the value
    columns they fill, and their codes, each range a half-open ``(lo, hi)``.
    Immutable; compared and hashed by value."""

    @property
    def index(self) -> int:
        """The section's position among the dictionary's sections."""
        ...
    @property
    def term_class(self) -> str:
        """The name of its terms' class (`TypeSections` lists them)."""
        ...
    @property
    def label(self) -> str:
        """The language tag or the datatype IRI of its terms, as spelled;
        empty in a class of one section."""
        ...
    @property
    def column(self) -> Optional[str]:
        """The value column holding its valued terms' values: ``boolean``,
        ``int``, ``decimal``, ``float``, ``double``, ``number`` (the number
        another datatype's text spells), ``datetime`` or ``date``. ``None``
        for a section with no column."""
        ...
    @property
    def columns(self) -> Tuple[str, ...]:
        """Every column its valued terms fill, `column` first: ``tz_offset``
        follows it in a ``temporal-zoned`` section."""
        ...
    @property
    def codes(self) -> Tuple[int, int]:
        """Its terms' codes: `valued`, then `tail`."""
        ...
    @property
    def valued(self) -> Tuple[int, int]:
        """The codes of the terms the section orders by value: by the number,
        boolean, date or dateTime in its column (a date with a timezone by
        its first moment), or, in a section with no column (the strings',
        with a language tag or without, the IRIs', the blank nodes'), by
        their text; equal values in spelling order. The default graph's
        section, the malformed one and the foreign one have none."""
        ...
    @property
    def tail(self) -> Tuple[int, int]:
        """The codes of its other terms, in spelling order: those with no
        value its column holds, a string whose escapes do not decode, and
        every term of the default graph's, the malformed and the foreign
        section."""
        ...
    @property
    def has_long_fractions(self) -> bool:
        """Whether a valued term of an ``xsd:decimal`` section has a fraction
        of more than 15 significant digits, which no double holds exactly."""
        ...
    def __repr__(self) -> str: ...

class CodeValues:
    """The values one value column holds for a list or a range of codes
    (`TermDict.values_of_codes`, `TermDict.values_of_range`), a row a code.
    Supports the buffer protocol: ``memoryview(v).cast(v.format)`` is a
    zero-copy, read-only view of the raw values, one item a row and two for a
    decimal. A null row's raw value is 0 (``False`` in ``boolean``);
    `validity` tells it from a value. It holds its own memory, so it outlives
    the store.

    The columns, with the unit of their values:

    - ``boolean``: a truth value (format ``?``);
    - ``int``: an integer (``q``);
    - ``decimal``: a whole number of 10**-`scale`, as a signed 128-bit
      integer in two 64-bit words a row, in the host's byte order: the low
      word first on a little-endian host (``q``);
    - ``float``: a single-precision number (``f``);
    - ``double``: a double-precision number (``d``);
    - ``number``: the number another datatype's text spells, as a double
      (``d``);
    - ``datetime``: microseconds from 1970, in UTC for a dateTime with a
      timezone, in local time for one without (``q``);
    - ``date``: days from 1970, the day as written (``i``);
    - ``tz_offset``: the timezone of a date or a dateTime, in minutes east of
      UTC (``h``).

    A date with a timezone starts at ``date * 1440 - tz_offset`` minutes from
    1970."""

    @property
    def column(self) -> str:
        """The name of the column the values are read from."""
        ...
    @property
    def format(self) -> Literal["?", "h", "i", "q", "f", "d"]:
        """The `struct` format of the buffer's items, for
        ``memoryview(v).cast(v.format)``."""
        ...
    @property
    def validity(self) -> bytes:
        """One byte a row, 1 where the row holds a value and 0 where it is
        null."""
        ...
    @property
    def precision(self) -> Optional[int]:
        """The most digits an unscaled value of the ``decimal`` column has;
        ``None`` for another column."""
        ...
    @property
    def scale(self) -> Optional[int]:
        """The digits of a decimal's fraction: a value is its unscaled
        integer times 10**-`scale`. ``None`` for another column."""
        ...
    def to_list(self) -> List[Union[None, bool, int, float, Decimal]]:
        """The rows as Python objects, ``None`` at a null row: a ``bool`` for
        ``boolean``, a ``float`` for ``float``, ``double`` and ``number``, an
        exact ``decimal.Decimal`` for ``decimal``, and an ``int``, in the
        column's unit, for the others."""
        ...
    def __len__(self) -> int:
        """The number of rows."""
        ...
    def __repr__(self) -> str: ...
    # Implemented natively, as `U64Column.__buffer__` is.
    def __buffer__(self, flags: int, /) -> memoryview: ...

class U64Column:
    """Read-only u64 column of term codes, row indices or counts; supports
    the buffer protocol (``memoryview(col).cast("Q")`` is a zero-copy view)."""

    def __init__(self, values: _U64s) -> None:
        """A column holding `values`: another column (shared), a buffer of
        u64 or non-negative int64 items or a raw byte view (one copy), or any
        sequence of ints from 0 to 2**64 - 1 (an int outside that range raises
        ``OverflowError``). A buffer of other items raises ``ValueError``."""
        ...
    def __len__(self) -> int: ...
    def __repr__(self) -> str: ...
    def slice(self, start: int, stop: int) -> "U64Column":
        """The values from `start` up to, not including, `stop`, sharing
        this column's memory rather than copying it; ``IndexError`` when
        `start` is past `stop` or `stop` past the end."""
        ...
    def distinct(self) -> "U64Column":
        """The distinct values, each at its first occurrence, in that
        order."""
        ...
    def value_counts(self) -> Tuple["U64Column", "U64Column"]:
        """``(values, counts)``: the distinct values in first-seen order and
        how often each occurs."""
        ...
    def take(self, indices: _U64s) -> "U64Column":
        """The values at `indices`, in that order; an index past the end
        raises ``IndexError``."""
        ...
    def run_starts(self, *others: _U64s) -> "U64Column":
        """The rows where a run of equal rows starts across this column and
        `others` (each as long as it): row 0 and every row differing from
        the row before in some column. Taken with `take`, they keep one row
        of each run — the distinct triples of a match over every graph,
        whose rows of one triple are adjacent. Unequal lengths raise
        ``ValueError``."""
        ...
    def group_ids(self, *others: _U64s) -> Tuple["U64Column", "U64Column"]:
        """``(ids, first_rows)``: the group of each row, two rows sharing one
        where this column and each of `others` (each as long as it) hold the
        same values, adjacent or not. Groups are numbered from 0 as first
        seen; `first_rows` is each group's first row, so the columns taken at
        it with `take` hold each group's key, and its length is the number of
        groups `fold_by_group` takes. Unequal lengths raise
        ``ValueError``."""
        ...
    def join_count(self, other: _U64s) -> int:
        """The number of row pairs `join_indices` makes with `other`, counted
        without building them."""
        ...
    def join_indices(
        self, other: _U64s, *, max_pairs: Optional[int] = None
    ) -> Tuple["U64Column", "U64Column"]:
        """``(left_indices, right_indices)`` of the rows where this column's
        value equals `other`'s — an equi-join on the two as keys, in
        nested-loop order (this column's rows in order, each with its matches
        in `other` in their original order). Gather joined columns with
        `take`. A join of more than `max_pairs` pairs raises `JoinTooLarge`
        before any pair is built."""
        ...
    def groups(self) -> "CodeGroups":
        """This column's rows grouped by value: the right side of
        `join_indices`, built once and joined with any number of left
        columns."""
        ...
    # The buffer protocol is implemented natively (`__getbuffer__`);
    # `__buffer__` is the Python 3.12+ spelling `memoryview()` reports for it.
    def __buffer__(self, flags: int, /) -> memoryview: ...

class CodeGroups:
    """A column's rows grouped by value (`U64Column.groups`): the right side
    of an equi-join, built once and joined with any number of left columns,
    so a join too large for one call runs as a loop over slices of its left
    column (`U64Column.slice`). It holds one u64 per grouped row, plus a slot
    per value of the column's span or per distinct value, until it is
    dropped."""

    def __len__(self) -> int: ...
    def count(self, column: _U64s) -> int:
        """The number of row pairs `join` makes with `column`, counted
        without building them."""
        ...
    def join(
        self, column: _U64s, *, max_pairs: Optional[int] = None
    ) -> Tuple[U64Column, U64Column]:
        """``(left_indices, right_indices)`` of the rows where `column`'s
        value equals a grouped row's, in nested-loop order (`column`'s rows
        in order, each with its grouped rows in their column's order). The
        left indices count from `column`'s first row, so the joins of
        consecutive slices of a left column, each offset by its slice's
        start, concatenate to `U64Column.join_indices` of the whole column.
        A join of more than `max_pairs` pairs raises `JoinTooLarge` before
        any pair is built."""
        ...
    def gather(
        self,
        column: _U64s,
        left_columns: Sequence[_U64s],
        right_columns: Sequence[_U64s],
        *,
        max_pairs: Optional[int] = None,
    ) -> Tuple[U64Column, ...]:
        """The columns the join of `column` with the grouped rows gathers,
        filled while the pairs are found instead of through `join`'s
        indices: for each pair in nested-loop order, each of `left_columns`
        (parallel to `column`) at the pair's left row, then each of
        `right_columns` (parallel to the grouped column) at its right row,
        one `U64Column` per column in that order. Each equals
        `U64Column.take` of its column at the matching index column of
        `join`. A column of the wrong length raises ``ValueError``, and a
        join of more than `max_pairs` pairs raises `JoinTooLarge` before any
        output is built."""
        ...

class ValueSums:
    """The sums of a fold (`GroupFold.sums`, `SelectionSums.sums`), one a
    group or a selection, in the type of its values. Supports the buffer
    protocol: ``memoryview(s).cast(s.format)`` is a zero-copy, read-only view
    of them, one item a sum and two 64-bit words for a decimal's, a whole
    number of 10**-`scale` as in `CodeValues`. It holds its own memory, so it
    outlives the fold and the values."""

    @property
    def format(self) -> Literal["q", "f", "d"]:
        """The `struct` format of the buffer's items, for
        ``memoryview(s).cast(s.format)``."""
        ...
    @property
    def scale(self) -> Optional[int]:
        """The digits of a decimal sum's fraction: a sum is its unscaled
        integer times 10**-`scale`. ``None`` for the sums of other values."""
        ...
    def to_list(self) -> List[Union[int, float, Decimal]]:
        """The sums as Python objects: an ``int``, a ``float``, or an exact
        ``decimal.Decimal``."""
        ...
    def __len__(self) -> int:
        """The number of groups or of selections."""
        ...
    def __repr__(self) -> str: ...
    # Implemented natively, as `U64Column.__buffer__` is.
    def __buffer__(self, flags: int, /) -> memoryview: ...

class GroupFold:
    """The partials of each group of a fold (`fold_by_group`): parallel
    columns, a row a group. A group with no value has a count and a sum of
    0, and no least and no greatest row."""

    @property
    def counts(self) -> U64Column:
        """The rows of each group that hold a value."""
        ...
    @property
    def nulls(self) -> U64Column:
        """The rows of each group that are null."""
        ...
    @property
    def least(self) -> U64Column:
        """The row of each group's least value, the first of equal ones;
        2**64 - 1 for a group with no value."""
        ...
    @property
    def greatest(self) -> U64Column:
        """The row of each group's greatest value, the first of equal ones;
        2**64 - 1 for a group with no value."""
        ...
    @property
    def sums(self) -> Optional[ValueSums]:
        """The sum of each group's values: ``None`` for booleans and for
        integers of 2 or 4 bytes. A float sum starts at 0 and adds in row
        order in the values' own type, rounding at each addition."""
        ...
    @property
    def overflowed(self) -> bytes:
        """One byte a group, 1 where the exact sum does not fit the values'
        type, so that the integer in `sums` is wrapped; 0 for floats and for
        values with no sum."""
        ...
    def __len__(self) -> int:
        """The number of groups."""
        ...
    def __repr__(self) -> str: ...

class SelectionSums:
    """The partials of each selection of a column of values
    (`sum_selections`): parallel columns, a row a selection. A selection with
    no value has a count and a sum of 0."""

    @property
    def counts(self) -> U64Column:
        """The rows of each selection that hold a value."""
        ...
    @property
    def nulls(self) -> U64Column:
        """The rows of each selection that are null."""
        ...
    @property
    def sums(self) -> Optional[ValueSums]:
        """The sum of each selection's values: ``None`` for booleans and for
        integers of 2 or 4 bytes. A float sum starts at 0 and adds in the
        order the rows are listed, or in row order over every row but a list,
        in the values' own type, rounding at each addition."""
        ...
    @property
    def overflowed(self) -> bytes:
        """One byte a selection, 1 where the exact sum does not fit the
        values' type, so that the integer in `sums` is wrapped; 0 for floats
        and for values with no sum."""
        ...
    def __len__(self) -> int:
        """The number of selections."""
        ...
    def __repr__(self) -> str: ...

class ProbeAnswers:
    """The answers of `VortexRdfStore.match_codes_many`, one per probe in
    input order: its four code columns ``(s, p, o, g)``, or None where the
    code path does not apply. Each `__next__` waits, with the GIL released,
    for the next answer; the probes run from the call on, at most 2 ×
    `lookahead` of them running or answered but not yet pulled. The first
    failing probe, or a pull whose `CancelToken` is cancelled
    (`Cancelled`), raises at its position and ends the iteration; dropping
    the iterator aborts the probes still in flight."""

    def __iter__(self) -> "ProbeAnswers": ...
    def __next__(self) -> Optional[Tuple[U64Column, U64Column, U64Column, U64Column]]: ...
    def __len__(self) -> int:
        """The number of probes, answered or not."""
        ...

class CodeChunks:
    """The chunks of `VortexRdfStore.match_code_chunks`: a match's code
    columns in chunks of at most `batch_rows` rows, in the match's order. Each
    `__next__` pulls one chunk with the GIL released and returns one
    zero-copy `U64Column` per name in `columns`, in that order. The end of
    the match, an error or a cancelled `CancelToken` (`Cancelled`) ends the
    iteration; every later `__next__` raises ``StopIteration``. Chunks cut
    off one read share its buffers, so a column held keeps them all:
    ``U64Column(memoryview(col))`` copies one to keep it on its own."""

    def __iter__(self) -> "CodeChunks": ...
    def __next__(self) -> Tuple[U64Column, ...]: ...
    @property
    def columns(self) -> Tuple[str, ...]:
        """The names of the columns each chunk holds, in order."""
        ...
    @property
    def batch_rows(self) -> int:
        """The most rows a chunk holds."""
        ...

class ColumnChunks:
    """The chunks of `VortexRdfStore.match_column_chunks`: `match_columns`'
    rows, in its order and spelling, in chunks of at most `batch_rows` rows.
    Each `__next__` pulls one chunk with the GIL released and returns one
    list of N-Triples strings per name in `columns`, in that order. The end
    of the match, an error or a cancelled `CancelToken` (`Cancelled`) ends
    the iteration; every later `__next__` raises ``StopIteration``. Several
    threads may pull one iterator: each chunk goes to one of them."""

    def __iter__(self) -> "ColumnChunks": ...
    def __next__(self) -> Tuple[List[str], ...]: ...
    @property
    def columns(self) -> Tuple[str, ...]:
        """The names of the columns each chunk holds, in order."""
        ...
    @property
    def batch_rows(self) -> int:
        """The most rows a chunk holds."""
        ...

class QuadIterator:
    """The quads of `VortexRdfStore.iter_quads`: `get_quads`' rows, in its order and spelling, read a
    chunk of at most `batch_rows` rows at a time. A `__next__` that has used up its chunk pulls the next
    with the GIL released. The end of the match, an error or a cancelled `CancelToken` (`Cancelled`)
    ends the iteration; every later `__next__` raises ``StopIteration``. Several threads may pull one
    iterator: they take turns, and each quad goes to one of them."""

    def __iter__(self) -> "QuadIterator": ...
    def __next__(self) -> Tuple[str, str, str, str]: ...

class CancelToken:
    """A cancel token for one query's long calls: passed as ``cancel=`` to
    `VortexRdfStore.match_codes`, `count_quads`, `match_codes_many`,
    `count_quads_many`, `match_code_chunks`, `iter_quads`,
    `match_column_chunks`, `match_code_bounds`, `match_value_counts` and
    `view_statistics`, it stops them from any thread. A call or pull still in
    progress when the token is cancelled stops at its next wait for data (on
    file, the next split boundary) and raises `Cancelled`; one that finishes
    without waiting again (in memory, a chunk's or a probe's gather) returns
    its result, and the next call or pull given the token raises `Cancelled`.
    `iter_quads` and `match_column_chunks` read a chunk's terms within the
    raced pull but build its Python strings unraced, so a cancel then is
    raised by the next pull. Cancelling is final. Without a token those calls
    run on the calling thread, unraced."""

    def __init__(self) -> None: ...
    def cancel(self) -> None:
        """Cancel the token, from any thread; cancelling it again does
        nothing."""
        ...
    @property
    def cancelled(self) -> bool:
        """Whether the token has been cancelled."""
        ...

class CountHint:
    """A count, exact or bounded: the count is at most `upper_bound`, and
    `exact` is the count where the store knows it, else ``None``. Immutable;
    compared and hashed by value."""

    @property
    def exact(self) -> Optional[int]:
        """The count, or ``None`` where only its bound is known."""
        ...
    @property
    def upper_bound(self) -> int:
        """The most the count can be: the count itself where it is known."""
        ...
    def __init__(self, exact: Optional[int], upper_bound: int) -> None:
        """The hint of a count known to be `exact`, or only to be at most
        `upper_bound` when `exact` is ``None``; an exact count past its bound
        raises ``ValueError``."""
        ...
    def __repr__(self) -> str: ...

class ViewStatistics:
    """What a store promises about a pattern's view before reading it
    (`VortexRdfStore.view_statistics`): the hint of its rows and, per
    position, of the distinct terms its rows hold there. Immutable; compared
    and hashed by value."""

    @property
    def rows(self) -> CountHint:
        """The hint of the view's rows."""
        ...
    @property
    def distinct_counts(
        self,
    ) -> Tuple[Optional[CountHint], Optional[CountHint], Optional[CountHint], Optional[CountHint]]:
        """The hints of the distinct terms the view's rows hold at `s`, `p`,
        `o` and `g`, in that order, each ``None`` where the store knows
        nothing without reading."""
        ...
    def __repr__(self) -> str: ...

class VortexRdfStore:
    # The code `TermDict.encode` answers for a term the store lacks, the same
    # as Java's `VortexRdfStore.ABSENT` (2**63 - 1): past every dictionary, so
    # at a position or in a keep it matches nothing.
    ABSENT: ClassVar[int]
    def __init__(self, path: _StrPath, *, in_memory: bool = False) -> None:
        """Open a `.vortex` file memory-mapped, or load it whole with
        ``in_memory=True``. A file store is memory-mapped: replace its file by
        renaming a new one over it, never by truncating or rewriting it in
        place (a reader of the mapping would be killed with SIGBUS);
        ``serialize_rdf`` already writes that way (on Windows it fails until
        the store mapping the file, and every `TermDict` and `U64Column` taken
        from it, is dropped). The mapping lives as long as the store or any
        `TermDict` or `U64Column` taken from it."""
        ...
    @staticmethod
    def from_bytes(data: bytes) -> "VortexRdfStore":
        """Open a store from native-container bytes (`to_bytes`, the JS
        bindings' ``toBytes``, or a `.vortex` file read into memory), whole
        in memory. The bytes are trusted as any `.vortex` reader trusts a
        file: stored terms are taken as UTF-8 and their offsets as written,
        unchecked, so open only bytes a trusted writer produced."""
        ...
    @staticmethod
    def from_rdf(
        data: Union[str, bytes, bytearray],
        format: str,
        *,
        layout: str = "dictionary",
        indexes: Sequence[str] = ...,
    ) -> "VortexRdfStore":
        """Build a store in memory from an RDF document already there, with
        no file in between: the store answers as ``VortexRdfStore(path,
        in_memory=True)`` does over the file ``serialize_rdf`` writes of the
        same document, but for the labels of blank nodes the document leaves
        unnamed, which every parse draws anew.

        `data` is the document, a ``str``, or its UTF-8 as ``bytes`` or a
        ``bytearray``. `format`, `layout` and `indexes` take the names
        ``serialize_rdf`` takes, but `format` is required: there is no file
        extension to go by. Build only from documents you trust: a few
        kilobytes of JSON-LD or RDF/XML made for it can end the process. An
        IRI must be absolute, or relative to a base the document names itself:
        any other is a parse error, but in JSON-LD, which leaves its statement
        out.

        The build runs with the GIL released, within the memory budget
        ``serialize_rdf`` has. A document of up to a million quads or so
        leaves the disk alone, unless its terms outgrow the budget; what does
        not fit is sorted on disk, in the directory ``VORTEX_RDF_SPILL_DIR``
        names or else the system's temporary one, and gone when the call
        returns. The budget does not bound the finished store: under the
        ``"default"`` and ``"typed-object"`` layouts it holds its terms
        uncompressed, which reads faster and takes many times the memory of
        the same store loaded from its file or its ``to_bytes()``.

        An unknown format, layout or index name raises ``ValueError``, as do a
        budget that is no size or below the build's least and a ``str`` with a
        lone surrogate, which UTF-8 cannot spell; a document that does not
        parse ``VortexRdfError``; a failed write of what is sorted on disk
        ``OSError``."""
        ...
    def to_bytes(self) -> bytes: ...
    def layout(self) -> str: ...
    def indexes(self) -> List[str]:
        """The store's secondary indexes as kebab-case names
        ("secondary-by-copy", "secondary-by-reference")."""
        ...
    def __len__(self) -> int: ...
    def __repr__(self) -> str: ...
    def term_dict(self) -> Optional[TermDict]:
        """The store's term dictionary, or None when the code path does not
        apply (a non-Dictionary layout). A dictionary left in the file is
        served by reading it on demand (`TermDict.file_backed`)."""
        ...
    def match_codes(
        self,
        s: Optional[_Position] = None,
        p: Optional[_Position] = None,
        o: Optional[_Position] = None,
        g: Optional[_Position] = None,
        *,
        keep: Optional[_KeepSpec] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        cancel: Optional[CancelToken] = None,
    ) -> Optional[Tuple[U64Column, U64Column, U64Column, U64Column]]:
        """The matching rows as four zero-copy u64 code columns ``(s, p, o,
        g)`` decodable through `term_dict`, or None when the code path does
        not apply.

        `keep` narrows the match inside the store: a dict from position
        (``"s"``, ``"p"``, ``"o"``, ``"g"`` or 0-3) to the codes to keep
        there, a code set (`U64Column`, a u64 buffer or a list of ints), a
        code range (a ``range`` with step 1, or a 2-tuple ``(lo, hi)``, the
        half-open codes ``lo <= code < hi``; a 2-tuple is never a set) or a
        list of code ranges, in any order, such as `TermDict.filter_ranges`
        gives.
        `offset` and `limit` window the rows: a window that cuts rows takes
        them in the match's order (a `secondary-by-copy` index's for a pattern
        it serves, else base order, as for a set of subjects kept of such a
        pattern that the store locates in its base), and a filtered file scan
        stops at the first block that fills it, while a `limit` that cannot
        cut a row (no `offset`, and at least the match's row count, or a bound
        on it, known without reading its rows: an index-served file match of
        unknown width reads its rows once to know it) returns the match's rows
        in the order the call without a limit returns. With no `offset`, a
        `limit` that a filtered file match's rows turn out to fall short of
        returns the match as it is too, read from the window's evaluation of
        the filter, which a match whose reads evaluate the filter before
        reading a row makes even when its bound fits the limit. With a `cancel`
        token the match races it (`CancelToken`)."""
        ...
    def match_code_chunks(
        self,
        s: Optional[_Position] = None,
        p: Optional[_Position] = None,
        o: Optional[_Position] = None,
        g: Optional[_Position] = None,
        *,
        keep: Optional[_KeepSpec] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        columns: Sequence[str] = ("s", "p", "o", "g"),
        batch_rows: int = 8192,
        cancel: Optional[CancelToken] = None,
    ) -> Optional[CodeChunks]:
        """`match_codes` in chunks: an iterator (`CodeChunks`) of at most
        `batch_rows` rows a chunk, in `match_codes`' order, each chunk one
        zero-copy `U64Column` per name in `columns` (``"s"``, ``"p"``,
        ``"o"``, ``"g"``, in the order given), or None when the code path
        does not apply. `keep`, `limit` and `offset` narrow the match as for
        `match_codes`; this call resolves the narrowed match. In memory each
        chunk is sliced or gathered when it is pulled; on file a scan reads a
        bounded window of splits ahead of the pulls. With a `cancel` token
        this call and every pull race it (`CancelToken`). Chunks cut off one
        read share its buffers, so a column held keeps them all:
        ``U64Column(memoryview(col))`` copies one to keep it on its own.
        ``batch_rows=0``, no column or an unknown name raises
        ``ValueError``."""
        ...
    def match_codes_many(
        self,
        probes: Sequence[_Probe],
        *,
        lookahead: Optional[int] = None,
        cancel: Optional[CancelToken] = None,
    ) -> ProbeAnswers:
        """`match_codes` for a batch of probes, answered in input order by an
        iterator (`ProbeAnswers`). A probe is an ``(s, p, o, g)`` tuple of
        optional positions (as for `get_quads`) or a dict with keys ``s``,
        ``p``, ``o``, ``g``, ``keep``, ``limit``, ``offset``. Every probe is
        parsed before any is evaluated, so a malformed one raises (a
        ``ValueError``, or a ``TypeError`` for a position of another type)
        before any runs. The probes run concurrently
        from the call on, whether or not the iterator is pulled: at most 2 ×
        `lookahead` of them running or answered but not yet pulled.
        `lookahead` is by default twice the machine's parallelism and at
        least 64; ``0`` raises ``ValueError``; an explicit value is used as
        given. The first failing probe in input order raises at its position
        and the probes after it are aborted, as are the probes in flight
        when the iterator is dropped. With a `cancel` token every pull races
        it (`CancelToken`): a cancelled pull raises `Cancelled` at its
        position and aborts the probes in flight. On a store whose rows have
        no codes every answer is None and no probe runs."""
        ...
    def count_quads_many(
        self,
        probes: Sequence[_Probe],
        *,
        lookahead: Optional[int] = None,
        cancel: Optional[CancelToken] = None,
    ) -> List[int]:
        """`count_quads` for a batch of probes (see `match_codes_many`), in
        input order, in one GIL-released call. The probes run concurrently,
        at most `lookahead` of them at a time (by default as for
        `match_codes_many`; ``0`` raises ``ValueError``). The call raises the
        error of the first failing probe in input order and aborts the probes
        after it. With a `cancel` token the whole batch races it
        (`CancelToken`)."""
        ...
    def get_quads(
        self,
        s: Optional[_Position] = None,
        p: Optional[_Position] = None,
        o: Optional[_Position] = None,
        g: Optional[_Position] = None,
        *,
        keep: Optional[_KeepSpec] = None,
        limit: Optional[int] = None,
        offset: int = 0,
    ) -> List[Tuple[str, str, str, str]]:
        """Matching quads as (subject, predicate, object, graph) N-Triples
        strings; the default graph is the empty string, which is also how a
        pattern selects it. A position is a term's N-Triples string, an int
        (the code of a term in the store's dictionary, as `TermDict.encode`
        gives it), or None, a wildcard: a code raises `VortexRdfError` on a
        store without a term dictionary, and a code past the dictionary
        matches nothing. `keep`, `limit` and `offset` narrow the match as for
        `match_codes`."""
        ...
    def iter_quads(
        self,
        s: Optional[_Position] = None,
        p: Optional[_Position] = None,
        o: Optional[_Position] = None,
        g: Optional[_Position] = None,
        *,
        keep: Optional[_KeepSpec] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        batch_rows: int = 8192,
        cancel: Optional[CancelToken] = None,
    ) -> QuadIterator:
        """`get_quads` as an iterator (`QuadIterator`): the same rows, order and spelling, read
        `batch_rows` rows at a time, so it holds about one chunk's terms. This call matches the
        pattern; each chunk is read when the iteration reaches it. `keep`, `limit` and `offset`
        narrow the match as for `get_quads`. With a `cancel` token this call and every chunk pull
        race it (`CancelToken`). ``batch_rows=0`` or a malformed term raises ``ValueError``."""
        ...
    def count_quads(
        self,
        s: Optional[_Position] = None,
        p: Optional[_Position] = None,
        o: Optional[_Position] = None,
        g: Optional[_Position] = None,
        *,
        keep: Optional[_KeepSpec] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        cancel: Optional[CancelToken] = None,
    ) -> int:
        """Number of quads matching the pattern, counted from the row
        selection; no term is materialized. `keep` narrows as for
        `match_codes` (Dictionary layout only). `offset` and `limit` window
        the rows as `match_codes` does: `offset` skips that many matched
        rows, and `limit` caps the count and stops the read once that many
        rows are known to exist. With a `cancel` token the count races it
        (`CancelToken`)."""
        ...
    def match_code_bounds(
        self,
        s: Optional[_Position] = None,
        p: Optional[_Position] = None,
        o: Optional[_Position] = None,
        g: Optional[_Position] = None,
        *,
        column: str,
        keep: Optional[_KeepSpec] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        cancel: Optional[CancelToken] = None,
    ) -> Optional[Tuple[int, int]]:
        """The least and the greatest code of `column` (``"s"``, ``"p"``,
        ``"o"`` or ``"g"``) over the rows matching the pattern, as
        ``(least, greatest)``, or None for a match with no row. `keep`,
        `limit` and `offset` narrow the match as for `match_codes`; any other
        `column` raises ``ValueError``. The read needs the Dictionary layout:
        a store without term codes raises ``VortexRdfError``, never None.
        With a `cancel` token the read races it (`CancelToken`): it raises
        ``Cancelled`` when the token is cancelled before the call, while the
        call waits for data, or, on file, between blocks of 65,536 matching
        rows of a pass; on a store in memory the read runs in one step, so a
        cancel stops it only before it starts."""
        ...
    def match_value_counts(
        self,
        s: Optional[_Position] = None,
        p: Optional[_Position] = None,
        o: Optional[_Position] = None,
        g: Optional[_Position] = None,
        *,
        column: str,
        keep: Optional[_KeepSpec] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        cancel: Optional[CancelToken] = None,
    ) -> Tuple[U64Column, U64Column]:
        """The distinct codes of `column` over the rows matching the pattern,
        ascending, and the number of rows holding each, as
        ``(codes, counts)``; two empty columns for a match with no row. The
        arguments are those of `match_code_bounds`. The read needs the
        Dictionary layout: a store without term codes raises
        ``VortexRdfError``. With a `cancel` token the read races it
        (`CancelToken`): it raises ``Cancelled`` when the token is cancelled
        before the call, while the call waits for data, or, on file, between
        blocks of 65,536 matching rows of a pass, or of the codes whose
        searches cost as much; on a store in memory the read runs in one step,
        so a cancel stops it only before it starts."""
        ...
    def view_statistics(
        self,
        s: Optional[_Position] = None,
        p: Optional[_Position] = None,
        o: Optional[_Position] = None,
        g: Optional[_Position] = None,
        *,
        keep: Optional[_KeepSpec] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        cancel: Optional[CancelToken] = None,
    ) -> ViewStatistics:
        """What the store promises about the pattern's view before reading
        it: a hint of its rows and, per position, of the distinct terms
        there. The view is the one `count_quads` counts (positions, `keep`,
        `limit` and `offset` alike), built as Rust chains a match, its keeps
        and its window: a keep that waits for a read, such as one only a
        scan over the rows answers, leaves the rows before it as the bound
        of the count, as a filter still to test them does, and a window runs
        waiting keeps and filters only as far as its last row. Building the
        view is that chain's work, so a keep that runs, or a window over a
        keep or filter that waits, costs about what `count_quads` does for
        the same view. A position the store knows nothing of has no hint. A
        view whose match binds a predicate, on a Dictionary store with
        predicate counts (as every one this version builds has), holds the
        hints of its subjects and objects: exact while its row count is
        exact and is every quad with that predicate, otherwise bounds, the
        lesser of the predicate's counts and the view's row bound. With a
        `cancel` token the call races it (`CancelToken`)."""
        ...
    def match_columns(
        self,
        s: Optional[_Position] = None,
        p: Optional[_Position] = None,
        o: Optional[_Position] = None,
        g: Optional[_Position] = None,
        *,
        keep: Optional[_KeepSpec] = None,
        limit: Optional[int] = None,
        offset: int = 0,
    ) -> Tuple[List[str], List[str], List[str], List[str]]:
        """The same rows as `get_quads`, as four parallel columns; positions,
        `keep`, `limit` and `offset` as for `get_quads`."""
        ...
    def match_column_chunks(
        self,
        s: Optional[_Position] = None,
        p: Optional[_Position] = None,
        o: Optional[_Position] = None,
        g: Optional[_Position] = None,
        *,
        keep: Optional[_KeepSpec] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        columns: Sequence[str] = ("s", "p", "o", "g"),
        batch_rows: int = 8192,
        cancel: Optional[CancelToken] = None,
    ) -> ColumnChunks:
        """`match_columns` in chunks: an iterator (`ColumnChunks`) of at most
        `batch_rows` rows a chunk, in `match_columns`' order and spelling,
        each chunk one list of N-Triples strings per name in `columns`
        (``"s"``, ``"p"``, ``"o"``, ``"g"``, in the order given; a name given
        twice is read once, into two lists of the same strings). A chunk's
        lists keep all its strings until the chunk is let go, so at the same
        `batch_rows` a read peaks up to about twice as high as `iter_quads`'.
        Available on every layout, as `match_columns` is. `keep`, `limit`
        and `offset` narrow the match as for `match_columns`. This call
        matches the pattern; each chunk is read when the iteration reaches
        it. With a
        `cancel` token this call and every pull race it (`CancelToken`).
        ``batch_rows=0``, no column, an unknown name or a malformed term
        raises ``ValueError``."""
        ...

def fold_by_group(
    values: _Values,
    group_ids: _U64s,
    groups: int,
    *,
    validity: Optional[Buffer] = None,
) -> GroupFold:
    """Folds `values` by group: each group's count of values and of nulls,
    the rows of its least and its greatest value, and its sum. `group_ids`
    holds each row's group, below `groups`, as `U64Column.group_ids` numbers
    them. The call releases the GIL.

    A row is null where its validity is 0 or its value is NaN; it counts as a
    null and nowhere else. A `CodeValues` has its own validity, and a
    `validity` beside one raises ``ValueError``; for a buffer, `validity` is a
    buffer of one byte a row, 0 at a null, and without one every row holds a
    value.

    Lengths that differ, a group id not below `groups`, more groups than
    memory can be reserved for, and a buffer of other items than `values` and
    `validity` take raise ``ValueError``; an object that is no buffer raises
    ``TypeError``. A negative `groups`, or one of 2**64 or more, raises
    ``OverflowError``, as does such an int in a `group_ids` sequence."""
    ...

def sum_selections(
    values: _Values,
    rows: _U64s,
    offsets: _U64s,
    *,
    all_but: bool = False,
    validity: Optional[Buffer] = None,
) -> SelectionSums:
    """The count of values and of nulls and the sum of `values` over row
    selections, which may overlap. Selection ``i`` lists
    ``rows[offsets[i]:offsets[i + 1]]``, so ``n`` selections have ``n + 1``
    offsets, from 0 to ``len(rows)``. It is those rows, in any order, each
    added as often as it is listed; or, with `all_but`, every row but those,
    which then strictly ascend within the list (each is above the one before
    it, so none is listed twice). The call releases the GIL.

    `values`, `validity` and what is null are those of `fold_by_group`.
    Offsets that do not cut `rows` into lists, a row the values do not have,
    more selections than memory can be reserved for and, with `all_but`, a
    list that does not strictly ascend raise ``ValueError``.

    A selection costs its listed rows. With `all_but` that holds for the
    integers after one pass over the values; a float selection costs the rows
    it keeps."""
    ...

def engine_counters() -> Dict[str, int]:
    """The work counters, by name, cumulative since the process started.

    They count only with ``VORTEX_RDF_COUNTERS=1`` set when the process starts (one relaxed atomic
    load per site otherwise, and every value stays 0): leaves searched encoded or decoded, resident
    probes, gathers, shared canonical decodes and equality-scan binds, and a located run's zone
    decisions, each with the values it covered.
    """
    ...

def serialize_rdf(
    input_path: _StrPath,
    output_path: _StrPath,
    *,
    format: Optional[str] = None,
    layout: str = "dictionary",
    indexes: Sequence[str] = ...,
) -> None:
    """Serialize an RDF file into a `.vortex` store file.

    The options after the two paths are keyword-only. `format` is detected
    from the input file extension when omitted; `layout` defaults to
    `"dictionary"`, the default shared by the JS bindings and the CLI.

    The build keeps its memory within a budget of 1 GiB, or of what the
    environment variable ``VORTEX_RDF_BUILD_MEMORY`` sets (``512M``, say), and
    sorts on disk what does not fit: beside the output, or in the directory
    ``VORTEX_RDF_SPILL_DIR`` names. A JSON-LD document that is one object,
    rather than an array of nodes, comes on top of the budget: the parser
    holds all of it before it gives the first quad.

    An unknown format, layout or index name raises ``ValueError``, as does a
    budget that is no size or below the build's least; a failed read or write
    raises ``OSError``, and an input that does not parse ``VortexRdfError``.
    """
    ...
