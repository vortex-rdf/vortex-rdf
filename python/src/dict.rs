//! The dictionary handle ([`TermDict`]) and its batch decode
//! ([`decode_slice`]): a repeated code is decoded once while a small cache
//! still holds it, and no per-occurrence term string is built. A match's
//! code rows are spelled the same way ([`crate::decode`]).

use std::ops::Range;

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedStr;
use pyo3::types::PyString;
use vortex_buffer::Buffer;
use vortex_rdf_core::VortexRdfError as CoreError;
use vortex_rdf_core::{
    CaseMap, DictReader, TermCode, TermPredicate as CorePredicate, TextOptions, distinct_codes,
};

use crate::decode::PackedTerms;
use crate::kernels::U64Column;
use crate::probes::code_range;
use crate::sections::TypeSections;
use crate::u64s::extract_u64s;
use crate::values::{CodeValues, parse_column};
use crate::{detached, py_err};

/// The code [`TermDict::encode`] answers for a term the dictionary lacks,
/// `VortexRdfStore.ABSENT`: 2^63 - 1, as Java's, past every dictionary, so
/// at a position or in a keep it matches nothing.
pub(crate) const ABSENT: TermCode = i64::MAX as TermCode;

/// The longest batch [`TermDict::encode_many`] answers in place on a
/// resident dictionary, the GIL held, as [`TermDict::encode`] answers one
/// term. That spares a detached call's GIL release and `block_on`, some
/// 1,200 instructions: a tenth of a one-term batch's cost, under 0.3% of a
/// 64-term one's. A longer batch releases the GIL, so other threads run
/// while it is looked up.
const ENCODE_IN_PLACE_MAX: usize = 64;

/// An immutable handle on a store's term dictionary, resident or left in
/// its file. Decodes term codes to their N-Triples strings. A handle on a
/// file-backed dictionary keeps the file's mapping alive.
///
/// A file-backed handle answers every lookup by reading the dictionary
/// child (through a bounded cache of rebuilt windows), GIL released, on the
/// bindings' runtime. A resident one answers from memory: `decode`,
/// `encode` and an `encode_many` of up to 64 terms in place, the GIL held;
/// `decode_many`, `filter_codes`, `filter_ranges`, `prefix_range`,
/// `lower_bound`, the reads of values and a longer `encode_many`
/// GIL-released. `sections` answers from memory, in place, on either.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct TermDict {
    pub(crate) reader: DictReader,
}

/// Decodes `codes` through `reader` GIL-released into Python strings, a
/// repeated code sharing its string while the cache below still holds it.
/// `codes` is Rust-owned memory, never a view borrowed from a Python buffer,
/// which cannot cross the GIL release: the buffer [`extract_u64s`] returns.
///
/// The distinct codes are found as every binding finds them
/// ([`distinct_codes`]): a direct-mapped cache of recent codes, indexed by
/// the code's low bits, so an occurrence whose bucket holds its own code
/// reuses that slot instead of decompressing and allocating again. A hit
/// requires the stored code to match, so a collision — or a column holding
/// more live terms than there are buckets — costs only a re-decode and
/// never yields a wrong term.
///
/// Runs in two phases, because Python objects cannot be built while
/// detached from the interpreter. The decode loop runs GIL-released and
/// produces the distinct terms, packed into one buffer ([`PackedTerms`],
/// with no `String` per term), plus a per-occurrence index into them; the
/// GIL is then retaken to build one `PyString` per distinct term from a
/// slice of that buffer and clone a reference per occurrence. When
/// nothing was shared those indices are the identity, and the strings are
/// built straight from the decode order.
fn decode_slice(
    py: Python<'_>,
    reader: &DictReader,
    codes: &[TermCode],
) -> PyResult<Vec<Option<Py<PyString>>>> {
    // `slots[i]` indexes `decoded` for the i-th code, so the mapping from
    // occurrence to decoded term survives the GIL boundary as plain data.
    let (slots, decoded) = detached(py, || {
        let (distinct, slots) = distinct_codes::<1>(codes.iter().copied());
        // One read of the distinct codes: a cursor over the resident terms,
        // or one batched read of the file-backed child.
        async move {
            let mut decoded = PackedTerms::new(distinct.len());
            reader
                .decode_many_with(&distinct, |i, term| decoded.set(i, term))
                .await?;
            Ok::<_, CoreError>((slots, decoded))
        }
    })?;

    let build = |i: usize| decoded.get(i).map(|term| PyString::new(py, term).unbind());

    // Nothing was shared, so `slots` is the identity: every string is used
    // exactly once and can be moved straight out, skipping the lookup table
    // and the per-occurrence refcount bump.
    if decoded.len() == slots.len() {
        return Ok((0..slots.len()).map(build).collect());
    }

    let interned: Vec<Option<Py<PyString>>> = (0..decoded.len()).map(build).collect();
    Ok(slots
        .into_iter()
        .map(|slot| interned[slot].as_ref().map(|s| s.clone_ref(py)))
        .collect())
}

#[pymethods]
impl TermDict {
    /// The N-Triples string for `code`, or `None` when the code is out of
    /// this dictionary's range. A code is an int from 0 to 2**64 - 1: a
    /// negative one, or one of 2**64 or more, raises `OverflowError`.
    fn decode(&self, py: Python<'_>, code: TermCode) -> PyResult<Option<String>> {
        // A resident dictionary answers in place, the GIL held: for one code
        // (or `encode`'s one term) that is cheaper than a detached call's GIL
        // release and `block_on`.
        if let Some(snapshot) = self.reader.snapshot() {
            return Ok(snapshot.decode(code));
        }
        detached(py, || self.reader.decode(code))
    }

    /// The code of the term `term`, or [`ABSENT`] when this dictionary does
    /// not hold it: a code past every dictionary, so the answer can be bound
    /// to a position as it is, where a term the dictionary lacks matches no
    /// quad. The inverse of [`decode`](Self::decode), tolerant of spelling:
    /// an IRI with or without angle brackets, a literal with escape variants
    /// or an explicit `xsd:string` type, an upper-case language tag, and the
    /// default graph as `""`, `default` or `[]` all resolve to the stored
    /// form's code. A malformed term raises `ValueError`.
    fn encode(&self, py: Python<'_>, term: &str) -> PyResult<TermCode> {
        let code = match self.reader.snapshot() {
            Some(snapshot) => snapshot.encode(term).map_err(py_err)?,
            None => detached(py, || self.reader.encode(term))?,
        };
        Ok(code.unwrap_or(ABSENT))
    }

    /// [`encode`](Self::encode) over a sequence of terms, in order. A
    /// resident dictionary answers a batch of up to 64
    /// ([`ENCODE_IN_PLACE_MAX`]) terms in place, the GIL held, as `encode`
    /// answers one term; a longer batch, and any batch on a file-backed
    /// dictionary, is encoded in one GIL-released call. The terms are read
    /// where their `str`s hold them, not copied. A malformed term raises
    /// `ValueError`, and a term with no UTF-8 form (a lone surrogate)
    /// `UnicodeEncodeError`.
    fn encode_many(&self, py: Python<'_>, terms: Vec<PyBackedStr>) -> PyResult<Vec<TermCode>> {
        let terms: Vec<&str> = terms.iter().map(|term| &**term).collect();
        let codes = match self.reader.snapshot() {
            Some(snapshot) if terms.len() <= ENCODE_IN_PLACE_MAX => {
                snapshot.encode_many(&terms).map_err(py_err)?
            }
            _ => detached(py, || self.reader.encode_many(&terms))?,
        };
        Ok(codes
            .into_iter()
            .map(|code| code.unwrap_or(ABSENT))
            .collect())
    }

    /// `kind` over the candidate `codes`: `(passed, undecided)`, both
    /// ascending subsets of `codes`; a candidate in neither fails. `codes`
    /// (a `U64Column`, a u64 buffer or any int sequence) must be sorted,
    /// unique and inside the dictionary, else `ValueError`. String kinds
    /// (`str_prefix`, `contains`, `strstarts`, `strends`, `regex`) test the
    /// term's text: by default rdflib's `string()` (string literals only);
    /// `as_str=True` reads SPARQL `STR(term)` instead, where a blank node, or
    /// a literal whose datatype rdflib normalizes, is undecided. `case`
    /// ("lower"/"upper") then wraps that text in Python's
    /// `str.lower()`/`str.upper()`, decided on ASCII text only: `contains`
    /// with `as_str=True, case="lower"` is `CONTAINS(LCASE(STR(?x)), c)`.
    /// The constant of `contains`/`strstarts`/`strends` is a strict
    /// N-Triples spelling (a malformed one is a `ValueError`); `regex` takes
    /// the pattern as `arg` and the SPARQL `flags` (`i`, `s` and `m` apply,
    /// any other letter is ignored), and decides a subset of patterns —
    /// every text is undecided for the others, and for one whose compiled
    /// program is large (counted repetitions that multiply). Only the
    /// dictionary windows holding candidates the kind ranges do not decide
    /// are read; no verdict is memoized. `lang_matches` is BCP 47 basic
    /// filtering, decided for `*` and for a range of ASCII letters, digits
    /// and hyphens; any other range, which rdflib may read differently
    /// (`en-*`, padding whitespace), leaves the language-tagged literals
    /// undecided. The numeric kinds (`num_lt` … `num_ne`) follow SPARQL 1.1:
    /// a number compares by value after XPath's type promotion (an
    /// `xsd:float` is single precision), ordering a literal without a
    /// numeric value or testing it with `num_eq` fails, and a value an
    /// engine may hold apart from the spec is undecided. The date and
    /// dateTime kinds (`date_lt`, `date_le`, `date_gt`, `date_ge`, `date_eq`,
    /// `date_ne` and the same six under `datetime_`) compare with an
    /// `xsd:date` or `xsd:dateTime` constant, an N-Triples literal of that
    /// datatype or its bare lexical form: two values that both have a
    /// timezone as instants (a date by its first moment), two that both have
    /// none in local time, and where only one has a timezone every operator
    /// is undecided. A value the dictionary does not hold (a dateTime finer
    /// than a microsecond, a date or dateTime out of the stored range) is
    /// undecided, and a constant out of that range leaves every value
    /// undecided. A dateTime constant between two microseconds, as an
    /// engine's `NOW()` can be, leaves a term at either decided only where
    /// both give one verdict. Ordering a literal of another datatype or one
    /// whose form its datatype does not allow fails, and so does `_eq`, while
    /// `_ne` leaves both undecided; an `xsd:dateTimeStamp` is undecided
    /// against a dateTime. `_native.pyi` has the exact rules. An unknown kind
    /// or an invalid argument or option raises `ValueError`.
    #[pyo3(signature = (kind, arg, codes, *, flags = "", case = None, as_str = false))]
    // The parameters are the Python signature.
    #[allow(clippy::too_many_arguments)]
    fn filter_codes(
        &self,
        py: Python<'_>,
        kind: &str,
        arg: &str,
        codes: &Bound<'_, PyAny>,
        flags: &str,
        case: Option<&str>,
        as_str: bool,
    ) -> PyResult<(U64Column, U64Column)> {
        let predicate = parse_predicate(kind, arg, flags, case, as_str)?;
        self.filter(py, &predicate, codes)
    }

    /// The conjunction of `predicates` over the candidate `codes`, as
    /// `filter_codes` answers one predicate: a candidate every predicate
    /// passes passes, one a predicate fails fails, the rest are undecided.
    /// One GIL-released call reads each candidate the kinds leave open once
    /// for all the predicates, so a range such as `num_gt 5` and `num_lt 10`
    /// costs one read of its candidates, where a `filter_codes` call per
    /// bound reads them twice. `predicates` is an iterable of
    /// `TermPredicate`, not empty (else `ValueError`); a str, or anything
    /// in it that is no `TermPredicate`, is a `TypeError`.
    fn filter_codes_all(
        &self,
        py: Python<'_>,
        predicates: &Bound<'_, PyAny>,
        codes: &Bound<'_, PyAny>,
    ) -> PyResult<(U64Column, U64Column)> {
        let predicate = conjunction(predicates, "filter_codes_all")?;
        self.filter(py, &predicate, codes)
    }

    /// The type sections: which codes are of which term class, language tag
    /// or datatype, in code order, read from memory under either residency.
    fn sections(&self) -> TypeSections {
        TypeSections::new(self.reader.clone())
    }

    /// The codes `kind` decides over the whole dictionary by the order of
    /// the codes, with no candidates: `(passed, undecided)`, two lists of
    /// half-open ranges `(lo, hi)`, each ascending with a code between any
    /// two of its ranges. Every code of a passed range passes, and every
    /// code in neither list fails; `filter_codes` decides the undecided
    /// codes a caller's rows hold, or leaves them to the caller. `passed`
    /// is a keep as it stands. `arg` and the options are `filter_codes`',
    /// refused with its `ValueError`. On file it reads the leaves of the
    /// value columns where a comparison's ranges end, and the windows a
    /// prefix's IRIs are searched in, GIL released.
    #[pyo3(signature = (kind, arg, *, flags = "", case = None, as_str = false))]
    fn filter_ranges(
        &self,
        py: Python<'_>,
        kind: &str,
        arg: &str,
        flags: &str,
        case: Option<&str>,
        as_str: bool,
    ) -> PyResult<(CodePairs, CodePairs)> {
        self.ranges(py, &parse_predicate(kind, arg, flags, case, as_str)?)
    }

    /// The conjunction of `predicates` as code ranges, as `filter_ranges`
    /// answers one predicate: a code every predicate passes passes, one a
    /// predicate fails fails, the rest are undecided. `predicates` is taken
    /// and refused as `filter_codes_all` takes it.
    fn filter_ranges_all(
        &self,
        py: Python<'_>,
        predicates: &Bound<'_, PyAny>,
    ) -> PyResult<(CodePairs, CodePairs)> {
        self.ranges(py, &conjunction(predicates, "filter_ranges_all")?)
    }

    /// The values the value column named `column` holds for `codes` (a
    /// `U64Column`, a u64 buffer or any int sequence), a row a code in the
    /// list's order, in any order and with repeats: null at a code with no
    /// value in the column. An unknown column name, or a code outside the
    /// dictionary, is a `ValueError`. No term is read; on file, only the
    /// column's leaves that hold the codes' values are, GIL released.
    fn values_of_codes(
        &self,
        py: Python<'_>,
        column: &str,
        codes: &Bound<'_, PyAny>,
    ) -> PyResult<CodeValues> {
        let column = parse_column(column)?;
        let codes = code_list(codes)?;
        CodeValues::read(py, column, || {
            self.reader.values_of_codes(column, codes.as_slice())
        })
    }

    /// The values the value column named `column` holds for the code range
    /// `codes` (a `range` with step 1, or a 2-tuple `(lo, hi)`), a row for
    /// every code, ascending, as `values_of_codes` answers a list. Over a
    /// section's `valued` codes every row of the section's column is set
    /// and none descends, but for the days of dates with a timezone, which
    /// are ordered by their first moments (`date * 1440 - tz_offset`, in
    /// minutes). A range that is reversed or leaves the dictionary is a
    /// `ValueError`.
    fn values_of_range(
        &self,
        py: Python<'_>,
        column: &str,
        codes: &Bound<'_, PyAny>,
    ) -> PyResult<CodeValues> {
        let column = parse_column(column)?;
        let codes = code_range(codes)?.ok_or_else(|| {
            PyValueError::new_err(
                "codes is a code range: a range with step 1, or a 2-tuple (lo, hi)",
            )
        })?;
        CodeValues::read(py, column, || self.reader.values_of_range(column, codes))
    }

    /// The half-open code range `(lo, hi)` of the terms whose N-Triples
    /// spelling starts with `prefix`: a term kind (`"` for literals, `<`
    /// for IRIs, `_:` for blank nodes), or the IRIs or the blank nodes
    /// spelled with a longer prefix (an IRI namespace,
    /// `<http://example.org/`), which sort by their text. Codes rank the
    /// literals by type and then by value, so the literals spelled with a
    /// longer prefix are not one range: a `ValueError`.
    fn prefix_range(&self, py: Python<'_>, prefix: &str) -> PyResult<(TermCode, TermCode)> {
        detached(py, || self.reader.prefix_range(prefix))
    }

    /// The code of the first term not below `term` in the dictionary's
    /// order, by type and then by value, `term` standing where its own type
    /// and value put it — a present term's own code, where an absent one
    /// would sort, or the dictionary's size when every term is below it.
    fn lower_bound(&self, py: Python<'_>, term: &str) -> PyResult<TermCode> {
        detached(py, || self.reader.lower_bound(term))
    }

    /// Whether the terms are read from the store's file on demand (`True`)
    /// rather than held in memory.
    #[getter]
    fn file_backed(&self) -> bool {
        self.reader.is_file_backed()
    }

    /// Decode a batch of codes in one call, releasing the GIL for the whole
    /// batch.
    ///
    /// `codes` is preferably a [`U64Column`] (a column from `match_codes`
    /// passes directly, its buffer shared rather than copied) or a u64
    /// buffer (`memoryview(col).cast("Q")`, `array("Q", ...)`, a `uint64`
    /// NumPy array), read in one bulk copy with no per-element Python-int
    /// conversion; a non-negative `int64` buffer is read the same way, and a
    /// byte-typed buffer — the raw view a `U64Column` exports — is
    /// reinterpreted as native-endian u64s. A buffer of other items (a
    /// `cast("I")` view, a u32 array) raises `ValueError`. Any other sequence
    /// of ints still works, at one `PyLong` extraction per code.
    ///
    /// A repeated code usually yields the same Python string object, as
    /// [`decode_slice`] describes.
    fn decode_many(
        &self,
        py: Python<'_>,
        codes: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<Option<Py<PyString>>>> {
        decode_slice(py, &self.reader, &extract_u64s(codes)?)
    }

    fn __len__(&self) -> usize {
        self.reader.len()
    }

    fn __repr__(&self) -> String {
        format!(
            "TermDict(len={}, file_backed={})",
            self.reader.len(),
            if self.reader.is_file_backed() {
                "True"
            } else {
                "False"
            }
        )
    }
}

impl TermDict {
    /// `predicate` over the candidate `codes`, GIL-released: the answer of
    /// `filter_codes` and `filter_codes_all`.
    fn filter(
        &self,
        py: Python<'_>,
        predicate: &CorePredicate,
        codes: &Bound<'_, PyAny>,
    ) -> PyResult<(U64Column, U64Column)> {
        let codes = code_list(codes)?;
        let (passed, undecided) =
            detached(py, || self.reader.filter_codes(predicate, codes.as_slice()))?;
        Ok((U64Column::from(passed), U64Column::from(undecided)))
    }

    /// The code ranges `predicate` passes and leaves undecided,
    /// GIL-released: the answer of `filter_ranges` and `filter_ranges_all`.
    fn ranges(
        &self,
        py: Python<'_>,
        predicate: &CorePredicate,
    ) -> PyResult<(CodePairs, CodePairs)> {
        let ranges = detached(py, || self.reader.filter_ranges(predicate))?;
        let pairs = |ranges: Vec<Range<TermCode>>| -> CodePairs {
            ranges
                .into_iter()
                .map(|range| (range.start, range.end))
                .collect()
        };
        Ok((pairs(ranges.passed), pairs(ranges.undecided)))
    }
}

/// The codes of a `codes` argument, as [`extract_u64s`] reads them. Like a
/// keep's code set, whatever is no u64 code list is a bad value: `ValueError`.
fn code_list(codes: &Bound<'_, PyAny>) -> PyResult<Buffer<TermCode>> {
    extract_u64s(codes).map_err(|e| {
        PyValueError::new_err(format!(
            "codes is a U64Column, a u64 buffer or a sequence of non-negative ints below 2**64: \
             {e}"
        ))
    })
}

/// Half-open code ranges as the `(lo, hi)` pairs Python takes and gives.
type CodePairs = Vec<(TermCode, TermCode)>;

/// A term predicate of `TermDict.filter_codes_all` and `filter_ranges_all`:
/// `filter_codes`' `kind`, `arg` and options, checked when it is built.
/// Immutable; it keeps its arguments as given, readable, so a recorded call
/// can be built again.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct TermPredicate {
    #[pyo3(get)]
    kind: String,
    #[pyo3(get)]
    arg: String,
    #[pyo3(get)]
    flags: String,
    #[pyo3(get)]
    case: Option<String>,
    #[pyo3(get)]
    as_str: bool,
    predicate: CorePredicate,
}

#[pymethods]
impl TermPredicate {
    /// `kind` of `arg` under the string kinds' options, as `filter_codes`
    /// reads them: what `filter_codes` refuses raises its `ValueError`.
    #[new]
    #[pyo3(signature = (kind, arg, *, flags = "", case = None, as_str = false))]
    fn new(kind: &str, arg: &str, flags: &str, case: Option<&str>, as_str: bool) -> PyResult<Self> {
        let predicate = parse_predicate(kind, arg, flags, case, as_str)?;
        Ok(Self {
            kind: kind.to_owned(),
            arg: arg.to_owned(),
            flags: flags.to_owned(),
            case: case.map(str::to_owned),
            as_str,
            predicate,
        })
    }

    fn __repr__(&self) -> String {
        format!("TermPredicate({})", self.predicate)
    }
}

/// The conjunction of the `predicates` given to `method`: an iterable of
/// [`TermPredicate`], not empty (else a `ValueError` naming `method`). A
/// str, or anything in it that is no `TermPredicate`, is a `TypeError`.
fn conjunction(predicates: &Bound<'_, PyAny>, method: &str) -> PyResult<CorePredicate> {
    // A str iterates as strs: refused whole, by name.
    if predicates.is_instance_of::<PyString>() {
        return Err(PyTypeError::new_err(
            "predicates is an iterable of TermPredicate, not a str",
        ));
    }
    let members = predicates
        .try_iter()?
        .map(|item| {
            let item = item?;
            match item.cast::<TermPredicate>() {
                Ok(member) => Ok(member.get().predicate.clone()),
                Err(_) => Err(PyTypeError::new_err(format!(
                    "predicates holds TermPredicate objects only, not {}",
                    item.get_type().name()?
                ))),
            }
        })
        .collect::<PyResult<Vec<_>>>()?;
    if members.is_empty() {
        return Err(PyValueError::new_err(format!(
            "{method} needs at least one predicate"
        )));
    }
    Ok(CorePredicate::All(members))
}

/// `kind` of `arg` under `filter_codes`' options (`case` is `None`,
/// `"lower"` or `"upper"`): an unknown kind or an invalid argument or option
/// is a `ValueError`.
fn parse_predicate(
    kind: &str,
    arg: &str,
    flags: &str,
    case: Option<&str>,
    as_str: bool,
) -> PyResult<CorePredicate> {
    let case = match case {
        None => None,
        Some("lower") => Some(CaseMap::Lower),
        Some("upper") => Some(CaseMap::Upper),
        Some(other) => {
            return Err(PyValueError::new_err(format!(
                "case must be None, \"lower\" or \"upper\", got {other:?}"
            )));
        }
    };
    let options = TextOptions {
        flags: flags.to_owned(),
        case,
        as_str,
    };
    CorePredicate::parse_with(kind, arg, &options).map_err(py_err)
}
