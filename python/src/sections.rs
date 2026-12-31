//! The dictionary's type sections ([`TypeSections`]): which codes are of
//! which term class, language tag or datatype, as core's type section map
//! holds them, and one section's fields as a value ([`TypeSection`]) Python
//! compares, hashes and prints. The map is in memory under both residencies,
//! so every call answers in place, the GIL held.

use std::ops::Range;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyIterator, PyList, PyTuple};
use vortex_rdf_core::{DictReader, TermClass, TermCode, TypeSection as CoreSection, ValueColumn};

/// A dictionary's sections in code order, a section being the terms of one
/// class and one language tag or datatype. Sized and iterable; the lookups
/// answer sections, each of which has its `index`. A handle on a file-backed
/// dictionary's sections keeps the file's mapping alive.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct TypeSections {
    reader: DictReader,
}

#[pymethods]
impl TypeSections {
    fn __len__(&self) -> usize {
        self.reader.sections().len()
    }

    /// The sections, in code order.
    fn __iter__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyIterator>> {
        PyList::new(py, self.at(0..self.__len__()))?.try_iter()
    }

    /// The section holding `code`, or `None` for a code no term has. A code
    /// is an int from 0 to 2**64 - 1: a negative one, or one of 2**64 or
    /// more, raises `OverflowError`.
    fn section_of_code(&self, code: TermCode) -> Option<TypeSection> {
        let sections = self.reader.sections();
        sections
            .section_of_code(code)
            .map(|index| sections.section(index).into())
    }

    /// The section of the class named `term_class` labelled `label`: a
    /// language tag or a datatype IRI as spelled, or `""` in a class of one
    /// section. `None` where the dictionary has no such section; an unknown
    /// class name is a `ValueError`.
    fn find(&self, term_class: &str, label: &str) -> PyResult<Option<TypeSection>> {
        let sections = self.reader.sections();
        Ok(sections
            .find(parse_class(term_class)?, label)
            .map(|index| sections.section(index).into()))
    }

    /// The sections of the class named `term_class`, in code order: none for
    /// a class no term has, a `ValueError` for an unknown name.
    fn sections_of_class(&self, term_class: &str) -> PyResult<Vec<TypeSection>> {
        let class = parse_class(term_class)?;
        Ok(self.at(self.reader.sections().sections_of_class(class)))
    }

    /// `(passed, undecided)`: the sections of the language tags SPARQL's
    /// `langMatches` matches against the language range `range`, and those
    /// it leaves undecided (a tag, or the range, outside ASCII letters,
    /// digits and hyphens).
    fn lang_range(&self, range: &str) -> (Vec<TypeSection>, Vec<TypeSection>) {
        let matched = self.reader.sections().lang_range(range);
        let sections = |runs: Vec<Range<usize>>| self.at(runs.into_iter().flatten());
        (sections(matched.passed), sections(matched.undecided))
    }

    fn __repr__(&self) -> String {
        format!("TypeSections(len={})", self.__len__())
    }
}

impl TypeSections {
    /// The sections of the dictionary `reader` reads.
    pub(crate) fn new(reader: DictReader) -> Self {
        Self { reader }
    }

    /// The sections at the positions `indexes`, in their order.
    fn at(&self, indexes: impl IntoIterator<Item = usize>) -> Vec<TypeSection> {
        let sections = self.reader.sections();
        indexes
            .into_iter()
            .map(|index| sections.section(index).into())
            .collect()
    }
}

/// The class `name` spells; `ValueError` for any other text.
fn parse_class(name: &str) -> PyResult<TermClass> {
    TermClass::from_name(name).ok_or_else(|| {
        PyValueError::new_err(format!(
            "unknown term class {name:?}: expected default-graph, string, lang-string, boolean, \
             numeric, temporal, temporal-zoned, datatype, malformed, iri, blank or foreign"
        ))
    })
}

/// One section of a dictionary: its terms' class and label, the value
/// columns they fill, and their codes, each range half-open as `(lo, hi)`.
/// Immutable.
#[pyclass(frozen, eq, hash, module = "vortex_rdf._native")]
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct TypeSection {
    /// The section's position among the dictionary's sections.
    #[pyo3(get)]
    index: usize,
    /// The name of its terms' class.
    #[pyo3(get)]
    term_class: &'static str,
    /// The language tag or the datatype IRI of its terms, as spelled; empty
    /// in a class of one section.
    #[pyo3(get)]
    label: String,
    /// The column holding its valued terms' values, or `None`.
    #[pyo3(get)]
    column: Option<&'static str>,
    columns: Vec<&'static str>,
    /// Its terms' codes.
    #[pyo3(get)]
    codes: (TermCode, TermCode),
    /// The codes of its valued terms, in value order.
    #[pyo3(get)]
    valued: (TermCode, TermCode),
    /// The codes of its terms with no value, in spelling order.
    #[pyo3(get)]
    tail: (TermCode, TermCode),
    /// Whether a valued term of an `xsd:decimal` section has a fraction of
    /// more than 15 significant digits, which no double holds exactly.
    #[pyo3(get)]
    has_long_fractions: bool,
}

#[pymethods]
impl TypeSection {
    /// Every column its valued terms fill, `column` first.
    #[getter]
    fn columns<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        PyTuple::new(py, &self.columns)
    }

    fn __repr__(&self) -> String {
        // As Python spells a tuple of strings: one item keeps its comma.
        let columns = match self.columns[..] {
            [column] => format!("({column:?},)"),
            _ => {
                let names: Vec<String> = self.columns.iter().map(|c| format!("{c:?}")).collect();
                format!("({})", names.join(", "))
            }
        };
        format!(
            "TypeSection(index={}, term_class={:?}, label={:?}, columns={columns}, codes={:?}, \
             valued={:?}, tail={:?}, has_long_fractions={})",
            self.index,
            self.term_class,
            self.label,
            self.codes,
            self.valued,
            self.tail,
            if self.has_long_fractions {
                "True"
            } else {
                "False"
            }
        )
    }
}

impl From<CoreSection<'_>> for TypeSection {
    fn from(section: CoreSection<'_>) -> Self {
        let ends = |codes: Range<TermCode>| (codes.start, codes.end);
        Self {
            index: section.index(),
            term_class: section.class().name(),
            label: section.label().to_owned(),
            column: section.column().map(ValueColumn::name),
            columns: section.columns().map(ValueColumn::name).collect(),
            codes: ends(section.codes()),
            valued: ends(section.valued()),
            tail: ends(section.tail()),
            has_long_fractions: section.has_long_fractions(),
        }
    }
}
