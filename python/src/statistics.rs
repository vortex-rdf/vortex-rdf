//! What a store promises about a pattern's view before reading it
//! ([`ViewStatistics`]), as core's `ViewStatistics` holds it: the rows' hint
//! and each position's distinct-count hint, values Python compares, hashes
//! and prints.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use vortex_rdf_core::{DistinctCountHint, RowCountHint, ViewStatistics as CoreStatistics};

/// A count, exact or bounded: the count is at most `upper_bound`, and
/// `exact` is the count where the store knows it, else `None`. Immutable.
#[pyclass(frozen, eq, hash, module = "vortex_rdf._native")]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct CountHint {
    /// The count, or `None` where only its bound is known.
    #[pyo3(get)]
    exact: Option<usize>,
    /// The most the count can be: the count itself where it is known.
    #[pyo3(get)]
    upper_bound: usize,
}

#[pymethods]
impl CountHint {
    /// The hint of a count known to be `exact`, or only to be at most
    /// `upper_bound` when `exact` is `None`; an exact count past its bound
    /// is a `ValueError`.
    #[new]
    fn new(exact: Option<usize>, upper_bound: usize) -> PyResult<Self> {
        match exact {
            Some(exact) if exact > upper_bound => Err(PyValueError::new_err(format!(
                "exact count {exact} is past its upper bound {upper_bound}"
            ))),
            _ => Ok(Self { exact, upper_bound }),
        }
    }

    fn __repr__(&self) -> String {
        let exact = self
            .exact
            .map_or_else(|| "None".to_owned(), |n| n.to_string());
        format!("CountHint(exact={exact}, upper_bound={})", self.upper_bound)
    }
}

impl From<RowCountHint> for CountHint {
    fn from(hint: RowCountHint) -> Self {
        Self {
            exact: hint.exact,
            upper_bound: hint.upper_bound,
        }
    }
}

impl From<DistinctCountHint> for CountHint {
    fn from(hint: DistinctCountHint) -> Self {
        Self {
            exact: hint.exact,
            upper_bound: hint.upper_bound,
        }
    }
}

/// What a store promises about a pattern's view before reading it
/// (`VortexRdfStore.view_statistics`): the hint of its rows and, per
/// position, of the distinct terms its rows hold there. Immutable.
#[pyclass(frozen, eq, hash, module = "vortex_rdf._native")]
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ViewStatistics {
    /// The hint of the view's rows.
    #[pyo3(get)]
    rows: CountHint,
    distinct_counts: [Option<CountHint>; 4],
}

/// A position's hint, or `None`, as a 4-tuple holds it.
type DistinctCounts = (
    Option<CountHint>,
    Option<CountHint>,
    Option<CountHint>,
    Option<CountHint>,
);

#[pymethods]
impl ViewStatistics {
    /// The hints of the distinct terms the view's rows hold at `s`, `p`, `o`
    /// and `g`, in that order, each `None` where the store knows nothing
    /// without reading.
    #[getter]
    fn distinct_counts(&self) -> DistinctCounts {
        let [s, p, o, g] = self.distinct_counts;
        (s, p, o, g)
    }

    fn __repr__(&self) -> String {
        let hints = self
            .distinct_counts
            .map(|hint| hint.map_or_else(|| "None".to_owned(), |hint| hint.__repr__()));
        format!(
            "ViewStatistics(rows={}, distinct_counts=({}))",
            self.rows.__repr__(),
            hints.join(", ")
        )
    }
}

impl From<CoreStatistics> for ViewStatistics {
    fn from(statistics: CoreStatistics) -> Self {
        Self {
            rows: statistics.rows.into(),
            distinct_counts: statistics
                .distinct_counts
                .map(|hint| hint.map(CountHint::from)),
        }
    }
}
