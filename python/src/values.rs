//! The values of a value column read by code ([`CodeValues`]): the raw
//! values as a read-only buffer, which of them are set, and the rows as
//! Python objects.

use std::future::Future;
use std::os::raw::c_int;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString};
use pyo3::{IntoPyObjectExt, ffi};
use vortex_buffer::Buffer;
use vortex_rdf_core::VortexRdfError as CoreError;
use vortex_rdf_core::{CodeValues as CoreValues, ValueBuffer, ValueColumn};

use crate::kernels::fill_view;
use crate::{detached, one_of};

/// The values one value column holds for a list or a range of codes, a row
/// a code. The raw values are exposed through the buffer protocol as
/// `U64Column`'s are, `memoryview(v).cast(v.format)`: one item a row, two
/// 64-bit words for a decimal, and 0 or `False` at a null row, which
/// `validity` tells from a value. Read-only; it owns its memory, so it
/// outlives the dictionary it was read from.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct CodeValues {
    column: ValueColumn,
    rows: Rows,
    /// One byte a row, 1 where the row holds a value.
    #[pyo3(get)]
    validity: Py<PyBytes>,
}

/// The raw values, a null row's 0 or `false`, in the types Python views
/// them as: core's own buffers, but for the booleans, which core packs in
/// bits.
enum Rows {
    Bool(Vec<bool>),
    I16(Buffer<i16>),
    I32(Buffer<i32>),
    I64(Buffer<i64>),
    F32(Buffer<f32>),
    F64(Buffer<f64>),
    Decimal {
        /// The unscaled values.
        values: Buffer<i128>,
        precision: u8,
        scale: u8,
    },
}

impl Rows {
    /// The rows of `values`, read from `column`: `InvalidOperation` for a
    /// type of values this binding has no view of.
    fn new(column: ValueColumn, values: ValueBuffer) -> Result<Self, CoreError> {
        Ok(match values {
            ValueBuffer::Boolean(bits) => Rows::Bool(bits.iter().collect()),
            ValueBuffer::Int(values) | ValueBuffer::Datetime(values) => Rows::I64(values),
            ValueBuffer::Decimal {
                values,
                precision,
                scale,
            } => Rows::Decimal {
                values,
                precision,
                scale,
            },
            ValueBuffer::Float(values) => Rows::F32(values),
            ValueBuffer::Double(values) | ValueBuffer::Number(values) => Rows::F64(values),
            ValueBuffer::Date(values) => Rows::I32(values),
            ValueBuffer::TzOffset(values) => Rows::I16(values),
            _ => {
                return Err(CoreError::InvalidOperation(format!(
                    "the Python binding cannot read the value column \"{}\"",
                    column.name()
                )));
            }
        })
    }
}

#[pymethods]
impl CodeValues {
    /// The name of the column the values are read from.
    #[getter]
    fn column(&self) -> &'static str {
        self.column.name()
    }

    /// The `struct` format of the buffer's items, for `memoryview.cast`.
    #[getter]
    fn format(&self) -> &'static str {
        match self.rows {
            Rows::Bool(_) => "?",
            Rows::I16(_) => "h",
            Rows::I32(_) => "i",
            Rows::I64(_) | Rows::Decimal { .. } => "q",
            Rows::F32(_) => "f",
            Rows::F64(_) => "d",
        }
    }

    /// The most digits an unscaled decimal of the column has; `None` for
    /// another column.
    #[getter]
    fn precision(&self) -> Option<u8> {
        match self.rows {
            Rows::Decimal { precision, .. } => Some(precision),
            _ => None,
        }
    }

    /// The digits of a decimal's fraction: a value is its unscaled integer
    /// times 10^-`scale`. `None` for another column.
    #[getter]
    fn scale(&self) -> Option<u8> {
        match self.rows {
            Rows::Decimal { scale, .. } => Some(scale),
            _ => None,
        }
    }

    /// The rows as Python objects, `None` at a null row: a `bool`, an `int`,
    /// a `float`, or an exact `decimal.Decimal`.
    fn to_list<'py>(&self, py: Python<'py>) -> PyResult<Vec<Option<Bound<'py, PyAny>>>> {
        let validity = self.validity.as_bytes(py);
        match &self.rows {
            Rows::Bool(values) => objects(py, values, validity),
            Rows::I16(values) => objects(py, values, validity),
            Rows::I32(values) => objects(py, values, validity),
            Rows::I64(values) => objects(py, values, validity),
            Rows::F32(values) => objects(py, values, validity),
            Rows::F64(values) => objects(py, values, validity),
            Rows::Decimal { values, scale, .. } => {
                let decimal = py.import("decimal")?.getattr("Decimal")?;
                // Built from its spelling, which is exact in any context;
                // `Decimal` arithmetic rounds to the context's precision.
                valid_rows(values, validity, |value| {
                    decimal.call1((PyString::new(py, &format!("{value}E-{scale}")),))
                })
            }
        }
    }

    fn __len__(&self, py: Python<'_>) -> usize {
        self.validity.as_bytes(py).len()
    }

    fn __repr__(&self, py: Python<'_>) -> String {
        format!(
            "CodeValues(column={:?}, len={})",
            self.column.name(),
            self.__len__(py)
        )
    }

    /// Fills `view` over the raw values; the exported buffer holds a
    /// reference to this object, so the memory outlives every memoryview.
    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        let owner = slf.as_any();
        // SAFETY: `view` is the interpreter's, and `slf` is frozen and owns
        // the values, which it neither moves nor frees before it is dropped.
        unsafe {
            match &slf.get().rows {
                Rows::Bool(values) => fill_view(owner, values, view, flags),
                Rows::I16(values) => fill_view(owner, values, view, flags),
                Rows::I32(values) => fill_view(owner, values, view, flags),
                Rows::I64(values) => fill_view(owner, values, view, flags),
                Rows::F32(values) => fill_view(owner, values, view, flags),
                Rows::F64(values) => fill_view(owner, values, view, flags),
                Rows::Decimal { values, .. } => fill_view(owner, values, view, flags),
            }
        }
    }
}

impl CodeValues {
    /// The values `read` reads from `column`, read and converted with the
    /// GIL released.
    pub(crate) fn read<F, Fut>(py: Python<'_>, column: ValueColumn, read: F) -> PyResult<Self>
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = Result<CoreValues, CoreError>>,
    {
        let (rows, validity) = detached(py, || async move {
            let CoreValues { values, validity } = read().await?;
            let validity: Vec<u8> = validity.iter().map(u8::from).collect();
            Ok((Rows::new(column, values)?, validity))
        })?;
        Ok(Self {
            column,
            rows,
            validity: PyBytes::new(py, &validity).unbind(),
        })
    }
}

/// `values` as Python objects, `None` where `validity` is 0.
fn objects<'py, T: Copy + IntoPyObjectExt<'py>>(
    py: Python<'py>,
    values: &[T],
    validity: &[u8],
) -> PyResult<Vec<Option<Bound<'py, PyAny>>>> {
    valid_rows(values, validity, |value| value.into_bound_py_any(py))
}

/// `object` of each of `values`, `None` where `validity` is 0.
fn valid_rows<'py, T: Copy>(
    values: &[T],
    validity: &[u8],
    object: impl Fn(T) -> PyResult<Bound<'py, PyAny>>,
) -> PyResult<Vec<Option<Bound<'py, PyAny>>>> {
    values
        .iter()
        .zip(validity)
        .map(|(&value, &valid)| (valid != 0).then(|| object(value)).transpose())
        .collect()
}

/// The value column core names `name`; `ValueError` for another name.
pub(crate) fn parse_column(name: &str) -> PyResult<ValueColumn> {
    ValueColumn::from_name(name).ok_or_else(|| {
        PyValueError::new_err(format!(
            "unknown value column {name:?}: expected {}",
            one_of(ValueColumn::ALL.map(ValueColumn::name))
        ))
    })
}
