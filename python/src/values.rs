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
use vortex_rdf_core::columns::FoldValues;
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
    pub(crate) rows: Rows,
    /// The most digits an unscaled decimal of the column has; `None` for
    /// another column.
    #[pyo3(get)]
    precision: Option<u8>,
    /// One byte a row, 1 where the row holds a value.
    #[pyo3(get)]
    pub(crate) validity: Py<PyBytes>,
}

/// The rows of a value column, a null row's 0 or `false`, or of the sums of
/// one, in the types Python views them as: core's own buffers, but for the
/// booleans, which core packs in bits.
pub(crate) enum Rows {
    Bool(Vec<bool>),
    I16(Buffer<i16>),
    I32(Buffer<i32>),
    I64(Buffer<i64>),
    F32(Buffer<f32>),
    F64(Buffer<f64>),
    Decimal {
        /// The unscaled values.
        values: Buffer<i128>,
        /// The digits of a value's fraction.
        scale: u8,
    },
}

/// `$body` with `$values` bound to the values of `$rows`, whatever their type.
macro_rules! with_values {
    ($rows:expr, $values:ident => $body:expr) => {
        match $rows {
            Rows::Bool($values) => $body,
            Rows::I16($values) => $body,
            Rows::I32($values) => $body,
            Rows::I64($values) => $body,
            Rows::F32($values) => $body,
            Rows::F64($values) => $body,
            Rows::Decimal {
                values: $values, ..
            } => $body,
        }
    };
}

impl Rows {
    /// The rows of `values`, read from `column`: `InvalidOperation` for a
    /// type of values this binding has no view of.
    fn new(column: ValueColumn, values: ValueBuffer) -> Result<Self, CoreError> {
        Ok(match values {
            ValueBuffer::Boolean(bits) => Rows::Bool(bits.iter().collect()),
            ValueBuffer::Int(values) | ValueBuffer::Datetime(values) => Rows::I64(values),
            ValueBuffer::Decimal { values, scale, .. } => Rows::Decimal { values, scale },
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

    /// The number of rows.
    pub(crate) fn len(&self) -> usize {
        with_values!(self, values => values.len())
    }

    /// The `struct` format of the items Python views the rows as.
    pub(crate) fn format(&self) -> &'static str {
        match self {
            Rows::Bool(_) => "?",
            Rows::I16(_) => "h",
            Rows::I32(_) => "i",
            Rows::I64(_) | Rows::Decimal { .. } => "q",
            Rows::F32(_) => "f",
            Rows::F64(_) => "d",
        }
    }

    /// The digits of a decimal's fraction; `None` for other values.
    pub(crate) fn scale(&self) -> Option<u8> {
        match *self {
            Rows::Decimal { scale, .. } => Some(scale),
            _ => None,
        }
    }

    /// The rows as core's folds take them.
    pub(crate) fn fold_values(&self) -> FoldValues<'_> {
        match self {
            Rows::Bool(values) => FoldValues::Bool(values),
            Rows::I16(values) => FoldValues::I16(values),
            Rows::I32(values) => FoldValues::I32(values),
            Rows::I64(values) => FoldValues::I64(values),
            Rows::F32(values) => FoldValues::F32(values),
            Rows::F64(values) => FoldValues::F64(values),
            Rows::Decimal { values, .. } => FoldValues::I128(values),
        }
    }

    /// The rows as Python objects, `None` where `validity`, one byte a row
    /// when given, is 0.
    pub(crate) fn to_list<'py>(
        &self,
        py: Python<'py>,
        validity: Option<&[u8]>,
    ) -> PyResult<Vec<Option<Bound<'py, PyAny>>>> {
        match self {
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

    /// Fills `view` with the read-only bytes of the rows, which `owner`
    /// holds.
    ///
    /// # Safety
    ///
    /// As [`fill_view`]: `view` and `flags` are those `__getbuffer__` was
    /// called with, and the rows stay where they are, unchanged, for as long
    /// as `owner` lives.
    pub(crate) unsafe fn fill_view(
        &self,
        owner: &Bound<'_, PyAny>,
        view: *mut ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        // SAFETY: the caller's, and no type of values has padding bytes.
        with_values!(self, values => unsafe { fill_view(owner, values, view, flags) })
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
        self.rows.format()
    }

    /// The digits of a decimal's fraction: a value is its unscaled integer
    /// times 10^-`scale`. `None` for another column.
    #[getter]
    fn scale(&self) -> Option<u8> {
        self.rows.scale()
    }

    /// The rows as Python objects, `None` at a null row: a `bool`, an `int`,
    /// a `float`, or an exact `decimal.Decimal`.
    fn to_list<'py>(&self, py: Python<'py>) -> PyResult<Vec<Option<Bound<'py, PyAny>>>> {
        self.rows.to_list(py, Some(self.validity.as_bytes(py)))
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
        // SAFETY: `view` is the interpreter's, and `slf` is frozen and owns
        // the values, which it neither moves nor frees before it is dropped.
        unsafe { slf.get().rows.fill_view(slf.as_any(), view, flags) }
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
        let (rows, precision, validity) = detached(py, || async move {
            let CoreValues { values, validity } = read().await?;
            let validity: Vec<u8> = validity.iter().map(u8::from).collect();
            let precision = match &values {
                ValueBuffer::Decimal { precision, .. } => Some(*precision),
                _ => None,
            };
            Ok((Rows::new(column, values)?, precision, validity))
        })?;
        Ok(Self {
            column,
            rows,
            precision,
            validity: PyBytes::new(py, &validity).unbind(),
        })
    }
}

/// `values` as Python objects, `None` where `validity` is 0.
fn objects<'py, T: Copy + IntoPyObjectExt<'py>>(
    py: Python<'py>,
    values: &[T],
    validity: Option<&[u8]>,
) -> PyResult<Vec<Option<Bound<'py, PyAny>>>> {
    valid_rows(values, validity, |value| value.into_bound_py_any(py))
}

/// `object` of each of `values`, `None` where `validity` is 0.
fn valid_rows<'py, T: Copy>(
    values: &[T],
    validity: Option<&[u8]>,
    object: impl Fn(T) -> PyResult<Bound<'py, PyAny>>,
) -> PyResult<Vec<Option<Bound<'py, PyAny>>>> {
    values
        .iter()
        .enumerate()
        .map(|(row, &value)| {
            let valid = validity.is_none_or(|v| v[row] != 0);
            valid.then(|| object(value)).transpose()
        })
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
