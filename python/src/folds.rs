//! The folds of a column of values ([`fold_by_group`], [`sum_selections`])
//! and their partials ([`GroupFold`], [`SelectionSums`], [`ValueSums`]). The
//! values are a [`CodeValues`], borrowed, or a buffer, copied once with the
//! GIL held; core's kernels then run with it released, and every rule and
//! refusal of a fold is theirs.

use std::borrow::Cow;
use std::os::raw::c_int;

use pyo3::buffer::{ElementType, PyUntypedBuffer};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use vortex_buffer::{Alignment, Buffer, ByteBufferMut};
use vortex_rdf_core::columns::{self, FoldError, FoldValues, Sums};

use crate::kernels::U64Column;
use crate::u64s::{copy_items, extract_u64s, foreign_byte_order};
use crate::values::{CodeValues, Rows};

/// The sums of a fold, one a group or a selection, in the type of its
/// values. They are exposed through the buffer protocol as the values of a
/// [`CodeValues`] are, `memoryview(s).cast(s.format)`: one item a sum, two
/// 64-bit words for a decimal's. Read-only; it owns its memory.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct ValueSums {
    rows: Rows,
}

impl ValueSums {
    /// Core's `sums`, not copied, of values whose decimals have `scale`;
    /// `None` for a type of values with no sum.
    fn new(sums: Sums, scale: Option<u8>) -> Option<Self> {
        let rows = match sums {
            Sums::None => return None,
            Sums::I64(sums) => Rows::I64(sums.into()),
            Sums::I128(sums) => Rows::Decimal {
                values: sums.into(),
                scale: scale.unwrap_or_else(|| unreachable!("only a decimal has 128-bit sums")),
            },
            Sums::F32(sums) => Rows::F32(sums.into()),
            Sums::F64(sums) => Rows::F64(sums.into()),
        };
        Some(ValueSums { rows })
    }
}

#[pymethods]
impl ValueSums {
    /// The `struct` format of the buffer's items, for `memoryview.cast`.
    #[getter]
    fn format(&self) -> &'static str {
        self.rows.format()
    }

    /// The digits of a decimal sum's fraction: a sum is its unscaled integer
    /// times 10^-`scale`. `None` for the sums of other values.
    #[getter]
    fn scale(&self) -> Option<u8> {
        self.rows.scale()
    }

    /// The sums as Python objects: an `int`, a `float`, or an exact
    /// `decimal.Decimal`.
    fn to_list<'py>(&self, py: Python<'py>) -> PyResult<Vec<Option<Bound<'py, PyAny>>>> {
        self.rows.to_list(py, None)
    }

    fn __len__(&self) -> usize {
        self.rows.len()
    }

    fn __repr__(&self) -> String {
        format!(
            "ValueSums(format={:?}, len={})",
            self.format(),
            self.__len__()
        )
    }

    /// Fills `view` over the raw sums; the exported buffer holds a reference
    /// to this object, so the memory outlives every memoryview.
    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        // SAFETY: `view` is the interpreter's, and `slf` is frozen and owns
        // the sums, which it neither moves nor frees before it is dropped.
        unsafe { slf.get().rows.fill_view(slf.as_any(), view, flags) }
    }
}

/// The partials of each group of a fold ([`fold_by_group`]): parallel
/// columns, a row a group.
#[pyclass(frozen, get_all, module = "vortex_rdf._native")]
pub struct GroupFold {
    /// The rows of each group that hold a value.
    counts: Py<U64Column>,
    /// The rows of each group that are null.
    nulls: Py<U64Column>,
    /// The row of each group's least value, the first of equal ones;
    /// 2**64 - 1 for a group with no value.
    least: Py<U64Column>,
    /// The row of each group's greatest value, the first of equal ones;
    /// 2**64 - 1 for a group with no value.
    greatest: Py<U64Column>,
    /// The sum of each group's values; `None` for values with no sum.
    sums: Option<Py<ValueSums>>,
    /// One byte a group, 1 where its exact sum does not fit the type, so
    /// that the integer in `sums` is wrapped.
    overflowed: Py<PyBytes>,
}

#[pymethods]
impl GroupFold {
    /// The number of groups.
    fn __len__(&self) -> usize {
        self.counts.get().codes.len()
    }

    fn __repr__(&self) -> String {
        format!("GroupFold(len={})", self.__len__())
    }
}

/// The partials of each selection of a column of values
/// ([`sum_selections`]): parallel columns, a row a selection.
#[pyclass(frozen, get_all, module = "vortex_rdf._native")]
pub struct SelectionSums {
    /// The rows of each selection that hold a value.
    counts: Py<U64Column>,
    /// The rows of each selection that are null.
    nulls: Py<U64Column>,
    /// The sum of each selection's values; `None` for values with no sum.
    sums: Option<Py<ValueSums>>,
    /// One byte a selection, 1 where its exact sum does not fit the type, so
    /// that the integer in `sums` is wrapped.
    overflowed: Py<PyBytes>,
}

#[pymethods]
impl SelectionSums {
    /// The number of selections.
    fn __len__(&self) -> usize {
        self.counts.get().codes.len()
    }

    fn __repr__(&self) -> String {
        format!("SelectionSums(len={})", self.__len__())
    }
}

/// Folds `values` by group: `group_ids` holds each row's group, below
/// `groups`, as [`U64Column::group_ids`] numbers them. `values` is a
/// [`CodeValues`], whose own validity applies, or a buffer of signed
/// integers of 2, 4 or 8 bytes, floats of 4 or 8 or booleans, whose nulls
/// `validity` marks: one byte a row, 0 at a null. What core refuses raises
/// `ValueError` (see `columns::fold_by_group`).
#[pyfunction]
#[pyo3(signature = (values, group_ids, groups, *, validity=None))]
pub fn fold_by_group(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    group_ids: &Bound<'_, PyAny>,
    groups: usize,
    validity: Option<&Bound<'_, PyAny>>,
) -> PyResult<GroupFold> {
    let values = ValueArgument::new(values, validity)?;
    let group_ids = extract_u64s(group_ids)?;
    let (fold, scale) = values.fold(py, |values, validity| {
        columns::fold_by_group(values, validity, &group_ids, groups)
    })?;
    Ok(GroupFold {
        counts: u64_column(py, fold.counts)?,
        nulls: u64_column(py, fold.nulls)?,
        least: u64_column(py, fold.least)?,
        greatest: u64_column(py, fold.greatest)?,
        sums: value_sums(py, fold.sums, scale)?,
        overflowed: flags(py, &fold.overflowed)?,
    })
}

/// Sums `values` over row selections: selection `i` lists
/// `rows[offsets[i]:offsets[i + 1]]`, and is those rows or, with `all_but`,
/// every row but those, which then ascend. `values` and `validity` are those
/// of [`fold_by_group`]. What core refuses raises `ValueError` (see
/// `columns::sum_selections`).
#[pyfunction]
#[pyo3(signature = (values, rows, offsets, *, all_but=false, validity=None))]
pub fn sum_selections(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    rows: &Bound<'_, PyAny>,
    offsets: &Bound<'_, PyAny>,
    all_but: bool,
    validity: Option<&Bound<'_, PyAny>>,
) -> PyResult<SelectionSums> {
    let values = ValueArgument::new(values, validity)?;
    let rows = extract_u64s(rows)?;
    let offsets = extract_u64s(offsets)?;
    let (sums, scale) = values.fold(py, |values, validity| {
        columns::sum_selections(values, validity, &rows, &offsets, all_but)
    })?;
    Ok(SelectionSums {
        counts: u64_column(py, sums.counts)?,
        nulls: u64_column(py, sums.nulls)?,
        sums: value_sums(py, sums.sums, scale)?,
        overflowed: flags(py, &sums.overflowed)?,
    })
}

/// A column of core's partials as a Python object.
fn u64_column(py: Python<'_>, column: Buffer<u64>) -> PyResult<Py<U64Column>> {
    Py::new(py, U64Column::from(column))
}

/// Core's sums as a Python object, as [`ValueSums::new`] takes them.
fn value_sums(py: Python<'_>, sums: Sums, scale: Option<u8>) -> PyResult<Option<Py<ValueSums>>> {
    ValueSums::new(sums, scale)
        .map(|sums| Py::new(py, sums))
        .transpose()
}

/// `flags` as one byte each, 0 or 1.
fn flags(py: Python<'_>, flags: &[bool]) -> PyResult<Py<PyBytes>> {
    let bytes = PyBytes::new_with(py, flags.len(), |bytes| {
        for (byte, &flag) in bytes.iter_mut().zip(flags) {
            *byte = u8::from(flag);
        }
        Ok(())
    })?;
    Ok(bytes.unbind())
}

/// The values of a fold as its caller passes them, readable with the GIL
/// released.
struct ValueArgument<'a> {
    source: ValueSource<'a>,
    /// One byte a row, 0 at a null; `None` where every row holds a value.
    validity: Option<Cow<'a, [u8]>>,
}

/// Where the values of a [`ValueArgument`] are.
enum ValueSource<'a> {
    /// In a [`CodeValues`].
    Read(&'a Rows),
    /// In a copy of a buffer's items.
    Copied(CopiedItems),
}

impl<'a> ValueArgument<'a> {
    /// The values of `values`, a [`CodeValues`] with its own validity or a
    /// buffer with `validity`'s, both buffers copied. `TypeError` for an
    /// object that exports no buffer, and `ValueError` for a buffer of other
    /// items and for a `validity` beside a [`CodeValues`].
    fn new(values: &'a Bound<'_, PyAny>, validity: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        if let Ok(read) = values.cast::<CodeValues>() {
            if validity.is_some() {
                return Err(PyValueError::new_err(
                    "a CodeValues has its own validity: pass none beside it",
                ));
            }
            let read = read.get();
            return Ok(ValueArgument {
                source: ValueSource::Read(&read.rows),
                validity: Some(Cow::Borrowed(read.validity.as_bytes(values.py()))),
            });
        }
        Ok(ValueArgument {
            source: ValueSource::Copied(CopiedItems::new(values)?),
            validity: validity.map(copied_validity).transpose()?.map(Cow::Owned),
        })
    }

    /// `kernel` over the values and their validity, with the GIL released:
    /// its answer, beside the values' scale where they are decimals. Its
    /// refusal is a `ValueError` of core's own text.
    fn fold<T: Send>(
        self,
        py: Python<'_>,
        kernel: impl FnOnce(FoldValues<'_>, Option<&[bool]>) -> Result<T, FoldError> + Send,
    ) -> PyResult<(T, Option<u8>)> {
        py.detach(|| {
            let validity = self.validity.as_deref().map(truths);
            let copied;
            let rows = match self.source {
                ValueSource::Read(rows) => rows,
                ValueSource::Copied(items) => {
                    copied = items.into_rows();
                    &copied
                }
            };
            Ok((
                kernel(rows.fold_values(), validity.as_deref())?,
                rows.scale(),
            ))
        })
        .map_err(|e: FoldError| PyValueError::new_err(e.to_string()))
    }
}

/// Whether each of `bytes` is not 0.
fn truths(bytes: &[u8]) -> Vec<bool> {
    bytes.iter().map(|&byte| byte != 0).collect()
}

/// The type of a value buffer's items.
#[derive(Clone, Copy)]
enum Item {
    Bool,
    I16,
    I32,
    I64,
    F32,
    F64,
}

/// The items of a value buffer, copied as they lie in it.
struct CopiedItems {
    /// The items' bytes, at an alignment every [`Item`] has.
    bytes: ByteBufferMut,
    item: Item,
    /// Whether the items are in the byte order this machine does not use.
    foreign: bool,
}

impl CopiedItems {
    /// A copy of the items of the buffer `values` exports, in C order. An
    /// unsigned item, a raw byte included, is refused: it may be a
    /// [`CodeValues`] seen uncast.
    fn new(values: &Bound<'_, PyAny>) -> PyResult<Self> {
        let buf = buffer(values, "values", VALUE_FORMS)?;
        let format = buf.format();
        let item = match (ElementType::from_format(format), buf.item_size()) {
            (ElementType::Bool, 1) => Item::Bool,
            (ElementType::SignedInteger { bytes: 2 }, 2) => Item::I16,
            (ElementType::SignedInteger { bytes: 4 }, 4) => Item::I32,
            (ElementType::SignedInteger { bytes: 8 }, 8) => Item::I64,
            (ElementType::Float { bytes: 4 }, 4) => Item::F32,
            (ElementType::Float { bytes: 8 }, 8) => Item::F64,
            _ => {
                return Err(PyValueError::new_err(format!(
                    "a buffer of {}-byte items (format '{}') holds no values to fold: pass \
                     {VALUE_FORMS}",
                    buf.item_size(),
                    format.to_string_lossy()
                )));
            }
        };
        let mut bytes = ByteBufferMut::zeroed_aligned(buf.len_bytes(), Alignment::of::<u64>());
        copy_items(&buf, &mut bytes);
        Ok(CopiedItems {
            bytes,
            item,
            foreign: foreign_byte_order(format.to_bytes()),
        })
    }

    /// The items as values, in this machine's byte order.
    fn into_rows(mut self) -> Rows {
        if self.foreign {
            let size = match self.item {
                Item::Bool => 1,
                Item::I16 => 2,
                Item::I32 | Item::F32 => 4,
                Item::I64 | Item::F64 => 8,
            };
            for item in self.bytes.chunks_exact_mut(size) {
                item.reverse();
            }
        }
        let bytes = self.bytes.freeze();
        match self.item {
            Item::Bool => Rows::Bool(truths(&bytes)),
            Item::I16 => Rows::I16(Buffer::from_byte_buffer(bytes)),
            Item::I32 => Rows::I32(Buffer::from_byte_buffer(bytes)),
            Item::I64 => Rows::I64(Buffer::from_byte_buffer(bytes)),
            Item::F32 => Rows::F32(Buffer::from_byte_buffer(bytes)),
            Item::F64 => Rows::F64(Buffer::from_byte_buffer(bytes)),
        }
    }
}

/// A copy of the bytes of a validity, a buffer of 1-byte items.
fn copied_validity(validity: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    let buf = buffer(validity, "validity", VALIDITY_FORM)?;
    if buf.item_size() != 1 {
        return Err(PyValueError::new_err(format!(
            "a buffer of {}-byte items (format '{}') is no validity: pass {VALIDITY_FORM}",
            buf.item_size(),
            buf.format().to_string_lossy()
        )));
    }
    let mut bytes = vec![0; buf.len_bytes()];
    copy_items(&buf, &mut bytes);
    Ok(bytes)
}

/// What a fold's values may be, as their refusals spell it.
const VALUE_FORMS: &str = "a CodeValues itself, or a buffer of format '?', 'h', 'i', 'l', 'q', \
                           'f' or 'd'";

/// What a validity may be, as its refusals spell it.
const VALIDITY_FORM: &str = "a buffer of one byte a row, 0 at a null";

/// The buffer `obj` exports as the argument `name`, which takes `forms`:
/// `TypeError` for an object that exports none, `ValueError` for one that
/// exports no strides (a ctypes array), which a memoryview fills in.
fn buffer(obj: &Bound<'_, PyAny>, name: &str, forms: &str) -> PyResult<PyUntypedBuffer> {
    PyUntypedBuffer::get(obj).map_err(|e| {
        if e.is_instance_of::<PyTypeError>(obj.py()) {
            let given = obj.get_type();
            PyTypeError::new_err(format!("{name} is {forms}, not {given}"))
        } else {
            PyValueError::new_err(format!(
                "this buffer cannot be read as {name} ({e}): pass memoryview(obj), or {forms}"
            ))
        }
    })
}
