//! Probe and keep specifications from Python objects: a pattern's four
//! positions, the narrowing keywords of the reads, and the probe list of
//! the `*_many` calls. Everything is parsed before any evaluation, so a
//! malformed probe raises before the store is touched.

use std::ops::Range;

use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyList, PyString, PyTuple};
use vortex_rdf_core::{Keep, Probe, QuadColumn, Slot, TermCode};

use crate::py_err;
use crate::u64s::extract_u64s;

/// One bound pattern position as Python passes it: a term's N-Triples
/// string, or an int, the code of a term in the store's dictionary. A free
/// position is `None`, the `Option` around it.
pub(crate) enum Position {
    Term(String),
    Code(TermCode),
}

impl FromPyObject<'_, '_> for Position {
    type Error = PyErr;

    /// A `str` is a term and an int a code, an int being anything with
    /// `__index__` (a NumPy integer too) but a `bool`: `ValueError` for an
    /// int outside 0 to 2**64 - 1, `TypeError` for anything else.
    fn extract(obj: Borrowed<'_, '_, PyAny>) -> PyResult<Self> {
        if let Ok(term) = obj.cast::<PyString>() {
            return Ok(Position::Term(term.to_str()?.to_owned()));
        }
        if !obj.is_instance_of::<PyBool>() {
            match obj.extract() {
                Ok(code) => return Ok(Position::Code(code)),
                Err(e) if e.is_instance_of::<PyOverflowError>(obj.py()) => {
                    return Err(PyValueError::new_err(format!(
                        "a term code is an int from 0 to 2**64 - 1, not {}",
                        *obj
                    )));
                }
                Err(e) if e.is_instance_of::<PyTypeError>(obj.py()) => {}
                Err(e) => return Err(e),
            }
        }
        Err(PyTypeError::new_err(format!(
            "a pattern position is a term string, a term code (an int) or None, not {}",
            obj.get_type().name()?
        )))
    }
}

/// A pattern's positions, `(s, p, o, g)`.
pub(crate) type Pattern = [Option<Position>; 4];

/// A probe from a pattern and its narrowing: the keywords of the reads, or
/// the keys of a dict probe. Each term is parsed as `Probe::parse` parses
/// it, and each code bound as it is. `keep` is read by [`parse_keeps`];
/// absent or `None`, it keeps every row.
pub(crate) fn narrowed_probe(
    pattern: Pattern,
    keep: Option<&Bound<'_, PyAny>>,
    limit: Option<usize>,
    offset: usize,
) -> PyResult<Probe> {
    let slots = pattern.each_ref().map(|position| {
        position.as_ref().map(|position| match position {
            Position::Term(term) => Slot::Term(term.as_str()),
            Position::Code(code) => Slot::Code(*code),
        })
    });
    let mut probe = Probe::from_slots(slots).map_err(py_err)?;
    if let Some(keep) = keep.filter(|k| !k.is_none()) {
        probe.keeps = parse_keeps(keep)?;
    }
    Ok(probe.window(offset, limit))
}

/// Every probe of a `*_many` call, parsed before any evaluation.
pub(crate) fn parse_probes(probes: &Bound<'_, PyAny>) -> PyResult<Vec<Probe>> {
    probes
        .try_iter()?
        .map(|probe| parse_probe(&probe?))
        .collect()
}

/// A `Probe` from a pattern 4-tuple (or list) `(s, p, o, g)`, or a dict with
/// keys `s`, `p`, `o`, `g`, `keep`, `limit`, `offset` (each optional; any
/// other key is an error).
fn parse_probe(obj: &Bound<'_, PyAny>) -> PyResult<Probe> {
    let mut pattern: Pattern = [None, None, None, None];
    let mut keep = None;
    let mut limit = None;
    let mut offset = 0usize;
    if let Ok(dict) = obj.cast::<PyDict>() {
        for (key, value) in dict.iter() {
            let key: String = key.extract().map_err(|_| {
                PyValueError::new_err(
                    "probe dict keys must be strings (s, p, o, g, keep, limit, offset)",
                )
            })?;
            if value.is_none() {
                continue;
            }
            if let Some(column) = QuadColumn::from_name(&key) {
                pattern[column.index()] = Some(value.extract()?);
                continue;
            }
            match key.as_str() {
                "keep" => keep = Some(value),
                "limit" => limit = Some(extract_count(&value, "limit")?),
                "offset" => offset = extract_count(&value, "offset")?,
                other => {
                    return Err(PyValueError::new_err(format!(
                        "unknown probe key {other:?}: expected s, p, o, g, keep, limit or offset"
                    )));
                }
            }
        }
    } else {
        let items: Vec<Bound<'_, PyAny>> = if let Ok(tuple) = obj.cast::<PyTuple>() {
            tuple.iter().collect()
        } else if let Ok(list) = obj.cast::<PyList>() {
            list.iter().collect()
        } else {
            return Err(PyValueError::new_err(
                "a probe is a (s, p, o, g) tuple of optional terms or term codes, or a dict \
                 with keys s, p, o, g, keep, limit, offset",
            ));
        };
        if items.len() != 4 {
            return Err(PyValueError::new_err(format!(
                "a probe tuple has four positions (s, p, o, g), got {}",
                items.len()
            )));
        }
        for (slot, item) in pattern.iter_mut().zip(&items) {
            if !item.is_none() {
                *slot = Some(item.extract()?);
            }
        }
    }
    narrowed_probe(pattern, keep.as_ref(), limit, offset)
}

/// A non-negative row count (`limit`, `offset`).
fn extract_count(value: &Bound<'_, PyAny>, name: &str) -> PyResult<usize> {
    value
        .extract::<usize>()
        .map_err(|_| PyValueError::new_err(format!("{name} must be a non-negative integer")))
}

/// The keeps of a `keep` argument: a dict from position (`"s"`, `"p"`,
/// `"o"`, `"g"`, or 0–3) to a code set, a code range or a list of ranges,
/// applied in `(s, p, o, g)` order.
fn parse_keeps(obj: &Bound<'_, PyAny>) -> PyResult<Vec<(QuadColumn, Keep)>> {
    let Ok(dict) = obj.cast::<PyDict>() else {
        return Err(PyValueError::new_err(
            "keep must be a dict mapping a position (\"s\", \"p\", \"o\", \"g\" or 0-3) to a \
             code set (U64Column, a u64 buffer or a list of ints), a code range (a range \
             with step 1, or a 2-tuple (lo, hi), the half-open codes lo <= code < hi; a \
             2-tuple is never a set) or a list of code ranges",
        ));
    };
    let mut keeps: Vec<(QuadColumn, Keep)> = Vec::with_capacity(dict.len());
    for (position, spec) in dict.iter() {
        let column = parse_position(&position)?;
        if keeps.iter().any(|(c, _)| *c == column) {
            return Err(PyValueError::new_err(format!(
                "keep names position {:?} twice",
                column.name()
            )));
        }
        keeps.push((column, parse_keep(&spec)?));
    }
    keeps.sort_by_key(|(column, _)| column.index());
    Ok(keeps)
}

fn parse_position(position: &Bound<'_, PyAny>) -> PyResult<QuadColumn> {
    if let Ok(name) = position.extract::<String>() {
        return QuadColumn::from_name(&name).ok_or_else(|| {
            PyValueError::new_err(format!(
                "unknown keep position {name:?}: expected \"s\", \"p\", \"o\" or \"g\""
            ))
        });
    }
    if let Ok(index) = position.extract::<usize>() {
        return QuadColumn::from_index(index).ok_or_else(|| {
            PyValueError::new_err(format!("keep position {index} is out of range 0-3"))
        });
    }
    Err(PyValueError::new_err(
        "a keep position is \"s\", \"p\", \"o\", \"g\" or an int 0-3",
    ))
}

/// One keep: a [`code_range`] is the half-open codes `lo <= code < hi`; a
/// list whose first item is a tuple or a `range` is several such ranges, in
/// any order, which may overlap; a `U64Column`, a u64 buffer or any other
/// sequence of ints is a code set, read by [`extract_u64s`] and shared as it
/// stands when it is already ascending and unique. A 2-tuple is never a set,
/// and an empty list keeps nothing.
fn parse_keep(spec: &Bound<'_, PyAny>) -> PyResult<Keep> {
    if let Some(range) = code_range(spec)? {
        return Ok(Keep::range(range));
    }
    if let Ok(list) = spec.cast::<PyList>()
        && let Ok(first) = list.get_item(0)
        && (first.is_instance_of::<PyTuple>() || is_range(&first)?)
    {
        let ranges = list
            .iter()
            .enumerate()
            .map(|(at, item)| {
                code_range(&item)?.ok_or_else(|| {
                    PyValueError::new_err(format!(
                        "a keep of several code ranges holds ranges only: item {at} is no code \
                         range (a range with step 1, or a 2-tuple (lo, hi))"
                    ))
                })
            })
            .collect::<PyResult<Vec<_>>>()?;
        return Ok(Keep::ranges(ranges));
    }
    let codes = extract_u64s(spec).map_err(|e| {
        PyValueError::new_err(format!(
            "a keep is a code set (U64Column, a u64 buffer or a list of non-negative ints below \
             2**64), a code range (a range with step 1, or a 2-tuple (lo, hi), the half-open \
             codes lo <= code < hi; a 2-tuple is never a set) or a list of code ranges: {e}"
        ))
    })?;
    Ok(Keep::from(codes))
}

/// The half-open code range `spec` spells, a `range` with step 1 or a
/// 2-tuple, its ends as given; `None` for a value of another shape. A
/// `range` of another step, or an end that is no code, is a `ValueError`.
pub(crate) fn code_range(spec: &Bound<'_, PyAny>) -> PyResult<Option<Range<TermCode>>> {
    let (lo, hi) = if let Ok(tuple) = spec.cast::<PyTuple>() {
        if tuple.len() != 2 {
            return Ok(None);
        }
        (tuple.get_item(0)?, tuple.get_item(1)?)
    } else if is_range(spec)? {
        let step: i64 = spec.getattr("step")?.extract()?;
        if step != 1 {
            return Err(PyValueError::new_err("a code range must have step 1"));
        }
        (spec.getattr("start")?, spec.getattr("stop")?)
    } else {
        return Ok(None);
    };
    Ok(Some(code_bound(&lo)?..code_bound(&hi)?))
}

/// Whether `obj` is a Python `range`.
fn is_range(obj: &Bound<'_, PyAny>) -> PyResult<bool> {
    obj.is_instance(&obj.py().import("builtins")?.getattr("range")?)
}

/// A range bound as a code: a non-negative int below 2**64.
fn code_bound(value: &Bound<'_, PyAny>) -> PyResult<TermCode> {
    let bound: i128 = value.extract().map_err(|_| {
        PyValueError::new_err("a code range bound must be an integer from 0 to 2**64 - 1")
    })?;
    TermCode::try_from(bound).map_err(|_| {
        PyValueError::new_err(format!(
            "code range bound {bound} is outside 0 to 2**64 - 1"
        ))
    })
}
