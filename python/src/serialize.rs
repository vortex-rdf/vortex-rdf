//! The builds from RDF: a store file written from an RDF file
//! ([`serialize_rdf`]), and a store built in memory from an RDF document
//! already there ([`from_rdf`], behind `VortexRdfStore.from_rdf`).

use std::io::Cursor;
use std::path::PathBuf;

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::{PyBackedBytes, PyBackedStr};
use pyo3::types::PyString;
use vortex_rdf_core::common::formats::{detect_format, format_from_name};
use vortex_rdf_core::common::terms::parse_quads_from_reader;
use vortex_rdf_core::io::quads_stream_to_vortex_file;
use vortex_rdf_core::{Indexes, LayoutStrategy, VortexRdfStore};

use crate::{detached, py_err};

/// Serialize an RDF file into a `.vortex` store file.
///
/// The options after the two paths are keyword-only. `format` is an RDF
/// format name ("ntriples", "nquads", "turtle", ...); when omitted it is
/// detected from the input file extension. `layout` and `indexes` take
/// core's canonical kebab-case strategy names (the spelling
/// `VortexRdfStore.layout()` reports); `layout` defaults to "dictionary",
/// the default shared by the JS bindings and the CLI. `indexes` lists the
/// secondary index components to build into the file ("secondary-by-copy",
/// "secondary-by-reference"). Rows are always written in global
/// (s, p, o, g) order, through an out-of-core sort that keeps the build's
/// memory within the budget the environment variable `VORTEX_RDF_BUILD_MEMORY`
/// sets, 1 GiB by default.
#[pyfunction]
#[pyo3(signature = (
    input_path,
    output_path,
    *,
    format=None,
    layout="dictionary",
    indexes=Vec::new(),
))]
pub fn serialize_rdf(
    py: Python<'_>,
    input_path: PathBuf,
    output_path: PathBuf,
    format: Option<&str>,
    layout: &str,
    indexes: Vec<String>,
) -> PyResult<()> {
    let (layout, indexes) = options(layout, &indexes)?;
    let format = match format {
        Some(name) => format_from_name(name).map_err(py_err)?,
        None => detect_format(Some(input_path.as_path())).ok_or_else(|| {
            PyValueError::new_err(
                "could not detect RDF format from the input file extension; pass format=",
            )
        })?,
    };

    detached(py, || async {
        let file = std::fs::File::open(&input_path)?;
        let quads = parse_quads_from_reader(file, format);
        quads_stream_to_vortex_file(quads, &output_path, layout, indexes).await
    })
}

/// An RDF document in memory, read where Python holds it: the UTF-8 of a
/// `str`, a `bytes`, or a copy of a `bytearray`, which could change meanwhile.
pub(crate) enum Document {
    Text(PyBackedStr),
    Bytes(PyBackedBytes),
}

impl FromPyObject<'_, '_> for Document {
    type Error = PyErr;

    /// `UnicodeEncodeError` for a `str` with a lone surrogate, which UTF-8
    /// cannot spell; `TypeError` for anything that is none of the three.
    fn extract(obj: Borrowed<'_, '_, PyAny>) -> PyResult<Self> {
        if obj.is_instance_of::<PyString>() {
            return obj.extract().map(Document::Text);
        }
        if let Ok(bytes) = obj.extract() {
            return Ok(Document::Bytes(bytes));
        }
        Err(PyTypeError::new_err(format!(
            "an RDF document is a str, bytes or bytearray, not {}",
            obj.get_type().name()?
        )))
    }
}

impl AsRef<[u8]> for Document {
    fn as_ref(&self) -> &[u8] {
        match self {
            Document::Text(text) => text.as_ref(),
            Document::Bytes(bytes) => bytes,
        }
    }
}

/// Builds `document`, of the format named, into a store in memory in `layout`
/// with `indexes`, each by the name core gives it: it answers as the store
/// [`serialize_rdf`] writes of the same document, loaded whole. The names are
/// checked before the document is read.
pub(crate) fn from_rdf(
    py: Python<'_>,
    document: Document,
    format: &str,
    layout: &str,
    indexes: &[String],
) -> PyResult<VortexRdfStore> {
    let (layout, indexes) = options(layout, indexes)?;
    let format = format_from_name(format).map_err(py_err)?;
    detached(py, || {
        let quads = parse_quads_from_reader(Cursor::new(document), format);
        VortexRdfStore::from_quads(quads, layout, indexes)
    })
}

/// The layout and the indexes of these names.
fn options(layout: &str, indexes: &[String]) -> PyResult<(LayoutStrategy, Indexes)> {
    let layout = layout.parse().map_err(py_err)?;
    let indexes = indexes
        .iter()
        .map(|name| name.parse())
        .collect::<Result<_, _>>()
        .map_err(py_err)?;
    Ok((layout, indexes))
}
