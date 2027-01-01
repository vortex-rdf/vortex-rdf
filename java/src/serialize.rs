//! The builds from RDF without JNI: an RDF file written as a store file ([`serialize_rdf`], behind
//! `VortexRdfStore.serializeRdf`), and an RDF document built into a store in memory ([`from_rdf`], behind
//! `VortexRdfStore.fromRdf`).
//!
//! Both feed core's sorted builder from its parser, and run on the calling thread. A build reads its whole input
//! without a wait: as a task of the runtime's it would hold one of its threads all that time, and with it the reads of
//! other calls.

use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::pin::pin;

use futures::StreamExt;
use vortex_rdf_core::blocking::block_on;
use vortex_rdf_core::common::formats::{detect_format, format_from_name};
use vortex_rdf_core::common::terms::parse_quads_from_reader;
use vortex_rdf_core::io::quads_stream_to_vortex_file;
use vortex_rdf_core::{Indexes, LayoutStrategy, Result, VortexRdfError, VortexRdfStore};

use crate::engine::Store;

/// Writes the RDF file `input` to `output` as a store in `layout` with `indexes`, each by the name core gives it, as
/// Python's `serialize_rdf` does; the file is all or nothing. `format` is the input's, by name; `None` goes by its
/// extension. The names are checked before any file is touched.
pub fn serialize_rdf(
    input: &Path,
    output: &Path,
    format: Option<&str>,
    layout: &str,
    indexes: &[String],
) -> Result<()> {
    let format = match format {
        Some(name) => format_from_name(name)?,
        None => detect_format(Some(input)).ok_or_else(|| {
            VortexRdfError::InvalidInput(format!(
                "the extension of {input:?} names no RDF format: give the format"
            ))
        })?,
    };
    let (layout, indexes) = options(layout, indexes)?;
    let file = File::open(input).map_err(|e| input_error("open", input, e))?;
    let quads = parse_quads_from_reader(file, format).map({
        let input = input.to_path_buf();
        move |quad| {
            quad.map_err(|e| match e {
                VortexRdfError::Io(e) => input_error("read", &input, e),
                e => e,
            })
        }
    });
    block_on(pin!(quads_stream_to_vortex_file(
        quads, output, layout, indexes
    )))
}

/// Builds the RDF document `document` reads, of the format named, into a store in memory in `layout` with `indexes`,
/// each by the name core gives it: it answers as the store [`serialize_rdf`] writes of the same input, loaded whole. The
/// names are checked before the document is read.
pub fn from_rdf(
    document: impl Read + Send + 'static,
    format: &str,
    layout: &str,
    indexes: &[String],
) -> Result<Store> {
    let format = format_from_name(format)?;
    let (layout, indexes) = options(layout, indexes)?;
    let quads = parse_quads_from_reader(document, format);
    Store::new(block_on(pin!(VortexRdfStore::from_quads(
        quads, layout, indexes,
    )))?)
}

/// The layout and the indexes of these names.
fn options(layout: &str, indexes: &[String]) -> Result<(LayoutStrategy, Indexes)> {
    let layout = layout.parse()?;
    let indexes = indexes
        .iter()
        .map(|name| name.parse())
        .collect::<Result<_>>()?;
    Ok((layout, indexes))
}

/// What failed about the input file, which the error alone does not name, its kind kept.
fn input_error(what: &str, input: &Path, e: std::io::Error) -> VortexRdfError {
    std::io::Error::new(e.kind(), format!("{what} {input:?}: {e}")).into()
}
