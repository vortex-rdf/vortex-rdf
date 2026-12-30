//! `VortexRdfStore.serializeRdf` without JNI: an RDF file written as a store file ([`serialize_rdf`]).

use std::fs::File;
use std::path::Path;
use std::pin::pin;

use futures::StreamExt;
use futures::future::{Either, select};
use vortex_rdf_core::blocking::{Token, runtime};
use vortex_rdf_core::common::formats::{detect_format, format_from_name};
use vortex_rdf_core::common::terms::parse_quads_from_reader;
use vortex_rdf_core::io::quads_stream_to_vortex_file;
use vortex_rdf_core::{IndexType, LayoutStrategy, Result, VortexRdfError};

/// Writes the RDF file `input` to `output` as a store in `layout` with `indexes`, each by the name core gives it, as
/// Python's `serialize_rdf` does: core's parser feeds its sorted file writer, whose file is all or nothing. `format` is
/// the input's, by name; `None` goes by its extension. The names are checked before any file is touched.
///
/// A cancel of `token` ends the build with [`Cancelled`](VortexRdfError::Cancelled) and leaves `output` as it was: at
/// the next quad while the input is read, and at the next wait while the store is written. The sort between the two
/// waits for nothing, so a cancel then takes effect once it is done.
///
/// The build runs on the calling thread, token or not. A read with a token is a task of the runtime's, but a build
/// reads its whole input without a wait: as a task it would hold one of the runtime's threads all that time, and with
/// it the reads of other calls.
pub fn serialize_rdf(
    input: &Path,
    output: &Path,
    format: Option<&str>,
    layout: &str,
    indexes: &[String],
    token: Option<&Token>,
) -> Result<()> {
    let format = match format {
        Some(name) => format_from_name(name)?,
        None => detect_format(Some(input)).ok_or_else(|| {
            VortexRdfError::InvalidInput(format!(
                "the extension of {input:?} names no RDF format: give the format"
            ))
        })?,
    };
    let layout: LayoutStrategy = layout.parse()?;
    let indexes = indexes
        .iter()
        .map(|name| name.parse())
        .collect::<Result<Vec<IndexType>>>()?;

    let token = token.cloned().unwrap_or_default();
    let file = File::open(input).map_err(|e| input_error("open", input, e))?;
    let quads = parse_quads_from_reader(file, format).map({
        let (token, input) = (token.clone(), input.to_path_buf());
        move |quad| {
            token.check()?;
            quad.map_err(|e| match e {
                VortexRdfError::Io(e) => input_error("read", &input, e),
                e => e,
            })
        }
    });
    let cancelled = pin!(token.cancelled());
    let build = pin!(quads_stream_to_vortex_file(quads, output, layout, indexes));
    match runtime().block_on(select(cancelled, build)) {
        Either::Left(((), _)) => Err(VortexRdfError::Cancelled),
        Either::Right((result, _)) => result,
    }
}

/// What failed about the input file, which the error alone does not name, its kind kept.
fn input_error(what: &str, input: &Path, e: std::io::Error) -> VortexRdfError {
    std::io::Error::new(e.kind(), format!("{what} {input:?}: {e}")).into()
}
