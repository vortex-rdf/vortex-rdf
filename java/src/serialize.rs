//! The builds from RDF without JNI: an RDF file written as a store file ([`serialize_rdf`], behind
//! `VortexRdfStore.serializeRdf`), and an RDF document built into a store in memory ([`from_rdf`], behind
//! `VortexRdfStore.fromRdf`).
//!
//! Both feed core's sorted builder from its parser, and run on the calling thread, token or not. A read with a token is
//! a task of the runtime's, but a build reads its whole input without a wait: as a task it would hold one of the
//! runtime's threads all that time, and with it the reads of other calls.

use std::fs::File;
use std::future::Future;
use std::io::Read;
use std::path::Path;
use std::pin::pin;

use futures::future::{Either, select};
use futures::{Stream, StreamExt};
use vortex_rdf_core::blocking::{Token, runtime};
use vortex_rdf_core::common::formats::{detect_format, format_from_name};
use vortex_rdf_core::common::terms::parse_quads_from_reader;
use vortex_rdf_core::io::quads_stream_to_vortex_file;
use vortex_rdf_core::{Indexes, LayoutStrategy, RawQuad, Result, VortexRdfError, VortexRdfStore};

use crate::engine::Store;

/// Writes the RDF file `input` to `output` as a store in `layout` with `indexes`, each by the name core gives it, as
/// Python's `serialize_rdf` does; the file is all or nothing. `format` is the input's, by name; `None` goes by its
/// extension. The names are checked before any file is touched.
///
/// A cancel of `token` ends the build with [`Cancelled`](VortexRdfError::Cancelled) and leaves `output` as it was: at
/// the next quad while the input is read, and at the next wait while the store is written. The sort between the two
/// waits for nothing, so a cancel then takes effect once it is done.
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
    let (layout, indexes) = options(layout, indexes)?;
    let token = token.cloned().unwrap_or_default();
    let file = File::open(input).map_err(|e| input_error("open", input, e))?;
    let quads = until_cancelled(parse_quads_from_reader(file, format), &token).map({
        let input = input.to_path_buf();
        move |quad| {
            quad.map_err(|e| match e {
                VortexRdfError::Io(e) => input_error("read", &input, e),
                e => e,
            })
        }
    });
    run(
        quads_stream_to_vortex_file(quads, output, layout, indexes),
        &token,
    )
}

/// Builds the RDF document `document` reads, of the format named, into a store in memory in `layout` with `indexes`,
/// each by the name core gives it: it answers as the store [`serialize_rdf`] writes of the same input, loaded whole. The
/// names are checked before the document is read.
///
/// A cancel of `token` ends the build with [`Cancelled`](VortexRdfError::Cancelled): at the next quad while the
/// document is read, and after that once the store is built, which waits for nothing.
pub fn from_rdf(
    document: impl Read + Send + 'static,
    format: &str,
    layout: &str,
    indexes: &[String],
    token: Option<&Token>,
) -> Result<Store> {
    let format = format_from_name(format)?;
    let (layout, indexes) = options(layout, indexes)?;
    let token = token.cloned().unwrap_or_default();
    let quads = until_cancelled(parse_quads_from_reader(document, format), &token);
    let store = run(VortexRdfStore::from_quads(quads, layout, indexes), &token)?;
    token.check()?;
    Store::new(store)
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

/// `quads`, which a cancel of `token` ends at the next one.
fn until_cancelled(
    quads: impl Stream<Item = Result<RawQuad>> + Unpin + Send + 'static,
    token: &Token,
) -> impl Stream<Item = Result<RawQuad>> + Unpin + Send + 'static {
    let token = token.clone();
    quads.map(move |quad| {
        token.check()?;
        quad
    })
}

/// What `build` gives, run on the calling thread; a cancel of `token` ends it at its next wait.
fn run<T>(build: impl Future<Output = Result<T>>, token: &Token) -> Result<T> {
    let cancelled = pin!(token.cancelled());
    let build = pin!(build);
    match runtime().block_on(select(cancelled, build)) {
        Either::Left(((), _)) => Err(VortexRdfError::Cancelled),
        Either::Right((result, _)) => result,
    }
}

/// What failed about the input file, which the error alone does not name, its kind kept.
fn input_error(what: &str, input: &Path, e: std::io::Error) -> VortexRdfError {
    std::io::Error::new(e.kind(), format!("{what} {input:?}: {e}")).into()
}
