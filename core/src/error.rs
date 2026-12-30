//! The crate's error type and `Result` alias.

use thiserror::Error;
use vortex_error::VortexError;

/// Every failure the crate reports, by origin. New variants may come in a
/// minor release, so a `match` on it needs a wildcard arm.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum VortexRdfError {
    /// A failure inside the Vortex array, layout, or file machinery.
    #[error("Vortex error: {0}")]
    Vortex(#[source] VortexError),

    /// An I/O failure of a file, a reader or a writer (reading an RDF
    /// document, creating, writing, flushing or renaming a store file,
    /// spilling sort runs).
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    /// The store's parts cannot be encoded: a serialization precondition
    /// (a Dictionary-layout array without its dictionary, a quad outside the
    /// default graph in a graph format) or a builder/spill encoding failure.
    #[error("Serialization error: {0}")]
    Serialization(String),

    /// Serialized bytes cannot be interpreted as a store: a foreign root
    /// layout, a missing or unknown required component, a code outside its
    /// dictionary, malformed metadata. Also an RDF document that does not
    /// parse.
    #[error("Deserialization error: {0}")]
    Deserialization(String),

    /// The operation is not valid on this store as it stands: a code read or
    /// a `keep` on a store whose layout has no term dictionary.
    #[error("Invalid operation: {0}")]
    InvalidOperation(String),

    /// An argument a caller supplied is not valid: a term spelling, a layout,
    /// index or format name, a term predicate's kind or argument, candidate
    /// codes that are not ascending, unique and inside the dictionary, a
    /// chunk export's zero batch size or empty column list. What the store or
    /// a document holds never raises it.
    #[error("Invalid input: {0}")]
    InvalidInput(String),

    /// A read or a build its cancel token stopped before it completed (the
    /// `blocking` feature's `Token`, which the Python and Java bindings race
    /// their reads with, and Java its builds): the work it had in flight is
    /// dropped. Also a read whose task the runtime aborted before it
    /// completed.
    #[error("cancelled")]
    Cancelled,
}

impl VortexRdfError {
    /// A copy of this error: the same variant and message. An I/O error
    /// keeps its kind; its OS code and inner error are not copied.
    fn copied(&self) -> Self {
        match self {
            Self::Vortex(e) => Self::Vortex(e.clone()),
            Self::Io(e) => Self::Io(copied_io(e)),
            Self::Serialization(m) => Self::Serialization(m.clone()),
            Self::Deserialization(m) => Self::Deserialization(m.clone()),
            Self::InvalidOperation(m) => Self::InvalidOperation(m.clone()),
            Self::InvalidInput(m) => Self::InvalidInput(m.clone()),
            Self::Cancelled => Self::Cancelled,
        }
    }
}

/// This crate's error as a vortex error, for a pull or a stream Vortex
/// drives. A wrapped [`VortexError`] passes through unchanged; any other is
/// carried as the vortex error's source, shown as `vortex-rdf: {error}`, and
/// is that error again once the vortex error is made this crate's.
impl From<VortexRdfError> for VortexError {
    fn from(e: VortexRdfError) -> Self {
        match e {
            VortexRdfError::Vortex(v) => v,
            other => VortexError::external(Carried(other)),
        }
    }
}

/// A vortex error as this crate's: one that carries a crate error, context
/// Vortex added on the way or not, is a copy of that error (the same variant
/// and message, an I/O error's kind); any other is
/// [`Vortex`](VortexRdfError::Vortex).
impl From<VortexError> for VortexRdfError {
    // Inlined, so that a `?` on a vortex error wraps it in place, as a
    // derived conversion does, and calls out only to look for a carried
    // crate error. Called whole, the conversion made the located column's
    // read on file move its codes through the stack: up to 66 instructions,
    // 0.8% of a small search through the Java binding (callgrind).
    #[inline]
    fn from(e: VortexError) -> Self {
        match carried(&e) {
            Some(own) => own.copied(),
            None => VortexRdfError::Vortex(e),
        }
    }
}

/// A failed store write's error as this crate's: the writer's own I/O error,
/// which Vortex wraps, is an [`Io`](VortexRdfError::Io) error of its kind and
/// message, context Vortex added on the way or not; any other is converted as
/// every vortex error is. Not for reads: Vortex reports a store that was cut
/// short as an I/O error too, and there the store is at fault.
pub(crate) fn write_error(e: VortexError) -> VortexRdfError {
    let source = std::error::Error::source(&e);
    match source.and_then(|source| source.downcast_ref()) {
        Some(io) => VortexRdfError::Io(copied_io(io)),
        None => e.into(),
    }
}

/// A copy of an I/O error: its kind and message, not its OS code or inner
/// error.
fn copied_io(e: &std::io::Error) -> std::io::Error {
    std::io::Error::new(e.kind(), e.to_string())
}

/// The crate error `e` carries, context Vortex added on the way or not.
fn carried(e: &VortexError) -> Option<&VortexRdfError> {
    std::iter::successors(Some(e as &(dyn std::error::Error + 'static)), |error| {
        error.source()
    })
    .find_map(|error| error.downcast_ref::<Carried>())
    .map(|Carried(own)| own)
}

/// A crate error inside a [`VortexError`], shown with the crate's name.
#[derive(Error, Debug)]
#[error("vortex-rdf: {0}")]
struct Carried(VortexRdfError);

/// Whether an I/O error of this kind means this process cannot write the
/// file: permission denied, or a read-only filesystem. Neither goes away by
/// trying again.
#[cfg(feature = "file-io")]
pub(crate) fn kind_means_unwritable(kind: std::io::ErrorKind) -> bool {
    matches!(
        kind,
        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem
    )
}

/// `what` went wrong with the file at `path`: the I/O error, with the path in
/// the message and its kind kept.
#[cfg(feature = "file-io")]
pub(crate) fn path_error(what: &str, path: &std::path::Path, e: std::io::Error) -> VortexRdfError {
    VortexRdfError::Io(std::io::Error::new(
        e.kind(),
        format!("{what} {path:?}: {e}"),
    ))
}

/// `std::result::Result` with [`VortexRdfError`] as the error type.
pub type Result<T> = std::result::Result<T, VortexRdfError>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Error, ErrorKind};

    /// A permission refusal and a read-only filesystem are "cannot be
    /// written"; nothing else is.
    #[test]
    fn unwritable_kinds_are_permission_denied_and_a_read_only_filesystem() {
        assert!(kind_means_unwritable(ErrorKind::PermissionDenied));
        assert!(kind_means_unwritable(ErrorKind::ReadOnlyFilesystem));
        for kind in [
            ErrorKind::NotFound,
            ErrorKind::IsADirectory,
            ErrorKind::AlreadyExists,
            ErrorKind::Other,
        ] {
            assert!(!kind_means_unwritable(kind), "{kind:?}");
        }
    }

    /// A crate error made a vortex error, as a pull or a stream the store
    /// writer drives makes it, is that error again once made this crate's,
    /// context Vortex added or not: the same variant and message, an I/O
    /// error's kind kept. As a vortex error it names the crate.
    #[test]
    fn a_crate_error_comes_back_from_vortex_as_itself() {
        let errors = || {
            [
                VortexRdfError::Io(Error::new(ErrorKind::NotFound, "spill run open failed")),
                VortexRdfError::Serialization("no dictionary".to_owned()),
                VortexRdfError::Deserialization("code past the dictionary".to_owned()),
                VortexRdfError::InvalidOperation("no term dictionary".to_owned()),
                VortexRdfError::InvalidInput("bad term".to_owned()),
                VortexRdfError::Cancelled,
            ]
        };
        for (sent, want) in errors().into_iter().zip(errors()) {
            let vortex = VortexError::from(sent);
            assert!(
                vortex
                    .to_string()
                    .starts_with(&format!("vortex-rdf: {want}")),
                "{vortex}"
            );
            let shared = vortex.clone();
            for vortex in [shared, vortex.with_context("writing a component")] {
                let back = VortexRdfError::from(vortex);
                assert_eq!(back.to_string(), want.to_string());
                assert_eq!(
                    std::mem::discriminant(&back),
                    std::mem::discriminant(&want),
                    "{back:?}"
                );
            }
        }
        let io = VortexRdfError::from(VortexError::from(VortexRdfError::Io(Error::new(
            ErrorKind::NotFound,
            "gone",
        ))));
        assert!(
            matches!(&io, VortexRdfError::Io(e) if e.kind() == ErrorKind::NotFound),
            "{io:?}"
        );
        let own = VortexRdfError::from(vortex_error::vortex_err!("a foreign layout"));
        assert!(matches!(own, VortexRdfError::Vortex(_)), "{own:?}");
    }

    /// A failed write reports its writer's I/O error, context Vortex added or
    /// not, by kind and message; a crate error comes back as itself and any
    /// other stays Vortex's.
    #[test]
    fn a_failed_write_reports_its_writers_io_error() {
        let full = || VortexError::from(Error::new(ErrorKind::StorageFull, "no room"));
        let shared = full();
        for vortex in [
            full(),
            full().with_context("writing a segment"),
            shared.clone().with_context("writing a segment"),
        ] {
            let error = write_error(vortex);
            assert!(
                matches!(&error, VortexRdfError::Io(e)
                    if e.kind() == ErrorKind::StorageFull && e.to_string() == "no room"),
                "{error:?}"
            );
        }
        let own = write_error(VortexRdfError::InvalidInput("bad term".to_owned()).into());
        assert!(matches!(own, VortexRdfError::InvalidInput(_)), "{own:?}");
        let foreign = write_error(vortex_error::vortex_err!("a foreign layout"));
        assert!(matches!(foreign, VortexRdfError::Vortex(_)), "{foreign:?}");
    }

    /// The errors the operating system gives for those two cases map to
    /// them: EACCES and EROFS (30 on Linux, macOS and the BSDs).
    #[cfg(unix)]
    #[test]
    fn the_os_errors_for_a_denied_write_are_unwritable_kinds() {
        const EACCES: i32 = 13;
        const EROFS: i32 = 30;
        for errno in [EACCES, EROFS] {
            let error = Error::from_raw_os_error(errno);
            assert!(
                kind_means_unwritable(error.kind()),
                "errno {errno}: {error}"
            );
        }
        assert!(!kind_means_unwritable(Error::from_raw_os_error(2).kind()));
    }
}
