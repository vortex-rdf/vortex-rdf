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
    Vortex(#[from] VortexError),

    /// A filesystem or writer I/O failure (creating, renaming, or flushing a
    /// store file, spilling sort runs).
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

    /// The operation is not valid on this store as it stands: a mutation on a
    /// view derived from `match_pattern`, which does not own its rows.
    #[error("Invalid operation: {0}")]
    InvalidOperation(String),

    /// An argument a caller supplied is not valid: a term spelling, a layout,
    /// index or format name, a term predicate's kind or argument, candidate
    /// codes that are not ascending, unique and inside the dictionary, a
    /// chunk export's zero batch size or empty column list. What the store or
    /// a document holds never raises it.
    #[error("Invalid input: {0}")]
    InvalidInput(String),

    /// A read its cancel token stopped before it completed (the `blocking`
    /// feature's `Token`, which the Python and Java bindings race their
    /// reads with): the work it had in flight is dropped. Also a read whose
    /// task the runtime aborted before it completed.
    #[error("cancelled")]
    Cancelled,
}

/// This crate's error as a vortex error. A wrapped [`VortexError`] passes
/// through unchanged.
impl From<VortexRdfError> for VortexError {
    fn from(e: VortexRdfError) -> Self {
        match e {
            VortexRdfError::Vortex(v) => v,
            other => vortex_error::vortex_err!("vortex-rdf: {other}"),
        }
    }
}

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
