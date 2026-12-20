
#[cfg(feature = "arrow")]
use arrow_schema::ArrowError;
use thiserror::Error;

use crate::VortexRdfError;

#[derive(Error, Debug)]
pub enum BuilderError {
    #[cfg(feature = "arrow")]
    #[error("error while building from arrow")]
    ArrowBuilder(#[from] ArrowError),
}

impl BuilderError {
    /// A copy of this error: the same variant and message. An Arrow error
    /// becomes an external Arrow error carrying the original's message.
    pub(crate) fn copied(&self) -> Self {
        match *self {
            #[cfg(feature = "arrow")]
            Self::ArrowBuilder(ref e) => Self::ArrowBuilder(ArrowError::ExternalError(Box::new(
                std::io::Error::other(e.to_string()),
            ))),
        }
    }
}

#[cfg(feature = "arrow")]
impl From<ArrowError> for VortexRdfError {
    fn from(value: ArrowError) -> Self {
        VortexRdfError::Building(BuilderError::ArrowBuilder(value))
    }
}
