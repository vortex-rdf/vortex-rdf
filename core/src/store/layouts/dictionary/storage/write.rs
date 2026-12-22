//! A resident [`TermDictionary`] written as the root's `dictionary`
//! component: its held chunks verbatim, one flat leaf each.

use std::num::NonZeroUsize;
use std::sync::Arc;

use vortex_array::ArrayRef;

use crate::error::{Result, VortexRdfError};

use super::super::term_dict::TermDictionary;
use super::dict_child_chunk;

impl TermDictionary {
    /// This dictionary as the root's required `dictionary` component: the
    /// chunks of [`child_chunks`](Self::child_chunks), each written verbatim
    /// as one flat leaf, with one zone per window when the windows are
    /// uniform ([`uniform_window`](Self::uniform_window)).
    pub(crate) fn to_write(&self) -> Result<crate::io::container::NativeComponentWrite> {
        let source = crate::io::container::BufferedComponentSource::try_new(self.child_chunks()?)?;
        Self::write_component(
            self.bracketed_iris(),
            self.uniform_window(),
            Arc::new(source),
        )
    }

    /// The `dictionary` component of the chunks `source` gives: the
    /// descriptor and strategy every dictionary, resident or spilled
    /// ([`SpilledDictionary`](super::super::spilled::SpilledDictionary)), is
    /// written with.
    pub(crate) fn write_component(
        bracketed_iris: bool,
        uniform_window: Option<NonZeroUsize>,
        source: Arc<dyn crate::io::container::NativeComponentSource>,
    ) -> Result<crate::io::container::NativeComponentWrite> {
        use crate::io::container::{
            self, DICT_COMPONENT_NAME, NativeComponentWrite, StoreComponentDescriptor,
            StoreComponentRole,
        };
        NativeComponentWrite::new(
            StoreComponentDescriptor {
                name: DICT_COMPONENT_NAME.into(),
                role: StoreComponentRole::Dictionary,
                implementation: container::DICT_IMPLEMENTATION.into(),
                version: container::DICT_VERSION,
                required: true,
                sorted: true,
                bracketed_iris,
                dtype: source.dtype().clone(),
            },
            source,
            container::dict_child_strategy(uniform_window),
        )
        .map_err(VortexRdfError::Vortex)
    }

    /// The component's body: one `{_dict_term: utf8}` struct per held chunk,
    /// in its stored encoding, row i of the concatenation the term with code
    /// i. Each chunk is written as one flat leaf, so the windows survive as
    /// the child's leaves. At least one chunk, possibly empty: the child
    /// strategy needs one to write a schema-complete component.
    pub(crate) fn child_chunks(&self) -> Result<Vec<ArrayRef>> {
        self.terms
            .chunks
            .iter()
            .map(|chunk| dict_child_chunk(chunk.array()))
            .collect()
    }

    /// The length every held chunk but the last fills, and the last at most:
    /// the zone length the child is written with, one zone per leaf. `None`
    /// for chunks of uneven length (adopted from a foreign file), which are
    /// written without a zone map. A single chunk is its own window; an empty
    /// dictionary has none.
    pub(crate) fn uniform_window(&self) -> Option<NonZeroUsize> {
        self.terms.starts.window()
    }
}
