//! A resident [`TermDictionary`] written as the root's `dictionary`
//! component, its held chunks verbatim, one flat leaf each, and as the
//! `dictionary:windows` component beside it, each chunk's first and last
//! term.

use std::sync::Arc;

use vortex_array::{ArrayRef, VortexSessionExecute as _};

use crate::error::{Result, VortexRdfError};
use crate::session::VORTEX_SESSION;
use crate::store::array::trusted_str;

use super::super::bounds;
use super::super::order::TypeSectionMap;
use super::super::term_dict::TermDictionary;
use super::super::values::{ValueCursor, ValueFields};
use super::super::window_search::WindowBounds as _;

impl TermDictionary {
    /// This dictionary as the root's required `dictionary` component: its
    /// body ([`chunks_of`](Self::chunks_of)), each term chunk written
    /// verbatim as one flat leaf.
    pub(crate) fn to_write(&self) -> Result<crate::io::container::NativeComponentWrite> {
        let fields = self.value_fields()?;
        let source =
            crate::io::container::BufferedComponentSource::try_new(self.chunks_of(&fields)?)?;
        Self::write_component(
            &fields,
            self.sections(),
            self.bracketed_iris(),
            Arc::new(source),
        )
    }

    /// The value fields this dictionary's child has: one per column its
    /// terms fill.
    fn value_fields(&self) -> Result<ValueFields> {
        ValueFields::of(self.sections(), self.values.decimal)
    }

    /// This dictionary's window bounds as the root's optional
    /// `dictionary:windows` component: each held chunk's first and last
    /// term, a row a chunk, so a row a leaf of
    /// [`to_write`](Self::to_write)'s term column. A dictionary of no terms
    /// writes no row.
    pub(crate) fn to_bounds_write(&self) -> Result<crate::io::container::NativeComponentWrite> {
        bounds::to_write((0..self.terms.window_count()).map(|w| {
            let (first, last) = self.terms.bounds(w);
            (trusted_str(first), trusted_str(last))
        }))
    }

    /// The `dictionary` component of the chunks `source` gives, whose terms
    /// fall in `sections` and whose value columns are `fields`: the
    /// descriptor and strategy every dictionary, resident or spilled
    /// ([`SpilledDictionary`](super::super::spilled::SpilledDictionary)), is
    /// written with.
    pub(crate) fn write_component(
        fields: &ValueFields,
        sections: &TypeSectionMap,
        bracketed_iris: bool,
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
                sections: Some(sections.to_wire()),
                dtype: source.dtype().clone(),
                rules: fields.rules(),
            },
            source,
            container::dict_child_strategy(fields.columns().map(|column| column.name())),
        )
        .map_err(VortexRdfError::Vortex)
    }

    /// The component's body as [`to_write`](Self::to_write) writes it (a
    /// test inspection).
    #[cfg(test)]
    pub(crate) fn child_chunks(&self) -> Result<Vec<ArrayRef>> {
        self.chunks_of(&self.value_fields()?)
    }

    /// The component's body, with the value columns `fields`: one struct
    /// per held chunk, row i of the concatenation the term with code i. A
    /// chunk holds its terms in their stored encoding, written as one flat
    /// leaf, so the windows survive as the term column's leaves, and each
    /// value column's rows as pieces ([`ValueFields::chunk`]). At least one
    /// chunk, possibly empty: the child strategy needs one to write a
    /// schema-complete component.
    fn chunks_of(&self, fields: &ValueFields) -> Result<Vec<ArrayRef>> {
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let mut at = ValueCursor::default();
        let mut first = 0;
        self.terms
            .chunks
            .iter()
            .map(|chunk| {
                let codes = self.code_at(first)..self.code_at(first + chunk.len());
                first += chunk.len();
                fields.chunk(
                    chunk.array(),
                    self.sections(),
                    codes,
                    &self.values.values,
                    &mut at,
                    &mut ctx,
                )
            })
            .collect()
    }
}
