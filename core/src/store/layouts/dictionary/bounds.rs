//! The `dictionary:windows` component: each window of the dictionary child's
//! term column with its first and last term, a row a window, in window
//! order. A window's terms are in the dictionary's order
//! ([`order`](super::order)), which the least and the greatest of their
//! bytes do not tell, so a dictionary writes the two terms themselves beside
//! its child ([`to_write`]), and a file-backed dictionary reads them at open
//! ([`read`]) to pick a term's window before it reads one. The component is
//! optional: a store without it, or with one that is not its child's, opens
//! by each window's own two terms.

use std::sync::Arc;

use vortex_array::IntoArray as _;
use vortex_array::arrays::VarBinViewArray;
use vortex_array::arrays::struct_::StructArray;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::validity::Validity;

use crate::error::Result;
use crate::io::container::NativeComponentWrite;

/// The component's two columns, non-nullable utf8: row `w` the first and the
/// last term of the term column's window `w`. Wire contract, owned here per
/// the rule in [`crate::store::schema`].
pub(crate) const COL_FIRST: &str = "first";
pub(crate) const COL_LAST: &str = "last";

/// A window's first and last term.
#[cfg(feature = "file-io")]
pub(crate) type WindowTerms = (Box<[u8]>, Box<[u8]>);

/// The component's rows: a non-nullable struct of [`COL_FIRST`] and
/// [`COL_LAST`].
pub(crate) fn dtype() -> DType {
    let term = DType::Utf8(Nullability::NonNullable);
    DType::Struct(
        StructFields::new([COL_FIRST, COL_LAST].into(), vec![term.clone(), term]),
        Nullability::NonNullable,
    )
}

/// The root's optional `dictionary:windows` component of `bounds`, each
/// window's first and last term in window order: one flat leaf, which an
/// open reads whole.
pub(crate) fn to_write<'a>(
    bounds: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<NativeComponentWrite> {
    use crate::io::container::{
        self, BufferedComponentSource, StoreComponentDescriptor, StoreComponentRole,
    };
    let (firsts, lasts): (Vec<&str>, Vec<&str>) = bounds.into_iter().unzip();
    let rows = firsts.len();
    let column = |terms: Vec<&str>| VarBinViewArray::from_iter_str(terms).into_array();
    let chunk = StructArray::try_new(
        [COL_FIRST, COL_LAST].into(),
        vec![column(firsts), column(lasts)],
        rows,
        Validity::NonNullable,
    )?
    .into_array();
    let descriptor = StoreComponentDescriptor {
        name: container::DICT_BOUNDS_NAME.into(),
        role: StoreComponentRole::Other,
        implementation: container::DICT_BOUNDS_IMPLEMENTATION.into(),
        version: container::DICT_BOUNDS_VERSION,
        required: false,
        sorted: true,
        bracketed_iris: false,
        sections: None,
        dtype: dtype(),
        rules: Default::default(),
    };
    let source = Arc::new(BufferedComponentSource::try_new(vec![chunk])?);
    Ok(NativeComponentWrite::new(
        descriptor,
        source,
        container::dict_bounds_strategy(),
    )?)
}

/// The bounds the component laid out as `layout` holds for a term column of
/// `windows` windows, read through `source` in one read: `None`, with
/// nothing read, when it holds another number of rows or other columns, so
/// is not this column's.
#[cfg(feature = "file-io")]
pub(crate) async fn read(
    layout: &vortex_layout::LayoutRef,
    source: &Arc<dyn vortex_layout::segments::SegmentSource>,
    windows: usize,
) -> Result<Option<Vec<WindowTerms>>> {
    use vortex_array::VortexSessionExecute as _;
    use vortex_array::arrays::struct_::StructArrayExt as _;

    use crate::session::VORTEX_SESSION;
    use crate::store::array::StrColReader;

    if layout.dtype() != &dtype() || layout.row_count() != windows as u64 {
        return Ok(None);
    }
    let reader = layout.new_reader(
        "dictionary-windows".into(),
        Arc::clone(source),
        &VORTEX_SESSION,
        &Default::default(),
    )?;
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let table = crate::io::read::scan_all_reader(reader)
        .await?
        .execute::<StructArray>(&mut ctx)?;
    let mut column = |name: &str| -> Result<VarBinViewArray> {
        let field = table.unmasked_field_by_name(name)?.clone();
        Ok(field.execute::<VarBinViewArray>(&mut ctx)?)
    };
    let (first, last) = (column(COL_FIRST)?, column(COL_LAST)?);
    let (first, last) = (StrColReader::new(&first), StrColReader::new(&last));
    Ok(Some(
        (0..windows)
            .map(|w| (Box::from(first.bytes_at(w)), Box::from(last.bytes_at(w))))
            .collect(),
    ))
}

#[cfg(test)]
pub(crate) mod testing {
    use futures::TryStreamExt as _;
    use vortex_array::arrays::VarBinViewArray;
    use vortex_array::arrays::struct_::{StructArray, StructArrayExt as _};
    use vortex_array::{ArrayRef, VortexSessionExecute as _};

    use super::*;
    use crate::session::VORTEX_SESSION;
    use crate::store::array::StrColReader;

    /// The rows the bounds component `write` holds: each window's first and
    /// last term.
    pub(crate) async fn rows_of(write: &NativeComponentWrite) -> Vec<(String, String)> {
        let chunks: Vec<ArrayRef> = write.source.open().unwrap().try_collect().await.unwrap();
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let mut rows = Vec::new();
        for chunk in chunks {
            let chunk = chunk.execute::<StructArray>(&mut ctx).unwrap();
            let mut column = |name: &str| {
                chunk
                    .unmasked_field_by_name(name)
                    .unwrap()
                    .clone()
                    .execute::<VarBinViewArray>(&mut ctx)
                    .unwrap()
            };
            let (first, last) = (column(COL_FIRST), column(COL_LAST));
            let (first, last) = (StrColReader::new(&first), StrColReader::new(&last));
            rows.extend(
                (0..chunk.len()).map(|w| (first.str_at(w).to_owned(), last.str_at(w).to_owned())),
            );
        }
        rows
    }
}

#[cfg(test)]
mod tests;
