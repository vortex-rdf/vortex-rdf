//! A column's flat leaves, found by walking its layout tree, and the fetch
//! that rebuilds a leaf's array from its segment.

use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::serde::SerializedArray;
use vortex_error::VortexResult;
use vortex_layout::layouts::chunked::Chunked as ChunkedLayout;
use vortex_layout::layouts::dict::Dict as DictLayout;
use vortex_layout::layouts::flat::{Flat, FlatLayout};
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::segments::SegmentSource;
use vortex_layout::{LayoutChildType, LayoutRef};
use vortex_session::VortexSession;

/// One flat leaf of a column's layout tree, as [`flat_leaves`] finds it.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct FlatLeaf {
    /// The leaf: one segment holding the array of its rows.
    pub layout: FlatLayout,
    /// The column row of the leaf's first row.
    pub row_offset: u64,
    /// When the leaf holds a `vortex.dict` layout's codes rather than the
    /// column's values: that dictionary's flat values leaf, the one every
    /// codes leaf beneath the dictionary names.
    pub dict_values: Option<FlatLayout>,
}

/// The flat leaves holding `column`'s rows, in row order: through zoned
/// wrappers, the chunks of a chunked layout (each at its own offset), and a
/// dictionary layout's codes child, whose leaves name the dictionary's flat
/// values leaf. A flat leaf of zero rows is left out, so a chunked layout
/// with an empty chunk yields fewer leaves than it has chunks. `None` for any
/// other shape, including a dictionary whose values are not one flat leaf and
/// a dictionary nested inside another's codes.
pub fn flat_leaves(column: &LayoutRef) -> Option<Vec<FlatLeaf>> {
    let mut leaves = Vec::new();
    collect_leaves(column.clone(), 0, None, &mut leaves)?;
    Some(leaves)
}

/// [`flat_leaves`]' walk of `node`, whose first row is the column's row
/// `offset`, into `out`; `dict_values` is the values leaf of the dictionary
/// whose codes `node` holds.
fn collect_leaves(
    node: LayoutRef,
    offset: u64,
    dict_values: Option<&FlatLayout>,
    out: &mut Vec<FlatLeaf>,
) -> Option<()> {
    let node = unwrap_zoned(node)?;
    if let Some(flat) = node.as_opt::<Flat>() {
        if flat.row_count() > 0 {
            out.push(FlatLeaf {
                layout: flat.clone(),
                row_offset: offset,
                dict_values: dict_values.cloned(),
            });
        }
        return Some(());
    }
    if node.is::<ChunkedLayout>() {
        for i in 0..node.nslots() {
            let Some(LayoutChildType::Chunk((_, chunk_offset))) = node.slot_type(i) else {
                return None;
            };
            let child = node.slot(i).ok().flatten()?;
            collect_leaves(child, offset + chunk_offset, dict_values, out)?;
        }
        return Some(());
    }
    if node.is::<DictLayout>() {
        if dict_values.is_some() {
            return None;
        }
        let values = unwrap_zoned(node.slot(0).ok().flatten()?)?;
        let values = values.as_opt::<Flat>()?;
        let codes = node.slot(1).ok().flatten()?;
        return collect_leaves(codes, offset, Some(values), out);
    }
    None
}

/// Fetch a flat leaf's segment and rebuild its array in the wire encoding:
/// metadata over the segment buffers, nothing decompressed. `session` must
/// register the encodings the leaf was written with.
///
/// # Errors
/// The segment request's error; the decode's, for a segment that does not
/// hold the leaf's array or an encoding `session` does not register; and a
/// row count past what a `usize` holds.
pub async fn fetch_flat(
    flat: &FlatLayout,
    source: &Arc<dyn SegmentSource>,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    let segment = source.request(flat.segment_id()).await?;
    let parts = match flat.array_tree().cloned() {
        Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree, segment)?,
        None => SerializedArray::try_from(segment)?,
    };
    let row_count = usize::try_from(flat.row_count())?;
    parts.decode(flat.dtype(), row_count, flat.array_ctx(), session)
}

/// Descend through zoned wrappers to their data child (child 0).
fn unwrap_zoned(mut node: LayoutRef) -> Option<LayoutRef> {
    while node.is::<Zoned>() {
        node = node.slot(0).ok().flatten()?;
    }
    Some(node)
}
