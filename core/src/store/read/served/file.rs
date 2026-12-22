//! A served file view's chunks in its index's order, as its plan reads its
//! rows ([`FileServePlan::read`]): point by point a batch at a time, or the
//! plan's scan split by split, its chunks cut to the cap; a TypedObject
//! view's rows taken from the base a window of ids at a time
//! ([`typed_rows`]).

use std::sync::Arc;

use futures::stream::{self, BoxStream, StreamExt};
use vortex_buffer::Buffer;

use crate::error::{Result, VortexRdfError};
use crate::store::array::{batch_ranges, rechunk};
use crate::store::indexes::{FileServePlan, PlanRead};
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::read::chunks::file::cut_each;
use crate::store::read::chunks::{CodeChunkStream, RowChunkStream, id_windows};
use crate::store::scan::{file_reads::take_file_rows, file_scans::stream_rows};
use crate::store::schema::{RowId, TermCode};
use crate::store::{LayoutStrategy, VortexRdfStore};

/// The served file view's code chunks of the `picked` columns, `batch_rows`
/// rows each, in its index's order
/// ([`ServedRead::code_chunks`](super::ServedRead::code_chunks)): each batch
/// of points read straight into code buffers, or each scanned chunk's codes.
pub(super) fn code_chunks(
    file: &Arc<NativeStoreFile>,
    plan: &FileServePlan,
    picked: Arc<[usize]>,
    batch_rows: usize,
) -> Result<CodeChunkStream> {
    let read = plan.read()?;
    let (plan, file) = (plan.clone(), Arc::clone(file));
    let codes = match read {
        // Kept rows, or a point-sized run: each batch's codes
        // point by point, straight into code buffers.
        PlanRead::Points(positions) => point_batches(positions, batch_rows, move |batch| {
            let (plan, file) = (plan.clone(), Arc::clone(&file));
            async move { plan.codes_at(&file, &batch).await }
        }),
        PlanRead::Scan(scan) => stream_rows(scan)?
            .map(move |chunk| chunk.and_then(|chunk| plan.decoder().chunk_code_columns(&chunk)))
            .boxed(),
    };
    Ok(cut_each(codes, move |codes| {
        code_slices(codes, Arc::clone(&picked), batch_rows)
    }))
}

/// The served file view's base rows of at least `columns`, `batch_rows` rows
/// each, in its index's order
/// ([`ServedRead::row_chunks`](super::ServedRead::row_chunks)): each of the
/// plan's chunks as the primary columns, or for a TypedObject `store` each
/// batch of its ids taken from the base.
pub(super) async fn row_chunks(
    store: &VortexRdfStore,
    file: &Arc<NativeStoreFile>,
    plan: &FileServePlan,
    columns: &[&'static str],
    batch_rows: usize,
) -> Result<RowChunkStream> {
    // A TypedObject view's copies hold string objects, not the
    // layout's typed ones.
    if store.layout.strategy() == LayoutStrategy::TypedObject {
        return typed_rows(plan, file, columns, batch_rows).await;
    }
    let read = plan.read()?;
    let (plan, file) = (plan.clone(), Arc::clone(file));
    // Kept rows, or a point-sized run: each batch's rows point by
    // point; else the plan's scan, split by split.
    let chunks = match read {
        PlanRead::Points(positions) => {
            let plan = plan.clone();
            point_batches(positions, batch_rows, move |batch| {
                let (plan, file) = (plan.clone(), Arc::clone(&file));
                async move { plan.rows_at(&file, &batch).await }
            })
        }
        PlanRead::Scan(scan) => stream_rows(scan)?,
    };
    let rows = chunks.map(move |chunk| chunk.and_then(|chunk| plan.decoder().chunk_rows(&chunk)));
    Ok(cut_each(rows, move |rows| rechunk(rows, batch_rows)))
}

/// A served TypedObject file view's base rows in its index's order, at least
/// `columns`: each batch of `batch_rows` of the view's ids in the index's
/// order ([`FileServePlan::served_rows`]) taken from the base
/// ([`file_rows_in_order`]), one batch a chunk.
async fn typed_rows(
    plan: &FileServePlan,
    file: &Arc<NativeStoreFile>,
    columns: &[&'static str],
    batch_rows: usize,
) -> Result<RowChunkStream> {
    let ids = plan.served_rows(file).await?.rids;
    let (file, columns): (_, Arc<[&'static str]>) = (Arc::clone(file), Arc::from(columns));
    Ok(stream::iter(id_windows(ids, batch_rows))
        .then(move |window| {
            let (file, columns) = (Arc::clone(&file), Arc::clone(&columns));
            async move { file_rows_in_order(&file, &columns, &window).await }
        })
        .boxed())
}

/// The plan's rows at `positions`, `batch_rows` of them a batch, each batch
/// read by `read` when it is pulled: a served file stream's point reads.
fn point_batches<T, Fut>(
    positions: Buffer<u64>,
    batch_rows: usize,
    read: impl Fn(Buffer<u64>) -> Fut + Send + 'static,
) -> BoxStream<'static, Result<T>>
where
    T: Send + 'static,
    Fut: Future<Output = Result<T>> + Send + 'static,
{
    stream::iter(batch_ranges(positions.len(), batch_rows))
        .then(move |batch| read(positions.slice(batch)))
        .boxed()
}

/// The base's `columns` at the base row ids `ids` (any order, each once, not
/// empty), in the order of `ids`: the ids sorted beside their slots, taken
/// from the file ([`take_file_rows`]), the rows put back in the ids' order.
async fn file_rows_in_order(
    file: &NativeStoreFile,
    columns: &[&'static str],
    ids: &[RowId],
) -> Result<vortex_array::ArrayRef> {
    use vortex_array::IntoArray as _;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::validity::Validity;

    let mut slots: Vec<usize> = (0..ids.len()).collect();
    slots.sort_unstable_by_key(|&slot| ids[slot]);
    let sorted: Vec<RowId> = slots.iter().map(|&slot| ids[slot]).collect();
    let rows = take_file_rows(file, columns, &sorted)
        .await?
        .ok_or_else(|| {
            VortexRdfError::Vortex(vortex_error::vortex_err!(
                "the take of {} served ids declined",
                ids.len()
            ))
        })?;
    let mut back = vec![0u64; ids.len()];
    for (taken, &slot) in slots.iter().enumerate() {
        back[slot] = taken as u64;
    }
    rows.take(PrimitiveArray::new(Buffer::from(back), Validity::NonNullable).into_array())
        .map_err(VortexRdfError::Vortex)
}

/// The `picked` columns of `codes` cut into slices of at most `batch_rows`
/// rows, sharing their buffers, each cut when it is reached: a served file
/// chunk's code chunks.
fn code_slices(
    codes: [Buffer<TermCode>; 4],
    picked: Arc<[usize]>,
    batch_rows: usize,
) -> impl Iterator<Item = Result<Vec<Buffer<TermCode>>>> + Send + 'static {
    batch_ranges(codes[0].len(), batch_rows).map(move |rows| {
        Ok(picked
            .iter()
            .map(|&k| codes[k].slice(rows.clone()))
            .collect())
    })
}
