//! A served file view's chunks in its index's order: its codes through the
//! index's probes a batch at a time, or an unlocated run's off the plan's
//! scan; its rows as the plan reads them ([`FileServePlan::read`]), point by
//! point a batch at a time, or the plan's scan split by split, its chunks
//! cut to the cap; a TypedObject view's rows taken from the base a window of
//! ids at a time ([`typed_rows`]).

use std::sync::Arc;

use futures::stream::{self, StreamExt};
use vortex_buffer::Buffer;

use crate::error::{Result, VortexRdfError};
use crate::store::array::rechunk;
use crate::store::indexes::{FileServePlan, PlanRead};
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::read::chunks::{
    CodeChunkStream, RowChunkStream, code_batches, cut_each, id_windows,
};
use crate::store::read::quads::in_memory_chunk_rows;
use crate::store::scan::column_reads::paced_codes;
use crate::store::scan::file_reads::take_file_rows;
use crate::store::schema::{QuadColumn, RowId};
use crate::store::{LayoutStrategy, VortexRdfStore};

/// The served file view's code chunks of `columns`, `batch_rows` rows each,
/// in its index's order
/// ([`ServedRead::code_chunks`](super::ServedRead::code_chunks)). Rows known
/// without reading ([`FileServePlan::span`]) are read straight into code
/// buffers as the stream reaches them, only the columns asked that the
/// view's terms do not pin ([`FileServePlan::codes_at`]): a wide range up to
/// an in-memory chunk's rows ahead ([`in_memory_chunk_rows`]), each read cut
/// into the chunks it holds, any others a chunk at a time
/// ([`ServedSpan::point_batches`]). An unlocated run's are the codes of the
/// chunks the plan's scan under its filter yields.
///
/// [`ServedSpan::point_batches`]: crate::store::indexes::serve::ServedSpan::point_batches
pub(super) fn code_chunks(
    file: &Arc<NativeStoreFile>,
    plan: &FileServePlan,
    columns: Arc<[QuadColumn]>,
    batch_rows: usize,
) -> Result<CodeChunkStream> {
    let (plan, file) = (plan.clone(), Arc::clone(file));
    let codes = match plan.span() {
        Some(span) => stream::iter(span.point_batches(batch_rows, in_memory_chunk_rows()))
            .then(move |rows| {
                let (plan, file, columns) = (plan.clone(), Arc::clone(&file), Arc::clone(&columns));
                async move { plan.codes_at(&file, &rows, &columns).await }
            })
            .boxed(),
        None => (plan.filtered_scan()?.stream()?)
            .map(move |chunk| chunk.and_then(|chunk| plan.decoder().chunk_codes(&chunk, &columns)))
            .boxed(),
    };
    Ok(cut_each(paced_codes(codes), move |codes| {
        code_batches(codes, batch_rows)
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
    // Kept rows, or runs: each batch's rows point by point; else
    // the plan's scan, split by split.
    let chunks = match read {
        PlanRead::Points(rows) => {
            let plan = plan.clone();
            stream::iter(rows.batches(batch_rows))
                .then(move |batch| {
                    let (plan, file) = (plan.clone(), Arc::clone(&file));
                    async move { plan.rows_at(&file, &batch).await }
                })
                .boxed()
        }
        PlanRead::Scan(scan) => scan.stream()?,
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
