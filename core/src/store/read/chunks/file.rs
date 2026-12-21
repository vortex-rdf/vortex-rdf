//! A file view's chunks, read as a stream's plan has them
//! ([`StreamedPlan`]): under a pending filter the reads by id leave to the
//! masks, split by split as the stream reaches them; else by the plan's exact
//! read ([`exact_row_chunks`]). Each stream is cut to the cap ([`cut_each`]).

use std::sync::Arc;

use futures::stream::{self, BoxStream, Stream, StreamExt};
use vortex_array::ArrayRef;

use super::{CodeChunkStream, RowChunkStream, code_batches, extract_codes, id_windows};
use crate::error::{Result, VortexRdfError};
use crate::store::array::rechunk;
use crate::store::read::file_plan::{FileReadScope, StreamedPlan};
use crate::store::scan::{
    file_reads::{KeptRows, take_file_rows},
    file_scans::stream_split_reads,
    read_plan::ExactRead,
};
use crate::store::{FileBase, VortexRdfStore};

impl VortexRdfStore {
    /// A file view's code chunks of `names` (primary column names), read as
    /// a stream's plan has it ([`StreamedPlan`]), each of at most
    /// `batch_rows` rows: rows read point by point (a point-sized read by
    /// id, or the rows a pending filter's mask keeps of a split) straight
    /// into code buffers, as the one-shot code read reads them, with no row
    /// struct built; any other read's rows
    /// ([`exact_row_chunks`], a split's kept rows) with their codes read.
    pub(super) async fn file_code_chunks(
        &self,
        base: &FileBase,
        names: Vec<&'static str>,
        batch_rows: usize,
    ) -> Result<CodeChunkStream> {
        let names: Arc<[&'static str]> = Arc::from(names);
        let (scope, read) = match self.streamed_plan::<KeptRows>(base, &names).await? {
            StreamedPlan::SplitReads(reads) => {
                let names = Arc::clone(&names);
                return Ok(cut_each(stream_split_reads(reads), move |kept| {
                    let chunks: Box<dyn Iterator<Item = _> + Send> = match kept {
                        KeptRows::Codes(codes) => Box::new(code_batches(codes, batch_rows)),
                        KeptRows::Rows(rows) => {
                            let names = Arc::clone(&names);
                            Box::new(
                                rechunk(rows, batch_rows)
                                    .map(move |chunk| extract_codes(chunk?, &names)),
                            )
                        }
                    };
                    chunks
                }));
            }
            StreamedPlan::Exact(scope, read) => (scope, read),
        };
        let rows = match read {
            ExactRead::Points(rows) => match scope.point_codes(rows).await? {
                Some(codes) => return Ok(stream::iter(code_batches(codes, batch_rows)).boxed()),
                // Declined as the row read would decline: the scan reads.
                None => scope.rows(ExactRead::Scan).await?.chunks(batch_rows)?,
            },
            read => exact_row_chunks(scope, read, batch_rows).await?,
        };
        Ok(rows.map(move |chunk| extract_codes(chunk?, &names)).boxed())
    }

    /// A file view's base chunks, read as a stream's plan has it
    /// ([`StreamedPlan`]): a pending filter the reads by id leave to the
    /// masks split by split as the stream reaches them, only `columns` read
    /// at the rows each split's mask keeps; any other read as
    /// [`exact_row_chunks`] reads it. Every chunk is cut to the cap.
    pub(super) async fn file_base_chunks(
        &self,
        base: &FileBase,
        columns: &[&'static str],
        batch_rows: usize,
    ) -> Result<RowChunkStream> {
        match self.streamed_plan::<ArrayRef>(base, columns).await? {
            StreamedPlan::SplitReads(reads) => {
                Ok(cut_each(stream_split_reads(reads), move |rows| {
                    rechunk(rows, batch_rows)
                }))
            }
            StreamedPlan::Exact(scope, read) => exact_row_chunks(scope, read, batch_rows).await,
        }
    }
}

/// The base chunks of `read` over `scope` (a stream's exact read), each of
/// at most `batch_rows` rows: a selection taken by id cut into windows of at
/// most `batch_rows` ids, each taken ([`take_file_rows`]) when its chunk
/// is pulled; a point or scan read
/// [`FileReadScope::rows`](crate::store::read::file_plan::FileReadScope::rows)'s,
/// cut to the cap.
async fn exact_row_chunks(
    scope: FileReadScope<'_>,
    read: ExactRead,
    batch_rows: usize,
) -> Result<RowChunkStream> {
    let ids = match read {
        ExactRead::Take(ids) => ids,
        read => return scope.rows(read).await?.chunks(batch_rows),
    };
    let file = Arc::clone(scope.file);
    let columns: Arc<[&'static str]> = Arc::from(scope.by_id_columns);
    // Each take reads the columns a window's filter left free and fills
    // the ones it pinned ([`FileFilter::pins`](crate::store::FileFilter::pins)).
    let pins = scope.pins.clone();
    let read_columns: Arc<[&'static str]> = Arc::from(pins.columns_to_read(&columns));
    Ok(stream::iter(id_windows(ids, batch_rows).enumerate())
        .then(move |(k, window)| {
            let (file, columns) = (Arc::clone(&file), Arc::clone(&columns));
            let (pins, read_columns) = (pins.clone(), Arc::clone(&read_columns));
            async move {
                // A take declines only an empty id list, and no
                // window is empty: a decline is a broken invariant.
                let rows = take_file_rows(&file, &read_columns, &window)
                    .await?
                    .ok_or_else(|| {
                        VortexRdfError::Vortex(vortex_error::vortex_err!(
                            "the take of id window {k} ({} ids from base row {}) declined",
                            window.len(),
                            window.first().copied().unwrap_or_default()
                        ))
                    })?;
                pins.fill_rows(rows, &columns)
            }
        })
        .boxed())
}

/// Each chunk of `chunks` cut into the pieces `cut` makes of it, in order,
/// each piece cut when it is pulled; a chunk's error carried as its item. The
/// one way a stream of chunks is re-cut: rows to a batch ([`rechunk`]), a
/// served file view's code columns to the ones asked for.
pub(in crate::store) fn cut_each<T, U, I>(
    chunks: impl Stream<Item = Result<T>> + Send + 'static,
    mut cut: impl FnMut(T) -> I + Send + 'static,
) -> BoxStream<'static, Result<U>>
where
    T: Send + 'static,
    U: Send + 'static,
    I: Iterator<Item = Result<U>> + Send + 'static,
{
    chunks
        .flat_map(move |chunk| match chunk {
            Ok(chunk) => stream::iter(cut(chunk)).left_stream(),
            Err(e) => stream::iter([Err(e)]).right_stream(),
        })
        .boxed()
}
