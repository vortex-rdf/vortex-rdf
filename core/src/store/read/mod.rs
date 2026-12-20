//! Reading a view out: counts, rows, row ids, code columns, decoded quads, chunk
//! streams, and the metadata that describes a view before it is read.

pub(crate) mod chunks;
pub(crate) mod count;
#[cfg(feature = "file-io")]
pub(crate) mod file_plan;
pub(crate) mod metadata;
pub(crate) mod quads;
pub(crate) mod row_ids;
pub(crate) mod rows;
pub(crate) mod served;
pub(crate) mod window_cursor;

use std::future::Future;
use std::task::{Poll, ready};

use futures::stream::{self, BoxStream, Stream, StreamExt};

use crate::error::{Result, VortexRdfError};

/// `chunks`, ending at its first error, which is its last item: the stream
/// it reads is dropped there, or at its end, and every later poll answers
/// `None`. Every chunk stream core hands out is built through it, so a
/// consumer that pulls again after a failed chunk stops rather than reading
/// past it, and none needs to drop a stream itself.
pub(crate) fn ending_at_error<'a, T: Send + 'a>(
    chunks: BoxStream<'a, Result<T>>,
) -> BoxStream<'a, Result<T>> {
    let mut chunks = Some(chunks);
    stream::poll_fn(move |cx| {
        let Some(source) = chunks.as_mut() else {
            return Poll::Ready(None);
        };
        let item = ready!(source.poll_next_unpin(cx));
        if !matches!(item, Some(Ok(_))) {
            chunks = None;
        }
        Poll::Ready(item)
    })
    .boxed()
}

/// A stream that builds its source on the first poll, so the view's read runs
/// then and not when the stream is requested; a failed build yields `on_err`
/// of its error as the stream's one item.
fn deferred<'a, S, I>(
    build: impl Future<Output = Result<S>> + Send + 'a,
    on_err: fn(VortexRdfError) -> I,
) -> BoxStream<'a, I>
where
    S: Stream<Item = I> + Send + 'a,
    I: Send + 'a,
{
    stream::once(build)
        .flat_map(move |built| match built {
            Ok(items) => items.left_stream(),
            Err(e) => stream::iter([on_err(e)]).right_stream(),
        })
        .boxed()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::stream::{self, StreamExt};

    use super::ending_at_error;
    use crate::error::VortexRdfError;

    /// A chunk stream ends at its first error without reading past it, and
    /// answers `None` when polled after its end, even over a source that may
    /// not be polled then.
    #[tokio::test]
    async fn a_chunk_stream_ends_at_its_first_error() {
        let read = Arc::new(AtomicUsize::new(0));
        let items = [
            Ok(1),
            Err(VortexRdfError::InvalidOperation("a failed chunk".into())),
            Ok(2),
        ];
        let counted = stream::iter(items).inspect({
            let read = Arc::clone(&read);
            move |_| {
                read.fetch_add(1, Ordering::SeqCst);
            }
        });
        let mut chunks = ending_at_error(counted.boxed());
        assert!(matches!(chunks.next().await, Some(Ok(1))));
        assert!(matches!(chunks.next().await, Some(Err(_))));
        assert!(chunks.next().await.is_none());
        assert!(chunks.next().await.is_none());
        assert_eq!(
            read.load(Ordering::SeqCst),
            2,
            "a chunk read past the error"
        );

        // `unfold` panics when polled after its end.
        let once = stream::unfold(
            false,
            |done| async move { (!done).then_some((Ok(7), true)) },
        );
        let mut chunks = ending_at_error(once.boxed());
        assert!(matches!(chunks.next().await, Some(Ok(7))));
        assert!(chunks.next().await.is_none());
        assert!(chunks.next().await.is_none());
    }
}
