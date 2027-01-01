//! Read-side access to native store files: the open errors, and the scan
//! drivers that run a scan's splits inline or spawned and materialize a whole
//! reader, on any target. Opening a file at a path, mapped or read, is
//! `file`'s, behind `file-io`.

use std::future::Future;

use futures::StreamExt as _;
use vortex_array::ArrayRef;
use vortex_error::VortexResult;
use vortex_layout::scan::scan_builder::ScanBuilder;

use crate::error::{Result, VortexRdfError};
#[cfg(feature = "file-io")]
use crate::observe::observe;

/// The host's available parallelism, as Vortex reads it once for its own
/// scans; 1 where the target cannot answer (wasm): how many workers a scan's
/// per-split tasks can spread over, and the in-flight split count of
/// [`inline_splits`] and of the store's scan and serve split loops.
pub(crate) fn available_parallelism() -> usize {
    vortex::utils::parallelism::get_available_parallelism().unwrap_or(1)
}

/// Per-split futures (a scan's, or any other split loop's) driven inline:
/// polled on the calling task, a `buffered` window of the host's parallelism
/// in flight (so one split's I/O overlaps another's decode, with no runtime
/// handle), their results in split (row) order.
pub(crate) fn inline_splits<F, T>(tasks: Vec<F>) -> impl futures::Stream<Item = T> + Unpin
where
    F: Future<Output = T>,
{
    futures::stream::iter(tasks).buffered(available_parallelism())
}

/// The chunks of a stream of per-split results, in stream order, the splits
/// that keep no rows left out.
fn kept<S>(results: S) -> impl futures::Stream<Item = VortexResult<ArrayRef>>
where
    S: futures::Stream<Item = VortexResult<Option<ArrayRef>>>,
{
    use futures::TryStreamExt as _;
    results.try_filter_map(|chunk| futures::future::ready(Ok(chunk)))
}

/// A scan's per-split futures driven inline ([`inline_splits`]) and their
/// chunks read into one array of `dtype` in split (row) order by Vortex's
/// [`read_all`](vortex_array::stream::ArrayStreamExt::read_all): the one
/// chunk itself, or a chunked array of the chunks, empty for none.
pub(crate) async fn collect_scan<F>(
    dtype: vortex_array::dtype::DType,
    tasks: Vec<F>,
) -> Result<ArrayRef>
where
    F: Future<Output = VortexResult<Option<ArrayRef>>>,
{
    use vortex_array::stream::{ArrayStreamAdapter, ArrayStreamExt as _};
    Ok(ArrayStreamAdapter::new(dtype, kept(inline_splits(tasks)))
        .read_all()
        .await?)
}

/// `scan` planned and run to completion inline ([`collect_scan`]) into one
/// array.
pub(crate) async fn collect_whole_scan(scan: ScanBuilder<ArrayRef>) -> Result<ArrayRef> {
    let dtype = scan.dtype()?;
    collect_scan(dtype, scan.build()?).await
}

/// Per-split futures (a scan's, or any other split loop's) each spawned onto
/// the session's runtime as the stream is polled, `window` of them in flight,
/// their results in split order as [`inline_splits`] yields them. Dropping
/// the stream aborts the spawned splits it still holds. Spawning needs a
/// tokio runtime on the polling thread: [`ScanDriver`] picks this driver
/// only where there is one.
///
/// [`ScanDriver`]: crate::store::scan::file_scans::ScanDriver
#[cfg(feature = "file-io")]
pub(crate) fn spawned_splits<F, T>(
    tasks: Vec<F>,
    window: usize,
) -> impl futures::Stream<Item = T> + Unpin + Send + 'static
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    use vortex_io::session::RuntimeSessionExt as _;

    let handle = crate::session::VORTEX_SESSION.handle();
    futures::stream::iter(tasks)
        .map(move |task| {
            observe!(SplitSpawned);
            handle.spawn(task)
        })
        .buffered(window)
}

/// Per-split futures driven in split order as the stream is polled, their
/// results in that order, for a reader that may stop at its first results:
/// one at a time on the calling task until `hand_over` accepts a result, and
/// from then on spawned as [`spawned_splits`] spawns them, `window` in
/// flight, unless a single one is left, which no other could overlap. A
/// stream dropped at the result that hands over has so started no split past
/// it. Dropping it later aborts the spawned splits it still holds. Spawning
/// needs a tokio runtime on the polling thread.
#[cfg(feature = "file-io")]
pub(crate) fn inline_then_spawned_splits<F, T>(
    tasks: Vec<F>,
    window: usize,
    hand_over: impl Fn(&T) -> bool + Send + 'static,
) -> futures::stream::BoxStream<'static, T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    /// The splits a stream has left.
    enum Left<F, H, T> {
        /// To run on the calling task, until a result hands over.
        Inline(std::vec::IntoIter<F>, H),
        /// Handed over: the results of the spawned ones.
        Spawned(futures::stream::BoxStream<'static, T>),
    }

    let left = Left::Inline(tasks.into_iter(), hand_over);
    futures::stream::unfold(left, move |left| async move {
        match left {
            Left::Inline(mut tasks, hand_over) => {
                let result = tasks.next()?.await;
                let left = if tasks.len() > 1 && hand_over(&result) {
                    Left::Spawned(spawned_splits(tasks.collect(), window).boxed())
                } else {
                    Left::Inline(tasks, hand_over)
                };
                Some((result, left))
            }
            Left::Spawned(mut results) => {
                let result = results.next().await?;
                Some((result, Left::Spawned(results)))
            }
        }
    })
    .fuse()
    .boxed()
}

/// Per-split futures driven in split order as the stream is polled, their
/// results in that order: `first` of them in flight at the start, and twice
/// as many each time the stream is polled for another result, up to `most`,
/// each spawned onto the session's runtime where `spawn` says so, as
/// [`spawned_splits`] spawns them, else polled on the calling task. A fold
/// that stops at its first results so reads little past them, and one that
/// runs on soon keeps `most` in flight. A future is taken from `tasks` only
/// as room opens for it, so an iterator that builds each as it is taken
/// builds none past the ones the stream reached. Dropping the stream aborts
/// the spawned splits it still holds. Spawning needs a tokio runtime on the
/// polling thread.
#[cfg(feature = "file-io")]
pub(crate) fn ramped_splits<I, F, T>(
    tasks: I,
    spawn: bool,
    first: usize,
    most: usize,
) -> futures::stream::BoxStream<'static, T>
where
    I: IntoIterator<Item = F>,
    I::IntoIter: Send + 'static,
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    use futures::FutureExt as _;
    use futures::stream::FuturesOrdered;
    use vortex_io::session::RuntimeSessionExt as _;

    let handle = spawn.then(|| crate::session::VORTEX_SESSION.handle());
    let launch = move |task: F| match &handle {
        Some(handle) => {
            observe!(SplitSpawned);
            handle.spawn(task).boxed()
        }
        None => task.boxed(),
    };
    // No split in flight would end the stream before its splits.
    let first = first.max(1);
    let most = most.max(first);
    let state = (tasks.into_iter(), FuturesOrdered::new(), first, launch);
    futures::stream::unfold(
        state,
        move |(mut queued, mut running, in_flight, launch)| async move {
            let room = in_flight.saturating_sub(running.len());
            running.extend(queued.by_ref().take(room).map(&launch));
            let result = running.next().await?;
            let in_flight = in_flight.saturating_mul(2).min(most);
            Some((result, (queued, running, in_flight, launch)))
        },
    )
    .boxed()
}

/// [`collect_scan`] with each split future spawned onto the session's runtime
/// ([`spawned_splits`]), `window` of them in flight. The chunks come back in
/// split order, as the inline driver returns them. Needs a tokio runtime on
/// the polling thread, as [`spawned_splits`] does.
#[cfg(feature = "file-io")]
pub(crate) async fn collect_scan_spawned<F>(
    dtype: vortex_array::dtype::DType,
    tasks: Vec<F>,
    window: usize,
) -> Result<ArrayRef>
where
    F: Future<Output = VortexResult<Option<ArrayRef>>> + Send + 'static,
{
    use vortex_array::stream::{ArrayStreamAdapter, ArrayStreamExt as _};
    Ok(
        ArrayStreamAdapter::new(dtype, kept(spawned_splits(tasks, window)))
            .read_all()
            .await?,
    )
}

/// Materialize a whole layout reader (a file's root, or one of the store
/// root's auxiliary children) by driving its scan's per-split futures inline.
/// It needs no runtime handle, which is what lets a buffer-backed file (whose
/// segment reads resolve synchronously) be read on wasm.
pub(crate) async fn scan_all_reader(reader: vortex_layout::LayoutReaderRef) -> Result<ArrayRef> {
    collect_whole_scan(reader_scan(reader)).await
}

/// [`scan_all_reader`] completed on its first poll, for a reader that must sit
/// over a buffer-backed segment source: its segment reads resolve
/// synchronously, the invariant every handle-free `from_bytes` open relies on.
/// No other thread may read through it meanwhile: a read the two share is
/// pending for one of them while the other polls it.
pub(crate) fn scan_all_reader_sync(reader: vortex_layout::LayoutReaderRef) -> Result<ArrayRef> {
    use futures::FutureExt as _;
    scan_all_reader(reader).now_or_never().unwrap_or_else(|| {
        unreachable!(
            "a synchronous scan only ever reads a buffer-backed segment source, whose reads \
             resolve without pending"
        )
    })
}

/// [`scan_all_reader`] before assembly: the reader's scan chunks in split
/// (row) order, each in its stored encoding.
pub(crate) async fn scan_reader_chunks(
    reader: vortex_layout::LayoutReaderRef,
) -> Result<Vec<ArrayRef>> {
    use futures::TryStreamExt as _;
    Ok(kept(inline_splits(reader_scan(reader).build()?))
        .try_collect()
        .await?)
}

/// [`scan_reader_chunks`] split where the reader's layout splits alone
/// (`SplitBy::Layout`): a flat layout's rows come back as the one array it
/// holds, where the default split cuts more than 100,000 rows into slices.
pub(crate) async fn scan_reader_layout_chunks(
    reader: vortex_layout::LayoutReaderRef,
) -> Result<Vec<ArrayRef>> {
    use futures::TryStreamExt as _;
    use vortex_layout::scan::split_by::SplitBy;
    let scan = reader_scan(reader).with_split_by(SplitBy::Layout);
    Ok(kept(inline_splits(scan.build()?)).try_collect().await?)
}

/// [`scan_reader_layout_chunks`] of the one column `field` of the struct
/// `reader` reads: the column's rows split where its own layout splits,
/// whatever the chunks of the columns beside it, so each of its leaves comes
/// back as the one array it holds.
pub(crate) async fn scan_reader_field_chunks(
    reader: vortex_layout::LayoutReaderRef,
    field: &str,
) -> Result<Vec<ArrayRef>> {
    use futures::TryStreamExt as _;
    use vortex_expr::{get_item, root};
    use vortex_layout::scan::split_by::SplitBy;
    let column = get_item(field, root()).bind(reader.dtype())?;
    let scan = reader_scan(reader)
        .with_projection(column)
        .with_split_by(SplitBy::Layout);
    Ok(kept(inline_splits(scan.build()?)).try_collect().await?)
}

/// A scan of every row and column of `reader`, on the crate's session.
fn reader_scan(reader: vortex_layout::LayoutReaderRef) -> ScanBuilder<ArrayRef> {
    ScanBuilder::new(crate::session::VORTEX_SESSION.clone(), reader)
}

/// The error for a file whose root is not the native store layout: the layout
/// it expected and the one it found.
pub(crate) fn unsupported_file_error(file: &vortex_file::VortexFile) -> VortexRdfError {
    VortexRdfError::Deserialization(format!(
        "not a vortex-rdf store file: expected the {} root layout, found {}",
        super::container::STORE_LAYOUT_ID,
        file.footer().layout().encoding_id()
    ))
}

/// `bytes` opened as a Vortex file, a failure naming a newer vortex-rdf when
/// one wrote them ([`open_failure`]): how a store's bytes are opened, whether
/// handed over or mapped from a file.
pub(crate) fn open_store_buffer(
    bytes: vortex_buffer::ByteBuffer,
) -> Result<vortex_file::VortexFile> {
    use vortex_file::OpenOptionsSessionExt as _;

    crate::session::VORTEX_SESSION
        .open_options()
        .open_buffer(bytes.clone())
        .map_err(|error| open_failure(error, super::container::newer_root_id(&bytes)))
}

/// The error for a file Vortex could not open: the one that says a newer
/// vortex-rdf wrote it when `newer_root` names its root layout
/// ([`newer_root_id`](super::container::newer_root_id)), Vortex's own
/// otherwise.
pub(crate) fn open_failure(
    error: vortex_error::VortexError,
    newer_root: Option<String>,
) -> VortexRdfError {
    match newer_root {
        Some(id) => VortexRdfError::Deserialization(format!(
            "this store was written by a newer vortex-rdf (root layout {id}), which this \
             version cannot read; open it with a newer version of vortex-rdf"
        )),
        None => VortexRdfError::Vortex(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::{Event, Recorder};
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::{IntoArray as _, VortexSessionExecute as _};

    /// A whole scan of no split is an empty array of the scan's dtype, one of a
    /// single split is that split's array itself (callers rely on the unwrap),
    /// and splits that keep no rows are left out.
    #[tokio::test]
    async fn whole_scans_unwrap_one_chunk_and_type_an_empty_one() {
        use futures::future::{Ready, ready};

        let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
        let none: Vec<Ready<VortexResult<Option<ArrayRef>>>> = Vec::new();
        let empty = collect_scan(dtype.clone(), none).await.unwrap();
        assert_eq!((empty.len(), empty.dtype()), (0, &dtype), "an empty scan");
        let chunk = PrimitiveArray::from_iter([7u64, 8]).into_array();
        let one = collect_scan(
            dtype.clone(),
            vec![ready(Ok(None)), ready(Ok(Some(chunk.clone())))],
        )
        .await
        .unwrap();
        assert_eq!(one.addr(), chunk.addr(), "one chunk comes back as it is");
        let two = collect_scan(
            dtype,
            vec![
                ready(Ok(Some(chunk.clone()))),
                ready(Ok(None)),
                ready(Ok(Some(chunk.clone()))),
            ],
        )
        .await
        .unwrap();
        assert_eq!(two.len(), 4, "two chunks, the empty split left out");
        assert!(two.is::<vortex_array::arrays::Chunked>());
    }

    /// The spawned collector returns the chunks in split order when the splits
    /// finish in reverse: split `i` yields to the scheduler `splits - 1 - i`
    /// times, then answers, so on this single-threaded runtime the last split
    /// finishes first.
    #[tokio::test]
    async fn spawned_scan_collects_in_split_order_whatever_the_finishing_order() {
        let splits = 6u64;
        let tasks: Vec<_> = (0..splits)
            .map(|i| async move {
                for _ in 0..splits - 1 - i {
                    tokio::task::yield_now().await;
                }
                Ok::<_, vortex_error::VortexError>(Some(
                    PrimitiveArray::from_iter([i]).into_array(),
                ))
            })
            .collect();
        let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
        let mut spawned = Recorder::start();
        let array = collect_scan_spawned(dtype, tasks, splits as usize)
            .await
            .unwrap();
        assert_eq!(
            spawned.take_count(&Event::SplitSpawned),
            splits as usize,
            "every split ran spawned, none inline"
        );

        let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
        let values = array.execute::<PrimitiveArray>(&mut ctx).unwrap();
        assert_eq!(values.as_slice::<u64>(), (0..splits).collect::<Vec<_>>());
    }

    /// A failing split fails the scan: its error comes out of the spawned
    /// collector.
    #[tokio::test]
    async fn spawned_scan_propagates_a_split_error() {
        let splits = 4u64;
        let tasks: Vec<_> = (0..splits)
            .map(|i| async move {
                if i == 2 {
                    return Err(vortex_error::vortex_err!("split {i} failed"));
                }
                Ok::<_, vortex_error::VortexError>(Some(
                    PrimitiveArray::from_iter([i]).into_array(),
                ))
            })
            .collect();
        let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
        let mut spawned = Recorder::start();
        let error = collect_scan_spawned(dtype, tasks, splits as usize)
            .await
            .expect_err("the failing split fails the scan");
        assert!(error.to_string().contains("split 2 failed"), "{error}");
        assert_eq!(
            spawned.take_count(&Event::SplitSpawned),
            splits as usize,
            "every split ran spawned, none inline"
        );
    }

    /// A panicking split panics the awaiting scan, as it would inline.
    #[tokio::test]
    async fn spawned_scan_re_raises_a_split_panic() {
        use futures::FutureExt as _;

        let splits = 4u64;
        let tasks: Vec<_> = (0..splits)
            .map(|i| async move {
                if i == 2 {
                    panic!("split 2 panicked");
                }
                Ok::<_, vortex_error::VortexError>(Some(
                    PrimitiveArray::from_iter([i]).into_array(),
                ))
            })
            .collect();
        let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
        let mut spawned = Recorder::start();
        let outcome =
            std::panic::AssertUnwindSafe(collect_scan_spawned(dtype, tasks, splits as usize))
                .catch_unwind()
                .await;

        let payload = outcome.expect_err("the panic reaches the awaiting scan");
        let message = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or_default();
        assert!(message.contains("split 2 panicked"), "{message}");
        assert_eq!(
            spawned.take_count(&Event::SplitSpawned),
            splits as usize,
            "every split ran spawned, none inline"
        );
    }

    /// Dropping the scan aborts the splits it spawned: a split that never
    /// finishes is dropped with its task, not left running.
    #[tokio::test]
    async fn dropping_the_spawned_scan_cancels_its_splits() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        /// Counts the split futures that are dropped.
        struct Dropped(Arc<AtomicUsize>);

        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let splits = 4usize;
        let started = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let tasks: Vec<_> = (0..splits)
            .map(|_| {
                let (started, guard) = (started.clone(), Dropped(dropped.clone()));
                async move {
                    let _guard = guard;
                    started.fetch_add(1, Ordering::SeqCst);
                    std::future::pending::<()>().await;
                    Ok::<Option<ArrayRef>, vortex_error::VortexError>(None)
                }
            })
            .collect();
        let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
        let mut spawned = Recorder::start();

        tokio::time::timeout(
            std::time::Duration::from_millis(200),
            collect_scan_spawned(dtype, tasks, splits),
        )
        .await
        .expect_err("a scan of splits that never finish is still running when it is dropped");

        assert_eq!(
            started.load(Ordering::SeqCst),
            splits,
            "the splits were running"
        );
        assert_eq!(spawned.take_count(&Event::SplitSpawned), splits);
        for _ in 0..100 {
            if dropped.load(Ordering::SeqCst) == splits {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            splits,
            "the dropped scan left its splits running"
        );
    }

    /// A split that waits `waits` times and then answers `i`.
    async fn split(i: u64, waits: usize) -> u64 {
        for _ in 0..waits {
            tokio::task::yield_now().await;
        }
        i
    }

    /// Splits that never wait run on the calling task up to the result that
    /// hands over, itself included, and every one after it is spawned, those
    /// the stream held by then too; the results keep split order.
    #[tokio::test]
    async fn splits_are_spawned_from_the_hand_over_on() {
        let mut rec = Recorder::start();
        let tasks = (0..8).map(|i| split(i, 0)).collect();
        let mut results = inline_then_spawned_splits(tasks, 4, |&i| i == 2);
        for want in 0..3 {
            assert_eq!(results.next().await, Some(want));
        }
        assert_eq!(rec.take_count(&Event::SplitSpawned), 0, "up to it");
        let rest: Vec<u64> = results.collect().await;
        assert_eq!(rest, [3, 4, 5, 6, 7]);
        assert_eq!(rec.take_count(&Event::SplitSpawned), 5, "after it");

        let tasks = (0..8).map(|i| split(i, 0)).collect();
        let all: Vec<u64> = inline_then_spawned_splits(tasks, 4, |_| false)
            .collect()
            .await;
        assert_eq!(all, (0..8).collect::<Vec<_>>());
        assert_eq!(rec.take_count(&Event::SplitSpawned), 0, "no hand-over");
    }

    /// One split left at the hand-over runs on the calling task too: there is
    /// no other for it to overlap.
    #[tokio::test]
    async fn a_last_split_is_not_spawned() {
        let mut rec = Recorder::start();
        for (splits, spawned) in [(2, 0), (3, 2)] {
            let tasks = (0..splits).map(|i| split(i, 0)).collect();
            let results = inline_then_spawned_splits(tasks, 4, |_| true);
            let all: Vec<u64> = results.collect().await;
            assert_eq!(all, (0..splits).collect::<Vec<_>>());
            assert_eq!(
                rec.take_count(&Event::SplitSpawned),
                spawned,
                "{splits} splits, handed over at the first"
            );
        }
    }

    /// A stream polled past its end answers its end again, handed over or
    /// not.
    #[tokio::test]
    async fn a_stream_read_past_its_end_stays_ended() {
        for handed_over in [false, true] {
            let tasks = (0..3).map(|i| split(i, 0)).collect();
            let mut results = inline_then_spawned_splits(tasks, 4, move |_| handed_over);
            while results.next().await.is_some() {}
            assert_eq!(results.next().await, None, "handed over: {handed_over}");
        }
    }

    /// After the hand-over the stream keeps `window` splits spawned: each
    /// result taken makes room for one more, which is spawned at once, not
    /// when the results already at hand are used up.
    #[tokio::test]
    async fn a_handed_over_stream_keeps_its_window_spawned() {
        let mut rec = Recorder::start();
        let tasks = (0..8).map(|i| split(i, 0)).collect();
        let mut results = inline_then_spawned_splits(tasks, 4, |_| true);
        for (want, spawned) in [0, 4, 1, 1, 1, 0, 0, 0].into_iter().enumerate() {
            assert_eq!(results.next().await, Some(want as u64));
            assert_eq!(
                rec.take_count(&Event::SplitSpawned),
                spawned,
                "at result {want}"
            );
        }
        assert_eq!(results.next().await, None);
    }

    /// No split starts on the calling task before the one ahead of it has
    /// answered, waiting splits included: a stream dropped at the result that
    /// hands over has started none past it.
    #[tokio::test]
    async fn splits_before_the_hand_over_run_one_at_a_time() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};

        let started = Arc::new(AtomicU64::new(0));
        let tasks: Vec<_> = (0..8)
            .map(|i| {
                let started = Arc::clone(&started);
                async move {
                    started.fetch_add(1, Ordering::Relaxed);
                    split(i, 1).await
                }
            })
            .collect();
        let mut results = inline_then_spawned_splits(tasks, 4, |&i| i == 2);
        for want in 0..3 {
            assert_eq!(results.next().await, Some(want));
            assert_eq!(started.load(Ordering::Relaxed), want + 1);
        }
    }

    /// Dropping the stream after the hand-over aborts the splits it spawned,
    /// and drops those it never reached.
    #[tokio::test]
    async fn dropping_a_handed_over_stream_cancels_its_splits() {
        let held = std::sync::Arc::new(());
        let tasks: Vec<_> = (0..8)
            .map(|i| {
                let held = std::sync::Arc::clone(&held);
                async move {
                    let _held = held;
                    if i > 0 {
                        std::future::pending::<()>().await;
                    }
                }
            })
            .collect();
        let mut rec = Recorder::start();
        let mut results = inline_then_spawned_splits(tasks, 4, |_| true);
        results.next().await.expect("the first split answers");
        tokio::time::timeout(std::time::Duration::from_millis(50), results.next())
            .await
            .expect_err("the second split never answers");
        assert_eq!(rec.take_count(&Event::SplitSpawned), 4);
        drop(results);
        for _ in 0..100 {
            if std::sync::Arc::strong_count(&held) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(std::sync::Arc::strong_count(&held), 1, "splits left");
    }

    /// A panic of a split spawned after the hand-over reaches the task that
    /// polls the stream.
    #[tokio::test]
    async fn a_handed_over_split_re_raises_its_panic() {
        use futures::FutureExt as _;

        let tasks = (0..4)
            .map(|i| async move {
                assert!(i != 2, "split 2 panicked");
                i
            })
            .collect();
        let rec = Recorder::start();
        let all = inline_then_spawned_splits(tasks, 4, |_| true).collect::<Vec<u64>>();
        std::panic::AssertUnwindSafe(all)
            .catch_unwind()
            .await
            .expect_err("the panic reaches the stream's reader");
        assert!(rec.count(&Event::SplitSpawned) > 0, "it ran spawned");
    }
}
