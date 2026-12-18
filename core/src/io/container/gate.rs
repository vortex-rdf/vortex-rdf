//! The root gate: how many quad chunks a build's write lets out ahead of the
//! quad table's column pipelines.
//!
//! Vortex's writer computes each chunk's file statistics before the chunk
//! reaches the quad table's strategy, one chunk a core at once
//! (`accumulate_stats`, vortex-layout 0.97), so on a machine of many cores it
//! would pull as many chunks off the build's merge while the column pipelines
//! are still busy. A gated stream ([`gate`]) polls the build's chunks only
//! while fewer than its permits are out; the quad table's strategy returns a
//! permit for each chunk it takes ([`RootReleases::releasing`]).

use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use futures::{Stream, StreamExt as _};
use vortex_array::ArrayRef;
use vortex_error::VortexResult;
use vortex_layout::segments::SegmentSinkRef;
use vortex_layout::sequence::{
    SendableSequentialStream, SequencePointer, SequentialStream as _, SequentialStreamAdapter,
    SequentialStreamExt as _,
};
use vortex_layout::{LayoutRef, LayoutStrategy, LayoutWriterContext};
use vortex_session::VortexSession;

use crate::observe::observe;
use crate::store::builders::ChunkStream;

/// Root chunks a build's write holds between the gate and the quad table's
/// strategy: let out, not taken yet.
pub(crate) const ROOT_CHUNKS_AHEAD: usize = 2;

/// A gate's chunks out (let out, their permits not back yet), and the poll
/// waiting for a permit.
#[derive(Default)]
struct Permits {
    out: usize,
    waiting: Option<Waker>,
}

/// The handle a gate's permits come back through: one
/// [`release`](Self::release) a chunk the quad table's strategy takes.
/// Clones share their gate.
#[derive(Clone)]
pub(crate) struct RootReleases(Arc<Mutex<Permits>>);

impl RootReleases {
    fn permits(&self) -> MutexGuard<'_, Permits> {
        // A poisoned count is still the count.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Return one chunk's permit to the gate, waking its stream if it waits
    /// for one.
    pub(crate) fn release(&self) {
        let waiting = {
            let mut permits = self.permits();
            debug_assert!(permits.out > 0, "a permit released twice");
            permits.out = permits.out.saturating_sub(1);
            permits.waiting.take()
        };
        if let Some(waker) = waiting {
            waker.wake();
        }
    }

    /// `strategy`, returning a permit for each chunk it takes from its input.
    pub(crate) fn releasing(self, strategy: Arc<dyn LayoutStrategy>) -> Arc<dyn LayoutStrategy> {
        Arc::new(Releasing {
            strategy,
            releases: self,
        })
    }
}

/// `chunks` behind a gate of `permits`: the gated stream polls `chunks` only
/// while fewer than `permits` of the chunks it let out are unreleased. Only
/// a chunk the quad table's strategy takes holds a permit: an empty chunk,
/// which the writer drops before it, and an error, which ends the write, go
/// through without one.
pub(crate) fn gate(chunks: ChunkStream, permits: usize) -> (ChunkStream, RootReleases) {
    assert!(permits > 0, "a gate of no permits lets nothing through");
    let releases = RootReleases(Arc::default());
    let gated = Gated {
        chunks,
        permits,
        releases: releases.clone(),
    };
    (gated.boxed(), releases)
}

/// The stream [`gate`] makes.
struct Gated {
    chunks: ChunkStream,
    permits: usize,
    releases: RootReleases,
}

impl Stream for Gated {
    type Item = VortexResult<ArrayRef>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        {
            let mut permits = this.releases.permits();
            if permits.out >= this.permits {
                permits.waiting = Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
        let next = std::task::ready!(this.chunks.poll_next_unpin(cx));
        if let Some(Ok(chunk)) = &next
            && !chunk.is_empty()
        {
            let mut permits = this.releases.permits();
            permits.out += 1;
            observe!(RootChunkOut { out: permits.out });
        }
        Poll::Ready(next)
    }
}

/// A strategy returning a permit to its gate for each chunk it takes
/// ([`RootReleases::releasing`]).
struct Releasing {
    strategy: Arc<dyn LayoutStrategy>,
    releases: RootReleases,
}

#[async_trait::async_trait]
impl LayoutStrategy for Releasing {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let releases = self.releases.clone();
        let dtype = stream.dtype().clone();
        let taken = stream.inspect(move |chunk| {
            if chunk.is_ok() {
                releases.release();
            }
        });
        let stream = SequentialStreamAdapter::new(dtype, taken).sendable();
        self.strategy
            .write_stream(ctx, segment_sink, stream, eof, session)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use futures::StreamExt as _;
    use vortex_array::IntoArray as _;
    use vortex_buffer::Buffer;
    use vortex_error::vortex_err;
    use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;

    use super::*;

    /// A waker that counts its wakes.
    struct Wakes(AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A waker counting its wakes, and the count.
    fn counting_waker() -> (Waker, Arc<Wakes>) {
        let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
        (Waker::from(Arc::clone(&wakes)), wakes)
    }

    /// A chunk of `rows` rows of one `u64` column.
    fn chunk(rows: u64) -> vortex_array::ArrayRef {
        (0..rows).collect::<Buffer<u64>>().into_array()
    }

    /// `chunks`, counting in `pulled` the items the gate takes from them.
    fn counted(
        chunks: Vec<vortex_error::VortexResult<vortex_array::ArrayRef>>,
        pulled: &Arc<AtomicUsize>,
    ) -> ChunkStream {
        let pulled = Arc::clone(pulled);
        futures::stream::iter(chunks)
            .inspect(move |_| {
                pulled.fetch_add(1, Ordering::SeqCst);
            })
            .boxed()
    }

    /// Whether `poll` let a chunk through.
    fn passed(poll: Poll<Option<vortex_error::VortexResult<vortex_array::ArrayRef>>>) -> bool {
        matches!(poll, Poll::Ready(Some(Ok(_))))
    }

    /// A gate of two permits lets two chunks through, then holds the third
    /// back, without taking it from the build's stream, until a chunk's
    /// permit comes back; the release wakes the waiting poll, and all ten
    /// chunks pass, one release each.
    #[test]
    fn the_root_gate_lets_at_most_its_permits_through() {
        let pulled = Arc::new(AtomicUsize::new(0));
        let chunks = (0..10).map(|_| Ok(chunk(3))).collect();
        let (mut gated, releases) = gate(counted(chunks, &pulled), 2);
        let (waker, wakes) = counting_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(passed(gated.poll_next_unpin(&mut cx)));
        assert!(passed(gated.poll_next_unpin(&mut cx)));
        assert!(gated.poll_next_unpin(&mut cx).is_pending());
        assert_eq!(pulled.load(Ordering::SeqCst), 2, "the third stays unpulled");

        releases.release();
        assert_eq!(wakes.0.load(Ordering::SeqCst), 1, "the release wakes it");
        assert!(passed(gated.poll_next_unpin(&mut cx)));
        assert!(gated.poll_next_unpin(&mut cx).is_pending());

        let mut through = 3;
        loop {
            releases.clone().release();
            match gated.poll_next_unpin(&mut cx) {
                Poll::Ready(Some(Ok(_))) => through += 1,
                Poll::Ready(None) => break,
                other => panic!("chunk {through} held back: {other:?}"),
            }
        }
        assert_eq!(through, 10);
        assert_eq!(pulled.load(Ordering::SeqCst), 10);
    }

    /// An empty chunk, which the writer drops before the quad table, and an
    /// error take no permit: past them, a gate of one still lets a chunk
    /// through.
    #[test]
    fn an_empty_chunk_or_an_error_takes_no_permit() {
        let pulled = Arc::new(AtomicUsize::new(0));
        let chunks = vec![
            Ok(chunk(0)),
            Ok(chunk(2)),
            Err(vortex_err!("a failed merge")),
            Ok(chunk(0)),
            Ok(chunk(2)),
        ];
        let (mut gated, releases) = gate(counted(chunks, &pulled), 1);
        let (waker, _) = counting_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(matches!(gated.poll_next_unpin(&mut cx), Poll::Ready(Some(Ok(c))) if c.is_empty()));
        assert!(passed(gated.poll_next_unpin(&mut cx)));
        assert!(gated.poll_next_unpin(&mut cx).is_pending());
        releases.release();
        assert!(matches!(
            gated.poll_next_unpin(&mut cx),
            Poll::Ready(Some(Err(_)))
        ));
        assert!(matches!(gated.poll_next_unpin(&mut cx), Poll::Ready(Some(Ok(c))) if c.is_empty()));
        assert!(passed(gated.poll_next_unpin(&mut cx)));
        assert!(gated.poll_next_unpin(&mut cx).is_pending());
        assert_eq!(pulled.load(Ordering::SeqCst), 5);
    }

    /// A strategy behind [`RootReleases::releasing`] returns a permit for
    /// each chunk it takes, so a write through a gate of one takes every
    /// chunk without waiting: the store written gated is the store written
    /// ungated.
    #[tokio::test]
    async fn the_quad_tables_strategy_returns_a_permit_a_chunk() {
        let write = |chunks: ChunkStream, strategy: Arc<dyn LayoutStrategy>| async move {
            let mut bytes = Vec::new();
            crate::io::container::write_store(
                &crate::session::VORTEX_SESSION,
                &mut bytes,
                vortex_array::stream::ArrayStreamAdapter::new(chunk(0).dtype().clone(), chunks),
                strategy,
                false,
                Vec::new(),
            )
            .await
            .unwrap();
            bytes
        };
        let chunks = || futures::stream::iter((0..6).map(|i| Ok(chunk(i + 1)))).boxed();
        let leaves: Arc<dyn LayoutStrategy> =
            Arc::new(ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()));

        let (gated, releases) = gate(chunks(), 1);
        let got = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            write(gated, releases.releasing(Arc::clone(&leaves))),
        )
        .await
        .expect("the gated write takes every chunk");
        assert!(got == write(chunks(), leaves).await);
    }
}
