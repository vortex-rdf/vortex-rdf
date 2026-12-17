//! A batch of probes run on the bindings' runtime, each probe a task of its
//! own, through an ordered window of at most `lookahead` of them: answered
//! whole in one pull ([`Batch::collect`]), or one answer per pull
//! ([`Batch::spawn`]), a driver task keeping the window full between pulls.
//! Either way the answers come back in input order, with or without a
//! cancel token. A binding's batch calls default `lookahead` to
//! [`default_lookahead`](crate::default_lookahead).

use std::future::Future;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

use crate::Result;
use futures::stream::{self, BoxStream, Stream, StreamExt, TryStreamExt};
use tokio::runtime::{Handle, Runtime};
use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinHandle};

use super::cancel::{Token, joined, pull, pull_next};

/// A spawned task's handle, which aborts the task when dropped before the
/// task has finished.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> Future for AbortOnDrop<T> {
    type Output = std::result::Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

/// A spawned probe's outcome as it joins: its answer, or how its task
/// failed.
type Joined<T> = std::result::Result<Result<T>, JoinError>;

/// The window a batch reads: `task` of each probe, with `shared` cloned into
/// it, spawned on `handle` as a task of its own once the window reaches it,
/// at most `lookahead` (at least one) of them spawned and not yet taken, and
/// their outcomes taken in input order. So the probes spread over the
/// runtime's workers (an in-memory match is CPU work; a file-backed one
/// overlaps its reads). Dropping the window aborts the probes in it and
/// spawns none of the rest.
fn window<S, P, F, Fut, T>(
    handle: Handle,
    shared: &S,
    probes: Vec<P>,
    lookahead: usize,
    task: F,
) -> impl Stream<Item = Joined<T>> + Send + 'static
where
    S: Clone + Send + 'static,
    P: Send + 'static,
    F: Fn(S, P) -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let shared = shared.clone();
    stream::iter(probes)
        .map(move |probe| AbortOnDrop(handle.spawn(task(shared.clone(), probe))))
        .buffered(lookahead.max(1))
}

/// The answers of a batch of probes, pulled in input order. A driver task,
/// spawned with the batch, takes the outcomes off the batch's window and
/// forwards each, in input order, into a channel of `lookahead` answers:
/// the window refills as soon as a probe answers, whether or not anyone is
/// pulling, until the channel is full. So at most 2 × `lookahead` probes are
/// running or answered but not yet pulled: the channel's, the one in the
/// driver's hand, and the window's, which lacks that one while the driver
/// waits to hand it over. The driver forwards a failure and stops,
/// dropping the window. Dropping the batch, or cancelling a pull's token,
/// closes the channel and aborts the driver, which drops the window and
/// aborts the probes in it at once.
pub struct Batch<T> {
    /// The answers the driver forwards, in input order; `None` once the
    /// batch is over.
    answers: Option<BoxStream<'static, Joined<T>>>,
    /// The driver; dropping it aborts the driver, dropping its window.
    driver: Option<AbortOnDrop<()>>,
}

impl<T: Send + 'static> Batch<T> {
    /// A batch running `task` on `runtime` for each probe, with `shared`
    /// cloned into every task and at most `lookahead` probes (at least one)
    /// in flight. The driver starts at once, spawning the first window.
    pub fn spawn<S, P, F, Fut>(
        runtime: &Runtime,
        shared: &S,
        probes: Vec<P>,
        lookahead: usize,
        task: F,
    ) -> Self
    where
        S: Clone + Send + 'static,
        P: Send + 'static,
        F: Fn(S, P) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        // A batch never holds more answers than probes, and an empty one
        // still needs a channel.
        let (sender, mut receiver) = mpsc::channel(lookahead.min(probes.len()).max(1));
        let window = window(runtime.handle().clone(), shared, probes, lookahead, task);
        let driver = runtime.spawn(async move {
            let mut window = pin!(window);
            loop {
                let joined = tokio::select! {
                    biased;
                    () = sender.closed() => break,
                    joined = window.next() => match joined {
                        Some(joined) => joined,
                        None => break,
                    },
                };
                let failed = !matches!(joined, Ok(Ok(_)));
                if sender.send(joined).await.is_err() || failed {
                    break;
                }
            }
        });
        Batch {
            answers: Some(stream::poll_fn(move |cx| receiver.poll_recv(cx)).boxed()),
            driver: Some(AbortOnDrop(driver)),
        }
    }

    /// Every answer of `task` over `probes`, in input order, or the error of
    /// the first probe in input order that fails: the probes run as
    /// [`spawn`](Self::spawn) runs them, at most `lookahead` (at least one)
    /// at a time, while the calling thread waits for the whole batch on
    /// `runtime` in one pull with `token`, with no driver: the window refills
    /// as the pull takes each answer. A failure or a cancel drops the window,
    /// aborting the probes in it, and spawns none of the rest; a probe that
    /// panics re-raises its panic on the calling thread, as it would from a
    /// single call.
    pub fn collect<S, P, F, Fut>(
        runtime: &Runtime,
        token: Option<&Token>,
        shared: &S,
        probes: Vec<P>,
        lookahead: usize,
        task: F,
    ) -> Result<Vec<T>>
    where
        S: Clone + Send + 'static,
        P: Send + 'static,
        F: Fn(S, P) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let window = window(runtime.handle().clone(), shared, probes, lookahead, task);
        pull(runtime, token, window.map(joined).try_collect())
    }

    /// The next answer in input order, blocking the calling thread on
    /// `runtime` until it is in, pulled as [`pull_next`] pulls with `token`;
    /// `None` after the last. An error ends the batch: the driver has
    /// stopped at it, the channel is dropped, and every later call answers
    /// `None`. A cancelled pull
    /// ([`VortexRdfError::Cancelled`](crate::VortexRdfError::Cancelled)) ends
    /// it the same way, the channel dropped with the pull. A probe that
    /// panics ends the batch, then re-raises its panic, as it would from a
    /// single call.
    pub fn next(&mut self, runtime: &Runtime, token: Option<&Token>) -> Result<Option<T>> {
        let next = pull_next(runtime, token, &mut self.answers);
        if let Ok(Some(Ok(Ok(value)))) = next {
            return Ok(Some(value));
        }
        // The batch is over: dropping the channel and the driver aborts the
        // probes still in flight.
        self.answers = None;
        self.driver = None;
        next?.map(joined).transpose()
    }
}
