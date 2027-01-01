//! A batch of probes run on the bindings' runtime, each probe a task of its
//! own, through an ordered window of at most `lookahead` of them: answered
//! whole ([`Batch::collect`]), or one answer per pull ([`Batch::spawn`]), a
//! driver task keeping the window full between pulls. Either way the answers
//! come back in input order. A binding's batch calls default `lookahead` to
//! [`default_lookahead`](crate::default_lookahead).

use std::future::Future;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

use crate::Result;
use futures::stream::{self, Stream, StreamExt, TryStreamExt};
use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinHandle};

use super::{block_on, runtime};

/// A spawned task's handle, which aborts the task when dropped before the
/// task has finished. An abort only asks: a task that is running stops at its
/// next await, which can be after the drop has returned.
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

/// A joined task's output: its own, or its panic, re-raised here. A task
/// fails to join for no other reason, since only what would have joined it
/// aborts it.
fn joined<T>(joined: Joined<T>) -> Result<T> {
    joined.unwrap_or_else(|failed| std::panic::resume_unwind(failed.into_panic()))
}

/// The window a batch reads: `task` of each probe, with `shared` cloned into
/// it, spawned on the bindings' runtime as a task of its own once the window
/// reaches it, at most `lookahead` (at least one) of them spawned and not
/// yet taken, and their outcomes taken in input order. So the probes spread
/// over the runtime's workers (an in-memory match is CPU work; a file-backed
/// one overlaps its reads). Dropping the window aborts the probes in it and
/// spawns none of the rest.
fn window<S, P, F, Fut, T>(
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
        .map(move |probe| AbortOnDrop(runtime().spawn(task(shared.clone(), probe))))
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
/// dropping the window. Dropping the batch aborts the driver, which drops
/// the window and so aborts the probes in it.
pub struct Batch<T> {
    /// The outcomes the driver forwards, in input order.
    outcomes: mpsc::Receiver<Joined<T>>,
    /// Aborts the driver when the batch is dropped.
    _driver: AbortOnDrop<()>,
}

impl<T: Send + 'static> Batch<T> {
    /// A batch running `task` for each probe, with `shared` cloned into every
    /// task and at most `lookahead` probes (at least one) in flight. The
    /// driver starts at once, spawning the first window.
    pub fn spawn<S, P, F, Fut>(shared: &S, probes: Vec<P>, lookahead: usize, task: F) -> Self
    where
        S: Clone + Send + 'static,
        P: Send + 'static,
        F: Fn(S, P) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        // A batch never holds more answers than probes, and an empty one
        // still needs a channel.
        let (sender, outcomes) = mpsc::channel(lookahead.min(probes.len()).max(1));
        let window = window(shared, probes, lookahead, task);
        let driver = runtime().spawn(async move {
            let mut window = pin!(window);
            while let Some(joined) = window.next().await {
                let failed = !matches!(joined, Ok(Ok(_)));
                if sender.send(joined).await.is_err() || failed {
                    break;
                }
            }
        });
        Batch {
            outcomes,
            _driver: AbortOnDrop(driver),
        }
    }

    /// Every answer of `task` over `probes`, in input order, or the error of
    /// the first probe in input order that fails: the probes run as
    /// [`spawn`](Self::spawn) runs them, at most `lookahead` (at least one)
    /// at a time, while the calling thread waits for the whole batch, with no
    /// driver: the window refills as the calling thread takes each answer. A
    /// failure drops the window, aborting the probes in it, and spawns none
    /// of the rest; a probe that panics re-raises its panic on the calling
    /// thread, as it would from a single call.
    pub fn collect<S, P, F, Fut>(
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
        let window = window(shared, probes, lookahead, task);
        block_on(pin!(window.map(joined).try_collect()))
    }
}

/// The answers in input order, each waited for on the calling thread. An
/// error is the last, since the driver stops at it, and so is a probe's
/// panic, re-raised there.
impl<T> Iterator for Batch<T> {
    type Item = Result<T>;

    fn next(&mut self) -> Option<Result<T>> {
        block_on(pin!(self.outcomes.recv())).map(joined)
    }
}
