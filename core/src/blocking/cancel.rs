//! A per-query cancel token and the pull that races it: a blocking wait on
//! the bindings' runtime that a cancel from any thread stops at its next
//! await.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::{Stream, StreamExt};
use tokio::runtime::Runtime;
use tokio::sync::Notify;

use crate::{Result, VortexRdfError};

/// A cancel flag shared by the pulls of one query: set once, from any
/// thread, and never cleared. Clones share the flag.
#[derive(Clone, Default)]
pub struct Token(Arc<Flag>);

#[derive(Default)]
struct Flag {
    cancelled: AtomicBool,
    /// Wakes the pulls waiting in [`Token::cancelled`].
    wake: Notify,
}

impl Token {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the flag: a pull racing the token stops at its next await, and
    /// a pull started later stops before its first.
    pub fn cancel(&self) {
        self.0.cancelled.store(true, Ordering::Release);
        self.0.wake.notify_waiters();
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.cancelled.load(Ordering::Acquire)
    }

    /// [`VortexRdfError::Cancelled`] once the token is cancelled: a call
    /// given a cancelled token refuses before it starts any work.
    pub fn check(&self) -> Result<()> {
        if self.is_cancelled() {
            return Err(VortexRdfError::Cancelled);
        }
        Ok(())
    }

    /// Completes once the token is cancelled.
    pub async fn cancelled(&self) {
        // Created before the flag is read: `notify_waiters` wakes every
        // `Notified` created before it, so a cancel landing after the read
        // still completes this wait.
        let woken = self.0.wake.notified();
        if !self.is_cancelled() {
            woken.await;
        }
    }
}

/// Drives `fut` to completion on `runtime`, blocking the calling thread.
/// Without a token this is `runtime.block_on(fut)`, with nothing spawned and
/// `fut` pinned where the pull holds it rather than moved into the runtime.
/// With one, `fut` runs as a spawned task raced with the token, the
/// token's side polled first: a token cancelled before the pull or while
/// `fut` waits at an await ends the pull there with
/// [`VortexRdfError::Cancelled`], dropping `fut` on the runtime; a `fut`
/// that has completed is returned whatever the token says since. A task the
/// runtime aborts ends the same way. A panic in `fut` is re-raised on the
/// calling thread.
///
/// Inlined into its callers, so that `fut` is built where the pull pins it.
/// Compiled on its own, the pull copied each caller's future on every call:
/// about 500 instructions, 4–7% of a small search through the Java binding.
#[inline]
pub fn pull<T, F>(runtime: &Runtime, token: Option<&Token>, fut: F) -> Result<T>
where
    F: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let Some(token) = token else {
        return runtime.block_on(pin!(fut));
    };
    let token = token.clone();
    let task = runtime.spawn(async move {
        tokio::select! {
            biased;
            () = token.cancelled() => Err(VortexRdfError::Cancelled),
            output = fut => output,
        }
    });
    joined(runtime.block_on(task))
}

/// A joined task's output: its own, a panic re-raised on the calling thread,
/// or [`VortexRdfError::Cancelled`] for a task the runtime aborted before it
/// completed.
pub(super) fn joined<T>(
    joined: std::result::Result<Result<T>, tokio::task::JoinError>,
) -> Result<T> {
    match joined {
        Ok(output) => output,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => Err(VortexRdfError::Cancelled),
    }
}

/// The next item of the stream in `slot`, pulled as [`pull`] drives a
/// future: the pull owns the stream while it waits and puts it back in
/// `slot` when it ends with an item or with the stream's end; a cancelled
/// pull has dropped it, leaving `slot` empty. An empty `slot` answers
/// `Ok(None)`.
pub fn pull_next<S>(
    runtime: &Runtime,
    token: Option<&Token>,
    slot: &mut Option<S>,
) -> Result<Option<S::Item>>
where
    S: Stream + Unpin + Send + 'static,
    S::Item: Send + 'static,
{
    let Some(mut stream) = slot.take() else {
        return Ok(None);
    };
    let (stream, item) = pull(runtime, token, async move {
        let item = stream.next().await;
        Ok((stream, item))
    })?;
    *slot = Some(stream);
    Ok(item)
}
