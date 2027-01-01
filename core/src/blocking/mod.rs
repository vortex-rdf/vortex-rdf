//! How the native bindings, Python's and Java's, wait for a store's async
//! reads: for one read ([`block_on`]), for a stream's next item
//! ([`pull_next`]), or for a batch of probes run through a bounded, ordered
//! window on the bindings' runtime ([`Batch`]), answered whole or one probe
//! per pull. A call waits until what it reads is done: nothing stops it from
//! another thread, and a caller that wants to stop checks between calls.
//! Free of any binding's types. Behind the `blocking` feature, which the
//! wasm build never enables.

mod batch;

use std::cell::Cell;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::LazyLock;

use futures::{Stream, StreamExt};
use tokio::runtime::{Handle, Runtime};

use crate::Result;

pub use batch::Batch;

/// The multi-threaded runtime a binding's calls wait in, which runs the tasks
/// that a wide read or a batch spawns (a lookup a resident dictionary answers
/// in place needs none), one per process (per loaded binding library).
/// Created on first use, so a process that forks before touching the bindings
/// never inherits its threads.
fn runtime() -> &'static Runtime {
    static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("start the vortex-rdf bindings' tokio runtime")
    });
    &RUNTIME
}

/// Drives `fut` to completion within the bindings' runtime, blocking the
/// calling thread, which polls it: nothing is spawned. The caller pins `fut`
/// ([`pin!`]), so it is built where it stays: a read's future takes several
/// kilobytes, which every move would copy. The thread stays in the runtime
/// from its first call on, and must make no later one from inside a runtime
/// of its own, where a wide read could wait for tasks that nothing runs.
pub fn block_on<F: Future>(fut: Pin<&mut F>) -> F::Output {
    if entered() {
        futures_lite::future::block_on(fut)
    } else {
        runtime().block_on(fut)
    }
}

/// Whether the calling thread is in the bindings' runtime, which a wide read
/// spawns on: its first call enters it, for as long as the thread lives.
/// Entering counts handles and draws a seed that all threads share, so calls
/// that each entered would wait for one another longer than a lookup takes.
/// A thread whose first call comes from inside another runtime stays in that
/// one, which may not be running, and each of its calls enters the bindings'.
fn entered() -> bool {
    thread_local! {
        static ENTERED: Cell<bool> = const { Cell::new(false) };
    }
    if !ENTERED.get() && Handle::try_current().is_err() {
        std::mem::forget(runtime().enter());
        ENTERED.set(true);
    }
    // Asked in debug builds alone: asking counts a handle all threads share.
    debug_assert!(
        !ENTERED.get() || Handle::current().id() == runtime().handle().id(),
        "a call from inside a runtime its thread entered after its first call"
    );
    ENTERED.get()
}

/// The next item of the stream in `slot`, waited for as [`block_on`] waits.
/// The stream goes back into `slot` only to be pulled again: its end, an
/// error or a panic drops it, and every later pull answers `None`.
pub fn pull_next<T, S>(slot: &mut Option<S>) -> Result<Option<T>>
where
    S: Stream<Item = Result<T>> + Unpin,
{
    let Some(mut stream) = slot.take() else {
        return Ok(None);
    };
    let item = block_on(pin!(stream.next())).transpose()?;
    if item.is_some() {
        *slot = Some(stream);
    }
    Ok(item)
}
