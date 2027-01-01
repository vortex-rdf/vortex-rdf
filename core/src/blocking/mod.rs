//! How the native bindings, Python's and Java's, wait for a store's async
//! reads: for one read ([`block_on`]), for a stream's next item
//! ([`pull_next`]), or for a batch of probes run through a bounded, ordered
//! window on the bindings' runtime ([`Batch`]), answered whole or one probe
//! per pull. A call waits until what it reads is done: nothing stops it from
//! another thread, and a caller that wants to stop checks between calls.
//! Free of any binding's types. Behind the `blocking` feature, which the
//! wasm build never enables.

mod batch;

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::LazyLock;

use futures::{Stream, StreamExt};
use tokio::runtime::Runtime;

use crate::Result;

pub use batch::Batch;

/// The multi-threaded runtime a binding blocks on for a native call that
/// awaits a store's reads (a lookup a resident dictionary answers in place
/// does not), one per process (per loaded binding library). Created on first
/// use, so a process that forks before touching the bindings never inherits
/// its threads.
fn runtime() -> &'static Runtime {
    static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("start the vortex-rdf bindings' tokio runtime")
    });
    &RUNTIME
}

/// Drives `fut` to completion on the bindings' runtime, blocking the calling
/// thread, which polls it: nothing is spawned. The caller pins `fut`
/// ([`pin!`]), so it is built where it stays: a read's future takes several
/// kilobytes, which every move would copy.
pub fn block_on<F: Future>(fut: Pin<&mut F>) -> F::Output {
    runtime().block_on(fut)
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
