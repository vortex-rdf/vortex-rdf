//! How the native bindings, Python's and Java's, wait for a store's async
//! reads: the runtime they block on ([`runtime`]), a per-query cancel token
//! and the pull that races it ([`pull`], [`pull_next`]), and a batch of
//! probes run through a bounded, ordered window on the runtime ([`Batch`]),
//! answered whole or one probe per pull.
//! Free of any binding's types: a cancelled pull fails with
//! [`VortexRdfError::Cancelled`](crate::VortexRdfError::Cancelled), and each
//! binding raises it, like any other error, its own way. Behind the
//! `blocking` feature, which the wasm build never enables.

mod batch;
mod cancel;

use std::sync::LazyLock;

use tokio::runtime::Runtime;

pub use batch::Batch;
pub use cancel::{Token, pull, pull_next};

/// The multi-threaded runtime a binding blocks on for a native call that
/// awaits a store's reads (a lookup a resident dictionary answers in place
/// does not), one per process (per loaded binding library). Created on first
/// use, so a process that forks before touching the bindings never inherits
/// its threads.
pub fn runtime() -> &'static Runtime {
    static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("start the vortex-rdf bindings' tokio runtime")
    });
    &RUNTIME
}
