//! How the native bindings, Python's and Java's, wait for a store's async
//! reads: a per-query cancel token and the pull that races it ([`pull`],
//! [`pull_next`]), and a batch of probes run through a bounded, ordered
//! window on the binding's runtime ([`Batch`]). Free of any binding's types:
//! each binding raises a cancelled pull ([`Pulled::Cancelled`]) and a failed
//! answer its own way. Behind the `blocking` feature, which the wasm build
//! never enables.

mod batch;
mod cancel;

pub use batch::{Batch, default_lookahead};
pub use cancel::{Pulled, Token, pull, pull_next};
