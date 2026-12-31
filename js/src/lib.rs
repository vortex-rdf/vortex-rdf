//! WebAssembly bindings for `vortex_rdf_core`: the RDF/JS-flavored
//! `VortexRdfStore` API plus the `serializeRdf`/`deserializeRdf` conversion
//! entry points. The lazy RDF/JS read model (LazyQuad/LazyTerm + stream) and
//! the iterables over the chunk and batch handles live in
//! js-snippets/lazy-rdf.js and the bulk-ingest quad packer in
//! js-snippets/pack-quads.js, both copied verbatim into the generated pkg.

use wasm_bindgen::prelude::*;

mod chunks;
mod codes;
mod error;
mod folds;
mod ingest;
mod options;
mod predicates;
mod probes;
mod sections;
mod store;
mod terms;
mod values;

pub use chunks::{CodeChunks, ProbeAnswers, QuadChunks};
pub use folds::{fold_by_group, group_ids, sum_selections};
pub use store::{TermDict, VortexRdfStore};

/// The hand-written TypeScript surface of this crate (the Rust items carry
/// `skip_typescript`), kept in its own file for real TS tooling.
#[wasm_bindgen(typescript_custom_section)]
const TS_APPEND_CONTENT: &'static str = include_str!("api.d.ts");

/// Installs the panic hook, which reports a Rust panic's message and location
/// to `console.error`. A private start function: it runs when the wasm module
/// is instantiated, by `init` and `initSync` alike, and gets no JS binding.
#[wasm_bindgen(start, private)]
fn start() {
    console_error_panic_hook::set_once();
}

/// One-shot conversion: RDF text in, native-container bytes out. The store
/// entry points it delegates to define the semantics — including that the
/// bytes are a complete container carrying, under the Dictionary layout, the
/// term dictionary and index copies. An input or a format that is no string
/// is a `TypeError`.
#[wasm_bindgen(js_name = serializeRdf, skip_typescript)]
pub async fn serialize_rdf(
    input: JsValue,
    format_name: JsValue,
    options: JsValue,
) -> Result<Vec<u8>, JsValue> {
    VortexRdfStore::from_string(input, format_name, options)
        .await?
        .to_bytes()
        .await
}

/// One-shot conversion: native-container bytes in, RDF text out. `Vec<u8>`
/// for the same one-copy reason as [`VortexRdfStore::from_bytes`]. A format
/// that is no string is a `TypeError`, before the bytes are read.
#[wasm_bindgen(js_name = deserializeRdf, skip_typescript)]
pub async fn deserialize_rdf(bytes: Vec<u8>, format_name: JsValue) -> Result<String, JsValue> {
    probes::string_arg(&format_name, "a format name")?;
    VortexRdfStore::from_bytes(bytes)
        .await?
        .to_rdf(format_name)
        .await
}

/// Drive a core read to completion without suspending, its error shaped for
/// JS, or `Err` if it would have suspended.
///
/// The read paths are `async` because a file-backed store resolves its rows
/// (and its dictionary) through I/O — but this crate builds core with
/// `default-features = false`, so `file-io` is compiled out and no
/// `Backend::File` exists here. Every await in a wasm read is therefore
/// already resolved; a future that did suspend surfaces as an error instead
/// of a hang.
pub(crate) fn resolve_now<T>(
    read: impl std::future::Future<Output = vortex_rdf_core::Result<T>>,
) -> Result<T, JsValue> {
    use futures::FutureExt;

    read.now_or_never()
        .ok_or_else(|| error::js_err("read suspended: no wasm read path performs I/O"))?
        .map_err(error::core_err)
}

/// Bench builds only: counts live heap bytes for the dashboard's memory panels
/// (see `js/bench/memory-stats`). Absent from the published package.
#[cfg(all(feature = "memory-stats", target_arch = "wasm32"))]
#[global_allocator]
static ALLOCATOR: bench_memory_stats::CountingAlloc<std::alloc::System> =
    bench_memory_stats::CountingAlloc(std::alloc::System);
