//! Python bindings for Vortex-RDF, exposed as the private extension module
//! `vortex_rdf._native`, re-exported by the pure-Python `vortex_rdf`
//! package. The rdflib `Store` integration lives in the separate
//! `vortex-rdflib` package/repository, built on top of these bindings.
//!
//! Unlike the wasm bindings, this crate keeps core's `file-io` feature on:
//! stores are opened lazily from `.vortex` files and queried in place.

mod decode;
mod dict;
mod folds;
mod iterators;
mod kernels;
mod lookups;
mod probes;
mod sections;
mod serialize;
mod statistics;
mod store;
mod u64s;
mod values;

use std::future::Future;
use std::pin::pin;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use vortex_rdf_core::VortexRdfError as CoreError;
use vortex_rdf_core::blocking::block_on;

// Each exception's module is the extension's import path, as each class's is:
// pickle finds the exception there, and a traceback names it as it is imported.
pyo3::create_exception!(
    vortex_rdf._native,
    VortexRdfError,
    pyo3::exceptions::PyException,
    "Raised when a Vortex-RDF store operation fails: a store that does not read, an operation \
     the store refuses. An invalid argument raises ValueError instead, and an I/O failure \
     OSError."
);

pyo3::create_exception!(
    vortex_rdf._native,
    JoinTooLarge,
    VortexRdfError,
    "Raised when a join would make more row pairs than its `max_pairs` allows, before any pair \
     is built. `pairs` is the join's pair count; `args` is `(message, pairs)`, the message \
     naming the count and the cap."
);

/// A core error as the Python exception it raises: an invalid argument (a
/// malformed term, an unknown name, predicate kind or option, candidate codes
/// out of order) is a `ValueError`; an I/O failure is the `OSError` subclass
/// its kind names (`FileNotFoundError`, `PermissionError`, …); everything
/// else raises the package's `VortexRdfError`.
pub(crate) fn py_err(e: CoreError) -> PyErr {
    match e {
        CoreError::InvalidInput(_) => PyValueError::new_err(e.to_string()),
        CoreError::Io(io) => io.into(),
        other => VortexRdfError::new_err(other.to_string()),
    }
}

/// `names` as the choices a refusal of an unknown name gives: "a, b or c".
pub(crate) fn one_of(names: impl IntoIterator<Item = &'static str>) -> String {
    let names: Vec<&str> = names.into_iter().collect();
    match names.split_last() {
        Some((last, rest)) if !rest.is_empty() => format!("{} or {last}", rest.join(", ")),
        _ => names.concat(),
    }
}

/// Builds the future `task` returns and drives it to completion on the
/// bindings' runtime ([`block_on`]), both with the GIL released, raising its
/// error as [`py_err`] maps it. Taking the builder rather than the future
/// keeps the future out of the closure that runs GIL-released, which would
/// otherwise copy it in on every call.
pub(crate) fn detached<T, F, Fut>(py: Python<'_>, task: F) -> PyResult<T>
where
    T: Send,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<T, CoreError>>,
{
    py.detach(|| block_on(pin!(task()))).map_err(py_err)
}

/// The work counters (`VORTEX_RDF_COUNTERS=1`; all zero otherwise), by name: the encoded search's and the
/// store's zone decisions.
#[pyfunction]
fn engine_counters() -> std::collections::HashMap<&'static str, u64> {
    use vortex_rdf_core::counters::{ENGINE_NAMES, engine_snapshot};
    ENGINE_NAMES.into_iter().zip(engine_snapshot()).collect()
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    keep_freed_heap();
    m.add_class::<store::VortexRdfStore>()?;
    m.add_class::<iterators::ProbeAnswers>()?;
    m.add_class::<iterators::CodeChunks>()?;
    m.add_class::<iterators::ColumnChunks>()?;
    m.add_class::<iterators::QuadIterator>()?;
    m.add_class::<dict::TermDict>()?;
    m.add_class::<dict::TermPredicate>()?;
    m.add_class::<sections::TypeSections>()?;
    m.add_class::<sections::TypeSection>()?;
    m.add_class::<values::CodeValues>()?;
    m.add_class::<kernels::U64Column>()?;
    m.add_class::<kernels::CodeGroups>()?;
    m.add_class::<folds::GroupFold>()?;
    m.add_class::<folds::SelectionSums>()?;
    m.add_class::<folds::ValueSums>()?;
    m.add_class::<statistics::ViewStatistics>()?;
    m.add_class::<statistics::CountHint>()?;
    m.add_function(wrap_pyfunction!(folds::fold_by_group, m)?)?;
    m.add_function(wrap_pyfunction!(folds::sum_selections, m)?)?;
    m.add_function(wrap_pyfunction!(serialize::serialize_rdf, m)?)?;
    m.add_function(wrap_pyfunction!(engine_counters, m)?)?;
    m.add("VortexRdfError", m.py().get_type::<VortexRdfError>())?;
    m.add("JoinTooLarge", m.py().get_type::<JoinTooLarge>())?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}

/// Keep the memory a large read frees for the next one instead of returning
/// it to the kernel: raise glibc's trim threshold, top pad and mmap
/// threshold, so the result buffers of consecutive queries reuse the same
/// pages rather than faulting fresh ones in. Linux/glibc only; a no-op on
/// other platforms and when the environment carries glibc's own tunables
/// (`GLIBC_TUNABLES` or a `MALLOC_*_` variable), which then stand.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn keep_freed_heap() {
    let tuned = [
        "GLIBC_TUNABLES",
        "MALLOC_TRIM_THRESHOLD_",
        "MALLOC_TOP_PAD_",
        "MALLOC_MMAP_THRESHOLD_",
    ];
    if tuned.iter().any(|name| std::env::var_os(name).is_some()) {
        return;
    }
    // SAFETY: mallopt only sets allocator parameters; the values are in the
    // documented range of each option.
    unsafe {
        libc::mallopt(libc::M_TRIM_THRESHOLD, 64 << 20);
        libc::mallopt(libc::M_TOP_PAD, 16 << 20);
        libc::mallopt(libc::M_MMAP_THRESHOLD, 32 << 20);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn keep_freed_heap() {}
