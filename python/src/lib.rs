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
use vortex_rdf_core::blocking::{Token, pull, runtime};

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

pyo3::create_exception!(
    vortex_rdf._native,
    Cancelled,
    VortexRdfError,
    "Raised by a call or a pull whose `CancelToken` was cancelled before it completed: the work \
     it had in flight is dropped, and an iterator that raises it stops."
);

/// A core error as the Python exception it raises: an invalid argument (a
/// malformed term, an unknown name, predicate kind or option, candidate codes
/// out of order) is a `ValueError`; an I/O failure is the `OSError` subclass
/// its kind names (`FileNotFoundError`, `PermissionError`, …); a read its
/// [`CancelToken`] stopped raises [`Cancelled`]; everything else raises the
/// package's `VortexRdfError`.
pub(crate) fn py_err(e: CoreError) -> PyErr {
    match e {
        CoreError::InvalidInput(_) => PyValueError::new_err(e.to_string()),
        CoreError::Io(io) => io.into(),
        CoreError::Cancelled => Cancelled::new_err("cancelled through its CancelToken"),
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
/// bindings' [`runtime`], both with the GIL released, raising its error as
/// [`py_err`] maps it. The future is pinned where it is built, so the
/// runtime's `block_on` layers pass a pointer to it rather than moving it.
pub(crate) fn detached<T, F, Fut>(py: Python<'_>, task: F) -> PyResult<T>
where
    T: Send,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<T, CoreError>>,
{
    py.detach(|| runtime().block_on(pin!(task())))
        .map_err(py_err)
}

/// Builds the future `task` returns and drives it to completion on the
/// bindings' [`runtime`], both with the GIL released, raising its error as
/// [`py_err`] maps it ([`Cancelled`] for a cancelled pull). Given the call's
/// cancel token, the future runs as a task raced with it while the calling
/// thread waits (see [`pull`]); without one it runs on the calling thread,
/// pinned where it is built, as [`detached`] runs a future. Taking the
/// builder rather than the future keeps the future out of the closure that
/// runs GIL-released, which would otherwise copy it in on every call.
pub(crate) fn raced<T, F, Fut>(py: Python<'_>, token: Option<&Token>, task: F) -> PyResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<T, CoreError>> + Send + 'static,
{
    py.detach(|| pull(runtime(), token, task())).map_err(py_err)
}

/// A cancel token for one query's long calls: passed as `cancel=` to the
/// calls that take it, it stops them from any thread. A call or pull still
/// in progress when the token is cancelled stops at its next await (on
/// file, the next split boundary or block of 65,536 rows) and raises
/// [`Cancelled`]; one that
/// completes without awaiting again (an in-memory gather) returns its
/// result, and the next call or pull given the token raises [`Cancelled`].
/// Cancelling is final.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct CancelToken {
    pub(crate) token: Token,
}

#[pymethods]
impl CancelToken {
    #[new]
    fn new() -> Self {
        CancelToken {
            token: Token::new(),
        }
    }

    /// Cancels the token, from any thread; cancelling it again does
    /// nothing.
    fn cancel(&self) {
        self.token.cancel();
    }

    /// Whether the token has been cancelled.
    #[getter]
    fn cancelled(&self) -> bool {
        self.token.is_cancelled()
    }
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
    m.add_class::<CancelToken>()?;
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
    m.add("Cancelled", m.py().get_type::<Cancelled>())?;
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
