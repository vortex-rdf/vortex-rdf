//! Single lookups and the GIL. A call into core releases it ([`detached`]),
//! but a lookup of a few rows takes a microsecond or two, and a thread that
//! releases the GIL while another waits for it gets it back 10 to 80 µs later.
//! Threads sharing a store would mostly wait for their turns, so a short
//! lookup keeps the GIL ([`Lookups`]), as a few terms looked up in a resident
//! dictionary do (`dict.rs`).

use std::pin::pin;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Instant;

use pyo3::prelude::*;
use vortex_rdf_core::blocking::block_on;
use vortex_rdf_core::{
    FoundProbe, Probe, VortexRdfError as CoreError, VortexRdfStore as CoreStore,
};

use crate::{detached, py_err};

/// How many of a file's lookups release the GIL at first, and again after one
/// that held it for longer than [`FoundProbe::WAITED`].
const RELEASED: u32 = 64;

/// What the single lookups of one store do with the GIL: a short one holds
/// it. On file it may have to wait for a page to be read, and no other thread
/// could run meanwhile. So a file's first lookups release the GIL, and so do
/// those after one that held it for as long as one that waits does.
pub(crate) struct Lookups {
    /// How many of the next lookups release the GIL; `None` for a store in
    /// memory, whose lookups wait for no file.
    to_release: Option<AtomicU32>,
}

/// A stretch of a lookup on file with the GIL held. If it lasts longer than
/// [`FoundProbe::WAITED`], the next lookups release the GIL.
struct Held<'a> {
    to_release: &'a AtomicU32,
    since: Instant,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        if self.since.elapsed() > FoundProbe::WAITED {
            self.to_release.store(RELEASED, Relaxed);
        }
    }
}

impl Lookups {
    /// Of a store in memory. One opened from bytes scans an index whole for
    /// the first lookup through it, with the GIL held: that takes up to half a
    /// millisecond per million quads.
    pub(crate) fn in_memory() -> Self {
        Self { to_release: None }
    }

    /// Of a store on file.
    pub(crate) fn on_file() -> Self {
        Self {
            to_release: Some(AtomicU32::new(RELEASED)),
        }
    }

    /// What `read` reads of `probe` on `store`. Its rows are found with the
    /// GIL held, and read with it held if that is `brief`; any other read
    /// releases it. A lookup whose turn it is to ([`releases`](Self::releases))
    /// releases it throughout.
    pub(crate) fn answer<'a, T, F>(
        &self,
        py: Python<'_>,
        store: &'a CoreStore,
        probe: &'a Probe,
        brief: fn(&FoundProbe<'a>) -> bool,
        read: F,
    ) -> PyResult<T>
    where
        T: Send,
        F: AsyncFnOnce(&mut FoundProbe<'a>) -> Result<T, CoreError> + Send,
    {
        if self.releases() {
            return detached(py, async || read(&mut store.find_probe(probe).await?).await);
        }
        let held = self.hold();
        let mut found = block_on(pin!(store.find_probe(probe))).map_err(py_err)?;
        if brief(&found) {
            return block_on(pin!(read(&mut found))).map_err(py_err);
        }
        drop(held);
        detached(py, || read(&mut found))
    }

    /// Whether the next lookup is one of those that release the GIL, of which
    /// one fewer is then left. Threads that ask at once may count as one.
    fn releases(&self) -> bool {
        let Some(to_release) = &self.to_release else {
            return false;
        };
        let left = to_release.load(Relaxed);
        if left > 0 {
            to_release.store(left - 1, Relaxed);
        }
        left > 0
    }

    /// The stretch a lookup on file holds the GIL for, from now on.
    fn hold(&self) -> Option<Held<'_>> {
        self.to_release.as_ref().map(|to_release| Held {
            to_release,
            since: Instant::now(),
        })
    }
}
