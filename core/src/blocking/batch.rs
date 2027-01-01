//! A batch of probes, answered in input order ([`Batch`]).

use std::collections::VecDeque;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use tokio::task::{JoinError, JoinHandle};
use vortex_buffer::Buffer;

use super::{block_on, runtime};
use crate::observe::observe;
use crate::{FoundProbe, Probe, Result, TermCode, VortexRdfStore};

/// The most that a read which the calling thread makes itself costs
/// ([`FoundProbe::read_cost`]): it takes about as long as a [`HAND_OVER`].
const AT_ONCE: u64 = 1_024;

/// What it takes at most to hand a probe to a task and take back its answer.
/// An unoptimised build, which takes up to a hundred times as long to find and
/// read a probe, allows for that.
const HAND_OVER: Duration = match cfg!(debug_assertions) {
    true => Duration::from_millis(1),
    false => Duration::from_micros(10),
};

/// How much longer the calling thread may take over the probes of a batch than
/// to hand them over. A slow one proves little, for a read whose pages are in
/// memory but in no cache of the processor takes longer as well.
const PATIENCE: Duration = HAND_OVER.saturating_mul(20);

/// The answers of a batch of probes, in input order, each waited for by the
/// thread that pulls it. That thread finds the probes ([`FoundProbe`]) and
/// makes the short reads itself, as a single call would. A longer one is made
/// by a task on the bindings' runtime, so that several run side by side, and
/// go on between two pulls. Where it has none to run beside it, in a batch of
/// one probe or with a `lookahead` of one, the thread makes that read too.
///
/// A probe starts once the answers before it are handed out, or while the
/// thread waits for one that a task reads, when up to `lookahead` probes (at
/// least one) are started and not handed out. So nothing starts before the
/// first pull. The first probe in input order that fails ends the batch, with
/// its error or with its panic, which is raised in the thread that pulls. The
/// tasks of a batch that has ended, or is dropped, are aborted.
pub struct Batch<T> {
    /// The answers still to come; `None` once the batch has ended or failed.
    window: Option<Window<T>>,
}

/// The probes of a batch whose answers are still to come.
struct Window<T> {
    /// Those that have not started, each of which starts as it is taken.
    rest: Box<dyn Iterator<Item = Started<T>> + Send>,
    /// Those that have, in input order.
    started: VecDeque<Started<T>>,
    /// The most of them.
    lookahead: usize,
}

/// A probe that has started.
enum Started<T> {
    /// Answered by the thread that pulls. A panic there waits for the answers
    /// before it, as an error does.
    Answered(thread::Result<Result<T>>),
    /// Left to a task.
    Reading(Reading<T>),
}

/// A task that reads a probe, aborted when dropped before it has finished. An
/// abort only asks: a task that is running stops at its next await, which can
/// be after the drop has returned.
struct Reading<T>(JoinHandle<Result<T>>);

impl<T> Drop for Reading<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Batch<usize> {
    /// The count of each of `probes` on `store`, as
    /// [`count_probe`](VortexRdfStore::count_probe) gives it.
    pub fn counts(store: &Arc<VortexRdfStore>, probes: Vec<Probe>, lookahead: usize) -> Self {
        Self::of(
            store,
            probes,
            lookahead,
            |found| (found.count_cost() <= AT_ONCE).then(|| block_on(pin!(found.count()))),
            |store, probe| async move { store.count_probe(&probe).await },
        )
    }
}

impl Batch<[Buffer<TermCode>; 4]> {
    /// The code columns of each of `probes` on `store`, as
    /// [`probe_codes`](VortexRdfStore::probe_codes) gives them.
    pub fn codes(store: &Arc<VortexRdfStore>, probes: Vec<Probe>, lookahead: usize) -> Self {
        Self::of(
            store,
            probes,
            lookahead,
            |found| (found.read_cost() <= AT_ONCE).then(|| block_on(pin!(found.codes()))),
            |store, probe| async move { store.probe_codes(&probe).await },
        )
    }
}

impl<T: Send + 'static> Batch<T> {
    /// The answers of `probes` on `store`: of a probe found, `at_once` if its
    /// read is short, and else `read`, in a task.
    fn of<F>(
        store: &Arc<VortexRdfStore>,
        probes: Vec<Probe>,
        lookahead: usize,
        at_once: fn(&mut FoundProbe<'_>) -> Option<Result<T>>,
        read: impl Fn(Arc<VortexRdfStore>, Probe) -> F + Send + 'static,
    ) -> Self
    where
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let (here, tasks) = (Arc::clone(store), Arc::clone(store));
        Self::new(
            probes,
            lookahead,
            move |probe| match block_on(pin!(here.find_probe(probe))) {
                Ok(mut found) => at_once(&mut found),
                Err(error) => Some(Err(error)),
            },
            move |probe| read(Arc::clone(&tasks), probe),
        )
    }

    /// The answers of `probes`: of each, what `here` answers on the calling
    /// thread, or else what `read` reads in a task. Once `here` has tried the
    /// thread's [`PATIENCE`], tasks read the rest: those may have to wait for
    /// the store's file too, and tasks wait side by side.
    fn new<P, F>(
        probes: Vec<P>,
        lookahead: usize,
        here: impl Fn(&P) -> Option<Result<T>> + Send + 'static,
        read: impl Fn(P) -> F + Send + 'static,
    ) -> Self
    where
        P: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        // No two probes can run at once: a task would only be waited for.
        let alone = probes.len().min(lookahead) <= 1;
        let mut behind = Duration::ZERO;
        let start = move |probe| {
            if alone {
                return Started::Answered(Ok(block_on(pin!(read(probe)))));
            }
            if behind <= PATIENCE {
                let since = Instant::now();
                let answer = catch_unwind(AssertUnwindSafe(|| here(&probe)));
                // A quick probe makes up for some of a slow one.
                behind = (behind + since.elapsed()).saturating_sub(HAND_OVER);
                if let Some(answer) = answer.transpose() {
                    return Started::Answered(answer);
                }
            }
            observe!(ProbeSpawned);
            Started::Reading(Reading(runtime().spawn(read(probe))))
        };
        let window = Window {
            rest: Box::new(probes.into_iter().map(start)),
            started: VecDeque::new(),
            lookahead: lookahead.max(1),
        };
        Batch {
            window: Some(window),
        }
    }
}

impl<T> Window<T> {
    fn next(&mut self) -> Option<Result<T>> {
        while self.started.len() < self.lookahead
            && !matches!(self.started.front(), Some(Started::Answered(_)))
        {
            let Some(started) = self.rest.next() else {
                break;
            };
            self.started.push_back(started);
        }
        let answer = match self.started.pop_front()? {
            Started::Answered(answer) => answer,
            // Nothing aborts a task that is waited for, so one that gives no
            // answer has panicked.
            Started::Reading(mut reading) => {
                block_on(pin!(&mut reading.0)).map_err(JoinError::into_panic)
            }
        };
        Some(answer.unwrap_or_else(|panicked| resume_unwind(panicked)))
    }
}

impl<T> Iterator for Batch<T> {
    type Item = Result<T>;

    fn next(&mut self) -> Option<Result<T>> {
        // Put back only to be pulled again: its end, an error or a panic
        // drops the window.
        let mut window = self.window.take()?;
        let answer = window.next()?;
        if answer.is_ok() {
            self.window = Some(window);
        }
        Some(answer)
    }
}

#[cfg(test)]
mod tests;
