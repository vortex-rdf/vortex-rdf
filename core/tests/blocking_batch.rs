#![cfg(feature = "blocking")]

//! A batch of probes, answered whole in one pull or one answer per pull
//! through its driver, with the cancellable pull it answers through.
//!
//! Each probe is a future whose completion order the test fixes with
//! notifications, so which result the batch reports never depends on timing.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use tokio::runtime::{Builder, Runtime};
use tokio::sync::Notify;
use vortex_rdf_core::VortexRdfError;

use vortex_rdf_core::blocking::{Batch, Token};

fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap()
}

/// How a test reads a batch: pulled one answer at a time until it ends
/// ([`Batch::spawn`], [`Batch::next`]), or collected in one pull
/// ([`Batch::collect`]).
#[derive(Clone, Copy, Debug)]
enum Read {
    Pulled,
    Collected,
}

impl Read {
    const BOTH: [Read; 2] = [Read::Pulled, Read::Collected];

    /// The answers of `task` over `probes` through a window of `lookahead`,
    /// read without a token, or the error of the first failing probe in
    /// input order. Pulled, the batch answers nothing after its error.
    fn answers<S, P, F, Fut, T>(
        self,
        runtime: &Runtime,
        shared: &S,
        probes: Vec<P>,
        lookahead: usize,
        task: F,
    ) -> Result<Vec<T>, VortexRdfError>
    where
        S: Clone + Send + 'static,
        P: Send + 'static,
        F: Fn(S, P) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, VortexRdfError>> + Send + 'static,
        T: Send + 'static,
    {
        match self {
            Read::Pulled => {
                let mut batch = Batch::spawn(runtime, shared, probes, lookahead, task);
                let answers: Vec<_> =
                    std::iter::from_fn(|| batch.next(runtime, None).transpose()).collect();
                if let Some(at) = answers.iter().position(Result::is_err) {
                    assert_eq!(at + 1, answers.len(), "an answer after the batch's error");
                }
                answers.into_iter().collect()
            }
            Read::Collected => Batch::collect(runtime, None, shared, probes, lookahead, task),
        }
    }
}

/// `count` probes that finish in reverse input order, all of them in the
/// window: probe `i` waits for probe `i + 1` to finish, then answers
/// `outcomes[i]`. An error comes back as its message.
fn finishing_in_reverse(
    runtime: &Runtime,
    outcomes: Vec<Result<usize, &'static str>>,
    read: Read,
) -> Result<Vec<usize>, String> {
    let count = outcomes.len();
    let finished: Arc<Vec<Notify>> = Arc::new((0..count).map(|_| Notify::new()).collect());
    let probes: Vec<(usize, Result<usize, &'static str>)> =
        outcomes.into_iter().enumerate().collect();
    read.answers(
        runtime,
        &finished,
        probes,
        count,
        move |finished, (index, outcome)| async move {
            if index + 1 < count {
                finished[index + 1].notified().await;
            }
            finished[index].notify_one();
            outcome.map_err(|message| VortexRdfError::InvalidOperation(message.to_string()))
        },
    )
    .map_err(message)
}

fn message(error: VortexRdfError) -> String {
    match error {
        VortexRdfError::InvalidOperation(message) => message,
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn answers_come_back_in_input_order_whatever_the_finishing_order() {
    let runtime = runtime();
    for read in Read::BOTH {
        let answers = finishing_in_reverse(&runtime, (0..8).map(Ok).collect(), read);
        assert_eq!(answers, Ok((0..8).collect()), "{read:?}");
    }
}

#[test]
fn no_probes_answer_nothing() {
    let runtime = runtime();
    for read in Read::BOTH {
        let answers = read.answers(
            &runtime,
            &(),
            Vec::<usize>::new(),
            2,
            |(), probe| async move { Ok(probe) },
        );
        assert!(answers.unwrap().is_empty(), "{read:?}");
    }
}

/// The batch answers the error of the first failing probe in input order,
/// not of the first to fail (probe 1 fails before probe 0 does).
#[test]
fn the_first_failing_probe_in_input_order_is_the_one_reported() {
    let runtime = runtime();
    for read in Read::BOTH {
        for _ in 0..50 {
            let answers =
                finishing_in_reverse(&runtime, vec![Err("probe 0"), Err("probe 1")], read);
            assert_eq!(answers, Err("probe 0".to_string()), "{read:?}");
        }
    }
}

#[test]
fn the_lowest_failing_index_is_reported_when_later_probes_fail_first() {
    let runtime = runtime();
    for read in Read::BOTH {
        for _ in 0..50 {
            let outcomes = vec![
                Ok(0),
                Ok(1),
                Ok(2),
                Err("probe 3"),
                Ok(4),
                Err("probe 5"),
                Err("probe 6"),
                Ok(7),
            ];
            let answers = finishing_in_reverse(&runtime, outcomes, read);
            assert_eq!(answers, Err("probe 3".to_string()), "{read:?}");
        }
    }
}

/// Counts the futures dropped, which is what aborting a task does to its
/// future.
struct Dropped(Arc<AtomicUsize>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A probe that never finishes does not hold up the batch once an earlier
/// probe has failed, and the batch aborts it.
#[test]
fn a_failure_aborts_the_probes_still_running() {
    let runtime = runtime();
    for read in Read::BOTH {
        let dropped = Arc::new(AtomicUsize::new(0));
        let error = read
            .answers(
                &runtime,
                &dropped,
                (0..4).collect::<Vec<usize>>(),
                4,
                |dropped, probe| {
                    // The guard rides with the future from its creation, so a
                    // probe aborted before its first poll is counted too.
                    let guard = (probe != 0).then(|| Dropped(dropped));
                    async move {
                        if probe == 0 {
                            return Err(VortexRdfError::InvalidOperation("probe 0".to_string()));
                        }
                        let _guard = guard;
                        std::future::pending::<()>().await;
                        Ok(probe)
                    }
                },
            )
            .expect_err("probe 0 fails");
        assert_eq!(message(error), "probe 0", "{read:?}");
        wait_until("the three pending probes to be aborted", || {
            dropped.load(Ordering::SeqCst) == 3
        });
    }
}

/// A probe that panics re-raises its panic from the batch, and the probes
/// still running are aborted.
#[test]
fn a_panicking_probe_reraises_and_aborts_the_rest() {
    let runtime = runtime();
    for read in Read::BOTH {
        let dropped = Arc::new(AtomicUsize::new(0));
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            read.answers(
                &runtime,
                &dropped,
                (0..4).collect::<Vec<usize>>(),
                4,
                |dropped, probe| {
                    let guard = (probe != 0).then(|| Dropped(dropped));
                    async move {
                        if probe == 0 {
                            panic!("probe 0 panicked");
                        }
                        let _guard = guard;
                        std::future::pending::<()>().await;
                        Ok(probe)
                    }
                },
            )
        }));
        let payload = outcome.expect_err("the panic reaches the caller");
        let text = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or_default();
        assert_eq!(text, "probe 0 panicked", "{read:?}");
        wait_until("the three pending probes to be aborted", || {
            dropped.load(Ordering::SeqCst) == 3
        });
    }
}

/// What a stalled batch's probes did: spawned, finished, and dropped
/// (finished or not).
#[derive(Clone, Default)]
struct Counters {
    spawned: Arc<AtomicUsize>,
    finished: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
}

impl Counters {
    fn spawned(&self) -> usize {
        self.spawned.load(Ordering::SeqCst)
    }

    fn finished(&self) -> usize {
        self.finished.load(Ordering::SeqCst)
    }

    fn dropped(&self) -> usize {
        self.dropped.load(Ordering::SeqCst)
    }
}

/// A probe of a stalled batch, counted in `counters`: probe 0 answers
/// `first`, and the rest never finish.
fn stalled_probe(
    counters: Counters,
    first: Result<usize, &'static str>,
    probe: usize,
) -> impl Future<Output = Result<usize, VortexRdfError>> + Send + 'static {
    counters.spawned.fetch_add(1, Ordering::SeqCst);
    let guard = Dropped(Arc::clone(&counters.dropped));
    async move {
        let _guard = guard;
        if probe != 0 {
            std::future::pending::<()>().await;
        }
        counters.finished.fetch_add(1, Ordering::SeqCst);
        first.map_err(|message| VortexRdfError::InvalidOperation(message.to_string()))
    }
}

/// Eight [`stalled_probe`]s pulled through a window of two, and their
/// counters.
fn stalled_batch(
    runtime: &Runtime,
    first: Result<usize, &'static str>,
) -> (Batch<usize>, Counters) {
    let counters = Counters::default();
    let batch = Batch::spawn(
        runtime,
        &counters,
        (0..8).collect::<Vec<usize>>(),
        2,
        move |counters, probe| stalled_probe(counters, first, probe),
    );
    (batch, counters)
}

/// A batch dropped after its first answer aborts the probes in its window
/// and spawns none of the rest: the driver, running freely, spawns at most
/// one probe past a window of two before the drop lands, and every spawned
/// probe but the first is dropped unfinished.
#[test]
fn dropping_the_batch_aborts_what_is_in_flight_and_starts_nothing() {
    let runtime = runtime();
    let (mut batch, counters) = stalled_batch(&runtime, Ok(0));
    assert_eq!(
        batch.next(&runtime, None).transpose().map(Result::unwrap),
        Some(0)
    );
    drop(batch);
    // Once every spawned probe is dropped the window is gone: a probe still
    // in it holds the count below the spawns.
    wait_until("every spawned probe to be dropped", || {
        counters.dropped() == counters.spawned()
    });
    let started = counters.spawned();
    assert!(started <= 3, "{started} probes spawned for a window of two");
    assert_eq!(counters.finished(), 1, "an aborted probe finished");
}

/// A failing first probe ends the batch at its answer and starts none of
/// the rest: with nothing pulled yet, the driver stops at the failure it
/// forwards, so exactly two probes are ever spawned through a window of two
/// and the second is dropped unfinished; the batch then answers the
/// failure.
#[test]
fn a_failure_starts_none_of_the_rest() {
    let runtime = runtime();
    let (mut batch, counters) = stalled_batch(&runtime, Err("probe 0"));
    // The batch is held and unpulled, so its channel stays open: only the
    // driver's own stop at the failure drops the window and the stalled
    // second probe in it.
    wait_until("both spawned probes to be dropped", || {
        counters.dropped() == 2
    });
    assert_eq!(
        counters.spawned(),
        2,
        "a probe was spawned past the failure"
    );
    assert_eq!(counters.finished(), 1, "an aborted probe finished");
    let error = batch.next(&runtime, None).expect_err("probe 0 fails");
    assert_eq!(message(error), "probe 0");
    assert!(matches!(batch.next(&runtime, None), Ok(None)));
}

/// Between pulls the driver keeps the window full until the answers
/// waiting fill their channel: with a window of two over probes that
/// answer at once, it spawns four (two answers in the channel, one in its
/// hand, one in the window) and no more until a pull takes an answer.
#[test]
fn the_window_refills_between_pulls_up_to_its_bound() {
    let runtime = runtime();
    let spawned = Arc::new(AtomicUsize::new(0));
    let mut batch = Batch::spawn(
        &runtime,
        &spawned,
        (0..8).collect::<Vec<usize>>(),
        2,
        |spawned, probe| {
            spawned.fetch_add(1, Ordering::SeqCst);
            async move { Ok::<_, VortexRdfError>(probe) }
        },
    );
    wait_until("the driver to fill its bound", || {
        spawned.load(Ordering::SeqCst) == 4
    });
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(
        spawned.load(Ordering::SeqCst),
        4,
        "the driver spawned past its bound"
    );
    let answers: Vec<usize> = std::iter::from_fn(|| batch.next(&runtime, None).transpose())
        .map(Result::unwrap)
        .collect();
    assert_eq!(answers, (0..8).collect::<Vec<_>>());
}

/// Runs `read` on a thread of its own and waits a second for its outcome,
/// so a read that misses a cancel fails the test rather than hanging it.
fn within_a_second<T: Send + 'static>(read: impl FnOnce() -> T + Send + 'static) -> T {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(read());
    });
    receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("the cancel did not land within a second")
}

/// Cancels `token` from a thread of its own after 50 ms.
fn cancel_soon(token: &Token) -> std::thread::JoinHandle<()> {
    let token = token.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        token.cancel();
    })
}

/// A pull whose token is cancelled while it waits ends the batch: the
/// probes in its window are aborted, none of the rest is spawned, and every
/// later pull answers nothing.
#[test]
fn a_cancelled_pull_aborts_the_window() {
    let runtime = Arc::new(runtime());
    let (mut batch, counters) = stalled_batch(&runtime, Ok(0));
    let token = Token::new();
    assert_eq!(
        batch
            .next(&runtime, Some(&token))
            .transpose()
            .map(Result::unwrap),
        Some(0)
    );
    let canceller = cancel_soon(&token);
    let (cancelled, mut batch) = within_a_second({
        let (runtime, token) = (Arc::clone(&runtime), token.clone());
        move || {
            let cancelled = matches!(
                batch.next(&runtime, Some(&token)),
                Err(VortexRdfError::Cancelled)
            );
            (cancelled, batch)
        }
    });
    assert!(cancelled, "the pull answered instead of stopping");
    canceller.join().unwrap();
    wait_until("every spawned probe to be dropped", || {
        counters.dropped() == counters.spawned()
    });
    assert_eq!(counters.finished(), 1, "an aborted probe finished");
    for token in [Some(&token), None] {
        assert!(matches!(batch.next(&runtime, token), Ok(None)));
    }
    let started = counters.spawned();
    assert!(
        started <= 3,
        "{started} probes spawned for a window of two: one after the cancel"
    );
}

/// A collect whose token is cancelled while it waits fails with the
/// cancel: the probes in its window are aborted and none of the rest is
/// spawned, the window having refilled once, when probe 0 answered.
#[test]
fn a_cancelled_collect_aborts_the_window() {
    let runtime = Arc::new(runtime());
    let counters = Counters::default();
    let token = Token::new();
    let canceller = cancel_soon(&token);
    let collected = within_a_second({
        let (runtime, counters, token) = (Arc::clone(&runtime), counters.clone(), token.clone());
        move || {
            Batch::collect(
                &runtime,
                Some(&token),
                &counters,
                (0..8).collect::<Vec<usize>>(),
                2,
                |counters, probe| stalled_probe(counters, Ok(0), probe),
            )
        }
    });
    assert!(
        matches!(collected, Err(VortexRdfError::Cancelled)),
        "{collected:?}"
    );
    canceller.join().unwrap();
    wait_until("every spawned probe to be dropped", || {
        counters.dropped() == counters.spawned()
    });
    assert_eq!(counters.finished(), 1, "an aborted probe finished");
    let started = counters.spawned();
    assert!(started <= 3, "{started} probes spawned for a window of two");
}

/// The answers of `outcomes` through a window of `lookahead`: probe `i`
/// yields to the runtime once for each probe after it before it answers,
/// so with several in the window the later probes finish first.
fn answered_through(
    runtime: &Runtime,
    outcomes: &[Result<usize, &'static str>],
    lookahead: usize,
    read: Read,
) -> Result<Vec<usize>, String> {
    let count = outcomes.len();
    let probes: Vec<(usize, Result<usize, &'static str>)> =
        outcomes.iter().copied().enumerate().collect();
    read.answers(
        runtime,
        &(),
        probes,
        lookahead,
        move |(), (index, outcome)| async move {
            for _ in index..count {
                tokio::task::yield_now().await;
            }
            outcome.map_err(|message| VortexRdfError::InvalidOperation(message.to_string()))
        },
    )
    .map_err(message)
}

/// A window of one runs the probes one at a time and answers as the whole
/// batch in the window does: the same answers, or the same first error.
#[test]
fn lookahead_one_answers_like_the_whole_batch() {
    let runtime = runtime();
    let answering: Vec<Result<usize, &'static str>> = (0..8).map(Ok).collect();
    let failing = vec![Ok(0), Err("probe 1"), Ok(2), Err("probe 3")];
    for read in Read::BOTH {
        assert_eq!(
            answered_through(&runtime, &answering, 1, read),
            Ok((0..8).collect()),
            "{read:?}"
        );
        assert_eq!(
            answered_through(&runtime, &answering, 1, read),
            answered_through(&runtime, &answering, answering.len(), read),
            "{read:?}"
        );
        assert_eq!(
            answered_through(&runtime, &failing, 1, read),
            Err("probe 1".to_string()),
            "{read:?}"
        );
        assert_eq!(
            answered_through(&runtime, &failing, 1, read),
            answered_through(&runtime, &failing, failing.len(), read),
            "{read:?}"
        );
    }
}
