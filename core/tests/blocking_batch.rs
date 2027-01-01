#![cfg(feature = "blocking")]

//! A batch of probes, answered whole or one answer per pull through its
//! driver.
//!
//! Each probe is a future whose completion order the test fixes with
//! notifications, so which result the batch reports never depends on timing.

use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use vortex_rdf_core::VortexRdfError;

use vortex_rdf_core::blocking::Batch;

/// How a test reads a batch: pulled one answer at a time until it ends
/// ([`Batch::spawn`], an iterator), or collected whole ([`Batch::collect`]).
#[derive(Clone, Copy, Debug)]
enum Read {
    Pulled,
    Collected,
}

impl Read {
    const BOTH: [Read; 2] = [Read::Pulled, Read::Collected];

    /// The answers of `task` over `probes` through a window of `lookahead`,
    /// or the error of the first failing probe in input order, the last one
    /// pulled.
    fn answers<S, P, F, Fut, T>(
        self,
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
            Read::Pulled => Batch::spawn(shared, probes, lookahead, task).collect(),
            Read::Collected => Batch::collect(shared, probes, lookahead, task),
        }
    }
}

/// `count` probes that finish in reverse input order, all of them in the
/// window: probe `i` waits for probe `i + 1` to finish, then answers
/// `outcomes[i]`. An error comes back as its message.
fn finishing_in_reverse(
    outcomes: Vec<Result<usize, &'static str>>,
    read: Read,
) -> Result<Vec<usize>, String> {
    let count = outcomes.len();
    let finished: Arc<Vec<Notify>> = Arc::new((0..count).map(|_| Notify::new()).collect());
    let probes: Vec<(usize, Result<usize, &'static str>)> =
        outcomes.into_iter().enumerate().collect();
    read.answers(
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

/// A caught panic's message.
fn panic_message(raised: &(dyn Any + Send)) -> &str {
    raised
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| raised.downcast_ref::<String>().map(String::as_str))
        .unwrap_or_default()
}

#[test]
fn answers_come_back_in_input_order_whatever_the_finishing_order() {
    for read in Read::BOTH {
        let answers = finishing_in_reverse((0..8).map(Ok).collect(), read);
        assert_eq!(answers, Ok((0..8).collect()), "{read:?}");
    }
}

#[test]
fn no_probes_answer_nothing() {
    for read in Read::BOTH {
        let answers = read.answers(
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
    for read in Read::BOTH {
        for _ in 0..50 {
            let answers = finishing_in_reverse(vec![Err("probe 0"), Err("probe 1")], read);
            assert_eq!(answers, Err("probe 0".to_string()), "{read:?}");
        }
    }
}

#[test]
fn the_lowest_failing_index_is_reported_when_later_probes_fail_first() {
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
            let answers = finishing_in_reverse(outcomes, read);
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
    for read in Read::BOTH {
        let dropped = Arc::new(AtomicUsize::new(0));
        let error = read
            .answers(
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
    for read in Read::BOTH {
        let dropped = Arc::new(AtomicUsize::new(0));
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            read.answers(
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
        let raised = outcome.expect_err("the panic reaches the caller");
        assert_eq!(panic_message(&*raised), "probe 0 panicked", "{read:?}");
        wait_until("the three pending probes to be aborted", || {
            dropped.load(Ordering::SeqCst) == 3
        });
    }
}

/// A failure is a batch's last answer, be it a probe's error or its panic:
/// the driver stops at it, and every later pull answers nothing, though the
/// probes after it would answer.
#[test]
fn nothing_is_answered_after_a_failure() {
    for panics in [false, true] {
        let mut batch = Batch::spawn(
            &(),
            (0..4).collect::<Vec<usize>>(),
            1,
            move |(), probe| async move {
                match probe {
                    1 if panics => panic!("probe 1"),
                    1 => Err(VortexRdfError::InvalidOperation("probe 1".to_string())),
                    _ => Ok(probe),
                }
            },
        );
        assert_eq!(batch.next().map(Result::unwrap), Some(0));
        let failure = match catch_unwind(AssertUnwindSafe(|| batch.next())) {
            Ok(answer) => message(answer.and_then(Result::err).expect("probe 1 fails")),
            Err(raised) => format!("panicked: {}", panic_message(&*raised)),
        };
        let expected = if panics {
            "panicked: probe 1"
        } else {
            "probe 1"
        };
        assert_eq!(failure, expected);
        for _ in 0..2 {
            assert!(batch.next().is_none(), "an answer after {expected:?}");
        }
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
fn stalled_batch(first: Result<usize, &'static str>) -> (Batch<usize>, Counters) {
    let counters = Counters::default();
    let batch = Batch::spawn(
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
    let (mut batch, counters) = stalled_batch(Ok(0));
    assert_eq!(batch.next().map(Result::unwrap), Some(0));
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
    let (mut batch, counters) = stalled_batch(Err("probe 0"));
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
    let error = batch.next().and_then(Result::err).expect("probe 0 fails");
    assert_eq!(message(error), "probe 0");
    assert!(batch.next().is_none());
}

/// Collected, such a batch keeps to its window too: the first probe's
/// failure is the batch's, with two probes ever spawned through a window of
/// two and the second dropped unfinished.
#[test]
fn a_collected_failure_starts_none_of_the_rest() {
    let counters = Counters::default();
    let error = Batch::collect(
        &counters,
        (0..8).collect::<Vec<usize>>(),
        2,
        |counters, probe| stalled_probe(counters, Err("probe 0"), probe),
    )
    .expect_err("probe 0 fails");
    assert_eq!(message(error), "probe 0");
    assert_eq!(counters.spawned(), 2, "the window holds two probes");
    wait_until("both spawned probes to be dropped", || {
        counters.dropped() == 2
    });
    assert_eq!(counters.finished(), 1, "an aborted probe finished");
}

/// Between pulls the driver keeps the window full until the answers
/// waiting fill their channel: with a window of two over probes that
/// answer at once, it spawns four (two answers in the channel, one in its
/// hand, one in the window) and no more until a pull takes an answer.
#[test]
fn the_window_refills_between_pulls_up_to_its_bound() {
    let spawned = Arc::new(AtomicUsize::new(0));
    let batch = Batch::spawn(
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
    let answers: Vec<usize> = batch.map(Result::unwrap).collect();
    assert_eq!(answers, (0..8).collect::<Vec<_>>());
}

/// The answers of `outcomes` through a window of `lookahead`: probe `i`
/// yields to the runtime once for each probe after it before it answers,
/// so with several in the window the later probes finish first.
fn answered_through(
    outcomes: &[Result<usize, &'static str>],
    lookahead: usize,
    read: Read,
) -> Result<Vec<usize>, String> {
    let count = outcomes.len();
    let probes: Vec<(usize, Result<usize, &'static str>)> =
        outcomes.iter().copied().enumerate().collect();
    read.answers(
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

/// A window of one, as which a lookahead of zero is read, runs the probes one
/// at a time and answers as the whole batch in the window does: the same
/// answers, or the same first error.
#[test]
fn lookahead_one_answers_like_the_whole_batch() {
    let answering: Vec<Result<usize, &'static str>> = (0..8).map(Ok).collect();
    let failing = vec![Ok(0), Err("probe 1"), Ok(2), Err("probe 3")];
    for read in Read::BOTH {
        for (outcomes, expected) in [
            (&answering, Ok((0..8).collect())),
            (&failing, Err("probe 1".to_string())),
        ] {
            for lookahead in [0, 1, outcomes.len()] {
                assert_eq!(
                    answered_through(outcomes, lookahead, read),
                    expected,
                    "{read:?} through {lookahead}"
                );
            }
        }
    }
}
