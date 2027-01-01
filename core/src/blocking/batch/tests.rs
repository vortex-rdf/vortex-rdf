//! The order, the bound and the end of a batch, and who reads its probes,
//! whatever they read: here each is a future that a task runs, whose
//! completion order the test fixes with notifications, or an answer of the
//! calling thread. So which result the batch reports never depends on timing.
//! What a store's probes are is in `tests/probe_batches.rs`.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::Notify;

use super::*;
use crate::VortexRdfError;

/// Leaves every probe to a task.
fn to_tasks<P, T>(_: &P) -> Option<Result<T>> {
    None
}

fn failure(message: &str) -> VortexRdfError {
    VortexRdfError::InvalidOperation(message.to_string())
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

/// Every answer of a batch, or its failure's message.
type Answers<T> = std::result::Result<Vec<T>, String>;

fn answers<T>(batch: Batch<T>) -> Answers<T> {
    batch.collect::<Result<_>>().map_err(message)
}

/// The answers of `count` probes that finish in reverse input order, all of
/// them in the window: probe `i` waits for probe `i + 1` to finish, and fails
/// if `failing` holds it.
fn finishing_in_reverse(count: usize, failing: &'static [usize]) -> Answers<usize> {
    let finished: Arc<Vec<Notify>> = Arc::new((0..count).map(|_| Notify::new()).collect());
    answers(Batch::new(
        (0..count).collect(),
        count,
        to_tasks,
        move |probe| {
            let finished = Arc::clone(&finished);
            async move {
                if probe + 1 < count {
                    finished[probe + 1].notified().await;
                }
                finished[probe].notify_one();
                match failing.contains(&probe) {
                    true => Err(failure(&format!("probe {probe}"))),
                    false => Ok(probe),
                }
            }
        },
    ))
}

#[test]
fn answers_come_back_in_input_order_whatever_the_finishing_order() {
    assert_eq!(finishing_in_reverse(8, &[]), Ok((0..8).collect()));
}

#[test]
fn no_probes_answer_nothing() {
    let mut batch = Batch::new(vec![], 2, to_tasks, |probe: usize| async move { Ok(probe) });
    assert!(batch.next().is_none());
}

/// The batch answers the error of the first failing probe in input order,
/// not of the first to fail.
#[test]
fn the_first_failing_probe_in_input_order_is_the_one_reported() {
    for _ in 0..50 {
        assert_eq!(finishing_in_reverse(2, &[0, 1]), Err("probe 0".into()));
        assert_eq!(finishing_in_reverse(8, &[3, 5, 6]), Err("probe 3".into()));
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

/// How many of a batch's probes have started, and how many of its tasks are
/// over, be they finished or aborted.
#[derive(Default)]
struct Counters {
    started: AtomicUsize,
    dropped: Arc<AtomicUsize>,
}

impl Counters {
    fn started(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }

    /// Waits until `tasks` of them are over.
    fn wait_until_dropped(&self, tasks: usize) {
        wait_until("the tasks to be dropped", || {
            self.dropped.load(Ordering::SeqCst) == tasks
        });
    }
}

/// Eight probes read through a window of two, and their counters: the task of
/// the first runs `first`, and no other ever ends.
fn stalled<F>(first: fn() -> F) -> (Batch<usize>, Arc<Counters>)
where
    F: Future<Output = Result<usize>> + Send + 'static,
{
    let counters = Arc::new(Counters::default());
    let started = Arc::clone(&counters);
    let batch = Batch::new((0..8).collect(), 2, to_tasks, move |probe| {
        started.started.fetch_add(1, Ordering::SeqCst);
        // The guard rides with the future from its creation, so a task
        // aborted before its first poll is counted too.
        let guard = Dropped(Arc::clone(&started.dropped));
        async move {
            let _guard = guard;
            match probe {
                0 => first().await,
                _ => std::future::pending().await,
            }
        }
    });
    (batch, counters)
}

/// A batch whose first probe fails, by an error or a panic, is over: a probe
/// that never ends does not hold it up, the batch aborts it, and no other
/// starts. Every later pull answers nothing.
#[test]
fn a_failure_ends_the_batch() {
    let (mut batch, counters) = stalled(|| async { Err(failure("probe 0")) });
    let error = batch.next().and_then(Result::err).expect("probe 0 fails");
    assert_eq!(message(error), "probe 0");
    assert_eq!(counters.started(), 2);
    counters.wait_until_dropped(2);
    assert!(batch.next().is_none());

    let (mut batch, counters) = stalled(|| async { panic!("probe 0 panicked") });
    let raised = catch_unwind(AssertUnwindSafe(|| batch.next()));
    let raised = raised.expect_err("the panic reaches the caller");
    assert_eq!(panic_message(&*raised), "probe 0 panicked");
    assert_eq!(counters.started(), 2);
    counters.wait_until_dropped(2);
    assert!(batch.next().is_none());
}

/// So it is where the calling thread's own read fails, which the answer
/// before it comes ahead of, even one that a task still reads.
#[test]
fn a_failure_of_the_calling_thread_ends_the_batch() {
    for (panics, behind_a_task) in [(false, false), (true, false), (false, true), (true, true)] {
        let answer = move |probe: usize| match probe {
            1 if panics => panic!("probe 1"),
            1 => Err(failure("probe 1")),
            _ => Ok(probe),
        };
        let here = move |&probe: &usize| (probe > 0 || !behind_a_task).then(|| answer(probe));
        let mut batch = Batch::new((0..4).collect(), 4, here, move |probe| async move {
            answer(probe)
        });
        assert_eq!(batch.next().map(Result::unwrap), Some(0));
        let failure = match catch_unwind(AssertUnwindSafe(|| batch.next())) {
            Ok(answer) => message(answer.and_then(Result::err).expect("probe 1 fails")),
            Err(raised) => format!("panicked: {}", panic_message(&*raised)),
        };
        assert_eq!(
            failure,
            ["probe 1", "panicked: probe 1"][usize::from(panics)]
        );
        for _ in 0..2 {
            assert!(batch.next().is_none(), "an answer after {failure:?}");
        }
    }
}

/// A batch dropped after its first answer aborts the tasks that still run,
/// and starts no other probe.
#[test]
fn dropping_the_batch_aborts_its_tasks() {
    let (mut batch, counters) = stalled(|| async { Ok(0) });
    assert_eq!(batch.next().map(Result::unwrap), Some(0));
    assert_eq!(counters.started(), 2);
    drop(batch);
    counters.wait_until_dropped(2);
    assert_eq!(counters.started(), 2);
}

/// Nothing starts before the first pull. While a pull waits for a task, the
/// probes after it start, up to the window's bound, and an answer that is
/// there is handed out with no other started.
#[test]
fn a_pull_starts_probes_up_to_the_bound() {
    for (in_tasks, starts) in [
        (true, [3, 4, 5, 6, 7, 8, 8, 8]),
        (false, [1, 2, 3, 4, 5, 6, 7, 8]),
    ] {
        let started = Arc::new(AtomicUsize::new(0));
        let (here, tasks) = (Arc::clone(&started), Arc::clone(&started));
        let mut batch = Batch::new(
            (0..8).collect(),
            3,
            move |&probe| {
                (!in_tasks).then(|| {
                    here.fetch_add(1, Ordering::SeqCst);
                    Ok(probe)
                })
            },
            move |probe: usize| {
                tasks.fetch_add(1, Ordering::SeqCst);
                async move { Ok(probe) }
            },
        );
        let started = || started.load(Ordering::SeqCst);
        assert_eq!(started(), 0, "before the first pull");
        for (pull, starts) in starts.into_iter().enumerate() {
            assert_eq!(batch.next().map(Result::unwrap), Some(pull));
            assert_eq!(started(), starts, "after pull {pull}");
        }
        assert!(batch.next().is_none());
    }
}

/// Answers of the calling thread and of tasks come back in input order: the
/// task of the first probe waits for the third to start, which the calling
/// thread answers while it waits for the first.
#[test]
fn the_calling_thread_answers_while_it_waits_for_a_task() {
    let third = Arc::new(Notify::new());
    let here = Arc::clone(&third);
    let batch = Batch::new(
        (0..4).collect(),
        3,
        move |&probe| {
            (probe == 2).then(|| {
                here.notify_one();
                Ok(probe)
            })
        },
        move |probe| {
            let third = Arc::clone(&third);
            async move {
                match probe {
                    0 => third.notified().await,
                    2 => third.notify_one(),
                    _ => {}
                }
                Ok(probe)
            }
        },
    );
    assert_eq!(answers(batch), Ok(vec![0, 1, 2, 3]));
}

/// A probe with none to run beside it is read by the calling thread, which
/// would only wait for a task; of several, tasks read those that it does not
/// answer at once.
#[test]
fn a_probe_alone_is_read_by_the_calling_thread() {
    for (probes, lookahead, alone) in [(1, 8, true), (4, 1, true), (4, 0, true), (4, 2, false)] {
        let reader = |_: usize| async { Ok(std::thread::current().id()) };
        let batch = Batch::new((0..probes).collect(), lookahead, to_tasks, reader);
        for read_by in answers(batch).unwrap() {
            let here = read_by == std::thread::current().id();
            assert_eq!(here, alone, "{probes} probes, {lookahead} at a time");
        }
    }
}

/// Once the calling thread has taken its patience longer over its reads than
/// to hand them over, tasks make the rest. Each quick one makes up for some
/// of a slow one.
#[test]
fn the_calling_thread_falls_behind_only_so_far() {
    // How many of the reads it makes, each of which takes that long.
    let made_here = |reads: Vec<Duration>| {
        let (all, made) = (reads.len(), Arc::new(AtomicUsize::new(0)));
        let here = Arc::clone(&made);
        let read = move |&long: &Duration| {
            here.fetch_add(1, Ordering::SeqCst);
            let since = Instant::now();
            while since.elapsed() < long {
                std::hint::spin_loop();
            }
            Some(Ok(()))
        };
        let batch = Batch::new(reads, 2, read, |_| async { Ok(()) });
        assert_eq!(answers(batch).map(|answers| answers.len()), Ok(all));
        made.load(Ordering::SeqCst)
    };
    // The machine can hold up any read, so these are the most of them.
    assert!(made_here(vec![HAND_OVER + PATIENCE; 10]) <= 2);
    assert!(made_here(vec![HAND_OVER * 3; 100]) <= 11);
    // And this is the number of a round that it does not.
    let slow_ones_apart = || {
        let quick = [Duration::ZERO; 30];
        (0..3)
            .flat_map(|_| [PATIENCE].into_iter().chain(quick))
            .collect()
    };
    assert!((0..100).any(|_| made_here(slow_ones_apart()) == 93));
}

/// A window of one, as which a lookahead of zero is read, answers as the
/// whole batch in the window does: the same answers, or the same first error.
#[test]
fn lookahead_one_answers_like_the_whole_batch() {
    // Each probe yields once for each after it, so the later ones in the
    // window finish first.
    let through = |lookahead, failing: &'static [usize]| {
        let read = move |probe| async move {
            for _ in probe..8 {
                tokio::task::yield_now().await;
            }
            match failing.contains(&probe) {
                true => Err(failure(&format!("probe {probe}"))),
                false => Ok(probe),
            }
        };
        answers(Batch::new((0..8).collect(), lookahead, to_tasks, read))
    };
    for lookahead in [0, 1, 8] {
        assert_eq!(through(lookahead, &[]), Ok((0..8).collect()));
        assert_eq!(through(lookahead, &[1, 3]), Err("probe 1".into()));
    }
}
