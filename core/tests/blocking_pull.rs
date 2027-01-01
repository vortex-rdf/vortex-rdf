#![cfg(feature = "blocking")]

//! How a calling thread waits for a read: for one future, or for the next
//! item of a stream.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt};
use tokio::runtime::{Builder, Handle, Id};
use tokio::sync::Notify;

use vortex_rdf_core::VortexRdfError;
use vortex_rdf_core::blocking::{block_on, pull_next};

/// The calling thread polls the future itself, in no task but within the
/// bindings' runtime, which every call shares, and waits as long as the
/// future does.
#[test]
fn the_calling_thread_drives_the_future() {
    let here = std::thread::current().id();
    let polled = || async {
        (
            std::thread::current().id(),
            tokio::task::try_id(),
            Handle::current().id(),
        )
    };
    let (thread, task, runtime) = block_on(pin!(polled()));
    assert_eq!((thread, task), (here, None));
    let elsewhere = std::thread::spawn(move || block_on(pin!(async { Handle::current().id() })));
    assert_eq!(elsewhere.join().unwrap(), runtime);

    let release = Arc::new(Notify::new());
    let started = Instant::now();
    let notifier = std::thread::spawn({
        let release = Arc::clone(&release);
        move || {
            std::thread::sleep(Duration::from_millis(50));
            release.notify_one();
        }
    });
    block_on(pin!(release.notified()));
    assert!(
        started.elapsed() >= Duration::from_millis(50),
        "the call returned before its future was notified"
    );
    notifier.join().unwrap();
}

/// The runtime the calling thread is in, if any.
fn current() -> Option<Id> {
    Handle::try_current().ok().map(|runtime| runtime.id())
}

/// The runtime a call waits in.
fn called_in() -> Option<Id> {
    block_on(pin!(async { current() }))
}

/// A thread's first call enters the bindings' runtime for as long as the
/// thread lives, and no later call enters it again: one made inside another
/// would panic if it did.
#[test]
fn a_thread_enters_the_runtime_once() {
    let thread = std::thread::spawn(|| {
        assert_eq!(current(), None);
        let runtime = called_in();
        assert!(runtime.is_some());
        assert_eq!(current(), runtime, "the call left the runtime");
        assert_eq!(block_on(pin!(async { called_in() })), runtime);
    });
    thread.join().unwrap();
}

/// A thread that is in another runtime, as one of its blocking threads is,
/// still waits in the bindings' runtime, and each call gives it back to its
/// own.
#[test]
fn a_thread_of_another_runtime_goes_back_to_it() {
    let bindings = std::thread::spawn(called_in).join().unwrap();
    let other = Builder::new_multi_thread().build().unwrap();
    let id = Some(other.handle().id());
    let calls = other.spawn_blocking(move || {
        assert_eq!(current(), id);
        [called_in(), current(), called_in(), current()]
    });
    let calls = futures::executor::block_on(calls).unwrap();
    assert_eq!(calls, [bindings, id, bindings, id]);
}

/// A thread that has called before must not call from inside another runtime,
/// where a wide read could wait for tasks that nothing runs. A debug build
/// catches it, so a test shows that code makes no call by running it inside a
/// runtime.
#[cfg(debug_assertions)]
#[test]
fn a_call_inside_another_runtime_is_caught() {
    let call = std::thread::spawn(|| {
        called_in();
        let other = Builder::new_current_thread().build().unwrap();
        other.block_on(async { called_in() })
    });
    assert!(call.join().is_err(), "the call was let through");
}

/// What a call reads may run an executor of its own on the calling thread, as
/// Vortex does to open a file from a buffer.
#[test]
fn a_call_may_run_another_executor() {
    let opened = block_on(pin!(async { futures::executor::block_on(async { 1 }) }));
    assert_eq!(opened, 1);
}

/// A stream gives its items in order, each pulled on the calling thread, and
/// its end drops it: the slot is empty, and every later pull answers `None`.
#[test]
fn a_stream_is_pulled_to_its_end() {
    let items = stream::iter([1, 2]).map(|item| Ok((item, tokio::task::try_id())));
    let mut slot = Some(items);
    for item in [1, 2] {
        assert!(matches!(pull_next(&mut slot), Ok(Some((pulled, None))) if pulled == item));
        assert!(slot.is_some(), "item {item} dropped the stream");
    }
    for _ in 0..2 {
        assert!(matches!(pull_next(&mut slot), Ok(None)));
        assert!(slot.is_none(), "the stream outlived its end");
    }
}

/// An error and a panic end a stream too, though it has an item left: the
/// pull gives the error, or re-raises the panic, having dropped the stream,
/// and every later pull answers `None`.
#[test]
fn an_error_or_a_panic_drops_the_stream() {
    let failing = [
        Err(VortexRdfError::InvalidInput("unreadable".into())),
        Ok(2),
    ];
    let mut slot = Some(stream::iter(failing));
    assert!(matches!(
        pull_next(&mut slot),
        Err(VortexRdfError::InvalidInput(message)) if message == "unreadable"
    ));
    assert!(slot.is_none(), "the stream outlived its error");
    assert!(matches!(pull_next(&mut slot), Ok(None)));

    let mut slot = Some(stream::iter([1, 2]).map(|item| match item {
        1 => panic!("item 1 panicked"),
        item => Ok(item),
    }));
    let raised = catch_unwind(AssertUnwindSafe(|| pull_next(&mut slot)))
        .expect_err("the panic reaches the caller");
    assert_eq!(raised.downcast_ref(), Some(&"item 1 panicked"));
    assert!(slot.is_none(), "the stream outlived its panic");
    assert!(matches!(pull_next(&mut slot), Ok(None)));
}
