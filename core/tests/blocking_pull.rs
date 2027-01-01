#![cfg(feature = "blocking")]

//! How a calling thread waits for a read: for one future, or for the next
//! item of a stream.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt};
use tokio::runtime::Handle;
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
