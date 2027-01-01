//! What the Java side holds by handle, each the address of a boxed native object: a store ([`store`]) and a
//! read's stream ([`Stream`], counted in [`OPEN_HANDLES`]).

use std::sync::atomic::{AtomicI64, Ordering};

use jni::sys::jlong;

use crate::engine::Store;
use crate::streams::{CodeStream, TermStream};

/// The store a handle addresses.
pub(crate) fn store<'a>(h: jlong) -> &'a Store {
    // SAFETY: the Java side passes only handles `open` returned, never after `close`, and `close` waits for the
    // calls in progress.
    unsafe { &*(h as *const Store) }
}

/// Native objects the Java side holds by handle and has not freed: term and code streams.
pub(crate) static OPEN_HANDLES: AtomicI64 = AtomicI64::new(0);

/// The native stream behind a Java read, its terms or its codes, which the Java side holds by handle: counted
/// in [`OPEN_HANDLES`] from [`open`](Self::open) to its drop.
pub(crate) enum Stream {
    Terms(TermStream),
    Codes(CodeStream),
}

impl Stream {
    /// Boxes the stream for the Java side; returns its handle.
    pub(crate) fn open(self) -> jlong {
        OPEN_HANDLES.fetch_add(1, Ordering::Relaxed);
        Box::into_raw(Box::new(self)) as jlong
    }

    /// The stream a handle addresses.
    ///
    /// # Safety
    ///
    /// `h` came from [`open`](Self::open), is not closed, and no other call uses it meanwhile.
    pub(crate) unsafe fn get<'a>(h: jlong) -> &'a mut Stream {
        // SAFETY: as the caller promises.
        unsafe { &mut *(h as *mut Stream) }
    }

    /// Frees a handle; `0` is a no-op.
    ///
    /// # Safety
    ///
    /// As for [`get`](Self::get), and nothing uses the handle afterwards.
    pub(crate) unsafe fn close(h: jlong) {
        if h != 0 {
            // SAFETY: as the caller promises.
            drop(unsafe { Box::from_raw(h as *mut Stream) });
        }
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        OPEN_HANDLES.fetch_sub(1, Ordering::Relaxed);
    }
}
