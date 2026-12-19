//! The test build's allocator, metered (#224): the allocator the crate
//! installs otherwise (mimalloc under the `mimalloc` feature, else the
//! system's), counting what each thread allocates, so a test reads how far
//! a piece of code grew the live heap at its peak ([`peak_growth`]): a
//! count of what the code asked for, the same under either allocator.

use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;

#[cfg(all(feature = "mimalloc", not(target_arch = "wasm32")))]
use mimalloc::MiMalloc as Inner;
#[cfg(not(all(feature = "mimalloc", not(target_arch = "wasm32"))))]
use std::alloc::System as Inner;

/// The bytes a thread holds of what it allocated since its meter started,
/// less what it freed, and the most it held.
#[derive(Clone, Copy)]
struct Meter {
    live: isize,
    peak: isize,
}

thread_local! {
    /// This thread's meter, while [`peak_growth`] runs on it.
    static METER: Cell<Option<Meter>> = const { Cell::new(None) };
}

/// `delta` bytes on this thread's meter, when it runs one: none while the
/// thread is torn down.
fn count(delta: isize) {
    let _ = METER.try_with(|meter| {
        if let Some(Meter { live, peak }) = meter.get() {
            let live = live + delta;
            meter.set(Some(Meter {
                live,
                peak: peak.max(live),
            }));
        }
    });
}

/// The byte count of `size`, for the meter.
fn signed(size: usize) -> isize {
    isize::try_from(size).unwrap_or(isize::MAX)
}

struct Metered;

// SAFETY: every call goes to `Inner` as made; the count beside it allocates
// nothing.
unsafe impl GlobalAlloc for Metered {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract, passed on.
        let ptr = unsafe { Inner.alloc(layout) };
        if !ptr.is_null() {
            count(signed(layout.size()));
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract, passed on.
        let ptr = unsafe { Inner.alloc_zeroed(layout) };
        if !ptr.is_null() {
            count(signed(layout.size()));
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract, passed on.
        unsafe { Inner.dealloc(ptr, layout) };
        count(-signed(layout.size()));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller's contract, passed on.
        let moved = unsafe { Inner.realloc(ptr, layout, new_size) };
        if !moved.is_null() {
            count(signed(new_size) - signed(layout.size()));
        }
        moved
    }
}

#[global_allocator]
static GLOBAL: Metered = Metered;

/// What `f` returns, and the most the live heap grew by while it ran, in
/// bytes: what `f` allocated on this thread, less what it freed, at the
/// peak. Other threads' allocations are not counted.
pub(crate) fn peak_growth<T>(f: impl FnOnce() -> T) -> (T, usize) {
    METER.with(|meter| meter.set(Some(Meter { live: 0, peak: 0 })));
    let out = f();
    let peak = METER.with(Cell::take).map_or(0, |meter| meter.peak);
    (out, usize::try_from(peak).unwrap_or(0))
}
