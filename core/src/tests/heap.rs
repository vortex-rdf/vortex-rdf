//! The test build's allocator, metered (#224): the allocator the crate
//! installs otherwise (mimalloc under the `mimalloc` feature, else the
//! system's), counting what each thread allocates, so a test reads how far
//! a piece of code grew the live heap at its peak ([`peak_growth`]), how
//! often it asked for zeroed memory ([`zeroed_allocations`]), or how often
//! it resized a block ([`resized_blocks`]): counts of what the code asked
//! for, the same under either allocator.

use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;

#[cfg(all(feature = "mimalloc", not(target_arch = "wasm32")))]
use mimalloc::MiMalloc as Inner;
#[cfg(not(all(feature = "mimalloc", not(target_arch = "wasm32"))))]
use std::alloc::System as Inner;

/// The bytes a thread holds of what it allocated since its meter started,
/// less what it freed, the most it held, how many of its allocations asked
/// for zeroed memory, and how many blocks it resized.
#[derive(Clone, Copy, Default)]
struct Meter {
    live: isize,
    peak: isize,
    zeroed: usize,
    resized: usize,
}

thread_local! {
    /// This thread's meter, while [`metered`] runs on it.
    static METER: Cell<Option<Meter>> = const { Cell::new(None) };
}

/// `delta` bytes on this thread's meter, beside what else `note` notes there,
/// when it runs one: none while the thread is torn down.
fn count(delta: isize, note: impl FnOnce(&mut Meter)) {
    let _ = METER.try_with(|cell| {
        if let Some(mut meter) = cell.get() {
            meter.live += delta;
            meter.peak = meter.peak.max(meter.live);
            note(&mut meter);
            cell.set(Some(meter));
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
            count(signed(layout.size()), |_| {});
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract, passed on.
        let ptr = unsafe { Inner.alloc_zeroed(layout) };
        if !ptr.is_null() {
            count(signed(layout.size()), |meter| meter.zeroed += 1);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract, passed on.
        unsafe { Inner.dealloc(ptr, layout) };
        count(-signed(layout.size()), |_| {});
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller's contract, passed on.
        let moved = unsafe { Inner.realloc(ptr, layout, new_size) };
        if !moved.is_null() {
            count(signed(new_size) - signed(layout.size()), |meter| {
                meter.resized += 1;
            });
        }
        moved
    }
}

#[global_allocator]
static GLOBAL: Metered = Metered;

/// What `f` returns, beside this thread's meter over its run. Other
/// threads' allocations are not counted.
fn metered<T>(f: impl FnOnce() -> T) -> (T, Meter) {
    METER.with(|meter| meter.set(Some(Meter::default())));
    let out = f();
    let meter = METER.with(Cell::take).unwrap_or_default();
    (out, meter)
}

/// What `f` returns, and the most the live heap grew by while it ran, in
/// bytes: what `f` allocated on this thread, less what it freed, at the
/// peak. Other threads' allocations are not counted.
pub(crate) fn peak_growth<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let (out, meter) = metered(f);
    (out, usize::try_from(meter.peak).unwrap_or(0))
}

/// What `f` returns, and how many of the allocations it made on this thread
/// asked for zeroed memory (a zeroed buffer, `vec![0; n]`). Other threads'
/// allocations are not counted.
pub(crate) fn zeroed_allocations<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let (out, meter) = metered(f);
    (out, meter.zeroed)
}

/// What `f` returns, and how many blocks it resized on this thread (a
/// `String` or a `Vec` grown past its room). Other threads' blocks are not
/// counted.
pub(crate) fn resized_blocks<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let (out, meter) = metered(f);
    (out, meter.resized)
}

/// A runtime that polls on the calling thread, whose allocations the
/// thread's meter then counts.
pub(crate) fn current_thread_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}
