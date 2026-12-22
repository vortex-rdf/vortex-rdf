//! A wide in-memory compare shared out over the host's cores. Its selection
//! is cut into morsels of at most [`MORSEL_ROWS`] rows in base order
//! ([`RowSelection::split`]), which the calling thread and the helper
//! threads it leases take one at a time until none is left; the answers
//! come back in morsel order, so that joined they are the one-thread
//! compare's: a mask scan's masks ([`spread_mask`]), the typed loop's ids
//! ([`spread_ids`]).
//!
//! A file-backed scan spreads its splits over the runtime's workers; an
//! in-memory base has no splits, and its compares run synchronously under
//! their readers (a pending residual's count, window or rows), so the
//! helpers are scoped threads of the call rather than runtime tasks: a
//! compare borrows the base, its selection and its equalities, and is over
//! before it returns. A helper has none of its caller's thread-locals: what
//! a morsel's compare records there (`observe!`) or reads (a test hook) is
//! the helper's own.
//!
//! A morsel is a slice of the base, so a mask scan of every row, spread,
//! gives up the compare of the whole base on its encodings that it runs
//! alone (`compares_whole` in the residual's walk); the gates below were
//! measured with that cost. The typed loop reads a morsel's rows as it reads
//! the base's.
//!
//! The threads come from one budget for the process, the host's cores
//! ([`THREADS`]), and only a compare running alone leases helpers: queries
//! running at once keep the cores busy with more than their compares, which
//! the budget does not see, and a spread compare costs more CPU than one on
//! a thread. A wide compare's caller counts its thread in whether or not
//! one is free. Finding no other compare running, it answers a first piece
//! alone ([`FIRST_PIECE_PART`]), in which compares starting with it count
//! in, then leases up to [`MAX_HELPERS`] of the threads but its own if none
//! has. Else it answers the rest itself, as one more piece, but a mask scan
//! of every row of the base compares the whole base again instead, on its
//! encodings ([`Scan::whole_again`]). A compare starting while another runs
//! stays on its caller's thread, and where that takes more threads than the
//! host has, a helper of the spread one hands its thread back between
//! morsels ([`Lease::hand_back_spare`]). A host of one core (wasm), or a
//! process run with `VORTEX_RDF_SPREAD=0`, never starts a helper.

use std::sync::LazyLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use vortex_buffer::{Buffer, BufferMut};
use vortex_mask::Mask;

use crate::error::Result;
use crate::io::read::available_parallelism;
use crate::observe::observe;
use crate::store::view::selection::{RowSelection, SelectedRows};

/// The rows of a morsel. Fixed rather than the base's chunks, so that a
/// column of one chunk (a dictionary-encoded predicate column) spreads
/// too, and enough that comparing a morsel outweighs taking it.
pub(crate) const MORSEL_ROWS: usize = 1 << 17;

/// The morsels a mask scan of one equality spreads from: sixteen, two
/// million rows. Such a scan is bound by memory more than by the cores:
/// over a million rows it takes 0.4 to 0.9 ms on one thread and from 0.8 to
/// 1.2 times that spread, so short of this gate starting and joining the
/// helpers costs about what they save. The scan compares its columns one
/// after another, so one of more equalities spreads from this many morsels
/// divided by them, rounded up ([`mask_scan_min_morsels`]), and from two at
/// least ([`Scan::min_morsels`]): eight for two, six for three, two for
/// eight or more.
pub(crate) const MASK_SCAN_MIN_MORSELS: usize = 16;

/// The morsels the typed loop spreads from: four, half a million rows,
/// which it tests for two equalities in 0.7 to 0.9 ms on one thread and in
/// about 0.6 times that spread.
pub(crate) const TYPED_LOOP_MIN_MORSELS: usize = 4;

/// The morsels a mask scan of `equalities` spreads from
/// ([`MASK_SCAN_MIN_MORSELS`] divided by them, rounded up).
pub(crate) fn mask_scan_min_morsels(equalities: usize) -> usize {
    MASK_SCAN_MIN_MORSELS.div_ceil(equalities.max(1))
}

/// The mask of `selection`'s rows (of a base of `base_len` rows) that `mask`
/// answers, for a mask scan of `equalities`: from
/// [`mask_scan_min_morsels`]'s morsels, each morsel masked apart
/// ([`spread`]) and the masks joined in morsel order.
pub(crate) fn spread_mask(
    selection: &RowSelection,
    base_len: usize,
    equalities: usize,
    mask: impl Fn(&RowSelection) -> Result<Mask> + Sync,
) -> Result<Mask> {
    let masks = spread(selection, base_len, Scan::Mask(equalities), mask)
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    match <[Mask; 1]>::try_from(masks) {
        Ok([mask]) => Ok(mask),
        Err(masks) => Ok(Mask::concat(masks.iter())?),
    }
}

/// The ids of `selection`'s rows (of a base of `base_len` rows) that `ids`
/// answers, for the typed loop: from [`TYPED_LOOP_MIN_MORSELS`] morsels,
/// each morsel tested apart ([`spread`]) and the ids joined in base order.
pub(crate) fn spread_ids(
    selection: &RowSelection,
    base_len: usize,
    ids: impl Fn(&RowSelection) -> Vec<u64> + Sync,
) -> Buffer<u64> {
    let parts = spread(selection, base_len, Scan::Typed, ids);
    let mut joined = BufferMut::with_capacity(parts.iter().map(Vec::len).sum());
    for part in parts {
        joined.extend_from_slice(&part);
    }
    joined.freeze()
}

/// The compare a spread runs on each morsel, which sets how wide a
/// selection spreads ([`min_morsels`](Self::min_morsels)) and what a caller
/// left alone after its first piece answers
/// ([`whole_again`](Self::whole_again)).
#[derive(Clone, Copy, Debug)]
enum Scan {
    /// A mask scan of this many equalities.
    Mask(usize),
    /// The typed loop.
    Typed,
}

impl Scan {
    /// The morsels a selection spreads from, two at least: one morsel has
    /// no other to share out.
    fn min_morsels(self) -> usize {
        match self {
            Scan::Mask(equalities) => mask_scan_min_morsels(equalities),
            Scan::Typed => TYPED_LOOP_MIN_MORSELS,
        }
        .max(2)
    }

    /// Whether a caller left alone after its first piece compares
    /// `selection` whole again rather than its rest: a mask scan of every
    /// row of the base, which it compares on the base's encodings where a
    /// piece, a slice, decodes them. The typed loop reads a piece's rows as
    /// it reads the base's.
    fn whole_again(self, selection: &RowSelection, base_len: usize) -> bool {
        matches!(self, Scan::Mask(_))
            && matches!(selection.as_rows(base_len), SelectedRows::Run(run) if run == (0..base_len))
    }
}

/// The most helpers a compare leases: seven, eight threads with its
/// caller's. Helpers start one after another, at tens of microseconds
/// each, and a scan bound by memory gains little from more, so a host of
/// more cores leaves the rest to its queries' other work.
pub(crate) const MAX_HELPERS: usize = 7;

/// The part of a morsel a compare's caller answers alone before leasing
/// helpers: a quarter, 32,768 rows, about 15 to 30 µs of a mask scan and 45
/// to 55 µs of the typed loop, in which compares starting with it count in.
/// A whole morsel kept compares started together apart no better, and
/// slowed a lone compare by a tenth.
pub(crate) const FIRST_PIECE_PART: usize = 4;

/// The name of a helper thread.
const HELPER_NAME: &str = "vortex-rdf-compare";

/// The threads of the process's wide compares: the host's cores, or the
/// caller's alone in a process run with `VORTEX_RDF_SPREAD=0`.
static THREADS: LazyLock<Budget> = LazyLock::new(|| {
    let threads = match std::env::var("VORTEX_RDF_SPREAD").as_deref() {
        Ok("0") => 1,
        _ => available_parallelism(),
    };
    Budget::new(threads)
});

/// `work`'s answers over `selection`, a selection of a base of `base_len`
/// rows, in base order: one answer, over the whole selection, when it holds
/// fewer rows than `scan` spreads from ([`Scan::min_morsels`]), or its
/// caller finds another compare running or no thread but its own in the
/// process's threads ([`THREADS`]); else its first piece's
/// ([`FIRST_PIECE_PART`]), then one a morsel ([`MORSEL_ROWS`]) of the
/// rest, in morsel order, each answered by the caller or by one of the
/// helpers it leased; where a compare started meanwhile, one over the rest
/// instead, or one over the whole selection again
/// ([`Scan::whole_again`]). A helper's panic resumes on the caller.
fn spread<T: Send>(
    selection: &RowSelection,
    base_len: usize,
    scan: Scan,
    work: impl Fn(&RowSelection) -> T + Sync,
) -> Vec<T> {
    #[cfg(test)]
    if let Some((rows, helpers)) = crate::store::test_hooks::forced_spread() {
        let own = Budget::new(helpers + 1);
        return spread_over(&own, rows.max(1), selection, base_len, scan, work);
    }
    spread_over(&THREADS, MORSEL_ROWS, selection, base_len, scan, work)
}

/// [`spread`] in morsels of `morsel_rows` rows, its threads taken from
/// `budget`.
fn spread_over<T: Send>(
    budget: &Budget,
    morsel_rows: usize,
    selection: &RowSelection,
    base_len: usize,
    scan: Scan,
    work: impl Fn(&RowSelection) -> T + Sync,
) -> Vec<T> {
    // A range reaching past the base holds fewer rows than its length.
    let rows = match selection.as_rows(base_len) {
        SelectedRows::Run(run) => run.len(),
        SelectedRows::Ids(ids) => ids.len(),
    };
    if rows < scan.min_morsels().saturating_mul(morsel_rows) {
        return vec![work(selection)];
    }
    let mut lease = budget.enter();
    if lease.spare == 0 {
        return vec![work(selection)];
    }
    let first_rows = (morsel_rows / FIRST_PIECE_PART).max(1);
    let first = work(&selection.window(0, first_rows, base_len));
    let rest = selection.window(first_rows, usize::MAX, base_len);
    let morsels = rest.split(rest.len(base_len).div_ceil(morsel_rows), base_len);
    if lease.lease_helpers(morsels.len().saturating_sub(1)) == 0 {
        return if scan.whole_again(selection, base_len) {
            vec![work(selection)]
        } else {
            vec![first, work(&rest)]
        };
    }
    observe!(CompareSpread(morsels.len()));
    // Each thread takes the next morsel until none is left, keeping its
    // answers beside their morsels' places; a helper stops early, between
    // morsels, to hand its thread to a caller arriving after the lease.
    let next = AtomicUsize::new(0);
    let take = |helper: bool| {
        let mut answered = Vec::new();
        loop {
            if helper && lease.hand_back_spare() {
                return answered;
            }
            let at = next.fetch_add(1, Ordering::Relaxed);
            let Some(morsel) = morsels.get(at) else {
                return answered;
            };
            answered.push((at, work(morsel)));
        }
    };
    let mut answered = thread::scope(|scope| {
        // A helper that fails to start leaves its morsels to the others.
        let helpers: Vec<_> = (0..lease.helpers)
            .filter_map(|_| {
                thread::Builder::new()
                    .name(HELPER_NAME.into())
                    .spawn_scoped(scope, || take(true))
                    .ok()
            })
            .collect();
        let mut answered = take(false);
        for helper in helpers {
            match helper.join() {
                Ok(theirs) => answered.extend(theirs),
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
        answered
    });
    answered.sort_unstable_by_key(|&(at, _)| at);
    std::iter::once(first)
        .chain(answered.into_iter().map(|(_, answer)| answer))
        .collect()
}

/// The threads compares share, and how many of them compares hold.
struct Budget {
    threads: usize,
    busy: AtomicUsize,
}

impl Budget {
    const fn new(threads: usize) -> Self {
        Self {
            threads,
            busy: AtomicUsize::new(0),
        }
    }

    /// The caller's thread, held from now whether or not one is free, until
    /// the lease drops.
    fn enter(&self) -> Lease<'_> {
        // A count guarding no data of its own: no ordering past its own.
        let others = self.busy.fetch_add(1, Ordering::Relaxed);
        Lease {
            budget: self,
            spare: match others {
                0 => self.threads.saturating_sub(1).min(MAX_HELPERS),
                _ => 0,
            },
            helpers: 0,
            handed_back: AtomicUsize::new(0),
        }
    }
}

/// The threads a compare holds of a [`Budget`], its caller's and `helpers`
/// helpers, less those `handed_back` early, handed back when dropped.
struct Lease<'a> {
    budget: &'a Budget,
    /// The helpers the lease may yet take: every thread of the budget but
    /// its caller's, [`MAX_HELPERS`] at most, where the caller found no
    /// other compare running, else none.
    spare: usize,
    helpers: usize,
    handed_back: AtomicUsize,
}

impl Lease<'_> {
    /// Up to `want` of the [`spare`](Self::spare) helpers, leased only while
    /// the caller's is still the one thread held, none once another compare
    /// has counted in: all the lease's helpers.
    fn lease_helpers(&mut self, want: usize) -> usize {
        let helpers = std::mem::take(&mut self.spare).min(want);
        let busy = &self.budget.busy;
        if helpers > 0
            && busy
                .compare_exchange(1, 1 + helpers, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            self.helpers = helpers;
        }
        self.helpers
    }

    /// Whether a helper of this lease hands its thread back to the budget,
    /// as one does while the compares hold more threads than it has: a
    /// caller arriving after the helpers were leased, finding every thread
    /// held, makes them hold one too many, and the first helper to ask
    /// makes room for it.
    fn hand_back_spare(&self) -> bool {
        let budget = self.budget;
        let handed = budget
            .busy
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |busy| {
                (busy > budget.threads).then(|| busy - 1)
            })
            .is_ok();
        if handed {
            self.handed_back.fetch_add(1, Ordering::Relaxed);
        }
        handed
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let held = 1 + self.helpers - *self.handed_back.get_mut();
        self.budget.busy.fetch_sub(held, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests;
