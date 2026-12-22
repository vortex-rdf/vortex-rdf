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
mod tests {
    use std::collections::HashSet;
    use std::sync::{Condvar, Mutex};
    use std::thread::ThreadId;
    use std::time::Duration;

    use vortex_buffer::Buffer;

    use super::*;
    use crate::observe::{Event, Recorder};
    use crate::store::test_hooks::ForcedSpread;

    /// The rows of a morsel in these tests.
    const ROWS: usize = 4_096;

    /// A lease of `budget`'s caller's thread and up to `want` helpers.
    fn leased(budget: &Budget, want: usize) -> Lease<'_> {
        let mut lease = budget.enter();
        lease.lease_helpers(want);
        lease
    }

    /// The base rows `selection` covers out of `base_len`, every one listed.
    fn ids(selection: &RowSelection, base_len: usize) -> Vec<u64> {
        selection.filter_rows(base_len, |_| true)
    }

    /// A run of `morsels` morsels' rows spread over `budget`, each thread
    /// waiting in its first morsel until `threads` hold one, so that none
    /// can answer the rest alone: the answers, checked to join into the run
    /// in base order, and the threads that took a morsel.
    fn spread_waiting(budget: &Budget, morsels: usize, threads: usize) -> (Vec<Vec<u64>>, usize) {
        let base_len = morsels * ROWS;
        let selection = RowSelection::Range(0..base_len as u64);
        let started = (Mutex::new(HashSet::<ThreadId>::new()), Condvar::new());
        let parts = spread_over(budget, ROWS, &selection, base_len, Scan::Typed, |part| {
            let (taken, all_in) = &started;
            let first_piece = ids(part, base_len)[0] == 0;
            if !first_piece && taken.lock().unwrap().insert(std::thread::current().id()) {
                all_in.notify_all();
                let (taken, waited) = all_in
                    .wait_timeout_while(taken.lock().unwrap(), Duration::from_secs(30), |t| {
                        t.len() < threads
                    })
                    .unwrap();
                assert!(!waited.timed_out(), "{} threads took a morsel", taken.len());
            }
            ids(part, base_len)
        });
        assert_eq!(parts.concat(), ids(&selection, base_len));
        (parts, started.0.into_inner().unwrap().len())
    }

    /// A run of ten morsels' rows and a half is answered first in a quarter
    /// morsel, then in eleven morsels of at most a morsel's rows each,
    /// covering it in base order.
    #[test]
    fn a_wide_run_is_answered_in_a_first_piece_then_in_morsels() {
        let base_len = 100_000;
        let selection = RowSelection::Range(1_000..1_000 + 21 * ROWS as u64 / 2);
        let rec = Recorder::start();
        let parts = spread_over(
            &Budget::new(4),
            ROWS,
            &selection,
            base_len,
            Scan::Typed,
            |part| ids(part, base_len),
        );
        assert_eq!(rec.events(), vec![Event::CompareSpread(11)]);
        assert_eq!(parts[0].len(), ROWS / 4, "the first piece");
        assert_eq!(parts.len(), 1 + 11);
        assert!(parts.iter().all(|part| part.len() <= ROWS));
        assert_eq!(parts.concat(), ids(&selection, base_len));
    }

    /// An id list is answered in slices of itself, in order.
    #[test]
    fn an_id_list_is_answered_in_slices_of_it() {
        let all: Buffer<u64> = Buffer::from_iter((0..30_000).map(|i| i * 3));
        let selection = RowSelection::Ids(all.clone());
        let parts = spread_over(
            &Budget::new(3),
            ROWS,
            &selection,
            90_000,
            Scan::Typed,
            |part| ids(part, 90_000),
        );
        assert_eq!(parts[0].len(), ROWS / 4, "the first piece");
        assert_eq!(parts.len(), 1 + (30_000 - ROWS / 4).div_ceil(ROWS));
        assert_eq!(parts.concat(), all.as_slice());
    }

    /// Every helper leased takes a morsel, and every answer comes back in
    /// morsel order, the helpers' as the caller's.
    #[test]
    fn every_leased_helper_takes_a_morsel_and_answers_in_order() {
        let (parts, threads) = spread_waiting(&Budget::new(4), 8, 4);
        assert_eq!(parts.len(), 1 + 8);
        assert_eq!(threads, 4);
    }

    /// A compare leases at most [`MAX_HELPERS`] helpers, however many
    /// threads are free and morsels left.
    #[test]
    fn a_compare_leases_at_most_max_helpers() {
        let (parts, threads) = spread_waiting(&Budget::new(64), 40, 1 + MAX_HELPERS);
        assert_eq!(parts.len(), 1 + 40);
        assert_eq!(threads, 1 + MAX_HELPERS);
    }

    /// A selection of fewer rows than the gate's morsels is answered whole,
    /// on the caller's thread, with no spread observed.
    #[test]
    fn a_narrow_selection_is_answered_whole_by_the_caller() {
        let base_len = TYPED_LOOP_MIN_MORSELS * ROWS;
        let selection = RowSelection::Range(0..base_len as u64 - 1);
        let rec = Recorder::start();
        let parts = spread_over(
            &Budget::new(4),
            ROWS,
            &selection,
            base_len,
            Scan::Typed,
            |part| (ids(part, base_len), std::thread::current().id()),
        );
        assert_eq!(
            parts,
            vec![(ids(&selection, base_len), std::thread::current().id())]
        );
        assert!(rec.events().is_empty());
    }

    /// A mask scan spreads from sixteen morsels divided by its equalities,
    /// rounded up, and the typed loop from four; neither from fewer than
    /// two.
    #[test]
    fn a_mask_scans_gate_divides_by_its_equalities() {
        let gates = [1, 2, 3, 5, 9, 20].map(|equalities| Scan::Mask(equalities).min_morsels());
        assert_eq!(gates, [16, 8, 6, 4, 2, 2]);
        assert_eq!(Scan::Typed.min_morsels(), 4);
    }

    /// A range past the base's rows, which no morsel holds, is answered
    /// whole by the caller, as the one-thread compare answers it.
    #[test]
    fn a_range_past_the_base_is_answered_whole() {
        let selection = RowSelection::Range(10 * ROWS as u64..20 * ROWS as u64);
        let parts = spread_over(
            &Budget::new(4),
            ROWS,
            &selection,
            5 * ROWS,
            Scan::Typed,
            |part| format!("{part:?}"),
        );
        assert_eq!(parts, vec![format!("{selection:?}")]);
    }

    /// A wide selection starting while another compare holds a thread is
    /// answered whole at once, on its caller's thread, whatever threads are
    /// free, with no spread observed.
    #[test]
    fn a_compare_starting_while_another_runs_is_answered_whole() {
        let budget = Budget::new(4);
        let _running = budget.enter();
        let asked = Mutex::new(Vec::new());
        let rec = Recorder::start();
        let parts = spread_over(
            &budget,
            ROWS,
            &RowSelection::All,
            10 * ROWS,
            Scan::Typed,
            |part| {
                asked.lock().unwrap().push(format!("{part:?}"));
                std::thread::current().id()
            },
        );
        assert_eq!(parts, vec![std::thread::current().id()]);
        assert_eq!(
            asked.into_inner().unwrap(),
            [format!("{:?}", RowSelection::All)]
        );
        assert!(rec.events().is_empty());
    }

    /// A compare another starts beside while its caller answers the first
    /// piece leases no helper: its caller answers the rest as one more
    /// piece, the first piece's answer kept; but a mask scan of every row of
    /// the base compares them whole again, as one compare on the base's
    /// encodings, the first piece's answer dropped. No spread is observed.
    #[test]
    fn a_compare_joined_during_its_first_piece_answers_alone() {
        let base_len = 20 * ROWS;
        let end = base_len as u64;
        let first = ROWS as u64 / 4;
        let all = RowSelection::All;
        let full = RowSelection::Range(0..end);
        let past = RowSelection::Range(0..2 * end);
        let inner = RowSelection::Range(1..end);
        let piece = |selection: &RowSelection| format!("{selection:?}");
        // The pieces asked of `work`, and the answers kept of them.
        let kept = |start: u64| {
            let asked = vec![
                piece(&RowSelection::Range(start..start + first)),
                piece(&RowSelection::Range(start + first..end)),
            ];
            (asked.clone(), asked)
        };
        let again = |selection: &RowSelection| {
            let asked = vec![piece(&RowSelection::Range(0..first)), piece(selection)];
            (asked.clone(), vec![piece(selection)])
        };
        let cases = [
            (Scan::Typed, &all, kept(0)),
            (Scan::Typed, &full, kept(0)),
            (Scan::Mask(1), &inner, kept(1)),
            (Scan::Mask(1), &all, again(&all)),
            (Scan::Mask(1), &full, again(&full)),
            (Scan::Mask(1), &past, again(&past)),
        ];
        let caller = std::thread::current().id();
        for (scan, selection, (asked, answers)) in cases {
            let budget = Budget::new(4);
            let beside = Mutex::new(None);
            let pieces = Mutex::new(Vec::new());
            let rec = Recorder::start();
            let parts = spread_over(&budget, ROWS, selection, base_len, scan, |part| {
                beside.lock().unwrap().get_or_insert_with(|| budget.enter());
                pieces.lock().unwrap().push(piece(part));
                (piece(part), std::thread::current().id())
            });
            let case = format!("{scan:?} over {selection:?}");
            assert_eq!(pieces.into_inner().unwrap(), asked, "{case}");
            let answers: Vec<_> = answers.into_iter().map(|answer| (answer, caller)).collect();
            assert_eq!(parts, answers, "{case}");
            assert!(rec.events().is_empty(), "{case}");
        }
    }

    /// A budget of one thread, a host of one core's or a process's with
    /// `VORTEX_RDF_SPREAD=0`, answers every selection whole at once.
    #[test]
    fn a_budget_of_one_thread_never_spreads() {
        let asked = Mutex::new(Vec::new());
        let rec = Recorder::start();
        let parts = spread_over(
            &Budget::new(1),
            ROWS,
            &RowSelection::All,
            10 * ROWS,
            Scan::Typed,
            |part| {
                asked.lock().unwrap().push(format!("{part:?}"));
                ids(part, 10 * ROWS).len()
            },
        );
        assert_eq!(parts, vec![10 * ROWS]);
        assert_eq!(
            asked.into_inner().unwrap(),
            [format!("{:?}", RowSelection::All)]
        );
        assert!(rec.events().is_empty());
    }

    /// A compare's caller holds a thread whether or not one is free, and
    /// leases helpers only while no other compare holds one: one starting
    /// beside a running compare leases none, nor does the running one once
    /// the other has started.
    #[test]
    fn a_compare_leases_helpers_only_while_no_other_runs() {
        let budget = Budget::new(4);
        let mut first = budget.enter();
        let mut second = budget.enter();
        assert_eq!(second.lease_helpers(5), 0, "the first runs");
        assert_eq!(first.lease_helpers(5), 0, "the second has started");
        drop((first, second));
        let mut third = budget.enter();
        assert_eq!(third.lease_helpers(5), 3, "every thread but its caller's");
        drop(third);
        assert_eq!(budget.busy.load(Ordering::Relaxed), 0, "every thread back");
    }

    /// A helper's thread goes back to the budget early only while the
    /// compares hold more threads than it has, as a caller arriving after
    /// the helpers were leased makes them, and one a thread too many.
    #[test]
    fn a_helper_hands_its_thread_back_only_to_a_caller_left_without() {
        let budget = Budget::new(4);
        let first = leased(&budget, 5);
        assert!(!first.hand_back_spare(), "no caller waits");
        let second = budget.enter();
        assert!(first.hand_back_spare(), "one helper makes room for it");
        assert!(!first.hand_back_spare(), "and only one");
        drop((first, second));
        assert_eq!(
            budget.busy.load(Ordering::Relaxed),
            0,
            "every thread back once"
        );
    }

    /// A helper hands its thread back between morsels to a caller arriving
    /// while it compares and finding every thread held; its compare goes on
    /// with its caller's thread, its answers whole and in order.
    #[test]
    fn a_helper_makes_room_for_a_caller_arriving_after_it() {
        let budget = Budget::new(2);
        let base_len = 16 * ROWS;
        let arrived = Mutex::new(None);
        let started = (Mutex::new(0), Condvar::new());
        let parts = spread_over(
            &budget,
            ROWS,
            &RowSelection::All,
            base_len,
            Scan::Typed,
            |part| {
                let rows = ids(part, base_len);
                if rows[0] != 0 && rows[0] < 2 * ROWS as u64 {
                    // The first two morsels past the first piece, one a
                    // thread, both held when the second caller arrives.
                    let (count, all_in) = &started;
                    let mut count = count.lock().unwrap();
                    *count += 1;
                    if *count == 2 {
                        *arrived.lock().unwrap() = Some(budget.enter());
                        all_in.notify_all();
                    }
                    let (count, waited) = all_in
                        .wait_timeout_while(count, Duration::from_secs(30), |c| *c < 2)
                        .unwrap();
                    drop(count);
                    assert!(!waited.timed_out(), "one thread took a morsel");
                }
                (std::thread::current().name() == Some(HELPER_NAME), rows)
            },
        );
        let by_helper = parts.iter().filter(|(helper, _)| *helper).count();
        assert_eq!(by_helper, 1, "the helper's first morsel alone");
        let rows: Vec<u64> = parts.into_iter().flat_map(|(_, rows)| rows).collect();
        assert_eq!(rows, ids(&RowSelection::All, base_len));
        drop(arrived);
        assert_eq!(
            budget.busy.load(Ordering::Relaxed),
            0,
            "every thread back once"
        );
    }

    /// A compare whose morsel panics hands its threads back as it unwinds.
    #[test]
    fn a_panicking_compare_hands_its_threads_back() {
        let budget = Budget::new(4);
        let selection = RowSelection::Range(0..10 * ROWS as u64);
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            spread_over(&budget, ROWS, &selection, 10 * ROWS, Scan::Typed, |part| {
                assert_eq!(ids(part, 10 * ROWS)[0], 0, "a morsel's panic");
            })
        }));
        assert!(unwound.is_err());
        assert_eq!(budget.busy.load(Ordering::Relaxed), 0);
    }

    /// The wide selections of a base of `40 * ROWS` rows these tests spread:
    /// a range starting and ending inside a morsel, one reaching past the
    /// base, and every other row listed.
    fn wide_selections() -> [RowSelection; 3] {
        [
            RowSelection::Range(ROWS as u64 / 2..39 * ROWS as u64 + 5),
            RowSelection::Range(ROWS as u64 / 2..60 * ROWS as u64),
            RowSelection::Ids(Buffer::from_iter((0..40 * ROWS as u64).step_by(2))),
        ]
    }

    /// The morsels the rest of `selection` past its first piece spreads in.
    fn rest_morsels(selection: &RowSelection, base_len: usize) -> usize {
        (ids(selection, base_len).len() - ROWS / FIRST_PIECE_PART).div_ceil(ROWS)
    }

    /// A mask scan's morsels' masks join into the mask of its selection,
    /// over a range as over an id list.
    #[test]
    fn a_mask_scans_morsels_join_into_its_selections_mask() {
        let base_len = 40 * ROWS;
        let _spread = ForcedSpread::set((ROWS, 3));
        let thirds = |part: &RowSelection| -> Result<Mask> {
            Ok(Mask::from_iter(
                ids(part, base_len).into_iter().map(|id| id % 3 == 0),
            ))
        };
        for selection in wide_selections() {
            let morsels = rest_morsels(&selection, base_len);
            let rec = Recorder::start();
            let mask = spread_mask(&selection, base_len, 1, thirds).unwrap();
            assert_eq!(rec.events(), vec![Event::CompareSpread(morsels)]);
            assert_eq!(mask, thirds(&selection).unwrap(), "{selection:?}");
        }
    }

    /// The typed loop's morsels' ids join in base order into the ids of its
    /// selection, over a range as over an id list.
    #[test]
    fn the_typed_loops_morsels_ids_join_in_base_order() {
        let base_len = 40 * ROWS;
        let _spread = ForcedSpread::set((ROWS, 3));
        let thirds = |part: &RowSelection| part.filter_rows(base_len, |id| id % 3 == 1);
        for selection in wide_selections() {
            let morsels = rest_morsels(&selection, base_len);
            let rec = Recorder::start();
            let joined = spread_ids(&selection, base_len, thirds);
            assert_eq!(rec.events(), vec![Event::CompareSpread(morsels)]);
            assert_eq!(joined.as_slice(), thirds(&selection), "{selection:?}");
        }
    }

    /// Compares from many threads at once over one budget, spread or not,
    /// each answer their selection whole and in base order, and hand every
    /// thread back.
    #[test]
    fn compares_from_many_threads_share_one_budget() {
        let budget = Budget::new(4);
        let (morsel, base_len) = (256, 16 * 256);
        let selections = [
            RowSelection::All,
            RowSelection::Range(7..base_len as u64 - 9),
        ];
        thread::scope(|scope| {
            for caller in 0..8 {
                let (budget, selections) = (&budget, &selections);
                scope.spawn(move || {
                    for round in 0..50 {
                        let scan = [Scan::Typed, Scan::Mask(8)][(caller + round) % 2];
                        let selection = &selections[round % 2];
                        let parts =
                            spread_over(budget, morsel, selection, base_len, scan, |part| {
                                ids(part, base_len)
                            });
                        assert_eq!(parts.concat(), ids(selection, base_len), "{scan:?}");
                    }
                });
            }
        });
        assert_eq!(budget.busy.load(Ordering::Relaxed), 0, "every thread back");
    }

    /// A morsel's panic resumes on the caller, its message intact, whichever
    /// thread answered it: the fifth morsel's past the first piece, of the
    /// rest's ten of 3,994 rows each.
    #[test]
    #[should_panic(expected = "morsel from 17000")]
    fn a_morsels_panic_reaches_the_caller() {
        let selection = RowSelection::Range(0..10 * ROWS as u64);
        spread_over(
            &Budget::new(4),
            ROWS,
            &selection,
            10 * ROWS,
            Scan::Typed,
            |part| {
                let rows = ids(part, 10 * ROWS);
                assert!(
                    !rows.contains(&(5 * ROWS as u64)),
                    "morsel from {}",
                    rows[0]
                );
            },
        );
    }
}
