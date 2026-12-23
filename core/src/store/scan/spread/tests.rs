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
                    let parts = spread_over(budget, morsel, selection, base_len, scan, |part| {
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
