use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use super::pairs::PairSpiller;
use super::quads::{QUAD_RECORD_BYTES, SpilledQuads};
use super::*;
use crate::error::VortexRdfError;
use crate::observe::{Event, Recorder};
use crate::store::RawQuad;
use crate::store::builders::DEFAULT_FAN_IN;
use crate::store::builders::interner::{FrozenTerms, TermInterner, TermOrder};
use crate::store::builders::spill::TempRunsGuard;
use crate::store::schema::RowId;
use crate::store::test_hooks::ForcedRankWidth;
use crate::tests::heap::peak_growth;

/// Twelve distinct quads: every subject differs, objects include a
/// non-ASCII literal, graphs alternate with the default graph.
fn distinct_quads() -> Vec<RawQuad> {
    (0..12u32)
        .map(|i| RawQuad {
            s: format!("<http://e.org/s{:02}>", (i * 7) % 12),
            p: format!("<http://e.org/p{}>", i % 3),
            o: if i % 4 == 0 {
                "\"é\"".to_owned()
            } else {
                format!("\"o{}\"", i % 4)
            },
            g: if i % 2 == 0 {
                String::new()
            } else {
                "<http://e.org/g>".to_owned()
            },
        })
        .collect()
}

/// The distinct quads in reverse, with eight repeats spread through them:
/// 20 pushes, some repeats inside one run of 3 and some across runs.
fn pushes() -> Vec<RawQuad> {
    let distinct = distinct_quads();
    let mut out: Vec<RawQuad> = distinct.iter().rev().cloned().collect();
    for i in [3, 0, 11, 5, 3, 7, 0, 9] {
        let at = (i * 5) % out.len();
        out.insert(at, distinct[i].clone());
    }
    out
}

/// `quads` interned and spilled in runs of `capacity` under `dir`, not
/// yet ranked, beside the build's frozen terms.
fn spilled(dir: &Path, quads: &[RawQuad], capacity: usize) -> (SpilledQuads, FrozenTerms) {
    let mut terms = TermInterner::new(TermOrder::Bytes);
    let mut spiller = QuadSpiller::new(dir, capacity);
    for quad in quads {
        let ids = terms.intern_quad(quad.clone());
        spiller.push(ids, &terms).unwrap();
    }
    let spilled = spiller.finish(&terms).unwrap();
    (spilled, terms.finish())
}

/// A run's sort collects the ids it ranks only while they number at most
/// half its quads, and sorts by comparing terms past that: a run of all
/// distinct terms holds two bytes a quad of scratch, not four ids a quad.
#[test]
fn a_run_sort_collects_at_most_half_a_run_of_ids() {
    let n = 16_384;
    let dir = tempfile::tempdir().unwrap();
    let mut terms = TermInterner::new(TermOrder::Bytes);
    let quads: Vec<[u32; 4]> = (0..n)
        .map(|i| {
            terms.intern_quad(RawQuad {
                s: format!("<http://x/s{i}>"),
                p: format!("<http://x/p{i}>"),
                o: format!("\"o{i}\""),
                g: format!("<http://x/g{i}>"),
            })
        })
        .collect();
    let mut spiller = QuadSpiller::new(dir.path(), n);
    // The first run's sort sizes the per-term scratch the interner counts;
    // the second run's is measured.
    for &ids in quads.iter().chain(&quads) {
        spiller.push(ids, &terms).unwrap();
    }
    let ((), growth) = peak_growth(|| spiller.push(quads[0], &terms).unwrap());
    assert!(
        growth <= 2 * n + (16 << 10),
        "sorting a run of {n} quads grew {growth} B"
    );
}

/// [`spilled`], ranked by the build's own table at the default width and
/// fan-in.
fn spill(dir: &Path, quads: &[RawQuad], capacity: usize) -> (QuadRuns, FrozenTerms) {
    spill_ranked(dir, quads, capacity, RankWidth::Four, DEFAULT_FAN_IN)
}

/// [`spilled`], ranked by the build's own table, runs past `fan_in`
/// pre-merged at `width`.
fn spill_ranked(
    dir: &Path,
    quads: &[RawQuad],
    capacity: usize,
    width: RankWidth,
    fan_in: usize,
) -> (QuadRuns, FrozenTerms) {
    let (spilled, frozen) = spilled(dir, quads, capacity);
    let runs = spilled
        .ranked(Arc::new(frozen.rank_of.clone()), width, fan_in)
        .unwrap();
    (runs, frozen)
}

/// A quad's four terms, comparable and printable (`RawQuad` is neither
/// `Debug` nor meant to be).
type Row = (String, String, String, String);

/// Rank quads as the terms they name.
fn decode(frozen: &FrozenTerms, ranks: &[[Rank; 4]]) -> Vec<Row> {
    let term = |rank: Rank| frozen.sorted[rank as usize].to_string();
    ranks
        .iter()
        .map(|&[s, p, o, g]| (term(s), term(p), term(o), term(g)))
        .collect()
}

/// `quads` sorted with each once, as rows: `RawQuad`'s order is its
/// fields' tuple order.
fn sorted_distinct(quads: Vec<RawQuad>) -> Vec<Row> {
    quads
        .into_iter()
        .map(|q| (q.s, q.p, q.o, q.g))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn file_len(dir: &Path, name: &str) -> u64 {
    std::fs::metadata(dir.join(name)).unwrap().len()
}

/// The names of the files in `dir`, sorted.
fn file_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// Cut the run `name` in `dir` to its first `keep` bytes.
fn cut(dir: &Path, name: &str, keep: u64) {
    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join(name))
        .unwrap()
        .set_len(keep)
        .unwrap();
}

/// The runs each merge `rec` saw opened, in order.
fn merges_opened(rec: &Recorder) -> Vec<usize> {
    rec.picked(|event| match event {
        Event::MergeOpened(runs) => Some(*runs),
        _ => None,
    })
}

#[test]
fn quad_runs_merge_in_rank_order_and_drop_repeats() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let (runs, frozen) = spill(guard.path(), &pushes(), 3);
    assert!(runs.run_count() > 1, "{} runs", runs.run_count());
    let merged = runs.merger().unwrap().next_batch(usize::MAX).unwrap();
    assert_eq!(decode(&frozen, &merged), sorted_distinct(distinct_quads()));
}

/// Quads over terms whose byte order a sloppy comparison gets wrong (one
/// a prefix of another, the empty default graph, a non-ASCII byte),
/// pushed in an order of their own with repeats, sort and dedup as
/// `RawQuad`s do, whether they fill one run (sorted by the build's
/// ranks) or spill runs of 100 (their terms ranked among themselves, the
/// second run's lowest term ranked third in the first), 13 or one
/// (compared term by term).
#[test]
fn quad_runs_sort_as_their_terms_whatever_the_runs() {
    const POOL: [&str; 7] = ["", "<a>", "<ab>", "<b>", "_:b0", "\"z\"", "\"é\""];
    let quads: Vec<RawQuad> = (0..200usize)
        .map(|i| {
            let pool = if i < 100 { &POOL[..] } else { &POOL[3..] };
            let term = |k: usize| pool[k % pool.len()].to_owned();
            RawQuad {
                s: term(i * 7 + 3),
                p: term(i * 5 + 1),
                o: term(i * 3),
                g: term(i),
            }
        })
        .collect();
    for capacity in [usize::MAX, 100, 13, 1] {
        let guard = TempRunsGuard::create(None, None).unwrap();
        let (runs, frozen) = spill(guard.path(), &quads, capacity);
        let merged = runs.merger().unwrap().next_batch(usize::MAX).unwrap();
        assert_eq!(
            decode(&frozen, &merged),
            sorted_distinct(quads.clone()),
            "runs of {capacity}"
        );
    }
}

#[test]
fn quad_runs_open_twice_yield_the_same_sequence() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let (runs, _) = spill(guard.path(), &pushes(), 3);
    let first = runs.merger().unwrap().next_batch(usize::MAX).unwrap();
    let second = runs.merger().unwrap().next_batch(usize::MAX).unwrap();
    assert_eq!(first.len(), 12);
    assert_eq!(first, second);
}

#[test]
fn a_dataset_within_one_run_never_touches_the_disk() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let quads = &pushes()[..10];
    let (runs, frozen) = spill(guard.path(), quads, 100);
    assert_eq!(runs.run_count(), 1);
    assert_eq!(std::fs::read_dir(guard.path()).unwrap().count(), 0);
    let merged = runs.merger().unwrap().next_batch(usize::MAX).unwrap();
    assert_eq!(decode(&frozen, &merged), sorted_distinct(quads.to_vec()));
}

/// A run holds each of its quads once, however it was sorted: two
/// quads pushed twenty times spill a run of two (their eight terms
/// ranked among themselves), pushed four times too (compared term by
/// term), and the in-memory run of a build that spills nothing holds
/// them once as well.
#[test]
fn a_run_holds_each_of_its_quads_once() {
    let two = &distinct_quads()[..2];
    for pushes in [20, 4] {
        let guard = TempRunsGuard::create(None, None).unwrap();
        let quads: Vec<RawQuad> = two.iter().cycle().take(pushes + 1).cloned().collect();
        let (runs, _) = spill(guard.path(), &quads, pushes);
        assert_eq!(runs.run_count(), 2, "{pushes} pushes");
        assert_eq!(
            file_len(guard.path(), "quads_run_0.bin"),
            32,
            "{pushes} pushes"
        );
    }
    let guard = TempRunsGuard::create(None, None).unwrap();
    let quads: Vec<RawQuad> = two.iter().cycle().take(20).cloned().collect();
    let (runs, _) = spill(guard.path(), &quads, 100);
    assert_eq!(runs.memory_len(), Some(2));
}

#[test]
fn quad_run_files_hold_sixteen_bytes_per_quad() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let (runs, _) = spill(guard.path(), &distinct_quads()[..10], 3);
    assert_eq!(runs.run_count(), 4);
    let lens: Vec<u64> = (0..4)
        .map(|n| file_len(guard.path(), &format!("quads_run_{n}.bin")))
        .collect();
    assert_eq!(lens, [48, 48, 48, 16]);
}

#[test]
fn quad_run_id_past_the_table_is_a_deserialization_error() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let (spilled, frozen) = spilled(guard.path(), &distinct_quads(), 3);
    let short = Arc::new(frozen.rank_of[..2].to_vec());
    let read = spilled
        .ranked(short, RankWidth::Four, DEFAULT_FAN_IN)
        .and_then(|runs| runs.merger())
        .and_then(|mut merger| merger.next_batch(usize::MAX));
    assert!(
        matches!(read, Err(VortexRdfError::Deserialization(_))),
        "{read:?}"
    );
}

/// `rank` held as an entry of rank type `R` holds it.
fn held<R: EntryRank>(rank: Rank) -> R {
    R::narrow(rank).unwrap()
}

/// Ten reference entries at rows `base`…: values cycling through ten
/// ranks from `rank`, graphs through three.
fn ref_entries<R: EntryRank>(base: RowId, rank: Rank) -> Vec<RefEntry<R>> {
    (0..10u64)
        .map(|i| (held(rank + (i * 7) % 10), base + i, held(rank + i % 3)))
        .collect()
}

/// Ten copy entries at rows `base`…, their keys' ranks counted from `rank`.
fn copy_entries<R: EntryRank>(base: RowId, rank: Rank) -> Vec<CopyEntry<R>> {
    (0..10u64)
        .map(|i| {
            let key = [rank + (i * 3) % 10, rank + i % 2, rank + (i * 7) % 10, rank];
            (key.map(held), base + i)
        })
        .collect()
}

/// `entries` spilled under `name` in runs of `capacity` (their ranks at
/// the width their rank type holds), runs past `fan_in` pre-merged, and
/// merged back.
fn round_trip<E: IndexEntry>(
    dir: &Path,
    name: &'static str,
    entries: &[E],
    capacity: usize,
    fan_in: usize,
) -> Vec<E> {
    let mut spiller = EntrySpiller::<E>::new(dir, name, capacity).unwrap();
    for entry in entries {
        spiller.push(*entry).unwrap();
    }
    spiller
        .finish(fan_in)
        .unwrap()
        .merger()
        .unwrap()
        .next_batch(usize::MAX)
        .unwrap()
}

/// `entries` in their merged order.
fn sorted<E: Ord + Clone>(entries: &[E]) -> Vec<E> {
    let mut sorted = entries.to_vec();
    sorted.sort_unstable();
    sorted
}

/// The byte lengths of `{name}_run_0.bin` to `{name}_run_{runs - 1}.bin`.
fn run_lens(dir: &Path, name: &str, runs: usize) -> Vec<u64> {
    (0..runs)
        .map(|n| file_len(dir, &format!("{name}_run_{n}.bin")))
        .collect()
}

#[test]
fn entry_runs_round_trip_row_ids_past_u32() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let base = u64::from(u32::MAX) + 10;
    let refs = ref_entries::<u32>(base, 0);
    let merged = round_trip(guard.path(), "idx_o", &refs, 3, DEFAULT_FAN_IN);
    assert_eq!(merged, sorted(&refs));
    assert_eq!(run_lens(guard.path(), "idx_o", 4), [44, 44, 44, 20]);
    let copies = copy_entries::<u32>(base, 0);
    let merged = round_trip(guard.path(), "idx_posg", &copies, 3, DEFAULT_FAN_IN);
    assert_eq!(merged, sorted(&copies));
    assert_eq!(run_lens(guard.path(), "idx_posg", 4), [68, 68, 68, 28]);
}

/// At width eight, ranks past `u32::MAX` round-trip, eight bytes each: a
/// reference record is 20 bytes and a copy record 36, beside each run's
/// 8-byte header.
#[test]
fn entry_runs_at_width_eight_round_trip_ranks_past_u32() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let base = u64::from(u32::MAX) + 10;
    let refs = ref_entries::<u64>(base, 1 << 33);
    let merged = round_trip(guard.path(), "idx_o", &refs, 3, DEFAULT_FAN_IN);
    assert_eq!(merged, sorted(&refs));
    assert_eq!(run_lens(guard.path(), "idx_o", 4), [68, 68, 68, 28]);
    let copies = copy_entries::<u64>(base, 1 << 33);
    let merged = round_trip(guard.path(), "idx_posg", &copies, 3, DEFAULT_FAN_IN);
    assert_eq!(merged, sorted(&copies));
    assert_eq!(run_lens(guard.path(), "idx_posg", 4), [116, 116, 116, 44]);
}

/// Four bytes cannot hold a rank past `u32::MAX`: an index entry of a
/// width-four build refuses to hold one, and a width-four rank-quad record
/// to store one, each with a `Serialization` error instead of truncating it.
#[test]
fn a_rank_past_u32_at_width_four_is_refused() {
    let narrowed = <u32 as EntryRank>::narrow(1 << 32);
    assert!(
        matches!(narrowed, Err(VortexRdfError::Serialization(_))),
        "{narrowed:?}"
    );
    assert_eq!(held::<u32>(u64::from(u32::MAX)), u32::MAX);
    let mut record = [0u8; 16];
    let written = write_ranks(&[0, 0, 1 << 32, 0], RankWidth::Four, &mut record);
    assert!(
        matches!(written, Err(VortexRdfError::Serialization(_))),
        "{written:?}"
    );
}

/// An index entry holds its ranks at the build's width, in memory as in its
/// run's records: at width four a family's buffer costs what it did before
/// ranks widened, 16 bytes a reference entry and 24 a copy entry, keys of 8
/// and 16 bytes; at width eight, 24 and 40, keys of 16 and 32.
#[test]
fn entries_hold_their_ranks_at_the_build_width() {
    use std::mem::size_of;
    assert_eq!(
        (size_of::<RefEntry<u32>>(), size_of::<CopyEntry<u32>>()),
        (16, 24)
    );
    assert_eq!(
        (size_of::<RefEntry<u64>>(), size_of::<CopyEntry<u64>>()),
        (24, 40)
    );
    assert_eq!(
        (
            <RefEntry<u32> as IndexEntry>::KEY_BYTES,
            <CopyEntry<u32> as IndexEntry>::KEY_BYTES
        ),
        (8, 16)
    );
    assert_eq!(
        (
            <RefEntry<u64> as IndexEntry>::KEY_BYTES,
            <CopyEntry<u64> as IndexEntry>::KEY_BYTES
        ),
        (16, 32)
    );
}

/// A build spills its ranks in four bytes while every rank fits a `u32`
/// (at most 2^32 terms, ranked from 0) and in eight past that, unless a
/// `ForcedRankWidth` on its thread says otherwise.
#[test]
fn rank_widths_follow_the_term_count() {
    assert_eq!(RankWidth::for_terms(0), RankWidth::Four);
    #[cfg(target_pointer_width = "64")]
    {
        assert_eq!(RankWidth::for_terms(1 << 32), RankWidth::Four);
        assert_eq!(RankWidth::for_terms((1 << 32) + 1), RankWidth::Eight);
    }
    assert_eq!((RankWidth::Four.bytes(), RankWidth::Eight.bytes()), (4, 8));
    let _wide = ForcedRankWidth::set(RankWidth::Eight);
    assert_eq!(RankWidth::for_terms(3), RankWidth::Eight);
}

#[test]
fn a_cut_off_header_or_record_is_a_deserialization_error() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let entries: Vec<RefEntry<u32>> = (0..10u32).map(|i| (i % 4, u64::from(i), 0)).collect();
    // Runs 0..2 are written by the pushes; the last at `finish`.
    for (name, keep) in [("idx_h", 4u64), ("idx_r", 8 + 3)] {
        let mut spiller = EntrySpiller::<RefEntry<u32>>::new(guard.path(), name, 3).unwrap();
        for entry in &entries {
            spiller.push(*entry).unwrap();
        }
        cut(guard.path(), &format!("{name}_run_1.bin"), keep);
        let read = spiller
            .finish(DEFAULT_FAN_IN)
            .and_then(EntryRuns::merger)
            .and_then(|mut merger| merger.next_batch(usize::MAX));
        assert!(
            matches!(read, Err(VortexRdfError::Deserialization(_))),
            "{name}: {read:?}"
        );
    }

    let mut terms = TermInterner::new(TermOrder::Bytes);
    let mut spiller = QuadSpiller::new(guard.path(), 3);
    for quad in distinct_quads() {
        let ids = terms.intern_quad(quad);
        spiller.push(ids, &terms).unwrap();
    }
    cut(guard.path(), "quads_run_0.bin", 10);
    let spilled = spiller.finish(&terms).unwrap();
    let rank_of = Arc::new(terms.finish().rank_of);
    let read = spilled
        .ranked(rank_of, RankWidth::Four, DEFAULT_FAN_IN)
        .and_then(|runs| runs.merger())
        .and_then(|mut merger| merger.next_batch(usize::MAX));
    assert!(
        matches!(read, Err(VortexRdfError::Deserialization(_))),
        "quads: {read:?}"
    );
}

/// Twenty runs of one quad, past a fan-in of three, are pre-merged until
/// three remain: no merge opens more than three runs, every pass's inputs
/// are gone from the spill directory, and the merge of what remains yields
/// each quad once, in order.
#[test]
fn quad_runs_past_the_fan_in_pre_merge_to_at_most_that_many() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let rec = Recorder::start();
    let (runs, frozen) = spill_ranked(guard.path(), &pushes(), 1, RankWidth::Four, 3);
    assert!(runs.run_count() <= 3, "{} runs", runs.run_count());
    assert_eq!(file_names(guard.path()).len(), runs.run_count());
    let merged = runs.merger().unwrap().next_batch(usize::MAX).unwrap();
    assert_eq!(decode(&frozen, &merged), sorted_distinct(distinct_quads()));
    let opened = merges_opened(&rec);
    assert!(opened.iter().all(|&runs| runs <= 3), "{opened:?}");
}

/// A pass merges only the runs past the fan-in, oldest first: four runs at
/// a fan-in of three merge their two oldest into one and keep the other
/// two as they were spilled, and a merge of the three reads both kinds.
#[test]
fn a_pre_merge_merges_only_the_runs_past_the_fan_in() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let quads = &distinct_quads()[..10];
    let (spilled, frozen) = spilled(guard.path(), quads, 3);
    assert_eq!(spilled.run_count(), 4);
    let rec = Recorder::start();
    let runs = spilled
        .ranked(Arc::new(frozen.rank_of.clone()), RankWidth::Four, 3)
        .unwrap();
    assert_eq!(merges_opened(&rec), [2]);
    assert_eq!(runs.run_count(), 3);
    assert_eq!(
        file_names(guard.path()),
        ["quads_merged_0.bin", "quads_run_2.bin", "quads_run_3.bin"]
    );
    let merged = runs.merger().unwrap().next_batch(usize::MAX).unwrap();
    assert_eq!(decode(&frozen, &merged), sorted_distinct(quads.to_vec()));
}

/// A pre-merged quad run holds its quads as ranks at the build's width:
/// at width eight each run is twice as long as at width four (32 bytes a
/// quad against 16), and merges back the same quads.
#[test]
fn rank_quad_runs_at_width_eight_round_trip() {
    let merged_lens = |width: RankWidth| {
        let guard = TempRunsGuard::create(None, None).unwrap();
        let (runs, frozen) = spill_ranked(guard.path(), &pushes(), 1, width, 2);
        let merged = runs.merger().unwrap().next_batch(usize::MAX).unwrap();
        assert_eq!(
            decode(&frozen, &merged),
            sorted_distinct(distinct_quads()),
            "{width:?}"
        );
        let names = file_names(guard.path());
        assert!(
            names.iter().all(|name| name.starts_with("quads_merged_")),
            "{width:?}: {names:?}"
        );
        names
            .iter()
            .map(|name| file_len(guard.path(), name))
            .collect::<Vec<_>>()
    };
    let narrow = merged_lens(RankWidth::Four);
    assert!(narrow.iter().all(|len| len % 16 == 0), "{narrow:?}");
    let doubled: Vec<u64> = narrow.iter().map(|len| len * 2).collect();
    assert_eq!(merged_lens(RankWidth::Eight), doubled);
}

/// Ten reference runs of one entry, past a fan-in of two, are pre-merged
/// until two remain, no merge opening more than two runs, and merge back
/// every entry in order.
#[test]
fn entry_runs_past_the_fan_in_pre_merge_to_at_most_that_many() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let refs = ref_entries::<u32>(u64::from(u32::MAX) + 10, 0);
    let rec = Recorder::start();
    let merged = round_trip(guard.path(), "idx_o", &refs, 1, 2);
    assert_eq!(merged, sorted(&refs));
    assert_eq!(file_names(guard.path()).len(), 2);
    let opened = merges_opened(&rec);
    assert!(opened.iter().all(|&runs| runs <= 2), "{opened:?}");
}

/// A pre-merged entry run holds whole row ids, not offsets from its first:
/// the pass that merges rows 7 and 2^32 + 10 into one run keeps both.
#[test]
fn merged_entry_runs_hold_row_ids_past_a_u32_span() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let refs: Vec<RefEntry<u32>> = vec![(0, 7, 0), (1, 7 + (1 << 32) + 3, 0), (2, 9, 1)];
    let merged = round_trip(guard.path(), "idx_o", &refs, 1, 2);
    assert_eq!(merged, sorted(&refs));
}

/// A run cut off partway through a record fails the pre-merge that reads
/// it with the `Deserialization` error the merges give.
#[test]
fn a_cut_off_run_fails_its_pre_merge() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let mut terms = TermInterner::new(TermOrder::Bytes);
    let mut spiller = QuadSpiller::new(guard.path(), 1);
    for quad in distinct_quads() {
        let ids = terms.intern_quad(quad);
        spiller.push(ids, &terms).unwrap();
    }
    cut(guard.path(), "quads_run_0.bin", 10);
    let spilled = spiller.finish(&terms).unwrap();
    let ranked = spilled
        .ranked(Arc::new(terms.finish().rank_of), RankWidth::Four, 2)
        .map(|runs| runs.run_count());
    assert!(
        matches!(ranked, Err(VortexRdfError::Deserialization(_))),
        "{ranked:?}"
    );
}

#[test]
fn an_entry_spiller_refuses_a_capacity_past_u32() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let made = EntrySpiller::<RefEntry<u32>>::new(guard.path(), "idx_o", u32::MAX as usize + 1);
    assert!(
        matches!(made, Err(VortexRdfError::InvalidInput(_))),
        "a run of more entries than a u32 offset reaches is refused"
    );
}

/// A run the merge cannot open fails with an error that names the
/// directory the run was to be read from and keeps the I/O error's kind.
#[test]
fn a_run_that_cannot_be_opened_names_its_directory() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let dir = guard.path().join("gone");
    let error = RecordReader::open(&dir.join("quads_run_0.bin"))
        .err()
        .expect("a run in a missing directory does not open");
    assert!(
        matches!(&error, VortexRdfError::Io(e) if e.kind() == std::io::ErrorKind::NotFound),
        "{error}"
    );
    let message = error.to_string();
    assert!(
        message.contains(&format!("spill run open failed in {}: ", dir.display())),
        "{message}"
    );
}

/// A run smaller than the writer's buffer reaches the device only at the
/// final flush, which `finish` reports (the buffered writer's drop would
/// swallow it).
#[cfg(target_os = "linux")]
#[test]
fn record_writer_reports_a_full_volume_at_finish() {
    let mut writer = RecordWriter::create(Path::new("/dev/full")).unwrap();
    writer.write(&[0u8; QUAD_RECORD_BYTES]).unwrap();
    let error = writer.finish().unwrap_err();
    assert!(
        matches!(&error, VortexRdfError::Io(e) if e.kind() == std::io::ErrorKind::StorageFull),
        "{error}"
    );
    let message = error.to_string();
    assert!(
        message.contains("spill run write failed in /dev: "),
        "{message}"
    );
    assert!(
        message.ends_with("; set VORTEX_RDF_SPILL_DIR to a directory with more room"),
        "{message}"
    );
}

/// `pairs` spilled in runs of `capacity` under `dir` at `width`, merged
/// back at `fan_in`.
fn merged_pairs(
    dir: &Path,
    pairs: &[[Rank; 2]],
    capacity: usize,
    width: RankWidth,
    fan_in: usize,
) -> Vec<[Rank; 2]> {
    let mut spiller = PairSpiller::new(dir, capacity, width);
    for &pair in pairs {
        spiller.push(pair).unwrap();
    }
    let runs = spiller.finish(fan_in).unwrap();
    runs.merger().unwrap().next_batch(usize::MAX).unwrap()
}

/// `pairs` sorted, each once.
fn sorted_distinct_pairs(pairs: &[[Rank; 2]]) -> Vec<[Rank; 2]> {
    let mut pairs = pairs.to_vec();
    pairs.sort_unstable();
    pairs.dedup();
    pairs
}

/// Thirty pushes of eight distinct pairs, out of order: each pushed twice
/// in a row (a repeat inside a run of four) and again later (a repeat
/// across runs).
fn repeated_pairs() -> Vec<[Rank; 2]> {
    (0..30u64)
        .map(|i| (i / 2) % 8)
        .map(|j| [(j * 3) % 5, j % 3])
        .collect()
}

/// Distinct pairs, as many as `n`, none repeated.
fn distinct_pairs(n: u64) -> Vec<[Rank; 2]> {
    (0..n).rev().map(|i| [i % 3, i]).collect()
}

/// Pairs spilled in several runs merge back sorted, each once, whether
/// they repeat inside a run or across runs, and at either rank width.
#[test]
fn pair_runs_merge_each_pair_once_in_order() {
    let pairs = distinct_pairs(9)
        .into_iter()
        .chain(repeated_pairs())
        .collect::<Vec<_>>();
    for width in [RankWidth::Four, RankWidth::Eight] {
        let guard = TempRunsGuard::create(None, None).unwrap();
        let got = merged_pairs(guard.path(), &pairs, 4, width, 128);
        assert_eq!(got, sorted_distinct_pairs(&pairs), "{width:?}");
        assert!(
            file_names(guard.path()).len() > 1,
            "{width:?}: several runs"
        );
    }
}

/// Pairs that fit one buffer stay in memory: no file is written.
#[test]
fn pairs_within_one_buffer_never_touch_the_disk() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let pairs = repeated_pairs();
    let got = merged_pairs(guard.path(), &pairs, pairs.len(), RankWidth::Four, 128);
    assert_eq!(got, sorted_distinct_pairs(&pairs));
    assert!(file_names(guard.path()).is_empty());
}

/// A full buffer drops its repeats first and spills only when that
/// leaves it more than half full: thousands of pushes of two pairs never
/// spill, and pairs as distinct as the buffer is long spill run by run.
#[test]
fn a_full_buffer_of_repeats_compacts_instead_of_spilling() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let repeats: Vec<[Rank; 2]> = (0..5_000u64).map(|i| [1, i % 2]).collect();
    assert_eq!(
        merged_pairs(guard.path(), &repeats, 8, RankWidth::Four, 128),
        [[1, 0], [1, 1]]
    );
    assert!(file_names(guard.path()).is_empty());

    let pairs = distinct_pairs(40);
    assert_eq!(
        merged_pairs(guard.path(), &pairs, 8, RankWidth::Four, 128),
        sorted_distinct_pairs(&pairs)
    );
    assert_eq!(file_names(guard.path()).len(), 5);
}

/// Runs past the fan-in pre-merge until that many remain, and no merge
/// opens more; the merge still yields each pair once.
#[test]
fn pair_runs_past_the_fan_in_pre_merge_to_at_most_that_many() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let rec = Recorder::start();
    let pairs = distinct_pairs(40);
    let got = merged_pairs(guard.path(), &pairs, 2, RankWidth::Four, 3);
    assert_eq!(got, sorted_distinct_pairs(&pairs));
    let opened = merges_opened(&rec);
    assert!(opened.iter().all(|&runs| runs <= 3), "{opened:?}");
    assert!(opened.len() > 1, "pre-merged: {opened:?}");
}

/// A run holds a pair in two ranks at the build's width: 8 bytes at
/// width four, 16 at width eight, which also round trips ranks past a
/// `u32`.
#[test]
fn pair_runs_hold_two_ranks_at_the_build_width() {
    let wide = u64::from(u32::MAX) + 5;
    let pairs: Vec<[Rank; 2]> = (0..6u64).map(|i| [wide + i % 2, wide + i]).collect();
    let guard = TempRunsGuard::create(None, None).unwrap();
    assert_eq!(
        merged_pairs(guard.path(), &pairs, 2, RankWidth::Eight, 128),
        sorted_distinct_pairs(&pairs)
    );
    assert_eq!(file_len(guard.path(), "pairs_run_0.bin"), 2 * 16);

    let narrow = TempRunsGuard::create(None, None).unwrap();
    let pairs = distinct_pairs(6);
    merged_pairs(narrow.path(), &pairs, 2, RankWidth::Four, 128);
    assert_eq!(file_len(narrow.path(), "pairs_run_0.bin"), 2 * 8);
}

/// A rank past `u32::MAX` at width four is a `Serialization` error when
/// its run spills, never a rank cut short.
#[test]
fn a_rank_past_u32_at_width_four_fails_its_spill() {
    let guard = TempRunsGuard::create(None, None).unwrap();
    let mut spiller = PairSpiller::new(guard.path(), 2, RankWidth::Four);
    let wide = u64::from(u32::MAX) + 1;
    let pushed: Result<()> = [[0, wide], [1, wide], [2, wide]]
        .into_iter()
        .try_for_each(|pair| spiller.push(pair));
    let spilled = pushed.and_then(|()| spiller.finish(128).map(|_| ()));
    assert!(
        matches!(&spilled, Err(VortexRdfError::Serialization(_))),
        "{spilled:?}"
    );
}
