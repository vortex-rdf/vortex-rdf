//! A build whose terms pass its term share closes them in batches and
//! merges the batches back (#224): however its terms split, it writes the
//! store a build of one batch writes, holds each term once, and leaves no
//! file behind.

use super::spill_runs::{run_files_seen, spill_quads, store_bytes_from};
use super::*;
use crate::store::RawQuad;
use crate::store::builders::interner::{TermInterner, TermOrder};
use crate::store::builders::runs::RankWidth;
use crate::store::builders::{BuildSizes, DEFAULT_FAN_IN, sorted_stream};
use crate::store::test_hooks::{ForcedBlockCache, ForcedRankWidth, ForcedTermShare};

const LAYOUT: LayoutStrategy = LayoutStrategy::Dictionary;

/// The quad of four spellings, as a build reads it.
fn raw(s: &str, p: &str, o: &str, g: &str) -> RawQuad {
    RawQuad {
        s: s.into(),
        p: p.into(),
        o: o.into(),
        g: g.into(),
    }
}

/// [`spill_quads`] with a quad every 25 whose object a split into batches
/// could misplace: `"e"`, `"é"` and `"e\u{301}"` (a prefix, a two-byte
/// character, a combining mark after the prefix), then `<http://x/a>`
/// beside the unclosed `<http://x/a`, its prefix and the spelling that
/// leaves the dictionary's IRIs unbracketed. Each lands in a batch of its
/// own under a share of a few quads, and their predicate in every one.
fn batch_quads() -> Vec<RawQuad> {
    let mut quads: Vec<RawQuad> = spill_quads().iter().map(RawQuad::from_quad).collect();
    let objects = [
        "\"e\"",
        "\"é\"",
        "\"e\u{301}\"",
        "<http://x/a>",
        "<http://x/a",
    ];
    for (k, object) in objects.into_iter().enumerate() {
        let quad = raw(&format!("<http://x/s{k}>"), "<http://x/p>", object, "");
        quads.insert(k * 25, quad);
    }
    quads
}

/// `quads` as the stream a build reads.
fn raw_stream(
    quads: Vec<RawQuad>,
) -> Box<dyn futures::Stream<Item = crate::error::Result<RawQuad>> + Unpin + Send + 'static> {
    Box::new(stream::iter(quads.into_iter().map(Ok)))
}

/// `quads` as a stream that yields to the runtime before each quad, so
/// two builds joined read their inputs in turn.
fn interleaved(
    quads: Vec<RawQuad>,
) -> Box<dyn futures::Stream<Item = crate::error::Result<RawQuad>> + Unpin + Send + 'static> {
    Box::new(Box::pin(stream::iter(quads).then(|quad| async move {
        tokio::task::yield_now().await;
        Ok(quad)
    })))
}

/// Runs of five quads, so a batch spills several and a fan-in of two
/// pre-merges them; chunks of 16 rows.
fn sizes(fan_in: usize) -> BuildSizes {
    BuildSizes {
        chunk_rows: 16,
        run_rows: 5,
        fan_in,
        ..BuildSizes::DEFAULT
    }
}

/// What a batch costs once it holds the terms of `quads`, interned into a
/// fresh interner of [`LAYOUT`]'s builds.
fn cost_of(quads: &[RawQuad]) -> u64 {
    let mut terms = TermInterner::new(TermOrder::of(LAYOUT));
    for quad in quads {
        terms.intern_quad(quad.clone());
    }
    terms.cost()
}

/// The terms of each batch `rec` saw close, in order.
fn closed(rec: &Recorder) -> Vec<usize> {
    rec.picked(|e| match e {
        Event::BatchClosed { terms } => Some(*terms),
        _ => None,
    })
}

/// Every quad of the store `built` makes, in order, its codes decoded
/// through its own dictionary.
async fn built_rows(built: BuiltArray) -> Vec<Row> {
    let store = VortexRdfStore::from_built(built).unwrap();
    let dict = store
        .dict_reader()
        .expect("a Dictionary store has a dictionary");
    let all = store.match_pattern(None, None, None, None).await.unwrap();
    decoded_rows(&all.code_columns_gathered().await.unwrap(), &dict).await
}

/// However a build's terms split into batches, it writes the store one
/// batch writes: under every index set, whether its ranks spill in four
/// bytes or in eight, and whether its merges open every run or two at a
/// time. Its built array holds the one batch's quads.
#[tokio::test]
async fn dictionary_files_are_the_same_in_one_batch_or_many() {
    let share = cost_of(&batch_quads()[..4]);
    for indexes in index_sets() {
        let one = raw_stream(batch_quads());
        let want = store_bytes_from(one, LAYOUT, indexes.clone(), sizes(DEFAULT_FAN_IN)).await;
        for fan_in in [DEFAULT_FAN_IN, 2] {
            for forced in [None, Some(RankWidth::Eight)] {
                let _width = forced.map(ForcedRankWidth::set);
                let _share = ForcedTermShare::set(share);
                let rec = Recorder::start();
                let many = raw_stream(batch_quads());
                let got = store_bytes_from(many, LAYOUT, indexes.clone(), sizes(fan_in)).await;
                let batches = closed(&rec).len();
                let case = format!("{indexes:?}: fan-in {fan_in}, forced width {forced:?}");
                assert!(batches >= 10, "{case}: {batches} batches");
                assert!(got == want, "{case}");
            }
        }
    }

    let build = |quads| {
        sorted_stream::build_array(
            raw_stream(quads),
            LAYOUT,
            ALL_INDEX_TYPES.to_vec(),
            sizes(2),
        )
    };
    let one = build(batch_quads()).await.unwrap();
    let _share = ForcedTermShare::set(share);
    let many = build(batch_quads()).await.unwrap();
    assert_eq!(built_rows(many).await, built_rows(one).await);
}

/// Quads whose predicates repeat their subjects and objects: twenty
/// subjects of six rows each, a predicate on three of a subject's rows in a
/// row (so a run of one subject and predicate can straddle two chunks of 16
/// rows), thirteen objects, and every tenth triple again in a second named
/// graph, a row more but no new subject or object.
fn counted_quads() -> Vec<RawQuad> {
    let mut quads = Vec::new();
    for i in 0..120 {
        let s = format!("<http://x/s{}>", i / 6);
        let p = format!("<http://x/p{}>", (i / 3) % 2);
        let o = format!("\"o{}\"", i % 13);
        let g = if i % 5 == 0 { "<http://x/g>" } else { "" };
        quads.push(raw(&s, &p, &o, g));
        if i % 10 == 0 {
            quads.push(raw(&s, &p, &o, "<http://x/h>"));
        }
    }
    quads
}

/// However an out-of-core Dictionary build cuts its runs and splits its
/// terms into batches, it counts each predicate's rows, distinct subjects
/// and distinct objects as its own rows hold them, and the file it writes
/// carries them: in one batch or many, its runs and pair runs pre-merged or
/// not, its ranks at either width, beside every index set.
#[tokio::test]
async fn out_of_core_builds_count_each_predicate_of_their_rows() {
    use crate::store::predicate_counts::PredicateStats;

    let share = cost_of(&counted_quads()[..4]);
    let cases = [
        (None, DEFAULT_FAN_IN, None),
        (Some(share), 2, None),
        (Some(share), 2, Some(RankWidth::Eight)),
    ];
    for indexes in index_sets() {
        for (forced_share, fan_in, forced_width) in cases {
            let case = format!(
                "{indexes:?}: share {forced_share:?}, fan-in {fan_in}, width {forced_width:?}"
            );
            let _width = forced_width.map(ForcedRankWidth::set);
            let _share = forced_share.map(ForcedTermShare::set);
            let rec = Recorder::start();
            let built = sorted_stream::build_array(
                raw_stream(counted_quads()),
                LAYOUT,
                indexes.clone(),
                sizes(fan_in),
            )
            .await
            .unwrap();
            assert_eq!(
                closed(&rec).len() > 1,
                forced_share.is_some(),
                "{case}: batches"
            );
            let counted = built
                .predicate_stats
                .clone()
                .unwrap_or_else(|| panic!("{case}: a Dictionary build counts its predicates"));
            let store = VortexRdfStore::from_built(built).unwrap();
            let all = store.match_pattern(None, None, None, None).await.unwrap();
            let [s, p, o, _] = all.code_columns_gathered().await.unwrap();
            let want = PredicateStats::of_sorted_codes(&s, &p, &o);
            let first = want.get(p[0]).unwrap();
            assert!(
                first.subjects < first.rows && first.objects < first.rows,
                "{case}: {first:?}"
            );
            assert_eq!(*counted, want, "{case}");
            let written = raw_stream(counted_quads());
            let bytes = store_bytes_from(written, LAYOUT, indexes.clone(), sizes(fan_in)).await;
            assert_eq!(written_counts(bytes).await, want, "{case}: written");
        }
    }
}

/// The counts the store file `bytes` carries: its `stats:predicates`
/// child, optional and last, after the dictionary.
async fn written_counts(bytes: Vec<u8>) -> crate::store::predicate_counts::PredicateStats {
    use crate::io::container::{self, StoreComponentDescriptor, StoreComponentRole};
    use crate::store::predicate_counts::PredicateStats;
    use vortex_file::OpenOptionsSessionExt as _;

    let (_, components) = container::store_metadata_of_bytes(&bytes);
    let slot = components.len() - 1;
    let descriptor = StoreComponentDescriptor {
        name: "stats:predicates".into(),
        role: StoreComponentRole::Other,
        implementation: "predicate-counts".into(),
        version: 1,
        required: false,
        sorted: true,
        bracketed_iris: false,
        sections: None,
        dtype: PredicateStats::dtype(),
        rules: Default::default(),
    };
    assert_eq!(components[slot], descriptor);
    let file = crate::session::VORTEX_SESSION
        .open_options()
        .open_buffer(vortex_buffer::ByteBuffer::from(bytes))
        .unwrap();
    let reader = container::component_reader(&file, slot).unwrap();
    PredicateStats::from_child_reader(reader, file.row_count())
        .await
        .unwrap()
        .expect("counts of the child's shape and the file's rows")
}

/// Every quad of the string-layout store `built` makes, in order, as its
/// row chunks decode.
async fn built_quads(built: BuiltArray) -> Vec<crate::store::SharedQuad> {
    decoded_chunks(&VortexRdfStore::from_built(built).unwrap(), 16).await
}

/// A string-layout build whose terms span batches spells them back from
/// its block store and writes the store one batch writes: under both
/// string layouts and every index set, whether its ranks spill in four
/// bytes or in eight, and whether its merges open every run or two at a
/// time. Its built array holds the one batch's quads.
#[tokio::test]
async fn string_layout_files_are_the_same_in_one_batch_or_many() {
    let share = cost_of(&batch_quads()[..3]);
    for layout in [LayoutStrategy::Default, LayoutStrategy::TypedObject] {
        for indexes in index_sets() {
            let one = raw_stream(batch_quads());
            let want = store_bytes_from(one, layout, indexes.clone(), sizes(DEFAULT_FAN_IN)).await;
            for fan_in in [DEFAULT_FAN_IN, 2] {
                for forced in [None, Some(RankWidth::Eight)] {
                    let _width = forced.map(ForcedRankWidth::set);
                    let _share = ForcedTermShare::set(share);
                    let rec = Recorder::start();
                    let many = raw_stream(batch_quads());
                    let got = store_bytes_from(many, layout, indexes.clone(), sizes(fan_in)).await;
                    let batches = closed(&rec).len();
                    let case = format!(
                        "{layout:?}, {indexes:?}: fan-in {fan_in}, forced width {forced:?}"
                    );
                    assert!(batches >= 10, "{case}: {batches} batches");
                    assert!(got == want, "{case}");
                }
            }
        }

        let build = |quads| {
            sorted_stream::build_array(
                raw_stream(quads),
                layout,
                ALL_INDEX_TYPES.to_vec(),
                sizes(2),
            )
        };
        let one = build(batch_quads()).await.unwrap();
        let _share = ForcedTermShare::set(share);
        let many = build(batch_quads()).await.unwrap();
        assert_eq!(
            built_quads(many).await,
            built_quads(one).await,
            "{layout:?}"
        );
    }
}

/// 200 quads whose roles' terms rank apart: each subject its own, three
/// predicates, 300 objects spread over the quads, the default graph. A
/// chunk of rows in subject order then falls in a few subject blocks, a
/// predicate block and most object blocks at once.
fn spread_quads() -> Vec<RawQuad> {
    (0..200)
        .map(|i| {
            raw(
                &format!("<http://x/s/{i:04}>"),
                &format!("<http://x/p/{}>", i % 3),
                &format!("\"o {:03}\"", i * 37 % 300),
                "",
            )
        })
        .collect()
}

/// The block reads a one-block cache costs a build that spells each block
/// once a chunk: for each chunk of `chunk_rows` rows in the store's order
/// (the quads' term ranks, subject first), the blocks of 64 ranks its terms
/// fall in. Beside it, the blocks all the terms fill.
fn block_reads_a_chunk(quads: &[RawQuad], chunk_rows: usize) -> (usize, usize) {
    let mut terms: Vec<&str> = quads
        .iter()
        .flat_map(|q| [q.s.as_str(), q.p.as_str(), q.o.as_str(), q.g.as_str()])
        .collect();
    terms.sort_unstable();
    terms.dedup();
    let rank = |term: &str| terms.binary_search(&term).unwrap();
    let mut rows: Vec<[usize; 4]> = quads
        .iter()
        .map(|q| [rank(&q.s), rank(&q.p), rank(&q.o), rank(&q.g)])
        .collect();
    rows.sort_unstable();
    rows.dedup();
    let reads = rows
        .chunks(chunk_rows)
        .map(|chunk| {
            let mut blocks: Vec<usize> = chunk.iter().flatten().map(|r| r / 64).collect();
            blocks.sort_unstable();
            blocks.dedup();
            blocks.len()
        })
        .sum();
    (reads, terms.len().div_ceil(64))
}

/// A string-layout build of several batches, spelling its ranks through a
/// block store that caches one block, spells every term (it writes what one
/// batch writes) and reads each block a chunk's ranks fall in once for that
/// chunk: no more reads than the chunks' blocks, though more than the
/// blocks, which a cache of every block would read once each.
#[tokio::test]
async fn a_one_block_cache_reads_each_block_once_a_chunk() {
    let layout = LayoutStrategy::Default;
    let quads = spread_quads();
    let want = store_bytes_from(
        raw_stream(quads.clone()),
        layout,
        vec![],
        sizes(DEFAULT_FAN_IN),
    )
    .await;
    let _share = ForcedTermShare::set(cost_of(&quads[..40]));
    let _cache = ForcedBlockCache::set(1);
    let rec = Recorder::start();
    let got = store_bytes_from(
        raw_stream(quads.clone()),
        layout,
        vec![],
        sizes(DEFAULT_FAN_IN),
    )
    .await;
    let batches = closed(&rec).len();
    assert!(batches >= 3, "{batches} batches");
    assert!(got == want);
    let (most, blocks) = block_reads_a_chunk(&quads, sizes(DEFAULT_FAN_IN).chunk_rows);
    let reads = rec.count(&Event::BlockRead);
    assert!(
        blocks < reads && reads <= most,
        "{reads} block reads: {blocks} blocks, {most} over the chunks"
    );
}

/// A batch closes after the quad that brings its cost to the share, and
/// not before: under what the first three quads' terms cost, the first
/// batch holds exactly those terms.
#[tokio::test]
async fn a_batch_closes_exactly_at_its_share() {
    let quads = batch_quads();
    let mut terms = TermInterner::new(TermOrder::of(LAYOUT));
    for quad in &quads[..3] {
        terms.intern_quad(quad.clone());
    }
    let _share = ForcedTermShare::set(terms.cost());
    let rec = Recorder::start();
    store_bytes_from(raw_stream(quads), LAYOUT, vec![], sizes(DEFAULT_FAN_IN)).await;
    assert_eq!(closed(&rec).first(), Some(&terms.len()));
}

/// Every batch has about the room the first had, wherever the share falls:
/// all but the last hold at least half as many terms, so a build closes few
/// more batches than its terms fill. The interner's allocations grow in
/// steps, and the case to watch is a share between what the terms cost
/// before a step and what the grown allocations cost by themselves: kept for
/// the next batch, they would leave it no room, and every quad would close a
/// batch. A share a byte past what a number of quads cost falls there at
/// each step. The shares start at eight quads, past which the terms of the
/// quad that closes a batch are few beside the batch's.
#[tokio::test]
async fn every_batch_holds_about_as_many_terms_as_the_first() {
    let quads = spread_quads();
    for quads_under in 8..=60 {
        let _share = ForcedTermShare::set(cost_of(&quads[..quads_under]) + 1);
        let rec = Recorder::start();
        sorted_stream::build_array(
            raw_stream(quads.clone()),
            LAYOUT,
            vec![],
            sizes(DEFAULT_FAN_IN),
        )
        .await
        .unwrap();
        let closed = closed(&rec);
        let full = &closed[..closed.len() - 1];
        assert!(
            full.iter().all(|&terms| 2 * terms >= full[0]),
            "a share past {quads_under} quads: {closed:?}"
        );
    }
}

/// A term every batch holds is one term of the dictionary: one predicate
/// and the default graph in every quad, across five batches or more, rank
/// once each.
#[tokio::test]
async fn a_term_in_every_batch_gets_one_rank() {
    let quads: Vec<RawQuad> = (0..40)
        .map(|i| {
            raw(
                &format!("<http://x/s{i:02}>"),
                "<http://x/p>",
                &format!("\"{i}\""),
                "",
            )
        })
        .collect();
    // 40 subjects, 40 objects, the predicate and the default graph.
    let distinct = 40 + 40 + 2;
    let _share = ForcedTermShare::set(cost_of(&quads[..5]));
    let rec = Recorder::start();
    let built =
        sorted_stream::build_array(raw_stream(quads), LAYOUT, vec![], sizes(DEFAULT_FAN_IN))
            .await
            .unwrap();
    let batches = closed(&rec).len();
    assert!(batches >= 5, "{batches} batches");
    assert_eq!(built.dict.unwrap().len(), distinct);
    assert_eq!(built.array.len(), 40);
}

/// A quad a later batch repeats is written once: the merge drops the
/// repeat, though the two batches numbered its terms apart.
#[tokio::test]
async fn a_quad_repeated_across_batches_is_written_once() {
    let mut quads: Vec<RawQuad> = (0..30)
        .map(|i| {
            raw(
                &format!("<http://x/s{i:02}>"),
                "<http://x/p>",
                &format!("\"{i}\""),
                "",
            )
        })
        .collect();
    quads.push(quads[0].clone());
    let _share = ForcedTermShare::set(cost_of(&quads[..3]));
    let rec = Recorder::start();
    let built =
        sorted_stream::build_array(raw_stream(quads), LAYOUT, vec![], sizes(DEFAULT_FAN_IN))
            .await
            .unwrap();
    let batches = closed(&rec).len();
    assert!(batches >= 5, "{batches} batches");
    assert_eq!(built.array.len(), 30);
}

/// An input that ends as a batch closes leaves nothing more to close: six
/// quads of four new terms each, all of one length, under the cost of two,
/// close three batches of eight terms and no empty one.
#[tokio::test]
async fn an_input_ending_at_a_batch_boundary_closes_no_empty_batch() {
    let quads: Vec<RawQuad> = (0..6)
        .map(|i| {
            raw(
                &format!("<http://x/s{i}>"),
                &format!("<http://x/p{i}>"),
                &format!("<http://x/o{i}>"),
                &format!("<http://x/g{i}>"),
            )
        })
        .collect();
    let _share = ForcedTermShare::set(cost_of(&quads[..2]));
    let rec = Recorder::start();
    store_bytes_from(raw_stream(quads), LAYOUT, vec![], sizes(DEFAULT_FAN_IN)).await;
    assert_eq!(closed(&rec), [8, 8, 8]);
}

/// A build of one quad, or of none, writes the same store under any share:
/// a share no quad fits closes the one quad's batch, a share every quad
/// fits closes none, and an empty input closes nothing.
#[tokio::test]
async fn a_single_quad_and_an_empty_input_build_under_any_share() {
    let one = vec![raw("<http://x/s>", "<http://x/p>", "\"o\"", "")];
    for input in [one, vec![]] {
        for indexes in index_sets() {
            let unforced = raw_stream(input.clone());
            let want = store_bytes_from(unforced, LAYOUT, indexes.clone(), sizes(2)).await;
            for share in [0, 1, u64::MAX] {
                let _share = ForcedTermShare::set(share);
                let rec = Recorder::start();
                let forced = raw_stream(input.clone());
                let got = store_bytes_from(forced, LAYOUT, indexes.clone(), sizes(2)).await;
                let want_closed = if share == u64::MAX { 0 } else { input.len() };
                let case = format!("{} quads, {indexes:?}, share {share}", input.len());
                assert_eq!(closed(&rec).len(), want_closed, "{case}");
                assert!(got == want, "{case}");
            }
        }
    }
}

/// A term larger than the whole share is no refusal: the quad that brings
/// it closes its batch, the next quad opens another, and the store is the
/// one batch's.
#[tokio::test]
async fn a_term_larger_than_the_share_closes_its_batch_alone() {
    let big = format!("\"{}\"", "x".repeat(1 << 20));
    let quads = vec![
        raw("<http://x/a>", "<http://x/p>", "\"small\"", ""),
        raw("<http://x/b>", "<http://x/p>", &big, ""),
        raw("<http://x/c>", "<http://x/p>", "\"small\"", ""),
    ];
    let unforced = raw_stream(quads.clone());
    let want = store_bytes_from(unforced, LAYOUT, vec![], sizes(DEFAULT_FAN_IN)).await;
    let _share = ForcedTermShare::set(4_096);
    let rec = Recorder::start();
    let got = store_bytes_from(raw_stream(quads), LAYOUT, vec![], sizes(DEFAULT_FAN_IN)).await;
    // The first batch closes with `big` and the five terms before it; the
    // last holds `<http://x/c>`, the predicate, `"small"` and the graph.
    assert_eq!(closed(&rec), [6, 4]);
    assert!(got == want);
}

/// Two batched builds running at once, their quads arriving in turn, each
/// write what a lone build writes, in run directories of their own.
#[tokio::test]
async fn two_builds_at_once_write_what_one_writes() {
    let indexes = ALL_INDEX_TYPES.to_vec();
    let lone = raw_stream(batch_quads());
    let want = store_bytes_from(lone, LAYOUT, indexes.clone(), sizes(2)).await;
    let _share = ForcedTermShare::set(cost_of(&batch_quads()[..4]));
    let rec = Recorder::start();
    let (a, b) = futures::join!(
        store_bytes_from(
            interleaved(batch_quads()),
            LAYOUT,
            indexes.clone(),
            sizes(2)
        ),
        store_bytes_from(
            interleaved(batch_quads()),
            LAYOUT,
            indexes.clone(),
            sizes(2)
        ),
    );
    let batches = closed(&rec).len();
    assert!(batches >= 20, "{batches} batches");
    assert!(a == want, "the first build");
    assert!(b == want, "the second build");
    let dirs = spill_dirs(&rec);
    assert_eq!(dirs.len(), 2);
    assert_ne!(dirs[0], dirs[1]);
}

/// Two batched builds on two threads at once, as two Python threads run
/// them, each write what a lone build writes, in spill directories of their
/// own: no state the builds keep is shared across threads.
#[test]
fn two_builds_on_two_threads_write_what_one_writes() {
    let indexes = ALL_INDEX_TYPES.to_vec();
    let share = cost_of(&batch_quads()[..4]);
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let lone = raw_stream(batch_quads());
    let want = runtime().block_on(store_bytes_from(lone, LAYOUT, indexes.clone(), sizes(2)));
    let start = std::sync::Barrier::new(2);
    let builds: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..2)
            .map(|_| {
                scope.spawn(|| {
                    let _share = ForcedTermShare::set(share);
                    let rec = Recorder::start();
                    start.wait();
                    let quads = interleaved(batch_quads());
                    let bytes = runtime().block_on(store_bytes_from(
                        quads,
                        LAYOUT,
                        indexes.clone(),
                        sizes(2),
                    ));
                    (bytes, closed(&rec).len(), spill_dirs(&rec))
                })
            })
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).collect()
    });
    for (i, (bytes, batches, dirs)) in builds.iter().enumerate() {
        assert!(*batches >= 10, "build {i}: {batches} batches");
        assert!(*bytes == want, "build {i}");
        assert_eq!(dirs.len(), 1, "build {i}");
    }
    assert_ne!(builds[0].2, builds[1].2);
}

/// A batched build never reads more runs at once than its fan-in, its term
/// merge included: under a fan-in of two, ten batches or more merge their
/// term files two at a time beside the quad runs' merges, and every run
/// opened is closed by the end. `build_array` polls every merge on this
/// thread, so the recorder sees them all.
#[tokio::test]
async fn the_term_merge_opens_at_most_fan_in_runs() {
    let _share = ForcedTermShare::set(cost_of(&batch_quads()[..4]));
    let rec = Recorder::start();
    sorted_stream::build_array(raw_stream(batch_quads()), LAYOUT, vec![], sizes(2))
        .await
        .unwrap();
    let batches = closed(&rec).len();
    assert!(batches >= 10, "{batches} batches");
    let (most, open, merges) = run_files_seen(&rec.events());
    assert!(most <= 2, "{most} runs open at once");
    assert_eq!(open, 0, "runs left open");
    assert!(merges.iter().all(|&runs| runs <= 2), "{merges:?}");
}

/// A batched build deletes each batch's files once it has read them: what
/// it hands the writer is the terms where its layout reads them (the
/// dictionary's windows, or the string layouts' block store) and the runs
/// the writer reads, and once the store is written its run directory is
/// gone.
#[tokio::test]
async fn a_batched_build_leaves_no_spill_files() {
    let _share = ForcedTermShare::set(cost_of(&batch_quads()[..3]));
    let blocks = &["term_blocks.bin", "term_blocks_index.bin"][..];
    for (layout, kept) in [
        (LayoutStrategy::Dictionary, &["dict_windows.bin"][..]),
        (LayoutStrategy::Default, blocks),
        (LayoutStrategy::TypedObject, blocks),
    ] {
        let rec = Recorder::start();
        let built = sorted_stream::build_chunk_stream(
            raw_stream(batch_quads()),
            layout,
            ALL_INDEX_TYPES.to_vec(),
            sizes(2),
            None,
        )
        .await
        .unwrap();
        let batches = closed(&rec).len();
        assert!(batches >= 10, "{layout:?}: {batches} batches");
        let dir = last_spill_dir(&rec);
        let left: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            kept.iter().all(|file| left.iter().any(|name| name == file)),
            "{layout:?}: {left:?}"
        );
        let read = ["terms_", "rank_of_", "granks", "quads_run_"];
        assert!(
            !left
                .iter()
                .any(|name| read.iter().any(|prefix| name.starts_with(prefix))),
            "{layout:?}: {left:?}"
        );
        let mut bytes = Vec::new();
        crate::io::write::built_stream_to_vortex_writer(built, &mut bytes)
            .await
            .unwrap();
        assert!(!dir.exists(), "{layout:?}: {} is left", dir.display());
    }
}
