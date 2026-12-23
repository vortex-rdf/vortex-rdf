use vortex_array::arrays::VarBinViewArray;
use vortex_array::{IntoArray, VortexSessionExecute};

use super::*;
use crate::observe::{Event, Recorder};
use crate::session::VORTEX_SESSION;
use crate::store::array::serialized_bytes;
use crate::store::test_hooks::SampleSize;
use crate::tests::heap::peak_growth;

/// The values a word at a time gives, the last word zero-padded and the
/// length folded in: a word and the same word with a zero byte after it
/// hash apart.
#[test]
fn the_stable_hash_is_pinned() {
    assert_eq!(stable_hash(b""), 0xf52a_15e9_a9b5_e89b);
    assert_eq!(stable_hash(b"a"), 0x80c4_b095_2edd_6a61);
    assert_eq!(
        stable_hash(b"<http://example.org/a>"),
        0xf35a_669f_297d_66cc
    );
    assert_eq!(stable_hash("\"café\"@fr".as_bytes()), 0x4c7a_9284_1055_70a1);
    assert_eq!(stable_hash(b"abcdefgh"), 0x40b0_35bb_383d_2323);
    assert_eq!(stable_hash(b"abcdefgh\0"), 0xbae1_b7bd_d66d_92ca);
}

/// `terms` in a sample's order: by hash, then by bytes.
fn by_hash<'a>(terms: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
    let mut terms: Vec<&str> = terms.into_iter().collect();
    terms.sort_unstable_by_key(|t| (stable_hash(t.as_bytes()), *t));
    terms
}

fn byte_order(mut terms: Vec<&str>) -> Vec<&str> {
    terms.sort_unstable();
    terms
}

fn iris(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("<http://x/{i}>")).collect()
}

#[test]
fn a_sample_holds_the_terms_of_least_hash() {
    let _size = SampleSize::set((3, usize::MAX));
    let terms = iris(40);
    let want = byte_order(by_hash(terms.iter().map(String::as_str))[..3].to_vec());
    let sample = TermSample::of(terms.iter().map(String::as_str));
    assert_eq!(sample.byte_ordered(), want);
    assert_eq!(sample.byte_ordered().len(), 3);
}

/// A sample drawn through its buffer, cut back many times over, is the
/// one every key sorted gives: the same terms, and the same key past
/// them, whichever limit ends it.
#[test]
fn a_sample_drawn_through_cuts_is_the_one_every_key_sorted_gives() {
    let terms = iris(200);
    let sorted = by_hash(terms.iter().map(String::as_str));
    for limits in [
        (1, usize::MAX),
        (3, usize::MAX),
        (7, 300),
        (50, usize::MAX),
        (199, 1 << 20),
    ] {
        let _size = SampleSize::set(limits);
        let drawn = TermSample::of(terms.iter().map(String::as_str));
        let (every, past) = take_prefix(sorted.iter().map(|t| (stable_hash(t.as_bytes()), *t)));
        let picked: Vec<Key<&str>> = (drawn.picked.iter())
            .map(|(hash, term)| (*hash, &**term))
            .collect();
        assert_eq!(picked, every, "{limits:?}");
        let drawn_past = drawn.past.as_ref().map(|(hash, term)| (*hash, &**term));
        assert_eq!(drawn_past, past, "{limits:?}");
    }
}

#[test]
fn a_sample_stops_before_the_term_past_its_byte_cap() {
    let terms = iris(40);
    let order = by_hash(terms.iter().map(String::as_str));
    // Room for the two least, not for the third (12 bytes at least).
    let _size = SampleSize::set((100, order[0].len() + order[1].len() + 1));
    let sample = TermSample::of(terms.iter().map(String::as_str));
    assert_eq!(sample.byte_ordered(), byte_order(order[..2].to_vec()));
}

/// Three terms in hash order: the short term of least hash `a`, the
/// first long term `u` past it, and a short term `v` past `u`. Under a
/// byte cap of `a` and `u` less one byte, `u` ends the sample, and `v`,
/// which would fit, stays out: a sample is a prefix.
fn short_long_short() -> (String, String, String) {
    let shorts: Vec<String> = (0..500).map(|i| format!("s{i}")).collect();
    let longs: Vec<String> = (0..500).map(|i| format!("{i:>100}")).collect();
    let key = |t: &String| (stable_hash(t.as_bytes()), t.clone());
    let a = shorts.iter().min_by_key(|t| key(t)).unwrap();
    let u = longs
        .iter()
        .filter(|t| key(t) > key(a))
        .min_by_key(|t| key(t))
        .unwrap();
    let v = shorts
        .iter()
        .filter(|t| key(t) > key(u))
        .min_by_key(|t| key(t))
        .unwrap();
    (a.clone(), u.clone(), v.clone())
}

#[test]
fn a_sample_takes_no_term_past_the_first_that_breaks_its_cap() {
    let (a, u, v) = short_long_short();
    let _size = SampleSize::set((100, a.len() + u.len() - 1));
    let sample = TermSample::of([a.as_str(), u.as_str(), v.as_str()]);
    assert_eq!(sample.byte_ordered(), [a.as_str()]);
}

/// `u` breaks the cap in its own batch, so the batch leaves it out of
/// the sample, and `v`, in a later batch, would fit: the sample must
/// still stop at `u`, as the sample of all three does.
#[test]
fn a_term_past_the_byte_cap_in_its_own_batch_still_ends_a_folded_sample() {
    let (a, u, v) = short_long_short();
    let _size = SampleSize::set((100, a.len() + u.len() - 1));
    let mut folded = TermSample::of([a.as_str(), u.as_str()]);
    folded.absorb([v.as_str()]);
    assert_eq!(folded.byte_ordered(), [a.as_str()]);
}

/// A term longer than the byte cap could never be sampled, so it is no
/// candidate: it does not end the sample of the terms around it.
#[test]
fn a_term_longer_than_the_byte_cap_is_no_candidate() {
    let terms = iris(40);
    // A 1,000-byte term ahead of all of them in hash order.
    let least = terms
        .iter()
        .map(|t| stable_hash(t.as_bytes()))
        .min()
        .unwrap();
    let huge = (0..)
        .map(|i| format!("{i:h>1000}"))
        .find(|t| stable_hash(t.as_bytes()) < least)
        .unwrap();
    let _size = SampleSize::set((10, 999));
    let with_huge = TermSample::of(terms.iter().map(String::as_str).chain([huge.as_str()]));
    let without = TermSample::of(terms.iter().map(String::as_str));
    assert_eq!(with_huge.byte_ordered(), without.byte_ordered());
    assert_eq!(with_huge.byte_ordered().len(), 10);
}

/// 300 terms of 1 to 40 bytes, split into three overlapping batches
/// (every seventh term in all three).
fn uneven_batches() -> (Vec<String>, [Vec<String>; 3]) {
    let terms: Vec<String> = (0..300usize)
        .map(|i| format!("{i:0>width$}", width = 1 + i * 7 % 40))
        .collect();
    let mut batches: [Vec<String>; 3] = Default::default();
    for (i, t) in terms.iter().enumerate() {
        for (b, batch) in batches.iter_mut().enumerate() {
            if i % 7 == 0 || i % 3 == b {
                batch.push(t.clone());
            }
        }
    }
    (terms, batches)
}

fn sample_of(terms: &[String]) -> TermSample {
    TermSample::of(terms.iter().map(String::as_str))
}

/// Batches folded in, in any order, leave the sample of their union:
/// the same terms, and the same key past them.
#[test]
fn batches_folded_in_any_order_leave_the_sample_of_the_union() {
    let (terms, [b0, b1, b2]) = uneven_batches();
    for limits in [
        (5, usize::MAX),
        (50, usize::MAX),
        (50, 400),
        (7, 60),
        (1_000, usize::MAX),
        (1_000, 300),
        (1_000, 40),
    ] {
        let _size = SampleSize::set(limits);
        let whole = sample_of(&terms);
        for order in [[&b0, &b1, &b2], [&b1, &b0, &b2], [&b2, &b1, &b0]] {
            let mut folded = TermSample::new();
            for batch in order {
                folded.absorb(batch.iter().map(String::as_str));
            }
            assert_eq!(folded.byte_ordered(), whole.byte_ordered(), "{limits:?}");
            assert_eq!(folded.past, whole.past, "{limits:?}");
        }
    }
}

/// A batch folded into a full sample is drawn borrowed, below the
/// sample's own `past`: the heap grows by the batch's least keys and a
/// term, never by a second sample of boxed terms.
#[test]
fn absorbing_a_batch_holds_no_second_sample() {
    let _size = SampleSize::set((1_000, usize::MAX));
    let long = |batch: usize| -> Vec<String> {
        (0..4_000)
            .map(|i| format!("{batch}/{i}/{}", "x".repeat(2_000)))
            .collect()
    };
    let (first, second) = (long(0), long(1));
    let mut sample = TermSample::new();
    sample.absorb(first.iter().map(String::as_str));
    let held: usize = sample.byte_ordered().iter().map(|t| t.len()).sum();
    assert!(held > 2_000_000, "{held}");
    let ((), growth) = peak_growth(|| sample.absorb(second.iter().map(String::as_str)));
    assert!(
        growth < held / 10,
        "grew {growth} B beside a {held}-byte sample"
    );
}

#[test]
fn a_small_dictionary_is_its_own_sample_in_byte_order() {
    let terms = iris(1_000);
    let sample = sample_of(&terms);
    assert_eq!(
        sample.byte_ordered(),
        byte_order(terms.iter().map(String::as_str).collect())
    );
}

/// Distinct terms of words and numbers in byte order, as a build hands
/// them over: varied enough that a sample of other terms, or of the same
/// terms in another order, trains another symbol table.
fn worded(n: usize) -> Vec<String> {
    const WORDS: [&str; 8] = [
        "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
    ];
    let mut terms: Vec<String> = (0..n)
        .map(|i| match i % 3 {
            0 => format!(
                "<http://example.org/{}/{}>",
                WORDS[i % 8],
                i * 7_919 % 10_007
            ),
            1 => format!("\"{} {} {i}\"@en", WORDS[i * 5 % 8], WORDS[i * 3 % 8]),
            _ => format!("\"{}\"^^<http://www.w3.org/2001/XMLSchema#integer>", i * 31),
        })
        .collect();
    terms.sort_unstable();
    terms
}

/// Trained on borrowed terms, a compressor is the one their sample,
/// copied out, trains: the same terms in the same order, whichever limit
/// ends the sample, or none.
#[test]
fn training_on_borrowed_terms_trains_the_sampled_compressor() {
    let terms = worded(400);
    let probe = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str)).into_array();
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    for limits in [
        (1, usize::MAX),
        (40, usize::MAX),
        (40, 600),
        (1_000, 2_000),
        (1_000, usize::MAX),
    ] {
        let _size = SampleSize::set(limits);
        let borrowed = TermCompressor::train(terms.iter().map(String::as_str)).unwrap();
        let copied = sample_of(&terms).train().unwrap();
        assert_eq!(
            serialized_bytes(&borrowed.compress(&probe, &mut ctx).unwrap().into_array()),
            serialized_bytes(&copied.compress(&probe, &mut ctx).unwrap().into_array()),
            "{limits:?}"
        );
    }
}

/// A set within both limits is its own sample, so training takes all of
/// it in byte order, however it is handed over, without drawing a
/// sample by hash; past a limit it draws one.
#[test]
fn a_set_within_the_limits_trains_without_drawing_a_sample() {
    let terms = worded(400);
    let probe = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str)).into_array();
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let mut rec = Recorder::start();
    let sorted = TermCompressor::train(terms.iter().map(String::as_str)).unwrap();
    let reversed = TermCompressor::train(terms.iter().rev().map(String::as_str)).unwrap();
    assert_eq!(rec.take_count(&Event::SampleDrawn), 0);
    assert_eq!(
        serialized_bytes(&sorted.compress(&probe, &mut ctx).unwrap().into_array()),
        serialized_bytes(&reversed.compress(&probe, &mut ctx).unwrap().into_array()),
    );
    let _size = SampleSize::set((399, usize::MAX));
    TermCompressor::train(terms.iter().map(String::as_str)).unwrap();
    assert_eq!(rec.take_count(&Event::SampleDrawn), 1);
}

#[test]
fn training_on_split_batches_equals_training_on_the_whole() {
    let _size = SampleSize::set((40, usize::MAX));
    let terms: Vec<String> = (0..500)
        .map(|i| format!("<http://example.org/item/{i}>"))
        .collect();
    let mut merged = TermSample::new();
    for part in terms.chunks(125) {
        merged.absorb(part.iter().map(String::as_str));
    }
    let whole = sample_of(&terms);
    let probe = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str)).into_array();
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let from_merged = merged.train().unwrap().compress(&probe, &mut ctx).unwrap();
    let from_whole = whole.train().unwrap().compress(&probe, &mut ctx).unwrap();
    assert_eq!(
        serialized_bytes(&from_merged.into_array()),
        serialized_bytes(&from_whole.into_array())
    );
}
