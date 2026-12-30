use super::*;
use crate::observe::{Event, Recorder};
use vortex_array::arrays::VarBinViewArray;

mod by_key;

/// A batch lookup answers as the lookups one at a time, duplicates,
/// absent terms and a non-canonical spelling included, and decodes every
/// probe of its exact lookups into one scratch buffer. The galloping
/// bound agrees with the bisection wherever it starts.
#[test]
fn a_batch_lookup_answers_as_single_ones_through_one_scratch() {
    let terms: Vec<String> = (0..1024)
        .map(|i| format!("<http://example.org/term/{i:05}>"))
        .collect();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let dict = TermDictionary::compress_windowed(plain, 32).unwrap();
    let mut batch: Vec<&str> = (0..1024)
        .rev()
        .step_by(7)
        .map(|i| terms[i].as_str())
        .collect();
    batch.extend([
        terms[3].as_str(),
        terms[3].as_str(),
        "<http://example.org/term/00003x>",
    ]);
    batch.extend([
        "<http://example.org/term/zzz>",
        "<http://example.org/a>",
        terms[1023].as_str(),
    ]);
    let mut rec = Recorder::start();
    let codes = dict.encode_many(&batch).unwrap();
    // The absent terms are spelled canonically already: none takes a
    // second lookup.
    assert_eq!(rec.take_count(&Event::ScratchGrown { fresh: true }), 1);
    let one_at_a_time: Vec<_> = batch.iter().map(|t| dict.encode(t).unwrap()).collect();
    assert_eq!(codes, one_at_a_time);
    // Each search runs only past the one before, measured in one window,
    // which a lookup one at a time searches whole. Terms two apart
    // gallop: under half the probes of the lookups one at a time. Terms
    // sixteen apart gallop too, about 2 log2(16) probes each. Terms 128
    // apart, too far apart to gallop, are searched as a lookup one at a
    // time is, past where the one before landed: never more than one
    // search of the window.
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let one_window = TermDictionary::compress_windowed(plain, usize::MAX).unwrap();
    let mut probes = |batch: &[&str]| {
        rec.take();
        one_window.encode_many(batch).unwrap();
        rec.take_count(&Event::TermDecompressed)
    };
    let every =
        |step: usize| -> Vec<&str> { (0..1024).step_by(step).map(|i| terms[i].as_str()).collect() };
    let dense = every(2);
    let single = {
        let rec = Recorder::start();
        for term in &dense {
            one_window.encode_exact(term);
        }
        rec.count(&Event::TermDecompressed)
    };
    let batched = probes(&dense);
    assert!(
        batched * 2 < single,
        "{batched} probes, {single} one at a time"
    );
    let batched = probes(&every(16));
    assert!(batched <= 64 * 10, "{batched} probes for 64 terms 16 apart");
    let batched = probes(&every(128));
    assert!(batched <= 8 * 11, "{batched} probes for 8 terms 128 apart");
    // A tolerated spelling (no angle brackets) resolves through the
    // fallback; a malformed miss is the error.
    assert_eq!(
        dict.encode_many(&["http://example.org/term/00010", terms[2].as_str()])
            .unwrap(),
        vec![Some(10), Some(2)]
    );
    assert!(
        dict.encode_many(&[terms[0].as_str(), "\"unterminated"])
            .is_err()
    );

    // Galloped or bisected, the bound is the bisection's, and a bound `d`
    // positions in takes a gallop about `2 log2(d)` probes.
    let values: Vec<usize> = (0..100).map(|i| i * 3).collect();
    for start in 0..values.len() {
        for needle in 0..310 {
            let want = lower_bound_by(start..values.len(), |i| values[i] < needle);
            for gallop in [true, false] {
                let mut probes = 0;
                let bound = lower_bound_from(start..values.len(), gallop, |i| {
                    probes += 1;
                    values[i] < needle
                });
                assert_eq!(bound, want, "from {start} for {needle}, {gallop}");
                let positions = if gallop {
                    want - start + 2
                } else {
                    values.len() - start + 1
                };
                let most = positions.ilog2() as usize * if gallop { 2 } else { 1 } + 1;
                assert!(probes <= most, "{probes} probes from {start} for {needle}");
            }
        }
    }
}

/// A lookup finds its window by the windows' first and last terms before
/// it reads a term, as a file-backed lookup does: a window's first or
/// last term, a term between two windows and one outside them all
/// decompress none, and any other term only terms of its own window, one
/// bisection of its inner terms at most.
#[test]
fn a_lookup_finds_its_window_by_the_bounds_first() {
    // Even numbers only, so an odd one lies between two terms.
    let spell = |n: usize| format!("<http://example.org/term/{n:05}>");
    let terms: Vec<String> = (0..4096).map(|i| spell(2 * i)).collect();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let dict = TermDictionary::compress_windowed(plain, 256).unwrap();
    assert_eq!(dict.term_chunks().len(), 16, "16 windows");
    // One bisection of a window's 254 inner terms.
    let inner_bisection = 8;
    let mut rec = Recorder::start();
    let mut decompressed = || rec.take_count(&Event::TermDecompressed);
    for (i, term) in terms.iter().enumerate() {
        assert_eq!(dict.encode_exact(term), Some(i as TermCode));
        let read = decompressed();
        if matches!(i % 256, 0 | 255) {
            assert_eq!(read, 0, "encode {i}, a window's bound");
        } else {
            assert!(read <= inner_bisection, "encode {i}: {read}");
        }
        assert_eq!(dict.lower_bound(term), i as TermCode);
        let read = decompressed();
        if i % 256 == 0 {
            assert_eq!(read, 0, "lower_bound {i}, a window's first");
        } else {
            assert!(read <= inner_bisection, "lower_bound {i}: {read}");
        }
    }
    // Between window 0's last and window 1's first; below and past all.
    let between = spell(511);
    for (absent, lower_bound) in [
        (between.as_str(), 256),
        ("<http://example.org/a>", 0),
        ("<http://example.org/zzz>", 4096),
    ] {
        assert_eq!(dict.encode_exact(absent), None, "{absent}");
        assert_eq!(dict.lower_bound(absent), lower_bound, "{absent}");
        assert_eq!(decompressed(), 0, "{absent}");
    }
}

/// A window keeps every 512th of its inner terms once a search has
/// decompressed it (its search samples), so a warm lookup bisects the
/// samples without decompressing any, then one run of at most 511 terms:
/// nine decompressions at most, where a bisection of a window's 8,190
/// inner terms takes up to thirteen, which a cold lookup never exceeds.
/// A batch of needles far apart searches as the lookups one at a time.
#[test]
fn a_warm_lookup_bisects_one_run_between_samples() {
    // Even numbers only, so an odd one lies between two terms.
    let spell = |n: usize| format!("<http://example.org/term/{n:06}>");
    let terms: Vec<String> = (0..16_384).map(|i| spell(2 * i)).collect();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let dict = TermDictionary::compress_windowed(plain, 8192).unwrap();
    assert_eq!(dict.term_chunks().len(), 2, "2 windows");
    // One bisection of a window's inner terms, and of a run's.
    let (window, run) = (13, 9);
    let mut rec = Recorder::start();
    let mut decompressed = || rec.take_count(&Event::TermDecompressed);
    for (pass, most) in [("cold", window), ("warm", run)] {
        for (i, term) in terms.iter().enumerate() {
            assert_eq!(dict.encode_exact(term), Some(i as TermCode));
            let read = decompressed();
            assert!(read <= most, "{pass} encode {i}: {read}");
            let absent = spell(2 * i + 1);
            assert_eq!(dict.lower_bound(&absent), (i + 1) as TermCode);
            let read = decompressed();
            assert!(read <= most, "{pass} lower_bound {absent}: {read}");
        }
    }
    let sparse: Vec<&str> = terms.iter().step_by(300).map(String::as_str).collect();
    let codes = dict.encode_many(&sparse).unwrap();
    let want: Vec<Option<TermCode>> = (0..terms.len())
        .step_by(300)
        .map(|i| Some(i as TermCode))
        .collect();
    assert_eq!(codes, want);
    let read = decompressed();
    assert!(
        read <= sparse.len() * run,
        "{read} for {} terms 300 apart",
        sparse.len()
    );
}

/// A single-term read — an encode, a lower bound, a decode — decodes every
/// probe into one scratch buffer, so it allocates one buffer at most, and
/// none when the chunks' bounds answer it, as they do a chunk's first and
/// last term.
#[test]
fn a_single_term_read_allocates_one_scratch() {
    let terms: Vec<String> = (0..1024)
        .map(|i| format!("<http://example.org/term/{i:05}>"))
        .collect();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let dict = TermDictionary::compress_windowed(plain, 32).unwrap();
    assert_eq!(dict.term_chunks().len(), 32, "32 windows");
    let mut rec = Recorder::start();
    let mut fresh = || rec.take_count(&Event::ScratchGrown { fresh: true });
    for (i, term) in terms.iter().enumerate() {
        let (first, last) = (i % 32 == 0, i % 32 == 31);
        assert_eq!(dict.encode_exact(term), Some(i as TermCode));
        assert_eq!(fresh(), usize::from(!(first || last)), "encode {i}");
        assert_eq!(dict.lower_bound(term), i as TermCode);
        assert_eq!(fresh(), usize::from(!(first || last)), "lower_bound {i}");
        assert_eq!(dict.decode(i as TermCode).as_deref(), Some(term.as_str()));
        assert_eq!(fresh(), 1, "decode {i}");
    }
}

/// A batch decode reads every term into one scratch buffer, however many
/// chunks its codes cross and in whatever order: it allocates one buffer,
/// and answers as the decodes one at a time.
#[test]
fn a_batch_decode_allocates_one_scratch_across_chunks() {
    let terms: Vec<String> = (0..1024)
        .map(|i| format!("<http://example.org/term/{i:05}>"))
        .collect();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let dict = TermDictionary::compress_windowed(plain, 32).unwrap();
    assert_eq!(dict.term_chunks().len(), 32, "32 windows");
    // Every chunk, out of order, a repeat and an out-of-range code.
    let codes: Vec<TermCode> = (0..1024)
        .rev()
        .step_by(5)
        .chain([3, 3, 900, 5000])
        .map(|i| i as TermCode)
        .collect();
    let mut rec = Recorder::start();
    let mut got = vec![None; codes.len()];
    dict.decode_many_with(&codes, |i, term| got[i] = term.map(str::to_owned));
    assert_eq!(rec.take_count(&Event::ScratchGrown { fresh: true }), 1);
    let one_at_a_time: Vec<Option<String>> = codes.iter().map(|&c| dict.decode(c)).collect();
    assert_eq!(got, one_at_a_time);
    assert_eq!(got[got.len() - 2].as_deref(), Some(terms[900].as_str()));
    assert_eq!(got[got.len() - 1], None);
}

/// A lookup's buffer starts with room for terms of usual length, so the
/// probes of a search over such terms — of whatever lengths, in a single
/// chunk — never grow it.
#[test]
fn a_lookup_over_usual_terms_never_regrows_its_scratch() {
    let terms: Vec<String> = (0..512)
        .map(|i| format!("<http://example.org/{}/{i:04}>", "x".repeat(i % 90)))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let dict = TermDictionary::compress_windowed(plain, usize::MAX).unwrap();
    let chunks = dict.term_chunks();
    assert!(chunks.len() == 1 && chunks[0].is::<vortex_fsst::FSST>());
    let rec = Recorder::start();
    for (i, term) in terms.iter().enumerate() {
        assert_eq!(dict.encode_exact(term), Some(i as TermCode));
        assert_eq!(dict.lower_bound(term), i as TermCode);
    }
    assert_eq!(rec.count(&Event::ScratchGrown { fresh: false }), 0);
}

/// `filter_codes` passes, fails and leaves undecided what `eval` does on
/// each candidate's spelling, and decompresses no term its part of its
/// section, a code range or its value decides: only the terms a text
/// decides, less the IRIs a prefix's code range does.
#[test]
fn filter_codes_reads_only_the_terms_their_text_decides() {
    use crate::store::layouts::dictionary::order::TermKey;
    use crate::store::layouts::dictionary::predicates::testing::predicates;
    use crate::store::layouts::dictionary::predicates::{PartVerdict, Verdict};
    use crate::store::layouts::dictionary::verdicts::tests::{dictionary, every_kind_of_term};

    let (dict, terms) = dictionary(every_kind_of_term());
    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    let (mut read, mut spared) = (0, 0);
    for predicate in predicates() {
        let mut rec = Recorder::start();
        let (passed, undecided) = dict.filter_codes(&predicate, &all).unwrap();
        let decompressed = rec.take_count(&Event::TermDecompressed);
        let (mut want_passed, mut want_undecided, mut by_text) = (Vec::new(), Vec::new(), 0);
        for (code, term) in terms.iter().enumerate() {
            match predicate.eval(term) {
                Verdict::True => want_passed.push(code as TermCode),
                Verdict::Unknown => want_undecided.push(code as TermCode),
                Verdict::False => {}
            }
            let key = TermKey::of(term);
            if predicate.part_verdict(key.class(), key.label(), key.valued()) == PartVerdict::ByText
            {
                by_text += 1;
            }
        }
        assert_eq!(passed.as_slice(), &want_passed[..], "{predicate}: passed");
        assert_eq!(
            undecided.as_slice(),
            &want_undecided[..],
            "{predicate}: undecided"
        );
        assert!(
            decompressed <= by_text,
            "{predicate}: {decompressed} terms read, {by_text} decided by their text"
        );
        read += decompressed;
        spared += terms.len() - decompressed;
    }
    assert!(read > 0 && spared > 5 * read, "{read} read, {spared} not");
}
