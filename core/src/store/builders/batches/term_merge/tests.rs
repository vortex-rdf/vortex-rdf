use super::*;
use crate::observe::{Event, Recorder};
use crate::store::builders::DEFAULT_FAN_IN;
use crate::store::builders::interner::TermOrder;

impl TermSink for Vec<String> {
    fn push(&mut self, term: &str) -> Result<()> {
        Vec::push(self, term.to_owned());
        Ok(())
    }
}

/// Batch `b`'s term file under `dir`, holding `terms` (in byte order),
/// and the batch closed over it.
fn write_batch(dir: &Path, b: usize, terms: &[&str]) -> ClosedBatch {
    let mut file = RecordWriter::create(&dir.join(format!("terms_{b}.bin"))).unwrap();
    for term in terms {
        file.write(&(term.len() as u32).to_le_bytes()).unwrap();
        file.write(term.as_bytes()).unwrap();
    }
    file.finish().unwrap();
    ClosedBatch {
        terms: terms.len(),
        runs: 0..0,
    }
}

/// Three batches sharing terms, each in byte order, the empty term in
/// two.
const BATCHES: [&[&str]; 3] = [
    &["", "\"é\"", "<a>", "<c>"],
    &["\"é\"", "<a>", "<b>", "e"],
    &["", "<b>", "<c>", "z"],
];

/// The union of [`BATCHES`], in byte order: each term's global rank.
const MERGED: [&str; 7] = ["", "\"é\"", "<a>", "<b>", "<c>", "e", "z"];

/// A run reader gives back a long term's buffer once a shorter term
/// follows: it keeps at most [`KEPT_TERM_BYTES`] between terms, so a
/// merge of many runs never holds a long term's bytes a run.
#[test]
fn a_run_reader_gives_back_a_long_terms_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let long = "x".repeat(100 << 10);
    write_batch(dir.path(), 0, &[long.as_str(), "y"]);
    let path = dir.path().join("terms_0.bin");
    let mut reader = TermRun::Batch { batch: 0, path }.open().unwrap();
    let mut term = Vec::new();
    reader.next(&mut term).unwrap();
    assert_eq!(term.len(), 100 << 10);
    reader.next(&mut term).unwrap();
    assert_eq!(term, b"y");
    assert!(term.capacity() <= KEPT_TERM_BYTES, "{}", term.capacity());
}

/// Each distinct term reaches the sink once, in byte order, and each
/// batch's terms read back their global ranks, whether the term files
/// merge at once or two at a time; no term file is left.
#[test]
fn the_merge_ranks_each_distinct_term_once_in_byte_order() {
    for fan_in in [DEFAULT_FAN_IN, 2] {
        let dir = tempfile::tempdir().unwrap();
        let batches: Vec<ClosedBatch> = BATCHES
            .iter()
            .enumerate()
            .map(|(b, terms)| write_batch(dir.path(), b, terms))
            .collect();
        let mut sink = Vec::new();
        let ranks = merge_terms(dir.path(), &batches, fan_in, TermOrder::Bytes, &mut sink).unwrap();
        assert_eq!(sink, MERGED, "fan-in {fan_in}");
        assert_eq!(ranks.len, 7);
        assert_eq!(ranks.starts, [0, 4, 8]);
        for (b, terms) in BATCHES.iter().enumerate() {
            let want: Vec<u64> = terms
                .iter()
                .map(|term| MERGED.iter().position(|t| t == term).unwrap() as u64)
                .collect();
            assert_eq!(ranks.granks_of(b, terms.len()).unwrap(), want, "batch {b}");
        }
        let mut left: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(left, ["granks.bin"], "fan-in {fan_in}");
        ranks.delete().unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

/// Ten batches under a fan-in of two merge two term files at a time,
/// nine merges in all, and close every file they open.
#[test]
fn the_merge_opens_at_most_fan_in_runs() {
    let dir = tempfile::tempdir().unwrap();
    let words: Vec<String> = (0..10).map(|i| format!("<w{i}>")).collect();
    let batches: Vec<ClosedBatch> = (0..10)
        .map(|b| write_batch(dir.path(), b, &["<p>", &words[b]]))
        .collect();
    let rec = Recorder::start();
    let mut sink = Vec::new();
    let ranks = merge_terms(dir.path(), &batches, 2, TermOrder::Bytes, &mut sink).unwrap();
    assert_eq!(ranks.len, 11);
    let (mut open, mut most) = (0usize, 0usize);
    let mut merges = Vec::new();
    for event in rec.events() {
        match event {
            Event::RunFileOpened => {
                open += 1;
                most = most.max(open);
            }
            Event::RunFileClosed => open -= 1,
            Event::MergeOpened(runs) => merges.push(runs),
            _ => {}
        }
    }
    assert_eq!(merges, [2; 9]);
    assert_eq!(most, 2);
    assert_eq!(open, 0);
}

/// A term file cut inside a record, or holding more terms than its batch
/// closed with, fails the merge with a `Deserialization` error.
#[test]
fn a_corrupt_term_file_fails_the_merge() {
    let dir = tempfile::tempdir().unwrap();
    let batches = [write_batch(dir.path(), 0, &["<a>", "<b>"])];
    let path = dir.path().join("terms_0.bin");
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    let error =
        merge_terms(dir.path(), &batches, 2, TermOrder::Bytes, &mut Vec::new()).unwrap_err();
    assert!(
        matches!(&error, VortexRdfError::Deserialization(m) if m.contains("EOF")),
        "{error}"
    );

    let dir = tempfile::tempdir().unwrap();
    let mut batches = [write_batch(dir.path(), 0, &["<a>", "<b>"])];
    batches[0].terms = 1;
    let error =
        merge_terms(dir.path(), &batches, 2, TermOrder::Bytes, &mut Vec::new()).unwrap_err();
    assert!(
        matches!(&error, VortexRdfError::Deserialization(m)
            if m == "spilled term of batch 0 is at 1, where its 1 terms put 1"),
        "{error}"
    );
}

/// A term file out of the build's order fails the merge with a
/// `Deserialization` error rather than building a dictionary out of
/// order: out of byte order under it, and in byte order but out of the
/// dictionary's under that one.
#[test]
fn a_term_file_out_of_order_fails_the_merge() {
    let cases: [(TermOrder, [&[&str]; 2]); 2] = [
        (TermOrder::Bytes, [&["<a>", "<c>"], &["<d>", "<b>"]]),
        (
            TermOrder::Dictionary,
            [&["\"b\"", "<a>"], &["<a>", "\"c\""]],
        ),
    ];
    for (order, files) in cases {
        let dir = tempfile::tempdir().unwrap();
        let batches = [
            write_batch(dir.path(), 0, files[0]),
            write_batch(dir.path(), 1, files[1]),
        ];
        let error = merge_terms(dir.path(), &batches, 2, order, &mut Vec::new()).unwrap_err();
        assert!(
            matches!(&error, VortexRdfError::Deserialization(m)
                if m == "spilled terms are out of order"),
            "{order:?}: {error}"
        );
    }
}

/// Three batches sharing terms, each in the dictionary's order: by type,
/// then by value, where their bytes order them otherwise.
const TYPED_BATCHES: [&[&str]; 3] = [
    &[
        "",
        "\"b\"",
        "\"9\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        "\"10\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        "<a>",
    ],
    &[
        "\"a\"",
        "\"b\"",
        "\"a\"@en",
        "\"010\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        "\"x\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        "_:b",
    ],
    &[
        "",
        "\"a\"@en",
        "\"10\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        "<a>",
        "<b>",
    ],
];

/// The union of [`TYPED_BATCHES`], in the dictionary's order.
const TYPED_MERGED: [&str; 11] = [
    "",
    "\"a\"",
    "\"b\"",
    "\"a\"@en",
    "\"9\"^^<http://www.w3.org/2001/XMLSchema#integer>",
    "\"010\"^^<http://www.w3.org/2001/XMLSchema#integer>",
    "\"10\"^^<http://www.w3.org/2001/XMLSchema#integer>",
    "\"x\"^^<http://www.w3.org/2001/XMLSchema#integer>",
    "<a>",
    "<b>",
    "_:b",
];

/// A Dictionary build's batches merge in the dictionary's order: each
/// distinct term reaches the sink once, in that order, and each batch's
/// terms read back their global ranks, whether the term files merge at once
/// or two at a time, a pre-merged run's terms keyed again as they are read.
#[test]
fn the_merge_ranks_each_distinct_term_once_in_the_dictionarys_order() {
    use crate::store::layouts::dictionary::order::cmp_terms;

    // The fixtures are in the order, and their bytes are not.
    for terms in TYPED_BATCHES.iter().chain([&TYPED_MERGED.as_slice()]) {
        assert!(
            terms
                .windows(2)
                .all(|pair| cmp_terms(pair[0], pair[1]).is_lt())
        );
    }
    assert!(TYPED_MERGED.windows(2).any(|pair| pair[0] > pair[1]));
    for fan_in in [DEFAULT_FAN_IN, 2] {
        let dir = tempfile::tempdir().unwrap();
        let batches: Vec<ClosedBatch> = TYPED_BATCHES
            .iter()
            .enumerate()
            .map(|(b, terms)| write_batch(dir.path(), b, terms))
            .collect();
        let mut sink = Vec::new();
        let ranks = merge_terms(
            dir.path(),
            &batches,
            fan_in,
            TermOrder::Dictionary,
            &mut sink,
        )
        .unwrap();
        assert_eq!(sink, TYPED_MERGED, "fan-in {fan_in}");
        assert_eq!(ranks.len, 11);
        for (b, terms) in TYPED_BATCHES.iter().enumerate() {
            let want: Vec<u64> = terms
                .iter()
                .map(|term| TYPED_MERGED.iter().position(|t| t == term).unwrap() as u64)
                .collect();
            assert_eq!(ranks.granks_of(b, terms.len()).unwrap(), want, "batch {b}");
        }
    }
}

/// A spilled term that is not UTF-8 has no key: it fails a merge in the
/// dictionary's order with a `Deserialization` error as it is read, first
/// of its run or after another term.
#[test]
fn a_term_that_is_not_utf8_fails_a_merge_in_the_dictionarys_order() {
    for first in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let batches = [
            write_batch(dir.path(), 0, &["<a>", "<b>"]),
            write_batch(dir.path(), 1, &["<a>", "<c>"]),
        ];
        let path = dir.path().join("terms_0.bin");
        let mut bytes = std::fs::read(&path).unwrap();
        // The second byte of a term's three: the first term's, or the
        // second's.
        let at = if first { 5 } else { 12 };
        assert_eq!(bytes[at], if first { b'a' } else { b'b' });
        bytes[at] = 0xff;
        std::fs::write(&path, &bytes).unwrap();
        let error = merge_terms(
            dir.path(),
            &batches,
            2,
            TermOrder::Dictionary,
            &mut Vec::new(),
        )
        .unwrap_err();
        assert!(
            matches!(&error, VortexRdfError::Deserialization(m) if m.contains("not UTF-8")),
            "first {first}: {error}"
        );
    }
}
