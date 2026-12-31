//! A file-backed dictionary's value columns: a leaf read where a
//! predicate's verdicts, a valued needle's lookup or a read of values by
//! code (a list's or a range's) needs its values, and no term where they
//! decide or are what is asked for.

use vortex_buffer::Buffer;
use vortex_mask::Mask;

use super::*;
use crate::common::vocab::XSD;
use crate::io::read::available_parallelism;
use crate::observe::{Event, Recorder};
use crate::store::layouts::dictionary::order::testing::{
    DATE_CELLS, dates, datetimes, day, in_order, zoned_days,
};
use crate::store::layouts::dictionary::order::{OrderedBy, TermKey, TermValue, ValueColumn};
use crate::store::layouts::dictionary::predicates::PartVerdict;
use crate::store::layouts::dictionary::predicates::testing::{
    all, p, predicates, temporal_comparisons,
};
use crate::store::layouts::dictionary::values::ValueBuffer;
use crate::store::layouts::dictionary::values::by_code::tests::{
    date_rows, datetime_rows, datetimes_after_integers, rows_of,
};
use crate::store::layouts::dictionary::verdicts::VerdictReads as _;
use crate::store::layouts::dictionary::verdicts::tests::{
    assert_answers_as_spelled, bracketed_terms, date_windows, every_kind_of_term, ranges_by_hand,
    temporal_terms,
};
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::test_hooks::CodeBase;

use super::super::values::{VALUE_CACHE_BYTES, VALUE_ENTRY_OVERHEAD};

fn integer(lexical: &str) -> String {
    format!("\"{lexical}\"^^<{XSD}integer>")
}

/// The integers `3 * i` below 30,000, in code order after 500 strings and
/// before 500 IRIs, in windows of 1,000 terms: the integers' values are in
/// eleven leaves of the `int` column, the first and the last of 500.
fn integers_in_windows() -> Vec<String> {
    let mut terms: Vec<String> = (0..10_000).map(|i| integer(&(3 * i).to_string())).collect();
    terms.extend((0..500).map(|i| format!("\"w{i}\"")));
    terms.extend((0..500).map(|i| format!("<http://example.org/{i}>")));
    in_order(terms)
}

/// How many of `codes`' terms `predicate` decides by their text.
fn decided_by_text(predicate: &TermPredicate, terms: &[String], codes: &[TermCode]) -> usize {
    let by_text = |code: &&TermCode| {
        let key = TermKey::of(&terms[**code as usize]);
        predicate.part_verdict(key.class(), key.label(), key.valued()) == PartVerdict::ByText
    };
    codes.iter().filter(by_text).count()
}

/// Over the file as resident: `filter_codes` passes, fails and leaves
/// undecided the candidates a resident dictionary does, decompresses no
/// term its part of its section, a code range or its value decides, and
/// asks for no term window when none of the candidates is decided by its
/// text.
#[tokio::test]
async fn filter_codes_reads_only_the_terms_their_text_decides() {
    let terms = in_order(every_kind_of_term());
    let (native, resident) = native_over(&terms, 256).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    let sparse: Vec<TermCode> = all.iter().copied().filter(|code| code % 7 == 3).collect();
    let (mut read, mut unread) = (0, 0);
    for predicate in predicates() {
        for codes in [&all, &sparse] {
            let want = resident.filter_codes(&predicate, codes).unwrap();
            let by_text = decided_by_text(&predicate, &terms, codes);
            let asked = fbd.debug_windows_requested();
            let mut rec = Recorder::start();
            let got = fbd.filter_codes(&predicate, codes).await.unwrap();
            let decompressed = rec.take_count(&Event::TermDecompressed);
            assert_eq!(got, want, "{predicate}");
            assert!(
                decompressed <= by_text,
                "{predicate}: {decompressed} terms read, {by_text} decided by their text"
            );
            if by_text == 0 {
                assert_eq!(
                    fbd.debug_windows_requested(),
                    asked,
                    "{predicate}: a term window asked for"
                );
            }
            read += decompressed;
            unread += codes.len() - decompressed;
        }
    }
    assert!(read > 0 && unread > 5 * read, "{read} read, {unread} not");
}

/// Whether a term's text decides for `predicate` or a member of it.
fn tests_a_text(predicate: &TermPredicate) -> bool {
    match predicate {
        TermPredicate::Text(_) => true,
        TermPredicate::All(members) => members.iter().any(tests_a_text),
        _ => false,
    }
}

/// Over the file as resident: `filter_ranges` gives the code ranges a
/// resident dictionary gives for every predicate. It decompresses no term
/// and asks for no term window unless a member tests a text, and then only
/// the two windows the bounds of a prefix's IRIs are searched in.
#[tokio::test]
async fn filter_ranges_are_those_of_the_resident_dictionary() {
    for (terms, bracketed) in [(every_kind_of_term(), false), (bracketed_terms(), true)] {
        let terms = in_order(terms);
        let (native, resident) = native_over(&terms, 256).await;
        let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
        assert_eq!(fbd.bracketed_iris(), bracketed);
        let (mut passed, mut searched) = (0, 0);
        for predicate in predicates() {
            let want = resident.filter_ranges(&predicate).unwrap();
            let asked = fbd.debug_windows_requested();
            let mut rec = Recorder::start();
            let got = fbd.filter_ranges(&predicate).await.unwrap();
            assert_eq!(got, want, "{predicate}");
            let windows = fbd.debug_windows_requested() - asked;
            if tests_a_text(&predicate) && bracketed {
                assert!(windows <= 2, "{predicate}: {windows} term windows");
                searched += windows;
            } else {
                assert_eq!(windows, 0, "{predicate}: a term window asked for");
                assert_eq!(rec.take_count(&Event::TermDecompressed), 0, "{predicate}");
            }
            passed += got.passed.len();
        }
        assert!(passed > 100, "{passed} ranges passed");
        assert_eq!(searched > 0, bracketed);
    }
}

/// The code ranges a numeric comparison passes over a section in many
/// windows read what its candidates' verdicts do: a leaf of the section's
/// value column where a range ends, and no term.
#[tokio::test]
async fn a_numeric_comparisons_ranges_read_a_value_leaf_where_one_ends() {
    let terms = integers_in_windows();
    let (native, _) = native_over(&terms, 1_000).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    let mut rec = Recorder::start();
    // 500 strings, then the integers, then 500 IRIs.
    let found = fbd.filter_ranges(&p("num_lt", "5000")).await.unwrap();
    assert_eq!(found.passed, vec![500..500 + 1_667]);
    assert!(found.undecided.is_empty());
    assert_eq!(fbd.debug_value_leaves_read(), 3);
    let found = fbd.filter_ranges(&p("num_ne", "4998")).await.unwrap();
    assert_eq!(found.passed, vec![500..2_166, 2_167..11_000]);
    assert_eq!(found.undecided, vec![0..500]);
    assert_eq!(fbd.debug_value_leaves_read(), 3);
    assert_eq!(rec.take_count(&Event::TermDecompressed), 0);
    assert_eq!(fbd.debug_windows_requested(), 0, "a term window asked for");
}

/// A numeric comparison over a section in many windows reads no term: the
/// windows' bounds place the end of each code range it passes in one
/// window, and only that window's leaf of the section's value column is
/// read, beside the leaves of the section's first and last values. A leaf
/// once read is kept, so a comparison whose ranges end in leaves already
/// read reads nothing.
#[tokio::test]
async fn a_numeric_comparison_reads_a_value_leaf_where_a_range_ends() {
    let terms = integers_in_windows();
    let (native, _) = native_over(&terms, 1_000).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    // A leaf of values a window, and one of nulls before and after them.
    assert_eq!(fbd.debug_value_leaves("int"), 13);
    let every: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    // (the comparison, the candidates it passes, the leaves it reads)
    let cases = [
        // The first and the last integers' leaves, and the third's: 5,000
        // stands among the integers of the third window.
        (p("num_lt", "5000"), 1_667, 3),
        (p("num_ge", "5000"), 8_333, 0),
        (p("num_eq", "4998"), 1, 0),
        // Every other integer, and the IRIs, which are no number.
        (p("num_ne", "4998"), 9_999 + 500, 0),
        // Both ends among the first window's integers.
        (all([p("num_gt", "100"), p("num_le", "1e3")]), 300, 0),
        // Among the eighth window's.
        (p("num_lt", "20000"), 6_667, 1),
        // Where a window ends: 4,497 is the second window's last term and
        // 4,500 the third's first, which the bounds hold. The range that
        // ends before 4,500 is read off them; the one that ends before
        // 4,497 ends among the second window's terms, whose leaf tells
        // where.
        (p("num_lt", "4500"), 1_500, 0),
        (p("num_lt", "4497"), 1_499, 1),
        // Outside the section's values.
        (p("num_lt", "-1"), 0, 0),
        (p("num_gt", "1e9"), 0, 0),
    ];
    let mut rec = Recorder::start();
    for (predicate, passing, leaves) in cases {
        let before = fbd.debug_value_leaves_read();
        let (passed, undecided) = fbd.filter_codes(&predicate, &every).await.unwrap();
        assert_eq!(passed.len(), passing, "{predicate}");
        // A string is no number: `!=` is left to the engine, any other
        // comparison fails.
        let strings = if predicate == p("num_ne", "4998") {
            500
        } else {
            0
        };
        assert_eq!(undecided.len(), strings, "{predicate}");
        assert_eq!(
            fbd.debug_value_leaves_read() - before,
            leaves,
            "{predicate}: value leaves read"
        );
    }
    assert_eq!(rec.take_count(&Event::TermDecompressed), 0);
    assert_eq!(fbd.debug_windows_requested(), 0, "a term window asked for");
}

/// Over the file as in memory, a date comparison's code ranges hold the codes
/// whose spellings answer so.
#[tokio::test]
async fn a_date_comparisons_ranges_are_those_of_its_spellings() {
    let terms = in_order(temporal_terms());
    let (native, _) = native_over(&terms, 64).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    let every: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    for predicate in temporal_comparisons() {
        let found = fbd.filter_ranges(&predicate).await.unwrap();
        let filtered = fbd.filter_codes(&predicate, &every).await.unwrap();
        assert_answers_as_spelled(&predicate, &terms, &found, &filtered);
    }
    for (terms, cases) in ranges_by_hand() {
        let (native, _) = native_over(&terms, 2).await;
        let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
        for (predicate, want) in cases {
            let found = fbd.filter_ranges(&predicate).await.unwrap();
            assert_eq!(found, want, "{predicate}");
        }
    }
}

/// A window of dates is one code range, which reads the leaf of the
/// section's first value, that of its last and one where the range ends, and
/// no term. Over dates with a timezone a comparison reads the leaves of two
/// columns.
#[tokio::test]
async fn a_date_window_is_one_code_range() {
    let (terms, cases) = date_windows();
    let (native, _) = native_over(&terms, 256).await;
    for (predicate, want) in cases {
        let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
        let mut rec = Recorder::start();
        let found = fbd.filter_ranges(&predicate).await.unwrap();
        assert_eq!(found, want, "{predicate}");
        let read = fbd.debug_value_leaves_read();
        assert!(read <= 4, "{predicate}: {read} value leaves read");
        assert_eq!(rec.take_count(&Event::TermDecompressed), 0, "{predicate}");
        assert_eq!(fbd.debug_windows_requested(), 0, "{predicate}");
    }

    let terms = zoned_days(3_000);
    let (native, _) = native_over(&terms, 256).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    let constant = format!("{}Z", day(500));
    let found = fbd.filter_ranges(&p("date_ge", &constant)).await.unwrap();
    // Before it start the 500 days before it, each in three timezones, and
    // its own at `+14:00`.
    assert_eq!(found.passed, vec![1_501..3_000]);
    assert!(found.undecided.is_empty());
    let read = fbd.debug_value_leaves_read();
    assert_eq!(
        read, 6,
        "{read} value leaves read, not three of each column"
    );
}

/// A needle with a value is searched by it on the file as in memory: the
/// windows' bounds place it in one window, that window's leaf of its
/// section's value column gives the run of the terms of its value, and
/// only terms of that run are decompressed. A value no term has asks for
/// no term window; a batch reads no more than its lookups one at a time.
#[tokio::test]
async fn a_valued_needle_decompresses_only_terms_of_its_value() {
    // The even integers below 16,384, each spelled once, and 100 spelled
    // eight ways; strings before them and IRIs after.
    let mut terms: Vec<String> = (0..8_192).map(|i| integer(&(2 * i).to_string())).collect();
    let hundreds = [
        "0100", "00100", "+100", "000100", "+0100", "0000100", "+00100",
    ];
    terms.extend(hundreds.map(integer));
    terms.extend((0..500).map(|i| format!("\"w{i}\"")));
    terms.extend((0..500).map(|i| format!("<http://example.org/{i}>")));
    let terms = in_order(terms);
    let hundred = TermKey::of(&integer("100")).value();
    // Windows of 4,096 terms cut the integers in three.
    let (native, resident) = native_over(&terms, 4_096).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    let mut rec = Recorder::start();
    let mut decompressed = || rec.take_count(&Event::TermDecompressed);
    let (mut integers, mut most_read) = (Vec::new(), 0);
    for (rank, term) in terms.iter().enumerate() {
        let value = TermKey::of(term).value();
        if value.is_none() {
            continue;
        }
        integers.push(term.as_str());
        // The eight spellings of 100: a bisection of them.
        let most = if value == hundred { 4 } else { 1 };
        let code = Some(rank as TermCode);
        assert_eq!(fbd.encode_exact(term).await.unwrap(), code, "{term}");
        let read = decompressed();
        assert!(read <= most, "encode {term}: {read}");
        assert_eq!(fbd.lower_bound(term).await.unwrap(), rank as TermCode);
        let read = decompressed();
        assert!(read <= most, "lower_bound {term}: {read}");
        most_read += most;
    }
    assert_eq!(integers.len(), 8_192 + 7);
    assert_eq!(fbd.debug_value_leaves_read(), 3, "a leaf a window");

    // A value no term has: where it would stand, with no term window.
    let asked = fbd.debug_windows_requested();
    for odd in ["1", "4001", "16383", "-5", "20000", "+00077"] {
        let absent = integer(odd);
        let bound = resident.lower_bound(&absent);
        decompressed();
        assert_eq!(fbd.encode_exact(&absent).await.unwrap(), None, "{absent}");
        assert_eq!(fbd.lower_bound(&absent).await.unwrap(), bound, "{absent}");
        assert_eq!(decompressed(), 0, "{absent}");
    }
    let absent: Vec<String> = ["1", "4001", "16383"].map(integer).into();
    let absent: Vec<&str> = absent.iter().map(String::as_str).collect();
    assert_eq!(fbd.encode_many(&absent).await.unwrap(), [None; 3]);
    assert_eq!(decompressed(), 0);
    assert_eq!(fbd.debug_windows_requested(), asked, "a term window");
    // A spelling no term has of a value one has: that value's term alone.
    let respelled = integer("02");
    let bound = resident.lower_bound(&respelled);
    decompressed();
    assert_eq!(fbd.encode_exact(&respelled).await.unwrap(), None);
    assert_eq!(fbd.lower_bound(&respelled).await.unwrap(), bound);
    assert!(decompressed() <= 2, "two lookups of a value of one term");

    let want = resident.encode_many(&integers).unwrap();
    assert!(want.iter().all(Option::is_some));
    decompressed();
    assert_eq!(fbd.encode_many(&integers).await.unwrap(), want);
    let read = decompressed();
    assert!(read <= most_read, "a batch read {read} terms");

    // A dateTime by its instant: 600 without a timezone, in windows of 100.
    let terms: Vec<String> = (0..600)
        .map(|i| {
            let (minute, second) = (i / 60, i % 60);
            format!("\"2008-06-20T00:{minute:02}:{second:02}\"^^<{XSD}dateTime>")
        })
        .collect();
    let (native, _) = native_over(&terms, 100).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    assert_eq!(fbd.debug_value_leaves("datetime"), 6);
    decompressed();
    assert_eq!(fbd.encode_exact(&terms[250]).await.unwrap(), Some(250));
    assert_eq!(decompressed(), 1);
    // The one value column of the file is `datetime`.
    assert_eq!(fbd.debug_value_leaves_read(), 1);
    let columns: Vec<ValueColumn> = ValueColumn::ALL
        .into_iter()
        .filter(|column| fbd.debug_value_leaves(column.name()) > 0)
        .collect();
    assert_eq!(columns, [ValueColumn::Datetime]);
}

/// A dictionary whose reads wait answers as one whose reads do not: its
/// value leaves are read as its windows are.
#[tokio::test]
async fn value_leaves_are_read_through_reads_that_wait() {
    let terms = integers_in_windows();
    let (native, resident) = native_over(&terms, 1_000).await;
    let fbd = FileBackedDict::open_with_waiting_reads(&native)
        .await
        .unwrap()
        .unwrap();
    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    for predicate in [
        p("num_lt", "5000"),
        p("num_ge", "12.5"),
        p("num_eq", "4998"),
    ] {
        assert_eq!(
            fbd.filter_codes(&predicate, &all).await.unwrap(),
            resident.filter_codes(&predicate, &all).unwrap(),
            "{predicate}"
        );
    }
    for lexical in ["4998", "4999", "04998", "29997", "0"] {
        let needle = integer(lexical);
        assert_eq!(
            fbd.encode_exact(&needle).await.unwrap(),
            resident.encode_exact(&needle),
            "{needle}"
        );
        assert_eq!(
            fbd.lower_bound(&needle).await.unwrap(),
            resident.lower_bound(&needle),
            "{needle}"
        );
    }
    assert!(fbd.debug_value_leaves_read() > 0);
}

/// A value leaf's failed read is the call's error, and nothing of it is
/// kept: the next call reads the leaf and answers.
#[tokio::test]
async fn a_failed_value_leaf_read_is_an_error_and_is_not_kept() {
    let terms = integers_in_windows();
    let (native, resident) = native_over(&terms, 1_000).await;
    let fail = Arc::new(AtomicBool::new(false));
    let fbd = FileBackedDict::open_with_failing_reads(&native, Arc::clone(&fail))
        .await
        .unwrap()
        .unwrap();
    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    let predicate = p("num_lt", "5000");
    fail.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(fbd.filter_codes(&predicate, &all).await.is_err());
    assert!(fbd.encode_exact(&integer("4998")).await.is_err());
    assert_eq!(fbd.debug_value_leaves_read(), 0);
    fail.store(false, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        fbd.filter_codes(&predicate, &all).await.unwrap(),
        resident.filter_codes(&predicate, &all).unwrap()
    );
    assert_eq!(
        fbd.encode_exact(&integer("4998")).await.unwrap(),
        resident.encode_exact(&integer("4998"))
    );
}

/// The value leaves a handle keeps are bounded by their own budget, the
/// least recently used dropped first, and a leaf past the whole budget is
/// read whenever it is asked for and answers alike.
#[tokio::test]
async fn kept_value_leaves_are_bounded_by_their_budget() {
    let terms = integers_in_windows();
    let (native, resident) = native_over(&terms, 1_000).await;
    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    // A leaf of 1,000 integers is charged 8,000 bytes and its overhead.
    let leaf = 1_000 * size_of::<i64>() + VALUE_ENTRY_OVERHEAD;
    for (budget, kept) in [(3 * leaf, true), (leaf - 1, false), (0, false)] {
        let fbd = FileBackedDict::open_with_budgets(&native, 4 << 20, budget)
            .await
            .unwrap()
            .unwrap();
        for bound in ["5000", "8000", "11000", "14000", "5000", "14000"] {
            let predicate = p("num_lt", bound);
            assert_eq!(
                fbd.filter_codes(&predicate, &all).await.unwrap(),
                resident.filter_codes(&predicate, &all).unwrap(),
                "{predicate} within {budget} bytes"
            );
            assert!(fbd.debug_cached_value_bytes() <= budget, "{budget} bytes");
        }
        if kept {
            // The last comparison's three leaves are the ones it keeps.
            let before = fbd.debug_value_leaves_read();
            fbd.filter_codes(&p("num_lt", "14000"), &all).await.unwrap();
            assert_eq!(fbd.debug_value_leaves_read(), before);
            assert!(fbd.debug_cached_value_bytes() > 0);
        }
    }
}

/// The `int` column in leaves of 300 rows, for [`native_in_leaves`].
const INT_IN_300S: [(ValueColumn, usize); 1] = [(ValueColumn::Int, 300)];

/// A handle on the file of [`native_in_leaves`].
async fn columns_in_leaves(
    resident: &TermDictionary,
    columns: &[(ValueColumn, usize)],
) -> FileBackedDict {
    let native = native_in_leaves(resident, columns).await;
    FileBackedDict::open(&native).await.unwrap().unwrap()
}

/// A dictionary child whose every column of `columns` is cut in leaves of
/// as many rows as stand beside it, nulls and values together, across its
/// term windows: a file another writer could lay out, which this crate does
/// not.
async fn native_in_leaves(
    resident: &TermDictionary,
    columns: &[(ValueColumn, usize)],
) -> NativeStoreFile {
    use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex_layout::layouts::repartition::{RepartitionStrategy, RepartitionWriterOptions};
    use vortex_layout::layouts::struct_::StructStrategy;

    let leaves = || ChunkedLayoutStrategy::new(FlatLayoutStrategy::default());
    let mut strategy =
        StructStrategy::new(Arc::new(FlatLayoutStrategy::default()), Arc::new(leaves()));
    for &(column, rows) in columns {
        let cut = RepartitionStrategy::new(
            leaves(),
            RepartitionWriterOptions {
                block_size_minimum: 0,
                block_len_multiple: rows,
                block_size_target: None,
                canonicalize: true,
            },
        );
        strategy = strategy.with_field_writer(column.name(), Arc::new(cut));
    }
    let mut write = resident.to_write().unwrap();
    write.strategy = Arc::new(strategy);
    let bytes = crate::tests::write_dict_only_store_as(resident, write).await;
    crate::tests::open_native_bytes(bytes)
}

/// A value column cut in other leaves than this crate cuts it is read
/// alike: where one window's rows of a section are in several leaves, a
/// search bisects those leaves, and every comparison and every lookup
/// answers as the resident dictionary.
#[tokio::test]
async fn a_value_column_cut_in_other_leaves_is_searched_alike() {
    let terms = integers_in_windows();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let resident = TermDictionary::compress_windowed(plain, 1_000).unwrap();
    let fbd = columns_in_leaves(&resident, &INT_IN_300S).await;
    assert_eq!(fbd.debug_window_count(), 11);
    assert_eq!(fbd.debug_value_leaves("int"), 37, "11,000 rows in 300s");
    let every: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    for bound in (-3..30_003).step_by(149) {
        for kind in ["num_lt", "num_le", "num_eq", "num_ne", "num_ge", "num_gt"] {
            let predicate = p(kind, &bound.to_string());
            assert_eq!(
                fbd.filter_codes(&predicate, &every).await.unwrap(),
                resident.filter_codes(&predicate, &every).unwrap(),
                "{predicate}"
            );
        }
        for lexical in [bound.to_string(), format!("0{bound}")] {
            let needle = integer(&lexical);
            assert_eq!(
                fbd.encode_exact(&needle).await.unwrap(),
                resident.encode_exact(&needle),
                "{needle}"
            );
            assert_eq!(
                fbd.lower_bound(&needle).await.unwrap(),
                resident.lower_bound(&needle),
                "{needle}"
            );
        }
    }
    let present: Vec<&str> = terms.iter().map(String::as_str).collect();
    assert_eq!(
        fbd.encode_many(&present).await.unwrap(),
        resident.encode_many(&present).unwrap()
    );
    // Every leaf holding an integer was read, each once: the integers'
    // rows, 500 to 10,500, are in the leaves from row 300 to row 10,500.
    assert_eq!(fbd.debug_value_leaves_read(), 34);
}

/// The value of each of `terms`, every one of which has one.
fn values_of(terms: &[String]) -> Vec<TermValue> {
    let value = |term: &String| TermKey::of(term).value().expect("a value");
    terms.iter().map(value).collect()
}

/// How many of `values`, zoned dates, are of an earlier day than the one
/// before them.
fn days_descending(values: &[TermValue]) -> usize {
    let day = |value: &TermValue| match value {
        TermValue::ZonedDate { day, .. } => *day,
        other => panic!("{other:?} is no zoned date"),
    };
    let pairs = values.windows(2);
    pairs.filter(|pair| day(&pair[0]) > day(&pair[1])).count()
}

/// Zoned dates are found by their first moments, which the day and the
/// offset give together, though the days alone descend among them: every
/// lookup, every value and every search over their section, in memory and in
/// the file. A search over the file reads one leaf of each of the two
/// columns at most.
#[tokio::test]
async fn zoned_dates_are_found_by_their_first_moment() {
    let terms = zoned_days(3_000);
    let values = values_of(&terms);
    assert!(days_descending(&values) > 900, "days ascend");
    let (native, resident) = native_over(&terms, 256).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    let section = resident.sections().section(0);
    assert_eq!(section.ordered_by(), Some(OrderedBy::ZonedDates));
    let every = section.valued();
    assert_eq!(every, 0..3_000);
    for (code, (term, &value)) in terms.iter().zip(&values).enumerate() {
        let code = code as TermCode;
        assert_eq!(resident.encode(term).unwrap(), Some(code), "{term}");
        assert_eq!(fbd.encode(term).await.unwrap(), Some(code), "{term}");
        assert_eq!(resident.value_of(&section, code).await.unwrap(), value);
        assert_eq!(fbd.value_of(&section, code).await.unwrap(), value);
    }
    let outside = [i32::MIN, i32::MAX].map(|day| TermValue::ZonedDate { day, tz_offset: 0 });
    let needles = values.iter().step_by(97).copied().chain(outside);
    let mut found = Vec::new();
    for needle in needles {
        let below = |value: TermValue| value.order_bits() < needle.order_bits();
        let want = values.partition_point(|&value| below(value)) as TermCode;
        let got = resident.first_not(&section, every.clone(), below).await;
        assert_eq!(got.unwrap(), want, "{needle:?}");
        let fresh = FileBackedDict::open(&native).await.unwrap().unwrap();
        let got = fresh.first_not(&section, every.clone(), below).await;
        assert_eq!(got.unwrap(), want, "{needle:?}");
        let read = fresh.debug_value_leaves_read();
        assert!(read <= 2, "{needle:?}: {read} value leaves read");
        found.push(want);
    }
    assert_eq!(found[found.len() - 2..], [0, 3_000]);
}

/// Zoned dates whose two columns are cut in leaves that never line up, by
/// another writer, after dates without a timezone, which fill one of them:
/// every search and every lookup answers as in memory.
#[tokio::test]
async fn zoned_dates_cut_in_other_leaves_are_searched_alike() {
    let mut terms: Vec<String> = (0..500)
        .map(|i| format!("\"{}\"^^<{XSD}date>", day(i)))
        .collect();
    terms.extend(zoned_days(3_000));
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let resident = TermDictionary::compress_windowed(plain, 1_000).unwrap();
    let columns = [(ValueColumn::Date, 300), (ValueColumn::TzOffset, 170)];
    let fbd = columns_in_leaves(&resident, &columns).await;
    assert_eq!(fbd.debug_window_count(), 4);
    assert_eq!(fbd.debug_value_leaves("date"), 12, "3,500 rows in 300s");
    assert_eq!(fbd.debug_value_leaves("tz_offset"), 21, "and in 170s");

    let section = resident.sections().section(1);
    let every = section.valued();
    assert_eq!(every, 500..3_500);
    let values = values_of(&terms[500..]);
    for (at, needle) in values.iter().enumerate().step_by(29) {
        for (inclusive, start) in [(false, 0), (true, 0), (false, at / 2), (true, at / 2)] {
            let bits = needle.order_bits() + u128::from(inclusive);
            let below = |value: TermValue| value.order_bits() < bits;
            let part = values[start..].partition_point(|&value| below(value));
            let want = every.start + (start + part) as TermCode;
            let codes = every.start + start as TermCode..every.end;
            let got = resident.first_not(&section, codes.clone(), below).await;
            assert_eq!(got.unwrap(), want, "{needle:?}");
            let got = fbd.first_not(&section, codes, below).await;
            assert_eq!(got.unwrap(), want, "{needle:?}");
        }
    }
    for i in (0..1_000).step_by(13) {
        // Present, and absent: of a moment a term has, and of one none has.
        for timezone in ["+14:00", "Z", "-12:00", "+00:00", "+13:59", "-05:00"] {
            let needle = format!("\"{}{timezone}\"^^<{XSD}date>", day(i));
            let at = terms.partition_point(|term| cmp_terms(term, &needle).is_lt());
            let held = (terms.get(at) == Some(&needle)).then_some(at as TermCode);
            assert_eq!(resident.encode_exact(&needle), held, "{needle}");
            assert_eq!(fbd.encode_exact(&needle).await.unwrap(), held, "{needle}");
            assert_eq!(resident.lower_bound(&needle), at as TermCode, "{needle}");
            let bound = fbd.lower_bound(&needle).await.unwrap();
            assert_eq!(bound, at as TermCode, "{needle}");
        }
    }
    let present: Vec<&str> = terms.iter().map(String::as_str).collect();
    let codes: Vec<Option<TermCode>> = (0..3_500).map(Some).collect();
    assert_eq!(resident.encode_many(&present).unwrap(), codes);
    assert_eq!(fbd.encode_many(&present).await.unwrap(), codes);
}

/// The file of [`dates`] in one window, its column `missing`, `date` or
/// `tz_offset`, null at the row of code 5, a valued date with a timezone.
async fn dates_missing(missing: ValueColumn) -> NativeStoreFile {
    use crate::io::container::{
        BufferedComponentSource, NativeComponentWrite, dict_child_strategy,
    };
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::arrays::struct_::{StructArray, StructArrayExt as _};
    use vortex_array::validity::Validity;
    use vortex_array::{ArrayRef, IntoArray as _};

    let terms = dates();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let resident = TermDictionary::compress_windowed(plain, 100).unwrap();
    let chunks = resident.child_chunks().unwrap();
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let [chunk] = chunks.as_slice() else {
        panic!("{} windows", chunks.len());
    };
    let chunk = chunk.clone().execute::<StructArray>(&mut ctx).unwrap();
    let names: Vec<&str> = chunk.names().iter().map(|name| name.as_ref()).collect();
    assert_eq!(names, ["_dict_term", "date", "tz_offset"]);
    let mut fields: Vec<ArrayRef> = chunk.iter_unmasked_fields().cloned().collect();
    let mut cells = DATE_CELLS;
    match missing {
        ValueColumn::Date => {
            cells[5].0 = None;
            let days = cells.map(|(day, _)| day);
            fields[1] = PrimitiveArray::from_option_iter(days).into_array();
        }
        ValueColumn::TzOffset => {
            cells[5].1 = None;
            let offsets = cells.map(|(_, tz_offset)| tz_offset);
            fields[2] = PrimitiveArray::from_option_iter(offsets).into_array();
        }
        other => panic!("a date fills no {} column", other.name()),
    }
    let chunk = StructArray::try_new(names.into(), fields, terms.len(), Validity::NonNullable);
    let write = NativeComponentWrite::new(
        resident.to_write().unwrap().descriptor.clone(),
        Arc::new(BufferedComponentSource::try_new(vec![chunk.unwrap().into_array()]).unwrap()),
        dict_child_strategy(std::iter::empty()),
    )
    .unwrap();
    let bytes = crate::tests::write_dict_only_store_as(&resident, write).await;
    crate::tests::open_native_bytes(bytes)
}

/// A valued date with a timezone whose day or offset is null in the file is
/// a `Deserialization` error where the cell is read: by code, by a lookup and
/// by a search of the file, and as the file is loaded whole.
#[tokio::test]
async fn a_cell_missing_at_a_zoned_date_is_an_error() {
    for (missing, whole) in [
        (ValueColumn::TzOffset, ValueColumn::Date),
        (ValueColumn::Date, ValueColumn::TzOffset),
    ] {
        let native = dates_missing(missing).await;
        let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
        let terms = dates();
        let refused = |error: Option<VortexRdfError>| {
            let error = error.expect("a null cell read as a value");
            assert!(
                matches!(error, VortexRdfError::Deserialization(_)),
                "{error}"
            );
            let column = format!("{} column", missing.name());
            assert!(error.to_string().contains(&column), "{error}");
        };
        refused(fbd.values_of_codes(missing, &[5]).await.err());
        refused(fbd.values_of_range(missing, 0..9).await.err());
        refused(fbd.encode(&terms[5]).await.err());
        refused(fbd.lower_bound(&terms[6]).await.err());
        let sections = fbd.sections();
        let zoned = sections.section(1);
        refused(fbd.value_of(&zoned, 5).await.err());
        let search = fbd.first_not(&zoned, 4..8, |value| {
            value.order_bits() < TermKey::of(&terms[6]).value().unwrap().order_bits()
        });
        refused(search.await.err());
        // The other column is whole.
        let cells = fbd.values_of_range(whole, 0..9).await.unwrap();
        assert_eq!(rows_of(&cells), date_rows(whole));

        let reader = native
            .component_reader(crate::io::container::DICT_COMPONENT_NAME)
            .unwrap()
            .expect("a dictionary child");
        let loaded = TermDictionary::from_child_reader(
            reader,
            native.dict_sections().clone(),
            native.dict_bracketed_iris(),
        );
        refused(loaded.await.err());
    }
    // The dates without a timezone fill no offset.
    let native = dates_missing(ValueColumn::TzOffset).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    assert_eq!(fbd.encode(&dates()[1]).await.unwrap(), Some(1));
}

/// The values of a list of codes, in any order and repeated, and of a range
/// of them are the buffers a resident dictionary gives, for every column and
/// at any code base, with no term decompressed and no term window asked for.
#[tokio::test]
async fn values_by_code_are_those_of_the_resident_dictionary() {
    for base in [0, 1 << 33] {
        let _base = (base > 0).then(|| CodeBase::set(base));
        let terms = in_order(every_kind_of_term());
        let (native, resident) = native_over(&terms, 256).await;
        let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
        let len = terms.len() as TermCode;
        let every = (0..len).map(|rank| base + rank);
        let codes: Vec<TermCode> = every.clone().rev().chain(every.step_by(7)).collect();
        let mut rec = Recorder::start();
        for column in ValueColumn::ALL {
            let want = resident.values_of_codes(column, &codes).unwrap();
            let got = reader(&fbd).values_of_codes(column, &codes).await.unwrap();
            assert_eq!(got, want, "{column:?}");
            assert_eq!(
                format!("{:?}", rows_of(&got)),
                format!("{:?}", rows_of(&want))
            );
            for range in [0..len, len / 3..2 * len / 3] {
                let range = base + range.start..base + range.end;
                let want = resident.values_of_range(column, range.clone()).unwrap();
                let got = reader(&fbd).values_of_range(column, range).await.unwrap();
                assert_eq!(got, want, "{column:?}");
                assert_eq!(
                    format!("{:?}", rows_of(&got)),
                    format!("{:?}", rows_of(&want))
                );
            }
        }
        assert_eq!(rec.take_count(&Event::TermDecompressed), 0);
        assert_eq!(fbd.debug_windows_requested(), 0, "a term window asked for");
    }
}

/// A dateTime's instant and its offset read by code out of the file's two
/// columns as out of memory: a list's and a range's, null where a term has
/// none, whatever other valued terms are before them.
#[tokio::test]
async fn a_datetimes_columns_read_by_code() {
    for (terms, before) in [(datetimes(), 0), (datetimes_after_integers(), 2)] {
        let (native, _) = native_over(&terms, 2).await;
        let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
        let len = terms.len() as TermCode;
        for column in [ValueColumn::Datetime, ValueColumn::TzOffset] {
            let mut want = datetime_rows(column, before);
            let range = fbd.values_of_range(column, 0..len).await.unwrap();
            assert_eq!(rows_of(&range), want, "{column:?}");
            let codes: Vec<TermCode> = (0..len).rev().collect();
            let list = fbd.values_of_codes(column, &codes).await.unwrap();
            want.reverse();
            assert_eq!(rows_of(&list), want, "{column:?}");
        }
    }
}

/// A date's day as written and its offset read by code out of the file's two
/// columns as out of memory: a list's and a range's, null where a term has
/// none.
#[tokio::test]
async fn a_dates_columns_read_by_code() {
    let (native, _) = native_over(&dates(), 2).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    for column in [ValueColumn::Date, ValueColumn::TzOffset] {
        let mut want = date_rows(column);
        let range = fbd.values_of_range(column, 0..9).await.unwrap();
        assert_eq!(rows_of(&range), want, "{column:?}");
        let codes: Vec<TermCode> = (0..9).rev().collect();
        let list = fbd.values_of_codes(column, &codes).await.unwrap();
        want.reverse();
        assert_eq!(rows_of(&list), want, "{column:?}");
    }
}

/// A list read reads the leaves that hold its codes' values and no other:
/// none for codes of no value, for a column the file lacks and for a list
/// with a code outside the dictionary, and none again for leaves kept.
#[tokio::test]
async fn values_of_codes_read_only_the_leaves_holding_them() {
    let terms = integers_in_windows();
    let (native, _) = native_over(&terms, 1_000).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    let read = fbd
        .values_of_codes(ValueColumn::Int, &[0, 499, 10_500, 10_999])
        .await
        .unwrap();
    assert!(read.validity.all_false());
    assert_eq!(fbd.debug_value_leaves_read(), 0, "codes of no value");
    // A column the file lacks.
    let read = fbd
        .values_of_codes(ValueColumn::Number, &[700])
        .await
        .unwrap();
    assert!(read.validity.all_false());
    assert!(matches!(
        fbd.values_of_codes(ValueColumn::Int, &[700, 11_000]).await,
        Err(VortexRdfError::InvalidInput(_))
    ));
    assert_eq!(
        fbd.debug_value_leaves_read(),
        0,
        "checked before a leaf is read"
    );
    let codes = [2_100, 499, 700, 2_999, 10_999, 700, 10_499, 0];
    let read = fbd.values_of_codes(ValueColumn::Int, &codes).await.unwrap();
    assert_eq!(
        read.values,
        ValueBuffer::Int(Buffer::from(vec![
            4_800i64, 0, 600, 7_497, 0, 600, 29_997, 0
        ]))
    );
    assert_eq!(
        read.validity,
        Mask::from_iter([true, false, true, true, false, true, true, false])
    );
    assert_eq!(
        fbd.debug_value_leaves_read(),
        3,
        "the leaves of 700, of 2,100 and of 10,499"
    );
    fbd.values_of_codes(ValueColumn::Int, &codes).await.unwrap();
    assert_eq!(fbd.debug_value_leaves_read(), 3, "kept");
}

/// A list whose codes come back to more leaves than the cache keeps reads
/// each of them once.
#[tokio::test]
async fn a_list_past_the_cache_reads_each_leaf_once() {
    let terms = integers_in_windows();
    let (native, resident) = native_over(&terms, 1_000).await;
    let fbd = FileBackedDict::open_with_budgets(&native, 4 << 20, 0)
        .await
        .unwrap()
        .unwrap();
    // Ten leaves, each come back to three times.
    let codes: Vec<TermCode> = (0..30).map(|i| 500 + (i % 10) * 1_000 + i).collect();
    let got = fbd.values_of_codes(ValueColumn::Int, &codes).await.unwrap();
    assert_eq!(
        got,
        resident.values_of_codes(ValueColumn::Int, &codes).unwrap()
    );
    assert_eq!(fbd.debug_value_leaves_read(), 10);
}

/// The dictionary of 100 integers, 100 of `xsd:int` and one of that type
/// with no value: 201 terms whose `int` column is one leaf of two sections.
fn two_sections_in_a_leaf() -> TermDictionary {
    let int = |lexical: &str| format!("\"{lexical}\"^^<{XSD}int>");
    let mut terms = vec![int("x")];
    for i in 0..100 {
        terms.extend([integer(&i.to_string()), int(&i.to_string())]);
    }
    let terms = in_order(terms);
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    TermDictionary::compress_windowed(plain, 1_000).unwrap()
}

/// A leaf holding the values of two sections, with a null between them, is
/// read once and gives both sections' values, by a handle that keeps leaves
/// and by one that keeps none.
#[tokio::test]
async fn a_leaf_of_two_sections_is_read_once() {
    let resident = two_sections_in_a_leaf();
    let native = native_in_leaves(&resident, &INT_IN_300S).await;
    let codes: Vec<TermCode> = (0..201).rev().collect();
    for budget in [VALUE_CACHE_BYTES, 0] {
        let fbd = FileBackedDict::open_with_budgets(&native, 4 << 20, budget)
            .await
            .unwrap()
            .unwrap();
        let got = fbd.values_of_codes(ValueColumn::Int, &codes).await.unwrap();
        assert_eq!(
            got,
            resident.values_of_codes(ValueColumn::Int, &codes).unwrap()
        );
        assert_eq!(got.validity.false_count(), 1);
        assert_eq!(fbd.debug_value_leaves_read(), 1, "budget {budget}");
    }
}

/// A range read reads the leaves that hold its codes' values and no other,
/// each once, and no term; a range that is reversed or leaves the dictionary
/// is an error found before a leaf is read.
#[tokio::test]
async fn values_of_a_range_read_only_its_leaves() {
    let terms = integers_in_windows();
    let (native, resident) = native_over(&terms, 1_000).await;
    // (the range, the leaves that hold its values, its rows with a value)
    let cases = [
        (900..3_100, 4, 2_200),
        (400..600, 1, 100),       // starts among the strings
        (10_400..11_000, 1, 100), // ends among the IRIs
        (1_000..2_000, 1, 1_000), // one leaf, whole
        (0..500, 0, 0),
        (0..11_000, 11, 10_000),
        (11_000..11_000, 0, 0),
    ];
    for (codes, leaves, valued) in cases {
        let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
        let mut rec = Recorder::start();
        let got = fbd
            .values_of_range(ValueColumn::Int, codes.clone())
            .await
            .unwrap();
        assert_eq!(
            got,
            resident
                .values_of_range(ValueColumn::Int, codes.clone())
                .unwrap(),
            "{codes:?}"
        );
        assert_eq!(got.validity.true_count(), valued, "{codes:?}");
        assert_eq!(
            fbd.debug_value_leaves_read(),
            leaves,
            "{codes:?}: value leaves read"
        );
        assert_eq!(rec.take_count(&Event::TermDecompressed), 0);
        assert_eq!(fbd.debug_windows_requested(), 0);
    }
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    let end = terms.len() as TermCode;
    for codes in [10_000..11_001, 11_001..11_001, end..0] {
        let read = fbd.values_of_range(ValueColumn::Int, codes.clone()).await;
        assert!(
            matches!(read, Err(VortexRdfError::InvalidInput(_))),
            "{codes:?}: {read:?}"
        );
        assert_eq!(fbd.debug_value_leaves_read(), 0, "{codes:?}");
    }
}

/// A range's values are the resident dictionary's whatever leaves the
/// column is cut in, each leaf read once: leaves that hold nulls beside
/// values, and a leaf of two sections, which a handle that keeps no leaf
/// asks for once too.
#[tokio::test]
async fn a_ranges_values_are_read_from_leaves_cut_anywhere() {
    let terms = integers_in_windows();
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let integers = TermDictionary::compress_windowed(plain, 1_000).unwrap();
    for (resident, codes, leaves) in [
        (integers, 0..11_000, 34),
        (two_sections_in_a_leaf(), 0..201, 1),
    ] {
        let fbd = columns_in_leaves(&resident, &INT_IN_300S).await;
        let got = fbd
            .values_of_range(ValueColumn::Int, codes.clone())
            .await
            .unwrap();
        assert_eq!(
            got,
            resident.values_of_range(ValueColumn::Int, codes).unwrap()
        );
        assert_eq!(fbd.debug_value_leaves_read(), leaves);
    }
    // With no leaf kept, a second ask for the leaf is a second read.
    let resident = two_sections_in_a_leaf();
    let native = native_in_leaves(&resident, &INT_IN_300S).await;
    let fbd = FileBackedDict::open_with_budgets(&native, 4 << 20, 0)
        .await
        .unwrap()
        .unwrap();
    let got = fbd.values_of_range(ValueColumn::Int, 0..201).await.unwrap();
    assert_eq!(
        got,
        resident.values_of_range(ValueColumn::Int, 0..201).unwrap()
    );
    assert_eq!(fbd.debug_value_leaves_read(), 1);
}

/// A read by code lets each leaf go once its values are copied: over more
/// leaves than it reads at once, with none of them kept, it reads each once,
/// and no more are alive at any time than its read-ahead and the one being
/// copied.
#[tokio::test]
async fn a_read_by_code_holds_no_more_leaves_than_it_reads_at_once() {
    // What the reads pass to `buffered`, and the leaf being copied.
    let bound = available_parallelism().max(4) + 1;
    let terms = integers_in_windows();
    // Windows that cut the 10,000 integers in four times as many leaves as
    // the bound, on a machine of any number of cores below 2,500.
    let window = 10_000 / (4 * bound);
    let (native, resident) = native_over(&terms, window).await;
    // A leaf holds one window's values: one for each window the integers,
    // the codes after the 500 strings, are in.
    let integers = 500..10_500;
    let leaves = (integers.end - 1) / window - integers.start / window + 1;
    assert!(leaves >= 4 * bound, "{leaves} leaves, {bound} the bound");
    let every: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    let want = resident.values_of_codes(ValueColumn::Int, &every).unwrap();
    for range in [false, true] {
        let fbd = FileBackedDict::open_with_budgets(&native, 4 << 20, 0)
            .await
            .unwrap()
            .unwrap();
        let got = if range {
            fbd.values_of_range(ValueColumn::Int, 0..terms.len() as TermCode)
                .await
        } else {
            fbd.values_of_codes(ValueColumn::Int, &every).await
        };
        assert_eq!(got.unwrap(), want);
        let read = fbd.debug_value_leaves_read();
        assert_eq!(read, leaves, "{read} leaves read, {bound} the bound");
        let peak = fbd.debug_value_leaves_peak();
        assert!(
            (1..=bound).contains(&peak),
            "range {range}: {peak} of {read} leaves alive at once, {bound} the bound"
        );
    }
}

/// A leaf's failed read is the list read's error, and the next call reads
/// it and answers.
#[tokio::test]
async fn a_value_reads_failure_is_the_calls_error() {
    let terms = integers_in_windows();
    let (native, resident) = native_over(&terms, 1_000).await;
    let fail = Arc::new(AtomicBool::new(false));
    let fbd = FileBackedDict::open_with_failing_reads(&native, Arc::clone(&fail))
        .await
        .unwrap()
        .unwrap();
    fail.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(fbd.values_of_codes(ValueColumn::Int, &[700]).await.is_err());
    fail.store(false, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        fbd.values_of_codes(ValueColumn::Int, &[700]).await.unwrap(),
        resident.values_of_codes(ValueColumn::Int, &[700]).unwrap()
    );
}

/// A failed read is the error of a list and of a range that take the values
/// of a kept leaf before it: neither gives a part of its rows, and both
/// answer once the reads work.
#[tokio::test]
async fn a_failure_after_a_kept_leaf_is_the_calls_error() {
    let terms = integers_in_windows();
    let (native, resident) = native_over(&terms, 1_000).await;
    let fail = Arc::new(AtomicBool::new(false));
    let fbd = FileBackedDict::open_with_failing_reads(&native, Arc::clone(&fail))
        .await
        .unwrap()
        .unwrap();
    // The leaf of the codes 500 to 1,000.
    fbd.values_of_codes(ValueColumn::Int, &[700]).await.unwrap();
    assert_eq!(fbd.debug_value_leaves_read(), 1);
    let (codes, range) = ([700, 1_500, 2_500], 600..2_600);
    fail.store(true, std::sync::atomic::Ordering::Relaxed);
    // The kept leaf answers with no read.
    fbd.values_of_codes(ValueColumn::Int, &[700]).await.unwrap();
    let list = fbd.values_of_codes(ValueColumn::Int, &codes).await;
    assert!(list.is_err(), "{list:?}");
    let read = fbd.values_of_range(ValueColumn::Int, range.clone()).await;
    assert!(read.is_err(), "{read:?}");
    assert_eq!(fbd.debug_value_leaves_read(), 1);
    fail.store(false, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        fbd.values_of_codes(ValueColumn::Int, &codes).await.unwrap(),
        resident.values_of_codes(ValueColumn::Int, &codes).unwrap()
    );
    assert_eq!(
        fbd.values_of_range(ValueColumn::Int, range.clone())
            .await
            .unwrap(),
        resident.values_of_range(ValueColumn::Int, range).unwrap()
    );
}

/// Reads by code whose segment reads wait give the values of reads that do
/// not.
#[tokio::test]
async fn values_by_code_are_read_through_reads_that_wait() {
    let terms = integers_in_windows();
    let (native, resident) = native_over(&terms, 1_000).await;
    let fbd = FileBackedDict::open_with_waiting_reads(&native)
        .await
        .unwrap()
        .unwrap();
    let codes = [2_100, 700, 10_499];
    assert_eq!(
        fbd.values_of_codes(ValueColumn::Int, &codes).await.unwrap(),
        resident.values_of_codes(ValueColumn::Int, &codes).unwrap()
    );
    assert_eq!(
        fbd.values_of_range(ValueColumn::Int, 400..5_200)
            .await
            .unwrap(),
        resident
            .values_of_range(ValueColumn::Int, 400..5_200)
            .unwrap()
    );
}
