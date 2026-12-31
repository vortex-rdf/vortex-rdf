use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use futures::FutureExt as _;
use vortex_buffer::Buffer;

use super::*;
use crate::common::vocab::XSD;
use crate::store::layouts::dictionary::TermDictionary;
use crate::store::layouts::dictionary::order::testing::{
    dates, datetimes, day, generated_terms, in_order, mixed_terms, zoned_days,
};
use crate::store::layouts::dictionary::order::{TermClass, TermKey};
use crate::store::layouts::dictionary::predicates::PartVerdict;
use crate::store::layouts::dictionary::predicates::testing::{
    all as all_of, numeric_edges, p, predicates, temporal_comparisons, temporal_edges, text,
};

/// A resident dictionary of `terms`, and the terms in its order.
pub(crate) fn dictionary(terms: Vec<String>) -> (TermDictionary, Vec<String>) {
    let terms = in_order(terms);
    let sorted = terms.iter().map(|term| term.as_str().into()).collect();
    (TermDictionary::from_sorted_terms(sorted).unwrap(), terms)
}

/// Terms of every class and of both parts of a section, the numbers at the
/// edges of what a comparison decides among them.
pub(crate) fn every_kind_of_term() -> Vec<String> {
    let mut terms = mixed_terms();
    terms.extend(generated_terms(2_000, 0xd1c7));
    terms.extend(numeric_edges());
    terms
}

/// Terms of every class whose IRIs all close, so that a prefix's code range
/// stands in for reading them.
pub(crate) fn bracketed_terms() -> Vec<String> {
    let mut terms = generated_terms(2_000, 0xd1c7);
    terms.extend(numeric_edges());
    terms
}

/// `decide` on a dictionary whose reads never wait.
fn decided(
    values: &impl VerdictReads,
    sections: &TypeSectionMap,
    predicate: &TermPredicate,
    codes: &[TermCode],
) -> (Vec<Verdict>, Vec<usize>) {
    decide(values, sections, predicate, codes)
        .now_or_never()
        .expect("a resident dictionary's values are read without waiting")
        .unwrap()
}

/// `ranges` on a dictionary whose reads never wait.
fn ranged(
    values: &impl VerdictReads,
    sections: &TypeSectionMap,
    predicate: &TermPredicate,
) -> FilterRanges {
    ranges(values, sections, predicate)
        .now_or_never()
        .expect("a resident dictionary's values are read without waiting")
        .unwrap()
}

/// Which of the first `len` codes `ranges` hold, the ranges checked to
/// ascend with a code between any two of them and none empty.
pub(crate) fn held_by(ranges: &[Range<TermCode>], len: usize) -> Vec<bool> {
    let mut held = vec![false; len];
    let mut past = None;
    for range in ranges {
        assert!(range.start < range.end, "an empty range in {ranges:?}");
        assert!(
            past.is_none_or(|past| past < range.start),
            "{ranges:?} overlap, abut or descend"
        );
        past = Some(range.end);
        held[range.start as usize..range.end as usize].fill(true);
    }
    held
}

/// The values a decision reads of a dictionary, counted.
struct Counted<'d> {
    dict: &'d TermDictionary,
    read: AtomicUsize,
}

impl VerdictReads for Counted<'_> {
    async fn value_of(&self, section: &TypeSection<'_>, code: TermCode) -> Result<TermValue> {
        self.read.fetch_add(1, Relaxed);
        self.dict.value_of(section, code).await
    }

    async fn first_not(
        &self,
        section: &TypeSection<'_>,
        codes: Range<TermCode>,
        below: impl Fn(TermValue) -> bool + Send + Sync,
    ) -> Result<TermCode> {
        let counted = |value| {
            self.read.fetch_add(1, Relaxed);
            below(value)
        };
        self.dict.first_not(section, codes, counted).await
    }

    async fn iri_prefix_codes(&self, prefix: &str) -> Result<Option<Range<TermCode>>> {
        self.dict.iri_prefix_codes(prefix).await
    }
}

/// Every candidate is decided without its term where its part of its
/// section, a code range or its value decides it, with the verdict its
/// spelling gets; only a candidate whose text decides is left to read.
#[test]
fn a_candidate_is_read_only_where_its_text_decides() {
    let (dict, terms) = dictionary(every_kind_of_term());
    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    let sparse: Vec<TermCode> = all.iter().copied().filter(|code| code % 7 == 3).collect();
    let mut decided_without_text = 0usize;
    for predicate in predicates() {
        for codes in [&all, &sparse] {
            let (verdicts, read) = decided(&dict, dict.sections(), &predicate, codes);
            assert_eq!(verdicts.len(), codes.len());
            let mut read = read.into_iter().peekable();
            for (at, &code) in codes.iter().enumerate() {
                let term = &terms[code as usize];
                let key = TermKey::of(term);
                let by_text = predicate.part_verdict(key.class(), key.label(), key.valued())
                    == PartVerdict::ByText;
                assert_eq!(
                    read.next_if_eq(&at).is_some(),
                    by_text,
                    "{predicate} on {term:?}"
                );
                if !by_text {
                    assert_eq!(
                        verdicts[at],
                        predicate.eval(term),
                        "{predicate} on {term:?}"
                    );
                    decided_without_text += 1;
                }
            }
            assert_eq!(read.next(), None, "{predicate}: positions to read ascend");
        }
    }
    assert!(decided_without_text > 300_000, "{decided_without_text}");
}

/// The integers 0 to `n` in steps of 3, spelled as `xsd:integer`s.
fn integers(n: usize) -> Vec<String> {
    (0..n)
        .step_by(3)
        .map(|i| format!("\"{i}\"^^<{XSD}integer>"))
        .collect()
}

/// A numeric comparison over a section's valued part is decided by code
/// ranges, found by searches of the value column: a few values are read
/// whatever the number of candidates, and none per candidate.
#[test]
fn a_numeric_comparison_is_a_few_searches_of_the_column() {
    let (dict, terms) = dictionary(integers(30_000));
    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    let counted = Counted {
        dict: &dict,
        read: AtomicUsize::new(0),
    };
    for (predicate, passing) in [
        (p("num_lt", "5000"), 1_667),
        (p("num_ge", "5000"), 8_333),
        (p("num_eq", "4998"), 1),
        (p("num_ne", "4998"), 9_999),
        (
            TermPredicate::All(vec![p("num_gt", "100"), p("num_le", "1e3")]),
            300,
        ),
    ] {
        counted.read.store(0, Relaxed);
        let (verdicts, read) = decided(&counted, dict.sections(), &predicate, &all);
        assert!(read.is_empty(), "{predicate}");
        let passed = verdicts.iter().filter(|&&v| v == Verdict::True).count();
        assert_eq!(passed, passing, "{predicate}");
        // Each of at most seven runs a member's standings cut the column
        // in is one search, of 14 probes over 10,000 values.
        assert!(
            counted.read.load(Relaxed) <= 2 * 7 * 16,
            "{predicate}: {} values read for {} candidates",
            counted.read.load(Relaxed),
            all.len()
        );
    }
}

/// Where a decimal column holds a long fraction, a comparison with a float
/// or a double reads each candidate's value, and no term; an exact
/// constant still cuts the column in runs.
#[test]
fn long_fractions_are_compared_candidate_by_candidate() {
    let mut terms: Vec<String> = (0..2_000)
        .map(|i| format!("\"{}.5\"^^<{XSD}decimal>", i))
        .collect();
    terms.push(format!("\"1.0000000000000001\"^^<{XSD}decimal>"));
    let (dict, terms) = dictionary(terms);
    let section = dict.sections().section(0);
    assert!(section.has_long_fractions());
    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    let some: Vec<TermCode> = all.iter().copied().step_by(10).collect();
    let counted = Counted {
        dict: &dict,
        read: AtomicUsize::new(0),
    };
    let double = p("num_lt", "1e3");
    let (verdicts, read) = decided(&counted, dict.sections(), &double, &some);
    assert!(read.is_empty());
    assert_eq!(counted.read.load(Relaxed), some.len());
    for (&code, verdict) in some.iter().zip(&verdicts) {
        assert_eq!(*verdict, double.eval(&terms[code as usize]));
    }
    // The long fraction is left to the engine, between two decided values.
    let (verdicts, _) = decided(&counted, dict.sections(), &double, &all);
    let long = terms
        .iter()
        .position(|term| term.contains("1.0000000000000001"))
        .unwrap();
    assert_eq!(verdicts[long], Verdict::Unknown);
    assert_eq!(verdicts[long - 1], Verdict::True);
    assert_eq!(verdicts[long + 1], Verdict::True);

    counted.read.store(0, Relaxed);
    let exact = p("num_lt", "1000");
    let (verdicts, read) = decided(&counted, dict.sections(), &exact, &all);
    assert!(read.is_empty());
    assert!(
        counted.read.load(Relaxed) <= 7 * 16,
        "{} values read",
        counted.read.load(Relaxed)
    );
    assert_eq!(
        verdicts.iter().filter(|&&v| v == Verdict::True).count(),
        1_001
    );
}

/// A section none of the candidates is in is not looked at: its column is
/// not searched.
#[test]
fn only_the_candidates_sections_are_decided() {
    let mut terms = integers(3_000);
    terms.extend((0..100).map(|i| format!("\"w{i}\"")));
    let (dict, terms) = dictionary(terms);
    let strings: Vec<TermCode> = (0..terms.len() as TermCode)
        .filter(|&code| !terms[code as usize].contains("^^"))
        .collect();
    let counted = Counted {
        dict: &dict,
        read: AtomicUsize::new(0),
    };
    let (verdicts, read) = decided(&counted, dict.sections(), &p("num_lt", "5"), &strings);
    assert!(read.is_empty());
    assert!(verdicts.iter().all(|&verdict| verdict == Verdict::False));
    assert_eq!(counted.read.load(Relaxed), 0);
}

/// A `STR()` prefix decides an IRI by its place in the prefix's code range,
/// alone and as a member of a conjunction, which fails outside the range
/// and reads an IRI inside it only where another member's text decides.
#[test]
fn a_prefix_decides_iris_by_its_code_range_in_a_conjunction_too() {
    let (dict, terms) = dictionary(bracketed_terms());
    assert!(dict.bracketed_iris());
    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    let prefix = || text("str_prefix", "http://example.org/resource/", true, None);
    let iris = dict.kind_ranges().iris.clone();
    let under = dict.prefix_range("<http://example.org/resource/").unwrap();
    assert!(iris.start < under.start && under.start + 100 < under.end && under.end <= iris.end);
    for (predicate, iris_read) in [
        (prefix(), 0..0),
        (all_of([p("is_iri", ""), prefix()]), 0..0),
        (
            all_of([prefix(), text("contains", "\"x1\"", true, None)]),
            under.clone(),
        ),
    ] {
        let (verdicts, read) = decided(&dict, dict.sections(), &predicate, &all);
        let read_iris: Vec<TermCode> = read
            .iter()
            .map(|&at| all[at])
            .filter(|code| iris.contains(code))
            .collect();
        assert_eq!(read_iris, iris_read.collect::<Vec<_>>(), "{predicate}");
        let mut read = read.into_iter().peekable();
        for (at, &code) in all.iter().enumerate() {
            if read.next_if_eq(&at).is_none() {
                let term = &terms[code as usize];
                assert_eq!(
                    verdicts[at],
                    predicate.eval(term),
                    "{predicate} on {term:?}"
                );
            }
        }
    }
}

/// Every code of a range a predicate passes evaluates true on its spelling,
/// and every code outside its passed and undecided ranges evaluates false.
/// A code is undecided only where its spelling is, where its text decides,
/// or in a decimal section of long fractions.
#[test]
fn a_predicates_ranges_stand_as_its_spellings_do() {
    let mut ranged_codes = 0usize;
    for terms in [every_kind_of_term(), bracketed_terms()] {
        let (dict, terms) = dictionary(terms);
        let sections = dict.sections();
        for predicate in predicates() {
            let found = ranged(&dict, sections, &predicate);
            let passed = held_by(&found.passed, terms.len());
            let undecided = held_by(&found.undecided, terms.len());
            for (code, term) in terms.iter().enumerate() {
                let why = format!("{predicate} on {term:?}");
                assert!(!(passed[code] && undecided[code]), "{why}");
                let verdict = predicate.eval(term);
                if passed[code] {
                    assert_eq!(verdict, Verdict::True, "{why}: passed");
                } else if !undecided[code] {
                    assert_eq!(verdict, Verdict::False, "{why}: failed");
                }
                let key = TermKey::of(term);
                let section = sections.section_of_code(code as TermCode).unwrap();
                let by_range = match predicate.part_verdict(key.class(), key.label(), key.valued())
                {
                    PartVerdict::All(_) => true,
                    PartVerdict::ByValue => !sections.section(section).has_long_fractions(),
                    PartVerdict::ByText => false,
                };
                if by_range {
                    assert_eq!(undecided[code], verdict == Verdict::Unknown, "{why}");
                    ranged_codes += 1;
                }
            }
        }
    }
    assert!(ranged_codes > 300_000, "{ranged_codes}");
}

/// A numeric comparison passes one code range in each numeric section it
/// reaches, found by a few searches of the section's column whatever the
/// section's size, and leaves the section's tail undecided. Ranges that
/// meet where two sections do are one.
#[test]
fn a_numeric_comparison_passes_one_range_a_section() {
    let mut terms = integers(30_000);
    terms.extend((0..3_000).map(|i| format!("\"{i}.5E0\"^^<{XSD}double>")));
    terms.push(format!("\"x\"^^<{XSD}integer>"));
    terms.extend((0..100).map(|i| format!("\"w{i}\"")));
    let (dict, terms) = dictionary(terms);
    let sections = dict.sections();
    let section_of = |local: &str| {
        let at = sections
            .find(TermClass::Numeric, &format!("{XSD}{local}"))
            .unwrap();
        sections.section(at)
    };
    // The strings, then the doubles, then the integers and the one that
    // does not decode.
    let (doubles, integers) = (section_of("double"), section_of("integer"));
    let (dbls, ints) = (doubles.valued().start, integers.valued().start);
    assert_eq!((dbls, ints), (100, 3_100));
    assert_eq!(integers.valued().end, 13_100);
    assert_eq!(integers.tail(), 13_100..13_101);
    let counted = Counted {
        dict: &dict,
        read: AtomicUsize::new(0),
    };
    // 334 integers and 1,000 doubles are below 1,000.
    let found = ranged(&counted, sections, &p("num_lt", "1000"));
    assert_eq!(found.passed, vec![dbls..dbls + 1_000, ints..ints + 334]);
    assert_eq!(found.undecided, vec![integers.tail()]);
    assert!(
        counted.read.load(Relaxed) <= 2 * 7 * 16,
        "{} values read of {} terms",
        counted.read.load(Relaxed),
        terms.len()
    );
    // Both ends of a conjunction's range are searched for.
    let between = all_of([p("num_ge", "300"), p("num_lt", "1000")]);
    let found = ranged(&counted, sections, &between);
    assert_eq!(
        found.passed,
        vec![dbls + 300..dbls + 1_000, ints + 100..ints + 334]
    );
    assert_eq!(found.undecided, vec![integers.tail()]);
    // Inequality passes both sides of the constant: every double, and the
    // integers but one. A string's is left to the engine.
    let found = ranged(&dict, sections, &p("num_ne", "300"));
    assert_eq!(found.passed, vec![dbls..ints + 100, ints + 101..13_100]);
    assert_eq!(found.undecided, vec![0..100, integers.tail()]);
}

/// A `STR()` prefix passes the one code range of its IRIs and fails the
/// others, where every IRI closes; a conjunction with it fails where a
/// member fails and reads only what is left.
#[test]
fn an_iri_prefix_passes_the_code_range_of_its_iris() {
    let (dict, terms) = dictionary(bracketed_terms());
    let sections = dict.sections();
    let prefix = || text("str_prefix", "http://example.org/resource/", true, None);
    let iris = dict.kind_ranges().iris.clone();
    let under = dict.prefix_range("<http://example.org/resource/").unwrap();
    // The default graph's name is no term a predicate speaks of.
    assert_eq!(terms[0], "");
    let only_iris = ranged(&dict, sections, &all_of([p("is_iri", ""), prefix()]));
    assert_eq!(only_iris.passed, vec![under.clone()]);
    assert_eq!(only_iris.undecided, vec![0..1]);

    let alone = ranged(&dict, sections, &prefix());
    let passed = held_by(&alone.passed, terms.len());
    let undecided = held_by(&alone.undecided, terms.len());
    for code in iris.clone() {
        assert_eq!(passed[code as usize], under.contains(&code));
        assert!(!undecided[code as usize]);
    }

    let read = all_of([prefix(), text("contains", "\"x1\"", true, None)]);
    let found = ranged(&dict, sections, &read);
    let undecided = held_by(&found.undecided, terms.len());
    assert!(found.passed.is_empty());
    for code in iris {
        assert_eq!(undecided[code as usize], under.contains(&code));
    }
}

/// Over IRIs that may not close, a prefix's IRIs are left undecided.
#[test]
fn a_prefix_over_unclosed_iris_leaves_them_undecided() {
    let (dict, terms) = dictionary(every_kind_of_term());
    assert!(!dict.bracketed_iris());
    let prefix = text("str_prefix", "http://example.org/", true, None);
    let found = ranged(&dict, dict.sections(), &prefix);
    let undecided = held_by(&found.undecided, terms.len());
    let iris = dict.kind_ranges().iris.clone();
    assert!(iris.start < iris.end);
    assert!(iris.into_iter().all(|code| undecided[code as usize]));
}

/// A decimal section of long fractions is one undecided range against a
/// float or a double, whose comparison rounds each value, and code ranges
/// against an exact constant.
#[test]
fn long_fractions_are_one_undecided_range() {
    let mut terms: Vec<String> = (0..2_000)
        .map(|i| format!("\"{i}.5\"^^<{XSD}decimal>"))
        .collect();
    terms.push(format!("\"1.0000000000000001\"^^<{XSD}decimal>"));
    let (dict, terms) = dictionary(terms);
    let all = 0..terms.len() as TermCode;
    let found = ranged(&dict, dict.sections(), &p("num_lt", "1e3"));
    assert!(found.passed.is_empty());
    assert_eq!(found.undecided, vec![all.clone()]);
    let found = ranged(&dict, dict.sections(), &p("num_lt", "1000"));
    assert_eq!(found.passed, vec![0..1_001]);
    assert!(found.undecided.is_empty());
}

/// `predicate` answers for every code of `terms` as `eval` does for its
/// spelling, in the ranges found (`found`) and over all the codes as
/// candidates (`filtered`). A range leaves a code undecided only where its
/// spelling is, or in the tail its text decides: that of the dates and the
/// dateTimes without a timezone.
pub(crate) fn assert_answers_as_spelled(
    predicate: &TermPredicate,
    terms: &[String],
    found: &FilterRanges,
    filtered: &(Buffer<TermCode>, Buffer<TermCode>),
) {
    let in_passed = held_by(&found.passed, terms.len());
    let in_undecided = held_by(&found.undecided, terms.len());
    let (passed, undecided) = filtered;
    for (at, term) in terms.iter().enumerate() {
        let why = format!("{predicate} on {term:?}");
        let want = predicate.eval(term);
        match (in_passed[at], in_undecided[at]) {
            (true, true) => panic!("{why}: passed and undecided"),
            (true, false) => assert_eq!(want, Verdict::True, "{why}: passed"),
            (false, false) => assert_eq!(want, Verdict::False, "{why}: failed"),
            (false, true) => {
                let key = TermKey::of(term);
                let by_text = key.class() == TermClass::Temporal && !key.valued();
                assert!(want == Verdict::Unknown || by_text, "{why}: undecided");
            }
        }
        let code = at as TermCode;
        let got = if passed.binary_search(&code).is_ok() {
            Verdict::True
        } else if undecided.binary_search(&code).is_ok() {
            Verdict::Unknown
        } else {
            Verdict::False
        };
        assert_eq!(got, want, "{why}: as a candidate");
    }
}

/// Dates and dateTimes of every section and part, among terms of the other
/// classes a comparison of them answers for whole.
pub(crate) fn temporal_terms() -> Vec<String> {
    let mut terms = temporal_edges();
    terms.extend(dates());
    terms.extend(datetimes());
    terms.extend(zoned_days(300));
    terms
}

/// Predicates, and the ranges each gives over one dictionary.
pub(crate) type Ranged = Vec<(TermPredicate, FilterRanges)>;

/// The ranges of a comparison beside it: those it passes and those it leaves
/// undecided, each by its first code and its end.
fn gives(
    predicate: TermPredicate,
    passed: &[(TermCode, TermCode)],
    undecided: &[(TermCode, TermCode)],
) -> (TermPredicate, FilterRanges) {
    let ranges = |bounds: &[(TermCode, TermCode)]| {
        let ranges = bounds.iter().map(|&(start, end)| start..end);
        ranges.collect::<Vec<_>>()
    };
    let ranges = FilterRanges {
        passed: ranges(passed),
        undecided: ranges(undecided),
    };
    (predicate, ranges)
}

/// Dictionaries of a few terms, and the ranges comparisons give over each,
/// counted by hand: [`dates`] against a date two of them start with, and four
/// neighbouring microseconds against a dateTime between the second and the
/// third.
pub(crate) fn ranges_by_hand() -> [(Vec<String>, Ranged); 2] {
    let date = |kind: &str| p(kind, "2008-06-20+14:00");
    // The dates without a timezone, then their tail, and the tail of those
    // with one.
    let open = [(0, 4), (8, 9)];
    let of_dates = vec![
        gives(date("date_eq"), &[(4, 6)], &open),
        gives(date("date_gt"), &[(6, 8)], &open),
        gives(date("date_ge"), &[(4, 8)], &open),
        gives(date("date_lt"), &[], &open),
    ];
    let micros = (5..9)
        .map(|digit| format!("\"2008-06-20T00:00:00.12345{digit}Z\"^^<{XSD}dateTime>"))
        .collect();
    let between = |kind: &str| p(kind, "2008-06-20T00:00:00.1234567Z");
    let of_micros = vec![
        gives(between("datetime_lt"), &[(0, 1)], &[(1, 2)]),
        gives(between("datetime_le"), &[(0, 2)], &[(2, 3)]),
        gives(between("datetime_gt"), &[(3, 4)], &[(2, 3)]),
        gives(between("datetime_ge"), &[(2, 4)], &[(1, 2)]),
        gives(between("datetime_eq"), &[], &[(1, 3)]),
        gives(between("datetime_ne"), &[(0, 1), (3, 4)], &[(1, 3)]),
    ];
    [(dates(), of_dates), (micros, of_micros)]
}

/// A date comparison's code ranges hold the codes whose spellings answer so,
/// whether its constant has a timezone, has none, is out of the columns'
/// range or is between two microseconds.
#[test]
fn a_date_comparisons_ranges_are_those_of_its_spellings() {
    let (dict, terms) = dictionary(temporal_terms());
    let every: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    for predicate in temporal_comparisons() {
        let found = ranged(&dict, dict.sections(), &predicate);
        let filtered = dict.filter_codes(&predicate, &every).unwrap();
        assert_answers_as_spelled(&predicate, &terms, &found, &filtered);
    }
    for (terms, cases) in ranges_by_hand() {
        let (dict, sorted) = dictionary(terms.clone());
        assert_eq!(sorted, terms);
        for (predicate, want) in cases {
            let found = ranged(&dict, dict.sections(), &predicate);
            assert_eq!(found, want, "{predicate}");
        }
    }
}

/// 4,000 days as dates, codes 0 to 4,000, and as the dateTimes they start
/// at, codes from 4,000 on, and the ranges a window of them gives: four weeks
/// from 2008-06-20 on, the 2,847th day, the same with the last day included,
/// and every dateTime after one.
pub(crate) fn date_windows() -> (Vec<String>, Ranged) {
    let mut terms: Vec<String> = (0..4_000)
        .map(|i| format!("\"{}\"^^<{XSD}date>", day(i)))
        .collect();
    terms.extend((0..4_000).map(|i| format!("\"{}T00:00:00\"^^<{XSD}dateTime>", day(i))));
    assert_eq!(
        [day(2_847), day(2_873)],
        ["2008-06-20", "2008-07-18"].map(str::to_owned)
    );
    let from = || p("date_ge", "2008-06-20");
    let cases = vec![
        gives(
            all_of([from(), p("date_lt", "2008-07-18")]),
            &[(2_847, 2_873)],
            &[],
        ),
        gives(
            all_of([from(), p("date_le", "2008-07-18")]),
            &[(2_847, 2_874)],
            &[],
        ),
        gives(
            p("datetime_gt", "2008-06-20T00:00:00"),
            &[(6_848, 8_000)],
            &[],
        ),
    ];
    (terms, cases)
}

/// A window of dates is one code range, and nothing beside it is undecided.
#[test]
fn a_date_window_is_one_code_range() {
    let (terms, cases) = date_windows();
    let (dict, sorted) = dictionary(terms.clone());
    assert_eq!(sorted, terms);
    for (predicate, want) in cases {
        let found = ranged(&dict, dict.sections(), &predicate);
        assert_eq!(found, want, "{predicate}");
    }
}

/// Reads that give one value for every term.
struct Always(TermValue);

impl VerdictReads for Always {
    async fn value_of(&self, _: &TypeSection<'_>, _: TermCode) -> Result<TermValue> {
        Ok(self.0)
    }

    async fn first_not(
        &self,
        _: &TypeSection<'_>,
        codes: Range<TermCode>,
        _: impl Fn(TermValue) -> bool + Send + Sync,
    ) -> Result<TermCode> {
        Ok(codes.end)
    }

    async fn iri_prefix_codes(&self, _: &str) -> Result<Option<Range<TermCode>>> {
        Ok(None)
    }
}

/// A value a comparison has no standing for, which no section of its
/// datatype's holds, is a `Deserialization` error, in the same words for a
/// number and for a date.
#[test]
fn a_value_of_another_column_is_an_error() {
    let (dict, _) = dictionary(vec![
        format!("\"5\"^^<{XSD}integer>"),
        format!("\"2008-06-20\"^^<{XSD}date>"),
    ]);
    for (predicate, value) in [
        (p("num_lt", "5"), TermValue::Date(5)),
        (p("date_lt", "2008-06-20"), TermValue::Int(5)),
    ] {
        let found = ranges(&Always(value), dict.sections(), &predicate)
            .now_or_never()
            .expect("the reads never wait");
        let error = found.expect_err("a value of no standing");
        assert!(
            matches!(error, VortexRdfError::Deserialization(_)),
            "{error}"
        );
        let text = error.to_string();
        assert!(text.contains("no value of its column"), "{text}");
    }
}
