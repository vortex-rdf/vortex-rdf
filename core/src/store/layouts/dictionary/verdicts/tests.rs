use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use futures::FutureExt as _;

use super::*;
use crate::common::vocab::XSD;
use crate::store::layouts::dictionary::TermDictionary;
use crate::store::layouts::dictionary::order::TermKey;
use crate::store::layouts::dictionary::order::testing::{generated_terms, in_order, mixed_terms};
use crate::store::layouts::dictionary::predicates::PartVerdict;
use crate::store::layouts::dictionary::predicates::testing::{numeric_edges, p, predicates};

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

/// `decide` on a dictionary whose reads never wait.
fn decided(
    values: &impl ValueReads,
    sections: &TypeSectionMap,
    predicate: &TermPredicate,
    codes: &[TermCode],
) -> (Vec<Verdict>, Vec<usize>) {
    decide(values, sections, predicate, codes)
        .now_or_never()
        .expect("a resident dictionary's values are read without waiting")
        .unwrap()
}

/// The values a decision reads of a dictionary, counted.
struct Counted<'d> {
    dict: &'d TermDictionary,
    read: AtomicUsize,
}

impl ValueReads for Counted<'_> {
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
