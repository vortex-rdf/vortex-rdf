use super::*;
use crate::store::layouts::dictionary::order::key::cmp_terms;
use crate::store::layouts::dictionary::order::testing::{generated_terms, in_order, mixed_terms};

/// `terms` in the order their sort keys give.
fn by_sort_keys(terms: &[String]) -> Vec<&str> {
    sorted_order(terms)
        .into_iter()
        .map(|at| terms[at as usize].as_str())
        .collect()
}

/// `terms` in the order of the term key.
fn by_term_keys(terms: &[String]) -> Vec<&str> {
    let mut sorted: Vec<&str> = terms.iter().map(String::as_str).collect();
    sorted.sort_by(|a, b| cmp_terms(a, b));
    sorted
}

/// A sort key, kept beside its term, compares as the term key read off the
/// two spellings does.
#[test]
fn a_sort_key_compares_as_the_term_key_does() {
    let terms = mixed_terms();
    for a in &terms {
        for b in &terms {
            assert_eq!(
                SortKey::of(a).cmp(a, &SortKey::of(b), b),
                cmp_terms(a, b),
                "{a:?} against {b:?}"
            );
        }
    }
}

/// The sorted order lists every position once, in the term key's order,
/// however the terms arrive.
#[test]
fn the_sorted_order_is_the_term_keys() {
    let mut terms = mixed_terms();
    for turn in 0..6 {
        terms.rotate_left(5 * turn + 3);
        if turn % 2 == 1 {
            terms.reverse();
        }
        assert_eq!(by_sort_keys(&terms), by_term_keys(&terms), "turn {turn}");
    }
}

/// A key holds a text's first sixteen bytes: texts that share them, a text
/// that is the start of another, and a text that ends in a zero byte sort by
/// the whole text, decoded, then by spelling.
#[test]
fn texts_that_share_their_first_bytes_sort_by_the_rest() {
    let expected = [
        // A zero byte after the text sorts as the longer text it is.
        "\"a\"",
        "\"a\\u0000\"",
        "\"a\\u0000b\"",
        // Equal decoded texts, in spelling order.
        "\"abcdefghijklmnopq\\u0072\"",
        "\"abcdefghijklmnopqr\"",
        "\"abcdefghijklmnopqrs\"",
        "\"abcdefghijklmnop\\u0071z\"",
        "<http://example.org/long/enough/1>",
        "<http://example.org/long/enough/10>",
        "<http://example.org/long/enough/2>",
        "_:a-label-of-some-length-1",
        "_:a-label-of-some-length-10",
        "_:a-label-of-some-length-2",
    ];
    for pair in expected.windows(2) {
        assert_eq!(
            cmp_terms(pair[0], pair[1]),
            std::cmp::Ordering::Less,
            "{pair:?}"
        );
    }
    let mut terms: Vec<String> = expected.iter().rev().map(|t| (*t).to_owned()).collect();
    terms.swap(1, 7);
    assert_eq!(by_sort_keys(&terms), expected);
}

/// Thousands of generated terms, from every class, sort as by the term key.
#[test]
fn generated_terms_sort_as_by_the_term_key() {
    for seed in [1, 2008] {
        let terms = generated_terms(4_000, seed);
        assert!(terms.len() > 2_000, "{} distinct terms", terms.len());
        let sorted: Vec<String> = by_sort_keys(&terms)
            .into_iter()
            .map(str::to_owned)
            .collect();
        assert_eq!(sorted, in_order(terms.clone()), "seed {seed}");
    }
}

/// Some of the terms' positions sort among themselves, in place: the terms
/// of one run of a build, each with the key kept beside it.
#[test]
fn positions_sort_among_themselves() {
    let terms = generated_terms(600, 7);
    let keys: Vec<SortKey> = terms.iter().map(|term| SortKey::of(term)).collect();
    let mut some: Vec<u32> = (0..terms.len() as u32).filter(|at| at % 3 != 1).collect();
    some.reverse();
    let mut want = some.clone();
    want.sort_by(|&a, &b| cmp_terms(&terms[a as usize], &terms[b as usize]));
    sort_positions(&mut some, &keys, |at| terms[at as usize].as_str());
    assert_eq!(some, want);
}

#[test]
fn no_terms_have_no_order() {
    assert_eq!(sorted_order::<String>(&[]), Vec::<u32>::new());
    assert_eq!(sorted_order(&["<a>"]), [0]);
}
