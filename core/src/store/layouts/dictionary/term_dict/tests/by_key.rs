//! A dictionary's lookups in its order: by type, then by value.

use std::cmp::Ordering;

use super::*;
use crate::store::layouts::dictionary::order::testing::{
    generated_terms, in_order, long_texts, mixed_terms,
};
use crate::store::layouts::dictionary::order::{TermKey, cmp_terms};
use crate::store::test_hooks::CodeBase;

/// `terms`, in the dictionary's order, in windows of `window` terms.
fn dict_of(terms: &[String], window: usize) -> TermDictionary {
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    TermDictionary::compress_windowed(plain, window).unwrap()
}

/// The rank of the first of `terms` not below `needle` in the order.
fn rank_of(terms: &[String], needle: &str) -> usize {
    terms.partition_point(|term| cmp_terms(term, needle) == Ordering::Less)
}

/// The dictionaries the lookups are checked over: terms of every class and
/// of both parts of a section, in windows that cut their sections anywhere,
/// and some among long texts, which a search reads by their starts.
fn pools() -> Vec<Vec<String>> {
    let mut long = generated_terms(500, 9);
    long.extend(long_texts(1_500));
    vec![
        in_order(mixed_terms()),
        in_order(generated_terms(1_500, 5)),
        in_order(long),
    ]
}

/// A term's code is its rank in the order, from the dictionary's first
/// code, and its lower bound is its own code: in one window and in many,
/// which cut the sections wherever they fall.
#[test]
fn a_term_is_found_at_its_rank_in_the_order() {
    for terms in pools() {
        for window in [3, 16, 700, usize::MAX] {
            let dict = dict_of(&terms, window);
            for (rank, term) in terms.iter().enumerate() {
                let code = rank as TermCode;
                assert_eq!(dict.encode_exact(term), Some(code), "{term:?} by {window}");
                assert_eq!(dict.lower_bound(term), code, "{term:?} by {window}");
                assert_eq!(dict.decode(code).as_deref(), Some(term.as_str()));
            }
        }
    }
}

/// A term the dictionary lacks is absent, and its lower bound is the code
/// of the first term above it in the order, whether its section is held,
/// its section's other part only, or neither.
#[test]
fn an_absent_term_is_bounded_by_its_key() {
    for all in pools() {
        // Every other term held, the rest sought.
        let held: Vec<String> = all.iter().step_by(2).cloned().collect();
        let sought: Vec<&String> = all.iter().skip(1).step_by(2).collect();
        for window in [5, 64, usize::MAX] {
            let dict = dict_of(&held, window);
            for needle in &sought {
                assert_eq!(dict.encode_exact(needle), None, "{needle:?} by {window}");
                assert_eq!(
                    dict.lower_bound(needle),
                    rank_of(&held, needle) as TermCode,
                    "{needle:?} by {window}"
                );
            }
        }
    }
    // Sections the dictionary lacks, and spellings of no class it holds.
    let held = in_order(mixed_terms());
    let dict = dict_of(&held, 4);
    for needle in [
        "\"a\"@es",
        "\"a\"@zz",
        "\"1\"^^<http://www.w3.org/2001/XMLSchema#long>",
        "\"1\"^^<http://example.org/AAA>",
        "\"1\"^^<http://example.org/ZZZ>",
        "\"2010-01-01\"^^<http://www.w3.org/2001/XMLSchema#gMonth>",
        "~",
        "!",
        "_:zzz",
        "<zzz>",
        "\"zzz\"",
        "\"",
    ] {
        assert_eq!(dict.encode_exact(needle), None, "{needle:?}");
        assert_eq!(
            dict.lower_bound(needle),
            rank_of(&held, needle) as TermCode,
            "{needle:?}"
        );
    }
}

/// A batch's exact lookups run in the dictionary's order: each needle is
/// searched among the codes of its part of its section, and those the
/// dictionary has codes for stand by key, whatever order the batch is in,
/// with terms it lacks and repeats among them.
#[test]
fn a_batch_runs_in_the_dictionarys_order() {
    for all in pools() {
        let held: Vec<String> = all.iter().step_by(3).cloned().collect();
        let dict = dict_of(&held, usize::MAX);
        let mut terms: Vec<&str> = all.iter().rev().map(String::as_str).collect();
        terms.extend(all.iter().step_by(10).map(String::as_str));
        terms.rotate_left(all.len() / 3);
        let batch = Batch::of(&terms, &dict.sections);
        let mut positions = batch.order().to_vec();
        positions.sort_unstable();
        assert_eq!(positions, (0..terms.len()).collect::<Vec<_>>());
        for (at, term) in terms.iter().enumerate() {
            assert_eq!(
                batch.codes(at),
                Needle::of(term).codes(&dict.sections),
                "{term:?}"
            );
        }
        let searched: Vec<usize> = batch
            .order()
            .iter()
            .copied()
            .filter(|&at| !batch.codes(at).is_empty())
            .collect();
        assert!(searched.len() > terms.len() / 2, "{}", searched.len());
        for pair in searched.windows(2) {
            let (a, b) = (terms[pair[0]], terms[pair[1]]);
            assert_ne!(cmp_terms(a, b), Ordering::Greater, "{a:?} before {b:?}");
        }
    }
}

/// A batch answers as its lookups one at a time, in the batch's order:
/// present and absent terms of every section, repeats, and a spelling the
/// fallback resolves.
#[test]
fn a_batch_answers_as_its_lookups_one_at_a_time() {
    for all in pools() {
        let held: Vec<String> = all.iter().step_by(3).cloned().collect();
        for window in [7, 256, usize::MAX] {
            let dict = dict_of(&held, window);
            // Out of the dictionary's order, with a repeat of every tenth.
            let mut batch: Vec<&str> = all.iter().rev().map(String::as_str).collect();
            batch.extend(all.iter().step_by(10).map(String::as_str));
            batch.rotate_left(all.len() / 3);
            // A term the dictionary lacks takes its canonical spelling's
            // lookup, which fails for a malformed one: the batch fails as
            // the first such lookup does.
            let singles: Vec<std::result::Result<Option<TermCode>, String>> = batch
                .iter()
                .map(|term| dict.encode(term).map_err(|e| e.to_string()))
                .collect();
            let want: std::result::Result<Vec<Option<TermCode>>, String> =
                singles.iter().cloned().collect();
            assert_eq!(
                dict.encode_many(&batch).map_err(|e| e.to_string()),
                want,
                "by {window}"
            );
            // The well-formed ones alone, as their lookups one at a time.
            let (fine, answers): (Vec<&str>, Vec<Option<TermCode>>) = batch
                .iter()
                .zip(&singles)
                .filter_map(|(term, single)| Some((*term, single.clone().ok()?)))
                .unzip();
            assert_eq!(dict.encode_many(&fine).unwrap(), answers, "by {window}");
            // What is held is found, at its exact lookup's code.
            for (term, answer) in fine.iter().zip(&answers) {
                if let Some(code) = dict.encode_exact(term) {
                    assert_eq!(*answer, Some(code), "{term:?} by {window}");
                }
            }
            let found = answers.iter().flatten().count();
            assert!(found >= held.len() / 2, "{found} of {}", held.len());
        }
    }
    // An IRI spelled without its brackets is one the dictionary lacks: it
    // takes the bracketed spelling's lookup.
    let dict = dict_of(&in_order(mixed_terms()), 4);
    let iri = dict.encode_exact("<http://example.org/a/very/long/path/10>");
    assert!(iri.is_some());
    let bare = "http://example.org/a/very/long/path/10";
    assert_eq!(
        dict.encode_many(&[bare, "<a>", bare]).unwrap(),
        [iri, dict.encode_exact("<a>"), iri]
    );
}

/// The kind ranges are the codes of the literals, the IRIs and the blank
/// nodes, read off the sections with no term read: each kind one range, by
/// its spellings' start (`"`, `<`, `_:`). A `_` with no colon is no blank
/// node: it is in no kind's range.
#[test]
fn the_kind_ranges_come_from_the_sections() {
    for terms in pools() {
        for base in [0, 5_000_000_000] {
            let _base = (base > 0).then(|| CodeBase::set(base));
            let dict = dict_of(&terms, 16);
            let spelled_from = |start: &str| {
                let ranks: Vec<usize> = (0..terms.len())
                    .filter(|&rank| terms[rank].starts_with(start))
                    .collect();
                let (first, last) = (ranks[0], ranks[ranks.len() - 1]);
                assert_eq!(last - first + 1, ranks.len(), "one range of {start:?}");
                base + first as TermCode..base + last as TermCode + 1
            };
            let rec = Recorder::start();
            let kinds = dict.kind_ranges().clone();
            assert_eq!(rec.count(&Event::TermDecompressed), 0);
            assert_eq!(kinds.start, base);
            assert_eq!(kinds.len, base + terms.len() as TermCode);
            assert_eq!(kinds.default_graph, Some(base));
            assert_eq!(kinds.literals, spelled_from("\""));
            assert_eq!(kinds.iris, spelled_from("<"));
            assert_eq!(kinds.blanks, spelled_from("_:"));
        }
    }
    let foreign = dict_of(&in_order(vec!["_:a".into(), "_".into(), "_a".into()]), 8);
    assert_eq!(foreign.kind_ranges().blanks, 0..1);
    assert_eq!(foreign.kind_ranges().gaps().collect::<Vec<_>>(), [1, 2]);
    // With no term of a kind its range is empty, where it would stand.
    let iris = dict_of(&in_order(vec!["<a>".into(), "<b>".into()]), 8);
    let kinds = iris.kind_ranges();
    assert_eq!(kinds.default_graph, None);
    assert_eq!((kinds.literals.clone(), kinds.iris.clone()), (0..0, 0..2));
    assert_eq!(kinds.blanks, 2..2);
}

/// The sections tile the dictionary's codes, and each names the class and
/// the tag or datatype of its terms, and the part each is in.
#[test]
fn the_sections_tile_the_dictionary() {
    for terms in pools() {
        for base in [0, 5_000_000_000] {
            let _base = (base > 0).then(|| CodeBase::set(base));
            let dict = dict_of(&terms, 16);
            let map = dict.sections();
            assert_eq!(map.code_start(), base);
            assert_eq!(map.code_end(), base + terms.len() as TermCode);
            let mut next = base;
            for section in map.iter() {
                assert_eq!(section.codes().start, next);
                assert!(!section.codes().is_empty());
                next = section.codes().end;
            }
            assert_eq!(next, map.code_end());
            for (rank, term) in terms.iter().enumerate() {
                let code = base + rank as TermCode;
                let section = map.section(map.section_of_code(code).expect("a section"));
                let key = TermKey::of(term);
                assert_eq!(
                    (section.class(), section.label()),
                    (key.class(), key.label())
                );
                assert_eq!(section.valued().contains(&code), key.valued(), "{term:?}");
                assert_eq!(section.column(), key.column(), "{term:?}");
            }
        }
    }
    assert!(TermDictionary::empty().sections().is_empty());
}

/// A prefix is a code range for a kind, and for a prefix of an IRI or of a
/// blank node, which sort by their text.
#[test]
fn a_prefix_is_a_code_range_for_a_kind_an_iri_or_a_blank_node() {
    for terms in pools() {
        let dict = dict_of(&terms, 16);
        let spelled_with = |prefix: &str| {
            let ranks: Vec<usize> = (0..terms.len())
                .filter(|&rank| terms[rank].starts_with(prefix))
                .collect();
            match (ranks.first(), ranks.last()) {
                (Some(&first), Some(&last)) => {
                    assert_eq!(last - first + 1, ranks.len(), "one range of {prefix:?}");
                    first as TermCode..last as TermCode + 1
                }
                _ => {
                    let at = rank_of(&terms, prefix) as TermCode;
                    at..at
                }
            }
        };
        for prefix in [
            "",
            "\"",
            "<",
            "_",
            "_:",
            "_:b",
            "_:b1",
            "_:zz",
            "<a",
            "<a#",
            "<http://example.org/",
            "<http://example.org/resource/",
            "<http://example.org/resource/-",
            "<http://example.org/1",
            "<http://example.org/a/very/long/path/1",
            "<nothing/here",
            "f",
            "foreign and",
            "\u{1F600}",
            "~",
        ] {
            assert_eq!(
                dict.prefix_range(prefix).unwrap(),
                spelled_with(prefix),
                "{prefix:?}"
            );
        }
        // A whole IRI is the range of its one term, held or not.
        for term in terms
            .iter()
            .filter(|term| term.starts_with('<') && term.ends_with('>'))
        {
            let code = dict.encode_exact(term).expect("held");
            assert_eq!(dict.prefix_range(term).unwrap(), code..code + 1, "{term:?}");
        }
        let absent = "<http://example.org/absent>";
        let at = dict.lower_bound(absent);
        assert_eq!(dict.prefix_range(absent).unwrap(), at..at);
    }
}

/// A prefix inside a literal names no code range: the literals sort by
/// type and value, so the terms spelled with it are scattered.
#[test]
fn a_prefix_inside_a_literal_is_refused() {
    let dict = dict_of(&in_order(mixed_terms()), 16);
    for prefix in [
        "\"a",
        "\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        "\"\"",
        "\"a\"@en",
    ] {
        let error = dict.prefix_range(prefix).unwrap_err();
        assert!(
            matches!(error, VortexRdfError::InvalidInput(_)),
            "{prefix:?}: {error}"
        );
        assert!(error.to_string().contains("inside a literal"), "{error}");
    }
}

/// An IRI text holding `>` sorts as its text does, so the terms spelled
/// with a prefix through a `>` are one range when they are adjacent, and
/// the prefix is refused when another IRI sorts between them.
#[test]
fn an_iri_prefix_through_a_closing_bracket_is_a_range_when_its_terms_are_adjacent() {
    // `<a>` then the IRIs whose text starts with `a>`: adjacent.
    let adjacent = in_order(vec![
        "<a>".into(),
        "<a>b>".into(),
        "<a>c".into(),
        "<b>".into(),
    ]);
    let dict = dict_of(&adjacent, 2);
    assert_eq!(dict.prefix_range("<a>").unwrap(), 0..3);
    assert_eq!(dict.prefix_range("<a>b").unwrap(), 1..2);
    assert_eq!(dict.prefix_range("<a>b>").unwrap(), 1..2);
    // Without `<a>` itself, the texts starting with `a>` alone.
    let without = in_order(vec!["<a!>".into(), "<a>b>".into(), "<b>".into()]);
    assert_eq!(dict_of(&without, 2).prefix_range("<a>").unwrap(), 1..2);
    // `<a!>` sorts between `<a>` and `<a>b>`: not one range.
    let apart = in_order(vec!["<a>".into(), "<a!>".into(), "<a>b>".into()]);
    let error = dict_of(&apart, 2).prefix_range("<a>").unwrap_err();
    assert!(matches!(error, VortexRdfError::InvalidInput(_)), "{error}");
    assert!(error.to_string().contains("not one code range"), "{error}");
}

/// A bare `_` starts the blank nodes and the spellings that are none (a
/// `_` with no colon, which sort among the other spellings, after the
/// blank nodes): the terms spelled with it are one range when they are
/// adjacent, and the prefix is refused when another spelling sorts between
/// them.
#[test]
fn the_prefix_of_an_underscore_is_a_range_when_its_terms_are_adjacent() {
    let terms = |spellings: &[&str]| in_order(spellings.iter().map(|s| (*s).to_owned()).collect());
    // The blank nodes, then the first of the other spellings.
    let adjacent = terms(&["<a>", "_:a", "_:b", "_", "_x", "a"]);
    assert_eq!(adjacent, ["<a>", "_:a", "_:b", "_", "_x", "a"]);
    let dict = dict_of(&adjacent, 2);
    assert_eq!(dict.prefix_range("_").unwrap(), 1..5);
    assert_eq!(dict.prefix_range("_:").unwrap(), 1..3);
    assert_eq!(dict.prefix_range("_x").unwrap(), 4..5);
    // Either alone.
    assert_eq!(
        dict_of(&terms(&["<a>", "_:a", "a"]), 2)
            .prefix_range("_")
            .unwrap(),
        1..2
    );
    assert_eq!(
        dict_of(&terms(&["<a>", "Z", "_x", "a"]), 2)
            .prefix_range("_")
            .unwrap(),
        2..3
    );
    assert_eq!(
        dict_of(&terms(&["<a>", "a"]), 2).prefix_range("_").unwrap(),
        1..1
    );
    // `Z` sorts between the blank nodes and `_x`: not one range.
    let apart = terms(&["_:a", "Z", "_x"]);
    assert_eq!(apart, ["_:a", "Z", "_x"]);
    let error = dict_of(&apart, 2).prefix_range("_").unwrap_err();
    assert!(matches!(error, VortexRdfError::InvalidInput(_)), "{error}");
    assert!(error.to_string().contains("not one code range"), "{error}");
}

/// A lookup reads terms of its own section's part only: a term of a section
/// the dictionary lacks, or of a part it lacks, reads none.
#[test]
fn a_lookup_reads_only_its_sections_part() {
    let terms = in_order(generated_terms(1_500, 5));
    let dict = dict_of(&terms, usize::MAX);
    let mut rec = Recorder::start();
    for absent in [
        "\"w1\"@es",
        "\"1\"^^<http://www.w3.org/2001/XMLSchema#long>",
        "foreign",
        "\"unterminated",
        // The integers hold no tail.
        "\"one\"^^<http://www.w3.org/2001/XMLSchema#integer>",
    ] {
        assert_eq!(dict.encode_exact(absent), None, "{absent:?}");
        dict.lower_bound(absent);
        assert_eq!(rec.take_count(&Event::TermDecompressed), 0, "{absent:?}");
    }
    // A blank node is searched among the blank nodes: a bisection of their
    // few terms, not of the dictionary's.
    let blanks = terms.iter().filter(|term| term.starts_with('_')).count();
    assert!(blanks < 400, "{blanks} blank nodes");
    let most = blanks.ilog2() as usize + 2;
    for term in terms.iter().filter(|term| term.starts_with('_')) {
        assert!(dict.encode_exact(term).is_some());
        let read = rec.take_count(&Event::TermDecompressed);
        assert!(read <= most, "{term:?}: {read} of {most}");
    }
}

/// A needle with a value is searched by it: its section's column gives the
/// run of the terms of that value with no term read, and only terms of that
/// run are decompressed, to tell their spellings apart. A value no term has
/// reads none, a value one term has reads that term at most, and a value
/// several spellings share reads a bisection of them at most; a batch reads
/// no more than its lookups one at a time. Alike from any first code.
#[test]
fn a_valued_needle_decompresses_only_terms_of_its_value() {
    let integer =
        |lexical: &str| format!("\"{lexical}\"^^<http://www.w3.org/2001/XMLSchema#integer>");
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
    for base in [0, 1 << 33] {
        let _base = (base > 0).then(|| CodeBase::set(base));
        // Windows of 4,096 terms cut the integers in three.
        let dict = dict_of(&terms, 4_096);
        let code_of = |rank: usize| base + rank as TermCode;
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
            assert_eq!(dict.encode_exact(term), Some(code_of(rank)), "{term}");
            let read = decompressed();
            assert!(read <= most, "encode {term}: {read}");
            assert_eq!(dict.lower_bound(term), code_of(rank), "{term}");
            let read = decompressed();
            assert!(read <= most, "lower_bound {term}: {read}");
            most_read += most;
        }
        assert_eq!(integers.len(), 8_192 + 7);

        // A value no term has: where it would stand, with no term read.
        for odd in ["1", "4001", "16383", "-5", "20000", "+00077"] {
            let absent = integer(odd);
            assert_eq!(dict.encode_exact(&absent), None, "{absent}");
            assert_eq!(
                dict.lower_bound(&absent),
                code_of(rank_of(&terms, &absent)),
                "{absent}"
            );
            assert_eq!(decompressed(), 0, "{absent}");
        }
        // A spelling no term has of a value one has: that value's term alone.
        let respelled = integer("02");
        assert_eq!(dict.encode_exact(&respelled), None);
        assert_eq!(
            dict.lower_bound(&respelled),
            code_of(rank_of(&terms, &respelled))
        );
        assert!(decompressed() <= 2, "two lookups of a value of one term");

        let codes = dict.encode_many(&integers).unwrap();
        let ranks = (0..terms.len()).filter(|&rank| TermKey::of(&terms[rank]).value().is_some());
        let want: Vec<Option<TermCode>> = ranks.map(|rank| Some(code_of(rank))).collect();
        assert_eq!(codes, want);
        let read = decompressed();
        assert!(read <= most_read, "a batch read {read} terms");
    }
}
