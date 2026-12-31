//! The dictionary handle ([`DictReader`]) under both residencies, with the
//! spelling-tolerant encoder, the range probes it carries, which answer in
//! the dictionary's order, and its decode to oxrdf terms.

use super::escaping::escaped_literal_cases;
use super::*;
use crate::store::layouts::dictionary::order::cmp_terms;
use crate::store::layouts::dictionary::order::testing::day;
use crate::store::{
    CaseMap, CodeValues, DictReader, LangRangeSections, TermClass, TermPredicate, TextOptions,
    TypeSectionMap, ValueBuffer, ValueColumn,
};
use oxrdf::{BlankNode, Literal};
use std::collections::HashSet;
use std::ops::Range;
use std::str::FromStr;

/// Quads mixing every term kind the dictionary sorts: IRIs, blank nodes,
/// plain, language-tagged and typed literals, a named graph beside the
/// default graph.
fn mixed_kind_quads() -> Vec<Quad> {
    let s = |i: usize| iri_subject(&format!("s{i:02}"));
    let g = iri("g");
    let mut quads = vec![
        Quad::new(
            s(0),
            iri("name"),
            Term::Literal(Literal::new_language_tagged_literal_unchecked(
                "hallo", "de",
            )),
            GraphName::DefaultGraph,
        ),
        Quad::new(
            s(0),
            iri("age"),
            Term::Literal(Literal::new_typed_literal("42", oxrdf::vocab::xsd::INTEGER)),
            GraphName::DefaultGraph,
        ),
        Quad::new(
            s(1),
            iri("name"),
            plain_literal("plain \"quoted\" value"),
            GraphName::NamedNode(g.clone()),
        ),
        Quad::new(
            s(1),
            iri("knows"),
            Term::BlankNode(BlankNode::new("b1").unwrap()),
            GraphName::NamedNode(g),
        ),
        Quad::new(
            NamedOrBlankNode::BlankNode(BlankNode::new("b1").unwrap()),
            iri("age"),
            Term::Literal(Literal::new_typed_literal(
                "3.5",
                oxrdf::vocab::xsd::DECIMAL,
            )),
            GraphName::DefaultGraph,
        ),
    ];
    // Dates and dateTimes, with a timezone and without, one of each datatype
    // of a form it does not allow.
    let temporal = [
        ("2008-06-19", oxrdf::vocab::xsd::DATE),
        ("2008-06-20", oxrdf::vocab::xsd::DATE),
        ("2008-06-31", oxrdf::vocab::xsd::DATE),
        ("2008-06-19-12:00", oxrdf::vocab::xsd::DATE),
        ("2008-06-20+14:00", oxrdf::vocab::xsd::DATE),
        ("2008-06-20T00:00:00", oxrdf::vocab::xsd::DATE_TIME),
        ("2008-06-20T12:30:00.5", oxrdf::vocab::xsd::DATE_TIME),
        ("yesterday", oxrdf::vocab::xsd::DATE_TIME),
        ("2008-06-20T00:00:00Z", oxrdf::vocab::xsd::DATE_TIME),
        ("2008-06-20T02:00:00+02:00", oxrdf::vocab::xsd::DATE_TIME),
    ];
    quads.extend(temporal.map(|(lexical, datatype)| {
        Quad::new(
            s(2),
            iri("when"),
            Term::Literal(Literal::new_typed_literal(lexical, datatype)),
            GraphName::DefaultGraph,
        )
    }));
    quads.extend(modular_quads(12, 3, 4));
    quads
}

/// Every term of the dictionary, in code order.
async fn all_terms(reader: &DictReader) -> Vec<String> {
    let codes: Vec<TermCode> = (0..reader.len() as TermCode).collect();
    reader
        .decode_many(&codes)
        .await
        .unwrap()
        .into_iter()
        .map(|term| term.expect("every code below len decodes"))
        .collect()
}

/// `lower_bound` by brute force over the terms, which are in the
/// dictionary's order.
fn brute_lower_bound(terms: &[String], probe: &str) -> TermCode {
    terms.partition_point(|t| cmp_terms(t, probe).is_lt()) as TermCode
}

/// `prefix_range` by brute force over the terms: the codes of the terms
/// spelled with `probe`, one run of them, and where they would stand when
/// there are none. `None` for a probe inside a literal, which names no code
/// range.
fn brute_prefix_range(terms: &[String], probe: &str) -> Option<(TermCode, TermCode)> {
    if probe.starts_with('"') && probe.len() > 1 {
        return None;
    }
    let spelled: Vec<usize> = (0..terms.len())
        .filter(|&code| terms[code].starts_with(probe))
        .collect();
    Some(match (spelled.first(), spelled.last()) {
        (Some(&first), Some(&last)) => {
            assert_eq!(last - first + 1, spelled.len(), "one run of {probe:?}");
            (first as TermCode, last as TermCode + 1)
        }
        _ => {
            let at = brute_lower_bound(terms, probe);
            (at, at)
        }
    })
}

/// The spellings every term is probed with: itself, its neighbours and the
/// kind markers.
fn probe_spellings(terms: &[String]) -> Vec<String> {
    let mut probes: Vec<String> = vec![
        String::new(),
        "\"".into(),
        "\"object".into(),
        "<".into(),
        "<http://example.org/".into(),
        "<http://example.org/s".into(),
        "<http://example.org/s0".into(),
        "<http://example.org/zz".into(),
        "_:".into(),
        "_:b".into(),
        "~".into(),
    ];
    for term in terms {
        probes.push(term.clone());
        probes.push(format!("{term} "));
        if let Some(stripped) = term.strip_suffix('>') {
            probes.push(stripped.to_owned());
        }
    }
    probes
}

/// Spelling variants `encode` tolerates, each beside the stored form it must
/// resolve to.
fn tolerated_spellings() -> Vec<(&'static str, &'static str)> {
    vec![
        ("http://example.org/s00", "<http://example.org/s00>"),
        (
            "\"object 0\"^^<http://www.w3.org/2001/XMLSchema#string>",
            "\"object 0\"",
        ),
        ("\"hallo\"@DE", "\"hallo\"@de"),
        ("\"hallo\"@de", "\"hallo\"@de"),
        ("default", ""),
        ("[]", ""),
        ("", ""),
        (
            "\"42\"^^<http://www.w3.org/2001/XMLSchema#integer>",
            "\"42\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        ),
        ("_:b1", "_:b1"),
        (
            "\"plain \\\"quoted\\\" value\"",
            "\"plain \\\"quoted\\\" value\"",
        ),
    ]
}

/// `decode_many_with` over `codes` collected by position, with how often each
/// position was visited.
async fn visited(reader: &DictReader, codes: &[TermCode]) -> (Vec<Option<String>>, Vec<usize>) {
    let mut terms = vec![None; codes.len()];
    let mut visits = vec![0usize; codes.len()];
    reader
        .decode_many_with(codes, |i, term| {
            visits[i] += 1;
            terms[i] = term.map(str::to_owned);
        })
        .await
        .unwrap();
    (terms, visits)
}

/// [`visited`] through the snapshot's synchronous visitor.
fn snapshot_visited(
    oracle: &DictSnapshot,
    codes: &[TermCode],
) -> (Vec<Option<String>>, Vec<usize>) {
    let mut terms = vec![None; codes.len()];
    let mut visits = vec![0usize; codes.len()];
    oracle.decode_many_with(codes, |i, term| {
        visits[i] += 1;
        terms[i] = term.map(str::to_owned);
    });
    (terms, visits)
}

/// The batches of codes the visitors are driven with, for a dictionary of
/// `len` terms: empty, out of range only, a mix with repeats, every code in
/// reverse, and a fixed pseudo-random batch with many repeats, a tenth out
/// of range.
fn visit_batches(len: TermCode) -> [Vec<TermCode>; 6] {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let scattered: Vec<TermCode> = (0..4 * len)
        .map(|_| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % (len + len / 10 + 1)
        })
        .collect();
    [
        Vec::new(),
        vec![len],
        vec![len + 3, len, u64::MAX],
        vec![len - 1, 0, 3, 3, len, 1, len + 7, 1, 0],
        (0..len).rev().collect(),
        scattered,
    ]
}

/// The visitor delivers every position once with the term `decode_many`
/// returns for it — any order, repeats, out-of-range codes, empty — through
/// the reader and through the snapshot's synchronous twin.
async fn assert_visitor_matches_decode_many(reader: &DictReader, oracle: &DictSnapshot, tag: &str) {
    for batch in &visit_batches(reader.len() as TermCode) {
        let want = reader.decode_many(batch).await.unwrap();
        let (terms, visits) = visited(reader, batch).await;
        assert_eq!(terms, want, "{tag}: visitor over {} codes", batch.len());
        assert!(visits.iter().all(|&n| n == 1), "{tag}: visits {visits:?}");
        let (terms, visits) = snapshot_visited(oracle, batch);
        assert_eq!(
            terms,
            want,
            "{tag}: snapshot visitor over {} codes",
            batch.len()
        );
        assert!(visits.iter().all(|&n| n == 1), "{tag}: snapshot visits");
    }
}

/// Every method of `reader` answers like the resident `DictSnapshot` of the
/// same dictionary (`oracle`), over every term and probe.
async fn assert_reader_matches_snapshot(reader: &DictReader, oracle: &DictSnapshot, tag: &str) {
    assert_eq!(reader.len(), oracle.len(), "{tag}: len");
    // A handle is empty only when it holds no term: the fixture's dictionary
    // holds some, so neither handle is (the empty store's are, in
    // `test_dictionary_empty_store_roundtrip`).
    assert_ne!(
        reader.len(),
        0,
        "{tag}: the fixture's dictionary holds terms"
    );
    assert!(!reader.is_empty(), "{tag}: is_empty");
    assert!(!oracle.is_empty(), "{tag}: snapshot is_empty");
    let terms = all_terms(reader).await;
    assert_eq!(terms.len(), oracle.len(), "{tag}: term count");
    for (code, term) in (0u64..).zip(&terms) {
        assert_eq!(
            oracle.decode(code).as_deref(),
            Some(term.as_str()),
            "{tag}: decode {code}"
        );
        assert_eq!(
            reader.decode(code).await.unwrap().as_deref(),
            Some(term.as_str()),
            "{tag}"
        );
        assert_eq!(
            reader.encode(term).await.unwrap(),
            Some(code),
            "{tag}: encode {term}"
        );
        assert_eq!(
            oracle.encode(term).unwrap(),
            Some(code),
            "{tag}: oracle encode {term}"
        );
    }
    // Out-of-range codes decode to `None`, singly and inside a batch of any
    // order with repeats.
    let len = reader.len() as TermCode;
    assert_eq!(reader.decode(len).await.unwrap(), None, "{tag}");
    let batch: Vec<TermCode> = [len, 3, 0, 3, len - 1, len + 7, 1, 1, 0]
        .into_iter()
        .filter(|&c| c == len || c == len + 7 || c < len)
        .collect();
    let want: Vec<Option<String>> = batch.iter().map(|&c| oracle.decode(c)).collect();
    assert_eq!(
        reader.decode_many(&batch).await.unwrap(),
        want,
        "{tag}: decode_many"
    );
    assert_eq!(
        oracle.decode_many(&batch),
        want,
        "{tag}: snapshot decode_many"
    );

    assert_visitor_matches_decode_many(reader, oracle, tag).await;

    // Range probes: lower bounds and prefix ranges against brute force. A
    // prefix inside a literal is refused.
    let probes = probe_spellings(&terms);
    let mut refused = 0;
    for probe in &probes {
        let want = brute_lower_bound(&terms, probe);
        assert_eq!(
            reader.lower_bound(probe).await.unwrap(),
            want,
            "{tag}: lower_bound {probe:?}"
        );
        assert_eq!(
            oracle.lower_bound(probe),
            want,
            "{tag}: snapshot lower_bound {probe:?}"
        );
        let Some(range) = brute_prefix_range(&terms, probe) else {
            for error in [
                reader.prefix_range(probe).await.unwrap_err(),
                oracle.prefix_range(probe).unwrap_err(),
            ] {
                assert!(
                    matches!(error, VortexRdfError::InvalidInput(_)),
                    "{tag}: prefix_range {probe:?}: {error}"
                );
            }
            refused += 1;
            continue;
        };
        assert_eq!(
            reader.prefix_range(probe).await.unwrap(),
            range,
            "{tag}: prefix_range {probe:?}"
        );
        assert_eq!(
            oracle.prefix_range(probe).unwrap(),
            range,
            "{tag}: snapshot prefix_range {probe:?}"
        );
    }
    assert!(refused > 0 && refused < probes.len(), "{tag}: {refused}");
    // A batch encode over every term, variants and absent terms mixed in,
    // in order.
    let mut batch: Vec<String> = terms.clone();
    batch.extend(
        tolerated_spellings()
            .into_iter()
            .map(|(variant, _)| variant.to_owned()),
    );
    batch.push("http://example.org/absent".to_owned());
    batch.push("_:absent".to_owned());
    let batch_refs: Vec<&str> = batch.iter().map(String::as_str).collect();
    let want: Vec<Option<TermCode>> = batch_refs
        .iter()
        .map(|t| oracle.encode(t).unwrap())
        .collect();
    assert_eq!(
        reader.encode_many(&batch_refs).await.unwrap(),
        want,
        "{tag}: encode_many"
    );
    assert_eq!(
        oracle.encode_many(&batch_refs).unwrap(),
        want,
        "{tag}: snapshot encode_many"
    );
    assert!(
        reader
            .encode_many(&["<ok>", "\"unterminated"])
            .await
            .is_err(),
        "{tag}"
    );

    // Tolerated spellings resolve to the stored form's code.
    for (variant, stored) in tolerated_spellings() {
        let want = oracle.encode(stored).unwrap();
        assert_eq!(
            reader.encode(variant).await.unwrap(),
            want,
            "{tag}: tolerant {variant:?}"
        );
        assert_eq!(
            oracle.encode(variant).unwrap(),
            want,
            "{tag}: snapshot tolerant {variant:?}"
        );
    }
    for malformed in ["\"unterminated", "<no closing", "\"x\"^^", "\"x\"@"] {
        assert!(
            reader.encode(malformed).await.is_err(),
            "{tag}: {malformed:?} must be an error"
        );
        assert!(
            oracle.encode(malformed).is_err(),
            "{tag}: snapshot {malformed:?}"
        );
    }

    assert_eq!(
        reader.kind_ranges().await.unwrap(),
        oracle.kind_ranges(),
        "{tag}: kind_ranges"
    );
    for (kind, arg) in [
        ("is_literal", ""),
        ("is_iri", ""),
        ("is_blank", ""),
        ("datatype", "http://www.w3.org/2001/XMLSchema#string"),
        (
            "datatype",
            "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString",
        ),
        ("lang", "de"),
        ("lang_matches", "DE"),
        ("str_prefix", "object"),
        ("str_prefix", "http://example.org/s0"),
        ("num_lt", "10"),
        ("num_ne", "42"),
    ] {
        let predicate = TermPredicate::parse(kind, arg).unwrap();
        let all: Vec<TermCode> = (0..oracle.len() as TermCode).collect();
        let every_third: Vec<TermCode> = all.iter().copied().step_by(3).collect();
        for codes in [&all, &every_third] {
            assert_eq!(
                reader.filter_codes(&predicate, codes).await.unwrap(),
                oracle.filter_codes(&predicate, codes).unwrap(),
                "{tag}: filter_codes {kind} {arg:?}"
            );
        }
    }

    // The string kinds read a term's text as `string()` or as `STR()`, with
    // and without a case wrapper: the file-backed reader reads the windows
    // holding the candidates and answers as the resident snapshot does.
    for (kind, arg) in [
        ("str_prefix", "http://example.org/s0"),
        ("str_prefix", "object"),
        ("contains", "\"object\""),
        ("contains", "\"o\"@de"),
        ("strstarts", "\"hallo\"@de"),
        ("strends", "\"3\""),
        ("strends", "<http://example.org/s00>"),
        ("regex", "^o"),
        ("regex", "3$"),
        ("regex", r"\d"),
        ("regex", "(?=o)"),
    ] {
        for (as_str, case) in [
            (false, None),
            (true, None),
            (false, Some(CaseMap::Lower)),
            (true, Some(CaseMap::Upper)),
        ] {
            let options = TextOptions {
                as_str,
                case,
                ..TextOptions::default()
            };
            let predicate = TermPredicate::parse_with(kind, arg, &options).unwrap();
            let all: Vec<TermCode> = (0..oracle.len() as TermCode).collect();
            let every_third: Vec<TermCode> = all.iter().copied().step_by(3).collect();
            for codes in [&all, &every_third] {
                assert_eq!(
                    reader.filter_codes(&predicate, codes).await.unwrap(),
                    oracle.filter_codes(&predicate, codes).unwrap(),
                    "{tag}: filter_codes {kind} {arg:?} {options:?}"
                );
            }
        }
    }

    // A conjunction reads the candidates its members leave to their
    // spellings once, and a `STR()` prefix among its members reads the
    // IRIs: the file-backed reader answers as the resident snapshot does.
    let str_prefix = TermPredicate::parse_with(
        "str_prefix",
        "http://example.org/s0",
        &TextOptions {
            as_str: true,
            ..TextOptions::default()
        },
    )
    .unwrap();
    for predicate in [
        TermPredicate::All(vec![
            TermPredicate::parse("num_lt", "10").unwrap(),
            TermPredicate::parse("num_ne", "42").unwrap(),
        ]),
        TermPredicate::All(vec![
            str_prefix,
            TermPredicate::parse("is_iri", "").unwrap(),
        ]),
    ] {
        let all: Vec<TermCode> = (0..oracle.len() as TermCode).collect();
        let every_third: Vec<TermCode> = all.iter().copied().step_by(3).collect();
        for codes in [&all, &every_third] {
            assert_eq!(
                reader.filter_codes(&predicate, codes).await.unwrap(),
                oracle.filter_codes(&predicate, codes).unwrap(),
                "{tag}: filter_codes {predicate}"
            );
        }
    }

    // Candidates must be ascending, unique and inside the dictionary, under
    // either residency, else invalid input; none at all is two empty answers.
    let is_iri = TermPredicate::parse("is_iri", "").unwrap();
    let len = oracle.len() as TermCode;
    for codes in [vec![3u64, 1], vec![1, 1], vec![0, len], vec![len + 7]] {
        assert!(
            matches!(
                reader.filter_codes(&is_iri, &codes).await,
                Err(crate::VortexRdfError::InvalidInput(_))
            ),
            "{tag}: filter_codes over {codes:?}"
        );
        assert!(
            matches!(
                oracle.filter_codes(&is_iri, &codes),
                Err(crate::VortexRdfError::InvalidInput(_))
            ),
            "{tag}: snapshot filter_codes over {codes:?}"
        );
    }
    let (passed, undecided) = reader.filter_codes(&is_iri, &[]).await.unwrap();
    assert!(passed.is_empty() && undecided.is_empty(), "{tag}");
}

/// The predicates a caller asks for the code ranges of: by kind, datatype
/// and language, by a number or a date, by an IRI's prefix, by a term's text,
/// and conjunctions of them.
fn ranged_predicates() -> Vec<TermPredicate> {
    let parsed = |kind, arg| TermPredicate::parse(kind, arg).unwrap();
    let as_str = TextOptions {
        as_str: true,
        ..TextOptions::default()
    };
    let text = |kind, arg| TermPredicate::parse_with(kind, arg, &as_str).unwrap();
    vec![
        parsed("is_literal", ""),
        parsed("is_iri", ""),
        parsed("is_blank", ""),
        parsed("datatype", "http://www.w3.org/2001/XMLSchema#string"),
        parsed("datatype", "http://www.w3.org/2001/XMLSchema#integer"),
        parsed("lang", "de"),
        parsed("lang_matches", "*"),
        parsed("num_lt", "10"),
        parsed("num_ge", "3.5"),
        parsed("num_ne", "42"),
        TermPredicate::All(vec![parsed("num_ge", "2"), parsed("num_lt", "1e2")]),
        parsed("date_ge", "2008-06-20"),
        parsed("datetime_lt", "2008-06-20T12:30:00"),
        parsed("datetime_ne", "2008-06-20T00:00:00Z"),
        TermPredicate::All(vec![
            parsed("date_ge", "2008-06-19"),
            parsed("date_lt", "2008-06-20"),
        ]),
        // Bounds of which no date meets both, one having a timezone.
        TermPredicate::All(vec![
            parsed("date_ge", "2008-06-19"),
            parsed("date_lt", "2008-06-20Z"),
        ]),
        text("str_prefix", "http://example.org/s0"),
        TermPredicate::All(vec![
            parsed("is_iri", ""),
            text("str_prefix", "http://example.org/s0"),
        ]),
        text("contains", "\"object\""),
        parsed("contains", "\"o\""),
        TermPredicate::All(vec![
            text("str_prefix", "http://example.org/"),
            text("regex", "1$"),
        ]),
    ]
}

/// The codes of `ranges`, which ascend apart from one another inside a
/// dictionary of `len` terms.
fn codes_of(ranges: &[std::ops::Range<TermCode>], len: TermCode, tag: &str) -> Vec<TermCode> {
    let mut past = None;
    for range in ranges {
        assert!(range.start < range.end, "{tag}: an empty range");
        assert!(
            past.is_none_or(|past| past < range.start),
            "{tag}: {ranges:?} overlap, abut or descend"
        );
        past = Some(range.end);
    }
    assert!(past.is_none_or(|past| past <= len), "{tag}: {ranges:?}");
    ranges.iter().cloned().flatten().collect()
}

/// A caller that keeps the code ranges a predicate passes, and asks
/// `filter_codes` about the codes of the ranges it leaves undecided alone,
/// gets what `filter_codes` answers over every code: under either
/// residency and through the snapshot, whose ranges are the same.
#[tokio::test]
async fn test_filter_ranges_decide_as_filter_codes_does() {
    let (_dir, path) = write_store_file(
        mixed_kind_quads(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let file_backed = VortexRdfStore::from_file(&path).await.unwrap();
    let oracle = resident.dict_reader().unwrap().snapshot().unwrap();
    let len = oracle.len() as TermCode;
    let all: Vec<TermCode> = (0..len).collect();
    let (mut by_range, mut by_text) = (0, 0);
    for (tag, store) in [("resident", &resident), ("file-backed", &file_backed)] {
        let reader = store.dict_reader().unwrap();
        assert_eq!(reader.is_file_backed(), tag == "file-backed");
        for predicate in ranged_predicates() {
            let tag = format!("{tag}: {predicate}");
            let ranges = reader.filter_ranges(&predicate).await.unwrap();
            assert_eq!(ranges, oracle.filter_ranges(&predicate).unwrap(), "{tag}");
            let kept = codes_of(&ranges.passed, len, &tag);
            let asked = codes_of(&ranges.undecided, len, &tag);
            assert!(kept.iter().all(|code| !asked.contains(code)), "{tag}");
            let (also_passed, undecided) = reader.filter_codes(&predicate, &asked).await.unwrap();
            let mut passed = kept.clone();
            passed.extend(also_passed.iter().copied());
            passed.sort_unstable();
            let (want_passed, want_undecided) = oracle.filter_codes(&predicate, &all).unwrap();
            assert_eq!(passed, want_passed.as_slice(), "{tag}: passed");
            assert_eq!(undecided, want_undecided, "{tag}: undecided");
            by_range += kept.len();
            by_text += asked.len();
        }
    }
    // The fixture's predicates pass codes by their ranges, and leave some
    // to their terms.
    assert!(by_range > 100 && by_text > 100, "{by_range} {by_text}");
}

/// 240 quads whose objects are numbers of three datatypes and plain
/// strings, 60 of each: quad `i` holds `i / 4` as an integer, `i / 4 + 0.5`
/// as a decimal, `i / 4 + 0.25` as a double, or the string `v{i}`, under
/// predicate `i % 3` and subject `i % 12`.
fn valued_object_quads() -> Vec<Quad> {
    let typed =
        |value: String, datatype| Term::Literal(Literal::new_typed_literal(value, datatype));
    (0..240)
        .map(|i| {
            let n = i / 4;
            let object = match i % 4 {
                0 => typed(n.to_string(), oxrdf::vocab::xsd::INTEGER),
                1 => typed(format!("{n}.5"), oxrdf::vocab::xsd::DECIMAL),
                2 => typed(format!("{n}.25E0"), oxrdf::vocab::xsd::DOUBLE),
                _ => plain_literal(&format!("v{i:03}")),
            };
            Quad::new(
                iri_subject(&format!("s{:02}", i % 12)),
                iri(&format!("p{}", i % 3)),
                object,
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// An engine's filter on a slot, read as one keep: the code ranges each of
/// `predicates` passes, beside the codes `filter_codes` passes of those it
/// leaves undecided, kept together ([`Keep::ranges`]). Over a store of
/// `quads`, whose predicates are [`valued_object_quads`]', the kept rows are
/// checked to be those whose object the predicate holds for, term by term, in
/// the view's order and a probe's, under either residency. Returns, for each
/// keep, how many ranges it holds (0 for a set of codes) and how many rows it
/// kept.
async fn passed_ranges_keep(quads: Vec<Quad>, predicates: &[TermPredicate]) -> Vec<(usize, usize)> {
    use crate::store::layouts::dictionary::predicates::Verdict;
    use crate::{CodePattern, Keep, Probe, QuadColumn};

    let (_dir, path) = write_store_file(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let file_backed = VortexRdfStore::from_file(&path).await.unwrap();
    let mut keeps = Vec::new();
    for (tag, store) in [("resident", &resident), ("file-backed", &file_backed)] {
        let reader = store.dict_reader().unwrap();
        let terms = all_terms(&reader).await;
        let every = store.match_pattern(None, None, None, None).await.unwrap();
        let rows = row_list(&every).await;
        let p1 = reader
            .encode("<http://example.org/p1>")
            .await
            .unwrap()
            .unwrap();
        let pattern = CodePattern::new(None, Some(p1), None, None);
        let of_p1 = probe_rows(store, &Probe::from(pattern)).await;
        assert_eq!(of_p1.len(), 80, "{tag}: the predicate's rows");
        for predicate in predicates {
            let tag = format!("{tag}: {predicate}");
            let ranges = reader.filter_ranges(predicate).await.unwrap();
            let asked: Vec<TermCode> = ranges.undecided.iter().cloned().flatten().collect();
            let (also_passed, _) = reader.filter_codes(predicate, &asked).await.unwrap();
            let singles = also_passed.iter().map(|&code| code..code + 1);
            let keep = Keep::ranges(ranges.passed.iter().cloned().chain(singles));
            let held = match &keep {
                Keep::Ranges(held) => held.iter().len(),
                Keep::Range(..) => 1,
                Keep::Set(_) => 0,
            };
            let holds =
                |row: &&[TermCode; 4]| predicate.eval(&terms[row[2] as usize]) == Verdict::True;
            let want: Vec<_> = rows.iter().filter(holds).copied().collect();
            assert!(!want.is_empty() && want.len() < rows.len(), "{tag}");
            keeps.push((held, want.len()));
            let kept = every.keep(QuadColumn::O, &keep).await.unwrap();
            assert_eq!(row_list(&kept).await, want, "{tag}: the view's rows");
            assert_eq!(kept.size().await.unwrap(), want.len(), "{tag}: size");
            let want: Vec<_> = of_p1.iter().filter(holds).copied().collect();
            let probe = Probe::from(pattern).keep(QuadColumn::O, keep);
            assert_eq!(probe_rows(store, &probe).await, want, "{tag}: the probe");
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                want.len(),
                "{tag}: the probe's count"
            );
        }
    }
    keeps
}

/// The rows an engine keeps by a predicate's passed ranges are those whose
/// term it holds for; a comparison passes a range of each datatype's numbers,
/// so its keep holds several.
#[tokio::test]
async fn test_passed_ranges_keep_the_rows_their_terms_pass() {
    let parsed = |kind, arg| TermPredicate::parse(kind, arg).unwrap();
    let predicates = [
        parsed("num_ge", "20"),
        parsed("num_lt", "30.5"),
        parsed("num_ne", "21"),
        TermPredicate::All(vec![parsed("num_ge", "10"), parsed("num_lt", "4e1")]),
        parsed("datatype", "http://www.w3.org/2001/XMLSchema#decimal"),
        parsed("datatype", "http://www.w3.org/2001/XMLSchema#string"),
        parsed("contains", "\"v1\""),
    ];
    let keeps = passed_ranges_keep(valued_object_quads(), &predicates).await;
    // The keeps of `>=`, `<` and their conjunction, a range a datatype,
    // under either residency; `!=` passes two, either side of its number.
    let several = keeps.iter().filter(|(ranges, _)| *ranges >= 3).count();
    assert_eq!(several, 6, "the keeps of three ranges or more");
}

/// 240 quads whose objects are the first 120 days of the fixtures' run, each
/// as an `xsd:date` in quad `2 * n` and as the `xsd:dateTime` it starts at in
/// the next, under the predicates and subjects of [`valued_object_quads`].
fn dated_object_quads() -> Vec<Quad> {
    (0..240)
        .map(|i| {
            let day = day(i / 2);
            let object = if i % 2 == 0 {
                Literal::new_typed_literal(day, oxrdf::vocab::xsd::DATE)
            } else {
                Literal::new_typed_literal(format!("{day}T00:00:00"), oxrdf::vocab::xsd::DATE_TIME)
            };
            Quad::new(
                iri_subject(&format!("s{:02}", i % 12)),
                iri(&format!("p{}", i % 3)),
                Term::Literal(object),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// A window of dates keeps the rows of its days by one code range, and no
/// row of a dateTime in it.
#[tokio::test]
async fn test_a_date_windows_ranges_keep_its_rows() {
    assert_eq!([day(40), day(80)], ["2000-02-13", "2000-03-25"]);
    let window = TermPredicate::All(vec![
        TermPredicate::parse("date_ge", "2000-02-13").unwrap(),
        TermPredicate::parse("date_lt", "2000-03-25").unwrap(),
    ]);
    let keeps = passed_ranges_keep(dated_object_quads(), &[window]).await;
    assert_eq!(keeps, [(1, 40); 2], "one range of 40 rows, each residency");
}

/// A resident reader is the snapshot behind an async surface: every method
/// agrees with the snapshot's, and the snapshot is reachable from it.
#[tokio::test]
async fn test_dict_reader_resident_matches_snapshot() {
    let store = streamed_store(mixed_kind_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let reader = store.dict_reader().expect("a Dictionary layout");
    assert!(!reader.is_file_backed());
    let snapshot = reader
        .snapshot()
        .expect("resident readers carry a snapshot");
    assert_eq!(snapshot.len(), reader.len());
    assert_reader_matches_snapshot(&reader, &snapshot, "resident").await;
}

/// The handle is gated on the layout: never on a string layout, always on
/// the Dictionary layout.
#[tokio::test]
async fn test_dict_reader_gates_on_layout() {
    for layout in [LayoutStrategy::Default, LayoutStrategy::TypedObject] {
        let strings = streamed_store(mixed_kind_quads(), layout, vec![]).await;
        assert!(
            strings.dict_reader().is_none(),
            "{layout:?}: string layouts have no dictionary"
        );
    }
    let store = streamed_store(mixed_kind_quads(), LayoutStrategy::Dictionary, vec![]).await;
    assert!(
        store.dict_reader().is_some(),
        "the Dictionary layout's handle"
    );
}

/// The kind ranges partition the codes in the dictionary's order — default
/// graph, literals, IRIs, blank nodes — and every term lands in its kind's
/// range.
#[tokio::test]
async fn test_kind_ranges_partition_codes() {
    let store = streamed_store(mixed_kind_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let reader = store.dict_reader().unwrap();
    let terms = all_terms(&reader).await;
    let kinds = reader.kind_ranges().await.unwrap();
    assert_eq!(kinds.start, 0);
    assert_eq!(kinds.len as usize, terms.len());
    assert_eq!(
        kinds.default_graph,
        Some(0),
        "default-graph quads put \"\" at code 0"
    );
    assert_eq!(
        kinds.gaps().collect::<Vec<_>>(),
        vec![0],
        "only the default graph is outside a kind"
    );
    assert_eq!(kinds.literals.start, 1);
    assert_eq!(kinds.literals.end, kinds.iris.start);
    assert_eq!(kinds.iris.end, kinds.blanks.start);
    assert_eq!(kinds.blanks.end, kinds.len);
    for (code, term) in (0u64..).zip(&terms) {
        let expected = match term.as_bytes().first() {
            None => None,
            Some(b'"') => Some(&kinds.literals),
            Some(b'<') => Some(&kinds.iris),
            Some(b'_') if term.starts_with("_:") => Some(&kinds.blanks),
            other => panic!("unexpected leading byte {other:?} in {term:?}"),
        };
        match expected {
            None => assert_eq!(code, 0),
            Some(range) => assert!(
                range.contains(&code),
                "{term:?} at {code} outside {range:?}"
            ),
        }
    }
    // The kind ranges are the prefix ranges of the kind markers.
    assert_eq!(
        reader.prefix_range("\"").await.unwrap(),
        (kinds.literals.start, kinds.literals.end)
    );
    assert_eq!(
        reader.prefix_range("<").await.unwrap(),
        (kinds.iris.start, kinds.iris.end)
    );
    assert_eq!(
        reader.prefix_range("_:").await.unwrap(),
        (kinds.blanks.start, kinds.blanks.end)
    );
    assert_eq!(reader.prefix_range("").await.unwrap(), (0, kinds.len));
    // A namespace is one range: exactly the subjects.
    let (lo, hi) = reader.prefix_range("<http://example.org/s").await.unwrap();
    let subjects: Vec<&String> = terms
        .iter()
        .filter(|t| t.starts_with("<http://example.org/s"))
        .collect();
    assert_eq!((hi - lo) as usize, subjects.len());
    assert_eq!(
        &terms[lo as usize..hi as usize],
        subjects.into_iter().cloned().collect::<Vec<_>>().as_slice()
    );
}

/// A variant spelling resolves the same before and after its stored form was
/// looked up, and absent terms stay absent either way.
#[tokio::test]
async fn test_encode_variant_spellings_agree_with_the_stored_form() {
    let store = streamed_store(mixed_kind_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let snapshot = store.dict_reader().unwrap().snapshot().unwrap();
    for (variant, stored) in tolerated_spellings() {
        let first = snapshot.encode(variant).unwrap();
        let stored_code = snapshot.encode(stored).unwrap();
        let again = snapshot.encode(variant).unwrap();
        assert_eq!(first, stored_code, "{variant:?}");
        assert_eq!(again, stored_code, "{variant:?}");
        assert!(stored_code.is_some(), "{stored:?} is in the fixture");
    }
    assert_eq!(snapshot.encode("http://example.org/absent").unwrap(), None);
    assert_eq!(snapshot.encode("\"absent\"@fr").unwrap(), None);
    assert_eq!(snapshot.encode("_:absent").unwrap(), None);
}

/// A file-backed reader answers every method like the resident open of the
/// same file, and the codes a file-backed view gathers decode through it.
#[tokio::test]
async fn test_dict_reader_file_backed_matches_resident() {
    let quads = mixed_kind_quads();
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let fb = VortexRdfStore::from_file(&path).await.unwrap();
    let reader = fb
        .dict_reader()
        .expect("file-backed dictionaries get a handle");
    assert!(reader.is_file_backed());

    let oracle = resident.dict_reader().unwrap().snapshot().unwrap();
    assert!(
        reader.snapshot().is_none(),
        "the sync snapshot stays resident-only"
    );
    assert_reader_matches_snapshot(&reader, &oracle, "file-backed").await;
    // The kind ranges stay stable on re-ask, and a predicate over the
    // candidates answers the same each time (nothing is memoized).
    assert_eq!(reader.kind_ranges().await.unwrap(), oracle.kind_ranges());
    let literal = TermPredicate::parse("is_literal", "").unwrap();
    let all: Vec<TermCode> = (0..oracle.len() as TermCode).collect();
    assert_eq!(
        reader.filter_codes(&literal, &all).await.unwrap(),
        oracle.filter_codes(&literal, &all).unwrap()
    );

    // A served and a scanned view's gathered codes decode through the
    // file-backed handle to the quads the view holds.
    let p0 = iri("p0");
    let name = iri("name");
    for (tag, view) in [
        (
            "served",
            matched_view(&fb, None, Some(&p0), None, None).await,
        ),
        (
            "scanned",
            matched_view(&fb, None, Some(&name), None, None).await,
        ),
        ("whole", fb.clone()),
    ] {
        let columns = view.code_columns_gathered().await.unwrap();
        let mut got = decoded_rows(&columns, &reader).await;
        got.sort();
        let held = view.quads_vec().await.unwrap();
        assert_eq!(got, expected_rows(&held, |_| true), "{tag}");
    }
}

/// [`mixed_kind_quads`] plus objects whose stored spellings take more than
/// slicing to read: the shared escaped literals, control characters stored
/// as `\u` escapes, the empty literal (spelled `""`, where the default
/// graph's spelling is empty), a non-canonical integer and a non-ASCII IRI.
fn term_decode_quads() -> Vec<Quad> {
    let mut objects = escaped_literal_cases();
    objects.extend([
        plain_literal("controls \u{1} \u{8} \u{c} \u{7f}"),
        plain_literal(""),
        Term::Literal(Literal::new_typed_literal(
            "0042",
            oxrdf::vocab::xsd::INTEGER,
        )),
        Term::NamedNode(NamedNode::new("http://example.org/ä/中文").unwrap()),
    ]);
    let mut quads = mixed_kind_quads();
    quads.extend(objects.into_iter().enumerate().map(|(i, o)| {
        Quad::new(
            iri_subject(&format!("t{i:02}")),
            iri("p"),
            o,
            GraphName::DefaultGraph,
        )
    }));
    quads
}

/// The terms of `quad`: its subject, predicate, object and, unless it is the
/// default graph, its graph name.
fn quad_terms(quad: &Quad) -> Vec<Term> {
    let mut terms = vec![
        Term::from(quad.subject.clone()),
        Term::from(quad.predicate.clone()),
        quad.object.clone(),
    ];
    match &quad.graph_name {
        GraphName::NamedNode(node) => terms.push(Term::from(node.clone())),
        GraphName::BlankNode(node) => terms.push(Term::from(node.clone())),
        GraphName::DefaultGraph => {}
    }
    terms
}

/// `decode_terms_with` over `codes` collected by position, with how often
/// each position was visited, beside the call's result.
async fn visited_terms(
    reader: &DictReader,
    codes: &[TermCode],
) -> (crate::Result<()>, Vec<Option<Term>>, Vec<usize>) {
    let mut terms = vec![None; codes.len()];
    let mut visits = vec![0usize; codes.len()];
    let result = reader
        .decode_terms_with(codes, |i, term| {
            visits[i] += 1;
            terms[i] = term;
        })
        .await;
    (result, terms, visits)
}

/// [`visited_terms`] through the snapshot's synchronous visitor.
fn snapshot_visited_terms(
    snapshot: &DictSnapshot,
    codes: &[TermCode],
) -> (crate::Result<()>, Vec<Option<Term>>, Vec<usize>) {
    let mut terms = vec![None; codes.len()];
    let mut visits = vec![0usize; codes.len()];
    let result = snapshot.decode_terms_with(codes, |i, term| {
        visits[i] += 1;
        terms[i] = term;
    });
    (result, terms, visits)
}

/// `decode_terms_with` reads each code's spelling as the term the store was
/// built from, which is how oxrdf parses it too, for codes in any order,
/// with repeats and out-of-range codes (`None`): resident, file-backed and
/// through the snapshot, each position visited once.
#[tokio::test]
async fn test_decode_terms_with_reads_the_built_terms() {
    let quads = term_decode_quads();
    let (_dir, path) = write_store_file(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let file_backed = VortexRdfStore::from_file(&path).await.unwrap();
    let readers = [
        ("resident", resident.dict_reader().unwrap()),
        ("file-backed", file_backed.dict_reader().unwrap()),
    ];
    assert!(readers[1].1.is_file_backed());
    let snapshot = readers[0].1.snapshot().unwrap();
    let default_graph = snapshot
        .kind_ranges()
        .default_graph
        .expect("the fixture holds default-graph quads");
    let len = snapshot.len() as TermCode;

    // Every code but the default graph's reads as a term the store was built
    // from, a different one for each code.
    let built: HashSet<Term> = quads.iter().flat_map(quad_terms).collect();
    let codes: Vec<TermCode> = (0..len).filter(|&c| c != default_graph).collect();
    let (result, terms, _) = snapshot_visited_terms(&snapshot, &codes);
    result.unwrap();
    let decoded: HashSet<Term> = terms
        .into_iter()
        .map(|term| term.expect("every code below len decodes"))
        .collect();
    assert_eq!(decoded.len(), codes.len(), "one term per code");
    assert_eq!(decoded, built);

    // Any batch, through every handle, reads as oxrdf parses the spellings.
    for batch in visit_batches(len) {
        let batch: Vec<TermCode> = batch.into_iter().filter(|&c| c != default_graph).collect();
        let want: Vec<Option<Term>> = snapshot
            .decode_many(&batch)
            .into_iter()
            .map(|spelling| spelling.map(|s| Term::from_str(&s).unwrap()))
            .collect();
        for (tag, reader) in &readers {
            let (result, terms, visits) = visited_terms(reader, &batch).await;
            result.unwrap();
            assert_eq!(terms, want, "{tag}: {} codes", batch.len());
            assert!(visits.iter().all(|&n| n == 1), "{tag}: visits {visits:?}");
        }
        let (result, terms, visits) = snapshot_visited_terms(&snapshot, &batch);
        result.unwrap();
        assert_eq!(terms, want, "snapshot: {} codes", batch.len());
        assert!(
            visits.iter().all(|&n| n == 1),
            "snapshot: visits {visits:?}"
        );
    }
}

/// The default graph's code names no term: `decode_terms_with` refuses it
/// with an `InvalidInput` error and never visits its position. The visits
/// end at the first failure, so a visitor that follows the order of `codes`
/// (a resident dictionary's, the snapshot's) sees only the positions before
/// it.
#[tokio::test]
async fn test_decode_terms_with_refuses_the_default_graph() {
    let (_dir, path) =
        write_store_file(mixed_kind_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let file_backed = VortexRdfStore::from_file(&path).await.unwrap();
    let snapshot = resident.dict_reader().unwrap().snapshot().unwrap();
    let default_graph = snapshot.kind_ranges().default_graph.unwrap();
    let codes = [default_graph + 1, default_graph, default_graph + 2];
    let refused = |result: crate::Result<()>| {
        matches!(
            result,
            Err(crate::VortexRdfError::InvalidInput(message)) if message.contains("default graph")
        )
    };

    let (result, _, visits) = snapshot_visited_terms(&snapshot, &codes);
    assert!(refused(result), "snapshot");
    assert_eq!(visits, [1, 0, 0], "snapshot");
    let (result, _, visits) = visited_terms(&resident.dict_reader().unwrap(), &codes).await;
    assert!(refused(result), "resident");
    assert_eq!(visits, [1, 0, 0], "resident");
    let reader = file_backed.dict_reader().unwrap();
    assert!(reader.is_file_backed());
    let (result, _, visits) = visited_terms(&reader, &codes).await;
    assert!(refused(result), "file-backed");
    assert_eq!(
        visits[1], 0,
        "file-backed: the default graph is never visited"
    );
}

/// Subject `sNN` of the typed terms fixture has the object of code `NN`, and
/// `s26` has the blank node: a section of every class a build writes but
/// `malformed`, with valued terms and tails.
const TYPED_TERMS: &str = include_str!("fixtures/typed-terms.nt");

/// The rows of a value read: its values, and which of them are valid.
fn value_rows(read: CodeValues) -> (ValueBuffer, Vec<bool>) {
    let valid = (0..read.validity.len())
        .map(|row| read.validity.value(row))
        .collect();
    (read.values, valid)
}

/// A section as expected: its class, label, columns, codes, the end of its
/// valued part, and whether a fraction is long.
type SectionRow = (
    TermClass,
    String,
    &'static [ValueColumn],
    Range<TermCode>,
    TermCode,
    bool,
);

/// Every section of the typed terms' dictionary, field by field, and the
/// lookups over them.
fn assert_typed_sections(sections: &TypeSectionMap, tag: &str) {
    use TermClass as C;
    use ValueColumn as V;
    let xsd = |local: &str| format!("http://www.w3.org/2001/XMLSchema#{local}");
    let none = String::new;
    let tagged = str::to_owned;
    #[rustfmt::skip]
    let want: [SectionRow; 17] = [
        (C::DefaultGraph, none(), &[], 0..1, 0, false),
        (C::String, none(), &[], 1..2, 2, false),
        (C::LangString, tagged("en"), &[], 2..3, 3, false),
        (C::LangString, tagged("en-gb"), &[], 3..4, 4, false),
        (C::LangString, tagged("ko"), &[], 4..5, 5, false),
        (C::Boolean, xsd("boolean"), &[V::Boolean], 5..8, 7, false),
        (C::Numeric, xsd("decimal"), &[V::Decimal], 8..11, 11, true),
        (C::Numeric, xsd("double"), &[V::Double], 11..13, 12, false),
        (C::Numeric, xsd("float"), &[V::Float], 13..14, 14, false),
        (C::Numeric, xsd("integer"), &[V::Int], 14..20, 19, false),
        (C::Temporal, xsd("date"), &[V::Date], 20..21, 21, false),
        (C::Temporal, xsd("dateTime"), &[V::Datetime], 21..22, 22, false),
        (C::TemporalZoned, xsd("date"), &[V::Date, V::TzOffset], 22..24, 24, false),
        (C::TemporalZoned, xsd("dateTime"), &[V::Datetime, V::TzOffset], 24..25, 25, false),
        (C::Datatype, tagged("http://ex.org/USD"), &[V::Number], 25..26, 26, false),
        (C::Iri, none(), &[], 26..53, 53, false),
        (C::Blank, none(), &[], 53..54, 54, false),
    ];
    assert_eq!(sections.len(), want.len(), "{tag}: sections");
    for (index, (class, label, columns, codes, valued_end, long)) in want.into_iter().enumerate() {
        let section = sections.section(index);
        let tag = format!("{tag}: section {index}");
        assert_eq!(section.index(), index, "{tag}");
        assert_eq!(section.class(), class, "{tag}");
        assert_eq!(section.label(), label, "{tag}");
        assert_eq!(section.column(), columns.first().copied(), "{tag}");
        assert_eq!(section.columns().collect::<Vec<_>>(), columns, "{tag}");
        assert_eq!(section.columns().next(), section.column(), "{tag}");
        assert_eq!(section.codes(), codes, "{tag}");
        assert_eq!(section.valued(), codes.start..valued_end, "{tag}");
        assert_eq!(section.tail(), valued_end..codes.end, "{tag}");
        assert_eq!(section.has_long_fractions(), long, "{tag}");
    }

    assert_eq!(sections.section_of_code(18), Some(9), "{tag}");
    assert_eq!(sections.section_of_code(54), None, "{tag}");
    assert_eq!(
        sections.find(C::TemporalZoned, &xsd("date")),
        Some(12),
        "{tag}"
    );
    assert_eq!(sections.find(C::Numeric, &xsd("byte")), None, "{tag}");
    assert_eq!(sections.sections_of_class(C::Numeric), 6..10, "{tag}");
    assert!(sections.sections_of_class(C::Foreign).is_empty(), "{tag}");
    for (range, passed, undecided) in [
        ("en", Some(2..4), None),
        ("*", Some(2..5), None),
        ("en-*", None, Some(2..5)),
    ] {
        let want = LangRangeSections {
            passed: passed.into_iter().collect(),
            undecided: undecided.into_iter().collect(),
        };
        assert_eq!(sections.lang_range(range), want, "{tag}: {range}");
    }
}

/// Code ranges written as `(start, end)`, half-open.
type CodePairs = &'static [(TermCode, TermCode)];

/// `ranges` as their `(start, end)` pairs.
fn pairs(ranges: &[Range<TermCode>]) -> Vec<(TermCode, TermCode)> {
    ranges
        .iter()
        .map(|range| (range.start, range.end))
        .collect()
}

/// The code ranges of predicates over the typed terms, and the rows the
/// passed ranges of one keep.
async fn assert_typed_ranges(store: &VortexRdfStore, reader: &DictReader, tag: &str) {
    use crate::{Keep, QuadColumn};

    let parsed = |kind, arg| TermPredicate::parse(kind, arg).unwrap();
    let as_str = TextOptions {
        as_str: true,
        ..TextOptions::default()
    };
    #[rustfmt::skip]
    let want: [(TermPredicate, CodePairs, CodePairs); 6] = [
        (parsed("num_lt", "10"), &[(8, 10), (13, 16)], &[(0, 1), (12, 13), (19, 20)]),
        (
            TermPredicate::All(vec![parsed("num_ge", "2"), parsed("num_lt", "10")]),
            &[(13, 14), (15, 16)],
            &[(0, 1), (12, 13), (19, 20)],
        ),
        (parsed("date_ge", "2008-06-20"), &[(20, 21)], &[(0, 1), (22, 24)]),
        (parsed("datetime_eq", "2008-06-20T00:00:00Z"), &[(24, 25)], &[(0, 1), (21, 22)]),
        (parsed("lang_matches", "en"), &[(2, 4)], &[(0, 1)]),
        (
            TermPredicate::parse_with("strstarts", "\"http://ex.org/s\"", &as_str).unwrap(),
            &[(26, 52)],
            &[(0, 26), (53, 54)],
        ),
    ];
    for (predicate, passed, undecided) in &want {
        let ranges = reader.filter_ranges(predicate).await.unwrap();
        assert_eq!(pairs(&ranges.passed), *passed, "{tag}: {predicate}: passed");
        assert_eq!(
            pairs(&ranges.undecided),
            *undecided,
            "{tag}: {predicate}: undecided"
        );
    }

    let ranges = reader.filter_ranges(&want[0].0).await.unwrap();
    let v = NamedNode::new("http://ex.org/v").unwrap();
    let of_v = store
        .match_pattern(None, Some(&v), None, None)
        .await
        .unwrap();
    let kept = of_v
        .keep(QuadColumn::O, &Keep::ranges(ranges.passed))
        .await
        .unwrap();
    let objects: Vec<TermCode> = row_list(&kept).await.iter().map(|row| row[2]).collect();
    assert_eq!(objects, [8, 9, 13, 14, 15], "{tag}: the kept rows");
}

/// The value columns of the typed terms read by code, and the reads that are
/// refused.
async fn assert_typed_values(reader: &DictReader, tag: &str) {
    use ValueBuffer as B;
    use ValueColumn as V;

    let want = [
        (
            V::Boolean,
            5..8,
            B::Boolean(vec![false, true, false].into()),
            vec![true, true, false],
        ),
        (
            V::Int,
            14..20,
            B::Int(vec![-7, 9, 10, 10, 9007199254740993, 0].into()),
            vec![true, true, true, true, true, false],
        ),
        (
            V::Decimal,
            8..11,
            B::Decimal {
                values: vec![-50, 125, 9999999999999999999950].into(),
                precision: 22,
                scale: 2,
            },
            vec![true; 3],
        ),
        (
            V::Double,
            11..13,
            B::Double(vec![15.0, 0.0].into()),
            vec![true, false],
        ),
        (V::Float, 13..14, B::Float(vec![2.5].into()), vec![true]),
        (V::Number, 25..26, B::Number(vec![12.5].into()), vec![true]),
        (
            V::Date,
            20..25,
            B::Date(vec![14050, 0, 14049, 14050, 0].into()),
            vec![true, false, true, true, false],
        ),
        (
            V::Datetime,
            20..25,
            B::Datetime(vec![0, 1213920000000000, 0, 0, 1213920000000000].into()),
            vec![false, true, false, false, true],
        ),
        (
            V::TzOffset,
            20..25,
            B::TzOffset(vec![0, 0, -600, 840, 120].into()),
            vec![false, false, true, true, true],
        ),
    ];
    for (column, codes, values, valid) in want {
        let read = reader.values_of_range(column, codes).await.unwrap();
        assert_eq!(value_rows(read), (values, valid), "{tag}: {column:?}");
    }

    let read = reader
        .values_of_codes(V::Int, &[18, 14, 18, 19, 0])
        .await
        .unwrap();
    let values = vec![9007199254740993, -7, 9007199254740993, 0, 0];
    assert_eq!(
        value_rows(read),
        (B::Int(values.into()), vec![true, true, true, false, false]),
        "{tag}: a list"
    );

    // A decimal as two 64-bit words, the low one first.
    let read = reader.values_of_range(V::Decimal, 8..11).await.unwrap();
    let B::Decimal { values, .. } = read.values else {
        panic!("{tag}: {:?}", read.values);
    };
    let words: Vec<(i64, i64)> = values
        .iter()
        .map(|&value| (value as i64, (value >> 64) as i64))
        .collect();
    assert_eq!(
        words,
        [(-50, -1), (125, 0), (1864712049423024078, 542)],
        "{tag}: the decimals' words"
    );

    let refusal = |result: crate::Result<CodeValues>| match result {
        Err(VortexRdfError::InvalidInput(message)) => message,
        other => panic!("{tag}: {other:?}"),
    };
    let outside = "code 54 is outside the dictionary (54 terms)";
    let listed = reader.values_of_codes(V::Int, &[54]).await;
    assert_eq!(refusal(listed), outside, "{tag}");
    let past = reader.values_of_range(V::Int, 0..55).await;
    assert_eq!(refusal(past), outside, "{tag}");
    let end = 3;
    let reversed = reader.values_of_range(V::Int, 5..end).await;
    assert_eq!(
        refusal(reversed),
        "the code range 5..3 ends before it starts",
        "{tag}"
    );
    let empty = reader.values_of_range(V::Int, 54..54).await.unwrap();
    assert_eq!(
        value_rows(empty),
        (B::Int(Vec::new().into()), Vec::new()),
        "{tag}: an empty range"
    );
}

/// The typed terms' dictionary answers its sections, lookups, code ranges,
/// values and refusals as written here, in every residency; and a store with
/// no literal reads the decimal column as nulls of precision 1 and scale 0.
#[tokio::test]
async fn test_the_typed_terms_fixture_answers_as_written() {
    let quads: Vec<Quad> = oxrdfio::RdfParser::from_format(oxrdfio::RdfFormat::NTriples)
        .for_slice(TYPED_TERMS.as_bytes())
        .collect::<std::result::Result<_, _>>()
        .unwrap();
    assert_eq!(quads.len(), 26);
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![]).await;
    for (tag, store) in &stores {
        let reader = store.dict_reader().unwrap();
        assert_eq!(reader.is_file_backed(), *tag == "on file", "{tag}");
        assert_eq!(reader.len(), 54, "{tag}");
        assert_typed_sections(reader.sections(), tag);
        assert_typed_ranges(store, &reader, tag).await;
        assert_typed_values(&reader, tag).await;
    }

    let iris = [Quad::new(
        iri_subject("s"),
        iri("p"),
        Term::NamedNode(iri("o")),
        GraphName::DefaultGraph,
    )];
    let (_dir, stores) = residencies(&iris, LayoutStrategy::Dictionary, vec![]).await;
    for (tag, store) in &stores {
        let reader = store.dict_reader().unwrap();
        let len = reader.len() as TermCode;
        let read = reader
            .values_of_range(ValueColumn::Decimal, 0..len)
            .await
            .unwrap();
        let rows = len as usize;
        let values = ValueBuffer::Decimal {
            values: vec![0; rows].into(),
            precision: 1,
            scale: 0,
        };
        assert_eq!(value_rows(read), (values, vec![false; rows]), "{tag}");
    }
}
