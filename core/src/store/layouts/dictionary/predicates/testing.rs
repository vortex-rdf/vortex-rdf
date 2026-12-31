//! Predicates and spellings for the tests of the predicates and of what a
//! dictionary decides with them.

use super::temporal::tests::{answers_without_a_moment, lexicals};
use super::{CaseMap, TermPredicate, TextOptions};
use crate::common::vocab::{RDF_LANG_STRING, XSD, XSD_STRING};
use crate::store::layouts::dictionary::order::testing::{generated_terms, mixed_terms};

pub(crate) const USD: &str = "http://example.org/USD";

pub(crate) fn xsd(local: &str) -> String {
    format!("{XSD}{local}")
}

pub(crate) fn p(kind: &str, arg: &str) -> TermPredicate {
    TermPredicate::parse(kind, arg).expect("valid predicate")
}

pub(crate) fn text(kind: &str, arg: &str, as_str: bool, case: Option<CaseMap>) -> TermPredicate {
    let options = TextOptions {
        as_str,
        case,
        ..TextOptions::default()
    };
    TermPredicate::parse_with(kind, arg, &options).expect("valid predicate")
}

pub(crate) fn all<const N: usize>(members: [TermPredicate; N]) -> TermPredicate {
    TermPredicate::All(members.into())
}

/// Numeric constants of every type of the model: exact ones, ones a
/// comparison promotes or rounds, one no double holds exactly and one past
/// the range the model decides.
pub(crate) fn constants() -> Vec<String> {
    let typed = |lexical: &str, local: &str| format!("\"{lexical}\"^^<{XSD}{local}>");
    vec![
        "5".to_owned(),
        "-1".to_owned(),
        "0".to_owned(),
        "4.5".to_owned(),
        "0.1".to_owned(),
        "1e3".to_owned(),
        "-0.0e0".to_owned(),
        "9007199254740992".to_owned(),
        "9007199254740993".to_owned(),
        "-9007199254740993".to_owned(),
        "99999999999999999999".to_owned(),
        "1.0000000000000001".to_owned(),
        "8.53362226486206".to_owned(),
        typed("0.1", "float"),
        typed("8.533622", "float"),
        typed("16777216", "float"),
        typed("1.5", "double"),
        typed("9007199254740992", "double"),
        typed("1e300", "double"),
    ]
}

/// Constants of the temporal kinds, each by the kinds' prefix and its
/// lexical form: with a timezone, without one, out of the columns' range and,
/// for a dateTime, between two microseconds.
pub(crate) fn temporal_constants() -> Vec<(&'static str, String)> {
    [
        ("date", "2008-06-20Z"),
        ("date", "2008-06-20+14:00"),
        ("date", "2008-06-20"),
        ("date", "2000-03-01"),
        ("date", "5881580-07-12"),
        ("datetime", "2008-06-20T00:00:00Z"),
        ("datetime", "1969-12-31T23:59:59.999999Z"),
        ("datetime", "2008-06-20T24:00:00"),
        ("datetime", "1970-01-01T00:00:00"),
        ("datetime", "294248-01-01T00:00:00Z"),
        ("datetime", "2008-06-20T00:00:00.1234567Z"),
        ("datetime", "2008-06-20T00:00:00.0000001"),
    ]
    .map(|(ty, lexical)| (ty, lexical.to_owned()))
    .into()
}

/// Every comparison with one of the [`temporal_constants`].
pub(crate) fn temporal_comparisons() -> Vec<TermPredicate> {
    temporal_constants()
        .into_iter()
        .flat_map(|(ty, constant)| {
            ["lt", "le", "gt", "ge", "eq", "ne"].map(|op| p(&format!("{ty}_{op}"), &constant))
        })
        .collect()
}

/// Predicates of every kind, and conjunctions whose members a section, a
/// value and a text decide.
pub(crate) fn predicates() -> Vec<TermPredicate> {
    let mut predicates = vec![
        p("is_literal", ""),
        p("is_iri", ""),
        p("is_blank", ""),
        p("datatype", &xsd("integer")),
        p("datatype", &xsd("decimal")),
        p("datatype", &xsd("boolean")),
        p("datatype", &xsd("date")),
        p("datatype", XSD_STRING),
        p("datatype", RDF_LANG_STRING),
        p("datatype", USD),
        p("datatype", "nope"),
        p("lang", ""),
        p("lang", "en"),
        p("lang", "EN"),
        p("lang", "en-GB"),
        p("lang_matches", "*"),
        p("lang_matches", "en"),
        p("lang_matches", "EN"),
        p("lang_matches", "en-gb"),
        p("lang_matches", "fr"),
        p("lang_matches", "\u{e9}"),
    ];
    for constant in constants() {
        for op in ["num_lt", "num_le", "num_gt", "num_ge", "num_eq", "num_ne"] {
            predicates.push(p(op, &constant));
        }
    }
    predicates.extend(temporal_comparisons());
    for (kind, arg) in [
        ("str_prefix", "a"),
        ("str_prefix", ""),
        ("str_prefix", "http://example.org/"),
        ("contains", "\"a\""),
        ("contains", "\"1\""),
        ("contains", "\"a\"@en"),
        ("strstarts", "\"w\""),
        ("strends", "\"5\""),
        ("strends", "<http://x>"),
        ("regex", "^[0-9]+$"),
        ("regex", "(?=a)"),
    ] {
        for (as_str, case) in [
            (false, None),
            (true, None),
            (false, Some(CaseMap::Lower)),
            (true, Some(CaseMap::Upper)),
        ] {
            predicates.push(text(kind, arg, as_str, case));
        }
    }
    predicates.extend([
        all([]),
        all([p("num_gt", "0"), p("num_lt", "10")]),
        all([p("num_ge", "4.5"), p("num_le", "1e3")]),
        all([p("is_literal", ""), p("num_ne", "5")]),
        all([p("datatype", &xsd("integer")), p("num_gt", "0.1")]),
        all([p("datatype", &xsd("decimal")), p("num_gt", "1e3")]),
        all([p("is_iri", ""), p("num_lt", "5")]),
        all([
            p("date_ge", "2008-06-19-12:00"),
            p("date_lt", "2008-06-20Z"),
        ]),
        all([p("datetime_gt", "1970-01-01T00:00:00"), p("is_literal", "")]),
        all([
            p("lang_matches", "en"),
            text("contains", "\"a\"", false, None),
        ]),
        all([p("num_gt", "0"), text("regex", "^1", true, None)]),
        all([
            p("is_iri", ""),
            text("str_prefix", "http://example.org/", true, None),
        ]),
        all([all([p("num_gt", "0")]), p("is_literal", "")]),
    ]);
    predicates
}

/// Numeric literals at the edges of what a comparison decides: the widest
/// integers a double and 64 bits hold, decimals of a long fraction and of
/// 10^20, a decimal halfway between two floats, values spelled more than
/// one way, with escapes, outside their type's bounds and outside its
/// grammar.
pub(crate) fn numeric_edges() -> Vec<String> {
    let typed = |lexical: &str, local: &str| format!("\"{lexical}\"^^<{XSD}{local}>");
    let mut terms = Vec::new();
    for lexical in [
        "0",
        "-0",
        "5",
        "05",
        "+5",
        "\\u0035",
        "10",
        "-1",
        "1000",
        "16777216",
        "16777217",
        "9007199254740991",
        "9007199254740992",
        "9007199254740993",
        "-9007199254740992",
        "-9007199254740993",
        "9223372036854775807",
        "-9223372036854775808",
        "9223372036854775808",
        "99999999999999999999999999999999999999999",
        "5.0",
        "five",
        "\\q",
        "",
    ] {
        for local in ["integer", "long", "byte", "unsignedByte", "decimal"] {
            terms.push(typed(lexical, local));
        }
    }
    for lexical in [
        "0.1",
        "4.5",
        "4.50",
        "-4.5",
        ".5",
        "5.",
        "1000.000",
        "0.100000000000000005",
        "1.0000000000000001",
        "1.00000000000000001",
        "123456789012345.6",
        "1234567890123456.7",
        "8.53362226486206",
        "8.533622264862061",
        "99999999999999999999",
        "100000000000000000000",
        "99999999999999999999.999999999999999999",
        "170141183460469231731.687303715884105727",
        "0.0000000000000000001",
        "1e3",
    ] {
        terms.push(typed(lexical, "decimal"));
    }
    for lexical in [
        "0", "-0", "0.1", "1.5", "5", "5.0", "5e0", "1e3", "1E3", "8.533622", "16777216",
        "16777217", "1e38", "1e39", "1e300", "1e400", "5e-324", "INF", "-INF", "NaN", "inf", "x",
        "\\u0035",
    ] {
        for local in ["float", "double"] {
            terms.push(typed(lexical, local));
        }
    }
    terms.extend([
        format!("\"5\"^^<{XSD}\\u0069nteger>"),
        format!("\"5\"^^<{XSD}Integer>"),
        format!("\"5\"^^<{USD}>"),
        "\"5\"^^<http://example.org/a\\\\b>".to_owned(),
        "\"5\"".to_owned(),
        "\"5\"@en".to_owned(),
        format!("\"5\"^^<{XSD_STRING}>"),
        format!("\"2008-01-01\"^^<{XSD}time>"),
    ]);
    terms
}

/// Dates and dateTimes at the edges of what a comparison decides: every
/// lexical form the model's tests read, typed as either, the microseconds
/// around the constants that are between two, and the terms with no value to
/// compare.
pub(crate) fn temporal_edges() -> Vec<String> {
    let mut lexicals = lexicals();
    lexicals.extend([
        "2008-06-20T00:00:00.123456Z",
        "2008-06-20T00:00:00.123457Z",
        "2008-06-20T00:00:00",
        "2008-06-20T00:00:00.000001",
        "2008-06-21T00:00:00",
    ]);
    let mut terms: Vec<String> = lexicals
        .into_iter()
        .flat_map(|lexical| {
            ["date", "dateTime"].map(|local| format!("\"{lexical}\"^^<{XSD}{local}>"))
        })
        .collect();
    terms.extend(
        answers_without_a_moment()
            .into_iter()
            .map(|(term, ..)| term),
    );
    terms
}

/// Every spelling up to four characters over the characters that carry a
/// term's structure, which a foreign writer's dictionary may hold.
pub(crate) fn structural_spellings() -> Vec<String> {
    let alphabet = ['"', '<', '>', '_', ':', '\\', '@', '^', 'é', 'a'];
    let mut spellings = vec![String::new()];
    let mut layer = vec![String::new()];
    for _ in 0..4 {
        layer = layer
            .iter()
            .flat_map(|s| alphabet.iter().map(move |c| format!("{s}{c}")))
            .collect();
        spellings.extend(layer.iter().cloned());
    }
    spellings
}

pub(crate) fn spellings() -> Vec<String> {
    let mut spellings = mixed_terms();
    spellings.extend(generated_terms(3_000, 0x5eed));
    spellings.extend(numeric_edges());
    spellings.extend(temporal_edges());
    spellings.extend(structural_spellings());
    spellings
}
