use super::*;
use crate::common::vocab::{RDF_LANG_STRING, XSD, XSD_STRING};
use crate::store::layouts::dictionary::order::TermKey;
use crate::store::layouts::dictionary::predicates::testing::{
    USD, all, p, predicates, spellings, text, xsd,
};

/// The verdict a predicate gives a term's part of its section, and the one
/// it gives the term's value, is the one it gives the term's spelling.
#[test]
fn part_and_value_verdicts_agree_with_eval() {
    let spellings = spellings();
    let (mut by_part, mut by_value) = (0usize, 0usize);
    for predicate in predicates() {
        for spelling in &spellings {
            let key = TermKey::of(spelling);
            let want = predicate.eval(spelling);
            match predicate.part_verdict(key.class(), key.label(), key.valued()) {
                PartVerdict::All(verdict) => {
                    assert_eq!(verdict, want, "{predicate} on {spelling:?}, by its part");
                    by_part += 1;
                }
                PartVerdict::ByValue => {
                    let value = key.value().expect("a part its values decide holds values");
                    assert_eq!(
                        predicate.value_verdict(key.class(), key.label(), value),
                        Some(want),
                        "{predicate} on {spelling:?}, by its value"
                    );
                    by_value += 1;
                }
                PartVerdict::ByText => {}
            }
        }
    }
    assert!(by_part > 100_000, "{by_part} verdicts by part");
    assert!(by_value > 10_000, "{by_value} verdicts by value");
}

/// No predicate but a string kind reads a term outside a numeric section's
/// tail and the sections of dates and dateTimes: there only a numeric
/// comparison does, and here only a comparison with a constant of the
/// section's datatype.
#[test]
fn only_a_tail_and_a_text_predicate_read_terms() {
    fn reads_text(predicate: &TermPredicate) -> bool {
        match predicate {
            TermPredicate::Text(_) => true,
            TermPredicate::All(members) => members.iter().any(reads_text),
            _ => false,
        }
    }
    fn compares_numbers(predicate: &TermPredicate) -> bool {
        match predicate {
            TermPredicate::Num(..) => true,
            TermPredicate::All(members) => members.iter().any(compares_numbers),
            _ => false,
        }
    }
    fn compares_moments(predicate: &TermPredicate, datatype: &str) -> bool {
        match predicate {
            TermPredicate::Temporal(op, constant) => {
                let local = match constant.kind(*op).split_once('_') {
                    Some(("datetime", _)) => "dateTime",
                    _ => "date",
                };
                datatype == xsd(local)
            }
            TermPredicate::All(members) => members
                .iter()
                .any(|member| compares_moments(member, datatype)),
            _ => false,
        }
    }
    let spellings = spellings();
    for predicate in predicates() {
        if reads_text(&predicate) {
            continue;
        }
        for spelling in &spellings {
            let key = TermKey::of(spelling);
            let part = predicate.part_verdict(key.class(), key.label(), key.valued());
            if part == PartVerdict::ByText {
                let reads = match key.class() {
                    TermClass::Numeric => !key.valued() && compares_numbers(&predicate),
                    TermClass::Temporal | TermClass::TemporalZoned => {
                        compares_moments(&predicate, key.label())
                    }
                    _ => false,
                };
                assert!(reads, "{predicate} reads {spelling:?}");
            }
        }
    }
}

/// What each kind of predicate decides for a part of a section.
#[test]
fn parts_are_decided_as_their_class_and_label_say() {
    use PartVerdict::{All, ByText, ByValue};
    use TermClass::{
        Blank, Boolean, Datatype, DefaultGraph, Foreign, Iri, LangString, Malformed, Numeric,
        String as Str, Temporal, TemporalZoned,
    };
    use Verdict::{False, True, Unknown};
    let int = xsd("integer");
    let dec = xsd("decimal");
    let boolean = xsd("boolean");
    let date = xsd("date");
    let time = xsd("time");
    let datetime = xsd("dateTime");
    let stamp = xsd("dateTimeStamp");
    let day = "2008-06-20";
    let instant = "2008-06-20T00:00:00Z";
    let escaped = format!("{XSD}\\u0069nteger");
    let plain = |kind: &str, arg: &str| text(kind, arg, false, None);
    let as_str = |kind: &str, arg: &str| text(kind, arg, true, None);
    let cases: Vec<(TermPredicate, TermClass, &str, bool, PartVerdict)> = vec![
        (p("is_literal", ""), Str, "", true, All(True)),
        (p("is_literal", ""), Malformed, "", false, All(True)),
        (p("is_literal", ""), Iri, "", true, All(False)),
        (p("is_literal", ""), DefaultGraph, "", false, All(Unknown)),
        (p("is_iri", ""), Iri, "", true, All(True)),
        (p("is_iri", ""), Foreign, "", false, All(Unknown)),
        (p("is_blank", ""), Blank, "", true, All(True)),
        (p("is_blank", ""), Numeric, &int, false, All(False)),
        (p("datatype", &int), Numeric, &int, true, All(True)),
        (p("datatype", &int), Numeric, &int, false, All(True)),
        (p("datatype", &int), Numeric, &dec, true, All(False)),
        (p("datatype", &int), Str, "", true, All(False)),
        (p("datatype", &int), Malformed, "", false, All(Unknown)),
        (p("datatype", &int), Iri, "", true, All(False)),
        (p("datatype", &int), Datatype, &escaped, true, All(False)),
        (p("datatype", XSD_STRING), Str, "", false, All(True)),
        (
            p("datatype", XSD_STRING),
            LangString,
            "en",
            true,
            All(False),
        ),
        (
            p("datatype", RDF_LANG_STRING),
            LangString,
            "en",
            true,
            All(True),
        ),
        (p("datatype", &boolean), Boolean, &boolean, false, All(True)),
        (p("datatype", &date), Temporal, &date, false, All(True)),
        (p("datatype", USD), Datatype, USD, true, All(True)),
        (p("lang", "en"), LangString, "en", true, All(True)),
        (p("lang", "en"), LangString, "EN", true, All(False)),
        (p("lang", "en"), LangString, "en-GB", false, All(False)),
        (p("lang", "en"), Str, "", true, All(False)),
        (p("lang", ""), Str, "", true, All(True)),
        (p("lang", ""), Numeric, &int, false, All(True)),
        (p("lang", ""), LangString, "en", true, All(False)),
        (p("lang", ""), Blank, "", true, All(False)),
        (p("lang_matches", "en"), LangString, "en", true, All(True)),
        (
            p("lang_matches", "en"),
            LangString,
            "EN-gb",
            false,
            All(True),
        ),
        (p("lang_matches", "en"), LangString, "eng", true, All(False)),
        (
            p("lang_matches", "en"),
            LangString,
            "\u{e9}",
            true,
            All(Unknown),
        ),
        (
            p("lang_matches", "*"),
            LangString,
            "\u{e9}",
            true,
            All(True),
        ),
        (p("lang_matches", "*"), Str, "", true, All(False)),
        (p("lang_matches", "*"), Datatype, USD, true, All(False)),
        (p("num_lt", "5"), Numeric, &int, true, ByValue),
        (p("num_lt", "5"), Numeric, &int, false, ByText),
        (p("num_lt", "5"), Str, "", true, All(False)),
        (p("num_lt", "5"), LangString, "en", false, All(False)),
        (p("num_lt", "5"), Boolean, &boolean, true, All(False)),
        (p("num_lt", "5"), Temporal, &date, false, All(False)),
        (p("num_lt", "5"), Datatype, USD, true, All(False)),
        (p("num_lt", "5"), Datatype, &escaped, true, All(Unknown)),
        (p("num_lt", "5"), Malformed, "", false, All(Unknown)),
        (p("num_lt", "5"), Iri, "", true, All(False)),
        (p("num_eq", "5"), Blank, "", true, All(False)),
        (p("num_ne", "5"), Iri, "", true, All(True)),
        (p("num_ne", "5"), Blank, "", true, All(True)),
        (p("num_ne", "5"), Str, "", true, All(Unknown)),
        (p("num_ne", "5"), Datatype, USD, false, All(Unknown)),
        (p("num_ne", "5"), Numeric, &dec, true, ByValue),
        (
            p("num_lt", "99999999999999999999"),
            Numeric,
            &int,
            true,
            All(Unknown),
        ),
        (
            p("num_lt", "99999999999999999999"),
            Numeric,
            &int,
            false,
            ByText,
        ),
        (p("date_lt", day), Temporal, &date, false, ByText),
        (p("date_ne", day), Temporal, &date, false, ByText),
        (p("date_lt", day), Temporal, &datetime, false, All(False)),
        (p("date_ne", day), Temporal, &datetime, false, All(Unknown)),
        (p("date_lt", day), Datatype, &stamp, false, All(False)),
        (
            p("date_lt", day),
            TemporalZoned,
            &datetime,
            true,
            All(False),
        ),
        (p("datetime_eq", instant), Temporal, &datetime, true, ByText),
        (
            p("datetime_eq", instant),
            TemporalZoned,
            &datetime,
            true,
            ByText,
        ),
        (
            p("datetime_eq", instant),
            TemporalZoned,
            &datetime,
            false,
            ByText,
        ),
        (
            p("datetime_eq", instant),
            Temporal,
            &datetime,
            false,
            ByText,
        ),
        (
            p("datetime_eq", instant),
            Temporal,
            &date,
            false,
            All(False),
        ),
        (
            p("datetime_eq", instant),
            Datatype,
            &stamp,
            false,
            All(Unknown),
        ),
        (
            p("datetime_eq", instant),
            Datatype,
            &escaped,
            true,
            All(Unknown),
        ),
        (p("datetime_eq", instant), Numeric, &int, true, All(False)),
        (p("datetime_ne", instant), Str, "", true, All(Unknown)),
        (
            p("datetime_eq", instant),
            Malformed,
            "",
            false,
            All(Unknown),
        ),
        (p("datetime_eq", instant), Iri, "", true, All(False)),
        (p("datetime_ne", instant), Iri, "", true, All(True)),
        (p("date_ne", day), Blank, "", true, All(True)),
        (p("date_ne", day), Foreign, "", false, All(Unknown)),
        (plain("contains", "\"a\""), Str, "", true, ByText),
        (plain("contains", "\"a\""), Str, "", false, All(Unknown)),
        (plain("contains", "\"a\""), LangString, "en", true, ByText),
        (
            plain("contains", "\"a\""),
            LangString,
            "en",
            false,
            All(Unknown),
        ),
        (plain("contains", "\"a\""), Numeric, &int, true, All(False)),
        (plain("contains", "\"a\""), Numeric, &int, false, ByText),
        (
            plain("contains", "\"a\""),
            Boolean,
            &boolean,
            true,
            All(False),
        ),
        (plain("contains", "\"a\""), Temporal, &date, false, ByText),
        (
            plain("contains", "\"a\""),
            TemporalZoned,
            &datetime,
            true,
            All(False),
        ),
        (
            plain("contains", "\"a\""),
            TemporalZoned,
            &datetime,
            false,
            ByText,
        ),
        (plain("contains", "\"a\""), Datatype, USD, true, All(False)),
        (
            plain("contains", "\"a\""),
            Malformed,
            "",
            false,
            All(Unknown),
        ),
        (plain("contains", "\"a\""), Iri, "", true, All(False)),
        (plain("contains", "\"a\""), Blank, "", true, All(False)),
        (plain("contains", "\"a\""), Foreign, "", false, All(Unknown)),
        (as_str("contains", "\"a\""), Str, "", true, ByText),
        (as_str("contains", "\"a\""), Str, "", false, All(Unknown)),
        (
            as_str("contains", "\"a\""),
            Numeric,
            &int,
            true,
            All(Unknown),
        ),
        (
            as_str("contains", "\"a\""),
            Numeric,
            &int,
            false,
            All(Unknown),
        ),
        (
            as_str("contains", "\"a\""),
            Boolean,
            &boolean,
            false,
            All(Unknown),
        ),
        (
            as_str("contains", "\"a\""),
            Temporal,
            &date,
            false,
            All(Unknown),
        ),
        (
            as_str("contains", "\"a\""),
            TemporalZoned,
            &datetime,
            true,
            All(Unknown),
        ),
        (
            as_str("contains", "\"a\""),
            Datatype,
            &time,
            true,
            All(Unknown),
        ),
        (as_str("contains", "\"a\""), Datatype, USD, true, ByText),
        (as_str("contains", "\"a\""), Datatype, USD, false, ByText),
        (as_str("contains", "\"a\""), Iri, "", true, ByText),
        (as_str("contains", "\"a\""), Blank, "", true, All(Unknown)),
        (all([]), Str, "", true, All(True)),
        (all([]), Foreign, "", false, All(Unknown)),
        (
            all([p("num_gt", "0"), p("num_lt", "10")]),
            Numeric,
            &int,
            true,
            ByValue,
        ),
        (
            all([p("num_gt", "0"), p("num_lt", "10")]),
            Numeric,
            &int,
            false,
            ByText,
        ),
        (
            all([p("num_gt", "0"), p("num_lt", "10")]),
            Str,
            "",
            true,
            All(False),
        ),
        (
            all([p("datatype", &dec), p("num_gt", "0")]),
            Numeric,
            &int,
            true,
            All(False),
        ),
        (
            all([p("datatype", &dec), p("num_gt", "0")]),
            Numeric,
            &int,
            false,
            All(False),
        ),
        (
            all([p("is_literal", ""), p("num_ne", "5")]),
            Str,
            "",
            true,
            All(Unknown),
        ),
        (
            all([p("is_literal", ""), plain("contains", "\"a\"")]),
            Str,
            "",
            true,
            ByText,
        ),
        (
            all([p("is_iri", ""), plain("contains", "\"a\"")]),
            Str,
            "",
            true,
            All(False),
        ),
        (
            all([p("num_gt", "0"), as_str("contains", "\"1\"")]),
            Numeric,
            &int,
            true,
            ByValue,
        ),
        // A member failing a kind fails the conjunction there; members a
        // kind decides decide it; a member reading the text reads it.
        (
            all([p("is_iri", ""), p("num_lt", "5")]),
            Numeric,
            &int,
            true,
            All(False),
        ),
        (
            all([p("num_ne", "5"), p("is_iri", "")]),
            Iri,
            "",
            true,
            All(True),
        ),
        (
            all([p("num_ne", "5"), p("num_lt", "5")]),
            Iri,
            "",
            true,
            All(False),
        ),
        (
            all([p("is_iri", ""), as_str("str_prefix", "h")]),
            Iri,
            "",
            true,
            ByText,
        ),
        (
            all([p("is_blank", ""), as_str("str_prefix", "h")]),
            Blank,
            "",
            true,
            All(Unknown),
        ),
    ];
    for (predicate, class, label, valued, want) in cases {
        assert_eq!(
            predicate.part_verdict(class, label, valued),
            want,
            "{predicate} over {class:?} {label:?}, valued: {valued}"
        );
    }
}
