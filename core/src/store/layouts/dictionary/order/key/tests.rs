use std::cmp::Ordering;

use super::*;
use crate::common::vocab::{RDF_LANG_STRING, XSD};

fn typed(lexical: &str, local: &str) -> String {
    format!("\"{lexical}\"^^<{XSD}{local}>")
}

fn usd(lexical: &str) -> String {
    format!("\"{lexical}\"^^<http://example.org/USD>")
}

/// `terms` sorted by the order.
fn sorted(terms: &[&str]) -> Vec<String> {
    let mut terms: Vec<String> = terms.iter().map(|t| (*t).to_owned()).collect();
    terms.sort_by(|a, b| cmp_terms(a, b));
    terms
}

/// `expected` is in the order, however it is shuffled first.
#[track_caller]
fn assert_order(expected: &[&str]) {
    let mut reversed: Vec<&str> = expected.to_vec();
    reversed.reverse();
    assert_eq!(sorted(&reversed), expected);
    for pair in expected.windows(2) {
        assert_eq!(cmp_terms(pair[0], pair[1]), Ordering::Less, "{pair:?}");
        assert_eq!(cmp_terms(pair[1], pair[0]), Ordering::Greater, "{pair:?}");
    }
}

#[test]
fn classes_come_in_code_order() {
    let int = typed("7", "integer");
    let boolean = typed("true", "boolean");
    let date = typed("2008-01-01", "date");
    let local = typed("2008-01-01T00:00:00", "dateTime");
    let zoned = typed("1999-01-01Z", "date");
    let instant = typed("1999-01-01T00:00:00Z", "dateTime");
    let price = usd("5");
    assert_order(&[
        "",
        "\"zebra\"",
        "\"apple\"@en",
        &boolean,
        &int,
        &date,
        &local,
        &zoned,
        &instant,
        &price,
        "\"no closing quote",
        "<http://example.org/a>",
        "_:b0",
        "foreign",
    ]);
}

#[test]
fn a_class_is_read_off_the_spelling() {
    for (spelling, class, label) in [
        ("", TermClass::DefaultGraph, ""),
        ("\"a\"", TermClass::String, ""),
        (
            "\"a\"^^<http://www.w3.org/2001/XMLSchema#string>",
            TermClass::String,
            "",
        ),
        ("\"a\"@en-GB", TermClass::LangString, "en-GB"),
        ("\"a\"@", TermClass::LangString, ""),
        (
            "\"true\"^^<http://www.w3.org/2001/XMLSchema#boolean>",
            TermClass::Boolean,
            "http://www.w3.org/2001/XMLSchema#boolean",
        ),
        (
            "\"1\"^^<http://www.w3.org/2001/XMLSchema#unsignedByte>",
            TermClass::Numeric,
            "http://www.w3.org/2001/XMLSchema#unsignedByte",
        ),
        (
            "\"x\"^^<http://www.w3.org/2001/XMLSchema#dateTime>",
            TermClass::Temporal,
            "http://www.w3.org/2001/XMLSchema#dateTime",
        ),
        (
            "\"2008-06-20T00:00:00\"^^<http://www.w3.org/2001/XMLSchema#dateTime>",
            TermClass::Temporal,
            "http://www.w3.org/2001/XMLSchema#dateTime",
        ),
        (
            "\"2008-06-20T00:00:00Z\"^^<http://www.w3.org/2001/XMLSchema#dateTime>",
            TermClass::TemporalZoned,
            "http://www.w3.org/2001/XMLSchema#dateTime",
        ),
        (
            "\"294248-01-01T00:00:00Z\"^^<http://www.w3.org/2001/XMLSchema#dateTime>",
            TermClass::TemporalZoned,
            "http://www.w3.org/2001/XMLSchema#dateTime",
        ),
        (
            "\"x\"^^<http://www.w3.org/2001/XMLSchema#date>",
            TermClass::Temporal,
            "http://www.w3.org/2001/XMLSchema#date",
        ),
        (
            "\"2008-06-20\"^^<http://www.w3.org/2001/XMLSchema#date>",
            TermClass::Temporal,
            "http://www.w3.org/2001/XMLSchema#date",
        ),
        (
            "\"2008-06-20Z\"^^<http://www.w3.org/2001/XMLSchema#date>",
            TermClass::TemporalZoned,
            "http://www.w3.org/2001/XMLSchema#date",
        ),
        (
            "\"x\"^^<http://www.w3.org/2001/XMLSchema#gYear>",
            TermClass::Datatype,
            "http://www.w3.org/2001/XMLSchema#gYear",
        ),
        (
            "\"a\"^^<http://www.w3.org/1999/02/22-rdf-syntax-ns#langString>",
            TermClass::Datatype,
            RDF_LANG_STRING,
        ),
        ("\"a\"^^<>", TermClass::Datatype, ""),
        ("\"a", TermClass::Malformed, ""),
        ("\"a\"^^unbracketed", TermClass::Malformed, ""),
        ("\"a\"junk", TermClass::Malformed, ""),
        ("<http://example.org/a>", TermClass::Iri, ""),
        ("<unterminated", TermClass::Iri, ""),
        ("_:b", TermClass::Blank, ""),
        ("_:", TermClass::Blank, ""),
        ("_nocolon", TermClass::Foreign, ""),
        ("_", TermClass::Foreign, ""),
        ("foreign", TermClass::Foreign, ""),
        (" ", TermClass::Foreign, ""),
    ] {
        let key = TermKey::of(spelling);
        assert_eq!(key.class(), class, "{spelling:?}");
        assert_eq!(key.label(), label, "{spelling:?}");
    }
}

#[test]
fn numbers_sort_by_value_then_spelling() {
    let nine = typed("9", "integer");
    let ten = typed("10", "integer");
    let padded = typed("010", "integer");
    let plus = typed("+10", "integer");
    let minus = typed("-3", "integer");
    assert_order(&[&minus, &nine, &plus, &padded, &ten]);
}

#[test]
fn a_tail_follows_its_section_in_spelling_order() {
    let hundred = typed("100", "integer");
    let two = typed("2", "integer");
    let words = typed("abc", "integer");
    let empty = typed("", "integer");
    let fraction = typed("1.5", "integer");
    let past_64_bits = typed("9223372036854775808", "integer");
    let largest = typed("9223372036854775807", "integer");
    assert_order(&[
        &two,
        &hundred,
        &largest,
        &empty,
        &fraction,
        &past_64_bits,
        &words,
    ]);
    for tail in [&words, &empty, &fraction, &past_64_bits] {
        assert_eq!(TermKey::of(tail).value(), None, "{tail}");
    }
    assert_eq!(
        TermKey::of(&largest).value(),
        Some(TermValue::Int(i64::MAX))
    );
}

#[test]
fn an_integer_outside_its_type_is_in_the_tail() {
    for (lexical, local, value) in [
        ("127", "byte", Some(127)),
        ("128", "byte", None),
        ("-1", "nonNegativeInteger", None),
        ("0", "positiveInteger", None),
        ("0", "nonPositiveInteger", Some(0)),
        ("18446744073709551615", "unsignedLong", None),
        ("9223372036854775807", "unsignedLong", Some(i64::MAX)),
        ("-9223372036854775808", "long", Some(i64::MIN)),
    ] {
        assert_eq!(
            TermKey::of(&typed(lexical, local)).value(),
            value.map(TermValue::Int),
            "{lexical} as {local}"
        );
    }
}

#[test]
fn each_numeric_datatype_is_a_section_in_iri_order() {
    let decimal = typed("9", "decimal");
    let double = typed("1", "double");
    let float = typed("5", "float");
    let int = typed("3", "int");
    let integer = typed("2", "integer");
    assert_order(&[&decimal, &double, &float, &int, &integer]);
}

#[test]
fn decimals_sort_exactly() {
    let small = typed("0.1", "decimal");
    let third = typed("0.333333333333333333", "decimal");
    let one_and_a_half = typed("1.5", "decimal");
    let with_zero = typed("1.50", "decimal");
    let negative = typed("-2", "decimal");
    let widest = typed("99999999999999999999.999999999999999999", "decimal");
    let past_the_column = typed("100000000000000000000", "decimal");
    let too_fine = typed("0.0000000000000000001", "decimal");
    assert_order(&[
        &negative,
        &small,
        &third,
        &one_and_a_half,
        &with_zero,
        &widest,
        &too_fine,
        &past_the_column,
    ]);
    assert_eq!(
        TermKey::of(&one_and_a_half).value(),
        Some(TermValue::Decimal(1_500_000_000_000_000_000))
    );
    assert_eq!(
        TermKey::of(&with_zero).value(),
        TermKey::of(&one_and_a_half).value()
    );
    assert_eq!(
        TermKey::of(&widest).value(),
        Some(TermValue::Decimal(10i128.pow(38) - 1))
    );
    assert_eq!(TermKey::of(&past_the_column).value(), None);
    assert_eq!(TermKey::of(&too_fine).value(), None);
}

#[test]
fn floats_sort_by_value_with_the_zeros_equal() {
    let negative = typed("-1.5", "double");
    let minus_zero = typed("-0.0", "double");
    let zero = typed("0", "double");
    let tiny = typed("1e-300", "double");
    let large = typed("1E10", "double");
    let infinite = typed("INF", "double");
    let not_a_number = typed("NaN", "double");
    let overflow = typed("1e400", "double");
    assert_order(&[
        &negative,
        &minus_zero,
        &zero,
        &tiny,
        &large,
        &overflow,
        &infinite,
        &not_a_number,
    ]);
    assert_eq!(
        TermKey::of(&minus_zero).value(),
        Some(TermValue::Double(-0.0))
    );
    assert_eq!(TermKey::of(&infinite).value(), None);
    assert_eq!(
        TermKey::of(&typed("0.1", "float")).value(),
        Some(TermValue::Float(0.1))
    );
    assert_order(&[
        &typed("-0.0", "float"),
        &typed("0.0", "float"),
        &typed("1", "float"),
    ]);
}

#[test]
fn booleans_sort_false_then_true() {
    let zero = typed("0", "boolean");
    let no = typed("false", "boolean");
    let one = typed("1", "boolean");
    let yes = typed("true", "boolean");
    let shouted = typed("TRUE", "boolean");
    let padded = typed(" true", "boolean");
    assert_order(&[&zero, &no, &one, &yes, &padded, &shouted]);
    assert_eq!(TermKey::of(&no).value(), Some(TermValue::Boolean(false)));
    assert_eq!(TermKey::of(&one).value(), Some(TermValue::Boolean(true)));
    assert_eq!(TermKey::of(&shouted).value(), None);
}

#[test]
fn another_datatype_sorts_by_the_number_its_text_spells() {
    let cheap = usd("9.5");
    let dear = usd("10");
    let exponent = usd("1e3");
    let negative = usd("-.5");
    let words = usd("free");
    let infinite = usd("INF");
    assert_order(&[&negative, &cheap, &dear, &exponent, &infinite, &words]);
    assert_eq!(TermKey::of(&cheap).value(), Some(TermValue::Number(9.5)));
    assert_eq!(TermKey::of(&words).value(), None);
    // One section per datatype, in IRI order.
    let eur = "\"1\"^^<http://example.org/EUR>";
    assert_order(&[eur, &negative]);
}

/// Dates sort by their first moments, those without a timezone first: a
/// date with one stands `day * 1440 - tz_offset` minutes from 1970, so an
/// earlier day may follow a later one, and two days that start at one
/// moment are in spelling order. Its value holds the day and the offset,
/// and its cells are one of each column. Every date is found at its code
/// and read back, in memory and in the file.
#[tokio::test]
async fn dates_stand_by_their_first_moments() {
    use crate::store::layouts::dictionary::file_backed::FileBackedDict;
    use crate::store::layouts::dictionary::order::testing::{DATE_CELLS, dates, in_order};
    use crate::store::layouts::dictionary::values::tests::dictionary_of;
    use crate::tests::{open_native_bytes, write_dict_only_store};

    let terms = dates();
    let reversed: Vec<String> = terms.iter().rev().cloned().collect();
    assert_eq!(in_order(reversed), terms);
    for (code, (term, (day, tz_offset))) in terms.iter().zip(DATE_CELLS).enumerate() {
        let key = TermKey::of(term);
        let class = if code < 4 {
            TermClass::Temporal
        } else {
            TermClass::TemporalZoned
        };
        assert_eq!(key.class(), class, "{term}");
        assert_eq!(key.valued(), day.is_some(), "{term}");
        assert_eq!(key.column(), Some(ValueColumn::Date), "{term}");
        assert_eq!(key.tz_offset(), tz_offset, "{term}");
        let value = day.map(|day| match tz_offset {
            Some(tz_offset) => TermValue::ZonedDate { day, tz_offset },
            None => TermValue::Date(day),
        });
        assert_eq!(key.value(), value, "{term}");
        let cells: Vec<TermValue> = day
            .map(TermValue::Date)
            .into_iter()
            .chain(tz_offset.map(TermValue::TzOffset))
            .collect();
        assert_eq!(key.cells().collect::<Vec<_>>(), cells, "{term}");
    }
    let order = |code: usize| TermKey::of(&terms[code]).value().unwrap().order_bits();
    for (code, first_moment) in [
        (4, 20_231_160),
        (5, 20_231_160),
        (6, 20_231_280),
        (7, 20_232_000),
    ] {
        assert_eq!(order(code), TermValue::Int(first_moment).order_bits());
    }

    let dict = dictionary_of(&terms, 2);
    let native = open_native_bytes(write_dict_only_store(&dict).await);
    let file = FileBackedDict::open(&native).await.unwrap().unwrap();
    for (code, term) in terms.iter().enumerate() {
        let code = code as u64;
        assert_eq!(dict.encode(term).unwrap(), Some(code), "{term}");
        assert_eq!(dict.decode(code).as_ref(), Some(term));
        assert_eq!(file.encode(term).await.unwrap(), Some(code), "{term}");
    }
    let codes: Vec<u64> = (0..terms.len() as u64).collect();
    let read = file.decode_many(&codes).await.unwrap();
    for (term, read) in terms.iter().zip(read) {
        assert_eq!(&*read, term);
    }
}

/// DateTimes sort by their instants, those without a timezone first, and one
/// instant spelled several ways keeps a code for each spelling, in spelling
/// order whatever their timezones. Every one is found at its code and read
/// back, in memory and in the file.
#[tokio::test]
async fn equal_instants_keep_separate_codes() {
    use crate::store::layouts::dictionary::file_backed::FileBackedDict;
    use crate::store::layouts::dictionary::order::testing::{DATETIME_CELLS, datetimes, in_order};
    use crate::store::layouts::dictionary::values::tests::dictionary_of;
    use crate::tests::{open_native_bytes, write_dict_only_store};

    let terms = datetimes();
    let reversed: Vec<String> = terms.iter().rev().cloned().collect();
    assert_eq!(in_order(reversed), terms);
    for (code, (term, (micros, tz_offset))) in terms.iter().zip(DATETIME_CELLS).enumerate() {
        let key = TermKey::of(term);
        let class = if code < 5 {
            TermClass::Temporal
        } else {
            TermClass::TemporalZoned
        };
        assert_eq!(key.class(), class, "{term}");
        assert_eq!(key.valued(), micros.is_some(), "{term}");
        assert_eq!(key.value(), micros.map(TermValue::Datetime), "{term}");
        assert_eq!(key.tz_offset(), tz_offset, "{term}");
        let cells: Vec<TermValue> = micros
            .map(TermValue::Datetime)
            .into_iter()
            .chain(tz_offset.map(TermValue::TzOffset))
            .collect();
        assert_eq!(key.cells().collect::<Vec<_>>(), cells, "{term}");
    }

    // One instant, whose offsets, 0 and -60, stand against the spellings.
    let one_instant = vec![
        typed("10000-01-01T00:00:00Z", "dateTime"),
        typed("9999-12-31T23:00:00-01:00", "dateTime"),
    ];
    assert_order(&[&one_instant[0], &one_instant[1]]);
    let [first, second] = [0, 1].map(|at| TermKey::of(&one_instant[at]));
    assert_eq!(first.value(), second.value());
    assert_eq!(
        (first.tz_offset(), second.tz_offset()),
        (Some(0), Some(-60))
    );

    for terms in [terms, one_instant] {
        let dict = dictionary_of(&terms, 2);
        let native = open_native_bytes(write_dict_only_store(&dict).await);
        let file = FileBackedDict::open(&native).await.unwrap().unwrap();
        for (code, term) in terms.iter().enumerate() {
            let code = code as u64;
            assert_eq!(dict.encode(term).unwrap(), Some(code), "{term}");
            assert_eq!(dict.decode(code).as_ref(), Some(term));
            assert_eq!(file.encode(term).await.unwrap(), Some(code), "{term}");
        }
        let codes: Vec<u64> = (0..terms.len() as u64).collect();
        let read = file.decode_many(&codes).await.unwrap();
        for (term, read) in terms.iter().zip(read) {
            assert_eq!(&*read, term);
        }
    }
}

/// A date or a dateTime has a value exactly where the columns hold its
/// moment. One they do not hold is in a tail: that of its datatype's
/// literals with a timezone for an allowed form that has one, and the other
/// for any other term.
#[test]
fn an_unheld_form_is_in_its_tail() {
    use crate::store::layouts::dictionary::predicates::testing::temporal_edges;

    // Beside each datatype, the fewest zoned forms with no value the terms
    // must hold: of dates, one before the column's first day and two past its
    // last.
    for (ty, local, fewest_zoned) in [
        (TemporalType::Date, "date", 3),
        (TemporalType::Datetime, "dateTime", 4),
    ] {
        let (mut held, mut zoned_tail, mut other_tail) = (0, 0, 0);
        for term in temporal_edges() {
            let Some(lit) = LiteralView::parse(&term) else {
                continue;
            };
            if lit.datatype.and_then(temporal_type) != Some(ty) {
                continue;
            }
            let key = TermKey::of(&term);
            let reading = lit.lexical().map(|lexical| read_temporal(ty, &lexical));
            let (value, zoned) = match reading {
                Some(Reading::Held(moment)) => {
                    let value = match moment {
                        Moment::Datetime { micros, .. } => TermValue::Datetime(micros),
                        Moment::Date {
                            day,
                            tz_offset: Some(tz_offset),
                        } => TermValue::ZonedDate { day, tz_offset },
                        Moment::Date {
                            day,
                            tz_offset: None,
                        } => TermValue::Date(day),
                    };
                    (Some(value), moment.tz_offset().is_some())
                }
                Some(Reading::Finer(moment)) => (None, moment.tz_offset().is_some()),
                Some(Reading::Unheld { zoned }) => (None, zoned),
                Some(Reading::IllTyped) | None => (None, false),
            };
            assert_eq!(key.value(), value, "{term}");
            assert_eq!(key.valued(), value.is_some(), "{term}");
            assert_eq!(key.class() == TermClass::TemporalZoned, zoned, "{term}");
            assert_eq!(key.class() == TermClass::Temporal, !zoned, "{term}");
            match (value, zoned) {
                (Some(_), _) => held += 1,
                (None, true) => zoned_tail += 1,
                (None, false) => other_tail += 1,
            }
        }
        assert!(
            held > 10 && zoned_tail >= fewest_zoned && other_tail > 10,
            "{local}: {held} held, {zoned_tail} and {other_tail} not"
        );
        let undecoded = typed("\\uD800", local);
        let key = TermKey::of(&undecoded);
        assert_eq!((key.class(), key.valued()), (TermClass::Temporal, false));
    }
}

#[test]
fn strings_sort_by_their_decoded_text() {
    // A tab is below a space, though the backslash that spells it is above.
    assert_order(&["\"a\\tb\"", "\"a b\"", "\"a!\""]);
    // The same text keeps its spellings adjacent, in spelling order.
    let typed_string = "\"a\"^^<http://www.w3.org/2001/XMLSchema#string>";
    assert_order(&["\"\"", "\"a\"", typed_string, "\"a\\u0000\"", "\"aa\""]);
    // An escape that does not decode puts the string in the tail.
    assert_order(&["\"zz\"", "\"a\\q\"", "\"b\\u12\""]);
    assert!(TermKey::of("\"zz\"").valued());
    assert!(!TermKey::of("\"a\\q\"").valued());
}

#[test]
fn language_strings_sort_by_tag_as_spelled_then_text() {
    assert_order(&[
        "\"b\"@EN",
        "\"z\"@de",
        "\"a\"@en",
        "\"b\"@en",
        "\"a\"@en-gb",
        "\"a\"@fr",
    ]);
}

#[test]
fn iris_sort_by_the_text_between_the_brackets() {
    // As spellings, `<a#b>` is below `<a>`: `#` is below `>`.
    assert_order(&["<a>", "<a#b>", "<a/b>", "<a?>", "<ab>", "<b>"]);
    assert_order(&["<a", "<a>", "<a>>"]);
}

#[test]
fn blank_nodes_and_foreign_spellings_sort_by_spelling() {
    assert_order(&["_:a", "_:a1", "_:b", "_x"]);
    assert_order(&[" ", "!", "a", "z"]);
}

#[test]
fn a_value_is_what_the_numeric_model_reads() {
    // An escaped digit decodes before the number is read.
    assert_eq!(
        TermKey::of(&typed("\\u0031\\u0032", "integer")).value(),
        Some(TermValue::Int(12))
    );
    // A datatype IRI spelled with an escape names no numeric datatype.
    let escaped_iri = "\"5\"^^<http://www.w3.org/2001/XMLSchema#inte\\u0067er>";
    let key = TermKey::of(escaped_iri);
    assert_eq!(key.class(), TermClass::Datatype);
    assert_eq!(key.value(), Some(TermValue::Number(5.0)));
}

/// A term of a key's own part of its section compares with the key as its
/// own key does, though no key is read where the term's bytes tell the
/// order: every two spellings of a mixed list and of generated terms that
/// share a class, a label and a part, an IRI closed and unclosed and one
/// whose text another starts with among them.
#[test]
fn a_term_of_a_keys_part_compares_as_its_key_does() {
    use crate::store::layouts::dictionary::order::testing::{generated_terms, mixed_terms};

    let mut terms = mixed_terms();
    terms.extend(generated_terms(400, 7));
    let part = |key: &TermKey<'_>| (key.class(), key.label().to_owned(), key.valued());
    let mut compared = 0;
    for needle in &terms {
        let key = TermKey::of(needle);
        for term in &terms {
            let other = TermKey::of(term);
            if part(&other) != part(&key) {
                continue;
            }
            assert_eq!(
                key.part_order().cmp(term.as_bytes()),
                other.cmp(&key),
                "{term:?} against {needle:?}"
            );
            compared += 1;
        }
    }
    assert!(compared > 10 * terms.len(), "{compared} pairs share a part");
}

/// A literal of a part in text order compares with a key of the part as its
/// own key does, by its whole spelling or by the bytes it starts with, which
/// tell that order or nothing: they tell it as soon as they differ from the
/// key's spelling, at a byte that is of no escape or where one text ends,
/// which is below one that goes on. Only the literals of such a part have
/// such an order.
#[test]
fn a_text_compares_by_the_bytes_it_starts_with() {
    use crate::store::layouts::dictionary::order::testing::{
        generated_terms, long_texts, mixed_terms,
    };

    // Texts of up to two of these, so that each meets each, alone and after
    // each: what sorts on either side of a quote and of a backslash, those
    // two themselves, escapes of every width, two of a width spelled apart
    // by a digit's case alone, and what is an escape only after a backslash
    // that is not one itself.
    let pieces = [
        "",
        "!",
        "#",
        "]",
        "a",
        "\\t",
        "\\\"",
        "\\\\",
        "\\u0061",
        "\\u00ea",
        "\\u00eA",
        "\\U0001f60a",
        "\\U0001f60A",
        "\u{ea}",
        "u0061",
        "u00ea",
    ];
    let mut terms = mixed_terms();
    terms.extend(generated_terms(100, 7));
    terms.extend(long_texts(40));
    for (first, second) in pieces
        .iter()
        .flat_map(|a| pieces.iter().map(move |b| (a, b)))
    {
        for suffix in ["", "@en", "^^<http://www.w3.org/2001/XMLSchema#string>"] {
            terms.push(format!("\"{first}{second}\"{suffix}"));
        }
    }
    let (mut told, mut untold) = (0, 0);
    for needle in &terms {
        let key = TermKey::of(needle);
        let texts = matches!(key.class(), TermClass::String | TermClass::LangString);
        let order = key.text_order();
        assert_eq!(order.is_some(), texts && key.valued(), "{needle:?}");
        let Some(order) = order else {
            continue;
        };
        // Where a byte is of an escape that starts before it: what comes
        // before the byte is no text once closed.
        let inside: Vec<bool> = (0..needle.len())
            .map(|at| {
                let closed = needle.get(..at).map(|before| format!("{before}\""));
                closed.is_some_and(|closed| !TermKey::of(&closed).valued())
            })
            .collect();
        for term in &terms {
            let other = TermKey::of(term);
            if !key.same_part(&other) {
                continue;
            }
            let want = other.cmp(&key);
            assert_eq!(order.cmp(term.as_bytes()), want, "{term:?}, {needle:?}");
            let differ = term.bytes().zip(needle.bytes()).position(|(a, b)| a != b);
            let tells = differ.filter(|&at| {
                let bytes = [term.as_bytes()[at], needle.as_bytes()[at]];
                !inside[at] && (bytes.contains(&b'"') || !bytes.contains(&b'\\'))
            });
            for end in 0..=term.len() {
                let start = order.cmp_start(&term.as_bytes()[..end]);
                match start {
                    Some(start) => assert_eq!(start, want, "{term:?} to {end}, {needle:?}"),
                    None => assert!(
                        tells.is_none_or(|at| end <= at),
                        "{term:?} to {end} tells nothing of {needle:?}"
                    ),
                }
                *(if start.is_some() {
                    &mut told
                } else {
                    &mut untold
                }) += 1;
            }
        }
    }
    assert!(told > 100_000 && untold > 100_000, "{told}, {untold}");
}

/// Two keys of one part of a section whose part texts differ stand as those
/// texts do, byte by byte: the texts of a part sorted by text, the
/// spellings of a tail. Values order their part with no text.
#[test]
fn the_part_text_orders_a_parts_keys_first() {
    use crate::store::layouts::dictionary::order::testing::{generated_terms, mixed_terms};

    let mut terms = mixed_terms();
    terms.extend(generated_terms(400, 7));
    let (mut told, mut by_value) = (0, 0);
    for a in &terms {
        let key = TermKey::of(a);
        if key.value().is_some() {
            assert!(key.part_text().is_empty(), "{a:?}");
            by_value += 1;
        }
        for b in &terms {
            let other = TermKey::of(b);
            if !key.same_part(&other) || key.part_text() == other.part_text() {
                continue;
            }
            assert_eq!(
                key.part_text().cmp(other.part_text()),
                key.cmp(&other),
                "{a:?} against {b:?}"
            );
            told += 1;
        }
    }
    assert!(told > 10 * terms.len(), "{told} pairs told by their texts");
    assert!(by_value > 20, "{by_value} keys of a value");
}

/// Every spelling of a mixed list against every other: the order is total,
/// antisymmetric and transitive, and equal only on the same spelling.
#[test]
fn the_order_is_total() {
    let terms: Vec<String> = [
        "",
        "\"\"",
        "\"a\"",
        "\"a\\tb\"",
        "\"a\\q\"",
        "\"a\"^^<http://www.w3.org/2001/XMLSchema#string>",
        "\"a\"@en",
        "\"a\"@EN",
        "\"b\"@en",
        "\"a\"@",
        "\"x",
        "\"a\"^^nope",
        "<a>",
        "<a#b>",
        "<",
        "<>",
        "_:a",
        "_",
        "foreign",
        "\u{1F600}",
    ]
    .into_iter()
    .map(str::to_owned)
    .chain(
        [
            ("1", "integer"),
            ("01", "integer"),
            ("-1", "integer"),
            ("x", "integer"),
            ("1", "int"),
            ("1.0", "decimal"),
            ("1", "decimal"),
            ("1.5", "float"),
            ("NaN", "float"),
            ("-0", "double"),
            ("0", "double"),
            ("true", "boolean"),
            ("1", "boolean"),
            ("maybe", "boolean"),
            ("2008-01-01", "date"),
            ("2008-01-01+14:00", "date"),
            ("2007-12-31-10:00", "date"),
            ("2007-12-31-12:00", "date"),
            ("2008-01-01T00:00:00Z", "dateTime"),
            ("2008-01-01T01:00:00+01:00", "dateTime"),
            ("2008-01-01T00:00:00.0000001Z", "dateTime"),
            ("2008-01-01T00:00:00", "dateTime"),
            ("2007-12-31T24:00:00", "dateTime"),
            ("yesterday", "dateTime"),
            ("2008", "gYear"),
        ]
        .into_iter()
        .map(|(lexical, local)| typed(lexical, local)),
    )
    .chain([usd("1"), usd("1.0"), usd("one")])
    .collect();
    for a in &terms {
        assert_eq!(cmp_terms(a, a), Ordering::Equal, "{a:?}");
        for b in &terms {
            let ab = cmp_terms(a, b);
            assert_eq!(ab.reverse(), cmp_terms(b, a), "{a:?} {b:?}");
            assert_eq!(ab == Ordering::Equal, a == b, "{a:?} {b:?}");
            for c in &terms {
                if ab == Ordering::Less && cmp_terms(b, c) == Ordering::Less {
                    assert_eq!(cmp_terms(a, c), Ordering::Less, "{a:?} {b:?} {c:?}");
                }
            }
        }
    }
}

/// A key's class has the kind of its spelling's start, a literal by its
/// quote, an IRI by its bracket and a blank node by `_:`, so the literals,
/// the IRIs and the blank nodes are one code range each; the default
/// graph's spelling and any other, a `_` with no colon among them, are of
/// no kind.
#[test]
fn a_class_has_the_kind_of_its_spellings_start() {
    for (spelling, kind) in [
        ("\"a\"", Kind::Literal),
        ("\"a\"@en", Kind::Literal),
        (
            "\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>",
            Kind::Literal,
        ),
        ("\"broken", Kind::Literal),
        ("<a>", Kind::Iri),
        ("<", Kind::Iri),
        ("_:a", Kind::Blank),
        ("_:", Kind::Blank),
        ("_", Kind::Other),
        ("_a", Kind::Other),
        ("", Kind::Other),
        ("x", Kind::Other),
    ] {
        assert_eq!(TermKey::of(spelling).class().kind(), kind, "{spelling:?}");
    }
}
