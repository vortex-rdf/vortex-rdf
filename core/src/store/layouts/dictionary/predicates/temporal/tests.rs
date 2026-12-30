use super::TemporalType::{Date, Datetime};
use super::*;
use crate::store::layouts::dictionary::predicates::testing::{USD, p, xsd};

/// The six operators, in the order the answers below are written in.
const OPS: [NumOp; 6] = [
    NumOp::Lt,
    NumOp::Le,
    NumOp::Gt,
    NumOp::Ge,
    NumOp::Eq,
    NumOp::Ne,
];

/// Lexical forms with a value, its place in the order and its timezone.
const HELD: &[(TemporalType, &str, i64, Option<i16>)] = &[
    (Datetime, "1970-01-01T00:00:00", 0, None),
    (Datetime, "1969-12-31T23:59:59.999999Z", -1, Some(0)),
    (
        Datetime,
        "2008-06-20T00:00:00Z",
        1_213_920_000_000_000,
        Some(0),
    ),
    (
        Datetime,
        "2008-06-20T02:00:00+02:00",
        1_213_920_000_000_000,
        Some(120),
    ),
    (
        Datetime,
        "2008-06-20T00:00:00-00:00",
        1_213_920_000_000_000,
        Some(0),
    ),
    (
        Datetime,
        "2008-06-20T00:00:00.1234560000Z",
        1_213_920_000_123_456,
        Some(0),
    ),
    (Datetime, "2008-06-20T24:00:00", 1_214_006_400_000_000, None),
    (
        Datetime,
        "2008-06-20T24:00:00.000",
        1_214_006_400_000_000,
        None,
    ),
    (
        Datetime,
        "0000-01-01T00:00:00",
        -62_167_219_200_000_000,
        None,
    ),
    (
        Datetime,
        "-0000-01-01T00:00:00",
        -62_167_219_200_000_000,
        None,
    ),
    (Datetime, "294247-01-10T04:00:54.775807Z", i64::MAX, Some(0)),
    (
        Datetime,
        "294247-01-10T06:00:54.775807+02:00",
        i64::MAX,
        Some(120),
    ),
    (
        Datetime,
        "-290308-12-21T19:59:05.224192Z",
        i64::MIN,
        Some(0),
    ),
    (
        Datetime,
        "2008-06-20T00:00:00-14:00",
        1_213_970_400_000_000,
        Some(-840),
    ),
    (
        Datetime,
        "2008-06-20T00:00:00+13:59",
        1_213_869_660_000_000,
        Some(839),
    ),
    (Date, "2008-06-20", 20_232_000, None),
    (Date, "2008-06-20Z", 20_232_000, Some(0)),
    (Date, "2008-06-20+14:00", 20_231_160, Some(840)),
    (Date, "2008-06-19-10:00", 20_231_160, Some(-600)),
    (Date, "2008-06-19-12:00", 20_231_280, Some(-720)),
];

/// Unzoned dates and their days from 1970-01-01.
const DAYS: &[(&str, i32)] = &[
    ("2000-03-01", 11_017),
    ("2000-02-29", 11_016),
    ("0001-01-01", -719_162),
    ("0000-01-01", -719_528),
    ("-0001-01-01", -719_893),
    ("12008-06-20", 3_666_475),
    ("5881580-07-11", i32::MAX),
    ("-5877641-06-23", i32::MIN),
];

/// DateTimes between two microseconds, by the one below.
const FINER: &[(&str, i64, Option<i16>)] = &[
    (
        "2008-06-20T00:00:00.1234567Z",
        1_213_920_000_123_456,
        Some(0),
    ),
    ("2008-06-20T00:00:00.0000001", 1_213_920_000_000_000, None),
    ("1969-12-31T23:59:59.9999999Z", -1, Some(0)),
    ("294247-01-10T04:00:54.7758079Z", i64::MAX, Some(0)),
];

/// Allowed forms out of the columns' range, and whether each has a
/// timezone.
const UNHELD: &[(TemporalType, &str, bool)] = &[
    (Datetime, "294247-01-10T04:00:54.775808Z", true),
    (Datetime, "294247-01-10T04:00:54.7758081Z", true),
    (Datetime, "294247-01-10T06:00:54.775807", false),
    (Datetime, "-290308-12-21T19:59:05.224191Z", true),
    (Date, "5881580-07-12", false),
    (Date, "-5877641-06-22", false),
    (Date, "100000000000000000000-02-29", false),
    (Date, "-5877641-06-22Z", true),
    (Date, "5881580-07-12+14:00", true),
];

/// Forms the datatype does not allow.
const ILL_TYPED: &[(TemporalType, &str)] = &[
    (Datetime, ""),
    (Datetime, "2008-06-20"),
    (Datetime, "2008-06-20T00:00"),
    (Datetime, "2008-06-20 00:00:00"),
    (Datetime, " 2008-06-20T00:00:00"),
    (Datetime, "2008-06-20T24:00:01"),
    (Datetime, "2008-06-20T24:00:00.1"),
    (Datetime, "2008-06-20T23:60:00"),
    (Datetime, "2008-06-20T23:59:60"),
    (Datetime, "2008-06-20T00:00:00."),
    (Datetime, "2008-06-20T00:00:00z"),
    (Datetime, "2008-06-20T00:00:00+14:01"),
    (Datetime, "2008-06-20T00:00:00+05:60"),
    (Datetime, "2008-06-20T00:00:00+15:00"),
    (Datetime, "2008-06-20T00:00:00+0200"),
    (Date, "2008-06-20T00:00:00"),
    (Date, "2008-6-20"),
    (Date, "2008-13-01"),
    (Date, "2008-06-31"),
    (Date, "2007-02-29"),
    (Date, "1900-02-29"),
    (Date, "02008-06-20"),
    (Date, "208-06-20"),
    (Date, "+2008-06-20"),
    (Date, "99999999999999999999-02-29"),
    (Date, "2008-06-2002:00"),
    (Date, "２００８-06-20"),
];

/// Every lexical form of the tables above.
pub(crate) fn lexicals() -> Vec<&'static str> {
    let mut lexicals: Vec<&str> = HELD.iter().map(|&(_, lexical, ..)| lexical).collect();
    lexicals.extend(DAYS.iter().map(|&(lexical, _)| lexical));
    lexicals.extend(FINER.iter().map(|&(lexical, ..)| lexical));
    lexicals.extend(UNHELD.iter().map(|&(_, lexical, _)| lexical));
    lexicals.extend(ILL_TYPED.iter().map(|&(_, lexical)| lexical));
    lexicals
}

/// Terms, and what each answers under the [`OPS`] against the dateTime
/// `2008-06-20T00:00:00Z` and against the date `2008-06-20Z`: every kind of
/// term one of the two has no value to compare with.
pub(crate) fn answers_without_a_moment() -> Vec<(String, &'static str, &'static str)> {
    let typed = |lexical: &str, local: &str| format!("\"{lexical}\"^^<{}>", xsd(local));
    const APART: &str = "FFFFFU";
    const OPEN: &str = "UUUUUU";
    const EQUAL: &str = "FTFTTF";
    const NO_LITERAL: &str = "FFFFFT";
    vec![
        (typed("5", "integer"), APART, APART),
        ("\"2008-06-20\"".to_owned(), APART, APART),
        ("\"2008-06-20\"@en".to_owned(), APART, APART),
        (typed("2008", "gYear"), APART, APART),
        (format!("\"2008-06-20\"^^<{USD}>"), APART, APART),
        // Of the other type, held or not.
        (typed("2008-06-20Z", "date"), APART, EQUAL),
        (typed("2008-06-20T00:00:00Z", "dateTime"), EQUAL, APART),
        // Allowed but not held.
        (typed("294248-01-01T00:00:00Z", "dateTime"), OPEN, APART),
        (
            typed("2008-06-20T00:00:00.1234567Z", "dateTime"),
            OPEN,
            APART,
        ),
        (typed("5881580-07-12Z", "date"), APART, OPEN),
        // Not allowed.
        (typed("yesterday", "dateTime"), APART, APART),
        (typed("yesterday", "date"), APART, APART),
        // Read apart by different readers.
        (typed("\\uD800", "dateTime"), OPEN, APART),
        (typed("\\uD800", "date"), APART, OPEN),
        (typed("2008-06-20Z", "d\\u0061te"), OPEN, OPEN),
        ("\"2008-06-20".to_owned(), OPEN, OPEN),
        ("\"2008-06-20\"^^nope".to_owned(), OPEN, OPEN),
        (typed("2008-06-20T00:00:00Z", "dateTimeStamp"), OPEN, APART),
        (typed("yesterday", "dateTimeStamp"), OPEN, APART),
        // No literal.
        ("<http://example.org/a>".to_owned(), NO_LITERAL, NO_LITERAL),
        ("_:b0".to_owned(), NO_LITERAL, NO_LITERAL),
    ]
}

/// What `term` answers under the [`OPS`] against the constant `lexical` of
/// `ty`: `T`, `F` or `U` each.
fn answers(ty: TemporalType, lexical: &str, term: &str) -> String {
    OPS.into_iter()
        .map(|op| match p(ty.kind(op), lexical).eval(term) {
            Verdict::True => 'T',
            Verdict::False => 'F',
            Verdict::Unknown => 'U',
        })
        .collect()
}

/// `lexical` as a literal of `ty`.
fn literal(ty: TemporalType, lexical: &str) -> String {
    format!("\"{lexical}\"^^<{}{}>", XSD, ty.local())
}

/// A lexical form is read as the moment it spells, exactly to the
/// microsecond, a finer one cut to the microsecond below, one out of the
/// columns' range as allowed and not held, and any other as ill-typed.
#[test]
fn a_lexical_form_is_read_as_its_moment() {
    for &(ty, lexical, order, tz_offset) in HELD {
        let Reading::Held(moment) = read_temporal(ty, lexical) else {
            panic!("{ty:?} {lexical:?} is held");
        };
        assert_eq!(moment.order(), order, "{ty:?} {lexical:?}");
        assert_eq!(moment.tz_offset(), tz_offset, "{ty:?} {lexical:?}");
    }
    for &(lexical, day) in DAYS {
        let want = Moment::Date {
            day,
            tz_offset: None,
        };
        assert_eq!(read_temporal(Date, lexical), Reading::Held(want));
    }
    for &(lexical, order, tz_offset) in FINER {
        let Reading::Finer(moment) = read_temporal(Datetime, lexical) else {
            panic!("{lexical:?} is between two microseconds");
        };
        assert_eq!(moment.order(), order, "{lexical:?}");
        assert_eq!(moment.tz_offset(), tz_offset, "{lexical:?}");
    }
    for &(ty, lexical, zoned) in UNHELD {
        let read = read_temporal(ty, lexical);
        assert_eq!(read, Reading::Unheld { zoned }, "{ty:?} {lexical:?}");
    }
    for &(ty, lexical) in ILL_TYPED {
        let read = read_temporal(ty, lexical);
        assert_eq!(read, Reading::IllTyped, "{ty:?} {lexical:?}");
    }
}

/// Every day of a span of years around a leap century, before and after
/// year 0, is one past the day before it.
#[test]
fn days_follow_one_another() {
    for (first, last) in [(-401, 5), (1895, 2105)] {
        let mut previous = None;
        for year in first..=last {
            for month in 1..=12 {
                for of_month in 1..=31 {
                    let sign = if year < 0 { "-" } else { "" };
                    let lexical = format!("{sign}{:04}-{month:02}-{of_month:02}", i32::abs(year));
                    let Reading::Held(Moment::Date { day, .. }) = read_temporal(Date, &lexical)
                    else {
                        continue;
                    };
                    assert!(previous.is_none_or(|p| p + 1 == day), "{lexical}");
                    previous = Some(day);
                }
            }
        }
    }
}

/// Two values that both have a timezone, or both none, compare as their
/// places in the order do, whatever their spellings.
#[test]
fn a_comparison_follows_the_instants() {
    let mut compared = 0;
    for &(ty, constant, constant_order, constant_tz) in HELD {
        for &(term_ty, term, order, tz) in HELD {
            if term_ty != ty || tz.is_some() != constant_tz.is_some() {
                continue;
            }
            for op in OPS {
                assert_eq!(
                    p(ty.kind(op), constant).eval(&literal(ty, term)),
                    op.apply(order.cmp(&constant_order)),
                    "{term} {op:?} {constant}"
                );
                compared += 1;
            }
        }
    }
    assert!(compared > 500, "{compared} comparisons");
    for (kind, constant, term, want) in [
        (
            "datetime_eq",
            "2008-06-20T00:00:00Z",
            literal(Datetime, "2008-06-20T02:00:00+02:00"),
            Verdict::True,
        ),
        (
            "date_lt",
            "2008-06-19-12:00",
            literal(Date, "2008-06-20+14:00"),
            Verdict::True,
        ),
        (
            "datetime_ne",
            "2008-06-20T24:00:00",
            literal(Datetime, "2008-06-21T00:00:00"),
            Verdict::False,
        ),
    ] {
        assert_eq!(p(kind, constant).eval(&term), want, "{kind} {constant}");
    }
}

/// A value with a timezone and one without are ordered by no rule that
/// engines share, however far apart they are: undecided.
#[test]
fn a_missing_timezone_leaves_a_comparison_undecided() {
    for (ty, unzoned, zoned) in [
        (Datetime, "2008-06-20T00:00:00", "1999-01-01T00:00:00Z"),
        (Date, "2008-06-20", "1999-01-01Z"),
    ] {
        assert_eq!(answers(ty, unzoned, &literal(ty, zoned)), "UUUUUU");
        assert_eq!(answers(ty, zoned, &literal(ty, unzoned)), "UUUUUU");
    }
}

/// A constant between two microseconds is one of the two to a reader that
/// keeps microseconds: a value at either is decided only where both readings
/// answer alike, and any other value always.
#[test]
fn a_constant_between_two_microseconds_leaves_its_neighbours_undecided() {
    for zone in ["Z", ""] {
        let constant = format!("2008-06-20T00:00:00.1234567{zone}");
        for (fraction, want) in [
            ("123455", "TTFFFT"),
            ("123456", "UTFUUU"),
            ("123457", "FUUTUU"),
            ("123458", "FFTTFT"),
            // Terms of a seventh digit have no value.
            ("1234567", "UUUUUU"),
            ("1234568", "UUUUUU"),
        ] {
            let term = literal(Datetime, &format!("2008-06-20T00:00:00.{fraction}{zone}"));
            assert_eq!(answers(Datetime, &constant, &term), want, "{term}");
        }
    }
    // No microsecond is above the columns' last.
    assert_eq!(
        answers(
            Datetime,
            "294247-01-10T04:00:54.7758079Z",
            &literal(Datetime, "294247-01-10T04:00:54.775807Z")
        ),
        "UTFUUU"
    );
}

/// A term the columns hold no value of the constant's type for answers by
/// what it is, and a constant out of their range leaves every value
/// undecided.
#[test]
fn a_term_with_no_moment_answers_as_stated() {
    for (term, datetime, date) in answers_without_a_moment() {
        assert_eq!(
            answers(Datetime, "2008-06-20T00:00:00Z", &term),
            datetime,
            "{term} against a dateTime"
        );
        assert_eq!(
            answers(Date, "2008-06-20Z", &term),
            date,
            "{term} against a date"
        );
    }
    for (ty, constant, held) in [
        (Datetime, "294248-01-01T00:00:00Z", "2008-06-20T00:00:00Z"),
        (Date, "5881580-07-12Z", "2008-06-20Z"),
    ] {
        assert_eq!(answers(ty, constant, &literal(ty, held)), "UUUUUU");
        assert_eq!(answers(ty, constant, &literal(ty, constant)), "UUUUUU");
        assert_eq!(answers(ty, constant, &literal(ty, "yesterday")), "FFFFFU");
    }
}

/// A constant's typed literal is read with its escapes decoded: it is the
/// predicate its bare lexical form gives, whose canonical argument parses
/// back to it.
#[test]
fn an_escaped_constant_is_its_decoded_form() {
    let escaped = p("date_ge", &literal(Date, "2008\\u002D06-20"));
    assert_eq!(escaped, p("date_ge", "2008-06-20"));
    let (kind, arg) = escaped.canonical();
    assert_eq!(arg, literal(Date, "2008-06-20"));
    assert_eq!(p(kind, &arg), escaped);
}

/// The constant `lexical` of `ty`.
fn constant(ty: TemporalType, lexical: &str) -> Temporal {
    Temporal::parse(ty, lexical).expect("an allowed form")
}

/// The values of a column stand against a constant in the order they ascend
/// in, whether the constant is one of them or between two, and at either end
/// of the column.
#[test]
fn standings_ascend_with_the_values() {
    let micros = |f: i64| [f - 2, f - 1, f, f + 1, f + 2].map(TermValue::Datetime);
    let f = 1_213_920_000_123_456;
    let last = [i64::MAX - 1, i64::MAX].map(TermValue::Datetime);
    // The first moments of one day, from the easternmost timezone on, and
    // the days beside it.
    let zoned = [(14_049, 0), (14_050, 840), (14_050, 0), (14_050, -720)]
        .map(|(day, tz_offset)| TermValue::ZonedDate { day, tz_offset });
    let days = [i32::MIN, 14_049, 14_050, i32::MAX].map(TermValue::Date);
    // Beside each constant, the verdicts of `<` and of `=` on each value.
    for (ty, lexical, values, less, equal) in [
        (
            Datetime,
            "2008-06-20T00:00:00.123456Z",
            &micros(f)[..],
            "TTFFF",
            "FFTFF",
        ),
        (
            Datetime,
            "2008-06-20T00:00:00.1234567Z",
            &micros(f)[..],
            "TTUFF",
            "FFUUF",
        ),
        (
            Datetime,
            "294247-01-10T04:00:54.7758079Z",
            &last[..],
            "TU",
            "FU",
        ),
        (Date, "2008-06-20Z", &zoned[..], "TTFF", "FFTF"),
        (Date, "2008-06-20", &days[..], "TTFF", "FFTF"),
    ] {
        let constant = constant(ty, lexical);
        let standings: Vec<Standing> = values
            .iter()
            .map(|&value| constant.standing(value).expect("a value of the type"))
            .collect();
        assert!(
            standings.windows(2).all(|s| s[0].rank() <= s[1].rank()),
            "{lexical}: {standings:?}"
        );
        for (op, want) in [(NumOp::Lt, less), (NumOp::Eq, equal)] {
            let got: String = standings
                .iter()
                .map(|standing| match standing.verdict(op) {
                    Verdict::True => 'T',
                    Verdict::False => 'F',
                    Verdict::Unknown => 'U',
                })
                .collect();
            assert_eq!(got, want, "{op:?} {lexical}");
        }
    }
}

/// A value of another type than the constant's has no standing, and no value
/// has one against a constant out of the columns' range.
#[test]
fn a_value_stands_only_against_a_held_constant_of_its_type() {
    let datetime = TermValue::Datetime(0);
    let dates = [
        TermValue::Date(0),
        TermValue::ZonedDate {
            day: 0,
            tz_offset: 0,
        },
    ];
    let others = [
        TermValue::Boolean(true),
        TermValue::Int(0),
        TermValue::Number(0.0),
        TermValue::TzOffset(0),
    ];
    let held = [constant(Date, "2008-06-20"), constant(Date, "2008-06-20Z")];
    for (own, value) in held.iter().zip(dates) {
        assert!(own.standing(value).is_some(), "{own:?}");
        assert!(own.standing(datetime).is_none(), "{own:?}");
        assert!(others.iter().all(|&other| own.standing(other).is_none()));
    }
    let instant = constant(Datetime, "2008-06-20T00:00:00Z");
    assert!(instant.standing(datetime).is_some());
    for value in dates.into_iter().chain(others) {
        assert!(instant.standing(value).is_none(), "{value:?}");
    }
    for (ty, lexical) in [
        (Date, "5881580-07-12"),
        (Date, "5881580-07-12Z"),
        (Datetime, "294248-01-01T00:00:00Z"),
    ] {
        let unheld = constant(ty, lexical);
        for value in dates.into_iter().chain([datetime]) {
            assert!(unheld.standing(value).is_none(), "{lexical}: {value:?}");
        }
    }
}
