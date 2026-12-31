use super::*;
use crate::common::vocab::XSD;
use crate::store::layouts::dictionary::order::cmp_terms;

fn typed(lexical: &str, local: &str) -> String {
    format!("\"{lexical}\"^^<{XSD}{local}>")
}

/// A dictionary's worth of terms, a section or more of every class.
fn terms() -> Vec<String> {
    let mut terms: Vec<String> = [
        "",
        "\"apple\"",
        "\"pear\"",
        "\"bad\\q\"",
        "\"chat\"@fr",
        "\"cat\"@en",
        "\"dog\"@en",
        "\"moggy\"@en-gb",
        "\"x\"@zh",
        "\"y\"@zh-cn",
        "\"z\"@zh-tw",
        "\"w\"@zha",
        "\"5\"^^<http://example.org/USD>",
        "\"7.5\"^^<http://example.org/USD>",
        "\"free\"^^<http://example.org/USD>",
        "\"unterminated",
        "<http://example.org/a>",
        "<http://example.org/b>",
        "_:b0",
        "_:b1",
        "_:b2",
        "foreign",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    terms.extend([
        typed("true", "boolean"),
        typed("0", "boolean"),
        typed("maybe", "boolean"),
        typed("1", "integer"),
        typed("20", "integer"),
        typed("3", "integer"),
        typed("three", "integer"),
        typed("9", "int"),
        typed("1.5", "decimal"),
        typed("2.5", "double"),
        typed("NaN", "double"),
        typed("0.5", "float"),
        typed("2008-01-01", "date"),
        typed("2008-01-01T00:00:00", "dateTime"),
    ]);
    terms.sort_by(|a, b| cmp_terms(a, b));
    terms
}

fn map_of(terms: &[String], base: TermCode) -> TypeSectionMap {
    let mut builder = TypeSectionsBuilder::default();
    for term in terms {
        builder.push(&TermKey::of(term));
    }
    builder.finish(base).unwrap()
}

fn map() -> TypeSectionMap {
    map_of(&terms(), 0)
}

/// No run of sections.
const NONE: [Range<usize>; 0] = [];

/// A section as the map lists it: its class, label and column, its codes
/// and where its tail starts.
type Listed<'a> = (
    TermClass,
    &'a str,
    Option<ValueColumn>,
    Range<TermCode>,
    TermCode,
);

#[test]
fn the_sections_tile_the_code_space_in_order() {
    let terms = terms();
    let map = map_of(&terms, 0);
    let listed: Vec<Listed<'_>> = map
        .iter()
        .map(|section| {
            (
                section.class(),
                section.label(),
                section.column(),
                section.codes(),
                section.tail().start,
            )
        })
        .collect();
    use TermClass::*;
    let xsd = |local: &str| format!("{XSD}{local}");
    let (boolean, date, date_time, decimal, double, float, int, integer) = (
        xsd("boolean"),
        xsd("date"),
        xsd("dateTime"),
        xsd("decimal"),
        xsd("double"),
        xsd("float"),
        xsd("int"),
        xsd("integer"),
    );
    assert_eq!(
        listed,
        [
            (DefaultGraph, "", None, 0..1, 0),
            (String, "", None, 1..4, 3),
            (LangString, "en", None, 4..6, 6),
            (LangString, "en-gb", None, 6..7, 7),
            (LangString, "fr", None, 7..8, 8),
            (LangString, "zh", None, 8..9, 9),
            (LangString, "zh-cn", None, 9..10, 10),
            (LangString, "zh-tw", None, 10..11, 11),
            (LangString, "zha", None, 11..12, 12),
            (Boolean, &*boolean, Some(ValueColumn::Boolean), 12..15, 14),
            (Numeric, &*decimal, Some(ValueColumn::Decimal), 15..16, 16),
            (Numeric, &*double, Some(ValueColumn::Double), 16..18, 17),
            (Numeric, &*float, Some(ValueColumn::Float), 18..19, 19),
            (Numeric, &*int, Some(ValueColumn::Int), 19..20, 20),
            (Numeric, &*integer, Some(ValueColumn::Int), 20..24, 23),
            (Temporal, &*date, Some(ValueColumn::Date), 24..25, 25),
            (
                Temporal,
                &*date_time,
                Some(ValueColumn::Datetime),
                25..26,
                26
            ),
            (
                Datatype,
                "http://example.org/USD",
                Some(ValueColumn::Number),
                26..29,
                28
            ),
            (Malformed, "", None, 29..30, 29),
            (Iri, "", None, 30..32, 32),
            (Blank, "", None, 32..35, 35),
            (Foreign, "", None, 35..36, 35),
        ]
    );
    assert_eq!(map.len(), 22);
    assert_eq!(map.code_end(), terms.len() as TermCode);
    for section in map.iter() {
        assert_eq!(
            section.valued(),
            section.codes().start..section.tail().start
        );
        assert_eq!(section.tail().end, section.codes().end);
    }
}

#[test]
fn a_code_finds_its_section() {
    let terms = terms();
    for base in [0, 5_000_000_000] {
        let map = map_of(&terms, base);
        for (rank, term) in terms.iter().enumerate() {
            let code = base + rank as TermCode;
            let section = map.section(map.section_of_code(code).expect("a held code"));
            let key = TermKey::of(term);
            assert_eq!(section.class(), key.class(), "{term}");
            assert_eq!(section.label(), key.label(), "{term}");
            assert_eq!(section.valued().contains(&code), key.valued(), "{term}");
        }
        assert_eq!(map.section_of_code(base + terms.len() as TermCode), None);
        assert_eq!(map.section_of_code(TermCode::MAX), None);
        if base > 0 {
            assert_eq!(map.section_of_code(base - 1), None);
        }
    }
}

#[test]
fn a_class_and_a_label_find_their_section() {
    let map = map();
    let found = |class, label: &str| map.find(class, label).map(|at| map.section(at).codes());
    assert_eq!(found(TermClass::LangString, "en"), Some(4..6));
    assert_eq!(found(TermClass::LangString, "zh-tw"), Some(10..11));
    assert_eq!(found(TermClass::LangString, "de"), None);
    assert_eq!(found(TermClass::LangString, "EN"), None);
    assert_eq!(
        found(TermClass::Numeric, &format!("{XSD}integer")),
        Some(20..24)
    );
    assert_eq!(found(TermClass::Numeric, &format!("{XSD}long")), None);
    assert_eq!(found(TermClass::String, ""), Some(1..4));
    assert_eq!(
        found(TermClass::Datatype, "http://example.org/USD"),
        Some(26..29)
    );
    assert_eq!(found(TermClass::Datatype, &format!("{XSD}integer")), None);
    assert_eq!(found(TermClass::Iri, ""), Some(30..32));
}

#[test]
fn a_class_is_a_run_of_sections() {
    let map = map();
    assert_eq!(map.sections_of_class(TermClass::DefaultGraph), 0..1);
    assert_eq!(map.sections_of_class(TermClass::LangString), 2..9);
    assert_eq!(map.sections_of_class(TermClass::Numeric), 10..15);
    assert_eq!(map.sections_of_class(TermClass::Foreign), 21..22);
    // A class no term has is an empty run where it would stand.
    let few = map_of(&["\"a\"".to_owned(), "<b>".to_owned()], 0);
    assert_eq!(few.sections_of_class(TermClass::DefaultGraph), 0..0);
    assert_eq!(few.sections_of_class(TermClass::String), 0..1);
    assert_eq!(few.sections_of_class(TermClass::Numeric), 1..1);
    assert_eq!(few.sections_of_class(TermClass::Iri), 1..2);
    assert_eq!(few.sections_of_class(TermClass::Foreign), 2..2);
}

#[test]
fn the_kinds_are_the_classes_code_ranges() {
    let map = map_of(&terms(), 7);
    let kinds = map.kind_ranges();
    assert_eq!(kinds.start, 7);
    assert_eq!(kinds.default_graph, Some(7));
    assert_eq!(kinds.literals, 8..37);
    assert_eq!(kinds.iris, 37..39);
    assert_eq!(kinds.blanks, 39..42);
    assert_eq!(kinds.len, 43);
    assert_eq!(kinds.gaps().collect::<Vec<_>>(), [7, 42]);

    // Without a default graph, a literal or a blank node.
    let iris = map_of(&["<a>".to_owned(), "<b>".to_owned()], 0);
    let kinds = iris.kind_ranges();
    assert_eq!(kinds.default_graph, None);
    assert_eq!(kinds.literals, 0..0);
    assert_eq!(kinds.iris, 0..2);
    assert_eq!(kinds.blanks, 2..2);
    assert_eq!(kinds.len, 2);

    let empty = map_of(&[], 0);
    assert!(empty.is_empty());
    assert_eq!(empty.kind_ranges().len, 0);
    assert_eq!(empty.section_of_code(0), None);
}

#[test]
#[allow(
    clippy::single_range_in_vec_init,
    reason = "the matched sections are a list of runs, and most ranges match just one"
)]
fn a_language_range_is_a_run_of_sections() {
    let map = map();
    let passed = |range: &str| {
        let matched = map.lang_range(range);
        assert_eq!(matched.undecided, NONE, "{range}");
        matched.passed
    };
    // `zh` and every `zh-…`, and not `zha`.
    assert_eq!(passed("zh"), [5..8]);
    assert_eq!(passed("ZH"), [5..8]);
    assert_eq!(passed("zh-tw"), [7..8]);
    assert_eq!(passed("en"), [2..4]);
    assert_eq!(passed("z"), NONE);
    assert_eq!(passed("de"), NONE);
    assert_eq!(passed("zzz"), NONE);
    // `*` matches every tag but the empty one.
    assert_eq!(passed("*"), [2..9]);
    // A range outside letters, digits and hyphens is left to the engine.
    let odd = map.lang_range("en_gb");
    assert_eq!(odd.passed, NONE);
    assert_eq!(odd.undecided, [2..9]);
}

#[test]
#[allow(
    clippy::single_range_in_vec_init,
    reason = "the matched sections are a list of runs, and most ranges match just one"
)]
fn a_tag_outside_the_lower_case_alphabet_is_tested_tag_by_tag() {
    let mut terms: Vec<String> = [
        "\"a\"@",
        "\"a\"@EN",
        "\"a\"@en-GB",
        "\"a\"@fr",
        "\"a\"@é",
        "\"a\"@en",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    terms.sort_by(|a, b| cmp_terms(a, b));
    let map = map_of(&terms, 0);
    let labels: Vec<&str> = map.iter().map(|section| section.label()).collect();
    assert_eq!(labels, ["", "EN", "en", "en-GB", "fr", "é"]);
    let en = map.lang_range("en");
    assert_eq!(en.passed, [1..4]);
    assert_eq!(en.undecided, [5..6]);
    let all = map.lang_range("*");
    assert_eq!(all.passed, [1..6]);
    assert_eq!(all.undecided, NONE);
}

#[test]
fn a_decimal_section_flags_a_long_fraction() {
    let short = map_of(
        &[typed("1.5", "decimal"), typed("123456789012345", "decimal")],
        0,
    );
    assert!(!short.section(0).has_long_fractions());
    // 16 significant digits with a fraction: no exact double.
    let long = map_of(
        &[
            typed("1.5", "decimal"),
            typed("1.234567890123456", "decimal"),
        ],
        0,
    );
    assert!(long.section(0).has_long_fractions());
    // 16 digits without a fraction is an integer, which rounds in order.
    let whole = map_of(&[typed("1234567890123456", "decimal")], 0);
    assert!(!whole.section(0).has_long_fractions());
    // A term in the tail has no value to flag.
    let tail = map_of(&[typed("0.0000000000000000001", "decimal")], 0);
    assert!(!tail.section(0).has_long_fractions());
}

#[test]
fn the_wire_form_round_trips() {
    for base in [0, 9] {
        let map = map_of(&terms(), base);
        let wire = map.to_wire();
        let json = serde_json::to_string(&wire).unwrap();
        let read: WireTypeSections = serde_json::from_str(&json).unwrap();
        assert_eq!(read, wire);
        let decoded = TypeSectionMap::from_wire(&read, base).unwrap();
        assert_eq!(decoded, map);
    }
    let long = map_of(&[typed("1.234567890123456", "decimal")], 0);
    let decoded = TypeSectionMap::from_wire(&long.to_wire(), 0).unwrap();
    assert!(decoded.section(0).has_long_fractions());
}

#[test]
fn the_wire_form_is_parallel_arrays() {
    let map = map_of(
        &[
            "\"a\"@en".to_owned(),
            "\"a\"@fr".to_owned(),
            typed("1", "int"),
            typed("x", "int"),
            typed("2", "integer"),
            "<a>".to_owned(),
        ],
        0,
    );
    assert_eq!(
        serde_json::to_string(&map.to_wire()).unwrap(),
        format!(
            "{{\"runs\":[{{\"class\":\"lang-string\",\"count\":2}},\
             {{\"class\":\"numeric\",\"column\":\"int\",\"count\":2}},\
             {{\"class\":\"iri\",\"count\":1}}],\
             \"labels\":[\"en\",\"fr\",\"{XSD}int\",\"{XSD}integer\",\"\"],\
             \"sizes\":[1,1,2,1,1],\"tails\":[0,0,1,0,0]}}"
        )
    );
}

#[test]
fn a_wire_form_out_of_shape_is_refused() {
    let wire = |json: &str| -> WireTypeSections { serde_json::from_str(json).unwrap() };
    let refused = |json: &str| {
        TypeSectionMap::from_wire(&wire(json), 0)
            .expect_err(json)
            .to_string()
    };
    // The arrays disagree on the number of sections.
    refused(r#"{"runs":[{"class":"iri","count":2}],"labels":[""],"sizes":[1],"tails":[0]}"#);
    refused(r#"{"runs":[{"class":"iri","count":1}],"labels":[""],"sizes":[1,2],"tails":[0]}"#);
    refused(r#"{"runs":[{"class":"iri","count":1}],"labels":[""],"sizes":[1],"tails":[]}"#);
    // A tail larger than its section.
    refused(r#"{"runs":[{"class":"iri","count":1}],"labels":[""],"sizes":[1],"tails":[2]}"#);
    // An empty section, and an empty run.
    refused(r#"{"runs":[{"class":"iri","count":1}],"labels":[""],"sizes":[0],"tails":[0]}"#);
    refused(r#"{"runs":[{"class":"iri","count":0}],"labels":[],"sizes":[],"tails":[]}"#);
    // Classes out of code order, and labels out of order in a class.
    refused(
        r#"{"runs":[{"class":"iri","count":1},{"class":"string","count":1}],"labels":["",""],"sizes":[1,1],"tails":[0,0]}"#,
    );
    refused(
        r#"{"runs":[{"class":"lang-string","count":2}],"labels":["fr","en"],"sizes":[1,1],"tails":[0,0]}"#,
    );
    refused(
        r#"{"runs":[{"class":"lang-string","count":2}],"labels":["en","en"],"sizes":[1,1],"tails":[0,0]}"#,
    );
    // A flag on a section the map does not have.
    refused(
        r#"{"runs":[{"class":"iri","count":1}],"labels":[""],"sizes":[1],"tails":[0],"long_fractions":[1]}"#,
    );
    // A code space past what the codes hold.
    assert!(
        TypeSectionMap::from_wire(
            &wire(r#"{"runs":[{"class":"iri","count":1}],"labels":[""],"sizes":[2],"tails":[0]}"#),
            TermCode::MAX
        )
        .is_err()
    );
    // A class or a column this version does not know does not parse.
    assert!(
        serde_json::from_str::<WireTypeSections>(
            r#"{"runs":[{"class":"geometry","count":1}],"labels":[""],"sizes":[1],"tails":[0]}"#
        )
        .is_err()
    );
    assert!(
        serde_json::from_str::<WireTypeSections>(
            r#"{"runs":[{"class":"numeric","column":"wkb","count":1}],"labels":[""],"sizes":[1],"tails":[0]}"#
        )
        .is_err()
    );
}

/// A section names the column its class and label give, and no other: a
/// lookup reads a needle's column off its own class and label, so a map of
/// a file that names another is refused.
#[test]
fn a_section_of_another_column_than_its_class_and_label_give_is_refused() {
    let read = |runs: &str, label: &str| {
        let json =
            format!("{{\"runs\":[{runs}],\"labels\":[\"{label}\"],\"sizes\":[2],\"tails\":[1]}}");
        let wire: WireTypeSections = serde_json::from_str(&json).unwrap();
        TypeSectionMap::from_wire(&wire, 0)
    };
    let integer = format!("{XSD}integer");
    let (date, datetime) = (format!("{XSD}date"), format!("{XSD}dateTime"));
    let custom = "http://example.org/T";
    for (runs, label) in [
        (
            r#"{"class":"numeric","column":"int","count":1}"#,
            integer.as_str(),
        ),
        (r#"{"class":"boolean","column":"boolean","count":1}"#, ""),
        (
            r#"{"class":"datatype","column":"number","count":1}"#,
            custom,
        ),
        (r#"{"class":"string","count":1}"#, ""),
        (r#"{"class":"lang-string","count":1}"#, "en"),
        (
            r#"{"class":"temporal","column":"datetime","count":1}"#,
            datetime.as_str(),
        ),
        (
            r#"{"class":"temporal-zoned","column":"datetime","count":1}"#,
            datetime.as_str(),
        ),
        (
            r#"{"class":"temporal","column":"date","count":1}"#,
            date.as_str(),
        ),
        (
            r#"{"class":"temporal-zoned","column":"date","count":1}"#,
            date.as_str(),
        ),
    ] {
        read(runs, label).unwrap_or_else(|error| panic!("{runs} {label}: {error}"));
    }
    for (runs, label) in [
        // The integers in the doubles' column, in the decimals', in none.
        (
            r#"{"class":"numeric","column":"double","count":1}"#,
            integer.as_str(),
        ),
        (
            r#"{"class":"numeric","column":"decimal","count":1}"#,
            integer.as_str(),
        ),
        (r#"{"class":"numeric","count":1}"#, integer.as_str()),
        // A numeric section of a datatype that is none of the numeric ones.
        (r#"{"class":"numeric","column":"int","count":1}"#, custom),
        // The booleans, and another datatype's terms, out of their columns.
        (r#"{"class":"boolean","count":1}"#, ""),
        (r#"{"class":"boolean","column":"int","count":1}"#, ""),
        (r#"{"class":"datatype","count":1}"#, custom),
        (
            r#"{"class":"datatype","column":"double","count":1}"#,
            custom,
        ),
        // The dateTimes in no column, and in the column of their offsets.
        (r#"{"class":"temporal","count":1}"#, datetime.as_str()),
        (r#"{"class":"temporal-zoned","count":1}"#, datetime.as_str()),
        (
            r#"{"class":"temporal-zoned","column":"tz-offset","count":1}"#,
            datetime.as_str(),
        ),
        // The dates in no column, and in the dateTimes'.
        (r#"{"class":"temporal","count":1}"#, date.as_str()),
        (r#"{"class":"temporal-zoned","count":1}"#, date.as_str()),
        (
            r#"{"class":"temporal","column":"datetime","count":1}"#,
            date.as_str(),
        ),
        // A column where a class has none.
        (r#"{"class":"string","column":"number","count":1}"#, ""),
        (r#"{"class":"lang-string","column":"int","count":1}"#, "en"),
        (r#"{"class":"iri","column":"int","count":1}"#, ""),
    ] {
        let error = read(runs, label).expect_err(runs).to_string();
        assert!(
            error.contains("names the column") && error.contains("this version of vortex-rdf"),
            "{runs} {label}: {error}"
        );
    }
}

/// A term is sought in one part of its section: the valued part or the
/// tail of the section of its class and label, and no code, where the
/// section would stand, when the dictionary holds none of its kind.
#[test]
fn a_term_is_sought_in_one_part_of_its_section() {
    let terms = terms();
    for base in [0, 5_000_000_000] {
        let map = map_of(&terms, base);
        let section_of = |term: &str| {
            let key = TermKey::of(term);
            map.section(map.find(key.class(), key.label()).expect("a section"))
        };
        for (rank, term) in terms.iter().enumerate() {
            let key = TermKey::of(term);
            let part = map.part_of(&key);
            assert!(
                part.contains(&(base + rank as TermCode)),
                "{term}: {part:?}"
            );
            let section = section_of(term);
            let expected = if key.valued() {
                section.valued()
            } else {
                section.tail()
            };
            assert_eq!(part, expected, "{term}");
        }
        // A term the dictionary lacks, of a section it holds.
        let integers = section_of(&typed("1", "integer"));
        assert_eq!(
            map.part_of(&TermKey::of(&typed("4", "integer"))),
            integers.valued()
        );
        assert_eq!(
            map.part_of(&TermKey::of(&typed("four", "integer"))),
            integers.tail()
        );
        // A section the dictionary lacks: where it would stand.
        let stands_at = |absent: &str, next: &str| {
            let part = map.part_of(&TermKey::of(absent));
            let at = section_of(next).codes().start;
            assert_eq!(part, at..at, "{absent} before {next}");
        };
        stands_at("\"hola\"@es", "\"chat\"@fr");
        stands_at(&typed("1", "long"), &typed("2008-01-01", "date"));
        stands_at("\"x\"@a", "\"cat\"@en");
        let past = map.part_of(&TermKey::of("\"1\"^^<http://example.org/Z>"));
        let malformed = section_of("\"unterminated").codes().start;
        assert_eq!(past, malformed..malformed);
    }
    // A class the dictionary lacks stands where its sections would.
    let iris = map_of(&["<a>".to_owned(), "<b>".to_owned()], 3);
    assert_eq!(iris.part_of(&TermKey::of("\"a\"")), 3..3);
    assert_eq!(iris.part_of(&TermKey::of("")), 3..3);
    assert_eq!(iris.part_of(&TermKey::of("<c>")), 3..5);
    assert_eq!(iris.part_of(&TermKey::of("_:b")), 5..5);
    assert_eq!(iris.part_of(&TermKey::of("foreign")), 5..5);
    let none = map_of(&[], 9);
    assert_eq!(none.part_of(&TermKey::of("<c>")), 9..9);
}

/// A map moves to another first code, its sections keeping their sizes.
#[test]
fn a_map_moves_to_another_first_code() {
    let terms = terms();
    assert_eq!(map_of(&terms, 0).rebased(7).unwrap(), map_of(&terms, 7));
    assert_eq!(map_of(&terms, 7).rebased(0).unwrap(), map_of(&terms, 0));
    let error = map_of(&terms, 0).rebased(TermCode::MAX - 3).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("more terms than there are codes"),
        "{error}"
    );
}

/// The valued terms of a section of dates or dateTimes with a timezone fill
/// two columns, their own and the offsets'; those of any other section fill
/// its own column, or none. The stored map names the first alone, which the
/// class adds the second to.
#[test]
fn a_zoned_section_fills_two_columns() {
    let terms = [
        typed("1", "integer"),
        typed("2008-06-20", "date"),
        typed("2008-06-20T00:00:00", "dateTime"),
        typed("2008-06-20Z", "date"),
        typed("2008-06-20T00:00:00Z", "dateTime"),
        typed("2008-06-20T00:00:00.1234567Z", "dateTime"),
        "<http://example.org/a>".to_owned(),
    ];
    let map = map_of(&terms, 0);
    let wire = serde_json::to_string(&map.to_wire()).unwrap();
    assert!(
        wire.contains(r#"{"class":"temporal-zoned","column":"datetime","count":1}"#),
        "{wire}"
    );
    let read = TypeSectionMap::from_wire(&serde_json::from_str(&wire).unwrap(), 0).unwrap();
    assert_eq!(read, map);
    use ValueColumn::{Date, Datetime, Int, TzOffset};
    let want: [(TermClass, &[ValueColumn]); 6] = [
        (TermClass::Numeric, &[Int]),
        (TermClass::Temporal, &[Date]),
        (TermClass::Temporal, &[Datetime]),
        (TermClass::TemporalZoned, &[Date, TzOffset]),
        (TermClass::TemporalZoned, &[Datetime, TzOffset]),
        (TermClass::Iri, &[]),
    ];
    assert_eq!(read.len(), want.len());
    for (section, (class, columns)) in read.iter().zip(want) {
        assert_eq!(section.class(), class);
        assert_eq!(section.columns().collect::<Vec<_>>(), columns, "{class:?}");
        assert_eq!(section.column(), columns.first().copied(), "{class:?}");
        for column in ValueColumn::ALL {
            assert_eq!(section.holds(column), columns.contains(&column));
        }
    }
    let zoned = read.section(4);
    assert_eq!((zoned.valued(), zoned.tail()), (4..5, 5..6));
}

/// Dates and dateTimes are four sections: those without a timezone, a
/// section a datatype, then those with one. The valued terms of each ascend
/// by its column, but the dates with a timezone, which ascend by the first
/// moments their two columns give.
#[test]
fn dates_and_datetimes_are_four_sections() {
    use crate::store::layouts::dictionary::order::testing::{dates, datetimes, in_order};

    let mut terms = datetimes();
    terms.extend(dates());
    let map = map_of(&in_order(terms), 0);
    let (date, datetime) = (format!("{XSD}date"), format!("{XSD}dateTime"));
    let by_day = OrderedBy::Column(ValueColumn::Date);
    let by_time = OrderedBy::Column(ValueColumn::Datetime);
    let listed: Vec<_> = map
        .iter()
        .map(|section| {
            let (class, label) = (section.class(), section.label());
            (class, label, section.ordered_by(), section.codes())
        })
        .collect();
    assert_eq!(
        listed,
        [
            (TermClass::Temporal, &*date, Some(by_day), 0..4),
            (TermClass::Temporal, &*datetime, Some(by_time), 4..9),
            (
                TermClass::TemporalZoned,
                &*date,
                Some(OrderedBy::ZonedDates),
                9..14
            ),
            (TermClass::TemporalZoned, &*datetime, Some(by_time), 14..20),
        ]
    );
    let tails: Vec<TermCode> = map.iter().map(|section| section.tail().start).collect();
    assert_eq!(tails, [2, 7, 13, 19]);
}

/// Terms pushed out of the order of their sections are refused: a map is
/// only of terms in code order.
#[test]
fn sections_out_of_order_are_refused() {
    for terms in [
        ["<a>", "\"a\""],
        ["\"a\"@fr", "\"a\"@en"],
        [
            "\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>",
            "\"a\"@en",
        ],
    ] {
        let mut builder = TypeSectionsBuilder::default();
        for term in terms {
            builder.push(&TermKey::of(term));
        }
        let error = builder.finish(0).unwrap_err();
        assert!(
            error.to_string().contains("is not above the one before it"),
            "{error}"
        );
    }
}

/// The map of terms in order, for a dictionary put together from them.
#[test]
fn a_map_is_read_off_terms_in_order() {
    let terms = terms();
    let map = TypeSectionMap::of_terms(terms.iter().map(String::as_str), 11).unwrap();
    assert_eq!(map, map_of(&terms, 11));
    assert_eq!(map.term_count(), terms.len() as u64);
}

/// A dictionary of no terms has no section, wherever its codes would start.
#[test]
fn no_terms_have_no_sections() {
    for base in [0, 9] {
        let none = TypeSectionMap::empty(base);
        assert_eq!(none, map_of(&[], base));
        assert_eq!((none.len(), none.term_count()), (0, 0));
        assert_eq!(none.codes_of_class(TermClass::Iri), base..base);
    }
}

/// A class's codes are its sections', one range.
#[test]
fn a_class_is_one_code_range() {
    let terms = terms();
    let map = map_of(&terms, 100);
    for class in TermClass::ALL {
        let ranks: Vec<u64> = (0..terms.len() as u64)
            .filter(|&rank| TermKey::of(&terms[rank as usize]).class() == class)
            .collect();
        let codes = map.codes_of_class(class);
        assert_eq!(codes.end - codes.start, ranks.len() as u64, "{class:?}");
        if let Some(&first) = ranks.first() {
            assert_eq!(codes.start, 100 + first, "{class:?}");
        }
    }
}

/// Every class is found by the name the type section map spells it with, and
/// every column by its field's name; no other text names one.
#[test]
fn classes_and_columns_are_found_by_their_names() {
    for class in TermClass::ALL {
        let spelled = serde_json::to_value(class).unwrap();
        assert_eq!(spelled.as_str(), Some(class.name()), "{class:?}");
        assert_eq!(TermClass::from_name(class.name()), Some(class));
    }
    for column in ValueColumn::ALL {
        assert_eq!(ValueColumn::from_name(column.name()), Some(column));
    }
    assert_eq!(TermClass::from_name("Numeric"), None);
    assert_eq!(TermClass::from_name(""), None);
    assert_eq!(ValueColumn::from_name("tz-offset"), None);
}
