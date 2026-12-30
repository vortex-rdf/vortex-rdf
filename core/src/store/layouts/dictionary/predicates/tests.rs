use super::*;
use crate::common::vocab::{RDF_LANG_STRING, XSD};

fn p(kind: &str, arg: &str) -> TermPredicate {
    TermPredicate::parse(kind, arg).expect("valid predicate")
}

const INT: &str = "http://www.w3.org/2001/XMLSchema#integer";
const DEC: &str = "http://www.w3.org/2001/XMLSchema#decimal";
const DBL: &str = "http://www.w3.org/2001/XMLSchema#double";
const FLT: &str = "http://www.w3.org/2001/XMLSchema#float";
const BYTE: &str = "http://www.w3.org/2001/XMLSchema#byte";

fn typed(lex: &str, dt: &str) -> String {
    format!("\"{lex}\"^^<{dt}>")
}

#[test]
fn kind_predicates_follow_the_first_byte() {
    for (kind, spelling, expect) in [
        ("is_literal", "\"a\"", Verdict::True),
        ("is_literal", "<http://x>", Verdict::False),
        ("is_literal", "_:b", Verdict::False),
        ("is_iri", "<http://x>", Verdict::True),
        ("is_iri", "\"a\"@en", Verdict::False),
        ("is_blank", "_:b", Verdict::True),
        ("is_blank", "<http://x>", Verdict::False),
        ("is_iri", "", Verdict::Unknown),
    ] {
        assert_eq!(p(kind, "").eval(spelling), expect, "{kind} on {spelling:?}");
    }
}

/// A blank node is spelled `_:`: a `_` no colon follows is a spelling no
/// dictionary of this crate holds, which the order puts past the blank
/// nodes, and no predicate decides it.
#[test]
fn an_underscore_without_a_colon_is_no_blank_node() {
    let predicates = [
        p("is_blank", ""),
        p("is_iri", ""),
        p("is_literal", ""),
        p("datatype", INT),
        p("lang", ""),
        p("lang_matches", "*"),
        p("num_ne", "5"),
        p("num_lt", "5"),
        p("contains", "\"a\""),
        TermPredicate::parse_with(
            "str_prefix",
            "",
            &TextOptions {
                as_str: true,
                ..TextOptions::default()
            },
        )
        .unwrap(),
    ];
    for spelling in ["_", "_a", "_a:b", "__:a", "_\u{e9}"] {
        for predicate in &predicates {
            assert_eq!(
                predicate.eval(spelling),
                Verdict::Unknown,
                "{predicate} on {spelling:?}"
            );
        }
    }
    assert_eq!(p("is_blank", "").eval("_:"), Verdict::True);
    assert_eq!(p("is_blank", "").eval("_:a"), Verdict::True);
}

#[test]
fn datatype_reads_the_suffix_only() {
    let s = p("datatype", "<http://www.w3.org/2001/XMLSchema#string>");
    assert_eq!(s.eval("\"a\""), Verdict::True);
    assert_eq!(s.eval("\"a\"@en"), Verdict::False);
    assert_eq!(s.eval(&typed("a", INT)), Verdict::False);
    let i = p("datatype", INT);
    assert_eq!(
        i.eval(&typed("abc", INT)),
        Verdict::True,
        "ill-typed still has the datatype"
    );
    assert_eq!(i.eval("<http://x>"), Verdict::False);
    let ls = p("datatype", RDF_LANG_STRING);
    assert_eq!(ls.eval("\"a\"@en"), Verdict::True);
}

#[test]
fn lang_and_lang_matches() {
    assert_eq!(p("lang", "en").eval("\"a\"@en"), Verdict::True);
    assert_eq!(p("lang", "en").eval("\"a\"@en-gb"), Verdict::False);
    assert_eq!(p("lang", "").eval("\"a\""), Verdict::True);
    assert_eq!(p("lang", "en").eval("<http://x>"), Verdict::False);
    let m = p("lang_matches", "EN");
    assert_eq!(m.eval("\"a\"@en"), Verdict::True);
    assert_eq!(m.eval("\"a\"@en-gb"), Verdict::True);
    assert_eq!(m.eval("\"a\"@eng"), Verdict::False);
    assert_eq!(m.eval("\"a\""), Verdict::False);
    let any = p("lang_matches", "*");
    assert_eq!(any.eval("\"a\"@fr"), Verdict::True);
    assert_eq!(any.eval("\"a\""), Verdict::False);
}

/// rdflib's `langMatches` may read a range differently from basic
/// filtering: a `*` in any subtag is a wildcard (`en-*` matches `en-gb`),
/// whitespace around the range is stripped, and its case mapping is
/// Python's (the Kelvin sign lower-cases to `k`). A tagged literal is left
/// undecided for every range but `*` that holds a character outside ASCII
/// letters, digits and hyphens, and for a tag outside that alphabet.
#[test]
fn lang_matches_leaves_ranges_outside_the_basic_alphabet_undecided() {
    for range in [
        "en-*",
        "*-gb",
        "*-*",
        "e*",
        " en",
        "en ",
        "\ten",
        "\u{3000}en",
        "\u{a0}en-gb",
        "\u{212a}ab",
        "en_gb",
        "en.*",
    ] {
        let m = p("lang_matches", range);
        assert_eq!(m.eval("\"a\"@en-gb"), Verdict::Unknown, "{range:?}");
        assert_eq!(m.eval("\"a\"@kab"), Verdict::Unknown, "{range:?}");
        // An untagged literal and a non-literal match no range, whatever it is.
        assert_eq!(m.eval("\"a\""), Verdict::False, "{range:?}");
        assert_eq!(m.eval("<http://x>"), Verdict::False, "{range:?}");
    }
    for (range, want) in [
        ("en", true),
        ("en-GB", true),
        ("EN-gb", true),
        ("e", false),
        ("en-g", false),
        ("1996", false),
        ("*", true),
        ("en-", false),
        ("-gb", false),
        ("en--gb", false),
    ] {
        assert_eq!(
            p("lang_matches", range).eval("\"a\"@en-gb"),
            Verdict::from(want),
            "{range:?}"
        );
    }
    // A tag outside the alphabet is only in a foreign writer's file (the
    // N-Triples ingest rejects it), but the literal view carries it:
    // undecided for every range but `*`, which looks at no character of it.
    for spelling in ["\"a\"@en gb", "\"a\"@ en", "\"a\"@en_gb", "\"a\"@é"] {
        for range in ["en", "en-gb", "e"] {
            assert_eq!(
                p("lang_matches", range).eval(spelling),
                Verdict::Unknown,
                "{range:?} on {spelling}"
            );
        }
        assert_eq!(
            p("lang_matches", "*").eval(spelling),
            Verdict::True,
            "{spelling}"
        );
    }
}

#[test]
fn numeric_values_compare_exactly() {
    let lt5 = p("num_lt", "5");
    assert_eq!(lt5.eval(&typed("4", INT)), Verdict::True);
    assert_eq!(lt5.eval(&typed("5", INT)), Verdict::False);
    assert_eq!(lt5.eval(&typed("4.99", DEC)), Verdict::True);
    assert_eq!(lt5.eval(&typed("4.5e0", DBL)), Verdict::True);
    assert_eq!(lt5.eval(&typed("-0", INT)), Verdict::True);
    assert_eq!(lt5.eval(&typed("+4", INT)), Verdict::True);
    // Bounded types: in range compares by value. Out of range is ill-typed
    // for the spec but the plain integer to Oxigraph, so it is undecided.
    assert_eq!(lt5.eval(&typed("3", BYTE)), Verdict::True);
    assert_eq!(lt5.eval(&typed("300", BYTE)), Verdict::Unknown);
    assert_eq!(p("num_gt", "5").eval(&typed("300", BYTE)), Verdict::Unknown);
    // Grammatical special values are outside the model and deferred.
    for lex in ["NaN", "INF", "-INF", "+INF"] {
        assert_eq!(lt5.eval(&typed(lex, DBL)), Verdict::Unknown, "{lex}");
    }
    // A lexical form outside its datatype's grammar has no value: ordering
    // it is a type error.
    for lex in ["abc", " 4", "4 ", "1_000", "0x10", "4.5", ""] {
        assert_eq!(lt5.eval(&typed(lex, INT)), Verdict::False, "{lex:?}");
    }
    // A decimal meets a double as the double nearest it.
    assert_eq!(p("num_lt", "4.5").eval(&typed("4.0", DBL)), Verdict::True);
    assert_eq!(p("num_lt", "4.5").eval(&typed("4", DBL)), Verdict::True);
    assert_eq!(p("num_lt", "4.5").eval(&typed("4.25", DBL)), Verdict::True);
    assert_eq!(
        p("num_lt", "4.5e0").eval(&typed("4.25", DEC)),
        Verdict::True
    );
    // Equality and inequality.
    assert_eq!(p("num_eq", "5").eval(&typed("5.0", DEC)), Verdict::True);
    assert_eq!(p("num_ne", "5").eval(&typed("5.0", DEC)), Verdict::False);
    assert_eq!(p("num_eq", "1e2").eval(&typed("100", INT)), Verdict::True);
    // Float lexical forms the grammar rejects have no value; one past
    // `f64`'s range is infinite, outside the model; a negative float has
    // its sign.
    for lex in ["1e", "1e+", "1ex", "1e1.5"] {
        assert_eq!(lt5.eval(&typed(lex, DBL)), Verdict::False, "{lex:?}");
    }
    assert_eq!(lt5.eval(&typed("1e999", DBL)), Verdict::Unknown);
    assert_eq!(lt5.eval(&typed("-6.5e0", DBL)), Verdict::True);
    assert_eq!(
        p("num_gt", "-6").eval(&typed("-6.5e0", DBL)),
        Verdict::False
    );
    // A float against a decimal without fractional digits compares as
    // against an integer.
    assert_eq!(p("num_lt", "5.").eval(&typed("4.5e0", DBL)), Verdict::True);
    assert_eq!(p("num_gt", "5.").eval(&typed("4.5e0", DBL)), Verdict::False);
}

/// An `xsd:float` holds a single-precision value, and promotion widens it
/// to a double exactly: the float nearest 0.1 lies above the double
/// nearest 0.1, and 2^24 + 1 is no float (it rounds to 2^24).
#[test]
fn xsd_float_values_are_single_precision() {
    let flt = |lex: &str| typed(lex, FLT);
    assert_eq!(
        p("num_gt", &typed("0.1", DBL)).eval(&flt("0.1")),
        Verdict::True
    );
    assert_eq!(
        p("num_eq", &flt("0.1")).eval(&typed("0.1", DBL)),
        Verdict::False
    );
    assert_eq!(p("num_eq", &flt("0.1")).eval(&flt("0.1")), Verdict::True);
    assert_eq!(
        p("num_eq", "16777216").eval(&flt("16777217")),
        Verdict::True
    );
    assert_eq!(
        p("num_eq", "16777217").eval(&flt("16777217")),
        Verdict::True
    );
    assert_eq!(
        p("num_eq", &typed("16777217", DBL)).eval(&flt("16777217")),
        Verdict::False
    );
    // A decimal meets a float as the float nearest it.
    assert_eq!(p("num_eq", "0.1").eval(&flt("0.1")), Verdict::True);
    assert_eq!(p("num_lt", "4.5").eval(&flt("4.25")), Verdict::True);
}

/// A numeric predicate's constant hashes by its value, in every model
/// (integer, decimal, float, double): equal constants are one set entry,
/// different ones two. `1.5` and `1.50` are one decimal, `0e0` and `-0e0`
/// compare equal, so they hash alike, and so do a float's zeros. A float
/// and a double of one value are two constants, as they promote
/// differently.
#[test]
fn numeric_predicates_hash_by_value() {
    use std::hash::BuildHasher as _;

    let number = |arg: &str| match p("num_eq", arg) {
        TermPredicate::Num(_, number) => number,
        other => panic!("{other:?}"),
    };
    let (one_f, zero_f, neg_zero_f) = (typed("1", FLT), typed("0", FLT), typed("-0", FLT));
    let set: std::collections::HashSet<Number> = [
        "5",
        "5",
        "6",
        "1.5",
        "1.50",
        "2.5",
        "1e3",
        "1e3",
        "2e3",
        "0e0",
        "-0e0",
        one_f.as_str(),
        one_f.as_str(),
        zero_f.as_str(),
        neg_zero_f.as_str(),
    ]
    .map(number)
    .into_iter()
    .collect();
    assert_eq!(set.len(), 9);
    for arg in [
        "5",
        "1.5",
        "1e3",
        "0e0",
        "-0e0",
        one_f.as_str(),
        zero_f.as_str(),
    ] {
        assert!(set.contains(&number(arg)), "{arg}");
    }
    assert!(!set.contains(&number("7")));
    assert_ne!(number(&one_f), number("1e0"));
    let hasher = std::collections::hash_map::RandomState::new();
    for (a, b) in [
        ("1.5", "1.50"),
        ("0e0", "-0e0"),
        (zero_f.as_str(), neg_zero_f.as_str()),
    ] {
        assert_eq!(number(a), number(b));
        assert_eq!(
            hasher.hash_one(number(a)),
            hasher.hash_one(number(b)),
            "equal constants hash alike"
        );
    }
}

#[test]
fn non_literals_and_other_datatypes() {
    assert_eq!(p("num_ne", "5").eval("<http://x>"), Verdict::True);
    assert_eq!(p("num_ne", "5").eval("_:b"), Verdict::True);
    assert_eq!(p("num_eq", "5").eval("_:b"), Verdict::False);
    assert_eq!(p("num_lt", "5").eval("<http://x>"), Verdict::False);
    // A literal without a numeric value orders against no number: a type
    // error, whatever its datatype's IRI.
    assert_eq!(p("num_gt", "5").eval("\"abc\""), Verdict::False);
    assert_eq!(p("num_lt", "5").eval("\"abc\""), Verdict::False);
    assert_eq!(p("num_lt", "5").eval("\"abc\"@en"), Verdict::False);
    let u = typed("5", "http://www.w3.org/2001/XMLSchema#unsignedInt");
    assert_eq!(p("num_lt", &u).eval("\"abc\""), Verdict::False);
    // Equality with a literal without a numeric value fails (a type error
    // for the spec, false for Oxigraph); inequality is left to the engine,
    // where the spec and Oxigraph part.
    assert_eq!(p("num_eq", "5").eval("\"abc\""), Verdict::False);
    assert_eq!(p("num_eq", "5").eval("\"abc\"@en"), Verdict::False);
    assert_eq!(p("num_eq", "5").eval(&typed("abc", INT)), Verdict::False);
    assert_eq!(p("num_ne", "5").eval("\"abc\""), Verdict::Unknown);
    assert_eq!(p("num_ne", "5").eval("\"abc\"@en"), Verdict::Unknown);
    // The default graph's empty spelling is no term the predicates speak of.
    assert_eq!(p("num_ne", "5").eval(""), Verdict::Unknown);
    // A lexical form its numeric datatype's grammar rejects is ill-typed:
    // no value, so ordering it is a type error, in the constant's datatype
    // or another.
    assert_eq!(p("num_lt", "5").eval(&typed("abc", INT)), Verdict::False);
    assert_eq!(p("num_lt", "5").eval(&typed("abc", DEC)), Verdict::False);
    // So is a datatype outside XSD.
    assert_eq!(
        p("num_lt", "5").eval(&typed("1", "http://ex/dt")),
        Verdict::False
    );
}

#[test]
fn str_prefix_over_every_kind() {
    let http = p("str_prefix", "http://ex/");
    assert_eq!(
        http.eval("<http://ex/a>"),
        Verdict::False,
        "string() rejects an IRI"
    );
    let as_str = TermPredicate::parse_with(
        "str_prefix",
        "http://ex/",
        &TextOptions {
            as_str: true,
            ..TextOptions::default()
        },
    )
    .unwrap();
    assert_eq!(as_str.eval("<http://ex/a>"), Verdict::True);
    assert_eq!(as_str.eval("<http://other/a>"), Verdict::False);
    assert_eq!(p("str_prefix", "b").eval("_:b0"), Verdict::False);
    assert_eq!(p("str_prefix", "ab").eval("\"abc\""), Verdict::True);
    assert_eq!(p("str_prefix", "ab").eval("\"abc\"@en"), Verdict::True);
    assert_eq!(
        p("str_prefix", "a\"").eval("\"a\\\"b\""),
        Verdict::True,
        "escaped quote"
    );
    assert_eq!(p("str_prefix", "a\tb").eval("\"a\\tb\""), Verdict::True);
    assert_eq!(p("str_prefix", "é").eval("\"\\u00E9x\""), Verdict::True);
    assert_eq!(p("str_prefix", "ab").eval("\"xab\""), Verdict::False);
    assert_eq!(p("str_prefix", "4").eval(&typed("42", INT)), Verdict::False);
    assert_eq!(p("str_prefix", "").eval("\"\""), Verdict::True);
}

#[test]
fn parse_rejects_bad_input_and_canonicalizes() {
    assert!(TermPredicate::parse("nope", "").is_err());
    assert!(TermPredicate::parse("num_lt", "abc").is_err());
    assert!(TermPredicate::parse("datatype", "").is_err());
    assert_eq!(
        p("num_lt", &typed("7", INT)),
        p("num_lt", "7"),
        "a typed literal and a bare integer parse alike"
    );
    assert_eq!(p("datatype", "<http://x>"), p("datatype", "http://x"));

    // An empty decimal body is no number, bare or typed.
    for constant in [".", "+.", "-."]
        .map(str::to_owned)
        .into_iter()
        .chain([typed(".", DEC), typed("", DEC)])
    {
        assert!(
            matches!(
                TermPredicate::parse("num_eq", &constant),
                Err(VortexRdfError::InvalidInput(_))
            ),
            "{constant:?}"
        );
    }

    // Each `num_*` kind parses to its operator over the constant, and a
    // string kind to a text predicate.
    for (kind, op) in [
        ("num_lt", NumOp::Lt),
        ("num_le", NumOp::Le),
        ("num_gt", NumOp::Gt),
        ("num_ge", NumOp::Ge),
        ("num_eq", NumOp::Eq),
        ("num_ne", NumOp::Ne),
    ] {
        assert!(
            matches!(p(kind, "5"), TermPredicate::Num(parsed, Number { .. }) if parsed == op),
            "{kind}"
        );
    }
    assert!(matches!(
        p("contains", "\"a\""),
        TermPredicate::Text(TextPredicate { .. })
    ));

    let (flt_tenth, flt_tie) = (typed("0.1", FLT), typed("16777217", FLT));
    // Every kind but the string ones prints `kind(arg)`, or `kind` when
    // it takes no argument, and that pair parses back to the predicate. A
    // constant prints canonically: a decimal without trailing fractional
    // zeros (a scale-0 one with no fraction), a double or a float in its
    // shortest round-trip form (a float's lexical form rounded to single
    // precision first).
    for (kind, arg, shown) in [
        ("is_literal", "", "is_literal".to_owned()),
        ("is_iri", "", "is_iri".to_owned()),
        ("is_blank", "", "is_blank".to_owned()),
        ("datatype", "<http://x>", "datatype(http://x)".to_owned()),
        ("lang", "en", "lang(en)".to_owned()),
        ("lang_matches", "EN-*", "lang_matches(EN-*)".to_owned()),
        ("num_lt", "1e3", format!("num_lt(\"1000.0\"^^<{DBL}>)")),
        ("num_le", "5.", format!("num_le(\"5\"^^<{DEC}>)")),
        ("num_gt", "-7", format!("num_gt(\"-7\"^^<{INT}>)")),
        ("num_ge", "1.50", format!("num_ge(\"1.5\"^^<{DEC}>)")),
        ("num_eq", "-.5", format!("num_eq(\"-0.5\"^^<{DEC}>)")),
        ("num_ne", "0.25", format!("num_ne(\"0.25\"^^<{DEC}>)")),
        (
            "num_eq",
            flt_tenth.as_str(),
            format!("num_eq(\"0.1\"^^<{FLT}>)"),
        ),
        (
            "num_lt",
            flt_tie.as_str(),
            format!("num_lt(\"16777216.0\"^^<{FLT}>)"),
        ),
    ] {
        let predicate = p(kind, arg);
        assert_eq!(predicate.to_string(), shown, "{kind} {arg:?}");
        let (shown_kind, shown_arg) = match shown.split_once('(') {
            Some((kind, rest)) => (kind, rest.strip_suffix(')').unwrap()),
            None => (shown.as_str(), ""),
        };
        assert_eq!(p(shown_kind, shown_arg), predicate, "{shown} parses back");
    }
}

#[test]
fn string_kinds_parse_and_display_with_their_options() {
    assert_eq!(p("str_prefix", "ab").to_string(), "str_prefix(ab)");
    assert_eq!(
        p("contains", "\"a\\nb\"").to_string(),
        "contains(\"a\\nb\")"
    );
    assert_eq!(
        p("strstarts", "\"b\"@en").to_string(),
        "strstarts(\"b\"@en)"
    );
    assert_eq!(
        p("strends", "<http://x>").to_string(),
        "strends(<not a string>)",
        "an IRI constant is no string"
    );
    let both = TextOptions {
        case: Some(CaseMap::Upper),
        as_str: true,
        ..TextOptions::default()
    };
    assert_eq!(
        TermPredicate::parse_with("contains", "\"b\"", &both)
            .unwrap()
            .to_string(),
        "contains(\"b\" [upper] [str])"
    );
    // A typed `xsd:string` constant is the plain one; the options and
    // the language tag tell predicates apart.
    let xsd_string = format!("\"a\"^^<{XSD}string>");
    assert_eq!(p("contains", &xsd_string), p("contains", "\"a\""));
    assert_ne!(p("contains", "\"a\"@en"), p("contains", "\"a\""));
    assert_ne!(
        TermPredicate::parse_with("contains", "\"a\"", &both).unwrap(),
        p("contains", "\"a\"")
    );
    // `regex` shows its pattern and flags, and the options after them.
    assert_eq!(p("regex", "^a").to_string(), "regex(\"^a\" flags=\"\")");
    let flagged = TextOptions {
        flags: "i".into(),
        case: Some(CaseMap::Lower),
        as_str: true,
    };
    assert_eq!(
        TermPredicate::parse_with("regex", "^a", &flagged)
            .unwrap()
            .to_string(),
        "regex(\"^a\" flags=\"i\" [lower] [str])"
    );
    assert_eq!(p("regex", "a"), p("regex", "a"));
    assert_ne!(p("regex", "a"), p("regex", "b"));
    assert_ne!(
        p("regex", "a"),
        TermPredicate::parse_with(
            "regex",
            "a",
            &TextOptions {
                flags: "i".into(),
                ..TextOptions::default()
            }
        )
        .unwrap()
    );
    // The pattern is raw text, whatever it holds: nothing here refuses it.
    for pattern in ["", "(", "\"a\"^^xsd:string", "[z-a]", "\\"] {
        assert!(
            TermPredicate::parse("regex", pattern).is_ok(),
            "{pattern:?}"
        );
    }
    // A bad escape in a constant is refused; one in a prefix is just text.
    assert!(TermPredicate::parse("contains", "\"a\\q\"").is_err());
    assert!(TermPredicate::parse("str_prefix", "a\\q").is_ok());
    // The message of an unknown kind names the string kinds.
    let message = TermPredicate::parse("nope", "").unwrap_err().to_string();
    assert!(
        message.contains("contains, strstarts, strends, regex"),
        "{message}"
    );
}

/// A string constant is a strict N-Triples spelling: a malformed one is
/// refused at parse time — never accepted only to fail every candidate —
/// and a well-formed one that is no string literal matches nothing.
#[test]
fn string_constants_are_strict_n_triples() {
    let xsd_string = format!("{XSD}string");
    let mut wrong = Vec::new();
    for kind in ["contains", "strstarts", "strends"] {
        for malformed in [
            // A datatype that is no `<iri>`: a prefixed name, an unclosed
            // bracket, nothing at all, a stray bracket.
            "\"a\"^^xsd:string",
            "\"a\"^^<http://www.w3.org/2001/XMLSchema#string",
            "\"a\"^^",
            "\"a\"^^<x>>",
            "\"a\"^^<<x>",
            "\"a\"^^<>>",
            // An IRI that is not `<...>`, and anything that is no term.
            "<http://ex/a",
            "http://ex/a>",
            "<<http://ex/a>>",
            "<a>b>",
            "http://ex/a",
            "a",
            "",
            // A language tag outside `[A-Za-z]+(-[A-Za-z0-9]+)*`.
            "\"a\"@e n",
            "\"a\"@en^^<x>",
            "\"a\"@",
            "\"a\"@-en",
            "\"a\"@en-",
            "\"a\"@en--gb",
            "\"a\"@1en",
            "\"a\"@en_gb",
            "\"a\"@é",
            // A blank node without a valid label.
            "_:",
            "_:a b",
            // Text after the literal, an unterminated literal, a bad
            // escape (in a string constant or in one that is no string).
            "\"a\" ",
            "\"a",
            "\"a\\q\"",
            "\"a\\q\"^^<http://ex/dt>",
        ] {
            if !matches!(
                TermPredicate::parse(kind, malformed),
                Err(VortexRdfError::InvalidInput(_))
            ) {
                wrong.push(format!("{kind} {malformed:?} was not refused"));
            }
        }
        for well_formed in [
            "\"a\"",
            "\"\"",
            "\"a\"@en",
            "\"a\"@en-GB",
            "\"a\"@en-x-1",
            "\"a\"@EN",
            "\"a\\\"@fr\"@en",
            &format!("\"a\"^^<{xsd_string}>"),
            // No string literal: well formed, so it matches nothing.
            &format!("\"4\"^^<{INT}>"),
            "\"a\"^^<http://ex/dt>",
            "<http://ex/a>",
            "<>",
            "_:b0",
            "_:b-0.1",
        ] {
            if let Err(e) = TermPredicate::parse(kind, well_formed) {
                wrong.push(format!("{kind} {well_formed:?} was refused: {e}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    // A prefix is raw text, not a spelling.
    assert!(TermPredicate::parse("str_prefix", "\"a\"^^xsd:string").is_ok());
}

#[test]
fn wide_64_bit_longs_are_undecided() {
    let long = "http://www.w3.org/2001/XMLSchema#long";
    let ulong = "http://www.w3.org/2001/XMLSchema#unsignedLong";
    for op in ["num_lt", "num_gt", "num_le", "num_ge"] {
        assert_eq!(
            p(op, "5").eval(&typed("99999999999999999999", long)),
            Verdict::Unknown,
            "{op}"
        );
        assert_eq!(
            p(op, "5").eval(&typed("-1", ulong)),
            Verdict::Unknown,
            "{op}"
        );
    }
    assert_eq!(p("num_lt", "5").eval(&typed("7", long)), Verdict::False);
    assert_eq!(p("num_lt", "9").eval(&typed("7", ulong)), Verdict::True);
    // Past 64 bits an integer of any type is undecided: Oxigraph holds
    // integers in 64 bits.
    assert_eq!(
        p("num_lt", "5").eval(&typed("99999999999999999999", INT)),
        Verdict::Unknown
    );
}

#[test]
fn lexical_forms_are_read_unescaped() {
    assert_eq!(
        p("num_eq", "5").eval("\"\\u0035\"^^<http://www.w3.org/2001/XMLSchema#integer>"),
        Verdict::True
    );
    // A malformed escape leaves the lexical form unread: undecided, which
    // `=` does not turn into a failure.
    for kind in ["num_lt", "num_eq"] {
        assert_eq!(
            p(kind, "5").eval("\"\\q\"^^<http://www.w3.org/2001/XMLSchema#integer>"),
            Verdict::Unknown,
            "{kind}"
        );
    }
    // A datatype IRI spelled with escapes, which only a foreign writer's
    // file holds, may name a numeric datatype once decoded: it is no type
    // error then, so the numeric kinds leave it undecided.
    for kind in ["num_lt", "num_eq"] {
        assert_eq!(
            p(kind, "9").eval("\"5\"^^<http://www.w3.org/2001/XMLSchema#\\u0069nteger>"),
            Verdict::Unknown,
            "{kind}"
        );
    }
    assert_eq!(p("str_prefix", "a\"").eval("\"a\\\"b\""), Verdict::True);
    assert_eq!(
        p("lang", "en").eval("\"a\\\"@fr\"@en"),
        Verdict::True,
        "escaped \"@ is not the tag"
    );
}

/// The XSD integer types, each with its own bounds.
const INTEGER_TYPES: [&str; 13] = [
    "integer",
    "nonPositiveInteger",
    "negativeInteger",
    "nonNegativeInteger",
    "positiveInteger",
    "long",
    "int",
    "short",
    "byte",
    "unsignedLong",
    "unsignedInt",
    "unsignedShort",
    "unsignedByte",
];

/// The fast path reads `"LEX"^^<xsd:T>` for every numeric `T` without the
/// literal parser, against any constant, wherever `LEX` is in `T`'s grammar
/// (a float's special values included). It leaves the rest to the general
/// path: a lexical form outside the grammar, which an escape may decode into
/// one, another datatype, and a literal without one.
#[test]
fn numeric_spellings_take_the_fast_path() {
    let eighteen = "9".repeat(18);
    let taken = [
        typed("+007", INT),
        typed(&eighteen, INT),
        // Past `i128`, and past an integer type's bounds: undecided.
        typed(&"1".repeat(40), INT),
        typed("256", &format!("{XSD}unsignedByte")),
        typed("0", &format!("{XSD}positiveInteger")),
        // The longest numeric local name.
        typed("5", &format!("{XSD}nonNegativeInteger")),
        typed("5.25", DEC),
        typed("-.5", DEC),
        typed("+5.", DEC),
        typed(&format!("0.{eighteen}"), DEC),
        typed("5", DBL),
        typed("-1.5E-3", DBL),
        typed("INF", DBL),
        typed("NaN", FLT),
    ];
    let declined = [
        typed("5.0", INT),
        typed(".", DEC),
        typed("1e2", DEC),
        typed("\\u0035", INT),
        typed(" 5", INT),
        typed("", INT),
        typed("-", INT),
        typed("5", "http://example.org/ns#int"),
        typed("5", "http://www.w3.org/2001/XMLSchema#\\u0069nteger"),
        typed("5", "http://www.w3.org/2001/XMLSchema#x#integer"),
        typed("5", &format!("{XSD}string")),
        typed("5", &format!("http://example.org/{}", "é".repeat(10))),
        "\"5\"".to_owned(),
        "\"5\"@en".to_owned(),
        "\">".to_owned(),
    ];
    for constant in ["5", "5.5", "5e0"] {
        let number = Number::parse(constant).expect("numeric constant");
        for spelling in &taken {
            let verdict = number.compare_spelling(NumOp::Lt, spelling);
            assert!(verdict.is_some(), "{spelling} {constant}");
        }
        for spelling in &declined {
            let verdict = number.compare_spelling(NumOp::Lt, spelling);
            assert_eq!(verdict, None, "{spelling} {constant}");
        }
    }
}

/// Spellings of every numeric datatype, of others and of none, against
/// integer, decimal and double constants under every operator: the fast path
/// answers exactly the numeric spellings whose lexical form is in their
/// datatype's grammar, and as the general path does.
#[test]
fn the_fast_path_agrees_with_the_general_one() {
    /// The narrowest XSD grammar a lexical form is in: the integer grammar
    /// is within the decimal one, which is within the float one.
    #[derive(Clone, Copy, PartialEq, PartialOrd)]
    enum Grammar {
        Integer,
        Decimal,
        Float,
        Outside,
    }
    use Grammar::{Decimal, Float, Integer, Outside};
    let lexicals = [
        ("0", Integer),
        ("+0", Integer),
        ("-0", Integer),
        ("5", Integer),
        ("+5", Integer),
        ("-3", Integer),
        ("007", Integer),
        ("-007", Integer),
        ("4", Integer),
        ("6", Integer),
        ("-4", Integer),
        ("-2", Integer),
        ("1", Integer),
        ("-1", Integer),
        ("500", Integer),
        ("501", Integer),
        ("127", Integer),
        ("128", Integer),
        ("-128", Integer),
        ("-129", Integer),
        ("255", Integer),
        ("256", Integer),
        ("32767", Integer),
        ("32768", Integer),
        ("-32769", Integer),
        ("65535", Integer),
        ("65536", Integer),
        ("2147483647", Integer),
        ("2147483648", Integer),
        ("-2147483649", Integer),
        ("4294967295", Integer),
        ("4294967296", Integer),
        ("9007199254740993", Integer),
        ("999999999999999999", Integer),
        ("-999999999999999999", Integer),
        ("1000000000000000000", Integer),
        ("-1000000000000000000", Integer),
        ("9223372036854775807", Integer),
        ("-9223372036854775808", Integer),
        ("9223372036854775808", Integer),
        ("18446744073709551615", Integer),
        ("18446744073709551616", Integer),
        ("1180591620717411303424", Integer),
        ("5.0", Decimal),
        ("5.", Decimal),
        (".5", Decimal),
        ("-.5", Decimal),
        ("+.5", Decimal),
        ("-0.0", Decimal),
        ("1.5", Decimal),
        ("1.50", Decimal),
        ("-0.25", Decimal),
        ("500.5", Decimal),
        ("500.50", Decimal),
        ("500.49", Decimal),
        ("-500.5", Decimal),
        (".000000000000000001", Decimal),
        ("-.000000000000000001", Decimal),
        ("99999999.9999999999", Decimal),
        ("0.000000000000000001", Decimal),
        ("0.0000000000000000001", Decimal),
        ("999999999999999999.0", Decimal),
        ("99999999999999999999.5", Decimal),
        ("999999999999999999999.5", Decimal),
        ("1e2", Float),
        ("5.0E0", Float),
        ("-1.5E-3", Float),
        ("1.5e+10", Float),
        ("5.005E2", Float),
        ("1E400", Float),
        ("INF", Float),
        ("-INF", Float),
        ("inf", Float),
        ("NaN", Float),
        ("", Outside),
        ("-", Outside),
        ("+", Outside),
        (".", Outside),
        ("+-5", Outside),
        ("5.5.5", Outside),
        (" 5", Outside),
        ("5 ", Outside),
        ("1e", Outside),
        (".e1", Outside),
        ("\\u0035", Outside),
        ("\u{ff15}", Outside),
        ("0x5", Outside),
        ("5\\\"^^<http://www.w3.org/2001/XMLSchema#integer>", Outside),
    ];
    let xsd_string = format!("{XSD}string");
    let mut spellings: Vec<(String, bool)> = Vec::new();
    for (lexical, grammar) in lexicals {
        for local in INTEGER_TYPES {
            spellings.push((typed(lexical, &format!("{XSD}{local}")), grammar <= Integer));
        }
        spellings.push((typed(lexical, DEC), grammar <= Decimal));
        for datatype in [DBL, FLT] {
            spellings.push((typed(lexical, datatype), grammar <= Float));
        }
        for datatype in [
            xsd_string.as_str(),
            "http://example.org/ns#integer",
            "http://www.w3.org/2001/XMLSchema#\\u0069nteger",
        ] {
            spellings.push((typed(lexical, datatype), false));
        }
        spellings.push((format!("\"{lexical}\""), false));
        spellings.push((format!("\"{lexical}\"@en"), false));
    }
    // Integer and decimal constants within and past the range Oxigraph
    // holds as the spec does, and floats.
    let constants = [
        "0",
        "5",
        "-3",
        "255",
        "-129",
        "2147483648",
        "9223372036854775807",
        "-9223372036854775808",
        "1000000000000000000",
        "999999999999999999",
        "1.5",
        "-0.25",
        "500.5",
        "0.000000000000000001",
        "99999999999999999999.5",
        "\"127\"^^<http://www.w3.org/2001/XMLSchema#byte>",
        "\"5.0\"^^<http://www.w3.org/2001/XMLSchema#decimal>",
        "1e2",
        "1.5E0",
        "\"5\"^^<http://www.w3.org/2001/XMLSchema#float>",
        "\"0.1\"^^<http://www.w3.org/2001/XMLSchema#float>",
        "9223372036854775808",
        "1180591620717411303424",
        "0.0000000000000000001",
        "999999999999999999999.5",
    ];
    let ops = [
        NumOp::Lt,
        NumOp::Le,
        NumOp::Gt,
        NumOp::Ge,
        NumOp::Eq,
        NumOp::Ne,
    ];
    for constant in constants {
        let number = Number::parse(constant).expect("numeric constant");
        for op in ops {
            for (spelling, read) in &spellings {
                let fast = number.compare_spelling(op, spelling);
                assert_eq!(fast.is_some(), *read, "taken: {spelling} {op:?} {constant}");
                if let Some(fast) = fast {
                    let general =
                        on_literal(Kind::Literal, spelling, |lit| number.compare(op, lit));
                    assert_eq!(fast, general, "{spelling} {op:?} {constant}");
                }
            }
        }
    }
}

#[test]
fn kind_verdicts_agree_with_eval() {
    let kinds = KindRanges {
        start: 0,
        default_graph: Some(0),
        literals: 1..3,
        iris: 3..4,
        blanks: 4..5,
        len: 5,
    };
    let spellings = [
        "",
        "\"a\"",
        "\"5\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        "<http://x>",
        "_:b",
    ];
    for (kind, arg) in [
        ("is_iri", ""),
        ("is_literal", ""),
        ("is_blank", ""),
        ("datatype", INT),
        ("lang", "en"),
        ("lang_matches", "*"),
        ("num_lt", "5"),
        ("num_ne", "5"),
        ("str_prefix", "h"),
        ("contains", "\"h\""),
        ("strstarts", "\"h\""),
        ("strends", "\"h\""),
        ("regex", "h"),
        ("regex", "(?=h)"),
    ] {
        let predicate = p(kind, arg);
        for (code, spelling) in spellings.iter().enumerate() {
            if let Some(verdict) = predicate.kind_verdict(kinds.kind_of_code(code as TermCode)) {
                assert_eq!(verdict, predicate.eval(spelling), "{kind} on {spelling}");
            }
        }
    }
}

/// Every spelling up to four characters over the characters that carry a
/// term's structure — quotes, brackets, escapes, `@`, `^`, `_`, `:` and a
/// multi-byte letter — which a foreign writer's dictionary may hold in
/// any kind's range: no predicate panics on one, a string kind never
/// passes one that is no term, and a verdict the kind alone gives is the
/// one `eval` gives.
#[test]
fn malformed_spellings_never_panic() {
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
    assert_eq!(spellings.len(), 11_111);

    let string_kinds = [
        ("str_prefix", "a"),
        ("str_prefix", ""),
        ("contains", "\"a\""),
        ("contains", "\"\""),
        ("contains", "\"é\"@en"),
        ("strstarts", "\"a\""),
        (
            "strends",
            "\"a\"^^<http://www.w3.org/2001/XMLSchema#string>",
        ),
        ("strends", "<http://x>"),
        ("regex", "a"),
        ("regex", "^$"),
        ("regex", r"\w$"),
        ("regex", "(?=a)"),
    ];
    let options = [
        TextOptions::default(),
        TextOptions {
            as_str: true,
            ..TextOptions::default()
        },
        TextOptions {
            case: Some(CaseMap::Lower),
            ..TextOptions::default()
        },
        TextOptions {
            as_str: true,
            case: Some(CaseMap::Upper),
            ..TextOptions::default()
        },
    ];
    let mut predicates: Vec<TermPredicate> = string_kinds
        .iter()
        .flat_map(|&(kind, arg)| {
            options
                .iter()
                .map(move |o| TermPredicate::parse_with(kind, arg, o).unwrap())
        })
        .collect();
    predicates.extend(
        [
            ("is_literal", ""),
            ("is_iri", ""),
            ("is_blank", ""),
            ("datatype", INT),
            ("lang", "en"),
            ("lang", ""),
            ("lang_matches", "*"),
            ("lang_matches", "en"),
            ("num_lt", "5"),
            ("num_eq", "5"),
            ("num_ne", "5"),
            ("num_ge", "4.5"),
            (
                "num_gt",
                "\"0.1\"^^<http://www.w3.org/2001/XMLSchema#float>",
            ),
        ]
        .map(|(kind, arg)| p(kind, arg)),
    );
    for predicate in &predicates {
        for spelling in &spellings {
            let verdict = predicate.eval(spelling);
            if let Some(by_kind) = predicate.kind_verdict(kind_of(spelling)) {
                assert_eq!(by_kind, verdict, "{predicate} on {spelling:?}");
            }
            if matches!(predicate, TermPredicate::Text(_))
                && !spelling.starts_with('"')
                && verdict == Verdict::True
            {
                // Beside literals, only an IRI under `STR()` has a text:
                // whatever else passes must be spelled `<…>`.
                assert!(
                    spelling.starts_with('<') && spelling.ends_with('>'),
                    "{predicate} passed {spelling:?}"
                );
            }
        }
    }

    // The kinds that read a literal's parts leave a literal spelling that
    // does not parse undecided; an IRI or a blank node is no literal.
    for predicate in [
        p("datatype", INT),
        p("lang", "en"),
        p("lang_matches", "*"),
        p("num_eq", "5"),
    ] {
        for spelling in ["\"abc", "\"abc\"^^", "\"abc\"^^xsd:integer"] {
            assert_eq!(
                predicate.eval(spelling),
                Verdict::Unknown,
                "{predicate} on {spelling:?}"
            );
        }
        for spelling in ["<http://x>", "_:b"] {
            assert_eq!(
                predicate.eval(spelling),
                Verdict::False,
                "{predicate} on {spelling:?}"
            );
        }
    }
}

#[test]
fn as_str_kind_verdicts_agree_with_eval() {
    let kinds = KindRanges {
        start: 0,
        default_graph: Some(0),
        literals: 1..3,
        iris: 3..4,
        blanks: 4..5,
        len: 5,
    };
    let spellings = [
        "",
        "\"a\"",
        "\"5\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        "<http://x>",
        "_:b",
    ];
    for options in [
        TextOptions {
            as_str: true,
            ..TextOptions::default()
        },
        TextOptions {
            as_str: true,
            case: Some(CaseMap::Lower),
            ..TextOptions::default()
        },
    ] {
        for (kind, arg) in [
            ("str_prefix", "b"),
            ("contains", "\"b\""),
            ("strstarts", "\"b\""),
            ("strends", "\"b\""),
            ("regex", "b"),
            ("regex", "(?=b)"),
        ] {
            let predicate = TermPredicate::parse_with(kind, arg, &options).unwrap();
            for (code, spelling) in spellings.iter().enumerate() {
                if let Some(verdict) = predicate.kind_verdict(kinds.kind_of_code(code as TermCode))
                {
                    assert_eq!(
                        verdict,
                        predicate.eval(spelling),
                        "{kind} {options:?} on {spelling}"
                    );
                }
            }
        }
    }
}

/// The members the conjunction tests combine: numeric comparisons (one
/// passing IRIs, the others failing them), a kind, a language tag, a
/// datatype and a regex outside the decided subset.
fn conjunction_members() -> Vec<TermPredicate> {
    vec![
        p("num_lt", "10"),
        p("num_gt", "5"),
        p("num_ne", "5"),
        p("is_iri", ""),
        p("lang", "en"),
        p("datatype", INT),
        p("regex", "(?=h)"),
    ]
}

/// The three-valued conjunction of `verdicts`: false when one is, else
/// undecided when one is, else true.
fn conjunction(verdicts: impl IntoIterator<Item = Verdict>) -> Verdict {
    verdicts
        .into_iter()
        .fold(Verdict::True, |acc, verdict| match (acc, verdict) {
            (Verdict::False, _) | (_, Verdict::False) => Verdict::False,
            (Verdict::Unknown, _) | (_, Verdict::Unknown) => Verdict::Unknown,
            (Verdict::True, Verdict::True) => Verdict::True,
        })
}

#[test]
fn all_is_the_three_valued_conjunction() {
    let members = conjunction_members();
    let mut corpus: Vec<String> = ["3", "5", "7", "12", "99999999999999999999", "x"]
        .iter()
        .map(|lex| typed(lex, INT))
        .collect();
    corpus.extend([
        typed("7.5", DEC),
        "\"a\"".to_owned(),
        "\"h\"@en".to_owned(),
        "\"a\"@fr".to_owned(),
        "<http://x>".to_owned(),
        "_:b".to_owned(),
        String::new(),
    ]);
    let mut seen = Vec::new();
    for a in &members {
        for b in &members {
            let pair = TermPredicate::All(vec![a.clone(), b.clone()]);
            for spelling in &corpus {
                let got = pair.eval(spelling);
                let want = conjunction([a.eval(spelling), b.eval(spelling)]);
                assert_eq!(got, want, "{pair} on {spelling:?}");
                if !seen.contains(&got) {
                    seen.push(got);
                }
            }
            for c in &members {
                let flat = TermPredicate::All(vec![a.clone(), b.clone(), c.clone()]);
                let nested = TermPredicate::All(vec![pair.clone(), c.clone()]);
                for spelling in &corpus {
                    let want = conjunction([a, b, c].map(|m| m.eval(spelling)));
                    assert_eq!(flat.eval(spelling), want, "{flat} on {spelling:?}");
                    assert_eq!(nested.eval(spelling), want, "{nested} on {spelling:?}");
                }
            }
        }
    }
    assert_eq!(seen.len(), 3, "the corpus reaches every verdict: {seen:?}");
    // The empty conjunction holds on every term; no predicate speaks of the
    // default graph's name.
    let empty = TermPredicate::All(Vec::new());
    for spelling in &corpus {
        let want = if spelling.is_empty() {
            Verdict::Unknown
        } else {
            Verdict::True
        };
        assert_eq!(empty.eval(spelling), want, "all() on {spelling:?}");
    }
}

#[test]
fn all_kind_verdicts_agree_with_eval() {
    let kinds = KindRanges {
        start: 0,
        default_graph: Some(0),
        literals: 1..3,
        iris: 3..4,
        blanks: 4..5,
        len: 5,
    };
    let spellings = [
        "",
        "\"a\"",
        "\"5\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        "<http://x>",
        "_:b",
    ];
    let as_str = TextOptions {
        as_str: true,
        ..TextOptions::default()
    };
    let prefix = TermPredicate::parse_with("str_prefix", "h", &as_str).unwrap();
    let mut members = conjunction_members();
    members.extend([prefix.clone(), p("is_blank", "")]);
    for a in &members {
        for b in &members {
            let pair = TermPredicate::All(vec![a.clone(), b.clone()]);
            for (code, spelling) in spellings.iter().enumerate() {
                if let Some(verdict) = pair.kind_verdict(kinds.kind_of_code(code as TermCode)) {
                    assert_eq!(verdict, pair.eval(spelling), "{pair} on {spelling}");
                }
            }
        }
    }
    // A member failing a kind fails the conjunction there; members all
    // decided by the kind decide it; any member reading the spelling reads
    // it. A `STR()` prefix's code range decides no conjunction.
    let all = |members: &[&TermPredicate]| {
        TermPredicate::All(members.iter().map(|&m| m.clone()).collect())
    };
    let (num_lt, num_ne, is_iri) = (p("num_lt", "5"), p("num_ne", "5"), p("is_iri", ""));
    for (conjunction, kind, want) in [
        (
            all(&[&is_iri, &num_lt]),
            Kind::Literal,
            Some(Verdict::False),
        ),
        (all(&[&num_ne, &is_iri]), Kind::Iri, Some(Verdict::True)),
        (all(&[&num_ne, &num_lt]), Kind::Iri, Some(Verdict::False)),
        (all(&[&is_iri, &prefix]), Kind::Iri, None),
        (
            all(&[&p("is_blank", ""), &prefix]),
            Kind::Blank,
            Some(Verdict::Unknown),
        ),
        (all(&[&num_lt]), Kind::Literal, None),
        (all(&[]), Kind::Literal, Some(Verdict::True)),
        (all(&[]), Kind::Other, Some(Verdict::Unknown)),
    ] {
        assert_eq!(
            conjunction.kind_verdict(kind),
            want,
            "{conjunction} on {kind:?}"
        );
    }
    assert_eq!(all(&[&prefix]).iri_prefix(), None);
}

#[test]
fn all_displays_its_members() {
    let pair = TermPredicate::All(vec![p("num_lt", "10"), p("is_iri", "")]);
    assert_eq!(
        pair.to_string(),
        format!("all(num_lt(\"10\"^^<{INT}>), is_iri)")
    );
}

#[test]
fn code_kind_verdicts_are_each_codes_kind_verdict() {
    // Every kind, the default graph's code and the gaps between the ranges.
    let kinds = KindRanges {
        start: 0,
        default_graph: Some(0),
        literals: 1..3,
        iris: 4..6,
        blanks: 7..8,
        len: 9,
    };
    let as_str = TextOptions {
        as_str: true,
        ..TextOptions::default()
    };
    let mut predicates = conjunction_members();
    predicates.extend([
        TermPredicate::parse_with("str_prefix", "h", &as_str).unwrap(),
        p("is_literal", ""),
        p("is_blank", ""),
    ]);
    predicates.push(TermPredicate::All(predicates.clone()));
    predicates.push(TermPredicate::All(vec![p("num_ne", "5"), p("lang", "en")]));
    predicates.push(TermPredicate::All(vec![]));
    for predicate in &predicates {
        let verdict_of = predicate.code_kind_verdicts(&kinds);
        for code in kinds.start..kinds.len {
            let want = predicate.kind_verdict(kinds.kind_of_code(code));
            assert_eq!(verdict_of(code), want, "{predicate} on code {code}");
        }
    }
}
