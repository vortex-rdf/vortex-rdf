//! Terms for the tests of the order and of what is built on it.

use super::key::cmp_terms;

const XSD: &str = "http://www.w3.org/2001/XMLSchema#";

/// Spellings of every class and of both parts of a section, with texts that
/// share their first bytes, escapes, and values spelled more than one way.
pub(crate) fn mixed_terms() -> Vec<String> {
    let typed = |lexical: &str, local: &str| format!("\"{lexical}\"^^<{XSD}{local}>");
    let usd = |lexical: &str| format!("\"{lexical}\"^^<http://example.org/USD>");
    let mut terms: Vec<String> = [
        "",
        "\"\"",
        "\"a\"",
        "\"a\\tb\"",
        "\"a\\q\"",
        "\"A\"",
        "\"\\u0041\"",
        "\"a\\u0000\"",
        "\"abcdefghijklmnopqrstuvwxyz\"",
        "\"abcdefghijklmnopqrstuvwxy\"",
        "\"abcdefghijklmnop\"",
        "\"abcdefghijklmnop\\n\"",
        "\"a\"^^<http://www.w3.org/2001/XMLSchema#string>",
        "\"a\"@en",
        "\"a\"@EN",
        "\"b\"@en",
        "\"b\"@en-GB",
        "\"a\"@fr",
        "\"a\"@",
        "\"x",
        "\"a\"^^nope",
        "<a>",
        "<a",
        "<a!>",
        "<a#b>",
        "<",
        "<>",
        "<http://example.org/a/very/long/path/1>",
        "<http://example.org/a/very/long/path/10>",
        "<http://example.org/a/very/long/path/2>",
        "_:a",
        "_:a1",
        "_",
        "foreign",
        "foreign and long enough to share sixteen bytes",
        "foreign and long enough to share sixteen bytes too",
        "\u{1F600}",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    terms.extend(
        [
            ("1", "integer"),
            ("01", "integer"),
            ("+1", "integer"),
            ("-1", "integer"),
            ("10", "integer"),
            ("9", "integer"),
            ("99999999999999999999", "integer"),
            ("x", "integer"),
            ("1", "int"),
            ("1.0", "decimal"),
            ("1", "decimal"),
            ("0.5", "decimal"),
            ("-0.5", "decimal"),
            ("1.5", "float"),
            ("1.5E0", "float"),
            ("NaN", "float"),
            ("-0", "double"),
            ("0", "double"),
            ("-1.0E3", "double"),
            ("INF", "double"),
            ("true", "boolean"),
            ("1", "boolean"),
            ("false", "boolean"),
            ("maybe", "boolean"),
            ("2008-01-01", "date"),
            ("2007-12-31", "date"),
            ("2008-01-01T00:00:00Z", "dateTime"),
            ("2008", "gYear"),
            ("1999", "gYear"),
        ]
        .into_iter()
        .map(|(lexical, local)| typed(lexical, local)),
    );
    terms.extend([usd("1"), usd("1.0"), usd("10"), usd("9.5"), usd("one")]);
    terms.extend(dates());
    terms.extend(datetimes());
    terms
}

/// `xsd:dateTime` literals in the order their codes take: without a
/// timezone, three of a value and two of none, then with one, five of a
/// value, four of them one instant, and one of none.
pub(crate) fn datetimes() -> Vec<String> {
    [
        "2008-06-19T24:00:00",
        "2008-06-20T00:00:00",
        "2008-06-20T00:00:01",
        "2008-06-20T00:00:00.1234567",
        "yesterday",
        "2008-06-20T00:00:00+14:00",
        "2008-06-20T00:00:00+00:00",
        "2008-06-20T00:00:00-00:00",
        "2008-06-20T00:00:00Z",
        "2008-06-20T02:00:00+02:00",
        "2008-06-20T00:00:00.1234567Z",
    ]
    .map(|lexical| format!("\"{lexical}\"^^<{XSD}dateTime>"))
    .into()
}

/// The values of [`datetimes`], by code: what the `datetime` column holds
/// for each and what the `tz_offset` column does.
pub(crate) const DATETIME_CELLS: [(Option<i64>, Option<i16>); 11] = [
    (Some(1_213_920_000_000_000), None),
    (Some(1_213_920_000_000_000), None),
    (Some(1_213_920_001_000_000), None),
    (None, None),
    (None, None),
    (Some(1_213_869_600_000_000), Some(840)),
    (Some(1_213_920_000_000_000), Some(0)),
    (Some(1_213_920_000_000_000), Some(0)),
    (Some(1_213_920_000_000_000), Some(0)),
    (Some(1_213_920_000_000_000), Some(120)),
    (None, None),
];

/// `xsd:date` literals in the order their codes take: without a timezone,
/// two of a value and two of none, then with one, four of a value, by their
/// first moments, and one of none. The first two with a timezone start at
/// one moment on two days, and the third is of an earlier day than the
/// second.
pub(crate) fn dates() -> Vec<String> {
    [
        "2008-06-19",
        "2008-06-20",
        "2008-06-31",
        "5881580-07-12",
        "2008-06-19-10:00",
        "2008-06-20+14:00",
        "2008-06-19-12:00",
        "2008-06-20Z",
        "5881580-07-12Z",
    ]
    .map(|lexical| format!("\"{lexical}\"^^<{XSD}date>"))
    .into()
}

/// The values of [`dates`], by code: what the `date` column holds for each
/// and what the `tz_offset` column does.
pub(crate) const DATE_CELLS: [(Option<i32>, Option<i16>); 9] = [
    (Some(14_049), None),
    (Some(14_050), None),
    (None, None),
    (None, None),
    (Some(14_049), Some(-600)),
    (Some(14_050), Some(840)),
    (Some(14_049), Some(-720)),
    (Some(14_050), Some(0)),
    (None, None),
];

/// The lexical form of the `i`th of a run of ascending days: the first 28
/// of each month from 2000 on.
pub(crate) fn day(i: usize) -> String {
    let (year, month, of_month) = (2000 + i / 336, i / 28 % 12 + 1, i % 28 + 1);
    format!("{year}-{month:02}-{of_month:02}")
}

/// `n` `xsd:date` literals with a timezone, in code order: each
/// [`day`] at `+14:00`, `Z` and `-12:00`, whose last starts after the next
/// day's first, so that the days descend where the first moments ascend.
pub(crate) fn zoned_days(n: usize) -> Vec<String> {
    let zoned = |i: usize| {
        let timezone = ["+14:00", "Z", "-12:00"][i % 3];
        format!("\"{}{timezone}\"^^<{XSD}date>", day(i / 3))
    };
    in_order((0..n).map(zoned).collect())
}

/// About `n` distinct spellings drawn from every class by a fixed sequence,
/// in no order: numbers with and without leading zeros, texts one a prefix
/// of another, escapes, several tags and datatypes.
pub(crate) fn generated_terms(n: usize, seed: u64) -> Vec<String> {
    let mut state = seed;
    let mut next = |bound: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % bound
    };
    let tags = ["en", "en-GB", "fr", "de", "zh-Hant"];
    let mut terms: Vec<String> = (0..n)
        .map(|_| {
            let v = next(2_000) as i64 - 1_000;
            let w = next(300);
            match next(16) {
                0 => format!("\"{v}\"^^<{XSD}integer>"),
                1 => format!("\"{v:05}\"^^<{XSD}integer>"),
                2 => format!("\"{v}.{w}\"^^<{XSD}decimal>"),
                3 => format!("\"{v}.{w}E{}\"^^<{XSD}double>", next(5)),
                4 => format!("\"{v}.5\"^^<{XSD}float>"),
                5 => format!("\"w{w}\""),
                6 => format!("\"line\\n{w}\""),
                7 => format!("\"w{w}\"@{}", tags[next(5) as usize]),
                8 => format!("\"{v}.{w}\"^^<http://example.org/USD>"),
                9 => format!("\"about {w}\"^^<http://example.org/USD>"),
                10 => format!("\"20{:02}-01-{:02}\"^^<{XSD}date>", w % 30, 1 + w % 28),
                11 => format!("<http://example.org/{w}>"),
                12 => format!("<http://example.org/resource/{v}/x{w}>"),
                13 => format!("_:b{w}"),
                14 => format!(
                    "\"{}\"^^<{XSD}boolean>",
                    ["true", "false", "1", "0", "no"][w as usize % 5]
                ),
                _ => String::new(),
            }
        })
        .collect();
    terms.sort_unstable();
    terms.dedup();
    // Out of byte order and out of the dictionary's.
    let len = terms.len();
    for at in 0..len {
        terms.swap(at, (at * 7919 + 13) % len);
    }
    terms
}

/// `n` strings and language-tagged strings of up to some 700 bytes, in no
/// order: many begin with the same words, for a few bytes or for hundreds,
/// some are the start of another, and escapes stand among the words.
pub(crate) fn long_texts(n: usize) -> Vec<String> {
    let words = [
        "the ",
        "product ",
        "a review of ",
        "\\n",
        "\\\"quoted\\\" ",
        "caf\u{e9} ",
        "back\\\\slash ",
        "\\u00e9t\\u00e9 ",
        "\u{1F600}",
        "x",
    ];
    let suffixes = [
        "",
        "@en",
        "@en-GB",
        "^^<http://www.w3.org/2001/XMLSchema#string>",
    ];
    (0..n)
        .map(|i| {
            // The first words all share, a few of a kind, then its own.
            let shared = words[..3].iter().cycle().take([0, 4, 30, 60][i % 4]);
            let kind = (0..i / 4 % 8).map(|at| &words[(i / 32 + at) % words.len()]);
            let own = (0..i % 11).map(|at| &words[(i / 7 + at * 3) % words.len()]);
            let text: String = shared.chain(kind).chain(own).copied().collect();
            format!("\"{text}\"{}", suffixes[i / 3 % suffixes.len()])
        })
        .collect()
}

/// `terms` in the dictionary's order, each once.
pub(crate) fn in_order(mut terms: Vec<String>) -> Vec<String> {
    terms.sort_by(|a, b| cmp_terms(a, b));
    terms.dedup();
    terms
}
