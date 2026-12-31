//! Fixtures shared by the engine tests and the `fixtures` example: a deterministic quad set and the stores
//! built from it, one per layout and index set; and the filter tests' stores, cases and reference answers.
#![allow(dead_code)]

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
use std::ops::Range;

use futures::stream;
use vortex_rdf_core::io::quads_stream_to_vortex_file;
use vortex_rdf_core::{
    CaseMap, CodeValues, FilterRanges, IndexType, LayoutStrategy, Probe, RawQuad, TermPredicate,
    TextOptions, TypeSectionMap, ValueColumn, VortexRdfStore,
};
use vortex_rdf_jni::engine::Store;
use vortex_rdf_jni::payload::{Limits, Payload};
use vortex_rdf_jni::streams::TermStream;

pub type Quad = [String; 4];

/// Spellings that are hard to carry across JNI: escapes (tab, quote, backslash, NUL and another control
/// character), characters outside the BMP in a literal and in an IRI, BMP characters of two and three UTF-8
/// bytes, a zero-width space, a region language tag, a blank object, and what stands in for half a surrogate pair:
/// the '?' Java encodes, and the three U+FFFD that decoding its modified UTF-8 gives.
const SPELLINGS: &[[&str; 4]] = &[
    [
        "<http://example.org/s1>",
        "<http://example.org/p0>",
        "\"tab\\there \\\"q\\\" back\\\\slash\"",
        "",
    ],
    [
        "<http://example.org/s2>",
        "<http://example.org/p0>",
        "\"astral \u{1F600} \u{10348} end\"@en-gb",
        "<http://example.org/g1>",
    ],
    [
        "<http://example.org/s3>",
        "<http://example.org/p1>",
        "\"bmp é ß 中文 \u{200B}\"",
        "",
    ],
    [
        "<http://example.org/é/s7>",
        "<http://example.org/p1>",
        "_:b1",
        "<http://example.org/g/\u{1F600}>",
    ],
    [
        "<http://example.org/s4>",
        "<http://example.org/p2>",
        "\"nul \\u0000 ctl \\u0001\"",
        "<http://example.org/g2>",
    ],
    [
        "<http://example.org/s5>",
        "<http://example.org/p2>",
        "\"asked? lost \u{FFFD}\u{FFFD}\u{FFFD}\"",
        "",
    ],
];

/// `count` quads over named and blank subjects, IRI, blank and literal objects (plain, language-tagged,
/// typed, with non-BMP characters) and three graphs, the default one included, then the [`SPELLINGS`].
pub fn quads(count: usize) -> Vec<Quad> {
    let mut seen = BTreeSet::new();
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = |n: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % n
    };
    while seen.len() < count {
        let s = match next(8) {
            0 => format!("_:b{}", next(4)),
            _ => format!("<http://example.org/s{}>", next(30)),
        };
        let p = format!("<http://example.org/p{}>", next(5));
        let o = match next(6) {
            0 => format!("<http://example.org/s{}>", next(30)),
            1 => format!("\"plain {}\"", next(20)),
            2 => format!("\"tagged {}\"@en", next(10)),
            3 => format!(
                "\"{}\"^^<http://www.w3.org/2001/XMLSchema#integer>",
                next(15)
            ),
            4 => format!("\"emoji \u{1F600} {}\"", next(6)),
            _ => format!("_:b{}", next(4)),
        };
        let g = match next(3) {
            0 => String::new(),
            1 => "<http://example.org/g1>".to_string(),
            _ => "<http://example.org/g2>".to_string(),
        };
        let q = RawQuad::canonical(&s, &p, &o, &g).expect("canonical quad");
        seen.insert([q.s, q.p, q.o, q.g]);
    }
    for [s, p, o, g] in SPELLINGS {
        let q = RawQuad::canonical(s, p, o, g).expect("canonical quad");
        seen.insert([q.s, q.p, q.o, q.g]);
    }
    seen.into_iter().collect()
}

pub struct Built {
    /// The store's name, and its file's: `<name>.vortex`.
    pub name: &'static str,
    pub layout: LayoutStrategy,
    pub indexes: Vec<IndexType>,
}

pub fn builds() -> Vec<Built> {
    vec![
        Built {
            name: "dictionary",
            layout: LayoutStrategy::Dictionary,
            indexes: vec![],
        },
        Built {
            name: "copy",
            layout: LayoutStrategy::Dictionary,
            indexes: vec![IndexType::SecondaryByCopy],
        },
        Built {
            name: "reference",
            layout: LayoutStrategy::Dictionary,
            indexes: vec![IndexType::SecondaryByReference],
        },
        Built {
            name: "default",
            layout: LayoutStrategy::Default,
            indexes: vec![],
        },
        Built {
            name: "typed",
            layout: LayoutStrategy::TypedObject,
            indexes: vec![],
        },
    ]
}

/// The quads as an N-Quads document, one a line, in their order: the spellings are its terms.
pub fn nquads(quads: &[Quad]) -> String {
    quads
        .iter()
        .map(|[s, p, o, g]| format!("{s} {p} {o} {g} .\n"))
        .collect()
}

/// Writes the store and returns its path.
pub fn write(dir: &std::path::Path, built: &Built, quads: &[Quad]) -> String {
    let path = dir.join(format!("{}.vortex", built.name));
    let raw: Vec<_> = quads
        .iter()
        .map(|q| {
            Ok(RawQuad {
                s: q[0].clone(),
                p: q[1].clone(),
                o: q[2].clone(),
                g: q[3].clone(),
            })
        })
        .collect();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(quads_stream_to_vortex_file(
            stream::iter(raw),
            &path,
            built.layout,
            built.indexes.clone(),
        ))
        .expect("write the store");
    path.to_str().unwrap().to_string()
}

/// The reference reads' runtime and the stores they opened, by path and residency.
struct Reference {
    runtime: tokio::runtime::Runtime,
    opened: RefCell<HashMap<(String, bool), VortexRdfStore>>,
}

thread_local! {
    /// One [`Reference`] per test thread: opening a store costs far more than reading a small one, and each
    /// test writes its paths once, in its own temporary directory.
    static REFERENCE: Reference = Reference {
        runtime: tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap(),
        opened: RefCell::new(HashMap::new()),
    };
}

/// `read` of the store at `path`, opened through core once per test thread and residency, on the reference
/// runtime.
fn with_reference<T>(
    path: &str,
    in_memory: bool,
    read: impl FnOnce(&tokio::runtime::Runtime, VortexRdfStore) -> T,
) -> T {
    REFERENCE.with(|Reference { runtime, opened }| {
        let store = opened
            .borrow_mut()
            .entry((path.to_string(), in_memory))
            .or_insert_with(|| {
                runtime
                    .block_on(async {
                        if in_memory {
                            VortexRdfStore::from_file_in_memory(path).await
                        } else {
                            VortexRdfStore::from_file(path).await
                        }
                    })
                    .expect("open the store")
            })
            .clone();
        read(runtime, store)
    })
}

/// The rows a pattern matches, read one `String` per term as the bindings read them before the packed
/// transfer: a Dictionary store's matched codes decoded a column at a time, the matched quads' terms
/// otherwise. The tests' reference for the rows the engine hands over, their order included.
pub fn reference_quads(path: &str, in_memory: bool, pattern: [Option<&str>; 4]) -> Vec<Quad> {
    with_reference(path, in_memory, |runtime, store| {
        runtime.block_on(async {
            let view = store
                .run_probe(&probe(pattern))
                .await
                .expect("run the probe");
            if let Some(dict) = store.dict_reader()
                && view.is_code_view()
            {
                let columns = view.code_columns_gathered().await.expect("gather codes");
                let mut decoded = Vec::with_capacity(4);
                for column in &columns {
                    decoded.push(dict.decode_many(column).await.expect("decode a column"));
                }
                return (0..decoded[0].len())
                    .map(|row| {
                        std::array::from_fn(|i| {
                            decoded[i][row]
                                .clone()
                                .expect("a matched row holds a code outside the dictionary")
                        })
                    })
                    .collect();
            }
            view.shared_quads_vec()
                .await
                .expect("read the quads")
                .iter()
                .map(|q| {
                    [
                        q.s.to_string(),
                        q.p.to_string(),
                        q.o.to_string(),
                        q.g.to_string(),
                    ]
                })
                .collect()
        })
    })
}

/// The scan's `rows` in the order `built`'s store at `path` holds its base rows, `(s, p, o, g)`: by the terms'
/// codes under the Dictionary layout, which rank a term by its type and then its value, and by their spellings,
/// as the scan's set is sorted, under any other.
pub fn in_base_order(path: &str, built: &Built, rows: BTreeSet<Quad>) -> Vec<Quad> {
    let mut rows: Vec<Quad> = rows.into_iter().collect();
    if built.layout == LayoutStrategy::Dictionary {
        let store = Store::open(path, false).expect("open the store");
        let code = |term: &String| store.encode(term).unwrap().expect("a stored term");
        rows.sort_by_cached_key(|quad| quad.each_ref().map(code));
    }
    rows
}

/// The row-count and distinct-count hints of a probe's view as core gives them:
/// [`VortexRdfStore::probe_statistics`]. The tests' reference for the statistics the engine hands over.
pub fn reference_statistics(
    path: &str,
    in_memory: bool,
    probe: &Probe,
) -> (
    vortex_rdf_core::RowCountHint,
    [Option<vortex_rdf_core::DistinctCountHint>; 4],
) {
    with_reference(path, in_memory, |runtime, store| {
        let stats = runtime
            .block_on(store.probe_statistics(probe))
            .expect("the probe's statistics");
        (stats.rows, stats.distinct_counts)
    })
}

/// The chunk limits the Java side reads with: `Payload.java`'s `CHUNK_ROWS`, `CHUNK_BYTES` and `LARGE_TERM`.
pub const JAVA_LIMITS: Limits = Limits {
    rows: 65_536,
    chunk_bytes: 16 << 20,
    large_term: 1 << 20,
};

/// The term at `position` of a payload, read as `Payload.java` reads it; `None` for a lookup's miss.
pub fn term(payload: &Payload, position: usize) -> Option<&str> {
    match payload.terms[position] {
        -1 => None,
        large if large < 0 => Some(&payload.large[(-2 - large) as usize]),
        k => {
            let k = 2 * k as usize;
            let bytes = &payload.text[payload.bounds[k] as usize..payload.bounds[k + 1] as usize];
            Some(std::str::from_utf8(bytes).expect("a term's bounds hold whole characters"))
        }
    }
}

/// A payload's rows, four positions each, spelled through [`term`].
pub fn payload_rows(payload: &Payload) -> Vec<Quad> {
    let positions = payload.positions();
    assert_eq!(positions % 4, 0, "{positions} positions");
    (0..positions / 4)
        .map(|row| {
            std::array::from_fn(|c| {
                term(payload, 4 * row + c)
                    .expect("a row position holds a term")
                    .to_string()
            })
        })
        .collect()
}

/// Every row a term stream opened with `limits` sends, each payload holding whole rows, at least one and at
/// most `limits.rows`; checks that an ended stream stays ended.
pub fn drain(mut stream: TermStream, limits: Limits) -> Vec<Quad> {
    let mut rows = Vec::new();
    while let Some(payload) = stream.next_payload().expect("read a payload") {
        let held = payload.positions() / 4;
        assert!((1..=limits.rows).contains(&held), "{held} rows");
        rows.extend(payload_rows(&payload));
    }
    assert!(
        stream.next_payload().expect("read past the end").is_none(),
        "an ended stream stays ended"
    );
    rows
}

/// The quads matching a pattern of spellings, by scan.
pub fn scan(quads: &[Quad], pattern: &[Option<&str>; 4]) -> BTreeSet<Quad> {
    quads
        .iter()
        .filter(|q| {
            pattern
                .iter()
                .zip(q.iter())
                .all(|(want, have)| want.is_none_or(|w| w == have))
        })
        .cloned()
        .collect()
}

/// Patterns: every subset of positions bound to a stored quad's own terms, for a spread of stored quads, plus
/// a pattern per position bound to a well-formed term no quad holds.
pub fn patterns(quads: &[Quad]) -> Vec<[Option<String>; 4]> {
    let mut out = Vec::new();
    for quad in quads.iter().step_by(29) {
        for mask in 0..16u8 {
            out.push(std::array::from_fn(|i| {
                (mask & (1 << i) != 0).then(|| quad[i].clone())
            }));
        }
    }
    let absent = [
        "<http://example.org/absent>",
        "<http://example.org/absent>",
        "<http://example.org/absent>",
        "<http://example.org/absent>",
    ];
    for i in 0..4 {
        out.push(std::array::from_fn(|j| {
            (i == j).then(|| absent[j].to_string())
        }));
    }
    out
}

pub fn as_refs(pattern: &[Option<String>; 4]) -> [Option<&str>; 4] {
    std::array::from_fn(|i| pattern[i].as_deref())
}

/// The probe of a pattern of spellings, with no narrowing.
pub fn probe(pattern: [Option<&str>; 4]) -> Probe {
    let [s, p, o, g] = pattern;
    Probe::parse(s, p, o, g).expect("parse the pattern")
}

// ---- the filter tests' stores, cases and reference answers ----

/// XML Schema's namespace, of the filter fixtures' datatypes.
pub const XSD: &str = "http://www.w3.org/2001/XMLSchema#";

/// The quads of the store Python's `filter_codes_all` tests read (`numbers`): integers on both sides of their
/// bounds, numbers of other datatypes, an integer past 64 bits, an ill-typed one, strings, tagged literals, IRIs
/// and a blank node, each the object of a predicate of its own, in the default graph.
pub fn number_quads() -> Vec<Quad> {
    let mut objects: Vec<String> = (-3..40)
        .map(|i| format!("\"{i}\"^^<{XSD}integer>"))
        .collect();
    objects.extend([
        format!("\"7.5\"^^<{XSD}decimal>"),
        format!("\"1e1\"^^<{XSD}double>"),
        format!("\"12\"^^<{XSD}int>"),
        format!("\"99999999999999999999\"^^<{XSD}integer>"),
        format!("\"x\"^^<{XSD}integer>"),
    ]);
    objects.extend(
        [
            "\"abc\"",
            "\"abc\"@en",
            "\"Abc\"@en-us",
            "<http://ex.org/o1>",
            "<http://ex.org/zz>",
            "_:b0",
        ]
        .map(String::from),
    );
    objects
        .into_iter()
        .enumerate()
        .map(|(i, o)| {
            [
                "<http://ex.org/s>".to_string(),
                format!("<http://ex.org/p{i}>"),
                o,
                String::new(),
            ]
        })
        .collect()
}

/// The quads of the store Python's `filter_codes` tests read (`conftest.py`'s `FIXTURE_NT`): names, one
/// language-tagged, an integer and a blank node, in the default graph.
pub fn people_quads() -> Vec<Quad> {
    let name = "<http://xmlns.com/foaf/0.1/name>";
    let age = "\"42\"^^<http://www.w3.org/2001/XMLSchema#integer>";
    [
        ["<http://ex.org/alice>", name, "\"Alice\""],
        [
            "<http://ex.org/alice>",
            "<http://xmlns.com/foaf/0.1/knows>",
            "<http://ex.org/bob>",
        ],
        ["<http://ex.org/bob>", name, "\"Bob\"@en"],
        ["<http://ex.org/bob>", "<http://ex.org/age>", age],
        ["_:b0", name, "\"Anon\""],
    ]
    .map(|[s, p, o]| [s.to_string(), p.to_string(), o.to_string(), String::new()])
    .to_vec()
}

/// The quads of the store the filter tests' non-ASCII and NUL arguments match (`texts`): a literal of two-byte
/// characters, a tagged one, one past the Basic Multilingual Plane, one holding a NUL, an IRI of non-ASCII
/// characters and an ASCII literal, each the object of a predicate of its own, in the default graph. Java strings
/// cross JNI as modified UTF-8, which spells a NUL and a character past the plane unlike UTF-8.
pub fn text_quads() -> Vec<Quad> {
    [
        "\"café\"",
        "\"Zoë\"@fr",
        "\"😀 grin\"",
        "\"a\\u0000b\"",
        "<http://ex.org/zoë>",
        "\"plain\"",
    ]
    .into_iter()
    .enumerate()
    .map(|(i, o)| {
        [
            "<http://ex.org/s>".to_string(),
            format!("<http://ex.org/p{i}>"),
            o.to_string(),
            String::new(),
        ]
    })
    .collect()
}

/// The Dictionary stores of the filter tests: Python's two, `numbers` and `people`, and `texts`.
pub fn filter_stores() -> [(Built, Vec<Quad>); 3] {
    let built = |name| Built {
        name,
        layout: LayoutStrategy::Dictionary,
        indexes: vec![],
    };
    [
        (built("numbers"), number_quads()),
        (built("people"), people_quads()),
        (built("texts"), text_quads()),
    ]
}

/// The Dictionary store of core's typed terms (`typed-terms`) and its quads: 26 of `<http://ex.org/v>` in the default
/// graph, whose objects fill 15 type sections, some with a tail.
pub fn typed_terms() -> (Built, Vec<Quad>) {
    let quads = include_str!("../../../core/src/tests/fixtures/typed-terms.nt")
        .lines()
        .map(|line| {
            let triple = line.strip_suffix(" .").expect("a triple's end");
            let mut terms = triple.splitn(3, ' ').map(str::to_string);
            let mut term = || terms.next().expect("three terms");
            [term(), term(), term(), String::new()]
        })
        .collect();
    let built = Built {
        name: "typed-terms",
        layout: LayoutStrategy::Dictionary,
        indexes: vec![],
    };
    (built, quads)
}

/// The Dictionary stores of the repeated objects, by copy and by reference (`repeats-copy`, `repeats-reference`), and
/// their quads: 12 of `<http://ex.org/v>` in the default graph, whose integer objects repeat, four subjects an object.
/// Their codes are 0 the default graph, 1 to 3 the integers 0, 1 and 2, 4 to 15 the subjects and 16 the predicate.
pub fn repeats() -> [(Built, Vec<Quad>); 2] {
    let quads: Vec<Quad> = (0..12)
        .map(|i| {
            [
                format!("<http://ex.org/s{i:02}>"),
                "<http://ex.org/v>".to_string(),
                format!(
                    "\"{}\"^^<http://www.w3.org/2001/XMLSchema#integer>",
                    2 - i % 3
                ),
                String::new(),
            ]
        })
        .collect();
    let built = |name, index| Built {
        name,
        layout: LayoutStrategy::Dictionary,
        indexes: vec![index],
    };
    [
        (
            built("repeats-copy", IndexType::SecondaryByCopy),
            quads.clone(),
        ),
        (
            built("repeats-reference", IndexType::SecondaryByReference),
            quads,
        ),
    ]
}

/// A predicate of the filter tests as the bindings take it, and as `filters.tsv` spells it: a kind, its argument,
/// the `regex` flags, a case (`""` for none, `"lower"` or `"upper"`) and whether a string kind reads `STR()`.
#[derive(Clone, Debug)]
pub struct FilterCase {
    pub kind: &'static str,
    pub arg: String,
    pub flags: &'static str,
    pub case: &'static str,
    pub as_str: bool,
}

/// What a dictionary answers for a case: the candidates it passes and those it leaves undecided, or its refusal's
/// message.
pub type FilterAnswer = Result<(Vec<u64>, Vec<u64>), String>;

impl FilterCase {
    /// The predicate core parses from the case, as the bindings parse it, or its refusal.
    pub fn predicate(&self) -> vortex_rdf_core::Result<TermPredicate> {
        let case = match self.case {
            "" => None,
            "lower" => Some(CaseMap::Lower),
            "upper" => Some(CaseMap::Upper),
            other => panic!("no case {other:?}"),
        };
        let options = TextOptions {
            flags: self.flags.to_string(),
            case,
            as_str: self.as_str,
        };
        TermPredicate::parse_with(self.kind, &self.arg, &options)
    }

    /// The case's line of `filters.tsv` for the store `store`: the store's name, the case's kind, argument, flags,
    /// case and `asStr`, then `ok` and the passed and undecided codes, each space-separated, or `error` and the
    /// refusal's message.
    pub fn line(&self, store: &str, answer: &FilterAnswer) -> String {
        let codes = |codes: &[u64]| {
            codes
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        };
        let answer = match answer {
            Ok((passed, undecided)) => vec!["ok".to_string(), codes(passed), codes(undecided)],
            Err(message) => vec!["error".to_string(), message.clone()],
        };
        let fields = [store, self.kind, &self.arg, self.flags, self.case]
            .map(String::from)
            .into_iter()
            .chain([self.as_str.to_string()])
            .chain(answer)
            .collect::<Vec<_>>();
        assert!(
            fields.iter().all(|f| !f.contains(['\t', '\n'])),
            "a field of {store} {self:?} holds a tab or a line break"
        );
        fields.join("\t") + "\n"
    }
}

/// The filter tests' cases: every kind, with and without each option it takes; Python's predicates and regular
/// expressions; arguments past ASCII and holding a NUL; and what the bindings refuse: an unknown kind, a malformed
/// argument or string constant, an option a kind does not take.
pub fn filter_cases() -> Vec<FilterCase> {
    let full = |kind, arg: &str, flags, case, as_str| FilterCase {
        kind,
        arg: arg.to_string(),
        flags,
        case,
        as_str,
    };
    let plain = |kind, arg: &str| full(kind, arg, "", "", false);
    let mut cases = vec![
        plain("is_literal", ""),
        plain("is_iri", ""),
        plain("is_blank", ""),
        plain("datatype", &format!("{XSD}integer")),
        plain("datatype", &format!("{XSD}string")),
        plain(
            "datatype",
            "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString",
        ),
        plain("lang", "en"),
        plain("lang", "en-us"),
        plain("lang", ""),
        plain("lang_matches", "en"),
        plain("lang_matches", "*"),
        plain("lang_matches", "en-*"),
        plain("num_lt", "10"),
        plain("num_le", &format!("\"12\"^^<{XSD}integer>")),
        plain("num_gt", "5"),
        plain("num_ge", "1e1"),
        plain("num_eq", "7"),
        plain("num_eq", "7.5"),
        plain("num_ne", "7"),
        plain("num_gt", "99999999999999999998"),
        full("str_prefix", "http://ex.org/o", "", "", true),
        plain("str_prefix", "a"),
        full("str_prefix", "a", "", "lower", false),
        plain("str_prefix", "\"a\"^^xsd:string"),
        full("contains", "\"b\"", "", "lower", false),
        full("contains", "\"b\"", "", "", true),
        full("contains", "\"B\"", "", "upper", false),
        plain("contains", "\"b\"@en"),
        plain("strstarts", "\"A\""),
        full("strstarts", "\"a\"", "", "lower", false),
        plain("strends", "\"c\""),
        full("strends", "\"e\"", "", "", true),
        // Python's regular expressions, its `test_filter_codes_regex` and `test_filter_codes_regex_options`.
        plain("regex", "^A"),
        full("regex", "B", "i", "", false),
        full("regex", "b$", "", "lower", false),
        full("regex", "^http://ex", "", "", true),
        plain("regex", "(?=A)"),
        full("regex", "^http://ex\\.org/a", "", "lower", true),
        full("regex", "^HTTP://EX", "", "upper", true),
        full("regex", "^HTTP://EX", "", "lower", true),
        full("regex", "^http", "", "", true),
        plain("regex", "^http"),
        full("regex", "^b", "", "lower", true),
        full("regex", "^ALICE$", "i", "", false),
        full("regex", "^ALICE$", "xq", "", false),
        full("regex", "^ALICE$", "I", "", false),
        full("regex", "^b", "im", "upper", false),
        full("regex", "^a..n$", "i", "", false),
        full("regex", "(?=a)", "", "", true),
        full("regex", "(?=a)", "", "lower", false),
        plain("regex", "\"a\"^^xsd:string"),
        // Arguments Java sends as modified UTF-8, which `texts` holds terms for: two-byte characters, in an IRI's
        // prefix and under a case and a flag (which leave every text undecided); characters past the Basic
        // Multilingual Plane, a surrogate pair in Java; a NUL in a string constant and in a pattern.
        plain("contains", "\"é\""),
        full("contains", "\"ZOË\"", "", "upper", false),
        full("regex", "É", "i", "", false),
        full("str_prefix", "http://ex.org/zoë", "", "", true),
        plain("strstarts", "\"😀\""),
        plain("regex", "^😀 g"),
        plain("contains", "\"a\u{0}b\""),
        plain("regex", "a\u{0}b"),
        // Refused.
        plain("no_such_kind", ""),
        plain("datatype", ""),
        plain("num_lt", "abc"),
        plain("lang_matches", ""),
        plain("contains", "not a spelling"),
        full("num_lt", "5", "", "", true),
        full("lang", "en", "", "lower", false),
        full("contains", "\"a\"", "i", "", false),
        full("is_iri", "", "i", "", false),
        full("num_gt", "5", "", "upper", false),
        // Refused with the argument in its message: a malformed constant past the plane.
        plain("contains", "\"😀"),
    ];
    // A string constant is a strict N-Triples spelling: Python's malformed ones are refused, under an option too,
    // and a well-formed one that is no string literal matches nothing.
    let malformed = [
        "\"a\"^^xsd:string",
        "\"a\"^^<http://www.w3.org/2001/XMLSchema#string",
        "\"a\"^^",
        "<http://ex/a",
        "\"a\"@e n",
        "\"a\"@en^^<x>",
        "\"a\"@",
        "\"a\"@en-",
        "\"a\"@1en",
        "\"a\"^^<x>>",
        "_:",
        "\"a",
        "a",
        "",
    ];
    let well_formed = [
        "<http://ex.org/a>",
        "_:b0",
        "\"4\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        "\"a\"@en-GB",
        "\"a\"@EN",
    ];
    for kind in ["contains", "strstarts", "strends"] {
        cases.extend(
            malformed
                .iter()
                .chain(&well_formed)
                .map(|arg| plain(kind, arg)),
        );
        cases.push(full(kind, malformed[0], "", "", true));
        cases.push(full(kind, malformed[0], "", "lower", false));
    }
    cases
}

/// Every code of the dictionary of the store at `path`, ascending: the filter tests' candidates.
pub fn every_code(path: &str) -> Vec<u64> {
    with_reference(path, false, |_, store| {
        let terms = store.dict_reader().expect("a Dictionary store").len();
        (0..terms as u64).collect()
    })
}

/// What core's dictionary answers for `case` over `codes` on the store at `path`, read as Python reads it: the
/// tests' reference for `Store::filter_codes` and for `filters.tsv`.
pub fn reference_filter(
    path: &str,
    in_memory: bool,
    case: &FilterCase,
    codes: &[u64],
) -> FilterAnswer {
    with_reference(path, in_memory, |runtime, store| {
        let predicate = case.predicate().map_err(|e| e.to_string())?;
        let dict = store.dict_reader().expect("a Dictionary store");
        let (passed, undecided) = runtime
            .block_on(dict.filter_codes(&predicate, codes))
            .map_err(|e| e.to_string())?;
        Ok((passed.to_vec(), undecided.to_vec()))
    })
}

/// The type section map of the dictionary of the store at `path`, as core's handle holds it: the tests' reference for
/// `Store::sections`.
pub fn reference_sections(path: &str, in_memory: bool) -> TypeSectionMap {
    with_reference(path, in_memory, |_, store| {
        let dict = store.dict_reader().expect("a Dictionary store");
        dict.sections().clone()
    })
}

/// The code ranges core's dictionary answers for `case` on the store at `path`, or its refusal's message: the tests'
/// reference for `Store::filter_ranges`.
pub fn reference_ranges(
    path: &str,
    in_memory: bool,
    case: &FilterCase,
) -> Result<FilterRanges, String> {
    with_reference(path, in_memory, |runtime, store| {
        let predicate = case.predicate().map_err(|e| e.to_string())?;
        let dict = store.dict_reader().expect("a Dictionary store");
        runtime
            .block_on(dict.filter_ranges(&predicate))
            .map_err(|e| e.to_string())
    })
}

/// The values core's dictionary holds in `column` for a list of codes on the store at `path`, or its refusal's message:
/// the tests' reference for `Store::values_of_codes`.
pub fn reference_values_of_codes(
    path: &str,
    in_memory: bool,
    column: ValueColumn,
    codes: &[u64],
) -> Result<CodeValues, String> {
    with_reference(path, in_memory, |runtime, store| {
        let dict = store.dict_reader().expect("a Dictionary store");
        runtime
            .block_on(dict.values_of_codes(column, codes))
            .map_err(|e| e.to_string())
    })
}

/// [`reference_values_of_codes`] over a range of codes: the tests' reference for `Store::values_of_range`.
pub fn reference_values_of_range(
    path: &str,
    in_memory: bool,
    column: ValueColumn,
    codes: Range<u64>,
) -> Result<CodeValues, String> {
    with_reference(path, in_memory, |runtime, store| {
        let dict = store.dict_reader().expect("a Dictionary store");
        runtime
            .block_on(dict.values_of_range(column, codes))
            .map_err(|e| e.to_string())
    })
}
