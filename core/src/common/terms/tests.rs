use super::*;
use crate::common::formats::format_from_name;
use crate::tests::escaping::escaped_literal_cases;
use futures::StreamExt;
use std::io::Read;

#[test]
fn stored_term_named_and_blank_nodes() {
    assert_eq!(
        term("<http://example.org/x>", Trust::Stored).unwrap(),
        Term::NamedNode(NamedNode::new("http://example.org/x").unwrap())
    );
    assert!(matches!(
        term("_:b0", Trust::Stored).unwrap(),
        Term::BlankNode(b) if b.as_str() == "b0"
    ));
    // Only the stored forms are terms; anything else is a store that does
    // not read, never invalid input.
    for s in ["http://example.org/x", "not a term"] {
        assert!(
            matches!(
                term(s, Trust::Stored),
                Err(VortexRdfError::Deserialization(_))
            ),
            "{s:?}"
        );
    }
}

/// The user-typed default-graph spellings belong to the `Input` form
/// only; the `Stored` form reads the `""` the columns store.
#[test]
fn default_graph_spellings_split_between_stored_and_input() {
    for s in ["", "default", "DEFAULT", "[]"] {
        assert_eq!(
            graph_name(s, Trust::Input).unwrap(),
            GraphName::DefaultGraph,
            "{s:?}"
        );
    }
    assert_eq!(
        graph_name("", Trust::Stored).unwrap(),
        GraphName::DefaultGraph
    );
    for s in ["default", "[]"] {
        assert!(
            matches!(
                graph_name(s, Trust::Stored).unwrap(),
                GraphName::NamedNode(_)
            ),
            "{s:?}"
        );
    }
}

/// Both trust forms read each literal shape unescaped (plain,
/// language-tagged, typed), and every shared escaped case, to its term.
#[test]
fn stored_and_input_parses_agree_on_every_literal_shape() {
    let integer = NamedNode::new("http://www.w3.org/2001/XMLSchema#integer").unwrap();
    let unescaped = [
        Term::Literal(Literal::new_simple_literal("Alice")),
        Term::Literal(Literal::new_language_tagged_literal("Bob", "en").unwrap()),
        Term::Literal(Literal::new_typed_literal("42", integer)),
    ];
    for expected in unescaped.into_iter().chain(escaped_literal_cases()) {
        let s = expected.to_string();
        assert_eq!(
            term(&s, Trust::Stored).unwrap(),
            expected,
            "stored parse of {}",
            s
        );
        assert_eq!(
            term(&s, Trust::Input).unwrap(),
            expected,
            "input parse of {}",
            s
        );
    }
}

/// Both trust forms parse each `(serialized, value)` case to the simple
/// literal `value`.
fn assert_parses_in_both_trust_forms(cases: &[(&str, &str)]) {
    for &(serialized, value) in cases {
        let expected = Term::Literal(Literal::new_simple_literal(value));
        assert_eq!(
            term(serialized, Trust::Stored).unwrap(),
            expected,
            "stored parse of {serialized}"
        );
        assert_eq!(
            term(serialized, Trust::Input).unwrap(),
            expected,
            "input parse of {serialized}"
        );
    }
}

/// A simple literal's value parses alike in both trust forms, over three
/// tables: structure lookalikes inside the value, the recognized escape
/// sequences, and the escapes kept as written.
#[test]
fn literal_values_parse_alike_in_both_trust_forms() {
    // `"@` and `^^` inside the value must not be read as structure: both
    // parses see a simple literal, and the `Input` one does not error.
    const SUFFIX_LOOKALIKES: &[(&str, &str)] = &[
        ("\"say \\\"hi\\\"@home\"", "say \"hi\"@home"),
        ("\"a ^^ b\"", "a ^^ b"),
        (
            "\"\\\"^^<http://example.org/nope>\"",
            "\"^^<http://example.org/nope>",
        ),
    ];
    // Every recognized escape sequence decodes, in both paths.
    const ESCAPE_SEQUENCES: &[(&str, &str)] = &[
        ("\"a\\u0041b\"", "aAb"),
        ("\"\\U0001F600\"", "\u{1F600}"),
        ("\"\\b\\f\"", "\u{8}\u{c}"),
        ("\"\\'\"", "'"),
        ("\"\\t\\n\\r\"", "\t\n\r"),
        ("\"\\\\\\\"\"", "\\\""),
    ];
    // A backslash that starts no recognized escape, or a truncated or
    // non-scalar `\u`, is kept as written — the decoder never loses
    // input.
    const UNRECOGNIZED_ESCAPES: &[(&str, &str)] = &[
        ("\"\\q\"", "\\q"),
        ("\"\\u12\"", "\\u12"),
        ("\"\\uD800\"", "\\uD800"),
    ];
    for cases in [SUFFIX_LOOKALIKES, ESCAPE_SEQUENCES, UNRECOGNIZED_ESCAPES] {
        assert_parses_in_both_trust_forms(cases);
    }
}

#[test]
fn escaped_suffixes_are_read_from_after_the_closing_quote() {
    let dt = NamedNode::new("http://example.org/dt").unwrap();
    assert_eq!(
        term("\"a\\\"b\"^^<http://example.org/dt>", Trust::Stored).unwrap(),
        Term::Literal(Literal::new_typed_literal("a\"b", dt))
    );
    assert_eq!(
        term("\"a\\\"b\"@en", Trust::Stored).unwrap(),
        Term::Literal(Literal::new_language_tagged_literal("a\"b", "en").unwrap())
    );
}

/// A quote closes the literal only when the backslash run directly before it
/// has even length — the property the closing-quote scan is built on.
#[test]
fn backslash_run_parity_decides_the_closing_quote() {
    // Serialized form -> the value it denotes, over runs of length 1..=3
    // ending at a quote.
    let mut cases: Vec<(String, String)> = [
        ("\"a\\\\\"", "a\\"),           // "a\\"      -> a\
        ("\"a\\\"b\"", "a\"b"),         // "a\"b"     -> a"b
        ("\"a\\\\\\\"b\"", "a\\\"b"),   // "a\\\"b"   -> a\"b
        ("\"\\\\\\\\\"", "\\\\"),       // "\\\\"     -> \\
        ("\"\\\\\\\\\\\"\"", "\\\\\""), // "\\\\\""   -> \\"
    ]
    .map(|(serialized, value)| (serialized.to_owned(), value.to_owned()))
    .into();
    // The same rule wherever the quotes fall against the scan's
    // eight-byte steps: an escaped quote, then the closing one, each
    // after 0..=20 bytes of text.
    cases.extend((0..=20).map(|pad| {
        let text = "x".repeat(pad);
        (format!("\"{text}\\\"{text}\""), format!("{text}\"{text}"))
    }));
    for (serialized, value) in cases {
        let (serialized, value) = (serialized.as_str(), value.as_str());
        let expected = Term::Literal(Literal::new_simple_literal(value));
        assert_eq!(
            term(serialized, Trust::Stored).unwrap(),
            expected,
            "{}",
            serialized
        );
        assert_eq!(
            term(serialized, Trust::Input).unwrap(),
            expected,
            "{}",
            serialized
        );
        // And the value must render back to exactly the form we started from.
        assert_eq!(expected.to_string(), serialized);
    }
}

/// The canonical spelling is what the columns store: every tolerated
/// variant of a term lands on the one spelling the dictionary holds.
#[test]
fn canonical_spelling_normalizes_tolerated_variants() {
    for (typed, stored) in [
        ("<http://example.org/x>", "<http://example.org/x>"),
        ("http://example.org/x", "<http://example.org/x>"),
        ("_:b0", "_:b0"),
        ("\"v\"", "\"v\""),
        ("\"v\"^^<http://www.w3.org/2001/XMLSchema#string>", "\"v\""),
        ("\"v\"@EN-gb", "\"v\"@en-gb"),
        ("\"a\\u0041b\"", "\"aAb\""),
        ("\"q\\'\"", "\"q'\""),
        (
            "\"42\"^^<http://www.w3.org/2001/XMLSchema#integer>",
            "\"42\"^^<http://www.w3.org/2001/XMLSchema#integer>",
        ),
        ("", ""),
        ("default", ""),
        ("DEFAULT", ""),
        ("[]", ""),
    ] {
        assert_eq!(canonical_spelling(typed).unwrap(), stored, "{typed:?}");
    }
    for bad in ["not an iri", "\"unterminated", "\"v\"@not a tag"] {
        assert!(canonical_spelling(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn malformed_literals_are_lenient_when_stored_and_rejected_when_input() {
    for s in ["\"unterminated", "\"a\" trailing", "\"a\"\\"] {
        // The `Stored` decode must not panic and must yield a term.
        assert!(
            matches!(term(s, Trust::Stored).unwrap(), Term::Literal(_)),
            "{}",
            s
        );
        assert!(term(s, Trust::Input).is_err(), "{}", s);
    }
}

const NQUADS: &str = "\
<http://example.org/s> <http://example.org/p> \"say \\\"hi\\\"\\n\" .
<http://example.org/s> <http://example.org/p> \"bonjour\"@fr <http://example.org/g> .
_:b0 <http://example.org/p> \"7\"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://example.org/s> <http://example.org/p> _:b0 <http://example.org/g> .
";

/// The textual ingest boundary yields exactly what oxrdfio's own parse
/// does, in `RawQuad` form.
#[tokio::test]
async fn parse_quads_from_reader_matches_oxrdfio() {
    let fields = |q: RawQuad| (q.s, q.p, q.o, q.g);
    let expected: Vec<_> = RdfParser::from_format(RdfFormat::NQuads)
        .for_reader(NQUADS.as_bytes())
        .map(|q| fields(RawQuad::from_quad(&q.unwrap())))
        .collect();
    assert_eq!(expected.len(), 4);
    let parsed: Vec<_> = parse_quads_from_reader(NQUADS.as_bytes(), RdfFormat::NQuads)
        .map(|q| fields(q.unwrap()))
        .collect()
        .await;
    assert_eq!(parsed, expected);
    assert_eq!(parsed[0].2, "\"say \\\"hi\\\"\\n\"");
    assert_eq!(parsed[1].3, "<http://example.org/g>");
    assert_eq!(parsed[2].0, "_:b0");
}

#[tokio::test]
async fn parse_quads_from_reader_reports_a_malformed_document() {
    let results: Vec<Result<RawQuad>> = parse_quads_from_reader(
        "<http://example.org/s> nonsense".as_bytes(),
        RdfFormat::NQuads,
    )
    .collect()
    .await;
    let err = results
        .into_iter()
        .find_map(|r| r.err())
        .expect("a malformed document must yield an error");
    match err {
        VortexRdfError::Deserialization(msg) => {
            assert!(msg.contains("Parse error"), "{msg}")
        }
        other => panic!("expected a Deserialization error, got {other:?}"),
    }
}

/// An input whose reads fail, as those of a file on a failing disk do, each
/// with the error the function makes.
struct FailingReader(fn() -> std::io::Error);

impl Read for FailingReader {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        Err((self.0)())
    }
}

/// The quads `reader` yields before its first error, and that error. The
/// stream is dropped there: a reader that fails goes on failing.
async fn quads_before_the_error(
    reader: impl Read + Send + 'static,
    format: &str,
) -> (usize, VortexRdfError) {
    let mut quads = parse_quads_from_reader(reader, format_from_name(format).unwrap());
    let mut read = 0;
    loop {
        match quads.next().await {
            Some(Ok(_)) => read += 1,
            Some(Err(e)) => return (read, e),
            None => panic!("{format}: the input ended without an error after {read} quads"),
        }
    }
}

/// A read of the input that fails is the reader's error, its kind kept, in
/// every format: the document is not to blame. The quads read before it come
/// first.
#[tokio::test]
async fn parse_quads_from_reader_reports_a_failed_read_as_io() {
    let failing = || {
        FailingReader(|| {
            std::io::Error::new(std::io::ErrorKind::ConnectionReset, "the input went away")
        })
    };
    let gone = |format: &str, error: VortexRdfError| match error {
        VortexRdfError::Io(e) => {
            assert_eq!(e.kind(), std::io::ErrorKind::ConnectionReset, "{format}");
            assert!(
                e.to_string().contains("the input went away"),
                "{format}: {e}"
            );
        }
        other => panic!("{format}: expected an Io error, got {other:?}"),
    };
    for format in [
        "ntriples", "nquads", "turtle", "trig", "n3", "rdfxml", "jsonld",
    ] {
        let (read, error) = quads_before_the_error(failing(), format).await;
        assert_eq!(read, 0, "{format}");
        gone(format, error);
    }
    let partial = NQUADS.as_bytes().chain(failing());
    let (read, error) = quads_before_the_error(partial, "nquads").await;
    assert_eq!(read, 4);
    gone("nquads", error);
}

/// A term longer than the parser's buffer is the document's fault, though the
/// parser reports it as an I/O error.
#[tokio::test]
async fn parse_quads_from_reader_reports_a_term_past_the_parsers_buffer_as_a_parse_error() {
    for (format, start) in [
        (
            "ntriples",
            "<http://example.org/s> <http://example.org/p> \"",
        ),
        ("jsonld", "[{\"http://example.org/p\": \""),
    ] {
        let input = std::io::Cursor::new(start).chain(std::io::repeat(b'x').take(32 << 20));
        let (read, error) = quads_before_the_error(input, format).await;
        assert_eq!(read, 0, "{format}");
        match error {
            VortexRdfError::Deserialization(msg) => {
                assert!(
                    msg.contains("Parse error: Reached the buffer"),
                    "{format}: {msg}"
                )
            }
            other => panic!("{format}: expected a Deserialization error, got {other:?}"),
        }
    }
}

/// A read the system has no memory for is the reader's error, of the kind the
/// parsers give a term too long for their buffer.
#[cfg(unix)]
#[tokio::test]
async fn parse_quads_from_reader_reports_a_read_out_of_memory_as_io() {
    const ENOMEM: i32 = 12;
    let input = FailingReader(|| std::io::Error::from_raw_os_error(ENOMEM));
    let (_, error) = quads_before_the_error(input, "nquads").await;
    assert!(
        matches!(&error, VortexRdfError::Io(e) if e.raw_os_error() == Some(ENOMEM)),
        "{error:?}"
    );
}
