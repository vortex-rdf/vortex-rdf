//! [`from_rdf`] against the store core writes of the same quads, loaded whole: every layout and index read alike, the
//! format named, what each failure is, and what stops at a cancel.

mod common;

use std::io::{self, Cursor, Read};

use common::{
    JAVA_LIMITS, as_refs, builds, drain, nquads, patterns, probe, quads, reference_quads, write,
};
use vortex_rdf_core::blocking::Token;
use vortex_rdf_core::{Result, VortexRdfError};
use vortex_rdf_jni::engine::Store;
use vortex_rdf_jni::serialize::from_rdf;

/// Two quads, in a document only a Turtle parser reads.
const TURTLE: &str = "@prefix ex: <http://example.org/> .\nex:s ex:p ex:o , \"v\" .\n";

/// `document` built with the short Java call's defaults: the Dictionary layout and no index.
fn build(
    document: impl Read + Send + 'static,
    format: &str,
    token: Option<&Token>,
) -> Result<Store> {
    from_rdf(document, format, "dictionary", &[], token)
}

#[test]
fn a_built_store_reads_as_its_file_loaded_whole() {
    let quads = quads(400);
    let dir = tempfile::tempdir().unwrap();
    for built in builds() {
        let tag = built.name;
        let path = write(dir.path(), &built, &quads);
        let loaded = Store::open(&path, true).unwrap();
        let indexes: Vec<String> = built.indexes.iter().map(ToString::to_string).collect();
        let layout = built.layout.to_string();
        let document = Cursor::new(nquads(&quads));
        let store = from_rdf(document, "nquads", &layout, &indexes, None)
            .unwrap_or_else(|e| panic!("{tag}: {e}"));

        assert_eq!(store.size(), quads.len() as u64, "{tag}: size");
        assert_eq!(store.layout(), layout, "{tag}: layout");
        assert_eq!(store.indexes(), indexes, "{tag}: indexes");
        for pattern in patterns(&quads) {
            let r = as_refs(&pattern);
            let want = reference_quads(&path, true, r);
            let (rows, count) = store.quads(&probe(r), JAVA_LIMITS).unwrap();
            assert_eq!(count, want.len(), "{tag} {pattern:?}: rows");
            assert_eq!(drain(rows, JAVA_LIMITS), want, "{tag} {pattern:?}");
            assert_eq!(
                store.count(probe(r), None).unwrap(),
                want.len() as u64,
                "{tag} {pattern:?}: count"
            );
        }

        assert_eq!(store.has_dictionary(), loaded.has_dictionary(), "{tag}");
        if store.has_dictionary() {
            // Inside a runtime, where blocking on the bindings' would panic: the dictionary answers in place, as a
            // loaded one does.
            let inside = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            inside.block_on(async {
                let terms = loaded.term_count().unwrap();
                let codes: Vec<u64> = (0..=terms).collect();
                assert_eq!(
                    store.decode_many(&codes).unwrap(),
                    loaded.decode_many(&codes).unwrap(),
                    "{tag}: terms"
                );
                assert_eq!(
                    store.ranges().unwrap(),
                    loaded.ranges().unwrap(),
                    "{tag}: ranges"
                );
            });
        }
    }
}

#[test]
fn a_document_is_read_in_the_format_named() {
    for name in ["turtle", "ttl", "trig"] {
        let store = build(TURTLE.as_bytes(), name, Some(&Token::new()));
        assert_eq!(store.unwrap_or_else(|e| panic!("{name}: {e}")).size(), 2);
    }
    match build(TURTLE.as_bytes(), "ntriples", None).err() {
        Some(VortexRdfError::Deserialization(e)) => assert!(e.starts_with("Parse error"), "{e}"),
        other => panic!("expected a parse error, got {other:?}"),
    }
}

#[test]
fn an_empty_document_gives_an_empty_store() {
    for built in builds() {
        let indexes: Vec<String> = built.indexes.iter().map(ToString::to_string).collect();
        let layout = built.layout.to_string();
        let store = from_rdf(io::empty(), "nquads", &layout, &indexes, None)
            .unwrap_or_else(|e| panic!("{}: {e}", built.name));
        assert_eq!(store.size(), 0, "{}", built.name);
        let (rows, count) = store.quads(&probe([None; 4]), JAVA_LIMITS).unwrap();
        assert_eq!(count, 0, "{}", built.name);
        assert!(drain(rows, JAVA_LIMITS).is_empty(), "{}", built.name);
    }
}

/// A document no build should get to.
struct Unread;

impl Read for Unread {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        panic!("the document was read");
    }
}

#[test]
fn an_unknown_name_is_refused_before_the_document_is_read() {
    let nope = ["nope".to_string()];
    for (format, layout, indexes, message) in [
        ("nope", "dictionary", &[][..], "unknown RDF format \"nope\""),
        (
            "nquads",
            "nope",
            &[][..],
            "unknown layout strategy \"nope\"",
        ),
        (
            "nquads",
            "dictionary",
            &nope[..],
            "unknown index type \"nope\"",
        ),
    ] {
        match from_rdf(Unread, format, layout, indexes, None).err() {
            Some(VortexRdfError::InvalidInput(e)) => assert!(e.contains(message), "{message}: {e}"),
            other => panic!("{message}: expected it refused, got {other:?}"),
        }
    }
}

/// A document of one quad a line, each read as many whole lines as it has room for, that ends after `reads` of them.
/// `at_read` is told each read as it comes, counted from 1.
struct Lines<F> {
    reads: usize,
    read: usize,
    at_read: F,
}

impl<F: FnMut(usize)> Read for Lines<F> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        const LINE: [u8; 52] = *b"<http://example.org/s> <http://example.org/p> \"o\" .\n";
        self.read += 1;
        (self.at_read)(self.read);
        if self.read > self.reads {
            return Ok(0);
        }
        let (lines, _) = out.as_chunks_mut();
        lines.fill(LINE);
        Ok(lines.len() * LINE.len())
    }
}

/// A build of a [`Lines`] whose token is cancelled as its read `cancelled` comes, beside the last read it made.
fn cancelled_at(reads: usize, cancelled: usize) -> (Result<Store>, usize) {
    let token = Token::new();
    let (last, at) = std::sync::mpsc::channel();
    let document = Lines {
        reads,
        read: 0,
        at_read: {
            let token = token.clone();
            move |read| {
                if read == cancelled {
                    token.cancel();
                }
                last.send(read).unwrap();
            }
        },
    };
    let store = build(document, "ntriples", Some(&token));
    (store, at.try_iter().last().unwrap_or(0))
}

#[test]
fn a_cancel_stops_the_read_of_the_document() {
    let (store, last) = cancelled_at(1_000, 3);
    assert!(matches!(store, Err(VortexRdfError::Cancelled)));
    assert_eq!(last, 3, "the build read on after the cancel");
}

/// The cancel comes as the document ends, every quad of it read, and what is left of the build waits for nothing.
#[test]
fn a_cancel_after_the_document_is_read_gives_no_store() {
    let (store, last) = cancelled_at(10, 11);
    assert!(last > 10, "the build stopped before the document's end");
    assert!(matches!(store, Err(VortexRdfError::Cancelled)));
}

#[test]
fn a_cancelled_token_refuses_a_build() {
    let token = Token::new();
    token.cancel();
    let store = build(Unread, "ntriples", Some(&token));
    assert!(matches!(store, Err(VortexRdfError::Cancelled)));
}
