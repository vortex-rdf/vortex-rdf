//! RDF term parsing: N-Triples term spellings (the store's own columns, or
//! user-typed input) into `oxrdf` terms, and RDF documents into [`RawQuad`]
//! streams.

use crate::common::quad::RawQuad;
use crate::error::{Result, VortexRdfError};

use std::borrow::Cow;
use std::io::ErrorKind;

use futures::{Stream, stream};
use oxrdf::{BlankNode, GraphName, Literal, NamedNode, NamedOrBlankNode, Quad, Term};
use oxrdfio::{RdfFormat, RdfParseError, RdfParser};

/// Where a term spelling comes from, which decides how much of it the
/// parsers validate. The parsers that take a `Trust` are `#[inline(always)]`,
/// so a call site's constant trust folds every branch on it away: the `Stored`
/// decode path carries none of the `Input` validation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Trust {
    /// A spelling from the store's own columns ([`crate::store::layouts`]):
    /// terms oxrdf's constructors validated when a build ingested them, in a
    /// store this crate built or a `.vortex` file the caller trusts. Nodes are
    /// built with the `new_unchecked` constructors, so no IRI is re-parsed on
    /// decode, and a malformed literal (which the store's writer cannot
    /// produce) reads as the quote-trimmed simple literal. Only `""` is the
    /// default graph, and a term is `<iri>`, `_:id` or a literal.
    Stored,
    /// A spelling from outside the store's columns: CLI pattern arguments,
    /// binding call arguments, anything a user typed. Every
    /// component goes through a validating constructor ([`NamedNode::new`],
    /// [`BlankNode::new`], [`Literal::new_language_tagged_literal`]), a bare
    /// IRI (no angle brackets) is a named node, the default graph may also be
    /// spelled `default` (any case) or `[]`, and a malformed literal is an
    /// error. Every refusal is an
    /// [`InvalidInput`](VortexRdfError::InvalidInput) error.
    Input,
}

/// The error for the user-typed `spelling`, whose `what` (an IRI, a blank
/// node, a language tag) a validating constructor refused with `error`.
fn invalid(what: &str, spelling: &str, error: impl std::fmt::Display) -> VortexRdfError {
    VortexRdfError::InvalidInput(format!("invalid {what} {spelling:?}: {error}"))
}

/// `parsed` with its [`InvalidInput`](VortexRdfError::InvalidInput) message
/// led by `place`: the term parsers report an invalid term without saying
/// which position of a quad or a pattern held it.
pub(crate) fn at<T>(place: &str, parsed: Result<T>) -> Result<T> {
    parsed.map_err(|error| match error {
        VortexRdfError::InvalidInput(message) => {
            VortexRdfError::InvalidInput(format!("{place}: {message}"))
        }
        other => other,
    })
}

/// A named node from `<iri>`, the angle brackets optional.
#[inline(always)]
pub(crate) fn named_node(s: &str, trust: Trust) -> Result<NamedNode> {
    let iri = s.trim_matches(|c| c == '<' || c == '>');
    match trust {
        Trust::Stored => Ok(NamedNode::new_unchecked(iri)),
        Trust::Input => NamedNode::new(iri).map_err(|e| invalid("IRI", iri, e)),
    }
}

/// A blank node from `_:id`, the prefix optional.
#[inline(always)]
fn blank_node(s: &str, trust: Trust) -> Result<BlankNode> {
    let id = s.trim_start_matches("_:");
    match trust {
        Trust::Stored => Ok(BlankNode::new_unchecked(id)),
        Trust::Input => BlankNode::new(id).map_err(|e| invalid("blank node", s, e)),
    }
}

/// A subject: a `_:` blank node, otherwise a named node.
#[inline(always)]
pub(crate) fn subject(s: &str, trust: Trust) -> Result<NamedOrBlankNode> {
    if s.starts_with("_:") {
        Ok(NamedOrBlankNode::BlankNode(blank_node(s, trust)?))
    } else {
        Ok(NamedOrBlankNode::NamedNode(named_node(s, trust)?))
    }
}

/// The three N-Triples literal shapes, with `value` still in its *escaped*
/// lexical form: the slice between the opening and the closing quote.
pub(crate) enum LiteralForm<'a> {
    Simple { value: &'a str },
    Language { value: &'a str, lang: &'a str },
    Typed { value: &'a str, datatype: &'a str },
}

/// Byte offset of the literal's closing quote, honouring `\` escapes, or
/// `None` if `s` does not start with `"` or is unterminated.
///
/// A quote terminates the literal only when the run of backslashes directly
/// before it has even length; an odd run means the last one escapes it. The
/// scan jumps quote to quote ([`find_quote`]) and counts the backslash run
/// behind each candidate.
fn closing_quote(s: &str) -> Option<usize> {
    let b = s.as_bytes();
    if b.first() != Some(&b'"') {
        return None;
    }
    // Both delimiters are ASCII, so every index here is a char boundary.
    let mut from = 1;
    loop {
        let quote = from + find_quote(&b[from..])?;
        let mut run = quote;
        while run > 1 && b[run - 1] == b'\\' {
            run -= 1;
        }
        if (quote - run) % 2 == 0 {
            return Some(quote);
        }
        from = quote + 1;
    }
}

/// Offset of the first `"` in `b`, eight bytes at a time: a word XORed with
/// eight quotes has a zero byte where `b` holds one, and the lowest byte the
/// zero-byte test flags is always a real one (a borrow can only flag bytes
/// above it), so the little-endian load makes it the first.
#[inline]
fn find_quote(b: &[u8]) -> Option<usize> {
    const ONES: u64 = u64::from_ne_bytes([0x01; 8]);
    const HIGHS: u64 = u64::from_ne_bytes([0x80; 8]);
    const QUOTES: u64 = u64::from_ne_bytes([b'"'; 8]);
    let (words, tail) = b.as_chunks::<8>();
    for (i, word) in words.iter().enumerate() {
        let x = u64::from_le_bytes(*word) ^ QUOTES;
        let zeros = x.wrapping_sub(ONES) & !x & HIGHS;
        if zeros != 0 {
            return Some(i * 8 + zeros.trailing_zeros() as usize / 8);
        }
    }
    let at = words.len() * 8;
    tail.iter().position(|&c| c == b'"').map(|i| at + i)
}

/// A serialized literal split into its escaped value and its suffix: none
/// (simple), `^^<dt>` (typed) or `@lang` (language-tagged). `None` for a
/// malformed form: unterminated, or trailing text after the closing quote
/// that is neither suffix. The suffix is read only after the closing quote, so
/// a `^^` or `"@` inside the value is never taken for structure.
pub(crate) fn split_literal(s: &str) -> Option<LiteralForm<'_>> {
    let end = closing_quote(s)?;
    let value = &s[1..end];
    let rest = &s[end + 1..];
    if rest.is_empty() {
        return Some(LiteralForm::Simple { value });
    }
    if let Some(datatype) = rest.strip_prefix("^^") {
        return Some(LiteralForm::Typed { value, datatype });
    }
    rest.strip_prefix('@')
        .map(|lang| LiteralForm::Language { value, lang })
}

/// What [`unescape`] does with a backslash that starts no recognized escape,
/// or a truncated or non-scalar `\u`/`\U`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Escapes {
    /// The value has no decoding: `None`. For the readers that must not
    /// guess at a spelling no two readers agree on (the term predicates).
    Strict,
    /// The backslash is kept as written, so decoding never loses input.
    Lenient,
}

/// Decodes the N-Triples escapes of a literal's lexical value: `\\`, `\"`,
/// `\'`, `\n`, `\r`, `\t`, `\b`, `\f`, `\uXXXX` and `\UXXXXXXXX`, any other
/// backslash as `escapes` says. Always `Some` under [`Escapes::Lenient`].
///
/// Borrows when there is no backslash (the common case on the
/// [`Trust::Stored`] decode path, which stays allocation-free) and copies the
/// text between escapes a run at a time. Inlined, so a call site's constant
/// policy folds its branch away.
#[inline(always)]
pub(crate) fn unescape(s: &str, escapes: Escapes) -> Option<Cow<'_, str>> {
    let b = s.as_bytes();
    if !b.contains(&b'\\') {
        return Some(Cow::Borrowed(s));
    }
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] != b'\\' {
            let start = i;
            while i < b.len() && b[i] != b'\\' {
                i += 1;
            }
            out.push_str(&s[start..i]);
            continue;
        }
        let decoded = match b.get(i + 1) {
            Some(b't') => Some(('\t', 2)),
            Some(b'b') => Some(('\u{8}', 2)),
            Some(b'n') => Some(('\n', 2)),
            Some(b'r') => Some(('\r', 2)),
            Some(b'f') => Some(('\u{c}', 2)),
            Some(b'"') => Some(('"', 2)),
            Some(b'\'') => Some(('\'', 2)),
            Some(b'\\') => Some(('\\', 2)),
            Some(b'u') => hex_escape(b, i + 2, 4).map(|c| (c, 6)),
            Some(b'U') => hex_escape(b, i + 2, 8).map(|c| (c, 10)),
            _ => None,
        };
        match (decoded, escapes) {
            (Some((c, width)), _) => {
                out.push(c);
                i += width;
            }
            (None, Escapes::Lenient) => {
                out.push('\\');
                i += 1;
            }
            (None, Escapes::Strict) => return None,
        }
    }
    Some(Cow::Owned(out))
}

/// A literal value [`unescape`]d under [`Escapes::Lenient`], which always
/// decodes: the decode path's reading.
fn unescape_literal_value(s: &str) -> Cow<'_, str> {
    unescape(s, Escapes::Lenient).unwrap_or(Cow::Borrowed(s))
}

/// The character `len` hex digits at `at` encode, or `None` if they are
/// truncated, not hex, or not a scalar value.
fn hex_escape(b: &[u8], at: usize, len: usize) -> Option<char> {
    let digits = b.get(at..at + len)?;
    let mut cp: u32 = 0;
    for &d in digits {
        cp = cp * 16 + (d as char).to_digit(16)?;
    }
    char::from_u32(cp)
}

/// A literal from its serialized N-Triples form: simple (`"v"`),
/// language-tagged (`"v"@lang`), or typed (`"v"^^<dt>`), its value
/// unescaped.
///
/// Both trust levels share the escape-aware structure scan and the
/// unescaping, so they yield the same literal for the same well-formed
/// input; [`Trust::Input`] also validates the language tag and the datatype
/// IRI. A malformed form reads as the quote-trimmed simple literal under
/// [`Trust::Stored`] (never a panic) and is an error under [`Trust::Input`].
#[inline(always)]
fn literal(s: &str, trust: Trust) -> Result<Literal> {
    match split_literal(s) {
        Some(LiteralForm::Simple { value }) => {
            Ok(Literal::new_simple_literal(unescape_literal_value(value)))
        }
        Some(LiteralForm::Language { value, lang }) => match trust {
            Trust::Stored => Ok(Literal::new_language_tagged_literal_unchecked(
                unescape_literal_value(value),
                lang,
            )),
            Trust::Input => {
                Literal::new_language_tagged_literal(unescape_literal_value(value), lang)
                    .map_err(|e| invalid("language tag", lang, e))
            }
        },
        Some(LiteralForm::Typed { value, datatype }) => Ok(Literal::new_typed_literal(
            unescape_literal_value(value),
            named_node(datatype, trust)?,
        )),
        None => match trust {
            Trust::Stored => Ok(Literal::new_simple_literal(s.trim_matches('"'))),
            Trust::Input => Err(VortexRdfError::InvalidInput(format!(
                "malformed literal {s:?}"
            ))),
        },
    }
}

/// Whether `s` is a user-typed spelling of the default graph: `""`,
/// `default` (any case) or `[]`.
fn is_default_graph_spelling(s: &str) -> bool {
    s.is_empty() || s.eq_ignore_ascii_case("default") || s == "[]"
}

/// A graph name: the default graph, a `_:` blank node, otherwise a named
/// node. The columns store the default graph as `""`, the one spelling
/// [`Trust::Stored`] reads as it; [`Trust::Input`] takes every
/// [`is_default_graph_spelling`].
#[inline(always)]
pub(crate) fn graph_name(s: &str, trust: Trust) -> Result<GraphName> {
    let default = match trust {
        Trust::Stored => s.is_empty(),
        Trust::Input => is_default_graph_spelling(s),
    };
    if default {
        Ok(GraphName::DefaultGraph)
    } else if s.starts_with("_:") {
        Ok(GraphName::BlankNode(blank_node(s, trust)?))
    } else {
        Ok(GraphName::NamedNode(named_node(s, trust)?))
    }
}

/// A term from its N-Triples form: `<iri>`, `_:id`, or a simple,
/// language-tagged or typed [`literal`]. [`Trust::Input`] also reads a bare
/// IRI (no angle brackets) as a named node; under [`Trust::Stored`] a
/// spelling in none of those forms is a
/// [`Deserialization`](VortexRdfError::Deserialization) error.
#[inline(always)]
pub(crate) fn term(s: &str, trust: Trust) -> Result<Term> {
    if s.starts_with("_:") {
        Ok(Term::BlankNode(blank_node(s, trust)?))
    } else if s.starts_with('"') {
        Ok(Term::Literal(literal(s, trust)?))
    } else if trust == Trust::Input || s.starts_with('<') {
        Ok(Term::NamedNode(named_node(s, trust)?))
    } else {
        Err(VortexRdfError::Deserialization(format!(
            "invalid term {s:?}: not an IRI, blank node or literal"
        )))
    }
}

/// A quad from its four stored N-Triples term strings (`g` empty for the
/// default graph), parsed as [`Trust::Stored`] spellings.
pub(crate) fn quad_from_terms(s: &str, p: &str, o: &str, g: &str) -> Result<Quad> {
    Ok(Quad::new(
        subject(s, Trust::Stored)?,
        named_node(p, Trust::Stored)?,
        term(o, Trust::Stored)?,
        graph_name(g, Trust::Stored)?,
    ))
}

/// The spelling the dictionary and the columns hold for a user-typed term:
/// the validated parse of `spelling` (an IRI with or without angle brackets,
/// a `_:` blank node, or an escape-aware literal) rendered back in the storage
/// form (`xsd:string` typing dropped, the language tag lower-cased, escapes
/// normalized), and the default graph's spellings (`""`, `default`, `[]`) as
/// the empty string the `g` column stores. Malformed input is an error; a
/// dictionary that holds the term under any spelling holds it under this one.
pub(crate) fn canonical_spelling(spelling: &str) -> Result<String> {
    if is_default_graph_spelling(spelling) {
        return Ok(String::new());
    }
    Ok(term(spelling, Trust::Input)?.to_string())
}

/// The quads of an RDF document read from `reader` in `format`, as
/// [`RawQuad`]s: each parsed `Quad` is converted and dropped at once, so no
/// second copy of its terms stays alive. A parse error is a
/// [`Deserialization`](VortexRdfError::Deserialization) item, and a read of
/// `reader` that fails an [`Io`](VortexRdfError::Io) one. The parser is given
/// no base IRI. The document is trusted: JSON-LD objects or RDF/XML entities
/// nested deep enough overflow the stack or the memory.
pub fn parse_quads_from_reader<R: std::io::Read + Send + 'static>(
    reader: R,
    format: RdfFormat,
) -> impl Stream<Item = Result<RawQuad>> {
    let parser = RdfParser::from_format(format);
    let quads = parser
        .for_reader(reader)
        .map(|quad| quad.map(|q| RawQuad::from_quad(&q)).map_err(parse_error));
    stream::iter(quads)
}

/// The store's error for a parser's: its reader's own, kind kept, or the
/// document's. A term longer than the 16 MiB the N-Triples, Turtle and JSON-LD
/// parsers buffer is the document's too, though they report it as an I/O error
/// they make themselves, of kind `OutOfMemory`; the system's own error of that
/// kind has a code.
fn parse_error(error: RdfParseError) -> VortexRdfError {
    match error {
        RdfParseError::Io(e)
            if e.kind() != ErrorKind::OutOfMemory || e.raw_os_error().is_some() =>
        {
            VortexRdfError::Io(e)
        }
        error => VortexRdfError::Deserialization(format!("Parse error: {error}")),
    }
}

/// Mechanism tests for the parsers above: term parsing from serialized
/// N-Triples strings, and the escape-aware structure scan the literal
/// decoders are built on (a documented perf-sensitive area: see
/// [`closing_quote`]). Store-level escaped-literal round-trips live in the
/// central suite (`crate::tests::escaping`), whose shared case list the
/// parser-agreement test borrows.
#[cfg(test)]
mod tests;
