//! The searches both dictionary forms make: a lookup's needle in the
//! dictionary's order ([`Needle`]), what the terms spelled with a prefix
//! are in it ([`PrefixRange`]), the bisections and gallops over sorted
//! positions ([`lower_bound_by`], [`gallop_lower_bound_by`], [`search_by`]),
//! and the spelling a failed exact lookup retries with
//! ([`tolerant_fallback`]).

use std::cmp::Ordering;
use std::ops::Range;

use crate::common::terms::canonical_spelling;
use crate::error::{Result, VortexRdfError};
use crate::store::array::trusted_str;
use crate::store::schema::TermCode;

use super::super::order::{TermClass, TermKey, TypeSectionMap};

/// A lookup's needle: a spelling's place in the dictionary's order. The
/// dictionary holds it, if at all, in one part of one section
/// ([`codes`](Self::codes)), whose terms compare with it by their value or
/// their text, or by their spelling in a tail ([`cmp`](Self::cmp)).
pub(in super::super) struct Needle<'a> {
    key: TermKey<'a>,
}

impl<'a> Needle<'a> {
    /// The needle of `term`.
    pub(in super::super) fn of(term: &'a str) -> Self {
        Self {
            key: TermKey::of(term),
        }
    }

    /// The needle's key.
    pub(in super::super) fn key(&self) -> &TermKey<'a> {
        &self.key
    }

    /// The codes the needle is searched among: the part of the section of
    /// `sections` its term is in, and no code, where that section would
    /// stand, when the dictionary holds none of its kind.
    pub(in super::super) fn codes(&self, sections: &TypeSectionMap) -> Range<TermCode> {
        sections.part_of(&self.key)
    }

    /// `term`, a term among the needle's [`codes`](Self::codes), against
    /// the needle. Terms are read as UTF-8 unchecked, as every read of a
    /// dictionary's terms.
    pub(in super::super) fn cmp(&self, term: &[u8]) -> Ordering {
        if self.key.valued() {
            TermKey::of(trusted_str(term)).cmp(&self.key)
        } else {
            // A tail is in spelling order.
            term.cmp(self.key.spelling().as_bytes())
        }
    }
}

/// The terms of one section whose text starts with a prefix: a run of the
/// section's valued part, which is in text order, or of a tail, which is in
/// spelling order.
pub(in super::super) struct TextPrefix<'a> {
    /// The codes searched.
    pub(in super::super) codes: Range<TermCode>,
    class: TermClass,
    text: &'a str,
}

impl TextPrefix<'_> {
    /// The text `term`, of the prefix's section, sorts by: an IRI's between
    /// its brackets, a blank node's past its underscore, else the spelling.
    fn text_of<'t>(&self, term: &'t [u8]) -> &'t [u8] {
        let inside = |term: &'t [u8]| term.get(1..).unwrap_or_default();
        match self.class {
            TermClass::Iri => {
                let inside = inside(term);
                inside.strip_suffix(b">").unwrap_or(inside)
            }
            TermClass::Blank => inside(term),
            _ => term,
        }
    }

    /// `term` against the first text with the prefix: `Less` for a text
    /// below the prefix, never `Equal`, so a search finds the run's start.
    pub(in super::super) fn start(&self, term: &[u8]) -> Ordering {
        if self.text_of(term) < self.text.as_bytes() {
            Ordering::Less
        } else {
            Ordering::Greater
        }
    }

    /// `term` against the first text past those with the prefix: `Less`
    /// for a text below the prefix or starting with it, never `Equal`, so a
    /// search finds the run's end.
    pub(in super::super) fn end(&self, term: &[u8]) -> Ordering {
        let text = self.text_of(term);
        if text < self.text.as_bytes() || text.starts_with(self.text.as_bytes()) {
            Ordering::Less
        } else {
            Ordering::Greater
        }
    }
}

/// What the terms spelled with a prefix are, in the dictionary's order.
pub(in super::super) enum PrefixRange<'a> {
    /// A code range the sections give: every term, or a kind's.
    Codes(Range<TermCode>),
    /// The terms of one section whose text starts with the prefix's.
    Texts(TextPrefix<'a>),
    /// A prefix through an IRI's closing bracket, `<T>`: the term spelled
    /// so, and the IRIs whose text goes on past the bracket, one range only
    /// when no other IRI sorts between them ([`closed_iri_range`]).
    ClosedIri(TextPrefix<'a>),
    /// A bare `_`: the blank nodes (`blanks`), and the spellings of no kind
    /// that start with it, one range only when no other spelling sorts
    /// between them ([`underscore_range`]).
    Underscore {
        blanks: Range<TermCode>,
        others: TextPrefix<'a>,
    },
}

impl<'a> PrefixRange<'a> {
    /// What the terms spelled with `prefix` are in a dictionary of
    /// `sections`. A kind (`"`, `<`, `_:`) is its classes' codes, and an
    /// IRI or a blank node sorts by its text, so a prefix of one is a run
    /// of its section, as a prefix of a spelling of no kind is. A prefix
    /// inside a literal is an `InvalidInput` error: the literals sort by
    /// type and value, so the terms spelled with it are not one code range.
    pub(in super::super) fn of(prefix: &'a str, sections: &TypeSectionMap) -> Result<Self> {
        let texts = |class: TermClass, text: &'a str| TextPrefix {
            codes: sections.codes_of_class(class),
            class,
            text,
        };
        Ok(match prefix.as_bytes().first() {
            None => Self::Codes(sections.code_start()..sections.code_end()),
            Some(b'"') if prefix.len() == 1 => Self::Codes(sections.kind_ranges().literals),
            Some(b'"') => {
                return Err(VortexRdfError::InvalidInput(format!(
                    "the prefix {prefix:?} is inside a literal: literals sort by type and \
                     value, so the terms spelled with it are not one code range"
                )));
            }
            Some(b'<') if prefix.ends_with('>') => {
                Self::ClosedIri(texts(TermClass::Iri, &prefix[1..]))
            }
            Some(b'<') => Self::Texts(texts(TermClass::Iri, &prefix[1..])),
            Some(b'_') if prefix.len() == 1 => Self::Underscore {
                blanks: sections.kind_ranges().blanks,
                others: texts(TermClass::Foreign, prefix),
            },
            Some(b'_') if prefix.as_bytes()[1] == b':' => {
                Self::Texts(texts(TermClass::Blank, &prefix[1..]))
            }
            Some(_) => Self::Texts(texts(TermClass::Foreign, prefix)),
        })
    }
}

/// The code range of the terms spelled with `prefix`, an IRI through its
/// closing bracket: `exact`, the code of the term spelled so (`Ok`) or
/// where it would stand (`Err`), joined with `texts`, the codes of the IRIs
/// whose text goes on past the bracket. An `InvalidInput` error when
/// another IRI sorts between the two.
pub(in super::super) fn closed_iri_range(
    prefix: &str,
    exact: std::result::Result<TermCode, TermCode>,
    texts: Range<TermCode>,
) -> Result<Range<TermCode>> {
    match exact {
        Ok(code) if texts.is_empty() => Ok(code..code + 1),
        Err(at) if texts.is_empty() => Ok(at..at),
        Ok(code) if code + 1 == texts.start => Ok(code..texts.end),
        Ok(_) => Err(VortexRdfError::InvalidInput(format!(
            "the terms spelled with the prefix {prefix:?} are not one code range: IRIs sort \
             by their text, and another IRI sorts between them"
        ))),
        Err(_) => Ok(texts),
    }
}

/// The code range of the terms spelled with a bare `_`: `blanks`, the
/// blank nodes' codes, joined with `others`, the codes of the spellings of
/// no kind that start with it, which follow the blank nodes among the other
/// spellings. An `InvalidInput` error when another spelling sorts between
/// the two.
pub(in super::super) fn underscore_range(
    blanks: Range<TermCode>,
    others: Range<TermCode>,
) -> Result<Range<TermCode>> {
    if others.is_empty() {
        Ok(blanks)
    } else if blanks.is_empty() {
        Ok(others)
    } else if blanks.end == others.start {
        Ok(blanks.start..others.end)
    } else {
        Err(VortexRdfError::InvalidInput(
            "the terms spelled with the prefix \"_\" are not one code range: a spelling that \
             is no blank node sorts between the blank nodes and those that start with it"
                .to_owned(),
        ))
    }
}

/// The spelling a failed exact lookup of `term` retries with: its
/// [`canonical_spelling`], or `None` when that is `term` itself. Malformed
/// input is an error.
pub(in super::super) fn tolerant_fallback(term: &str) -> Result<Option<String>> {
    let canonical = canonical_spelling(term)?;
    Ok((canonical != term).then_some(canonical))
}

/// The first position of `range` where `is_below` fails, `is_below` holding
/// on a prefix of the range and failing on the rest; `range.end` when it
/// holds throughout. One probe per bisection step.
#[inline]
pub(in super::super) fn lower_bound_by(
    range: Range<usize>,
    mut is_below: impl FnMut(usize) -> bool,
) -> usize {
    let (mut lo, mut hi) = (range.start, range.end);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if is_below(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Whether the lower bound of the next of `left` sorted needles, among the
/// `len` positions past where the one before landed, is found in fewer
/// probes galloped out from there ([`gallop_lower_bound_by`]) than by a
/// bisection of `bisected` positions ([`lower_bound_by`]). Spread over the
/// positions, the needles put the next about `len / left` in; a bound `d`
/// positions in costs about `2 log2(d)` probes galloped, and a bisection
/// `log2(bisected)`, so it gallops while `(len / left)²` is below
/// `bisected`. Bisecting what is left (`bisected` = `len`), it gallops while
/// the needles left are more than the square root of the positions, so
/// neither way is ever much worse than one search of them per needle.
pub(in super::super) fn gallops(left: usize, len: usize, bisected: usize) -> bool {
    let (left, len, bisected) = (left as u128, len as u128, bisected as u128);
    len * len < left * left * bisected
}

/// [`lower_bound_by`] for a bound expected near `range.start`: the probes
/// step out from there, doubling each time, until one fails, then bisect the
/// last step, so a bound `d` positions in costs about `2 log2(d)` probes
/// however long the range.
pub(in super::super) fn gallop_lower_bound_by(
    range: Range<usize>,
    mut is_below: impl FnMut(usize) -> bool,
) -> usize {
    // Every position from `range.start` up to `lo` is below.
    let (mut lo, end) = (range.start, range.end);
    let mut step = 1;
    while lo < end {
        let probe = lo.saturating_add(step - 1).min(end - 1);
        if !is_below(probe) {
            return lower_bound_by(lo..probe, is_below);
        }
        lo = probe + 1;
        step = step.saturating_mul(2);
    }
    end
}

/// The position of `range` where `cmp` is `Equal` (`Ok`), `cmp` being
/// `Less` before it and `Greater` after it; with no such position, the
/// first where it is `Greater` (`Err`), `range.end` when it is `Less`
/// throughout. A bisection that returns on the first hit.
#[inline]
pub(in super::super) fn search_by(
    range: Range<usize>,
    mut cmp: impl FnMut(usize) -> Ordering,
) -> std::result::Result<usize, usize> {
    let (mut lo, mut hi) = (range.start, range.end);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match cmp(mid) {
            Ordering::Less => lo = mid + 1,
            Ordering::Equal => return Ok(mid),
            Ordering::Greater => hi = mid,
        }
    }
    Err(lo)
}
