//! The searches both dictionary forms make: a lookup's needle in the
//! dictionary's order ([`Needle`]), what the terms spelled with a prefix
//! are in it ([`PrefixRange`]), the bisections and gallops over sorted
//! positions ([`lower_bound_by`], [`lower_bound_from`], [`search_by`]),
//! and the spelling a failed exact lookup retries with
//! ([`tolerant_fallback`]).

use std::cmp::Ordering;
use std::ops::Range;

use crate::common::terms::canonical_spelling;
use crate::error::{Result, VortexRdfError};
use crate::store::schema::TermCode;

use super::super::order::key::{PartOrder, TextOrder, spelled_text};
use super::super::order::{TermClass, TermKey, TypeSectionMap};

/// A lookup's needle: a spelling's place in the dictionary's order. The
/// dictionary holds it, if at all, in one part of one section
/// ([`codes`](Self::codes)), whose terms compare with it by their value or
/// their text, or by their spelling in a tail ([`order`](Self::order)).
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

    /// How a term among the needle's [`codes`](Self::codes) compares with
    /// the needle: what its searches hold, read once.
    #[inline]
    pub(in super::super) fn order(&self) -> NeedleOrder<'_> {
        match self.key.text_order() {
            Some(text) => NeedleOrder::Text(text),
            None => NeedleOrder::Part(self.key.part_order()),
        }
    }
}

/// How the terms a needle is searched among compare with it
/// ([`Needle::order`]). A window's search is compiled for each of the two
/// and takes the one inside: a text's reads a long term by its start, and
/// the choice, made at each comparison, would slow the others'.
#[derive(Clone, Copy, Debug)]
pub(in super::super) enum NeedleOrder<'n> {
    /// Strings, or language-tagged strings of one tag, by their texts.
    Text(TextOrder<'n>),
    /// The terms of any other part of a section.
    Part(PartOrder<'n>),
}

/// What a batch's order reads of one needle, side by side so that a
/// comparison of two reads nothing else.
struct Placed<'n> {
    /// The first code of the needle's part of its section.
    part: TermCode,
    /// The needle's part text ([`TermKey::part_text`]).
    text: &'n [u8],
    /// The needle's position in the batch.
    at: usize,
}

/// The needles at `a` and `b` by their keys: what a batch's order falls to
/// for two needles their part and their part text do not tell apart, kept
/// out of its sort's line.
#[cold]
#[inline(never)]
fn key_cmp(needles: &[Needle<'_>], a: usize, b: usize) -> Ordering {
    needles[a].key.cmp(&needles[b].key)
}

/// The exact lookups of a batch, readied to run in the dictionary's order:
/// each term's needle, the codes it is searched among
/// ([`Needle::codes`]), and the batch's positions in the order the lookups
/// run in.
///
/// The parts of the sections stand in the order by their first codes, and
/// a part's needles by key, so the needles a dictionary has codes for run
/// in the order of their keys. Two of one part are told apart by their
/// part text ([`TermKey::part_text`]) wherever it differs, a comparison of
/// bytes, and by their keys only when it ties. A needle with no code to be
/// searched among stands where its part would start.
pub(in super::super) struct Batch<'a> {
    needles: Vec<Needle<'a>>,
    codes: Vec<Range<TermCode>>,
    order: Vec<usize>,
}

impl<'a> Batch<'a> {
    /// The lookups of `terms` in a dictionary of `sections`. Terms of one
    /// kind often come together, so `sections` is asked once for a run of
    /// terms of one part of one section.
    pub(in super::super) fn of(terms: &[&'a str], sections: &TypeSectionMap) -> Self {
        let needles: Vec<Needle<'a>> = terms.iter().map(|term| Needle::of(term)).collect();
        let mut codes: Vec<Range<TermCode>> = Vec::with_capacity(needles.len());
        for (at, needle) in needles.iter().enumerate() {
            let part = match at.checked_sub(1) {
                Some(before) if needle.key.same_part(&needles[before].key) => codes[before].clone(),
                _ => needle.codes(sections),
            };
            codes.push(part);
        }
        let placed: Vec<Placed<'_>> = needles
            .iter()
            .zip(&codes)
            .enumerate()
            .map(|(at, (needle, codes))| Placed {
                part: codes.start,
                text: needle.key.part_text(),
                at,
            })
            .collect();
        // Sorted by reference: a comparison reads its two needles with no
        // index to check, and a move is of one word.
        let mut sorted: Vec<&Placed<'_>> = placed.iter().collect();
        sorted.sort_unstable_by(|a, b| {
            match a.part.cmp(&b.part).then_with(|| a.text.cmp(b.text)) {
                Ordering::Equal => key_cmp(&needles, a.at, b.at),
                unequal => unequal,
            }
        });
        let order = sorted.iter().map(|placed| placed.at).collect();
        Self {
            needles,
            codes,
            order,
        }
    }

    /// The needle of the term at `at` of the batch.
    #[inline]
    pub(in super::super) fn needle(&self, at: usize) -> &Needle<'a> {
        &self.needles[at]
    }

    /// The codes the term at `at` is searched among.
    #[inline]
    pub(in super::super) fn codes(&self, at: usize) -> Range<TermCode> {
        self.codes[at].clone()
    }

    /// The batch's positions, in the order their lookups run in.
    pub(in super::super) fn order(&self) -> &[usize] {
        &self.order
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
        spelled_text(self.class, term).unwrap_or(term)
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
/// probes galloped out from there ([`lower_bound_from`]) than by a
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

/// [`lower_bound_by`], galloped when `gallop`, for a bound expected near
/// `range.start`: the probes step out from there, doubling each time, until
/// one fails, then bisect the last step, so a bound `d` positions in costs
/// about `2 log2(d)` probes however long the range. One loop makes every
/// probe of either search, so a comparison that is compiled in line is
/// there once.
#[inline]
pub(in super::super) fn lower_bound_from(
    range: Range<usize>,
    gallop: bool,
    mut is_below: impl FnMut(usize) -> bool,
) -> usize {
    // Every position before `lo` is below, and none from `hi` on.
    let (mut lo, mut hi) = (range.start, range.end);
    // How far the next probe steps out: nowhere once a probe has failed,
    // when what is left is bisected.
    let mut step = usize::from(gallop);
    while lo < hi {
        let probe = match step {
            0 => lo + (hi - lo) / 2,
            step => lo.saturating_add(step - 1).min(hi - 1),
        };
        if is_below(probe) {
            lo = probe + 1;
            step = step.saturating_mul(2);
        } else {
            hi = probe;
            step = 0;
        }
    }
    lo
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
