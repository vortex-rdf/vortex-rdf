//! The frozen term dictionary: a store's unique N-Triples spellings, sorted,
//! a term's code ([`TermCode`], `u64`) being its rank. Code order is the
//! spellings' byte order, so term → code is a binary search over the held
//! terms and a spelling prefix is one code range. The searches ([`search`])
//! and the candidate checks ([`candidates`]) here serve the file-backed form
//! too.

mod candidates;
mod search;

pub(super) use self::candidates::{
    check_candidates, decide_iris, iri_prefix_to_decide, kind_verdicts, split_verdicts,
};
pub(super) use self::search::{
    find_by, gallop_lower_bound_by, gallops, lower_bound_by, prefix_range_from, prefix_successor,
    tolerant_fallback,
};

use std::ops::Range;
use std::sync::OnceLock;

use vortex_buffer::Buffer;

use crate::error::{Result, VortexRdfError};
use crate::store::array::trusted_str;
use crate::store::schema::TermCode;

use super::predicates::{KindRanges, TermPredicate};
use super::storage::{DictCursor, ResidentChunks};
use super::window_search::{
    Bounded, WindowBounds as _, find_by_bounds, find_inside, find_many_inside, group_by_window,
    lower_bound_by_bounds, lower_bound_inside,
};

/// The frozen, sorted term dictionary: term → code by the chunks' first and
/// last terms, then a search of one chunk's terms, its search samples first
/// and then the run between two of them
/// ([`window_search`](super::window_search), as a file-backed dictionary
/// searches its windows), code → term by a read at the term's rank. A
/// single-term decode reads into one scratch buffer
/// ([`ResidentChunks::bytes_into`]); a search or a batch reads through a
/// cursor. Terms are read as UTF-8 unchecked ([`trusted_str`]), so they must
/// come from a Utf8 column of a store this crate wrote or the caller trusts.
/// Kept across calls: the kind ranges, and each searched FSST chunk's search
/// samples ([`SearchSamples`](super::window_search::SearchSamples)), about
/// one term in 512 within a fixed room per chunk, freed with the dictionary.
pub(crate) struct TermDictionary {
    /// The identity of this dictionary (see
    /// [`DictReader::dictionary_id`](crate::DictReader::dictionary_id)).
    id: u64,
    pub(super) terms: ResidentChunks,
    code_space: CodeSpace,
    /// The kind ranges, computed on first use.
    kinds: OnceLock<KindRanges>,
    /// Whether every IRI is spelled `<`, its text, `>`: read from the terms a
    /// build compresses, else the provenance of the child they were read
    /// from. Lets [`filter_codes`](Self::filter_codes) decide a `STR()`
    /// prefix over IRIs by a code range.
    bracketed_iris: bool,
}

/// The rank of `code` in a dictionary of `len` terms from `base`; `None` when
/// no term has that code. The one code → rank conversion, checked: a code
/// past what a `usize` holds (on a 32-bit target) is outside, never wrapped
/// onto another term.
#[inline]
fn code_rank(code: TermCode, base: TermCode, len: usize) -> Option<usize> {
    let rank = usize::try_from(code.checked_sub(base)?).ok()?;
    (rank < len).then_some(rank)
}

/// The codes of a dictionary's terms: each term's rank offset by the first
/// term's code. Both residencies convert between code and rank through one.
#[derive(Clone, Copy)]
pub(super) struct CodeSpace {
    /// The code of the first term: 0, unless the tests' `CodeBase` hook
    /// starts this thread's dictionaries past `u32::MAX`, so a few terms
    /// exercise codes no 32-bit width holds. Read once per dictionary.
    #[cfg(test)]
    base: TermCode,
    len: usize,
}

impl CodeSpace {
    /// The codes of `len` terms, from 0 (from the `CodeBase` hook's base
    /// under the tests).
    pub(super) fn new(len: usize) -> Self {
        Self {
            #[cfg(test)]
            base: crate::store::test_hooks::code_base().unwrap_or(0),
            len,
        }
    }

    /// The code of the first term: 0 outside the tests' code-base hook.
    #[inline]
    pub(super) fn base(self) -> TermCode {
        #[cfg(test)]
        {
            self.base
        }
        #[cfg(not(test))]
        {
            0
        }
    }

    #[inline]
    pub(super) fn len(self) -> usize {
        self.len
    }

    /// The rank of `code`; `None` when no term has it.
    #[inline]
    pub(super) fn rank_of(self, code: TermCode) -> Option<usize> {
        code_rank(code, self.base(), self.len)
    }

    /// The code of the term at `rank`. Lossless: a `usize` is at most 64
    /// bits on every target.
    #[inline]
    pub(super) fn code_at(self, rank: usize) -> TermCode {
        self.base() + rank as TermCode
    }

    /// One past the last code: every code is below it.
    #[inline]
    pub(super) fn code_end(self) -> TermCode {
        self.code_at(self.len)
    }
}

/// The rank of `code` in `code_space`; a `Deserialization` error for a code
/// outside it.
pub(super) fn check_code(code: TermCode, code_space: CodeSpace) -> Result<usize> {
    code_space.rank_of(code).ok_or_else(|| {
        VortexRdfError::Deserialization(format!(
            "Term code {} out of dictionary bounds ({})",
            code,
            code_space.len()
        ))
    })
}

/// The next dictionary identity (see
/// [`DictReader::dictionary_id`](crate::DictReader::dictionary_id)), from one
/// process-wide counter shared by resident and file-backed dictionaries.
pub(crate) fn next_dictionary_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

impl TermDictionary {
    /// A dictionary over `terms`, under a fresh identity, its IRIs bracketed
    /// as `bracketed_iris` says.
    pub(super) fn new(terms: ResidentChunks, bracketed_iris: bool) -> Self {
        Self {
            id: next_dictionary_id(),
            code_space: CodeSpace::new(terms.len()),
            terms,
            kinds: OnceLock::new(),
            bracketed_iris,
        }
    }

    /// Whether every IRI is spelled `<`, its text, `>`.
    pub(crate) fn bracketed_iris(&self) -> bool {
        self.bracketed_iris
    }

    /// Test hook: claim bracketed IRIs whatever the terms, so a test tells a
    /// verdict from the code range from one from reading the term.
    #[cfg(test)]
    pub(crate) fn claim_bracketed_iris(&mut self, bracketed_iris: bool) {
        self.bracketed_iris = bracketed_iris;
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    #[inline]
    pub(super) fn code_space(&self) -> CodeSpace {
        self.code_space
    }

    /// The rank of `code`; `None` when no term has it.
    #[inline]
    pub(crate) fn rank_of(&self, code: TermCode) -> Option<usize> {
        self.code_space.rank_of(code)
    }

    #[inline]
    pub(crate) fn code_at(&self, rank: usize) -> TermCode {
        self.code_space.code_at(rank)
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.code_space.len()
    }

    /// A cursor over the terms. A read borrows the cursor's scratch until the
    /// next read, so holding several terms at once (a quad's four roles)
    /// takes one cursor each.
    pub(super) fn cursor(&self) -> DictCursor<'_> {
        self.terms.cursor()
    }

    /// The spelling of `code`; `None` when no term has it.
    pub(crate) fn decode(&self, code: TermCode) -> Option<String> {
        let rank = self.rank_of(code)?;
        let mut scratch = Vec::new();
        Some(trusted_str(self.terms.bytes_into(rank, &mut scratch)).to_owned())
    }

    /// The code of `term` exactly as spelled; `None` when the dictionary does
    /// not hold that spelling. The chunk is found by the chunks' bounds, which
    /// answer a chunk's first and last term and a term between two chunks
    /// with no read; else one chunk's inner terms are searched. FSST is not
    /// order-preserving, so the search cannot run over the compressed codes:
    /// every probe decompresses, through one cursor.
    pub(crate) fn encode_exact(&self, term: &str) -> Option<TermCode> {
        let needle = term.as_bytes();
        let rank = match find_by_bounds(&self.terms, needle) {
            Bounded::Answered(rank) => rank?,
            Bounded::Inside(w) => {
                let (start, rows) = self.terms.extent(w);
                start + find_inside(&mut self.terms.chunk(w).cursor(), rows, needle)?
            }
        };
        Some(self.code_at(rank))
    }

    /// The code of the first term not below `needle` in byte order: a present
    /// term's own code, or where an absent one would sort, and one past the
    /// last code when every term is below it. Found as
    /// [`encode_exact`](Self::encode_exact) finds a term: one chunk's inner
    /// terms searched at most.
    pub(crate) fn lower_bound(&self, needle: &[u8]) -> TermCode {
        let rank = match lower_bound_by_bounds(&self.terms, needle, self.len()) {
            Bounded::Answered(rank) => rank,
            Bounded::Inside(w) => {
                let (start, rows) = self.terms.extent(w);
                start + lower_bound_inside(&mut self.terms.chunk(w).cursor(), rows, needle)
            }
        };
        self.code_at(rank)
    }

    /// The half-open code range of the terms spelled with `prefix`: the lower
    /// bounds of `prefix` and of its [`prefix_successor`]. A term kind (`"`,
    /// `<`, `_:`) and an IRI namespace are each a prefix.
    pub(crate) fn prefix_range(&self, prefix: &str) -> Range<TermCode> {
        let lo = self.lower_bound(prefix.as_bytes());
        let hi = prefix_successor(prefix.as_bytes()).map(|successor| self.lower_bound(&successor));
        prefix_range_from(lo, hi, self.code_space.code_end())
    }

    /// The code ranges of the term kinds, computed on first use.
    pub(crate) fn kind_ranges(&self) -> &KindRanges {
        self.kinds.get_or_init(|| {
            let first_is_empty =
                self.len() > 0 && self.terms.bytes_into(0, &mut Vec::new()).is_empty();
            KindRanges::new(
                self.code_space.base(),
                first_is_empty,
                self.prefix_range("\""),
                self.prefix_range("<"),
                self.prefix_range("_:"),
                self.code_space.code_end(),
            )
        })
    }

    /// The code of `term`, tolerant of spelling: the exact lookup, then that of
    /// its canonical spelling when it differs ([`tolerant_fallback`]).
    /// Malformed input is an error, not an absence.
    pub(crate) fn encode(&self, term: &str) -> Result<Option<TermCode>> {
        if let Some(code) = self.encode_exact(term) {
            return Ok(Some(code));
        }
        Ok(tolerant_fallback(term)?.and_then(|canonical| self.encode_exact(&canonical)))
    }

    /// [`encode`](Self::encode) over a batch, in order. The exact lookups
    /// run in the terms' byte order, as a file-backed batch runs them: the
    /// chunks' bounds answer what they can, and the rest are grouped by chunk
    /// ([`group_by_window`]), each chunk searched through one cursor, each
    /// search running only past where the one before landed
    /// ([`find_many_inside`]), one scratch carried from chunk to chunk. Then
    /// each miss takes its canonical spelling's lookup, in input order, so
    /// the first malformed miss is the error, as the lookups one at a time
    /// report it.
    pub(crate) fn encode_many(&self, terms: &[&str]) -> Result<Vec<Option<TermCode>>> {
        let mut order: Vec<usize> = (0..terms.len()).collect();
        order.sort_unstable_by_key(|&at| terms[at]);
        let mut codes = vec![None; terms.len()];
        let needle = |at: usize| terms[at].as_bytes();
        let inside = group_by_window(&self.terms, &order, needle, |at, rank| {
            codes[at] = Some(self.code_at(rank));
        });
        let mut scratch = Vec::new();
        for (w, ats) in inside {
            let (start, rows) = self.terms.extent(w);
            let mut cursor = self
                .terms
                .chunk(w)
                .cursor_with(std::mem::take(&mut scratch));
            find_many_inside(&mut cursor, rows, &ats, needle, |at, local| {
                codes[at] = Some(self.code_at(start + local));
            });
            scratch = cursor.take_scratch();
        }
        for (code, term) in codes.iter_mut().zip(terms) {
            if code.is_none() {
                *code =
                    tolerant_fallback(term)?.and_then(|canonical| self.encode_exact(&canonical));
            }
        }
        Ok(codes)
    }

    /// [`decode`](Self::decode) over a batch, in order, each term handed to
    /// `visit(position, term)` borrowed from one cursor, whose chunk cursors
    /// stay warm across the batch; an out-of-range code visits as `None`.
    pub(crate) fn decode_many_with(
        &self,
        codes: &[TermCode],
        mut visit: impl FnMut(usize, Option<&str>),
    ) {
        let mut cursor = self.cursor();
        for (i, &code) in codes.iter().enumerate() {
            let term = self.rank_of(code).map(|rank| cursor.str_at(rank));
            visit(i, term);
        }
    }

    /// [`decode_many_with`](Self::decode_many_with), one owned string per
    /// position.
    pub(crate) fn decode_many(&self, codes: &[TermCode]) -> Vec<Option<String>> {
        let mut terms = vec![None; codes.len()];
        self.decode_many_with(codes, |i, term| terms[i] = term.map(str::to_owned));
        terms
    }

    /// `predicate` over the candidate `codes`, which must ascend strictly
    /// inside the dictionary ([`check_candidates`]): `(passed, undecided)`,
    /// both ascending subsets of `codes`; a candidate in neither failed. Only
    /// the candidates their kind does not decide
    /// ([`TermPredicate::kind_verdict`]) are read, less the IRIs a `STR()`
    /// prefix decides by its code range ([`decide_iris`]). Nothing is
    /// memoized.
    pub(crate) fn filter_codes(
        &self,
        predicate: &TermPredicate,
        codes: &[TermCode],
    ) -> Result<(Buffer<TermCode>, Buffer<TermCode>)> {
        check_candidates(codes, self.code_space)?;
        let kinds = self.kind_ranges();
        let (mut verdicts, mut read) = kind_verdicts(predicate, kinds, codes);
        if let Some(prefix) =
            iri_prefix_to_decide(predicate, self.bracketed_iris, kinds, codes, &read)
        {
            let passing = self.prefix_range(&format!("<{prefix}"));
            decide_iris(&mut verdicts, &mut read, codes, &kinds.iris, &passing);
        }
        let mut cursor = self.cursor();
        let mut scratch = String::new();
        for at in read {
            // In range: the candidates were checked above.
            if let Some(rank) = self.rank_of(codes[at]) {
                verdicts[at] = predicate.eval_with(cursor.str_at(rank), &mut scratch);
            }
        }
        Ok(split_verdicts(codes, &verdicts))
    }
}

#[cfg(test)]
mod tests;
