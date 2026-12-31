//! The frozen term dictionary: a store's unique N-Triples spellings in the
//! dictionary's order, by type and then by value ([`order`](super::order)),
//! a term's code ([`TermCode`], `u64`) being its rank. The type section map
//! says which codes each type's terms have, so term → code is a search of
//! one part of one section, and a kind, an IRI prefix or a blank-node prefix
//! is one code range. The searches ([`search`]) and the candidate checks
//! ([`candidates`]) here serve the file-backed form too.

mod candidates;
mod search;

pub(super) use self::candidates::{check_candidates, outside_dictionary, split_verdicts};
pub(super) use self::search::{
    Batch, Needle, NeedleOrder, PrefixRange, TextPrefix, closed_iri_range, gallops, lower_bound_by,
    lower_bound_from, search_by, tolerant_fallback, underscore_range,
};

use std::ops::Range;

use vortex_buffer::Buffer;

use crate::error::{Result, VortexRdfError};
use crate::store::array::trusted_str;
use crate::store::schema::TermCode;

use super::order::{OrderedBy, TermValue, TypeSection, TypeSectionMap, ValueColumn};
use super::predicates::{KindRanges, TermPredicate};
use super::storage::{DictCursor, ResidentChunks};
use super::values::by_code::{CodeValuesBuilder, check_range, valued_positions, valued_runs};
use super::values::{CodeValues, ValueColumns, ValueStarts, ZonedDates};
use super::verdicts::{FilterRanges, VerdictReads, decide, order_of, ranges};
use super::window_search::{
    Bounded, Sought, WindowBounds as _, find_many_inside, group_by_window, search_bounds,
    search_inside,
};

/// The frozen term dictionary, its terms in the dictionary's order: term →
/// code by the part of the section the term's type names
/// ([`TypeSectionMap`]), then by the first and last terms of the chunks that
/// part is in, then a search of one chunk's terms, its search samples first
/// and then the run between two of them
/// ([`window_search`](super::window_search), as a file-backed dictionary
/// searches its windows); code → term by a read at the term's rank. A
/// single-term decode reads into one scratch buffer
/// ([`ResidentChunks::bytes_into`]); a search or a batch reads through a
/// cursor. Terms are read as UTF-8 unchecked ([`trusted_str`]), so they must
/// come from a Utf8 column of a store this crate wrote or the caller trusts.
/// Kept across calls: each searched FSST chunk's search samples
/// ([`SearchSamples`](super::window_search::SearchSamples)), about one term
/// in 512 within a fixed room per chunk, freed with the dictionary.
pub(crate) struct TermDictionary {
    /// The identity of this dictionary (see
    /// [`DictReader::dictionary_id`](crate::DictReader::dictionary_id)).
    id: u64,
    pub(super) terms: ResidentChunks,
    code_space: CodeSpace,
    /// The sections of the terms, by code.
    sections: TypeSectionMap,
    /// The kind ranges, read off the sections.
    kinds: KindRanges,
    /// Whether every IRI is spelled `<`, its text, `>`: read from the terms a
    /// build compresses, else the provenance of the child they were read
    /// from. Lets [`filter_codes`](Self::filter_codes) decide a `STR()`
    /// prefix over IRIs by a code range.
    bracketed_iris: bool,
    /// The values of the valued terms, by column.
    pub(super) values: ValueColumns,
    /// By section, where its valued terms' values start among those of each
    /// column they fill
    /// ([`ColumnValues::section_starts`](super::values::ColumnValues::section_starts)).
    value_starts: Box<[ValueStarts]>,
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

    /// The ranks of `codes`, a run of the sections' codes: from the first
    /// code up to one past the last at most, so each offset is a rank no
    /// greater than the term count, exact as a `usize`.
    #[inline]
    pub(super) fn ranks_of(self, codes: Range<TermCode>) -> Range<usize> {
        let base = self.base();
        (codes.start - base) as usize..(codes.end - base) as usize
    }
}

/// `sections` as the map of a dictionary of `code_space`: its first section
/// at the dictionary's first code. A `Deserialization` error when it holds
/// another number of terms than the dictionary.
pub(super) fn sections_over(
    sections: TypeSectionMap,
    code_space: CodeSpace,
) -> Result<TypeSectionMap> {
    if sections.term_count() != code_space.len() as u64 {
        return Err(VortexRdfError::Deserialization(format!(
            "the type sections hold {} terms, the dictionary {}",
            sections.term_count(),
            code_space.len()
        )));
    }
    sections.rebased(code_space.base())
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
    /// A dictionary over `terms`, which are in the dictionary's order and
    /// whose sections are `sections`, under a fresh identity, its IRIs
    /// bracketed as `bracketed_iris` says, the values of its valued terms
    /// `values`. A `Deserialization` error when the sections hold another
    /// number of terms, or name another number of valued terms for a column
    /// than it holds values.
    pub(super) fn new(
        terms: ResidentChunks,
        sections: TypeSectionMap,
        bracketed_iris: bool,
        values: ValueColumns,
    ) -> Result<Self> {
        let code_space = CodeSpace::new(terms.len());
        let sections = sections_over(sections, code_space)?;
        let value_starts = values.values.section_starts(&sections)?;
        Ok(Self {
            id: next_dictionary_id(),
            code_space,
            terms,
            kinds: sections.kind_ranges(),
            sections,
            bracketed_iris,
            values,
            value_starts,
        })
    }

    /// The value of the term `code`, read with no search; `None` for a term
    /// with no value (a term of a tail, or of a section with no column) and
    /// for a code no term has (a test inspection).
    #[cfg(test)]
    pub(crate) fn value_at(&self, code: TermCode) -> Option<super::order::TermValue> {
        let section = self.sections.section(self.sections.section_of_code(code)?);
        self.held_value(&section, code).ok()
    }

    /// The value of `code`, a valued term of `section` ([`order_of`]'s
    /// errors).
    fn held_value(&self, section: &TypeSection<'_>, code: TermCode) -> Result<TermValue> {
        let codes = code..code + 1;
        let value = match order_of(section, &codes)? {
            OrderedBy::Column(column) => {
                let at = self.value_index(section, column, code);
                self.values.values.get(column, at)
            }
            OrderedBy::ZonedDates => self.zoned_dates(section, &codes).get(0),
        };
        // In the column: every section's valued terms are counted in it.
        value.ok_or_else(|| {
            VortexRdfError::InvalidOperation(format!("code {code} has no value in its column"))
        })
    }

    /// The dates `codes`, a run of the valued terms of `section`, one of
    /// dates with a timezone.
    fn zoned_dates(&self, section: &TypeSection<'_>, codes: &Range<TermCode>) -> ZonedDates<'_> {
        self.values.values.zoned_dates(
            self.value_run(section, ValueColumn::Date, codes),
            self.value_run(section, ValueColumn::TzOffset, codes),
        )
    }

    /// Where the values of `codes`, a run of `section`'s valued terms, are
    /// among those of `column`, one the section's terms fill, which holds
    /// one for each valued term its sections name.
    fn value_run(
        &self,
        section: &TypeSection<'_>,
        column: ValueColumn,
        codes: &Range<TermCode>,
    ) -> Range<usize> {
        let first = self.value_index(section, column, codes.start);
        first..first + (codes.end - codes.start) as usize
    }

    /// Where the value of `code`, a valued term of `section`, is among those
    /// of `column`, one the section's terms fill.
    #[inline]
    fn value_index(&self, section: &TypeSection<'_>, column: ValueColumn, code: TermCode) -> usize {
        self.value_starts[section.index()].of(column) + (code - section.valued().start) as usize
    }

    /// The sections of the terms, by code.
    pub(crate) fn sections(&self) -> &TypeSectionMap {
        &self.sections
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

    /// A search of `ranks`, a run of the terms that ascend against `needle`
    /// ([`window_search`](super::window_search)): the rank of the term the
    /// needle is (`Ok`), or of the first of the run not below it (`Err`).
    /// The chunks' bounds answer what they can; else one chunk's terms are
    /// searched. FSST is not order-preserving, so the search cannot run
    /// over the compressed codes: every probe decompresses, through one
    /// cursor.
    fn search(
        &self,
        ranks: Range<usize>,
        needle: impl Sought + Copy,
    ) -> std::result::Result<usize, usize> {
        match search_bounds(&self.terms, ranks, needle) {
            Bounded::Answered(answer) => answer,
            Bounded::Inside { w, rows } => {
                let (start, _) = self.terms.extent(w);
                search_inside(&mut self.terms.chunk(w).cursor(), rows, needle)
                    .map(|row| start + row)
                    .map_err(|row| start + row)
            }
        }
    }

    /// The ranks `needle` is searched among: those of its part of its
    /// section, and for a needle with a value the run of that part's terms
    /// of its value, which the section's columns give with no term read
    /// ([`ColumnValues::equal_run`](super::values::ColumnValues::equal_run),
    /// [`ZonedDates::equal_run`]); no rank, where the needle would stand,
    /// when no term has the value.
    fn ranks_of(&self, needle: &Needle<'_>) -> Range<usize> {
        self.ranks_among(needle, needle.codes(&self.sections))
    }

    /// [`ranks_of`](Self::ranks_of) a needle whose part of its section is
    /// `codes` ([`Needle::codes`]).
    fn ranks_among(&self, needle: &Needle<'_>, codes: Range<TermCode>) -> Range<usize> {
        let ranks = self.code_space.ranks_of(codes.clone());
        let (Some(value), false) = (needle.key().value(), ranks.is_empty()) else {
            return ranks;
        };
        // The part is its section's valued part, which ascends by what the
        // needle's value does: every map's sections name the column their
        // class and label give.
        let Some(section) = self.sections.section_of_code(codes.start) else {
            return ranks;
        };
        let section = self.sections.section(section);
        // From the part's first term.
        let equal = match value.ordered_by() {
            OrderedBy::Column(column) => {
                let run = self.value_run(&section, column, &codes);
                let first = run.start;
                let equal = self.values.values.equal_run(column, run, value);
                equal.start - first..equal.end - first
            }
            OrderedBy::ZonedDates => self.zoned_dates(&section, &codes).equal_run(value),
        };
        ranks.start + equal.start..ranks.start + equal.end
    }

    /// The search of `needle` among the ranks it may be at
    /// ([`ranks_of`](Self::ranks_of)): its code (`Ok`), or that of the
    /// first term above it in the order (`Err`).
    fn search_needle(&self, needle: &Needle<'_>) -> std::result::Result<TermCode, TermCode> {
        let ranks = self.ranks_of(needle);
        let found = match needle.order() {
            NeedleOrder::Text(text) => self.search(ranks, text),
            NeedleOrder::Part(part) => self.search(ranks, part),
        };
        found
            .map(|rank| self.code_at(rank))
            .map_err(|rank| self.code_at(rank))
    }

    /// The code of `term` exactly as spelled; `None` when the dictionary does
    /// not hold that spelling. The term's type names its section, and only
    /// the part of it the term would be in is searched: a term of a section
    /// the dictionary lacks reads nothing.
    pub(crate) fn encode_exact(&self, term: &str) -> Option<TermCode> {
        self.search_needle(&Needle::of(term)).ok()
    }

    /// The code of the first term not below `needle` in the dictionary's
    /// order, the needle standing where its key puts it: a present term's
    /// own code, or where an absent one would sort, and one past the last
    /// code when every term is below it. Found as
    /// [`encode_exact`](Self::encode_exact) finds a term.
    pub(crate) fn lower_bound(&self, needle: &str) -> TermCode {
        let (Ok(code) | Err(code)) = self.search_needle(&Needle::of(needle));
        code
    }

    /// The codes of the terms of `texts`' section whose text starts with
    /// its prefix: two searches of the section.
    fn text_range(&self, texts: &TextPrefix<'_>) -> Range<TermCode> {
        let ranks = self.code_space.ranks_of(texts.codes.clone());
        let (Ok(lo) | Err(lo)) = self.search(ranks.clone(), |term: &[u8]| texts.start(term));
        let (Ok(hi) | Err(hi)) = self.search(lo..ranks.end, |term: &[u8]| texts.end(term));
        self.code_at(lo)..self.code_at(hi)
    }

    /// The half-open code range of the terms spelled with `prefix`
    /// ([`PrefixRange`]): a kind's (`"`, `<`, `_:`), read off the sections,
    /// or the run of the IRIs or of the blank nodes whose text starts with
    /// the prefix's. An `InvalidInput` error for a prefix inside a literal,
    /// whose terms are not one code range.
    pub(crate) fn prefix_range(&self, prefix: &str) -> Result<Range<TermCode>> {
        match PrefixRange::of(prefix, &self.sections)? {
            PrefixRange::Codes(codes) => Ok(codes),
            PrefixRange::Texts(texts) => Ok(self.text_range(&texts)),
            PrefixRange::ClosedIri(texts) => closed_iri_range(
                prefix,
                self.search_needle(&Needle::of(prefix)),
                self.text_range(&texts),
            ),
            PrefixRange::Underscore { blanks, others } => {
                underscore_range(blanks, self.text_range(&others))
            }
        }
    }

    /// The code ranges of the term kinds, read off the sections.
    pub(crate) fn kind_ranges(&self) -> &KindRanges {
        &self.kinds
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
    /// run in the order of the terms' keys, as a file-backed batch runs
    /// them: each is bounded to its part of its section, the chunks' bounds
    /// answer what they can, and the rest are grouped by chunk
    /// ([`group_by_window`]), each chunk searched through one cursor, each
    /// search running only past where the one before landed
    /// ([`find_many_inside`]), one scratch carried from chunk to chunk. Then
    /// each miss takes its canonical spelling's lookup, in input order, so
    /// the first malformed miss is the error, as the lookups one at a time
    /// report it.
    pub(crate) fn encode_many(&self, terms: &[&str]) -> Result<Vec<Option<TermCode>>> {
        let batch = Batch::of(terms, &self.sections);
        let mut codes = vec![None; terms.len()];
        let ranks = |at: usize| self.ranks_among(batch.needle(at), batch.codes(at));
        let needle = |at: usize| batch.needle(at).order();
        let inside = group_by_window(&self.terms, batch.order(), ranks, needle, |at, rank| {
            codes[at] = Some(self.code_at(rank));
        });
        let mut scratch = Vec::new();
        for (w, ats) in inside {
            let (start, _) = self.terms.extent(w);
            let mut cursor = self
                .terms
                .chunk(w)
                .cursor_with(std::mem::take(&mut scratch));
            find_many_inside(&mut cursor, &ats, needle, |at, local| {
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

    /// The code ranges `predicate` passes and those it leaves undecided
    /// over the whole dictionary ([`ranges`]): what
    /// [`filter_codes`](Self::filter_codes) decides for a candidate before
    /// it reads a term, as ranges of codes.
    pub(crate) fn filter_ranges(&self, predicate: &TermPredicate) -> Result<FilterRanges> {
        unwaited(ranges(self, &self.sections, predicate))
    }

    /// `predicate` over the candidate `codes`, which must ascend strictly
    /// inside the dictionary ([`check_candidates`]): `(passed, undecided)`,
    /// both ascending subsets of `codes`; a candidate in neither failed. A
    /// candidate its part of its section, a code range of its section's
    /// value column, the code range of a `STR()` prefix's IRIs or its own
    /// value decides is not read ([`decide`](super::verdicts::decide)):
    /// only the others are. Nothing is memoized.
    pub(crate) fn filter_codes(
        &self,
        predicate: &TermPredicate,
        codes: &[TermCode],
    ) -> Result<(Buffer<TermCode>, Buffer<TermCode>)> {
        check_candidates(codes, self.code_space)?;
        let (mut verdicts, read) = unwaited(decide(self, &self.sections, predicate, codes))?;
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

    /// The values `column` holds for `codes`, in any order and with
    /// repeats, a row a code: null at a code with no value in the column.
    /// An `InvalidInput` error for a code outside the dictionary.
    pub(crate) fn values_of_codes(
        &self,
        column: ValueColumn,
        codes: &[TermCode],
    ) -> Result<CodeValues> {
        let mut placed = Vec::new();
        valued_positions(&self.sections, column, codes, |position, section, code| {
            placed.push((position, self.value_index(section, column, code)));
        })?;
        let mut rows = CodeValuesBuilder::nulls(column, codes.len(), self.values.decimal);
        rows.put_each(&self.values.values, placed.into_iter());
        Ok(rows.finish())
    }

    /// [`values_of_codes`](Self::values_of_codes) over every code of
    /// `codes`, ascending. An `InvalidInput` error for a range that is
    /// reversed or leaves the dictionary.
    pub(crate) fn values_of_range(
        &self,
        column: ValueColumn,
        codes: Range<TermCode>,
    ) -> Result<CodeValues> {
        let len = check_range(&self.sections, &codes)?;
        let mut rows = CodeValuesBuilder::nulls(column, len, self.values.decimal);
        for (section, run) in valued_runs(&self.sections, column, codes.clone()) {
            let held = self.value_run(&section, column, &run);
            let at = (run.start - codes.start) as usize;
            rows.put_run(at, &self.values.values, held);
        }
        Ok(rows.finish())
    }
}

/// What `reads` of a resident dictionary's values give: they are in memory,
/// so the future is complete when first polled.
fn unwaited<T>(reads: impl Future<Output = T>) -> T {
    use futures::FutureExt as _;
    reads
        .now_or_never()
        .unwrap_or_else(|| unreachable!("a resident dictionary's values are read without waiting"))
}

impl VerdictReads for TermDictionary {
    async fn value_of(&self, section: &TypeSection<'_>, code: TermCode) -> Result<TermValue> {
        self.held_value(section, code)
    }

    async fn first_not(
        &self,
        section: &TypeSection<'_>,
        codes: Range<TermCode>,
        below: impl Fn(TermValue) -> bool + Send + Sync,
    ) -> Result<TermCode> {
        if codes.is_empty() {
            return Ok(codes.start);
        }
        let past = match order_of(section, &codes)? {
            OrderedBy::Column(column) => {
                let run = self.value_run(section, column, &codes);
                let first = run.start;
                self.values.values.first_not(column, run, below) - first
            }
            OrderedBy::ZonedDates => self.zoned_dates(section, &codes).first_not(below),
        };
        Ok(codes.start + past as TermCode)
    }

    async fn iri_prefix_codes(&self, prefix: &str) -> Result<Option<Range<TermCode>>> {
        if !self.bracketed_iris {
            return Ok(None);
        }
        // The prefix holds no `>`, so it names one run of the IRIs.
        self.prefix_range(&format!("<{prefix}")).map(Some)
    }
}

#[cfg(test)]
mod tests;
