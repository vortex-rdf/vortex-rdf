//! How a resolved store reaches its term dictionary ([`DictAccess`]): held
//! whole in memory, or left in the file's `dictionary` child and read on
//! demand. Beside the seam are the public handles on a store's dictionary,
//! [`DictSnapshot`] and [`DictReader`].

use std::ops::Range;
use std::sync::Arc;

use vortex_buffer::Buffer;

use crate::error::Result;
use crate::store::layouts::{PatternCodes, QuadPattern, TermRef};
use crate::store::schema::TermCode;

use super::FileBackedDict;
use super::order::{TypeSectionMap, ValueColumn};
use super::predicates::{KindRanges, TermPredicate};
use super::term_dict::TermDictionary;
use super::values::CodeValues;
use super::verdicts::FilterRanges;

/// How a resolved Dictionary layout reaches its term dictionary: whole in
/// memory (`Resident`), or left in the file's `dictionary` child and read on
/// demand (`FileBacked`), which makes term ↔ code translation asynchronous.
/// During a match the dictionary does I/O in
/// [`resolve_pattern`](Self::resolve_pattern) only: that async prelude
/// resolves the bound roles into the match's [`PatternCodes`] witness,
/// which only the prelude mints, so the synchronous match core answers from
/// those codes and never touches the dictionary. Paths that need the whole
/// column take [`resident`](Self::resident), or lift a file-backed
/// dictionary transiently with [`ensure_resident`](Self::ensure_resident).
#[derive(Clone)]
pub(crate) enum DictAccess {
    /// The whole dictionary in memory (FSST-compressed or canonical).
    Resident(Arc<TermDictionary>),
    /// The dictionary left in its file, read through the leaves a call
    /// touches: what every file store opens with, unless the child's shape
    /// declines it
    /// ([`VortexRdfStore::from_file`](crate::store::VortexRdfStore::from_file)).
    /// A build without `file-io` has none: its [`FileBackedDict`] has no
    /// values, so the arms over this variant never run there.
    #[cfg_attr(not(feature = "file-io"), expect(dead_code))]
    FileBacked(FileBackedDict),
}

impl DictAccess {
    /// Resolve the bound terms of `pattern` into `codes`, the witness the
    /// async prelude
    /// ([`prepare_pattern`](crate::store::layouts::ResolvedLayout::prepare_pattern))
    /// minted with its code slots already taken. A resident dictionary
    /// resolves them one by one, in `s`, `p`, `o`, `g` order, and stops at
    /// the first it lacks: the pattern is then provably empty
    /// (`Prepared::Empty`), so no match reads the codes of the roles after
    /// it. A file-backed one searches every term slot at once, its window
    /// reads overlapped.
    pub(in crate::store::layouts) async fn resolve_pattern(
        &self,
        pattern: QuadPattern<'_>,
        codes: &mut PatternCodes,
    ) -> Result<()> {
        match self {
            DictAccess::Resident(dict) => {
                for term in pattern.bound_roles() {
                    if codes.resolve(term, |t| dict.encode_exact(t)).is_none() {
                        break;
                    }
                }
            }
            // One window search per term slot (a code slot is taken). The
            // searches are independent and run overlapped, so each term is
            // rendered into its own String.
            DictAccess::FileBacked(fb) => {
                let terms: Vec<_> = pattern
                    .bound_roles()
                    .filter(|term| term.code().is_none())
                    .collect();
                let rendered: Vec<String> = terms.iter().map(TermRef::rendered).collect();
                let resolved =
                    futures::future::join_all(rendered.iter().map(|t| fb.encode_exact(t))).await;
                for (term, code) in terms.into_iter().zip(resolved) {
                    codes.seed(term, code?);
                }
            }
        }
        Ok(())
    }

    /// The in-memory dictionary; `None` when file-backed.
    pub(crate) fn resident(&self) -> Option<&Arc<TermDictionary>> {
        match self {
            DictAccess::Resident(dict) => Some(dict),
            DictAccess::FileBacked(_) => None,
        }
    }

    /// A handle on the dictionary under either residency: a clone of this
    /// access (an `Arc` bump).
    pub(crate) fn reader(&self) -> DictReader {
        DictReader(self.clone())
    }

    /// The whole dictionary in memory, lifting a file-backed one with one
    /// term-column scan. The lift is transient, never cached into the
    /// access, so the store keeps its file-backed footprint.
    pub(crate) async fn ensure_resident(&self) -> Result<Arc<TermDictionary>> {
        match self {
            DictAccess::Resident(dict) => Ok(Arc::clone(dict)),
            DictAccess::FileBacked(fb) => Ok(Arc::new(fb.lift_resident().await?)),
        }
    }

    /// Whether the terms are read from the file on demand, so a decode goes
    /// through the file (async).
    pub(crate) fn is_file_backed(&self) -> bool {
        match self {
            DictAccess::Resident(_) => false,
            DictAccess::FileBacked(_) => true,
        }
    }

    /// The identity of the dictionary (see [`DictReader::dictionary_id`]).
    pub(crate) fn id(&self) -> u64 {
        match self {
            DictAccess::Resident(dict) => dict.id(),
            DictAccess::FileBacked(dict) => dict.id(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            DictAccess::Resident(dict) => dict.len(),
            DictAccess::FileBacked(dict) => dict.len(),
        }
    }
}

/// An immutable handle on a Dictionary-layout store's resident term
/// dictionary, taken with [`DictReader::snapshot`]. Cloning is an `Arc`
/// bump; the snapshot keeps only the dictionary alive, not the store or its
/// quad columns.
///
/// **Term codes are only meaningful against the dictionary they were produced
/// with.** Every build encodes its own dictionary, so a code decodes through
/// the dictionary of the store it came from, or a snapshot of it, never
/// through another store's, where it can silently resolve to another term.
#[derive(Clone)]
pub struct DictSnapshot(pub(crate) Arc<TermDictionary>);

impl DictSnapshot {
    /// The N-Triples spelling of `code`; `None` when the code is out of
    /// range.
    pub fn decode(&self, code: TermCode) -> Option<String> {
        self.0.decode(code)
    }

    /// The code of `term` (its rank in the sorted dictionary); `None` when
    /// the dictionary does not hold it. Tolerant of spelling: an IRI with or
    /// without angle brackets, a literal's escape variants, an `xsd:string`
    /// typing, an upper-case language tag and the default-graph spellings
    /// (`""`, `default`, `[]`) all resolve to the stored form's code.
    /// Malformed input is an
    /// [`InvalidInput`](crate::VortexRdfError::InvalidInput) error.
    pub fn encode(&self, term: &str) -> Result<Option<TermCode>> {
        self.0.encode(term)
    }

    /// Number of terms in the dictionary.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the dictionary holds no terms.
    pub fn is_empty(&self) -> bool {
        self.0.len() == 0
    }

    /// The identity of the snapshot's dictionary (see
    /// [`DictReader::dictionary_id`]).
    pub fn dictionary_id(&self) -> u64 {
        self.0.id()
    }

    /// [`encode`](Self::encode) over a batch, in order.
    pub fn encode_many(&self, terms: &[&str]) -> Result<Vec<Option<TermCode>>> {
        self.0.encode_many(terms)
    }

    /// [`decode`](Self::decode) over a batch, in order, through one cursor;
    /// an out-of-range code decodes to `None`.
    pub fn decode_many(&self, codes: &[TermCode]) -> Vec<Option<String>> {
        self.0.decode_many(codes)
    }

    /// [`decode_many`](Self::decode_many) without a `String` per term:
    /// `visit(i, term)` is called once for each position `i` of `codes`, in
    /// order, with the spelling borrowed from the cursor (`None` for an
    /// out-of-range code).
    pub fn decode_many_with(&self, codes: &[TermCode], visit: impl FnMut(usize, Option<&str>)) {
        self.0.decode_many_with(codes, visit);
    }

    /// The code of the first term not below `term` in the dictionary's
    /// order (by type, then by value: see [`sections`](Self::sections)),
    /// `term` standing where its own type and value put it: a present
    /// term's own code, or where an absent one would sort; the dictionary's
    /// size when every term is below it.
    pub fn lower_bound(&self, term: &str) -> TermCode {
        self.0.lower_bound(term)
    }

    /// The half-open code range `(lo, hi)` of the terms spelled with
    /// `prefix`: a term kind's (`"` for literals, `<` for IRIs, `_` for
    /// blank nodes), or the IRIs or the blank nodes spelled with a longer
    /// prefix (an IRI namespace, `<http://example.org/`), which sort by
    /// their text. Literals sort by type and value, so the literals spelled
    /// with a longer prefix are not one range: an
    /// [`InvalidInput`](crate::VortexRdfError::InvalidInput) error.
    pub fn prefix_range(&self, prefix: &str) -> Result<(TermCode, TermCode)> {
        let range = self.0.prefix_range(prefix)?;
        Ok((range.start, range.end))
    }

    /// The code ranges of the term kinds.
    pub fn kind_ranges(&self) -> KindRanges {
        self.0.kind_ranges().clone()
    }

    /// The type section map: the dictionary's sections in code order, each
    /// the terms of one class and one language tag or datatype. Codes rank
    /// the terms by section, and inside one by value or by text, so a type's
    /// terms are a code range read off the map with no term read.
    pub fn sections(&self) -> &TypeSectionMap {
        self.0.sections()
    }

    /// `predicate` over the candidate `codes`, which must ascend strictly
    /// inside the dictionary (else an `InvalidInput` error):
    /// `(passed, undecided)`, both ascending subsets of `codes`. An undecided
    /// candidate is for a full SPARQL engine to decide; one in neither fails
    /// the predicate. A candidate is decided with no term read where its type
    /// section, or its part of one, decides it (a kind, a datatype, a
    /// language tag; as undecided, under a comparison with a date or a
    /// dateTime, the values of the constant's datatype that have a timezone
    /// where the constant has none or none where it has one, all of that
    /// datatype's values where the constant is out of the columns' range, and
    /// the tail of those with a timezone), where its code does (a comparison
    /// of numbers, dates or dateTimes passes one code range of a section,
    /// found by searching the section's values, and a `STR()` prefix the one
    /// code range of its IRIs) and where its value does (a decimal whose
    /// section holds long fractions, against a float or a double). The others
    /// are read, each once: the tail of a numeric section, that of the dates
    /// and of the dateTimes without a timezone, and the candidates of a
    /// predicate on a term's text. A conjunction ([`TermPredicate::All`])
    /// fails a candidate one member fails by its section or its code, and
    /// evaluates all its members on the one read of any other. Nothing is
    /// memoized.
    pub fn filter_codes(
        &self,
        predicate: &TermPredicate,
        codes: &[TermCode],
    ) -> Result<(Buffer<TermCode>, Buffer<TermCode>)> {
        self.0.filter_codes(predicate, codes)
    }

    /// The code ranges `predicate` passes and the ranges it leaves
    /// undecided over the whole dictionary ([`FilterRanges`]): what
    /// [`filter_codes`](Self::filter_codes) decides before it reads a
    /// term, for every code at once. Every code of a passed range passes,
    /// and every code in neither list fails. A section's codes are decided
    /// whole (a kind, a datatype, a language tag); a numeric comparison
    /// passes one range of each numeric section, and one of dates or
    /// dateTimes one range of the section of its constant's datatype whose
    /// values have a timezone where the constant has one and none where it
    /// has none, each found by searching the section's values; a `STR()`
    /// prefix passes the one range of its IRIs. A conjunction
    /// ([`TermPredicate::All`]) passes where every member passes and fails
    /// where one fails. Undecided are the codes `filter_codes` reads a term
    /// or a value for, and those it leaves to a full SPARQL engine: a
    /// section's terms of no value, a kind a predicate on a term's text
    /// reads, a decimal section of long fractions against a float or a
    /// double, and the dates or dateTimes with a timezone against a constant
    /// without one, or the reverse. An engine keeps its rows by the passed
    /// ranges, and asks `filter_codes` only about the codes its rows hold in
    /// the undecided ones.
    pub fn filter_ranges(&self, predicate: &TermPredicate) -> Result<FilterRanges> {
        self.0.filter_ranges(predicate)
    }

    /// The values `column` holds for `codes`, a row a code in the codes'
    /// order; the codes may come in any order and repeat. A row is null
    /// where its code has no value in the column: a term of a section of
    /// another column or of none, and a term of its section's tail, whose
    /// text spells no value the column holds
    /// ([`TypeSection`](crate::TypeSection)). A column the dictionary holds
    /// no value of is null at every row. No term is read. Terms of equal
    /// values keep separate codes (`"10"` and `"010"` are two integers of
    /// one value), so a read by code is exact per term. A code outside the
    /// dictionary is an
    /// [`InvalidInput`](crate::VortexRdfError::InvalidInput) error.
    pub fn values_of_codes(&self, column: ValueColumn, codes: &[TermCode]) -> Result<CodeValues> {
        self.0.values_of_codes(column, codes)
    }

    /// The values `column` holds for a range of codes, which is what
    /// [`values_of_codes`](Self::values_of_codes) gives for the range's codes
    /// in ascending order: a row for every code of the range, null or not.
    /// Inside one section's [`valued`](crate::TypeSection::valued) codes
    /// every row of the section's column is set and none descends, so a
    /// caller can search them; terms of equal values are adjacent rows. The
    /// dates with a timezone are the exception: their days are as written and
    /// may descend, and what ascends is their first moments,
    /// `date * 1440 - tz_offset` in minutes. A range that is reversed, or
    /// that starts or ends outside the dictionary's codes, is an
    /// [`InvalidInput`](crate::VortexRdfError::InvalidInput) error; an empty
    /// range inside them, or at their end, has no row.
    pub fn values_of_range(
        &self,
        column: ValueColumn,
        codes: Range<TermCode>,
    ) -> Result<CodeValues> {
        self.0.values_of_range(column, codes)
    }
}

/// A handle on a Dictionary-layout store's term dictionary under either
/// residency, taken with
/// [`VortexRdfStore::dict_reader`](crate::store::VortexRdfStore::dict_reader):
/// [`DictSnapshot`]'s term ↔ code surface, asynchronous so a dictionary left
/// in its file can answer by reading it. On a resident dictionary every
/// method completes without suspending.
///
/// As with a snapshot, codes are only meaningful against the dictionary they
/// were produced with; a file-backed reader also keeps the store's file
/// handle alive.
#[derive(Clone)]
pub struct DictReader(DictAccess);

impl DictReader {
    /// Whether the terms are read from the file on demand.
    pub fn is_file_backed(&self) -> bool {
        self.0.is_file_backed()
    }

    /// Number of terms in the dictionary.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the dictionary holds no terms.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The identity of the dictionary this handle reads: the same for every
    /// view of one store, whose codes are one vocabulary, and a new one for
    /// the dictionary a build or an open makes, so a consumer
    /// that caches codes knows when they stop applying. Equal ids promise
    /// equal codes; dictionaries under different ids may still hold the same
    /// terms. Ids come from one process-wide counter and are never persisted.
    pub fn dictionary_id(&self) -> u64 {
        self.0.id()
    }

    /// The synchronous [`DictSnapshot`] of a resident dictionary; `None`
    /// when the terms are file-backed.
    pub fn snapshot(&self) -> Option<DictSnapshot> {
        self.0.resident().map(|dict| DictSnapshot(Arc::clone(dict)))
    }

    /// The N-Triples spelling of `code`; `None` when the code is out of
    /// range.
    pub async fn decode(&self, code: TermCode) -> Result<Option<String>> {
        match &self.0 {
            DictAccess::Resident(dict) => Ok(dict.decode(code)),
            DictAccess::FileBacked(_) => Ok(self.decode_many(&[code]).await?.pop().flatten()),
        }
    }

    /// [`decode`](Self::decode) over a batch, in order, for codes in any
    /// order and with repeats: [`decode_many_with`](Self::decode_many_with)
    /// collected into one owned string per position.
    pub async fn decode_many(&self, codes: &[TermCode]) -> Result<Vec<Option<String>>> {
        let mut terms = vec![None; codes.len()];
        self.decode_many_with(codes, |i, term| terms[i] = term.map(str::to_owned))
            .await?;
        Ok(terms)
    }

    /// [`decode_many`](Self::decode_many) without a `String` per term:
    /// `visit(i, term)` is called once for each position `i` of `codes`, with
    /// the spelling borrowed for the call (`None` for an out-of-range code).
    /// Codes may come in any order and repeat. A resident dictionary visits
    /// in the order of `codes`; a file-backed one visits the out-of-range
    /// positions first, then reads each window holding a code once (a
    /// window its cache holds in place, the others' reads overlapped) and
    /// visits the window's positions in the order of `codes`, window by
    /// window. The `Result` reports a failed read of the
    /// file. Terms are read as UTF-8 unchecked, so the store must be one this
    /// crate wrote or the caller trusts.
    pub async fn decode_many_with(
        &self,
        codes: &[TermCode],
        visit: impl FnMut(usize, Option<&str>),
    ) -> Result<()> {
        match &self.0 {
            DictAccess::Resident(dict) => {
                dict.decode_many_with(codes, visit);
                Ok(())
            }
            DictAccess::FileBacked(dict) => dict.decode_many_with(codes, visit).await,
        }
    }

    /// The code of `term`, tolerant of spelling (see
    /// [`DictSnapshot::encode`]).
    pub async fn encode(&self, term: &str) -> Result<Option<TermCode>> {
        match &self.0 {
            DictAccess::Resident(dict) => dict.encode(term),
            DictAccess::FileBacked(dict) => dict.encode(term).await,
        }
    }

    /// [`encode`](Self::encode) over a batch, in order (a file-backed
    /// dictionary overlaps the lookups' reads).
    pub async fn encode_many(&self, terms: &[&str]) -> Result<Vec<Option<TermCode>>> {
        match &self.0 {
            DictAccess::Resident(dict) => dict.encode_many(terms),
            DictAccess::FileBacked(dict) => dict.encode_many(terms).await,
        }
    }

    /// See [`DictSnapshot::lower_bound`].
    pub async fn lower_bound(&self, term: &str) -> Result<TermCode> {
        match &self.0 {
            DictAccess::Resident(dict) => Ok(dict.lower_bound(term)),
            DictAccess::FileBacked(dict) => dict.lower_bound(term).await,
        }
    }

    /// See [`DictSnapshot::prefix_range`].
    pub async fn prefix_range(&self, prefix: &str) -> Result<(TermCode, TermCode)> {
        let range = match &self.0 {
            DictAccess::Resident(dict) => dict.prefix_range(prefix)?,
            DictAccess::FileBacked(dict) => dict.prefix_range(prefix).await?,
        };
        Ok((range.start, range.end))
    }

    /// See [`DictSnapshot::kind_ranges`]. Read off the type section map,
    /// which both forms hold: no term is read.
    pub async fn kind_ranges(&self) -> Result<KindRanges> {
        Ok(match &self.0 {
            DictAccess::Resident(dict) => dict.kind_ranges().clone(),
            DictAccess::FileBacked(dict) => dict.kind_ranges().clone(),
        })
    }

    /// See [`DictSnapshot::sections`]. Both forms hold the map: nothing is
    /// read.
    pub fn sections(&self) -> &TypeSectionMap {
        match &self.0 {
            DictAccess::Resident(dict) => dict.sections(),
            DictAccess::FileBacked(dict) => dict.sections(),
        }
    }

    /// See [`DictSnapshot::filter_codes`]. A file-backed dictionary reads
    /// only the windows holding the candidates it must read, and of a value
    /// column only the leaves where a comparison's code ranges end and the
    /// leaves of the candidates their values decide.
    pub async fn filter_codes(
        &self,
        predicate: &TermPredicate,
        codes: &[TermCode],
    ) -> Result<(Buffer<TermCode>, Buffer<TermCode>)> {
        match &self.0 {
            DictAccess::Resident(dict) => dict.filter_codes(predicate, codes),
            DictAccess::FileBacked(dict) => dict.filter_codes(predicate, codes).await,
        }
    }

    /// See [`DictSnapshot::filter_ranges`]. A file-backed dictionary reads
    /// of a value column only the leaves where a comparison's ranges end,
    /// and of the terms only the two windows the bounds of a prefix's IRIs
    /// are searched in.
    pub async fn filter_ranges(&self, predicate: &TermPredicate) -> Result<FilterRanges> {
        match &self.0 {
            DictAccess::Resident(dict) => dict.filter_ranges(predicate),
            DictAccess::FileBacked(dict) => dict.filter_ranges(predicate).await,
        }
    }

    /// See [`DictSnapshot::values_of_codes`]. A file-backed dictionary reads
    /// only the leaves of the column that hold the asked codes' values, each
    /// once per call, and no term.
    pub async fn values_of_codes(
        &self,
        column: ValueColumn,
        codes: &[TermCode],
    ) -> Result<CodeValues> {
        match &self.0 {
            DictAccess::Resident(dict) => dict.values_of_codes(column, codes),
            DictAccess::FileBacked(dict) => dict.values_of_codes(column, codes).await,
        }
    }

    /// See [`DictSnapshot::values_of_range`]. A file-backed dictionary reads
    /// only the leaves of the column that hold the range's values, each once
    /// per call, and no term.
    pub async fn values_of_range(
        &self,
        column: ValueColumn,
        codes: Range<TermCode>,
    ) -> Result<CodeValues> {
        match &self.0 {
            DictAccess::Resident(dict) => dict.values_of_range(column, codes),
            DictAccess::FileBacked(dict) => dict.values_of_range(column, codes).await,
        }
    }
}
