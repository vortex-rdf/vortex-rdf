//! Codes decoded straight to the oxrdf [`Term`]s their spellings name, on
//! either handle ([`DictSnapshot::decode_terms_with`],
//! [`DictReader::decode_terms_with`]): each spelling is read as
//! [`quads`](crate::store::VortexRdfStore::quads) reads the store's.

use oxrdf::Term;

use crate::common::terms::{self, Trust};
use crate::error::{Result, VortexRdfError};
use crate::store::schema::TermCode;

use super::handles::{DictReader, DictSnapshot};

impl DictSnapshot {
    /// [`decode_many_with`](Self::decode_many_with) with each spelling read
    /// as the [`Term`] it names: `visit(i, term)` is called once for each
    /// position `i` of `codes`, in order (`None` for an out-of-range code).
    /// The spellings are the store's own, read as
    /// [`quads`](crate::store::VortexRdfStore::quads) reads them: no IRI,
    /// blank node or language tag is validated again, so the store must be
    /// one this crate wrote or the caller trusts. The default graph's
    /// code names no term: it is an
    /// [`InvalidInput`](crate::VortexRdfError::InvalidInput) error, and a
    /// spelling in none of the stored forms (`<iri>`, `_:id`, a quoted
    /// literal) is a
    /// [`Deserialization`](crate::VortexRdfError::Deserialization) one. The
    /// first failure ends the visits, its own position unvisited, and is the
    /// call's error.
    pub fn decode_terms_with(
        &self,
        codes: &[TermCode],
        visit: impl FnMut(usize, Option<Term>),
    ) -> Result<()> {
        let mut visits = TermVisits::new(codes, visit);
        self.decode_many_with(codes, |i, spelling| visits.read(i, spelling));
        visits.finish()
    }
}

impl DictReader {
    /// [`decode_many_with`](Self::decode_many_with) with each spelling read
    /// as the [`Term`] it names, the positions visited in the same order: see
    /// [`DictSnapshot::decode_terms_with`]. A failed read of the file is a
    /// failure too; the first in that order is the call's error.
    pub async fn decode_terms_with(
        &self,
        codes: &[TermCode],
        visit: impl FnMut(usize, Option<Term>),
    ) -> Result<()> {
        let mut visits = TermVisits::new(codes, visit);
        let read = self
            .decode_many_with(codes, |i, spelling| visits.read(i, spelling))
            .await;
        visits.finish().and(read)
    }
}

/// The visits of a `decode_terms_with`, fed the spellings its
/// `decode_many_with` visits: each is read as its term and handed to
/// `visit`, until the first failure, which is held for
/// [`finish`](Self::finish) while the spellings after it are passed over (a
/// file-backed reader still reads their windows).
struct TermVisits<'a, F> {
    codes: &'a [TermCode],
    visit: F,
    failure: Option<VortexRdfError>,
}

impl<'a, F: FnMut(usize, Option<Term>)> TermVisits<'a, F> {
    fn new(codes: &'a [TermCode], visit: F) -> Self {
        Self {
            codes,
            visit,
            failure: None,
        }
    }

    /// Position `i`'s spelling (`None` for an out-of-range code), read.
    fn read(&mut self, i: usize, spelling: Option<&str>) {
        if self.failure.is_some() {
            return;
        }
        match spelling.map(|s| stored_term(self.codes[i], s)).transpose() {
            Ok(term) => (self.visit)(i, term),
            Err(error) => self.failure = Some(error),
        }
    }

    /// The first failure, if any.
    fn finish(self) -> Result<()> {
        self.failure.map_or(Ok(()), Err)
    }
}

/// The term `code`'s stored `spelling` names, read as [`Trust::Stored`]; the
/// default graph's empty spelling names none.
fn stored_term(code: TermCode, spelling: &str) -> Result<Term> {
    if spelling.is_empty() {
        return Err(VortexRdfError::InvalidInput(format!(
            "code {code} is the default graph, not a term"
        )));
    }
    terms::term(spelling, Trust::Stored)
}
