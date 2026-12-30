//! The file-backed dictionary of a build without `file-io`, which has none:
//! only a store file holds one. This [`FileBackedDict`] has no values, so the
//! residency seam's arms over one
//! ([`DictAccess::FileBacked`](super::DictAccess::FileBacked)) compile in this
//! build as in the native one and never run here. Each method stands for the
//! native method of the same name and signature that those arms call.

use std::ops::Range;

use vortex_buffer::Buffer;

use super::order::{TypeSectionMap, ValueColumn};
use super::predicates::{KindRanges, TermPredicate};
use super::term_dict::TermDictionary;
use super::values::CodeValues;
use super::verdicts::FilterRanges;
use crate::error::Result;
use crate::store::schema::TermCode;

/// A dictionary left in its store file, of which a build without `file-io`
/// has none.
#[derive(Clone)]
pub(crate) enum FileBackedDict {}

impl FileBackedDict {
    pub(crate) fn id(&self) -> u64 {
        match *self {}
    }

    pub(crate) fn len(&self) -> usize {
        match *self {}
    }

    pub(crate) async fn encode_exact(&self, _term: &str) -> Result<Option<TermCode>> {
        match *self {}
    }

    pub(crate) async fn encode(&self, _term: &str) -> Result<Option<TermCode>> {
        match *self {}
    }

    pub(crate) async fn encode_many(&self, _terms: &[&str]) -> Result<Vec<Option<TermCode>>> {
        match *self {}
    }

    pub(crate) async fn decode_many_with(
        &self,
        _codes: &[TermCode],
        _visit: impl FnMut(usize, Option<&str>),
    ) -> Result<()> {
        match *self {}
    }

    pub(crate) async fn lower_bound(&self, _needle: &str) -> Result<TermCode> {
        match *self {}
    }

    pub(crate) async fn prefix_range(&self, _prefix: &str) -> Result<Range<TermCode>> {
        match *self {}
    }

    pub(crate) fn kind_ranges(&self) -> &KindRanges {
        match *self {}
    }

    pub(crate) fn sections(&self) -> &TypeSectionMap {
        match *self {}
    }

    pub(crate) async fn filter_codes(
        &self,
        _predicate: &TermPredicate,
        _codes: &[TermCode],
    ) -> Result<(Buffer<TermCode>, Buffer<TermCode>)> {
        match *self {}
    }

    pub(crate) async fn filter_ranges(&self, _predicate: &TermPredicate) -> Result<FilterRanges> {
        match *self {}
    }

    pub(crate) async fn values_of_codes(
        &self,
        _column: ValueColumn,
        _codes: &[TermCode],
    ) -> Result<CodeValues> {
        match *self {}
    }

    pub(crate) async fn values_of_range(
        &self,
        _column: ValueColumn,
        _codes: Range<TermCode>,
    ) -> Result<CodeValues> {
        match *self {}
    }

    pub(crate) async fn lift_resident(&self) -> Result<TermDictionary> {
        match *self {}
    }
}
