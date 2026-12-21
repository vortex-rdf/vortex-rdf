//! A Dictionary-layout chunk decoded against a file-backed dictionary
//! ([`decode_file_backed`], [`decode_file_backed_codes`]): in place through
//! the windows its codes fall in ([`FileTerms`]), or against the terms of its
//! distinct codes, each window holding them read once ([`MappedTerms`]).

use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_buffer::Buffer;

use super::{DecodeRows, SharedTerm, TermSource, buffer_slices, code_columns, code_slices};
use crate::error::{Result, VortexRdfError};
use crate::store::layouts::dictionary::file_backed::{FileBackedDict, HeldCursor, HeldWindows};
use crate::store::schema::TermCode;

impl SharedTerm for &Arc<str> {
    fn into_shared(self) -> Arc<str> {
        Arc::clone(self)
    }
}

/// The terms of a chunk's distinct codes, keyed by code: the code → term
/// lookup of a chunk decoded against a file-backed dictionary. The hasher is
/// a fast one, since the keys are ranks the store itself produced.
type ChunkTerms = FxHashMap<TermCode, Arc<str>>;

/// Term strings read from a chunk's resolved [`ChunkTerms`] (the file-backed
/// path): a string decode holds borrows of the map's shared strings.
struct MappedTerms<'a>(&'a ChunkTerms);

impl<'a> MappedTerms<'a> {
    fn get(&self, code: TermCode) -> Result<&'a Arc<str>> {
        self.0.get(&code).ok_or_else(|| {
            VortexRdfError::Deserialization(format!(
                "Term code {} missing from the chunk's resolved term map",
                code
            ))
        })
    }
}

impl<'a> TermSource for MappedTerms<'a> {
    type Shared = &'a Arc<str>;

    fn str_at(&mut self, _role: usize, code: TermCode) -> Result<&str> {
        self.get(code).map(|term| &**term)
    }

    fn shared_at(&mut self, _role: usize, code: TermCode) -> Result<&'a Arc<str>> {
        self.get(code)
    }
}

/// Term strings read in place from a file-backed dictionary's windows
/// ([`HeldWindows`]), as [`DictTerms`](super::DictTerms) reads a resident
/// dictionary's chunks: through one cursor per role, whose scratch a term
/// decompresses into. When the hold gives up ([`TermSource::gave_up`]), the
/// chunk decodes the resolved way ([`resolve_chunk_terms`]).
struct FileTerms<'a> {
    held: HeldWindows<'a>,
    cursors: [HeldCursor; 4],
}

impl<'a> FileTerms<'a> {
    fn new(held: HeldWindows<'a>) -> Self {
        let cursors = std::array::from_fn(|_| held.cursor());
        Self { held, cursors }
    }
}

impl TermSource for FileTerms<'_> {
    type Shared = Arc<str>;

    fn str_at(&mut self, role: usize, code: TermCode) -> Result<&str> {
        self.held.str_at(code, &mut self.cursors[role])
    }

    fn shared_at(&mut self, role: usize, code: TermCode) -> Result<Arc<str>> {
        self.str_at(role, code).map(Arc::from)
    }

    fn gave_up(&self) -> bool {
        self.held.gave_up()
    }
}

/// The distinct codes of a chunk's four code columns, ascending. A code
/// equal to the one before it in its column is skipped ahead of the sort:
/// `s` is sorted and `p` and `g` come in runs, so those columns add about one
/// code per run.
pub(super) fn distinct_codes(columns: [&[TermCode]; 4]) -> Vec<TermCode> {
    let mut codes = Vec::with_capacity(columns[0].len());
    for column in columns {
        let mut previous = None;
        for &code in column {
            if previous != Some(code) {
                codes.push(code);
                previous = Some(code);
            }
        }
    }
    codes.sort_unstable();
    codes.dedup();
    codes
}

/// The terms of `columns`' distinct codes, read from the windows of `fb`
/// that hold them, each window once.
async fn resolve_chunk_terms(fb: &FileBackedDict, columns: [&[TermCode]; 4]) -> Result<ChunkTerms> {
    #[cfg(test)]
    super::tests::RESOLVED_CHUNKS.with(|resolved| resolved.set(resolved.get() + 1));
    let codes = distinct_codes(columns);
    let terms = fb.decode_many(&codes).await?;
    Ok(codes.into_iter().zip(terms).collect())
}

/// A chunk decoded against a file-backed dictionary, its code columns read
/// once ([`decode_file_backed_slices`]). A failure to read the columns is
/// the chunk's one `Err`.
pub(crate) async fn decode_file_backed<T: DecodeRows>(
    fb: &FileBackedDict,
    chunk: &ArrayRef,
) -> Vec<Result<T>> {
    let columns = match code_columns(chunk) {
        Ok(columns) => columns,
        Err(e) => return vec![Err(e)],
    };
    decode_file_backed_slices(fb, code_slices(&columns)).await
}

/// The rows of `codes`, a chunk's `[s, p, o, g]` code buffers (a point
/// read's, read straight into them), decoded against the file-backed `fb`
/// as [`decode_file_backed`] decodes a chunk's code columns.
pub(crate) async fn decode_file_backed_codes<T: DecodeRows>(
    fb: &FileBackedDict,
    codes: &[Buffer<TermCode>; 4],
) -> Vec<Result<T>> {
    decode_file_backed_slices(fb, buffer_slices(codes)).await
}

/// A chunk's code slices `cols` decoded against a file-backed dictionary.
/// The rows decode in place first ([`FileTerms`]), as against a resident
/// dictionary; when that gives up, or once the handle's window reads have
/// had to wait, they decode against their distinct codes' terms
/// ([`resolve_chunk_terms`]). A failure to resolve their codes is the
/// chunk's one `Err`; in place, a code outside the dictionary fails as it
/// does against a resident dictionary.
async fn decode_file_backed_slices<T: DecodeRows>(
    fb: &FileBackedDict,
    cols: [&[TermCode]; 4],
) -> Vec<Result<T>> {
    if let Some(held) = fb.hold_windows() {
        let mut terms = FileTerms::new(held);
        let rows = T::from_codes(cols, &mut terms);
        if !terms.gave_up() {
            return rows;
        }
    }
    match resolve_chunk_terms(fb, cols).await {
        Ok(terms) => T::from_codes(cols, &mut MappedTerms(&terms)),
        Err(e) => vec![Err(e)],
    }
}
