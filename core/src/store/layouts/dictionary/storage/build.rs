//! A resident [`TermDictionary`] built from sorted terms or a sorted column,
//! FSST-compressed in windows, or adopted from a written `dictionary`
//! child's term column.

use vortex_array::arrays::VarBinViewArray;
use vortex_array::{ArrayRef, VortexSessionExecute};

use crate::debug;
use crate::error::{Result, VortexRdfError};
use crate::io::read::scan_reader_field_chunks;
use crate::session::VORTEX_SESSION;
use crate::store::array::StrColReader;

use super::super::order::TypeSectionMap;
use super::super::term_dict::TermDictionary;
use super::super::values::{ValueColumns, ValueFields};
use super::super::windows::{ResidentWindows, WindowBuilder, Windows};
use super::{COL_DICT_TERM, DICT_CHUNK_ROWS, FsstTerms, ResidentChunks, TermChunk};

/// The in-memory pipeline's cap on a dictionary's terms: a `Serialization`
/// error past `i32::MAX` of them. A conservative cap, not a format limit:
/// nothing in the format needs the count to fit an `i32` (the column's
/// length is a `usize`, codes are `u64`, and each FSST window's offsets span
/// `DICT_CHUNK_ROWS` terms), but no larger dictionary is tested in memory,
/// and this pipeline holds every term there. Its sorts number the terms in
/// a `u32`, so they check the cap before they sort.
pub(crate) fn check_in_memory_terms(terms: usize) -> Result<()> {
    if terms > i32::MAX as usize {
        return Err(VortexRdfError::Serialization(format!(
            "Dictionary of {terms} unique terms exceeds the supported maximum ({})",
            i32::MAX
        )));
    }
    Ok(())
}

impl TermDictionary {
    /// A dictionary of no terms, held canonical: there is nothing to train
    /// FSST on. With no IRI, every IRI is bracketed.
    pub(crate) fn empty() -> Self {
        Self::new(
            ResidentChunks::new(vec![TermChunk::Canonical(VarBinViewArray::from_iter_str(
                std::iter::empty::<&str>(),
            ))]),
            TypeSectionMap::empty(0),
            true,
            ValueColumns::default(),
        )
        .expect("no sections hold no terms")
    }

    /// A dictionary of `plain`'s unique terms, which are in the
    /// dictionary's order, FSST-compressed in windows
    /// ([`compress`](Self::compress)), recording their sections and whether
    /// its IRIs are bracketed; a `Serialization` error past `i32::MAX` terms.
    ///
    /// The cap is the in-memory pipeline's (`SortedInMemoryBuilder`,
    /// `InterningQuadBuilder`, `DictionaryQuadSink`), the only callers: they
    /// hold every term in memory, and the column beside them. The out-of-core
    /// build streams its dictionary through the window builder instead and
    /// has no cap short of its disk.
    pub(crate) fn from_sorted_column(plain: VarBinViewArray) -> Result<Self> {
        check_in_memory_terms(plain.len())?;
        Self::compress(plain)
    }

    /// The dictionary of a term column's `chunks`, each adopted through
    /// [`TermChunk::from_wire`], its terms' sections `sections` and its IRIs
    /// bracketed as `bracketed_iris` says (both the provenance of the child
    /// they were read from), the values of its valued terms `values`; empty
    /// chunks are dropped. A `Deserialization` error when the sections hold
    /// another number of terms than the chunks.
    pub(super) fn from_term_chunks(
        chunks: Vec<ArrayRef>,
        ctx: &mut vortex_array::ExecutionCtx,
        sections: TypeSectionMap,
        bracketed_iris: bool,
        values: ValueColumns,
    ) -> Result<Self> {
        let mut adopted = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            if chunk.is_empty() {
                continue;
            }
            adopted.push(TermChunk::from_wire(chunk, ctx)?);
        }
        if adopted.is_empty() {
            adopted.push(TermChunk::Canonical(VarBinViewArray::from_iter_str(
                std::iter::empty::<&str>(),
            )));
        }
        Self::new(
            ResidentChunks::new(adopted),
            sections,
            bracketed_iris,
            values,
        )
    }

    /// `plain` FSST-compressed in windows of [`DICT_CHUNK_ROWS`] terms, each
    /// into a self-contained array with a symbol table trained on its own
    /// terms ([`WindowBuilder`]). The writer writes each window verbatim as
    /// one flat leaf (no re-encoding, no parent buffers dragged along), and
    /// those leaves are what a file-backed dictionary reads. An empty column
    /// stays canonical: there is nothing to train a symbol table on.
    fn compress(plain: VarBinViewArray) -> Result<Self> {
        Self::compress_windowed(plain, DICT_CHUNK_ROWS)
    }

    /// [`compress`](Self::compress) in windows of `window` terms, so tests
    /// reach the multi-window path with few terms.
    pub(in crate::store::layouts::dictionary) fn compress_windowed(
        plain: VarBinViewArray,
        window: usize,
    ) -> Result<Self> {
        let start = debug::timer();
        let len = plain.len();
        let terms = StrColReader::new(&plain);
        let mut windows = WindowBuilder::new(window, ResidentWindows::new());
        for i in 0..len {
            windows.push(terms.str_at(i))?;
        }
        let (windows, built) = windows.finish()?;
        log::debug!(
            "[Dictionary] FSST-compressed {} terms in {:?} (windows: {})",
            len,
            debug::elapsed(start),
            built.lens.len()
        );
        Self::from_windows(windows, built)
    }

    /// A dictionary of `sorted`, a build's distinct terms in the
    /// dictionary's order, FSST-compressed in windows as
    /// [`compress`](Self::compress) does
    /// (#224): each term is copied into its window and freed as the
    /// windows fill, so the terms are never held twice.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub(crate) fn from_sorted_terms(sorted: Vec<Box<str>>) -> Result<Self> {
        let mut windows = WindowBuilder::new(DICT_CHUNK_ROWS, ResidentWindows::new());
        for term in sorted {
            windows.push(&term)?;
        }
        let (windows, built) = windows.finish()?;
        Self::from_windows(windows, built)
    }

    /// The dictionary of `windows`, compressed by a [`WindowBuilder`] that
    /// `built` describes; no windows is the empty dictionary.
    pub(crate) fn from_windows(windows: ResidentWindows, built: Windows) -> Result<Self> {
        let (windows, values) = windows.into_parts();
        if windows.is_empty() {
            return Ok(Self::empty());
        }
        let chunks = windows
            .into_iter()
            .map(|window| FsstTerms::new(window).map(TermChunk::Fsst))
            .collect::<Result<Vec<_>>>()?;
        Self::new(
            ResidentChunks::with_bounds(chunks, built.bounds),
            built.sections,
            built.bracketed_iris,
            ValueColumns {
                values,
                decimal: built.decimal,
            },
        )
    }
}

impl TermDictionary {
    /// The resident dictionary of a whole `dictionary` child: its term
    /// column, each leaf adopted as one chunk ([`TermChunk::from_wire`]),
    /// and beside it the values of its value columns
    /// ([`ValueFields::read`]); its terms' sections and whether its IRIs are
    /// bracketed as the child's descriptor records them (`sections`,
    /// `bracketed_iris`), the first section at code 0 as a descriptor gives
    /// them. Each column is scanned alone, so a term window
    /// comes back whole whatever the pieces the value columns are cut in.
    /// The scans run inline ([`scan_reader_field_chunks`]), with no runtime
    /// handle, so they serve every open path, wasm's included.
    pub(crate) async fn from_child_reader(
        reader: vortex_layout::LayoutReaderRef,
        sections: TypeSectionMap,
        bracketed_iris: bool,
    ) -> Result<Self> {
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let fields = ValueFields::of_child(reader.dtype())?;
        let (mut chunks, mut values) = (Vec::new(), ValueColumns::default());
        if reader.row_count() > 0 {
            chunks = scan_reader_field_chunks(reader.clone(), COL_DICT_TERM).await?;
            values = fields.read(&reader, &sections, &mut ctx).await?;
        }
        Self::from_term_chunks(chunks, &mut ctx, sections, bracketed_iris, values)
    }
}
