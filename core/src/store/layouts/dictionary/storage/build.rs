//! A resident [`TermDictionary`] built from sorted terms or a sorted column,
//! FSST-compressed in windows, or adopted from a written `dictionary`
//! child's term column.

use vortex_array::arrays::VarBinViewArray;
use vortex_array::arrays::struct_::{StructArray, StructArrayExt};
use vortex_array::{ArrayRef, VortexSessionExecute};

use crate::debug;
use crate::error::{Result, VortexRdfError};
use crate::io::read::scan_reader_chunks;
use crate::session::VORTEX_SESSION;
use crate::store::array::StrColReader;

use super::super::sample::TermCompressor;
use super::super::term_dict::TermDictionary;
use super::super::windows::{ResidentWindows, WindowBuilder, Windows};
use super::{COL_DICT_TERM, DICT_CHUNK_ROWS, FsstTerms, ResidentChunks, TermChunk};

impl TermDictionary {
    /// A dictionary of no terms, held canonical: there is nothing to train
    /// FSST on. With no IRI, every IRI is bracketed.
    pub(crate) fn empty() -> Self {
        Self::new(
            ResidentChunks::new(vec![TermChunk::Canonical(VarBinViewArray::from_iter_str(
                std::iter::empty::<&str>(),
            ))]),
            true,
        )
    }

    /// A dictionary of `plain`'s sorted unique terms, FSST-compressed in
    /// windows ([`compress`](Self::compress)), recording whether its IRIs
    /// are bracketed; a `Serialization` error past `i32::MAX` terms.
    ///
    /// The cap is the in-memory pipeline's (`SortedInMemoryBuilder`,
    /// `InterningQuadBuilder`, `DictionaryQuadSink`), the only callers: they
    /// hold every term in memory, and the column beside them. The out-of-core
    /// build streams its dictionary through the window builder instead and
    /// has no cap short of its disk.
    pub(crate) fn from_sorted_column(plain: VarBinViewArray) -> Result<Self> {
        // A conservative cap, not a format limit: nothing in the format needs
        // the count to fit an `i32` (the column's length is a `usize`, codes
        // are `u64`, and each FSST window's offsets span `DICT_CHUNK_ROWS`
        // terms), but no larger dictionary is tested in memory, and this
        // pipeline holds every term there.
        if plain.len() > i32::MAX as usize {
            return Err(VortexRdfError::Serialization(format!(
                "Dictionary of {} unique terms exceeds the supported maximum ({})",
                plain.len(),
                i32::MAX
            )));
        }
        Self::compress(plain)
    }

    /// The dictionary of a term column's `chunks`, each adopted through
    /// [`TermChunk::from_wire`], its IRIs bracketed as `bracketed_iris` says
    /// (the provenance of the child they were read from); empty chunks are
    /// dropped.
    pub(super) fn from_term_chunks(
        chunks: Vec<ArrayRef>,
        ctx: &mut vortex_array::ExecutionCtx,
        bracketed_iris: bool,
    ) -> Result<Self> {
        let mut adopted = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            if chunk.is_empty() {
                continue;
            }
            adopted.push(TermChunk::from_wire(chunk, ctx)?);
        }
        if adopted.is_empty() {
            return Ok(Self::empty());
        }
        Ok(Self::new(ResidentChunks::new(adopted), bracketed_iris))
    }

    /// `plain` FSST-compressed in windows of [`DICT_CHUNK_ROWS`] terms: one
    /// symbol table trained on the column's sample ([`TermCompressor::train`]; the whole
    /// column, when it is within the sample's limits), each window
    /// compressed with it into a self-contained array. The writer writes each window verbatim
    /// as one flat leaf (no re-encoding, no parent buffers dragged along),
    /// and those leaves are what a file-backed dictionary reads. An empty
    /// column stays canonical: there is nothing to train a symbol table on.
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
        let compressor = TermCompressor::train((0..len).map(|i| terms.str_at(i)))?;
        let mut windows = WindowBuilder::new(compressor, window, ResidentWindows::new());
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

    /// A dictionary of `sorted`, a build's distinct terms in byte order,
    /// FSST-compressed in windows as [`compress`](Self::compress) does
    /// (#224): each term is copied into its window and freed as the
    /// windows fill, so the terms are never held twice.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub(crate) fn from_sorted_terms(sorted: Vec<Box<str>>) -> Result<Self> {
        let compressor = TermCompressor::train(sorted.iter().map(|t| &**t))?;
        let mut windows = WindowBuilder::new(compressor, DICT_CHUNK_ROWS, ResidentWindows::new());
        for term in sorted {
            windows.push(&term)?;
        }
        let (windows, built) = windows.finish()?;
        Self::from_windows(windows, built)
    }

    /// The dictionary of `windows`, compressed by a [`WindowBuilder`] that
    /// `built` describes; no windows is the empty dictionary.
    pub(crate) fn from_windows(windows: ResidentWindows, built: Windows) -> Result<Self> {
        let windows = windows.into_arrays();
        if windows.is_empty() {
            return Ok(Self::empty());
        }
        let chunks = windows
            .into_iter()
            .map(|window| FsstTerms::new(window).map(TermChunk::Fsst))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self::new(ResidentChunks::new(chunks), built.bracketed_iris))
    }
}

impl TermDictionary {
    /// The resident dictionary of a `dictionary` child's whole term column,
    /// each scan chunk adopted as one chunk ([`TermChunk::from_wire`]), its
    /// IRIs bracketed as the child's descriptor records (`bracketed_iris`).
    /// The scan runs inline ([`scan_reader_chunks`]), with no runtime
    /// handle, so it serves every open path, wasm's included.
    pub(crate) async fn from_child_reader(
        reader: vortex_layout::LayoutReaderRef,
        bracketed_iris: bool,
    ) -> Result<Self> {
        if reader.row_count() == 0 {
            return Ok(Self::empty());
        }
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let mut chunks = Vec::new();
        for chunk in scan_reader_chunks(reader).await? {
            let struct_arr = chunk.execute::<StructArray>(&mut ctx)?;
            chunks.push(struct_arr.unmasked_field_by_name(COL_DICT_TERM)?.clone());
        }
        Self::from_term_chunks(chunks, &mut ctx, bracketed_iris)
    }
}
