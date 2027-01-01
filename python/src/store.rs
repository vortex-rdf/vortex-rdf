use std::path::PathBuf;
use std::sync::Arc;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString};
use vortex_rdf_core::blocking::Batch;
use vortex_rdf_core::default_lookahead;
use vortex_rdf_core::{FoundProbe, Probe, QuadColumn, TermCode, VortexRdfStore as CoreStore};

use crate::decode::{PyQuad, Spelled, SpelledChunks, four_columns, spell, spell_chunks};
use crate::dict::TermDict;
use crate::iterators::{
    Answers, CodeChunks, CodeColumns, ColumnChunks, NamedColumns, ProbeAnswers, QuadIterator,
    chunk_columns, code_columns, column_named, every_column,
};
use crate::kernels::U64Column;
use crate::lookups::Lookups;
use crate::probes::{Position, narrowed_probe, parse_probes};
use crate::serialize::{self, Document};
use crate::{detached, py_err};

/// A batch call's `lookahead`, or [`default_lookahead`] for `None`; zero
/// raises `ValueError`.
fn batch_lookahead(lookahead: Option<usize>) -> PyResult<usize> {
    match lookahead {
        Some(0) => Err(PyValueError::new_err(
            "lookahead must be at least 1: the probes a batch keeps in flight, and the \
             answers it keeps waiting",
        )),
        Some(lookahead) => Ok(lookahead),
        None => Ok(default_lookahead()),
    }
}

/// `(subjects, predicates, objects, graphs)` as returned by
/// [`VortexRdfStore::match_columns`].
type StringColumns = (
    Vec<Py<PyString>>,
    Vec<Py<PyString>>,
    Vec<Py<PyString>>,
    Vec<Py<PyString>>,
);

/// `batch_rows` as a chunk's most rows; zero raises `ValueError`.
fn check_batch_rows(batch_rows: usize) -> PyResult<()> {
    if batch_rows == 0 {
        return Err(PyValueError::new_err(
            "batch_rows must be at least 1: the most rows a chunk holds",
        ));
    }
    Ok(())
}

/// A read-only Vortex-RDF store, opened from a `.vortex` file or from
/// native-container bytes, or built in memory from an RDF document
/// (`from_rdf`). A file is memory-mapped: only the footer (and,
/// under the Dictionary layout, the dictionary's window bounds) is read up
/// front, and each query reads the mapped pages it touches. Replace a store's
/// file by renaming a new one over it, never by truncating or rewriting it in
/// place (a reader of the mapping would be killed with SIGBUS); `serialize_rdf`
/// already writes that way (on Windows it fails until the store mapping the
/// file, and every `TermDict` and `U64Column` taken from it, is dropped). The
/// mapping lives as long as the store or any of those. One instance is meant to
/// be kept and queried repeatedly.
///
/// An open store is read-only: to change a dataset, build its store anew.
/// There is no RDF export or membership test.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct VortexRdfStore {
    /// Shared with the probes of a batch, each a task that owns what it
    /// reads: the store's own clone copies its view, a cost every probe would
    /// pay.
    store: Arc<CoreStore>,
    /// `None` for a store that has no file: opened from bytes, or built.
    path: Option<PathBuf>,
    lookups: Lookups,
}

impl VortexRdfStore {
    /// `store`, which has no file.
    fn in_memory(store: CoreStore) -> Self {
        Self {
            store: Arc::new(store),
            path: None,
            lookups: Lookups::in_memory(),
        }
    }

    /// `probe`'s rows, read whole and spelled GIL-released: every position,
    /// in subject-predicate-object-graph order. Backs both
    /// [`Self::get_quads`] and [`Self::match_columns`], so the two read a
    /// probe the same way.
    fn spelled(&self, py: Python<'_>, probe: &Probe) -> PyResult<Spelled> {
        detached(py, || async {
            let rows = self.store.probe_rows(probe).await?;
            spell(rows, &QuadColumn::ALL, 0).await
        })
    }

    /// `probe`'s rows in chunks of at most `batch_rows`, the columns
    /// `columns` spelled GIL-released as each chunk is pulled. This call
    /// matches the probe. Backs both [`Self::iter_quads`] and
    /// [`Self::match_column_chunks`].
    fn spelled_chunks(
        &self,
        py: Python<'_>,
        probe: Probe,
        columns: Vec<QuadColumn>,
        batch_rows: usize,
    ) -> PyResult<SpelledChunks> {
        let chunks = detached(py, || {
            self.store.probe_row_chunks(&probe, &columns, batch_rows)
        })?;
        Ok(spell_chunks(chunks, columns))
    }
}

#[pymethods]
impl VortexRdfStore {
    /// The code `TermDict.encode` answers for a term the store lacks, the
    /// same as Java's `VortexRdfStore.ABSENT` (2**63 - 1): past every
    /// dictionary, so at a position or in a keep it matches nothing.
    #[classattr]
    const ABSENT: TermCode = crate::dict::ABSENT;

    /// Open `path`. A file store is memory-mapped: what stays in RAM is the
    /// operating system's page cache (counted as file-backed RSS) plus at
    /// most 4 MiB of rebuilt dictionary windows and 4 MiB of decoded values
    /// per store (anonymous memory), and the file must not be modified while
    /// open — replace its file by renaming a new one over it, never by
    /// truncating or rewriting it in place (a reader of the mapping would be
    /// killed with SIGBUS); `serialize_rdf` already writes that way (on
    /// Windows it fails until the store mapping the file, and every
    /// `TermDict` and `U64Column` taken from it, is dropped). The mapping
    /// lives as long as the store or any of those. `in_memory=True` loads the
    /// whole store instead, keeping its columns in their compressed form
    /// wherever matches can bind them directly; every later match then skips
    /// the file.
    #[new]
    #[pyo3(signature = (path, *, in_memory=false))]
    fn new(py: Python<'_>, path: PathBuf, in_memory: bool) -> PyResult<Self> {
        let store = detached(py, || async {
            if in_memory {
                // The whole store, read through the file reader and adopted
                // in memory — nothing reads the file again.
                CoreStore::from_file_in_memory(&path).await
            } else {
                CoreStore::from_file(&path).await
            }
        })?;
        Ok(Self {
            store: Arc::new(store),
            path: Some(path),
            lookups: match in_memory {
                true => Lookups::in_memory(),
                false => Lookups::on_file(),
            },
        })
    }

    /// Open a store from native-container bytes: what [`Self::to_bytes`],
    /// the JS bindings' `toBytes`, or reading a `.vortex` file into memory
    /// produces. The whole store lives in memory. `data` should be `bytes`
    /// (or `bytearray`), copied in one memcpy; any other int sequence is
    /// accepted but extracted element by element. The bytes are trusted as
    /// any `.vortex` reader trusts a file: stored terms are taken as UTF-8
    /// and their offsets as written, unchecked, so open only bytes a trusted
    /// writer produced.
    #[staticmethod]
    fn from_bytes(py: Python<'_>, data: Vec<u8>) -> PyResult<Self> {
        let store = detached(py, || CoreStore::from_bytes_owned(data))?;
        Ok(Self::in_memory(store))
    }

    /// Build a store in memory from an RDF document already there, with no
    /// file in between: the store answers as `VortexRdfStore(path,
    /// in_memory=True)` does over the file `serialize_rdf` writes of the same
    /// document, but for the labels of blank nodes the document leaves
    /// unnamed, which every parse draws anew.
    ///
    /// `data` is the document, a `str`, or its UTF-8 as `bytes` or a
    /// `bytearray`. `format`, an RDF format name, is required: there is no
    /// file extension to go by. `layout` and `indexes` are keyword-only and
    /// take `serialize_rdf`'s names and defaults. Build only from documents
    /// you trust: a few kilobytes of JSON-LD or RDF/XML made for it can end
    /// the process. An IRI must be absolute, or relative to a base the
    /// document names itself: any other is a parse error, but in JSON-LD,
    /// which leaves its statement out.
    ///
    /// The build runs with the GIL released, within `serialize_rdf`'s memory
    /// budget. A document of up to a million quads or so leaves the disk
    /// alone, unless its terms outgrow the budget; what does not fit is
    /// sorted on disk, in the directory `VORTEX_RDF_SPILL_DIR` names or else
    /// the system's temporary one, and gone when the call returns. The budget
    /// does not bound the finished store: under the "default" and
    /// "typed-object" layouts it holds its terms uncompressed, which reads
    /// faster and takes many times the memory of the same store loaded from
    /// its file or its `to_bytes()`.
    #[staticmethod]
    #[pyo3(signature = (data, format, *, layout="dictionary", indexes=Vec::new()))]
    fn from_rdf(
        py: Python<'_>,
        data: Document,
        format: &str,
        layout: &str,
        indexes: Vec<String>,
    ) -> PyResult<Self> {
        serialize::from_rdf(py, data, format, layout, &indexes).map(Self::in_memory)
    }

    /// Serialize the store to native-container bytes: the exchange format
    /// shared with [`Self::from_bytes`], the JS bindings and the on-disk
    /// `.vortex` file, carrying the quad table plus the dictionary and
    /// index components.
    fn to_bytes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let bytes = detached(py, || self.store.to_bytes())?;
        Ok(PyBytes::new(py, &bytes))
    }

    /// The store's column layout: "default", "typed-object" or
    /// "dictionary" — core's canonical strategy names.
    fn layout(&self) -> String {
        self.store.layout().to_string()
    }

    /// The secondary indexes the store carries, as core's canonical
    /// kebab-case names ("secondary-by-copy", "secondary-by-reference").
    fn indexes(&self) -> Vec<String> {
        self.store
            .indexes()
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    fn __len__(&self, py: Python<'_>) -> PyResult<usize> {
        detached(py, || self.store.size())
    }

    fn __repr__(&self) -> String {
        match &self.path {
            Some(path) => format!(
                "VortexRdfStore(path={:?}, layout={:?})",
                path.display().to_string(),
                self.layout()
            ),
            None => format!("VortexRdfStore(layout={:?})", self.layout()),
        }
    }

    /// Match a pattern and return the matching quads as
    /// `(subject, predicate, object, graph)` N-Triples strings. A position
    /// is a term's N-Triples string, an int (the code of a term in the
    /// store's dictionary, as `term_dict()` encodes it), or `None`, a
    /// wildcard; the graph of a quad in the default graph is the empty
    /// string, which is also how a pattern selects it. A code at a position
    /// raises `VortexRdfError` on a store without a term dictionary, and a
    /// code past the dictionary matches nothing. `keep`, `limit` and
    /// `offset` narrow the match as they narrow [`Self::match_codes`].
    ///
    /// Served from the term-code columns when the store supports them
    /// (Dictionary layout), reading terms out of the dictionary — held in
    /// memory, or read from the mapped file — once per distinct code of a
    /// column, so a repeated code usually shares one Python string;
    /// otherwise from the store's shared-term rows, where a term the decoder
    /// handed to several rows is likewise one Python string. Both paths
    /// return the same rows.
    // The parameters are the Python signature: a pattern and its narrowing.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (s=None, p=None, o=None, g=None, *, keep=None, limit=None, offset=0))]
    fn get_quads(
        &self,
        py: Python<'_>,
        s: Option<Position>,
        p: Option<Position>,
        o: Option<Position>,
        g: Option<Position>,
        keep: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        offset: usize,
    ) -> PyResult<Vec<PyQuad>> {
        let probe = narrowed_probe([s, p, o, g], keep, limit, offset)?;
        Ok(self.spelled(py, &probe)?.into_quads(py))
    }

    /// [`Self::get_quads`] as an iterator ([`QuadIterator`]): the same rows,
    /// order and spelling, read `batch_rows` rows at a time, so it holds
    /// about one chunk's terms. This call matches the pattern; each chunk is
    /// read and spelled when the iteration reaches it. A Dictionary store's
    /// chunks are code columns decoded through its dictionary, any other
    /// store's rows decoded to terms. `keep`, `limit` and `offset` narrow
    /// the match as for `get_quads`. `batch_rows=0` or a malformed term
    /// raises `ValueError`.
    // The parameters are the Python signature: a pattern, its narrowing and
    // the chunk shape.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        s=None, p=None, o=None, g=None, *, keep=None, limit=None, offset=0, batch_rows=8192
    ))]
    fn iter_quads(
        &self,
        py: Python<'_>,
        s: Option<Position>,
        p: Option<Position>,
        o: Option<Position>,
        g: Option<Position>,
        keep: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        offset: usize,
        batch_rows: usize,
    ) -> PyResult<QuadIterator> {
        let probe = narrowed_probe([s, p, o, g], keep, limit, offset)?;
        check_batch_rows(batch_rows)?;
        let columns = QuadColumn::ALL.to_vec();
        let chunks = self.spelled_chunks(py, probe, columns, batch_rows)?;
        Ok(QuadIterator::new(chunks))
    }

    /// Number of quads matching a pattern (positions as for
    /// [`Self::get_quads`]), counted from the match's row selection alone --
    /// no term is materialized into Python.
    ///
    /// `keep` narrows the match to rows whose code in a position is in a
    /// set, a range or several ranges (see [`Self::match_codes`]; Dictionary
    /// layout only).
    /// `offset` and `limit` window the rows as [`Self::match_codes`] does:
    /// `offset` skips that many matched rows, and `limit` caps the count,
    /// stopping the read as soon as that many rows are known to exist
    /// (`count_quads(..., limit=1)` is an existence test). It keeps or
    /// releases the GIL by the rule of [`Self::match_codes`]; a count without
    /// a `limit` reads no row where a located run holds the matches and
    /// nothing else, so it keeps the GIL however many they are.
    // The parameters are the Python signature: a pattern and its narrowing.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        s=None, p=None, o=None, g=None, *, keep=None, limit=None, offset=0
    ))]
    fn count_quads(
        &self,
        py: Python<'_>,
        s: Option<Position>,
        p: Option<Position>,
        o: Option<Position>,
        g: Option<Position>,
        keep: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        offset: usize,
    ) -> PyResult<usize> {
        let probe = narrowed_probe([s, p, o, g], keep, limit, offset)?;
        let (store, brief) = (&self.store, FoundProbe::counts_briefly);
        (self.lookups).answer(py, store, &probe, brief, async |found| found.count().await)
    }

    /// [`Self::count_quads`] for a batch of probes in one GIL-released call,
    /// answering in input order. A probe is an `(s, p, o, g)` tuple of
    /// optional positions (as for [`Self::get_quads`]) or a dict with keys
    /// `s`, `p`, `o`, `g`, `keep`, `limit`, `offset`. Every probe is parsed
    /// before any is evaluated, so a malformed one raises first. The probes
    /// run concurrently on the bindings' runtime, each a task of its own, at
    /// most `lookahead` of them at a time (by default
    /// [`default_lookahead`]). The call raises the error of the first
    /// failing probe in input order and aborts the probes after it.
    #[pyo3(signature = (probes, *, lookahead=None))]
    fn count_quads_many(
        &self,
        py: Python<'_>,
        probes: &Bound<'_, PyAny>,
        lookahead: Option<usize>,
    ) -> PyResult<Vec<usize>> {
        let lookahead = batch_lookahead(lookahead)?;
        let probes = parse_probes(probes)?;
        py.detach(|| {
            Batch::collect(&self.store, probes, lookahead, |store, probe| async move {
                store.count_probe(&probe).await
            })
        })
        .map_err(py_err)
    }

    /// The least and the greatest code of `column` (`"s"`, `"p"`, `"o"` or
    /// `"g"`) over the rows of the pattern's match, narrowed by `keep`,
    /// `limit` and `offset` as for [`Self::count_quads`]: core's
    /// [`CoreStore::probe_code_bounds`]. `None` is a match with no row, so a
    /// store without a term dictionary raises `VortexRdfError`.
    // The parameters are the Python signature: a pattern, the column read and
    // the pattern's narrowing.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        s=None, p=None, o=None, g=None, *, column, keep=None, limit=None, offset=0
    ))]
    fn match_code_bounds(
        &self,
        py: Python<'_>,
        s: Option<Position>,
        p: Option<Position>,
        o: Option<Position>,
        g: Option<Position>,
        column: &str,
        keep: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        offset: usize,
    ) -> PyResult<Option<(TermCode, TermCode)>> {
        let probe = narrowed_probe([s, p, o, g], keep, limit, offset)?;
        let column = column_named(column)?;
        detached(py, || self.store.probe_code_bounds(&probe, column))
    }

    /// The distinct codes of `column` over the rows of the pattern's match,
    /// ascending, and the number of rows holding each, the match named and
    /// narrowed as for [`Self::match_code_bounds`]: core's
    /// [`CoreStore::probe_value_counts`], its buffers as two columns,
    /// uncopied. Both are empty for a match with no row, and a store without
    /// a term dictionary raises `VortexRdfError`.
    // The parameters are the Python signature: a pattern, the column read and
    // the pattern's narrowing.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        s=None, p=None, o=None, g=None, *, column, keep=None, limit=None, offset=0
    ))]
    fn match_value_counts(
        &self,
        py: Python<'_>,
        s: Option<Position>,
        p: Option<Position>,
        o: Option<Position>,
        g: Option<Position>,
        column: &str,
        keep: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        offset: usize,
    ) -> PyResult<(U64Column, U64Column)> {
        let probe = narrowed_probe([s, p, o, g], keep, limit, offset)?;
        let column = column_named(column)?;
        let (codes, counts) = detached(py, || self.store.probe_value_counts(&probe, column))?;
        Ok((U64Column::from(codes), U64Column::from(counts)))
    }

    /// What the store promises about a pattern's view before reading it
    /// ([`ViewStatistics`](crate::statistics::ViewStatistics)): a hint of the
    /// rows it keeps of its match, within its window, and of the distinct
    /// terms at each position. The view is the one [`Self::count_quads`]
    /// counts (positions, `keep`, `limit` and `offset` alike): core's
    /// [`CoreStore::probe_statistics`], those of the view Rust's
    /// `match_pattern`, `keep_many` and `window` chain for the probe. A keep
    /// only a scan over the rows answers waits, the rows before it bounding
    /// the count as a filter still to test them does, and a window runs
    /// waiting keeps and filters only as far as its last row. Building the
    /// view is that chain's work, so a keep that runs, or a window over a keep
    /// or filter that waits, costs about what [`Self::count_quads`] does for
    /// the same view. A position the store knows nothing of has no hint. A
    /// view whose match binds a predicate, on a Dictionary store with
    /// predicate counts (as every one this version builds has), holds the
    /// hints of its subjects and objects: exact while its row count is exact
    /// and is every quad with that predicate, otherwise bounds, the lesser of
    /// the predicate's counts and the view's row bound.
    // The parameters are the Python signature: a pattern and its narrowing.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        s=None, p=None, o=None, g=None, *, keep=None, limit=None, offset=0
    ))]
    fn view_statistics(
        &self,
        py: Python<'_>,
        s: Option<Position>,
        p: Option<Position>,
        o: Option<Position>,
        g: Option<Position>,
        keep: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        offset: usize,
    ) -> PyResult<crate::statistics::ViewStatistics> {
        let probe = narrowed_probe([s, p, o, g], keep, limit, offset)?;
        let statistics = detached(py, || self.store.probe_statistics(&probe))?;
        Ok(statistics.into())
    }

    /// Match a pattern and return the matching quads as four parallel columns
    /// of N-Triples strings — `(subjects, predicates, objects, graphs)`, each
    /// as long as the result. Positions, `keep`, `limit` and `offset` as for
    /// [`Self::get_quads`].
    ///
    /// The column-oriented counterpart of [`Self::get_quads`], for callers that
    /// work a position at a time (filtering on objects, collecting distinct
    /// subjects) and would otherwise build a tuple per row to take it apart
    /// again. Unlike [`Self::match_codes`] it is available on every layout,
    /// reading the shared-term rows where the store has no term codes.
    // The parameters are the Python signature: a pattern and its narrowing.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (s=None, p=None, o=None, g=None, *, keep=None, limit=None, offset=0))]
    fn match_columns(
        &self,
        py: Python<'_>,
        s: Option<Position>,
        p: Option<Position>,
        o: Option<Position>,
        g: Option<Position>,
        keep: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        offset: usize,
    ) -> PyResult<StringColumns> {
        let probe = narrowed_probe([s, p, o, g], keep, limit, offset)?;
        let [s, p, o, g] = four_columns(self.spelled(py, &probe)?.into_columns(py));
        Ok((s, p, o, g))
    }

    /// [`Self::match_columns`] in chunks: an iterator ([`ColumnChunks`])
    /// whose `__next__` pulls the next chunk of at most `batch_rows` rows, in
    /// `match_columns`' order and spelling, as a tuple of one list of
    /// N-Triples strings per name in `columns` (`"s"`, `"p"`, `"o"`, `"g"`,
    /// in the order given), so it holds about one chunk's terms. Like
    /// `match_columns` it is available on every layout: a Dictionary store's
    /// chunks are the named code columns decoded through its dictionary, any
    /// other store's rows are decoded to terms and the named columns taken
    /// from them. `keep`, `limit` and `offset` narrow the match as for
    /// `match_columns`. This call matches the pattern; each chunk is read
    /// when the iteration reaches it. `batch_rows == 0`, no column, an
    /// unknown name or a malformed term raises `ValueError`.
    // The parameters are the Python signature: a pattern, its narrowing and
    // the chunk shape.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        s=None, p=None, o=None, g=None, *, keep=None, limit=None, offset=0,
        columns=every_column(), batch_rows=8192
    ))]
    fn match_column_chunks(
        &self,
        py: Python<'_>,
        s: Option<Position>,
        p: Option<Position>,
        o: Option<Position>,
        g: Option<Position>,
        keep: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        offset: usize,
        columns: Vec<String>,
        batch_rows: usize,
    ) -> PyResult<ColumnChunks> {
        let probe = narrowed_probe([s, p, o, g], keep, limit, offset)?;
        let columns = NamedColumns::new(chunk_columns(&columns)?);
        check_batch_rows(batch_rows)?;
        let read = columns.read().to_vec();
        let chunks = self.spelled_chunks(py, probe, read, batch_rows)?;
        Ok(ColumnChunks::new(chunks, columns, batch_rows))
    }

    /// The store's term dictionary, or `None` for a non-Dictionary layout. A
    /// file store's dictionary is read from the mapped file on demand
    /// (`TermDict.file_backed`); an in-memory one answers in place. Pair with
    /// [`Self::match_codes`]; decode each distinct code once.
    fn term_dict(&self) -> Option<TermDict> {
        self.store.dict_reader().map(|reader| TermDict { reader })
    }

    /// Match a pattern and return the rows as four zero-copy `u64` term-code
    /// columns (`U64Column`) `(s, p, o, g)` decodable through [`Self::term_dict`], or
    /// `None` when the code path does not apply (see `term_dict`). Callers
    /// fall back to [`Self::get_quads`] or [`Self::match_columns`], which
    /// resolve terms on every layout.
    ///
    /// `keep` narrows the match inside the store, before any row is
    /// gathered: a dict from position (`"s"`, `"p"`, `"o"`, `"g"` or 0-3)
    /// to the codes to keep there — a code set (`U64Column`, a u64 buffer or
    /// a list of ints; what `TermDict.filter_codes` or encoded `VALUES`
    /// yield), a code range (a `range` with step 1, or a 2-tuple
    /// `(lo, hi)`, the half-open codes `lo <= code < hi`; what
    /// `TermDict.prefix_range` yields) or a list of code ranges (what
    /// `TermDict.filter_ranges` passes). A 2-tuple is never a set. `offset`
    /// and `limit` window the rows: a window that cuts rows takes them in
    /// the match's order (a `secondary-by-copy` index's for a pattern it
    /// serves, else base order), and a filtered file scan stops at the first
    /// block that fills it, while a `limit` that cannot cut a row (no
    /// `offset`, and at least the match's row count, or a bound on it, known
    /// without reading its rows: an index-served file match of unknown width
    /// reads its rows once to know it) returns the match's rows in the order
    /// the call without a limit returns. With no `offset`, a `limit` that a filtered
    /// file match's rows turn out to fall short of returns the match as it is
    /// too, read from the window's evaluation of the filter, which a match
    /// whose reads evaluate the filter before reading a row makes even when
    /// its bound fits the limit.
    ///
    /// A few rows are read with the GIL held; more, or those a `keep` of
    /// several codes leaves, with it released ([`Lookups::answer`]).
    // The parameters are the Python signature: a pattern and its narrowing.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        s=None, p=None, o=None, g=None, *, keep=None, limit=None, offset=0
    ))]
    fn match_codes(
        &self,
        py: Python<'_>,
        s: Option<Position>,
        p: Option<Position>,
        o: Option<Position>,
        g: Option<Position>,
        keep: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        offset: usize,
    ) -> PyResult<Option<CodeColumns>> {
        let probe = narrowed_probe([s, p, o, g], keep, limit, offset)?;
        if !self.store.is_code_view() {
            return Ok(None);
        }
        let (store, brief) = (&self.store, FoundProbe::reads_briefly);
        let columns =
            (self.lookups).answer(py, store, &probe, brief, async |found| found.codes().await)?;
        Ok(Some(code_columns(columns)))
    }

    /// [`Self::match_codes`] in chunks: an iterator ([`CodeChunks`]) whose
    /// `__next__` pulls the next chunk of at most `batch_rows` rows in
    /// `match_codes`' order, as one zero-copy `U64Column` per name in
    /// `columns` (`"s"`, `"p"`, `"o"`, `"g"`, in the order given), or `None`
    /// when the code path does not apply. `keep`, `limit` and `offset` narrow
    /// the match as for [`Self::match_codes`]; this call resolves the
    /// narrowed match. In memory each chunk is sliced or gathered when it is pulled;
    /// on file a scan reads a bounded window of splits ahead of the pulls.
    /// Chunks cut off one read share its buffers, so a column held keeps them
    /// all: `U64Column(memoryview(col))` copies one to keep it on its own.
    /// `batch_rows == 0`, no column or an unknown name raises `ValueError`.
    // The parameters are the Python signature: a pattern, its narrowing and
    // the chunk shape.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        s=None, p=None, o=None, g=None, *, keep=None, limit=None, offset=0,
        columns=every_column(), batch_rows=8192
    ))]
    fn match_code_chunks(
        &self,
        py: Python<'_>,
        s: Option<Position>,
        p: Option<Position>,
        o: Option<Position>,
        g: Option<Position>,
        keep: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        offset: usize,
        columns: Vec<String>,
        batch_rows: usize,
    ) -> PyResult<Option<CodeChunks>> {
        let probe = narrowed_probe([s, p, o, g], keep, limit, offset)?;
        let columns = chunk_columns(&columns)?;
        check_batch_rows(batch_rows)?;
        if !self.store.is_code_view() {
            return Ok(None);
        }
        let stream = detached(py, || {
            self.store.probe_code_chunks(&probe, &columns, batch_rows)
        })?;
        Ok(Some(CodeChunks::new(stream, columns, batch_rows)))
    }

    /// [`Self::match_codes`] for a batch of probes, answered in input order
    /// by an iterator ([`ProbeAnswers`]; see [`Self::count_quads_many`] for
    /// the probe forms). Every probe is parsed before any is evaluated. The
    /// probes run concurrently on the bindings' runtime from the call on,
    /// whether or not the iterator is pulled: at most 2 × `lookahead` of
    /// them running or answered but not yet pulled (`lookahead` is by
    /// default twice the machine's parallelism, at least 64). The first
    /// failing probe in input order raises at its position, and the probes
    /// after it are aborted, as are the probes in flight when the iterator
    /// is dropped. On a store whose rows have no codes every answer is
    /// `None` and no probe runs.
    #[pyo3(signature = (probes, *, lookahead=None))]
    fn match_codes_many(
        &self,
        probes: &Bound<'_, PyAny>,
        lookahead: Option<usize>,
    ) -> PyResult<ProbeAnswers> {
        let lookahead = batch_lookahead(lookahead)?;
        let probes = parse_probes(probes)?;
        let len = probes.len();
        let answers: Answers = if self.store.is_code_view() {
            Box::new(Batch::spawn(
                &self.store,
                probes,
                lookahead,
                |store, probe| async move { store.probe_codes(&probe).await.map(Some) },
            ))
        } else {
            Box::new(std::iter::repeat_with(|| Ok(None)).take(len))
        };
        Ok(ProbeAnswers::new(answers, len))
    }
}
