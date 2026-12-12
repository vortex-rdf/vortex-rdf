//! The bindings' iterators, each `__next__` one pull on the bindings'
//! runtime, GIL-released and raced with the call's cancel token if it passed
//! one: a match's term-code columns in chunks from core's chunk stream
//! ([`CodeChunks`]), a match's string columns in chunks, decoded a chunk at
//! a time ([`ColumnChunks`]), a match's quads as terms, likewise
//! ([`QuadIterator`]), and a batch's answers in input order
//! ([`ProbeAnswers`]).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};

use futures::StreamExt;
use futures::stream::BoxStream;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyString, PyTuple};
use vortex_buffer::Buffer;
use vortex_rdf_core::VortexRdfError as CoreError;
use vortex_rdf_core::{
    CodeChunkStream, DictReader, QuadColumn, SharedQuad, TermCode, VortexRdfStore as CoreStore,
};

use crate::batch::Batch;
use crate::cancel::{Pulled, Token, pull_next};
use crate::kernels::U64Column;
use crate::store::{PyQuad, decoded_columns, four_columns, shared_columns};
use crate::{RUNTIME, settled};

/// A match's term-code columns in chunks of at most `batch_rows` rows, in
/// the match's order (`VortexRdfStore.match_code_chunks`). Each `__next__`
/// pulls one chunk on the bindings' runtime, GIL-released and raced with
/// the call's cancel token if it passed one, and returns one zero-copy
/// [`U64Column`] per requested column. The end of the match, an error or a
/// cancel drops the stream, and every later `__next__` stops the
/// iteration.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct CodeChunks {
    /// The chunk stream; `None` once it has ended, failed or been
    /// cancelled.
    stream: Mutex<Option<CodeChunkStream>>,
    /// The token every pull races, when the call passed one.
    token: Option<Token>,
    /// The columns of each chunk, in order.
    columns: Vec<QuadColumn>,
    /// The most rows a chunk holds.
    batch_rows: usize,
}

impl CodeChunks {
    pub(crate) fn new(
        stream: CodeChunkStream,
        token: Option<Token>,
        columns: Vec<QuadColumn>,
        batch_rows: usize,
    ) -> Self {
        CodeChunks {
            stream: Mutex::new(Some(stream)),
            token,
            columns,
            batch_rows,
        }
    }
}

#[pymethods]
impl CodeChunks {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        // The lock is taken GIL-released, so a thread waiting on it holds
        // no GIL the pulling thread needs back.
        let pulled = py.detach(|| {
            let mut stream = self.stream.lock().unwrap_or_else(PoisonError::into_inner);
            let pulled = pull_next(&RUNTIME, self.token.as_ref(), &mut stream);
            if !matches!(pulled, Pulled::Done(Some(Ok(_)))) {
                *stream = None;
            }
            pulled
        });
        let chunk = settled(pulled.map(Option::transpose))?;
        chunk
            .map(|chunk| PyTuple::new(py, chunk.into_iter().map(U64Column::from)))
            .transpose()
    }

    /// The names of the columns each chunk holds, in order.
    #[getter]
    fn columns<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        PyTuple::new(py, self.columns.iter().map(|column| column.name()))
    }

    /// The most rows a chunk holds.
    #[getter]
    fn batch_rows(&self) -> usize {
        self.batch_rows
    }
}

/// One chunk of a match, as [`term_chunks`] yields it.
pub(crate) enum TermChunk {
    /// A Dictionary store's chunk: its requested code columns, in order.
    Codes(Vec<Buffer<TermCode>>),
    /// Any other store's chunk, its rows decoded to terms.
    Shared(Vec<SharedQuad>),
}

impl TermChunk {
    /// The rows the chunk holds.
    fn rows(&self) -> usize {
        match self {
            TermChunk::Codes(codes) => codes.first().map_or(0, |column| column.len()),
            TermChunk::Shared(rows) => rows.len(),
        }
    }
}

type TermChunkStream = BoxStream<'static, Result<TermChunk, CoreError>>;

/// The chunks of `view`'s rows, of at most `batch_rows` (at least 1) rows
/// each: with `codes` (a Dictionary store) each chunk's `columns` as term
/// codes, in order; otherwise each chunk's rows decoded to terms, every
/// position, which [`term_columns`] then picks `columns` from.
fn term_chunks(
    view: CoreStore,
    codes: bool,
    columns: &[QuadColumn],
    batch_rows: usize,
) -> Result<TermChunkStream, CoreError> {
    if codes {
        return Ok(view
            .code_chunks(columns, batch_rows)?
            .map(|chunk| chunk.map(TermChunk::Codes))
            .boxed());
    }
    let chunks = view.row_chunks(batch_rows)?;
    // The view decodes its own chunks, so the stream holds it.
    Ok(chunks
        .map(move |chunk| view.decode_row_chunk(&chunk?).map(TermChunk::Shared))
        .boxed())
}

/// A chunk of [`term_chunks`] as Python strings, a column per entry of
/// `columns`: code columns decoded through `dict`, the store's dictionary
/// (which a code chunk always comes with), or the columns picked from
/// decoded rows. A code outside the dictionary raises (see
/// `decoded_columns`), naming its row from `first_row`, the match's row of
/// the chunk's first.
fn term_columns(
    py: Python<'_>,
    chunk: TermChunk,
    dict: Option<&DictReader>,
    columns: &[QuadColumn],
    first_row: usize,
) -> PyResult<Vec<Vec<Py<PyString>>>> {
    match (chunk, dict) {
        (TermChunk::Codes(codes), Some(dict)) => decoded_columns(py, dict, &codes, first_row),
        (TermChunk::Shared(rows), _) => Ok(shared_columns(py, &rows, columns)),
        (TermChunk::Codes(_), None) => unreachable!("code chunks come with a dictionary"),
    }
}

/// A match's terms as N-Triples strings in chunks of at most `batch_rows`
/// rows, a list per requested column, in `match_columns`' order and
/// spelling (`VortexRdfStore.match_column_chunks`). Each `__next__` pulls
/// one chunk on the bindings' runtime, GIL-released and raced with the
/// call's cancel token if it passed one, then decodes it: a Dictionary
/// store's code columns through its dictionary, any other store's rows to
/// terms. The end of the match, an error or a cancel drops the stream, and
/// every later `__next__` stops the iteration.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct ColumnChunks {
    /// The chunk stream; `None` once it has ended, failed or been
    /// cancelled.
    stream: Mutex<Option<TermChunkStream>>,
    /// The store's dictionary: `Some` exactly when the chunks are codes.
    dict: Option<DictReader>,
    /// The token every pull races, when the call passed one.
    token: Option<Token>,
    /// The columns of each chunk, in order, as the call named them.
    columns: Vec<QuadColumn>,
    /// The columns the stream reads, each once, in the order first named.
    read: Vec<QuadColumn>,
    /// For each of `columns`, its index in `read`; `None` when no column is
    /// named twice, so `read` is `columns`.
    picks: Option<Vec<usize>>,
    /// The rows of the chunks pulled so far, counted under the stream's
    /// lock, so a chunk's first row in the match is known.
    pulled_rows: AtomicUsize,
    /// The most rows a chunk holds.
    batch_rows: usize,
}

impl ColumnChunks {
    /// The `columns` of `view`'s rows, pulled in chunks of at most
    /// `batch_rows` (at least 1): code chunks decoded through `dict` when it
    /// is the store's dictionary, rows decoded to terms otherwise.
    pub(crate) fn open(
        view: CoreStore,
        dict: Option<DictReader>,
        columns: Vec<QuadColumn>,
        batch_rows: usize,
        token: Option<Token>,
    ) -> Result<Self, CoreError> {
        // A column named twice is read and decoded once; its second list
        // takes the first's strings.
        let mut read: Vec<QuadColumn> = Vec::with_capacity(columns.len());
        let picks: Vec<usize> = columns
            .iter()
            .map(|column| {
                read.iter()
                    .position(|named| named == column)
                    .unwrap_or_else(|| {
                        read.push(*column);
                        read.len() - 1
                    })
            })
            .collect();
        let picks = (read.len() < columns.len()).then_some(picks);
        let stream = term_chunks(view, dict.is_some(), &read, batch_rows)?;
        Ok(ColumnChunks {
            stream: Mutex::new(Some(stream)),
            dict,
            token,
            columns,
            read,
            picks,
            pulled_rows: AtomicUsize::new(0),
            batch_rows,
        })
    }

    /// A chunk's tuple of lists, in the order the call named its columns,
    /// from `read`, the chunk's columns in [`Self::read`]'s order: a column
    /// named twice is the same strings in separate lists.
    fn chunk_tuple<'py>(
        &self,
        py: Python<'py>,
        read: Vec<Vec<Py<PyString>>>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let lists = match &self.picks {
            None => read
                .into_iter()
                .map(|column| PyList::new(py, column))
                .collect::<PyResult<Vec<_>>>()?,
            Some(picks) => picks
                .iter()
                .map(|&i| PyList::new(py, read[i].iter().map(|term| term.clone_ref(py))))
                .collect::<PyResult<Vec<_>>>()?,
        };
        PyTuple::new(py, lists)
    }

    /// Drop the stream, so every later `__next__` stops the iteration. The
    /// lock is taken GIL-released, as a pull takes it.
    fn end(&self, py: Python<'_>) {
        py.detach(|| *self.stream.lock().unwrap_or_else(PoisonError::into_inner) = None);
    }
}

#[pymethods]
impl ColumnChunks {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        // The lock is taken GIL-released, so a thread waiting on it holds
        // no GIL the pulling thread needs back.
        let (pulled, first_row) = py.detach(|| {
            let mut stream = self.stream.lock().unwrap_or_else(PoisonError::into_inner);
            let pulled = pull_next(&RUNTIME, self.token.as_ref(), &mut stream);
            // The lock orders the pulls, so the count orders the chunks.
            let first_row = self.pulled_rows.load(Ordering::Relaxed);
            match &pulled {
                Pulled::Done(Some(Ok(chunk))) => {
                    self.pulled_rows
                        .store(first_row + chunk.rows(), Ordering::Relaxed);
                }
                _ => *stream = None,
            }
            (pulled, first_row)
        });
        let Some(chunk) = settled(pulled.map(Option::transpose))? else {
            return Ok(None);
        };
        // Decoded outside the lock, so another thread can pull meanwhile.
        // Whatever fails from here ends the stream, as a failed pull does.
        term_columns(py, chunk, self.dict.as_ref(), &self.read, first_row)
            .and_then(|read| self.chunk_tuple(py, read))
            .map(Some)
            .inspect_err(|_| self.end(py))
    }

    /// The names of the columns each chunk holds, in order.
    #[getter]
    fn columns<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        PyTuple::new(py, self.columns.iter().map(|column| column.name()))
    }

    /// The most rows a chunk holds.
    #[getter]
    fn batch_rows(&self) -> usize {
        self.batch_rows
    }
}

/// A match's quads as `(s, p, o, g)` strings, in `get_quads`' order and
/// spelling, read a chunk of at most `batch_rows` rows at a time
/// (`VortexRdfStore.iter_quads`). A `__next__` that has used up its chunk
/// pulls the next on the bindings' runtime, GIL-released and raced with the
/// call's cancel token if it passed one. The end of the match, an error or
/// a cancel drops the stream, and every later `__next__` stops the
/// iteration.
#[pyclass(module = "vortex_rdf._native")] // not frozen: `__next__` takes `&mut self`
pub struct QuadIterator {
    /// The chunk stream; `None` once it has ended, failed or been
    /// cancelled. The `Mutex` only makes it `Sync`; it is read with
    /// `get_mut`.
    chunks: Mutex<Option<TermChunkStream>>,
    /// The current chunk's rows not yet yielded, a column each.
    rows: [std::vec::IntoIter<Py<PyString>>; 4],
    /// The store's dictionary: `Some` exactly when the chunks are codes.
    dict: Option<DictReader>,
    /// The token every pull races, when the call passed one.
    token: Option<Token>,
    /// The rows of the chunks pulled so far: the match's row of the next
    /// chunk's first.
    pulled_rows: usize,
}

impl QuadIterator {
    /// The quads of `view`, pulled in chunks of at most `batch_rows` (at
    /// least 1): code chunks decoded through `dict` when it is the store's
    /// dictionary, rows decoded to terms otherwise.
    pub(crate) fn open(
        view: CoreStore,
        dict: Option<DictReader>,
        batch_rows: usize,
        token: Option<Token>,
    ) -> Result<Self, CoreError> {
        let chunks = term_chunks(view, dict.is_some(), &QuadColumn::ALL, batch_rows)?;
        Ok(QuadIterator {
            chunks: Mutex::new(Some(chunks)),
            rows: std::array::from_fn(|_| Vec::new().into_iter()),
            dict,
            token,
            pulled_rows: 0,
        })
    }
}

#[pymethods]
impl QuadIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<PyQuad>> {
        loop {
            if let [Some(s), Some(p), Some(o), Some(g)] = self.rows.each_mut().map(Iterator::next) {
                return Ok(Some((s, p, o, g)));
            }
            // A chunk's columns have equal lengths, so a short column is
            // the chunk's end.
            let chunks = self
                .chunks
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner);
            let pulled = py.detach(|| pull_next(&RUNTIME, self.token.as_ref(), chunks));
            if !matches!(pulled, Pulled::Done(Some(Ok(_)))) {
                *chunks = None;
            }
            let Some(chunk) = settled(pulled.map(Option::transpose))? else {
                return Ok(None);
            };
            let first_row = self.pulled_rows;
            self.pulled_rows += chunk.rows();
            match term_columns(py, chunk, self.dict.as_ref(), &QuadColumn::ALL, first_row) {
                Ok(columns) => self.rows = four_columns(columns).map(Vec::into_iter),
                Err(err) => {
                    *self
                        .chunks
                        .get_mut()
                        .unwrap_or_else(PoisonError::into_inner) = None;
                    return Err(err);
                }
            }
        }
    }
}

/// The default `columns` of `match_code_chunks` and `match_column_chunks`:
/// all four, in `(s, p, o, g)` order.
pub(crate) fn every_column() -> Vec<String> {
    QuadColumn::ALL
        .iter()
        .map(|column| column.name().to_owned())
        .collect()
}

/// The columns `names` name (`"s"`, `"p"`, `"o"`, `"g"`), in order;
/// `ValueError` for no name or an unknown one.
pub(crate) fn chunk_columns(names: &[String]) -> PyResult<Vec<QuadColumn>> {
    if names.is_empty() {
        return Err(PyValueError::new_err(
            "columns names no column: name at least one of \"s\", \"p\", \"o\" or \"g\"",
        ));
    }
    names
        .iter()
        .map(|name| {
            QuadColumn::from_name(name).ok_or_else(|| {
                PyValueError::new_err(format!(
                    "unknown column {name:?}: expected \"s\", \"p\", \"o\" or \"g\""
                ))
            })
        })
        .collect()
}

/// `(s, p, o, g)` code columns as returned by [`VortexRdfStore::match_codes`].
pub(crate) type CodeColumns = (U64Column, U64Column, U64Column, U64Column);

pub(crate) fn code_columns(columns: [Buffer<TermCode>; 4]) -> CodeColumns {
    let [s, p, o, g] = columns.map(U64Column::from);
    (s, p, o, g)
}

/// One probe's gathered `(s, p, o, g)` code columns, or `None` where the
/// code path does not apply.
pub(crate) type ProbeColumns = Option<[Buffer<TermCode>; 4]>;

/// The answers of [`VortexRdfStore::match_codes_many`], one per probe in
/// input order: its `(s, p, o, g)` code columns, or `None` where the code
/// path does not apply. A bounded [`Batch`] runs the probes from the call
/// on; each `__next__` waits, GIL-released, for its next answer, raced with
/// the call's cancel token if it passed one. The first failing probe, or a
/// cancelled pull, raises at its position and ends the iteration, and
/// dropping the iterator aborts the probes still in flight.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct ProbeAnswers {
    answers: Mutex<Answers>,
    /// The token every pull races, when the call passed one.
    token: Option<Token>,
    /// The number of probes, answered or not.
    len: usize,
}

impl ProbeAnswers {
    pub(crate) fn new(answers: Answers, token: Option<Token>, len: usize) -> Self {
        ProbeAnswers {
            answers: Mutex::new(answers),
            token,
            len,
        }
    }
}

/// What a [`ProbeAnswers`] has still to answer.
pub(crate) enum Answers {
    /// The probes' gathered code columns, from a running batch.
    Batch(Batch<ProbeColumns>),
    /// `None` for each of this many probes: the store's rows have no codes,
    /// so no probe runs.
    Declined(usize),
}

impl Answers {
    /// The next probe's answer, pulled with `token`; `None` once the probes
    /// have all answered, one has failed or a pull was cancelled.
    fn next(&mut self, token: Option<&Token>) -> Pulled<Option<Result<ProbeColumns, CoreError>>> {
        match self {
            Answers::Batch(batch) => batch.next(&RUNTIME, token),
            // No probe runs, so a cancelled token is read here: it ends the
            // answers still due.
            Answers::Declined(left) if *left > 0 && token.is_some_and(Token::is_cancelled) => {
                *left = 0;
                Pulled::Cancelled
            }
            Answers::Declined(left) => Pulled::Done(match left.checked_sub(1) {
                Some(rest) => {
                    *left = rest;
                    Some(Ok(None))
                }
                None => None,
            }),
        }
    }
}

#[pymethods]
impl ProbeAnswers {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Option<CodeColumns>>> {
        // The lock is taken GIL-released, so a thread waiting on it holds
        // no GIL the answering thread needs back.
        let answer = py.detach(|| {
            self.answers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .next(self.token.as_ref())
        });
        let answer = settled(answer.map(Option::transpose))?;
        Ok(answer.map(|columns| columns.map(code_columns)))
    }

    fn __len__(&self) -> usize {
        self.len
    }
}
