//! The bindings' iterators, each `__next__` one pull on the bindings'
//! runtime, GIL-released and raced with the call's cancel token if it passed
//! one ([`Pulls`]): a match's term-code columns in chunks from core's chunk
//! stream ([`CodeChunks`]), a match's string columns in chunks
//! ([`ColumnChunks`]), a match's quads ([`QuadIterator`]), each chunk
//! spelled as it is pulled, and a batch's answers in input order
//! ([`ProbeAnswers`]).

use std::sync::{Mutex, PoisonError};

use futures::Stream;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::sync::MutexExt;
use pyo3::types::{PyList, PyString, PyTuple};
use vortex_buffer::Buffer;
use vortex_rdf_core::VortexRdfError as CoreError;
use vortex_rdf_core::blocking::{Batch, Token, pull_next, runtime};
use vortex_rdf_core::{CodeChunkStream, QuadColumn, TermCode};

use crate::decode::{PyQuad, SpelledChunks};
use crate::kernels::U64Column;
use crate::py_err;

/// A stream pulled an item at a time from Python, each pull on the
/// bindings' runtime, GIL-released and raced with the call's cancel token
/// if it passed one, and each item made into its Python value as it is
/// pulled. The end of the stream, an error, a cancel or a failure to make
/// an item drops it, and every later pull answers `None`, whatever the
/// token says since. Pulls from several threads take turns.
pub(crate) struct Pulls<S> {
    /// The stream; `None` once it has ended, failed or been cancelled.
    stream: Mutex<Option<S>>,
    /// The token every pull races, when the call passed one.
    token: Option<Token>,
}

impl<S, T> Pulls<S>
where
    S: Stream<Item = Result<T, CoreError>> + Unpin + Send + 'static,
    T: Send + 'static,
{
    pub(crate) fn new(stream: S, token: Option<Token>) -> Self {
        Pulls {
            stream: Mutex::new(Some(stream)),
            token,
        }
    }

    /// The stream's next item, made by `make` with the GIL held, or `None`
    /// once the stream has ended, failed or been cancelled. A failed `make`
    /// ends the stream as a failed pull does.
    fn next<U>(&self, py: Python<'_>, make: impl FnOnce(T) -> PyResult<U>) -> PyResult<Option<U>> {
        // The lock is taken GIL-released, so a thread waiting on it holds
        // no GIL the pulling thread needs back.
        let pulled = py.detach(|| {
            let mut stream = self.stream.lock().unwrap_or_else(PoisonError::into_inner);
            let pulled = pull_next(runtime(), self.token.as_ref(), &mut stream);
            // Dropped rather than kept past its end or its error: a pull races
            // the token before it polls the stream, so a cancel landing since
            // would answer a spent iterator's next pull with `Cancelled`.
            if !matches!(pulled, Ok(Some(Ok(_)))) {
                *stream = None;
            }
            pulled
        });
        let Some(item) = pulled.and_then(Option::transpose).map_err(py_err)? else {
            return Ok(None);
        };
        // Made outside the lock, so another thread can pull meanwhile.
        make(item).map(Some).inspect_err(|_| {
            py.detach(|| *self.stream.lock().unwrap_or_else(PoisonError::into_inner) = None);
        })
    }
}

/// A match's term-code columns in chunks of at most `batch_rows` rows, in
/// the match's order (`VortexRdfStore.match_code_chunks`). Each `__next__`
/// pulls one chunk ([`Pulls`]) and returns one zero-copy [`U64Column`] per
/// requested column.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct CodeChunks {
    pulls: Pulls<CodeChunkStream>,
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
            pulls: Pulls::new(stream, token),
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
        self.pulls.next(py, |chunk| {
            PyTuple::new(py, chunk.into_iter().map(U64Column::from))
        })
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

/// The columns a chunked read names, as it reads them: each column once,
/// in the order first named ([`Self::read`]), and for each name its index
/// among them.
pub(crate) struct NamedColumns {
    /// The columns as the call named them, in order.
    named: Vec<QuadColumn>,
    /// The columns read, each once, in the order first named.
    read: Vec<QuadColumn>,
    /// For each of `named`, its index in `read`; `None` when no column is
    /// named twice, so `read` is `named`.
    picks: Option<Vec<usize>>,
}

impl NamedColumns {
    pub(crate) fn new(named: Vec<QuadColumn>) -> Self {
        let mut read: Vec<QuadColumn> = Vec::with_capacity(named.len());
        let picks: Vec<usize> = named
            .iter()
            .map(|column| {
                read.iter()
                    .position(|first| first == column)
                    .unwrap_or_else(|| {
                        read.push(*column);
                        read.len() - 1
                    })
            })
            .collect();
        let picks = (read.len() < named.len()).then_some(picks);
        NamedColumns { named, read, picks }
    }

    /// The columns to read, each once.
    pub(crate) fn read(&self) -> &[QuadColumn] {
        &self.read
    }

    /// A chunk's tuple of lists, a list per name, from `read`, the chunk's
    /// columns in [`Self::read`]'s order: a column named twice is the same
    /// strings in separate lists.
    fn tuple<'py>(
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
}

/// A match's terms as N-Triples strings in chunks of at most `batch_rows`
/// rows, a list per requested column, in `match_columns`' order and
/// spelling (`VortexRdfStore.match_column_chunks`). Each `__next__` pulls
/// one chunk ([`Pulls`]), spelled GIL-released as it is pulled.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct ColumnChunks {
    pulls: Pulls<SpelledChunks>,
    /// The columns each chunk holds, as the call named them.
    columns: NamedColumns,
    /// The most rows a chunk holds.
    batch_rows: usize,
}

impl ColumnChunks {
    /// `chunks`, which spells the columns `columns` reads.
    pub(crate) fn new(
        chunks: SpelledChunks,
        token: Option<Token>,
        columns: NamedColumns,
        batch_rows: usize,
    ) -> Self {
        ColumnChunks {
            pulls: Pulls::new(chunks, token),
            columns,
            batch_rows,
        }
    }
}

#[pymethods]
impl ColumnChunks {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        self.pulls
            .next(py, |chunk| self.columns.tuple(py, chunk.into_columns(py)))
    }

    /// The names of the columns each chunk holds, in order.
    #[getter]
    fn columns<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        PyTuple::new(py, self.columns.named.iter().map(|column| column.name()))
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
/// pulls the next ([`Pulls`]), spelled GIL-released as it is pulled. Pulls
/// from several threads take turns, each quad yielded once.
#[pyclass(frozen, module = "vortex_rdf._native")]
pub struct QuadIterator {
    /// The chunks of all four columns.
    pulls: Pulls<SpelledChunks>,
    /// The current chunk's quads not yet yielded; held across the pull of
    /// the next chunk, so the chunks' quads are yielded in order.
    quads: Mutex<std::vec::IntoIter<PyQuad>>,
}

impl QuadIterator {
    /// `chunks`, which spells all four columns.
    pub(crate) fn new(chunks: SpelledChunks, token: Option<Token>) -> Self {
        QuadIterator {
            pulls: Pulls::new(chunks, token),
            quads: Mutex::new(Vec::new().into_iter()),
        }
    }
}

#[pymethods]
impl QuadIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<PyQuad>> {
        let mut quads = self
            .quads
            .lock_py_attached(py)
            .unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(quad) = quads.next() {
                return Ok(Some(quad));
            }
            let Some(next) = self.pulls.next(py, |chunk| Ok(chunk.into_quads(py)))? else {
                return Ok(None);
            };
            *quads = next.into_iter();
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
    names.iter().map(|name| column_named(name)).collect()
}

/// The column `name` names (`"s"`, `"p"`, `"o"` or `"g"`); `ValueError` for
/// any other.
pub(crate) fn column_named(name: &str) -> PyResult<QuadColumn> {
    QuadColumn::from_name(name).ok_or_else(|| {
        PyValueError::new_err(format!(
            "unknown column {name:?}: expected \"s\", \"p\", \"o\" or \"g\""
        ))
    })
}

/// `(s, p, o, g)` code columns as returned by [`VortexRdfStore::match_codes`].
pub(crate) type CodeColumns = (U64Column, U64Column, U64Column, U64Column);

pub(crate) fn code_columns(columns: [Buffer<TermCode>; 4]) -> CodeColumns {
    let [s, p, o, g] = columns.map(U64Column::from);
    (s, p, o, g)
}

/// One probe's gathered `(s, p, o, g)` code columns.
pub(crate) type ProbeColumns = [Buffer<TermCode>; 4];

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
    /// The next probe's answer, pulled with `token`: its code columns, or
    /// `None` where the code path does not apply; `None` once the probes
    /// have all answered, one has failed or a pull was cancelled.
    fn next(&mut self, token: Option<&Token>) -> Result<Option<Option<ProbeColumns>>, CoreError> {
        match self {
            Answers::Batch(batch) => Ok(batch.next(runtime(), token)?.map(Some)),
            // No probe runs, so a cancelled token is read here: it ends the
            // answers still due.
            Answers::Declined(left) if *left > 0 && token.is_some_and(Token::is_cancelled) => {
                *left = 0;
                Err(CoreError::Cancelled)
            }
            Answers::Declined(left) => Ok(match left.checked_sub(1) {
                Some(rest) => {
                    *left = rest;
                    Some(None)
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
        Ok(answer
            .map_err(py_err)?
            .map(|columns| columns.map(code_columns)))
    }

    fn __len__(&self) -> usize {
        self.len
    }
}
