//! A match read a chunk at a time, for the Java side: sent as packed payloads ([`TermStream`]) or as rows of codes
//! ([`CodeStream`]), each taking its rows through a [`Cursor`]. A stream owns what it reads (the chunks of core's
//! probe read), so it lives on after the store handle that opened it is dropped.

use futures::stream::{BoxStream, StreamExt};
use vortex_buffer::Buffer;
use vortex_rdf_core::{
    CodeChunkStream, DictReader, QuadRows, QuadRowsStream, Result, TermCode, VortexRdfError,
};

use crate::RUNTIME;
use crate::payload::{Limits, Pace, Payload, ROW_BYTES, encode_codes, encode_shared, write_rows};

/// A Dictionary store's rows as code columns, `(s, p, o, g)`.
type Codes = [Buffer<TermCode>; 4];

/// Rows taken a chunk at a time: the chunk being taken and its first row not taken yet, beside the chunks not pulled
/// yet. Once every row was taken it holds nothing.
struct Cursor<C> {
    /// The chunks not pulled yet; `None` once the last was.
    chunks: Option<BoxStream<'static, Result<C>>>,
    /// The chunk being taken.
    chunk: Option<C>,
    /// The chunk's first row not taken yet.
    at: usize,
}

/// How many rows a chunk holds.
trait Rows {
    fn rows(&self) -> usize;
}

impl Rows for Codes {
    fn rows(&self) -> usize {
        self[0].len()
    }
}

impl Rows for QuadRows {
    fn rows(&self) -> usize {
        match self {
            QuadRows::Codes(columns) => columns.first().map_or(0, Buffer::len),
            QuadRows::Terms(quads) => quads.len(),
        }
    }
}

impl<C: Rows> Cursor<C> {
    /// The rows of `chunks`, pulled as they are taken.
    fn pulling(chunks: BoxStream<'static, Result<C>>) -> Self {
        Cursor {
            chunks: Some(chunks),
            chunk: None,
            at: 0,
        }
    }

    /// The rows of `chunk`, read already.
    fn of(chunk: C) -> Self {
        Cursor {
            chunks: None,
            chunk: Some(chunk),
            at: 0,
        }
    }

    /// No rows.
    fn spent() -> Self {
        Cursor {
            chunks: None,
            chunk: None,
            at: 0,
        }
    }

    /// What `take` makes of the current chunk from its first row not taken (some are left), beside the rows it took
    /// (at least one); the next chunk is pulled once the current one is spent. `None` once every row was taken:
    /// what the cursor held goes then, not when it is dropped.
    fn take<T>(&mut self, take: impl FnOnce(&C, usize) -> Result<(T, usize)>) -> Result<Option<T>> {
        loop {
            if let Some(chunk) = &self.chunk
                && self.at < chunk.rows()
            {
                let (taken, rows) = take(chunk, self.at)?;
                self.at += rows;
                return Ok(Some(taken));
            }
            let pulled = match &mut self.chunks {
                Some(chunks) => RUNTIME.block_on(chunks.next()).transpose()?,
                None => None,
            };
            match pulled {
                Some(chunk) => (self.chunk, self.at) = (Some(chunk), 0),
                None => {
                    *self = Cursor::spent();
                    return Ok(None);
                }
            }
        }
    }
}

/// A match's rows in the match's order, a payload a call under the limits it was opened with: a Dictionary store's
/// codes encoded with [`encode_codes`], spelled through its dictionary, any other store's quads with
/// [`encode_shared`]. The rows come from core's probe reads: `probe_row_chunks`' chunks, pulled one at a time, or
/// `probe_rows`' rows, read already; a chunk larger than one payload is sent over several calls.
pub struct TermStream {
    rows: Cursor<QuadRows>,
    /// The store's dictionary, which spells its code chunks; `None` for a store of terms.
    dict: Option<DictReader>,
    /// The rows the next payload offers.
    pace: Pace,
}

impl TermStream {
    /// A stream of the chunks `chunks` yields, sent under `limits`; `dict` is the store's dictionary.
    pub(crate) fn pulling(
        chunks: QuadRowsStream,
        dict: Option<DictReader>,
        limits: Limits,
    ) -> Self {
        Self::new(Cursor::pulling(chunks), dict, limits)
    }

    /// A stream of `rows`, read already, sent under `limits`; `dict` is the store's dictionary.
    pub(crate) fn whole(rows: QuadRows, dict: Option<DictReader>, limits: Limits) -> Self {
        Self::new(Cursor::of(rows), dict, limits)
    }

    fn new(rows: Cursor<QuadRows>, dict: Option<DictReader>, limits: Limits) -> Self {
        TermStream {
            rows,
            dict,
            pace: Pace::new(limits),
        }
    }

    /// The next payload; `None` once every row was sent.
    pub fn next_payload(&mut self) -> Result<Option<Payload>> {
        let (dict, pace) = (&self.dict, &mut self.pace);
        let limits = pace.limits();
        self.rows.take(|chunk, at| {
            let (payload, held) = match chunk {
                QuadRows::Codes(columns) => {
                    let dict = dict.as_ref().ok_or_else(|| {
                        VortexRdfError::InvalidOperation(
                            "code rows read without a term dictionary".into(),
                        )
                    })?;
                    let rest = std::array::from_fn(|c| &columns[c][at..]);
                    RUNTIME.block_on(encode_codes(dict, rest, limits))?
                }
                QuadRows::Terms(quads) => encode_shared(&quads[at..], limits),
            };
            pace.learn(chunk.rows() - at, held, payload.bytes());
            Ok((payload, held))
        })
    }
}

/// A match's term codes in the match's order, written into the caller's rows as `match_codes` writes them: the
/// current chunk's rest is kept for the next call, so the rows a call takes are independent of the chunks'.
pub struct CodeStream(Cursor<Codes>);

impl CodeStream {
    /// A stream of the code chunks `chunks` yields, each of all four columns.
    pub(crate) fn pulling(chunks: CodeChunkStream) -> Self {
        CodeStream(Cursor::pulling(four_columns(chunks)))
    }

    /// Writes up to `out.len()` rows, each its `(s, p, o, g)` codes, eight native-endian bytes apiece; returns
    /// the rows written, 0 once every row was (or when `out` holds no row).
    pub fn next(&mut self, out: &mut [[u8; ROW_BYTES]]) -> Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let written = self.0.take(|columns, at| {
            let rows = write_rows(columns, at, out);
            Ok((rows, rows))
        })?;
        Ok(written.unwrap_or(0))
    }
}

/// Chunks of all four code columns, as `probe_code_chunks(.., &QuadColumn::ALL, ..)` yields them, each as its four
/// columns.
fn four_columns(chunks: CodeChunkStream) -> BoxStream<'static, Result<Codes>> {
    chunks
        .map(|columns| {
            columns.map(|columns| {
                columns.try_into().unwrap_or_else(|columns: Vec<_>| {
                    panic!("{} code columns, not four", columns.len())
                })
            })
        })
        .boxed()
}
