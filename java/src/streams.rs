//! A match read a chunk at a time, for the Java side: sent as packed payloads ([`TermStream`]) or as rows of codes
//! ([`CodeStream`]), each taking its rows through a [`Cursor`]. A stream owns what it reads (the chunks of core's
//! probe read), so it lives on after the store handle that opened it is dropped. A stream opened with a cancel token
//! races it at each pull of a chunk: a cancel lands there, and the stream, its chunks dropped, is spent after.

use futures::stream::{BoxStream, StreamExt};
use vortex_buffer::Buffer;
use vortex_rdf_core::{
    CodeChunkStream, DictReader, QuadRows, QuadRowsStream, Result, TermCode, VortexRdfError,
};

use vortex_rdf_core::blocking::{Pulled, Token, pull_next};

use crate::RUNTIME;
use crate::payload::{Limits, Pace, Payload, ROW_BYTES, encode_codes, encode_shared, write_rows};

/// A Dictionary store's rows as code columns, `(s, p, o, g)`.
type Codes = [Buffer<TermCode>; 4];

/// Rows taken a chunk at a time: the chunk being taken and its first row not taken yet, beside the chunks not pulled
/// yet and the token each pull races. Once every row was taken it holds nothing.
struct Cursor<C> {
    /// The chunks not pulled yet; `None` once the last was, or once a pull was cancelled.
    chunks: Option<BoxStream<'static, Result<C>>>,
    /// The token each pull of a chunk races; `None` for pulls nothing cancels.
    token: Option<Token>,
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
        self.len()
    }
}

impl<C: Rows + Send + 'static> Cursor<C> {
    /// The rows of `chunks`, pulled as they are taken, each pull racing `token`.
    fn pulling(chunks: BoxStream<'static, Result<C>>, token: Option<Token>) -> Self {
        Cursor {
            chunks: Some(chunks),
            token,
            chunk: None,
            at: 0,
        }
    }

    /// The rows of `chunk`, read already.
    fn of(chunk: C) -> Self {
        Cursor {
            chunks: None,
            token: None,
            chunk: Some(chunk),
            at: 0,
        }
    }

    /// No rows.
    fn spent() -> Self {
        Cursor {
            chunks: None,
            token: None,
            chunk: None,
            at: 0,
        }
    }

    /// What `take` makes of the current chunk from its first row not taken (some are left), beside the rows it took
    /// (at least one); the next chunk is pulled once the current one is spent, racing the cursor's token. `None`
    /// once every row was taken: what the cursor held goes then, not when it is dropped. A cancelled pull has dropped
    /// the chunks not pulled yet, so the cursor answers `None` after it.
    fn take<T>(
        &mut self,
        take: impl FnOnce(&C, usize) -> Result<(T, usize)>,
    ) -> Pulled<Result<Option<T>>> {
        loop {
            if let Some(chunk) = &self.chunk
                && self.at < chunk.rows()
            {
                return Pulled::Done(take(chunk, self.at).map(|(taken, rows)| {
                    self.at += rows;
                    Some(taken)
                }));
            }
            let pulled = match pull_next(&RUNTIME, self.token.as_ref(), &mut self.chunks) {
                Pulled::Done(pulled) => pulled,
                Pulled::Cancelled => return Pulled::Cancelled,
            };
            match pulled {
                Some(Ok(chunk)) => (self.chunk, self.at) = (Some(chunk), 0),
                Some(Err(error)) => return Pulled::Done(Err(error)),
                None => {
                    *self = Cursor::spent();
                    return Pulled::Done(Ok(None));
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
    /// A stream of the chunks `chunks` yields, each pull racing `token`, sent under `limits`; `dict` is the store's
    /// dictionary.
    pub(crate) fn pulling(
        chunks: QuadRowsStream,
        dict: Option<DictReader>,
        limits: Limits,
        token: Option<Token>,
    ) -> Self {
        Self::new(Cursor::pulling(chunks, token), dict, limits)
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

    /// The next payload; `None` once every row was sent, or after a cancelled pull.
    pub fn next_payload(&mut self) -> Pulled<Result<Option<Payload>>> {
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
    /// A stream of the code chunks `chunks` yields, each of all four columns, each pull racing `token`.
    pub(crate) fn pulling(chunks: CodeChunkStream, token: Option<Token>) -> Self {
        CodeStream(Cursor::pulling(four_columns(chunks), token))
    }

    /// Writes up to `out.len()` rows, each its `(s, p, o, g)` codes, eight native-endian bytes apiece; returns
    /// the rows written, 0 once every row was, after a cancelled pull, or when `out` holds no row.
    pub fn next(&mut self, out: &mut [[u8; ROW_BYTES]]) -> Pulled<Result<usize>> {
        if out.is_empty() {
            return Pulled::Done(Ok(0));
        }
        self.0
            .take(|columns, at| {
                let rows = write_rows(columns, at, out);
                Ok((rows, rows))
            })
            .map(|written| written.map(|rows| rows.unwrap_or(0)))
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
