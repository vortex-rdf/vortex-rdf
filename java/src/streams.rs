//! A match read a chunk at a time, for the Java side: sent as packed payloads ([`TermStream`]) or as rows of codes
//! ([`CodeStream`]), each taking its rows through a [`Cursor`]. A stream owns what it reads (the chunks of core's
//! probe read), so it lives on after the store handle that opened it is dropped. A stream opened with a cancel token
//! races it at each pull of a chunk, and a term stream also while it spells one: a cancel lands there. A cancel, an
//! error or the end spends a stream, dropping what it held.

use futures::stream::{BoxStream, StreamExt};
use vortex_buffer::Buffer;
use vortex_rdf_core::{CodeChunkStream, QuadRows, QuadRowsStream, Result, TermCode};

use vortex_rdf_core::blocking::{Token, pull, pull_next, runtime};

use crate::payload::{Limits, Pace, Payload, ROW_BYTES, encode_codes, encode_shared, write_rows};

/// A Dictionary store's rows as code columns, `(s, p, o, g)`.
type Codes = [Buffer<TermCode>; 4];

/// Rows taken a chunk at a time: the chunk being taken and its first row not taken yet, beside the chunks not pulled
/// yet and the token each pull races. Once spent (every row taken, or a take failed or was cancelled) it holds
/// nothing.
struct Cursor<C> {
    /// The chunks not pulled yet; `None` once the cursor is spent.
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
    /// once every row was taken. The end, an error (a failed pull or a failed `take`) and a cancel spend the cursor:
    /// what it held goes then, not when it is dropped, and every later take answers `None` without racing the token
    /// again, which a cursor kept live would answer with `Cancelled` once the token is cancelled.
    fn take<T>(&mut self, take: impl FnOnce(&C, usize) -> Result<(T, usize)>) -> Result<Option<T>> {
        let taken = self.take_next(take);
        if !matches!(taken, Ok(Some(_))) {
            *self = Cursor::spent();
        }
        taken
    }

    fn take_next<T>(
        &mut self,
        take: impl FnOnce(&C, usize) -> Result<(T, usize)>,
    ) -> Result<Option<T>> {
        loop {
            if let Some(chunk) = &self.chunk
                && self.at < chunk.rows()
            {
                let (taken, rows) = take(chunk, self.at)?;
                self.at += rows;
                return Ok(Some(taken));
            }
            match pull_next(runtime(), self.token.as_ref(), &mut self.chunks)? {
                Some(chunk) => (self.chunk, self.at) = (Some(chunk?), 0),
                None => return Ok(None),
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
    /// The rows the next payload offers.
    pace: Pace,
}

impl TermStream {
    /// A stream of the chunks `chunks` yields, each pull racing `token`, sent under `limits`.
    pub(crate) fn pulling(chunks: QuadRowsStream, limits: Limits, token: Option<Token>) -> Self {
        Self::new(Cursor::pulling(chunks, token), limits)
    }

    /// A stream of `rows`, read already, sent under `limits`.
    pub(crate) fn whole(rows: QuadRows, limits: Limits) -> Self {
        Self::new(Cursor::of(rows), limits)
    }

    fn new(rows: Cursor<QuadRows>, limits: Limits) -> Self {
        TermStream {
            rows,
            pace: Pace::new(limits),
        }
    }

    /// The next payload; `None` once every row was sent, or after an error or a cancel. A chunk's codes are
    /// spelled through its dictionary racing the stream's token, as its pulls do.
    pub fn next_payload(&mut self) -> Result<Option<Payload>> {
        let token = self.rows.token.clone();
        let pace = &mut self.pace;
        let limits = pace.limits();
        self.rows.take(|chunk, at| {
            let (payload, held) = match chunk {
                QuadRows::Codes { columns, dict } => {
                    let dict = dict.clone();
                    let rest: [Buffer<TermCode>; 4] =
                        std::array::from_fn(|c| columns[c].slice(at..));
                    pull(runtime(), token.as_ref(), async move {
                        encode_codes(&dict, rest.each_ref().map(|c| c.as_slice()), limits).await
                    })?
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
    /// the rows written, 0 once every row was, after an error or a cancel, or when `out` holds no row.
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

#[cfg(test)]
mod tests {
    use futures::stream::{self, StreamExt};
    use vortex_buffer::buffer;
    use vortex_rdf_core::VortexRdfError;
    use vortex_rdf_core::blocking::Token;

    use super::{Codes, Cursor, Rows};

    /// A failed pull spends the cursor: the take after it answers `None`, though the token was cancelled since and
    /// the chunks would yield another.
    #[test]
    fn a_failed_pull_spends_the_cursor() {
        let one_row: Codes = std::array::from_fn(|_| buffer![1u64]);
        let unreadable = VortexRdfError::InvalidInput("unreadable".into());
        let token = Token::new();
        let mut cursor = Cursor::pulling(
            stream::iter([Err(unreadable), Ok(one_row)]).boxed(),
            Some(token.clone()),
        );
        let take = |chunk: &Codes, at: usize| Ok((chunk.rows() - at, chunk.rows() - at));
        assert!(matches!(
            cursor.take(take),
            Err(VortexRdfError::InvalidInput(_))
        ));
        token.cancel();
        assert!(
            matches!(cursor.take(take), Ok(None)),
            "a failed pull left the cursor live"
        );
    }
}
