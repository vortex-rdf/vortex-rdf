//! A match read a chunk at a time, for the Java side: sent as packed payloads ([`TermStream`]) or as rows of codes
//! ([`CodeStream`]), each taking its rows through a [`Cursor`]. A stream owns what it reads (the chunks of core's
//! probe read), so it lives on after the store handle that opened it is dropped. An error or the end spends a stream,
//! dropping what it held.

use std::pin::pin;

use futures::stream::{BoxStream, StreamExt};
use vortex_buffer::Buffer;
use vortex_rdf_core::blocking::{block_on, pull_next};
use vortex_rdf_core::{CodeChunkStream, QuadRows, QuadRowsStream, Result, TermCode};

use crate::payload::{Limits, Pace, Payload, ROW_BYTES, encode_codes, encode_shared, write_rows};

/// A Dictionary store's rows as code columns, `(s, p, o, g)`.
type Codes = [Buffer<TermCode>; 4];

/// Rows taken a chunk at a time: the chunk being taken and its first row not taken yet, beside the chunks not pulled
/// yet. Once spent (every row taken, or a take failed) it holds nothing.
struct Cursor<C> {
    /// The chunks not pulled yet; `None` once the cursor is spent.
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
        self.len()
    }
}

impl<C: Rows + Send + 'static> Cursor<C> {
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
    /// (at least one); the next chunk is pulled once the current one is spent. `None` once every row was taken. The
    /// end and an error (a failed pull or a failed `take`) spend the cursor: what it held goes then, not when it is
    /// dropped, and every later take answers `None`.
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
            match pull_next(&mut self.chunks)? {
                Some(chunk) => (self.chunk, self.at) = (Some(chunk), 0),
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
    /// A stream of the chunks `chunks` yields, sent under `limits`.
    pub(crate) fn pulling(chunks: QuadRowsStream, limits: Limits) -> Self {
        Self::new(Cursor::pulling(chunks), limits)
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

    /// The next payload; `None` once every row was sent, or after an error.
    pub fn next_payload(&mut self) -> Result<Option<Payload>> {
        let pace = &mut self.pace;
        let limits = pace.limits();
        self.rows.take(|chunk, at| {
            let (payload, held) = match chunk {
                QuadRows::Codes { columns, dict } => {
                    let rest = std::array::from_fn(|c| &columns[c][at..]);
                    block_on(pin!(encode_codes(dict, rest, limits)))?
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
    /// the rows written, 0 once every row was, after an error, or when `out` holds no row.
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
    use vortex_rdf_core::{Result, VortexRdfError};

    use super::{Codes, Cursor, Rows};

    fn unreadable() -> VortexRdfError {
        VortexRdfError::InvalidInput("unreadable".into())
    }

    /// Takes every row the chunk has left.
    fn take_all(chunk: &Codes, at: usize) -> Result<(usize, usize)> {
        Ok((chunk.rows() - at, chunk.rows() - at))
    }

    /// Checks that `failed` is the error and that `cursor` has nothing left.
    fn assert_spent(mut cursor: Cursor<Codes>, failed: Result<Option<usize>>) {
        assert!(matches!(failed, Err(VortexRdfError::InvalidInput(_))));
        assert!(
            matches!(cursor.take(take_all), Ok(None)),
            "a failure left the cursor live"
        );
    }

    /// A failed pull spends the cursor: the take after it answers `None`, though the chunks would yield another.
    #[test]
    fn a_failed_pull_spends_the_cursor() {
        let one_row: Codes = std::array::from_fn(|_| buffer![1u64]);
        let mut cursor = Cursor::pulling(stream::iter([Err(unreadable()), Ok(one_row)]).boxed());
        let failed = cursor.take(take_all);
        assert_spent(cursor, failed);
    }

    /// So does a failed take, with a row of its chunk not taken yet and another chunk to pull.
    #[test]
    fn a_failed_take_spends_the_cursor() {
        let two_rows: Codes = std::array::from_fn(|_| buffer![1u64, 2]);
        let mut cursor =
            Cursor::pulling(stream::iter([Ok(two_rows.clone()), Ok(two_rows)]).boxed());
        assert!(matches!(cursor.take(|_, at| Ok((at, 1))), Ok(Some(0))));
        let failed = cursor.take(|_, _| Err(unreadable()));
        assert_spent(cursor, failed);
    }
}
