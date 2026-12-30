//! The writer of a dictionary's value columns: every leaf all null or all
//! values.
//!
//! A value column reaches its writer one chunk a term window, each chunk the
//! pieces the window is cut in: a constant null for a run of terms with no
//! value in the column, an array of values for a run of one section's valued
//! terms. [`PieceStrategy`] writes each piece of values as a leaf of its own,
//! compressed, and each run of nulls as one constant leaf, however many
//! chunks the run spans. Vortex's stock strategy would cut the column at its
//! own block size and compress nulls and values together.

use std::collections::VecDeque;
use std::sync::Arc;

use futures::StreamExt as _;
use vortex_array::aggregate_fn::definedness::Definedness;
use vortex_array::arrays::chunked::ChunkedArrayExt as _;
use vortex_array::arrays::{Chunked, Constant, ConstantArray};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray as _, VortexSessionExecute as _};
use vortex_error::{VortexResult, vortex_err};
use vortex_layout::layouts::compressed::CompressorPlugin;
use vortex_layout::segments::SegmentSinkRef;
use vortex_layout::sequence::{
    SendableSequentialStream, SequencePointer, SequentialChunk, SequentialStream as _,
    SequentialStreamAdapter, SequentialStreamExt as _,
};
use vortex_layout::{LayoutRef, LayoutStrategy, LayoutWriterContext};
use vortex_session::VortexSession;

/// Writes a value column a leaf a piece: each run of nulls as one constant,
/// each piece of values through `compressor`, every leaf through `leaves`.
pub(crate) struct PieceStrategy {
    leaves: Arc<dyn LayoutStrategy>,
    compressor: Arc<dyn CompressorPlugin>,
}

impl PieceStrategy {
    pub(crate) fn new(leaves: Arc<dyn LayoutStrategy>, compressor: impl CompressorPlugin) -> Self {
        Self {
            leaves,
            compressor: Arc::new(compressor),
        }
    }
}

#[async_trait::async_trait]
impl LayoutStrategy for PieceStrategy {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let dtype = stream.dtype().clone();
        let pieces = Pieces {
            chunks: stream,
            dtype: dtype.clone(),
            compressor: Arc::clone(&self.compressor),
            session: session.clone(),
            ready: VecDeque::new(),
            nulls: NullRun::default(),
            pointer: None,
            done: false,
        };
        let pieces = futures::stream::unfold(pieces, |mut pieces| async move {
            pieces.next().await.map(|piece| (piece, pieces))
        });
        let stream = SequentialStreamAdapter::new(dtype, pieces).sendable();
        self.leaves
            .write_stream(ctx, segment_sink, stream, eof, session)
            .await
    }
}

/// A run of null rows not written yet: it ends at the next piece of values,
/// or with the column.
#[derive(Default)]
struct NullRun {
    rows: usize,
    /// The definedness of the run's rows, a part a chunk.
    defined: Vec<Definedness>,
}

/// A value column's chunks as the stream of its leaves.
struct Pieces {
    chunks: SendableSequentialStream,
    dtype: DType,
    compressor: Arc<dyn CompressorPlugin>,
    session: VortexSession,
    /// Leaves cut from the chunks taken so far, not handed on yet.
    ready: VecDeque<SequentialChunk>,
    nulls: NullRun,
    /// Numbers the leaves that end in the last chunk taken. Held until the
    /// next chunk, or the end of the column, says where the null run that
    /// chunk ended in stops, as Vortex's repartition holds its own.
    pointer: Option<SequencePointer>,
    done: bool,
}

impl Pieces {
    /// The next leaf; `None` after the last.
    async fn next(&mut self) -> Option<VortexResult<SequentialChunk>> {
        loop {
            if let Some(leaf) = self.ready.pop_front() {
                return Some(Ok(leaf));
            }
            if self.done {
                return None;
            }
            let taken = match self.chunks.next().await {
                Some(Ok(chunk)) => self.take(chunk),
                Some(Err(error)) => Err(error),
                // The column ends, and its last null run with it.
                None => {
                    self.done = true;
                    self.flush_nulls()
                }
            };
            if self.done || taken.is_err() {
                self.done = true;
                self.pointer = None;
            }
            if let Err(error) = taken {
                self.ready.clear();
                return Some(Err(error));
            }
        }
    }

    /// Cut `chunk` into its pieces: a null piece joins the pending run, a
    /// piece of values ends the run and follows it.
    fn take(&mut self, chunk: SequentialChunk) -> VortexResult<()> {
        let (id, array, defined) = chunk.into_parts();
        self.pointer = Some(id.descend());
        let pieces = match array.as_opt::<Chunked>() {
            Some(chunked) => chunked.chunks(),
            None => vec![array],
        };
        let mut offset = 0;
        for piece in pieces {
            let rows = offset..offset + piece.len();
            offset = rows.end;
            if rows.is_empty() {
                continue;
            }
            let defined = defined.slice(rows.clone());
            let null = piece
                .as_opt::<Constant>()
                .is_some_and(|constant| constant.scalar().is_null());
            if null {
                self.nulls.rows += rows.len();
                self.nulls.defined.push(defined);
            } else {
                self.flush_nulls()?;
                let mut ctx = self.session.create_execution_ctx();
                let values = self.compressor.compress_chunk(&piece, &mut ctx)?;
                self.emit(values, defined)?;
            }
        }
        Ok(())
    }

    /// The pending null run, if any, as one constant leaf.
    fn flush_nulls(&mut self) -> VortexResult<()> {
        if self.nulls.rows == 0 {
            return Ok(());
        }
        let NullRun { rows, defined } = std::mem::take(&mut self.nulls);
        let nulls = ConstantArray::new(Scalar::null(self.dtype.clone()), rows).into_array();
        self.emit(nulls, Definedness::concat(defined.iter())?)
    }

    /// Number `leaf` under the last chunk taken and queue it.
    fn emit(&mut self, leaf: ArrayRef, defined: Definedness) -> VortexResult<()> {
        let pointer = self
            .pointer
            .as_mut()
            .ok_or_else(|| vortex_err!("a value column's leaf before its first chunk"))?;
        let leaf = SequentialChunk::try_new(pointer.advance(), leaf, defined)?;
        self.ready.push_back(leaf);
        Ok(())
    }
}
