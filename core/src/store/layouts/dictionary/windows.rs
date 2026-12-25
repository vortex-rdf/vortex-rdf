//! A dictionary's FSST windows, built from a stream of sorted terms (#224):
//! cut into windows of a fixed number of terms, each compressed with a
//! symbol table trained on its own terms as soon as it fills, and kept in
//! memory ([`ResidentWindows`], a [`TermDictionary`]'s chunks) or spilled to
//! one file ([`SpillWindows`](super::spilled::SpillWindows)) a
//! [`SpilledDictionary`](super::spilled::SpilledDictionary) reads back one
//! window at a time. Either way the windows, and so the written dictionary,
//! are the same bytes.
//!
//! [`TermDictionary`]: super::TermDictionary

use vortex_array::arrays::VarBinViewArray;
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::memory::BufferAllocatorRef;
use vortex_array::serde::{SerializeOptions, SerializedArray};
use vortex_array::{ArrayContext, ArrayRef, IntoArray, VortexSessionExecute};
use vortex_btrblocks::BtrBlocksCompressor;
use vortex_buffer::ByteBuffer;
use vortex_fsst::{
    FSST, FSSTArray, FSSTArrayExt as _, FSSTArraySlotsExt as _, fsst_compress,
    fsst_train_compressor,
};
use vortex_session::registry::ReadContext;

use crate::error::Result;
use crate::io::container::store_compressor;
use crate::session::VORTEX_SESSION;

/// Where a [`WindowBuilder`] puts each window it compressed, in order.
pub(crate) trait WindowSink {
    fn put(&mut self, window: FSSTArray) -> Result<()>;
}

/// Windows kept in memory: a resident dictionary's chunks
/// ([`TermDictionary::from_windows`]).
pub(crate) struct ResidentWindows(Vec<FSSTArray>);

impl ResidentWindows {
    pub(crate) fn new() -> Self {
        Self(Vec::new())
    }

    pub(crate) fn into_arrays(self) -> Vec<FSSTArray> {
        self.0
    }
}

impl WindowSink for ResidentWindows {
    fn put(&mut self, window: FSSTArray) -> Result<()> {
        self.0.push(window);
        Ok(())
    }
}

/// What a [`WindowBuilder`] learned of its terms besides their windows.
pub(crate) struct Windows {
    /// Each window's terms, in order.
    pub(crate) lens: Vec<usize>,
    /// Whether every term starting with `<` ends with `>`: what lets a
    /// `STR()` prefix over IRIs be decided by a code range.
    pub(crate) bracketed_iris: bool,
}

/// Cuts sorted distinct terms into windows of `window` terms, the last
/// shorter, and compresses each as it fills ([`compress_window`]). A filling
/// window's terms are copied, each once as it arrives, into the column the
/// compressor reads ([`TermColumn`]); a dictionary of one window compresses
/// whole.
pub(crate) struct WindowBuilder<S> {
    /// What packs each window's term lengths: the store's compressor.
    lengths: BtrBlocksCompressor,
    window: usize,
    sink: S,
    /// The filling window's terms.
    terms: TermColumn,
    lens: Vec<usize>,
    bracketed_iris: bool,
}

impl<S: WindowSink> WindowBuilder<S> {
    pub(crate) fn new(window: usize, sink: S) -> Self {
        Self {
            lengths: store_compressor().build(),
            window,
            sink,
            terms: TermColumn::new(),
            lens: Vec::new(),
            bracketed_iris: true,
        }
    }

    /// Append `term`, which follows every term pushed before it in byte
    /// order.
    pub(crate) fn push(&mut self, term: &str) -> Result<()> {
        if term.starts_with('<') && !term.ends_with('>') {
            self.bracketed_iris = false;
        }
        self.terms.push(term);
        if self.terms.len() == self.window {
            self.compress_window()?;
        }
        Ok(())
    }

    /// The filling window, compressed and handed to the sink.
    fn compress_window(&mut self) -> Result<()> {
        let terms = std::mem::replace(&mut self.terms, TermColumn::new());
        self.lens.push(terms.len());
        let window = compress_window(terms, &self.lengths)?;
        self.sink.put(window)
    }

    /// The sink with every window, the last one compressed here.
    pub(crate) fn finish(mut self) -> Result<(S, Windows)> {
        if !self.terms.is_empty() {
            self.compress_window()?;
        }
        let windows = Windows {
            lens: self.lens,
            bracketed_iris: self.bracketed_iris,
        };
        Ok((self.sink, windows))
    }
}

/// One window's `terms`, FSST-compressed with a symbol table trained on them
/// alone, so a window of IRIs and a window of literals each get symbols
/// fitted to their own terms; and beside the codes, the terms' byte lengths
/// packed by `lengths` and [read back](read_back). The store reads a
/// window's terms through its codes and their offsets, never its lengths, so
/// the lengths need not stay one 32-bit integer a term. The window's column
/// is freed before its lengths are packed.
fn compress_window(terms: TermColumn, lengths: &BtrBlocksCompressor) -> Result<FSSTArray> {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let fsst = {
        let column = terms.into_array();
        let table = fsst_train_compressor(&column, &mut ctx)?;
        fsst_compress(&column, &table, &mut ctx)?
    };
    let packed = read_back(lengths.compress(fsst.uncompressed_lengths(), &mut ctx)?)?;
    Ok(FSST::try_new_with_symbol_table(
        fsst.dtype().clone(),
        fsst.symbol_table(),
        fsst.codes(),
        packed,
        &mut ctx,
    )?)
}

/// `array` as a read of its serialized bytes gives it back. A read can know
/// more than the compressor told: rebuilding a run-end array, a debug build
/// checks that the ends are sorted and keeps the answer among their
/// statistics. A spilled window is read back before it is written, so
/// lengths packed but never read back would leave a held window writing
/// fewer statistics, and other bytes, than the same window spilled.
fn read_back(array: ArrayRef) -> Result<ArrayRef> {
    let ctx = ArrayContext::empty();
    let options = SerializeOptions {
        offset: 0,
        include_padding: true,
    };
    let mut bytes = Vec::new();
    for buffer in array.serialize(&ctx, &VORTEX_SESSION, &options)? {
        bytes.extend_from_slice(buffer.as_slice());
    }
    let serialized = SerializedArray::try_from(ByteBuffer::from(bytes))?;
    let read_ctx = ReadContext::new(ctx.to_ids());
    Ok(serialized.decode(array.dtype(), array.len(), &read_ctx, &VORTEX_SESSION)?)
}

/// Terms gathered to compress together, a dictionary window or a block of a
/// build's block store: each is copied once, as it arrives, into the string
/// column the compressor reads, so a filling window is held once.
pub(crate) struct TermColumn(VarBinViewBuilder);

impl TermColumn {
    pub(crate) fn new() -> Self {
        Self(VarBinViewBuilder::with_capacity_in(
            DType::Utf8(Nullability::NonNullable),
            0,
            BufferAllocatorRef::statically_allocated(),
        ))
    }

    /// Append `term`.
    pub(crate) fn push(&mut self, term: &str) {
        self.0.append_value(term);
    }

    /// The terms gathered.
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The terms gathered, as one string column.
    pub(crate) fn into_array(self) -> ArrayRef {
        let mut builder = self.0;
        let column: VarBinViewArray = builder.finish_into_varbinview();
        column.into_array()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use vortex_array::arrays::PrimitiveArray;

    use super::*;
    use crate::store::array::serialized_bytes;
    use crate::store::layouts::dictionary::storage::DICT_CHUNK_ROWS;
    use crate::store::layouts::dictionary::term_dict::lower_bound_by;
    use crate::tests::heap::peak_growth;

    /// Sorted terms with an unclosed IRI among the bracketed ones, and
    /// non-ASCII and prefix-sharing literals.
    pub(crate) fn sorted_terms(n: usize) -> Vec<String> {
        let mut terms: Vec<String> = (0..n)
            .map(|i| match i % 5 {
                0 => format!("<http://x/{i}>"),
                1 => format!("\"é{i}\""),
                2 => format!("\"e{i}\"@fr"),
                3 if i == 3 => "<unclosed".to_string(),
                _ => format!("_:b{i}"),
            })
            .collect();
        terms.sort_unstable();
        terms.dedup();
        terms
    }

    /// The bracketed-IRI test the whole column ran before the windows were
    /// streamed: a binary search for the run of terms starting with `<`.
    fn iris_bracketed_by_search(terms: &[String]) -> bool {
        let lo = lower_bound_by(0..terms.len(), |i| terms[i].as_bytes() < b"<".as_slice());
        let hi = lower_bound_by(lo..terms.len(), |i| terms[i].as_bytes() < b"=".as_slice());
        (lo..hi).all(|i| terms[i].ends_with('>'))
    }

    /// `terms` FSST-compressed with a symbol table trained on them alone.
    fn compressed_alone(terms: &[String]) -> FSSTArray {
        let column = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str)).into_array();
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let table = fsst_train_compressor(&column, &mut ctx).unwrap();
        fsst_compress(&column, &table, &mut ctx).unwrap()
    }

    /// `window` holds `terms` as they compress alone: the symbols a table
    /// trained on them alone picks, the same codes, and each term's byte
    /// length.
    fn assert_compressed_alone(window: &FSSTArray, terms: &[String]) {
        let alone = compressed_alone(terms);
        assert_eq!(window.symbols(), alone.symbols(), "{terms:?}");
        assert_eq!(window.symbol_lengths(), alone.symbol_lengths(), "{terms:?}");
        assert_eq!(
            serialized_bytes(&window.codes().into_array()),
            serialized_bytes(&alone.codes().into_array()),
            "{terms:?}"
        );
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let lengths = (window.uncompressed_lengths().clone())
            .execute::<PrimitiveArray>(&mut ctx)
            .unwrap();
        let expected: Vec<i32> = terms.iter().map(|t| t.len() as i32).collect();
        assert_eq!(lengths.as_slice::<i32>(), expected.as_slice(), "{terms:?}");
    }

    pub(crate) fn built<S: WindowSink>(terms: &[String], window: usize, sink: S) -> (S, Windows) {
        let mut builder = WindowBuilder::new(window, sink);
        for term in terms {
            builder.push(term).unwrap();
        }
        builder.finish().unwrap()
    }

    /// Each window's symbol table is trained on that window's terms alone: a
    /// dictionary of long literals, then IRIs, compresses each window with a
    /// table fitted to its own kind of term, not one table for both.
    #[test]
    fn each_window_is_trained_on_its_own_terms() {
        let mut terms: Vec<String> = (0..4)
            .map(|i| format!("\"{i} the quick brown fox jumps over the lazy dog\""))
            .chain((0..4).map(|i| {
                format!("<http://www4.wiwiss.fu-berlin.de/bizer/bsbm/v01/instances/Product{i}>")
            }))
            .collect();
        terms.sort_unstable();
        let windows = built(&terms, 4, ResidentWindows::new()).0.into_arrays();
        assert_eq!(windows.len(), 2);
        for (window, slice) in windows.iter().zip(terms.chunks(4)) {
            assert_compressed_alone(window, slice);
        }
        assert_ne!(windows[0].symbols(), windows[1].symbols());
    }

    /// A window's term lengths, which no read uses, are compressed with the
    /// store's compressor rather than kept as a 32-bit integer a term, and
    /// still hold each term's length.
    #[test]
    fn a_window_compresses_its_lengths() {
        let terms = sorted_terms(4_096);
        let windows = built(&terms, terms.len(), ResidentWindows::new())
            .0
            .into_arrays();
        let lengths = windows[0].uncompressed_lengths();
        assert_ne!(lengths.encoding_id().to_string(), "vortex.primitive");
        assert!(
            lengths.nbytes() * 2 < 4 * terms.len() as u64,
            "the lengths take {} bytes for {} terms",
            lengths.nbytes(),
            terms.len()
        );
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let decoded = lengths.clone().execute::<PrimitiveArray>(&mut ctx).unwrap();
        let expected: Vec<i32> = terms.iter().map(|t| t.len() as i32).collect();
        assert_eq!(decoded.as_slice::<i32>(), expected.as_slice());
    }

    /// Streamed in, the terms are cut into windows of the window's size, the
    /// last shorter, each compressed alone as the column's slice compresses.
    #[test]
    fn streamed_windows_equal_the_column_compressed_in_slices() {
        for n in [1, 3, 4, 5, 17] {
            let terms = sorted_terms(n);
            let (windows, built) = built(&terms, 4, ResidentWindows::new());
            let windows = windows.into_arrays();
            assert_eq!(windows.len(), n.div_ceil(4), "{n} terms");
            for (window, slice) in windows.iter().zip(terms.chunks(4)) {
                assert_compressed_alone(window, slice);
            }
            let lens: Vec<usize> = (0..n).step_by(4).map(|at| (n - at).min(4)).collect();
            assert_eq!(built.lens, lens, "{n} terms");
            assert_eq!(
                built.bracketed_iris,
                iris_bracketed_by_search(&terms),
                "{n} terms"
            );
        }
        // Past the unclosed IRI (the fourth term) the IRIs are not bracketed.
        assert!(
            !built(&sorted_terms(5), 4, ResidentWindows::new())
                .1
                .bracketed_iris
        );
    }

    /// A window streamed in peaks no higher than its terms built into one
    /// column, trained on and compressed whole, as the dictionary was built
    /// before its windows were streamed: a full window of 100-byte terms,
    /// 6.5 MB, is not held a second time while it fills, and its lengths are
    /// packed once its column is freed.
    #[test]
    fn a_streamed_window_peaks_no_higher_than_its_column_compressed_whole() {
        let mut terms: Vec<String> = (0..DICT_CHUNK_ROWS)
            .map(|i| format!("\"{:0>98}\"", i.wrapping_mul(0x9e37_79b9)))
            .collect();
        terms.sort_unstable();
        let (_, whole) = peak_growth(|| compressed_alone(&terms));
        let (_, streamed) = peak_growth(|| {
            let mut builder = WindowBuilder::new(DICT_CHUNK_ROWS, ResidentWindows::new());
            for term in &terms {
                builder.push(term).unwrap();
            }
            builder.finish().unwrap()
        });
        assert!(
            streamed <= whole + (64 << 10),
            "streamed, the window peaked at {streamed} B; compressed whole, at {whole} B"
        );
    }
}
