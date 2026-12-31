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

use vortex::encodings::fastlanes::{BitPackedArray, BitPackedData};
use vortex_array::arrays::{VarBinViewArray, primitive::integer_bounds};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::memory::BufferAllocatorRef;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_fsst::{
    FSST, FSSTArray, FSSTArrayExt as _, FSSTArraySlotsExt as _, fsst_compress,
    fsst_train_compressor,
};

use crate::error::Result;
use crate::session::VORTEX_SESSION;
use crate::store::array::StrColReader;

use super::order::{TermKey, TermValue, TypeSectionMap, TypeSectionsBuilder};
use super::values::{ColumnValues, DecimalExtent, DecimalShape};

/// Where a [`WindowBuilder`] puts each window it compressed, in order, with
/// the values of the window's valued terms.
pub(crate) trait WindowSink {
    fn put(&mut self, window: FSSTArray, values: ColumnValues) -> Result<()>;
}

/// Windows kept in memory, their terms' values end to end: a resident
/// dictionary's chunks and its value columns
/// ([`TermDictionary::from_windows`]).
pub(crate) struct ResidentWindows {
    windows: Vec<FSSTArray>,
    values: ColumnValues,
}

impl ResidentWindows {
    pub(crate) fn new() -> Self {
        Self {
            windows: Vec::new(),
            values: ColumnValues::default(),
        }
    }

    /// The windows, and the values of their valued terms, every window's
    /// end to end.
    pub(crate) fn into_parts(self) -> (Vec<FSSTArray>, ColumnValues) {
        (self.windows, self.values)
    }

    #[cfg(test)]
    pub(crate) fn into_arrays(self) -> Vec<FSSTArray> {
        self.windows
    }
}

impl WindowSink for ResidentWindows {
    fn put(&mut self, window: FSSTArray, values: ColumnValues) -> Result<()> {
        self.windows.push(window);
        self.values.append(values);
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
    /// The terms' sections, the first term at code 0.
    pub(crate) sections: TypeSectionMap,
    /// Each window's first and last term, in order.
    pub(crate) bounds: Vec<(Box<str>, Box<str>)>,
    /// The smallest precision and scale that hold the terms' decimal
    /// values; `None` when no term has one.
    pub(crate) decimal: Option<DecimalShape>,
}

/// Cuts distinct terms, in the dictionary's order, into windows of `window`
/// terms, the last shorter, and compresses each as it fills
/// ([`compress_window`]). A filling window's terms are copied, each once as
/// it arrives, into the column the compressor reads ([`TermColumn`]); a
/// dictionary of one window compresses whole. Each term's key is read as it
/// arrives, for the sections the terms fall in and for what a valued term's
/// columns hold, which goes to the sink with the term's window.
pub(crate) struct WindowBuilder<S> {
    window: usize,
    sink: S,
    /// The filling window's terms.
    terms: TermColumn,
    /// The values of the filling window's valued terms.
    values: ColumnValues,
    /// The extent of every decimal value so far.
    decimals: DecimalExtent,
    lens: Vec<usize>,
    /// Each compressed window's first and last term.
    bounds: Vec<(Box<str>, Box<str>)>,
    bracketed_iris: bool,
    sections: TypeSectionsBuilder,
    /// The term pushed last, kept to check the order of the next.
    #[cfg(debug_assertions)]
    last: Option<String>,
}

impl<S: WindowSink> WindowBuilder<S> {
    pub(crate) fn new(window: usize, sink: S) -> Self {
        Self {
            window,
            sink,
            terms: TermColumn::new(),
            values: ColumnValues::default(),
            decimals: DecimalExtent::default(),
            lens: Vec::new(),
            bounds: Vec::new(),
            bracketed_iris: true,
            sections: TypeSectionsBuilder::default(),
            #[cfg(debug_assertions)]
            last: None,
        }
    }

    /// Append `term`, which follows every term pushed before it in the
    /// dictionary's order.
    pub(crate) fn push(&mut self, term: &str) -> Result<()> {
        if term.starts_with('<') && !term.ends_with('>') {
            self.bracketed_iris = false;
        }
        let key = TermKey::of(term);
        #[cfg(debug_assertions)]
        {
            if let Some(last) = &self.last {
                debug_assert!(
                    TermKey::of(last) < key,
                    "{term:?} pushed after {last:?}, which it does not follow"
                );
            }
            self.last = Some(term.to_owned());
        }
        self.sections.push(&key);
        debug_assert!(
            key.cells()
                .next()
                .is_none_or(|value| key.column() == Some(value.column())),
            "{term:?} has a value of another column than its section's"
        );
        for cell in key.cells() {
            if let TermValue::Decimal(units) = cell {
                self.decimals.note(units);
            }
            self.values.push(cell);
        }
        self.terms.push(term);
        if self.terms.len() == self.window {
            self.compress_window()?;
        }
        Ok(())
    }

    /// The filling window, which holds a term at least, compressed and
    /// handed to the sink with its values, its first and last term
    /// recorded.
    fn compress_window(&mut self) -> Result<()> {
        let terms = std::mem::replace(&mut self.terms, TermColumn::new());
        let values = std::mem::take(&mut self.values);
        let column = terms.into_column();
        let reader = StrColReader::new(&column);
        let (first, last) = (reader.str_at(0), reader.str_at(column.len() - 1));
        self.bounds.push((first.into(), last.into()));
        self.lens.push(column.len());
        let window = compress_window(column.into_array())?;
        self.sink.put(window, values)
    }

    /// The sink with every window, the last one compressed here.
    pub(crate) fn finish(mut self) -> Result<(S, Windows)> {
        if !self.terms.is_empty() {
            self.compress_window()?;
        }
        let windows = Windows {
            lens: self.lens,
            bracketed_iris: self.bracketed_iris,
            sections: self.sections.finish(0)?,
            bounds: self.bounds,
            decimal: self.decimals.shape(),
        };
        Ok((self.sink, windows))
    }
}

/// One window's terms, the string column `column`, FSST-compressed with a
/// symbol table trained on them alone, so a window of IRIs and a window of
/// literals each get symbols fitted to their own terms; and beside the
/// codes, the terms' byte lengths [bit-packed](bit_packed). The store reads
/// a window's terms through its codes and their offsets, never its lengths,
/// so the lengths need not stay one 32-bit integer a term. The window's
/// column is freed before its lengths are packed.
fn compress_window(column: ArrayRef) -> Result<FSSTArray> {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let fsst = {
        let table = fsst_train_compressor(&column, &mut ctx)?;
        fsst_compress(&column, &table, &mut ctx)?
    };
    drop(column);
    let packed = bit_packed(fsst.uncompressed_lengths(), &mut ctx)?.into_array();
    let window = FSST::try_new_with_symbol_table(
        fsst.dtype().clone(),
        fsst.symbol_table(),
        fsst.codes(),
        packed,
        &mut ctx,
    )?;
    mark_single_elements_sorted(&window.clone().into_array());
    Ok(window)
}

/// Mark every array of `window`'s tree that holds one element at most
/// sorted, strictly. Vortex's decode marks such an array so, whatever its
/// writer recorded; marked as built, a window spilled and read back is, stat
/// for stat, the window a resident dictionary holds, and both are written
/// as the same bytes.
fn mark_single_elements_sorted(window: &ArrayRef) {
    use vortex_array::stats::{Precision, Stat};

    for array in window.depth_first_traversal() {
        if array.len() <= 1 {
            for stat in [Stat::IsSorted, Stat::IsStrictSorted] {
                array.statistics().set(stat, Precision::Exact(true.into()));
            }
        }
    }
}

/// A window's term `lengths`, bit-packed at the width of the longest (one
/// bit at least), so that no length is a patch: one node, which a read that
/// rebuilds the window from the file decodes beside the codes it reads.
/// Encodings that find the lengths' runs, a constant or a dictionary pack
/// some windows smaller, but as a tree of nodes, each decoded by every such
/// read. The longest comes from the lengths' bounds, which stay cached on
/// them, so the packer's check that none is negative reads no length again.
fn bit_packed(lengths: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<BitPackedArray> {
    let longest = integer_bounds(lengths, ctx)?.map_or(0, |bounds| bounds.max);
    let width = (i128::BITS - longest.leading_zeros()).max(1);
    Ok(BitPackedData::encode(lengths, width as u8, ctx)?)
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
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub(crate) fn into_array(self) -> ArrayRef {
        self.into_column().into_array()
    }

    /// The terms gathered, as the string column they were copied into.
    fn into_column(self) -> VarBinViewArray {
        let mut builder = self.0;
        builder.finish_into_varbinview()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use vortex_array::arrays::PrimitiveArray;

    use super::*;
    use crate::store::array::{StrColReader, serialized_bytes};
    use crate::store::layouts::dictionary::order::cmp_terms;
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
        terms.sort_unstable_by(|a, b| cmp_terms(a, b));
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
        // Reported by length: a term may be megabytes.
        let lens: Vec<usize> = terms.iter().map(String::len).collect();
        assert_eq!(
            window.symbols(),
            alone.symbols(),
            "terms of lengths {lens:?}"
        );
        assert_eq!(
            window.symbol_lengths(),
            alone.symbol_lengths(),
            "terms of lengths {lens:?}"
        );
        assert_eq!(
            serialized_bytes(&window.codes().into_array()),
            serialized_bytes(&alone.codes().into_array()),
            "terms of lengths {lens:?}"
        );
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let lengths = (window.uncompressed_lengths().clone())
            .execute::<PrimitiveArray>(&mut ctx)
            .unwrap();
        let expected: Vec<i32> = terms.iter().map(|t| t.len() as i32).collect();
        assert_eq!(
            lengths.as_slice::<i32>(),
            expected.as_slice(),
            "terms of lengths {lens:?}"
        );
    }

    pub(crate) fn built<S: WindowSink>(terms: &[String], window: usize, sink: S) -> (S, Windows) {
        let mut builder = WindowBuilder::new(window, sink);
        for term in terms {
            builder.push(term).unwrap();
        }
        builder.finish().unwrap()
    }

    /// The builder records each window's first and last term as it cuts the
    /// windows: the last window's when it finishes, a lone term as both of
    /// its window's, and none for no term.
    #[test]
    fn each_windows_first_and_last_term_are_recorded() {
        let terms = sorted_terms(11);
        let bounds_of = |terms: &[String], edges: &[(usize, usize)]| {
            let want: Vec<(Box<str>, Box<str>)> = edges
                .iter()
                .map(|&(first, last)| (terms[first].as_str().into(), terms[last].as_str().into()))
                .collect();
            assert_eq!(built(terms, 4, ResidentWindows::new()).1.bounds, want);
        };
        bounds_of(&terms, &[(0, 3), (4, 7), (8, 10)]);
        bounds_of(&terms[..8], &[(0, 3), (4, 7)]);
        bounds_of(&terms[..5], &[(0, 3), (4, 4)]);
        bounds_of(&terms[..1], &[(0, 0)]);
        bounds_of(&[], &[]);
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
        terms.sort_unstable_by(|a, b| cmp_terms(a, b));
        let windows = built(&terms, 4, ResidentWindows::new()).0.into_arrays();
        assert_eq!(windows.len(), 2);
        for (window, slice) in windows.iter().zip(terms.chunks(4)) {
            assert_compressed_alone(window, slice);
        }
        assert_ne!(windows[0].symbols(), windows[1].symbols());
    }

    /// A window's term lengths, which no read uses, are bit-packed at the
    /// width of its longest term, one bit at least (the empty term alone):
    /// one node and no patches, whatever their pattern. Lengths in runs, of
    /// one length, or of one length but for a few, would pack smaller as run
    /// ends, a constant or sparse, but every read that rebuilds a window from
    /// the file decodes each node of it.
    #[test]
    fn a_window_bit_packs_its_lengths_at_its_longest_terms_width() {
        use vortex::encodings::fastlanes::{BitPacked, BitPackedArrayExt as _, BitWidthsView};
        let one_length: Vec<String> = (0..4_096).map(|i| format!("<urn:{i:08}>")).collect();
        let cases = [
            sorted_terms(4_096),
            one_length,
            terms_in_runs_of_one_length(),
            terms_with_rare_long_ones(),
            vec![String::new()],
        ];
        for terms in cases {
            let window = built(&terms, terms.len(), ResidentWindows::new())
                .0
                .into_arrays()
                .remove(0);
            let lengths = (window.uncompressed_lengths().clone())
                .try_downcast::<BitPacked>()
                .unwrap_or_else(|a| panic!("lengths packed as {}", a.encoding_id()));
            let longest = terms.iter().map(String::len).max().unwrap();
            let width = (usize::BITS - longest.leading_zeros()).max(1);
            assert!(
                matches!(lengths.bit_widths(), BitWidthsView::Global(w) if u32::from(w) == width),
                "longest term {longest} bytes"
            );
            assert!(lengths.patches().is_none());
            let mut ctx = VORTEX_SESSION.create_execution_ctx();
            let decoded = (lengths.into_array())
                .execute::<PrimitiveArray>(&mut ctx)
                .unwrap();
            let expected: Vec<i32> = terms.iter().map(|t| t.len() as i32).collect();
            assert_eq!(decoded.as_slice::<i32>(), expected.as_slice());
        }
    }

    /// Terms in twelve runs of uneven size, each run's terms of one length
    /// and the runs' lengths uneven too: lengths a run-end encoding would
    /// pack, as no arithmetic sequence.
    pub(crate) fn terms_in_runs_of_one_length() -> Vec<String> {
        const RUNS: [(usize, usize); 12] = [
            (3, 4),
            (9, 1),
            (5, 7),
            (12, 2),
            (7, 9),
            (4, 3),
            (10, 6),
            (6, 12),
            (8, 5),
            (11, 8),
            (5, 11),
            (9, 10),
        ];
        RUNS.iter()
            .zip(b'a'..)
            .flat_map(|(&(run, width), letter)| {
                let letter = char::from(letter);
                (0..run).map(move |j| format!("<http://x/{letter}{j:0>width$}>"))
            })
            .collect()
    }

    /// Terms of one length but every 997th, 40 bytes longer: lengths a sparse
    /// encoding would pack about that one length.
    pub(crate) fn terms_with_rare_long_ones() -> Vec<String> {
        (0..4_096)
            .map(|i| {
                let tail = if i % 997 == 0 {
                    "x".repeat(40)
                } else {
                    String::new()
                };
                format!("<http://x/{i:06}{tail}>")
            })
            .collect()
    }

    /// Windows of degenerate terms hold them as they compress alone, and
    /// decode back to them: the empty term (the default graph's) alone and
    /// beside a 1 MiB literal, one 3 MiB literal, and one-byte terms (the
    /// last window a single term).
    #[test]
    fn degenerate_windows_hold_their_terms() {
        let literal = |bytes: usize| format!("\"{}\"", "x".repeat(bytes - 2));
        let cases: [Vec<String>; 4] = [
            vec![String::new()],
            vec![String::new(), literal(1 << 20)],
            vec![literal(3 << 20)],
            (b'a'..=b'i').map(|b| char::from(b).to_string()).collect(),
        ];
        for terms in &cases {
            let windows = built(terms, 4, ResidentWindows::new()).0.into_arrays();
            assert_eq!(windows.len(), terms.len().div_ceil(4));
            for (array, slice) in windows.iter().zip(terms.chunks(4)) {
                assert_compressed_alone(array, slice);
                let decoded = (array.clone().into_array())
                    .execute::<VarBinViewArray>(&mut VORTEX_SESSION.create_execution_ctx())
                    .unwrap();
                let reader = StrColReader::new(&decoded);
                let back: Vec<&str> = (0..decoded.len()).map(|i| reader.str_at(i)).collect();
                let lens = |terms: &[&str]| terms.iter().map(|t| t.len()).collect::<Vec<_>>();
                let slice: Vec<&str> = slice.iter().map(String::as_str).collect();
                // Compared whole, reported by length: a term may be 3 MiB.
                assert!(
                    back == slice,
                    "{:?} decoded as {:?}",
                    lens(&slice),
                    lens(&back)
                );
            }
        }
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
        terms.sort_unstable_by(|a, b| cmp_terms(a, b));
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
