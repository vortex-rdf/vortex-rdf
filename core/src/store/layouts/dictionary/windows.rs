//! A dictionary's FSST windows, built from a stream of sorted terms (#224):
//! cut into windows of a fixed number of terms, each compressed with one
//! trained table as soon as it fills, and kept in memory
//! ([`ResidentWindows`], a [`TermDictionary`]'s chunks) or spilled to one
//! file ([`SpillWindows`](super::spilled::SpillWindows)) a
//! [`SpilledDictionary`](super::spilled::SpilledDictionary) reads back one
//! window at a time. Either way the windows, and so the written dictionary,
//! are the same bytes.
//!
//! [`TermDictionary`]: super::TermDictionary

use vortex_fsst::FSSTArray;

use super::sample::{TermColumn, TermCompressor};
use crate::error::Result;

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
/// shorter, and compresses each with `compressor` as it fills. A filling
/// window's terms are copied, each once as it arrives, into the column the
/// compressor reads ([`TermColumn`]); a dictionary of one window compresses
/// whole.
pub(crate) struct WindowBuilder<S> {
    compressor: TermCompressor,
    window: usize,
    sink: S,
    /// The filling window's terms.
    terms: TermColumn,
    lens: Vec<usize>,
    bracketed_iris: bool,
}

impl<S: WindowSink> WindowBuilder<S> {
    pub(crate) fn new(compressor: TermCompressor, window: usize, sink: S) -> Self {
        Self {
            compressor,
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
        let window = self.compressor.compress_column(terms)?;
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

#[cfg(test)]
pub(crate) mod tests {
    use vortex_array::arrays::VarBinViewArray;
    use vortex_array::{IntoArray, VortexSessionExecute};

    use super::*;
    use crate::session::VORTEX_SESSION;
    use crate::store::array::serialized_bytes;
    use crate::store::layouts::dictionary::sample::TermSample;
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

    /// The windows the whole column compressed in slices gives: what the
    /// dictionary was built as before the windows were streamed.
    fn sliced(terms: &[String], window: usize) -> Vec<Vec<u8>> {
        let compressor = TermSample::of(terms.iter().map(String::as_str))
            .train()
            .unwrap();
        let column = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str)).into_array();
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        if terms.len() <= window {
            return vec![serialized_bytes(
                &compressor.compress(&column, &mut ctx).unwrap().into_array(),
            )];
        }
        (0..terms.len())
            .step_by(window)
            .map(|at| {
                let piece = column
                    .slice(at..(at + window).min(terms.len()))
                    .unwrap()
                    .execute::<VarBinViewArray>(&mut ctx)
                    .unwrap()
                    .into_array();
                serialized_bytes(&compressor.compress(&piece, &mut ctx).unwrap().into_array())
            })
            .collect()
    }

    pub(crate) fn built<S: WindowSink>(terms: &[String], window: usize, sink: S) -> (S, Windows) {
        let compressor = TermSample::of(terms.iter().map(String::as_str))
            .train()
            .unwrap();
        let mut builder = WindowBuilder::new(compressor, window, sink);
        for term in terms {
            builder.push(term).unwrap();
        }
        builder.finish().unwrap()
    }

    #[test]
    fn streamed_windows_equal_the_column_compressed_in_slices() {
        for n in [1, 3, 4, 5, 17] {
            let terms = sorted_terms(n);
            let (windows, built) = built(&terms, 4, ResidentWindows::new());
            let streamed: Vec<Vec<u8>> = windows
                .into_arrays()
                .into_iter()
                .map(|w| serialized_bytes(&w.into_array()))
                .collect();
            assert_eq!(streamed, sliced(&terms, 4), "{n} terms");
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
    /// column and compressed whole, as the dictionary was built before its
    /// windows were streamed: a full window of 100-byte terms, 6.5 MB, is not
    /// held a second time while it fills.
    #[test]
    fn a_streamed_window_peaks_no_higher_than_its_column_compressed_whole() {
        let mut terms: Vec<String> = (0..DICT_CHUNK_ROWS)
            .map(|i| format!("\"{:0>98}\"", i.wrapping_mul(0x9e37_79b9)))
            .collect();
        terms.sort_unstable();
        let train = || {
            TermSample::of(terms.iter().map(String::as_str))
                .train()
                .unwrap()
        };
        let (whole_compressor, compressor) = (train(), train());
        let (_, whole) = peak_growth(|| {
            let column = VarBinViewArray::from_iter_str(&terms).into_array();
            whole_compressor
                .compress(&column, &mut VORTEX_SESSION.create_execution_ctx())
                .unwrap()
        });
        let (_, streamed) = peak_growth(|| {
            let mut builder =
                WindowBuilder::new(compressor, DICT_CHUNK_ROWS, ResidentWindows::new());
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
