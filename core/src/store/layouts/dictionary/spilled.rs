//! A dictionary whose FSST windows are spilled to disk (#224): what a build
//! of several batches hands the writer, which streams the windows back one
//! at a time instead of holding them ([`SpilledDictionary`]).

use std::any::Any;
use std::fs::File;
use std::io::{BufWriter, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::StreamExt as _;
use vortex_array::dtype::DType;
use vortex_array::serde::{SerializeOptions, SerializedArray};
use vortex_array::stream::{ArrayStreamAdapter, ArrayStreamExt, SendableArrayStream};
use vortex_array::{ArrayContext, ArrayRef, IntoArray, VortexSessionExecute as _};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_fsst::{FSST, FSSTArray};
use vortex_session::registry::ReadContext;

use super::bounds;
use super::order::{TypeSectionMap, ValueColumn};
use super::storage::ChunkStarts;
use super::term_dict::{CodeSpace, TermDictionary};
use super::values::{ColumnValues, DecimalShape, ValueCursor, ValueFields};
use super::windows::{ResidentWindows, WindowSink, Windows};
use crate::error::{Result, VortexRdfError};
use crate::io::container::{NativeComponentSource, NativeComponentWrite};
use crate::session::VORTEX_SESSION;
use crate::store::builders::spill::{spill_io_error, spill_open_error};
use crate::store::schema::TermCode;

/// One window in a [`SpillWindows`] file: its array, then the values of
/// its valued terms ([`ColumnValues::encode_into`]).
#[derive(Clone, Copy)]
struct SpilledWindow {
    offset: u64,
    /// The bytes of the window's array.
    bytes: usize,
    terms: usize,
    /// The number of values of each column, which follow the array.
    values: [usize; ValueColumn::ALL.len()],
}

/// Windows appended to one file, each in Vortex's own array serialization,
/// so it decodes back to the same array, and each followed by the values of
/// its valued terms.
pub(crate) struct SpillWindows {
    path: PathBuf,
    /// The directory the file is in, for error messages.
    dir: PathBuf,
    file: BufWriter<File>,
    end: u64,
    /// The encodings the windows use, which their decode resolves.
    ctx: ArrayContext,
    windows: Vec<SpilledWindow>,
    /// The dtype of the windows; `None` before the first.
    dtype: Option<DType>,
}

impl SpillWindows {
    /// Windows spilled to a new file at `path`.
    pub(crate) fn create(path: &Path) -> Result<Self> {
        let dir = path.parent().unwrap_or(path).to_path_buf();
        let file = File::create(path).map_err(|e| spill_io_error(&dir, "file creation", e))?;
        Ok(Self {
            path: path.to_path_buf(),
            dir,
            file: BufWriter::new(file),
            end: 0,
            ctx: ArrayContext::empty(),
            windows: Vec::new(),
            dtype: None,
        })
    }
}

impl WindowSink for SpillWindows {
    fn put(&mut self, window: FSSTArray, values: ColumnValues) -> Result<()> {
        let terms = window.len();
        let window = window.into_array();
        if self.dtype.is_none() {
            self.dtype = Some(window.dtype().clone());
        }
        let options = SerializeOptions {
            offset: 0,
            include_padding: true,
        };
        let mut bytes = 0;
        for buffer in window.serialize(&self.ctx, &VORTEX_SESSION, &options)? {
            self.file
                .write_all(buffer.as_slice())
                .map_err(|e| spill_io_error(&self.dir, "write", e))?;
            bytes += buffer.len();
        }
        let mut encoded = Vec::new();
        values.encode_into(&mut encoded);
        self.file
            .write_all(&encoded)
            .map_err(|e| spill_io_error(&self.dir, "write", e))?;
        self.windows.push(SpilledWindow {
            offset: self.end,
            bytes,
            terms,
            values: values.counts(),
        });
        self.end += (bytes + encoded.len()) as u64;
        Ok(())
    }
}

/// A dictionary whose windows are on disk ([`SpillWindows`]): what a build
/// of several batches hands the writer, which streams the windows back one
/// at a time instead of holding them. It writes the same `dictionary` child
/// a [`TermDictionary`] of the same windows writes, and reads back into one
/// ([`to_resident`](Self::to_resident)).
pub(crate) struct SpilledDictionary {
    path: PathBuf,
    windows: Vec<SpilledWindow>,
    read_ctx: ReadContext,
    /// The dtype of the windows.
    window: DType,
    /// The value columns of the `dictionary` child, and the dtype of its
    /// chunks: each window's terms with its values beside them.
    fields: ValueFields,
    child: DType,
    starts: ChunkStarts,
    bracketed_iris: bool,
    /// The terms' sections, the first term at code 0.
    sections: TypeSectionMap,
    /// Each window's first and last term, as its builder recorded them.
    bounds: Vec<(Box<str>, Box<str>)>,
    /// The precision and scale of the decimal column.
    decimal: Option<DecimalShape>,
    code_space: CodeSpace,
    /// What keeps the file: the build's spill directory guard.
    _keep: Arc<dyn Any + Send + Sync>,
}

impl SpilledDictionary {
    /// The dictionary of the windows `spill` holds, `built` describing them,
    /// its file kept as long as `keep` is. At least one window: a build of
    /// several batches has terms.
    pub(crate) fn from_spill(
        spill: SpillWindows,
        built: Windows,
        keep: Arc<dyn Any + Send + Sync>,
    ) -> Result<Self> {
        let SpillWindows {
            path,
            dir,
            file,
            ctx,
            windows,
            dtype,
            ..
        } = spill;
        file.into_inner()
            .map_err(|e| spill_io_error(&dir, "write", e.into_error()))?;
        let window = dtype.ok_or_else(|| {
            VortexRdfError::InvalidOperation("a spilled dictionary holds no window".into())
        })?;
        let fields = ValueFields::of(&built.sections, built.decimal)?;
        debug_assert!(
            windows
                .iter()
                .map(|w| w.terms)
                .eq(built.lens.iter().copied()),
            "the windows are the ones the builder cut"
        );
        let starts = ChunkStarts::new(built.lens);
        Ok(Self {
            path,
            windows,
            read_ctx: ReadContext::new(ctx.to_ids()),
            window,
            child: fields.child_dtype(),
            fields,
            code_space: CodeSpace::new(starts.len()),
            starts,
            bracketed_iris: built.bracketed_iris,
            sections: built.sections,
            bounds: built.bounds,
            decimal: built.decimal,
            _keep: keep,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.starts.len()
    }

    /// The code of the term at `rank`.
    pub(crate) fn code_at(&self, rank: usize) -> TermCode {
        self.code_space.code_at(rank)
    }

    /// The `bytes` bytes of the spill file from `offset`.
    fn read(&self, offset: u64, bytes: usize) -> Result<Vec<u8>> {
        let dir = self.path.parent().unwrap_or(&self.path);
        let mut file = File::open(&self.path).map_err(|e| spill_open_error(dir, e))?;
        let mut buf = vec![0u8; bytes];
        file.seek(SeekFrom::Start(offset))
            .and_then(|_| file.read_exact(&mut buf))
            .map_err(|e| spill_io_error(dir, "read", e))?;
        Ok(buf)
    }

    /// Window `w`, read and decoded.
    fn window(&self, w: usize) -> Result<FSSTArray> {
        let SpilledWindow {
            offset,
            bytes,
            terms,
            ..
        } = self.windows[w];
        let buf = self.read(offset, bytes)?;
        let serialized = SerializedArray::try_from(ByteBuffer::from(buf))?;
        let array = serialized.decode(&self.window, terms, &self.read_ctx, &VORTEX_SESSION)?;
        array.try_downcast::<FSST>().map_err(|other| {
            VortexRdfError::Deserialization(format!(
                "a spilled dictionary window decoded as {}, not FSST",
                other.encoding_id()
            ))
        })
    }

    /// The values of window `w`'s valued terms, read back.
    pub(crate) fn window_values(&self, w: usize) -> Result<ColumnValues> {
        let SpilledWindow {
            offset,
            bytes,
            values,
            ..
        } = self.windows[w];
        let encoded = self.read(offset + bytes as u64, ColumnValues::encoded_len(values))?;
        ColumnValues::decode(values, &encoded).ok_or_else(|| {
            VortexRdfError::Deserialization(format!(
                "a spilled dictionary window's values read back as {} bytes",
                encoded.len()
            ))
        })
    }

    /// This dictionary as the root's required `dictionary` component, as a
    /// [`TermDictionary`] of the same windows writes it, its source reading
    /// the windows back one at a time.
    pub(crate) fn to_write(self: &Arc<Self>) -> Result<NativeComponentWrite> {
        TermDictionary::write_component(
            &self.fields,
            &self.sections,
            self.bracketed_iris,
            Arc::new(SpilledWindowsSource(Arc::clone(self))),
        )
    }

    /// This dictionary's window bounds as the root's optional
    /// `dictionary:windows` component, as a [`TermDictionary`] of the same
    /// windows writes them.
    pub(crate) fn to_bounds_write(&self) -> Result<NativeComponentWrite> {
        bounds::to_write(self.bounds.iter().map(|(first, last)| (&**first, &**last)))
    }

    /// The resident dictionary of the same windows.
    pub(crate) fn to_resident(&self) -> Result<TermDictionary> {
        let mut windows = ResidentWindows::new();
        for w in 0..self.windows.len() {
            windows.put(self.window(w)?, self.window_values(w)?)?;
        }
        let built = Windows {
            lens: self.windows.iter().map(|w| w.terms).collect(),
            bracketed_iris: self.bracketed_iris,
            sections: self.sections.clone(),
            bounds: self.bounds.clone(),
            decimal: self.decimal,
        };
        TermDictionary::from_windows(windows, built)
    }
}

/// A spilled dictionary's windows as the `dictionary` child's chunks, each
/// with the values of its valued terms beside its terms, read back in order
/// each time the writer opens it.
struct SpilledWindowsSource(Arc<SpilledDictionary>);

impl SpilledDictionary {
    /// Window `w` as a chunk of the `dictionary` child, as a
    /// [`TermDictionary`] of the same windows hands it over.
    fn child_chunk(&self, w: usize) -> Result<ArrayRef> {
        let ranks = self.starts.span(w);
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        self.fields.chunk(
            self.window(w)?.into_array(),
            &self.sections,
            ranks.start as TermCode..ranks.end as TermCode,
            &self.window_values(w)?,
            &mut ValueCursor::default(),
            &mut ctx,
        )
    }
}

impl NativeComponentSource for SpilledWindowsSource {
    fn dtype(&self) -> &DType {
        &self.0.child
    }

    fn open(&self) -> VortexResult<SendableArrayStream> {
        let dict = Arc::clone(&self.0);
        let chunks = futures::stream::iter(0..dict.windows.len())
            .map(move |w| dict.child_chunk(w).map_err(Into::into));
        Ok(ArrayStreamExt::boxed(ArrayStreamAdapter::new(
            self.0.child.clone(),
            chunks,
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::TryStreamExt as _;
    use vortex_array::arrays::VarBinViewArray;
    use vortex_array::{ArrayRef, VortexSessionExecute};

    use super::*;
    use crate::store::array::{StrColReader, serialized_bytes};
    use crate::store::layouts::dictionary::windows::tests::{
        built, sorted_terms, terms_in_runs_of_one_length, terms_with_rare_long_ones,
    };
    use crate::store::test_hooks::CodeBase;

    /// `terms` built into a resident dictionary and a spilled one, windows
    /// of `window` terms, the spilled one's file kept by `dir`.
    fn both(terms: &[String], window: usize) -> (TermDictionary, Arc<SpilledDictionary>) {
        let (resident, built_resident) = built(terms, window, ResidentWindows::new());
        let dir = tempfile::tempdir().unwrap();
        let sink = SpillWindows::create(&dir.path().join("dict_windows.bin")).unwrap();
        let (spilled, built_spilled) = built(terms, window, sink);
        let keep: Arc<dyn std::any::Any + Send + Sync> = Arc::new(dir);
        (
            TermDictionary::from_windows(resident, built_resident).unwrap(),
            Arc::new(SpilledDictionary::from_spill(spilled, built_spilled, keep).unwrap()),
        )
    }

    async fn chunks_of(write: &crate::io::container::NativeComponentWrite) -> Vec<Vec<u8>> {
        let chunks: Vec<ArrayRef> = write.source.open().unwrap().try_collect().await.unwrap();
        chunks.iter().map(serialized_bytes).collect()
    }

    #[tokio::test]
    async fn a_spilled_dictionary_writes_what_the_resident_one_writes() {
        let terms = sorted_terms(11);
        let (resident, spilled) = both(&terms, 4);
        let (from_resident, from_spilled) =
            (resident.to_write().unwrap(), spilled.to_write().unwrap());
        assert_eq!(from_spilled.descriptor, from_resident.descriptor);
        assert_eq!(from_spilled.source.dtype(), from_resident.source.dtype());
        let chunks = chunks_of(&from_spilled).await;
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks, chunks_of(&from_resident).await);
        // Twice: the writer may open a source again.
        assert_eq!(chunks_of(&from_spilled).await, chunks);
    }

    /// A last window of one term too: Vortex's decode marks an array of one
    /// element sorted, so the window as built says so already, and the one
    /// read back from the spill file is the one a resident dictionary
    /// holds.
    #[tokio::test]
    async fn a_spilled_window_of_one_term_writes_what_a_held_one_writes() {
        let terms = sorted_terms(9);
        let (resident, spilled) = both(&terms, 4);
        let (from_resident, from_spilled) =
            (resident.to_write().unwrap(), spilled.to_write().unwrap());
        let chunks = chunks_of(&from_spilled).await;
        assert_eq!(chunks.len(), 3);
        assert!(chunks == chunks_of(&from_resident).await, "other chunks");
    }

    /// With valued terms too: a spilled dictionary reads each window's
    /// values back beside its terms, and writes the descriptor and the
    /// chunks the resident one writes, a field per column and its pieces.
    #[tokio::test]
    async fn a_spilled_dictionary_writes_the_value_columns_the_resident_one_writes() {
        use crate::store::layouts::dictionary::order::testing::{
            generated_terms, in_order, mixed_terms,
        };

        for (terms, window) in [
            (in_order(mixed_terms()), 7),
            (in_order(generated_terms(3_000, 3)), 64),
            (in_order(generated_terms(3_000, 3)), 3_000),
        ] {
            let (resident, spilled) = both(&terms, window);
            let (from_resident, from_spilled) =
                (resident.to_write().unwrap(), spilled.to_write().unwrap());
            assert!(from_resident.descriptor.rules.len() > 3, "value columns");
            assert_eq!(from_spilled.descriptor, from_resident.descriptor);
            assert_eq!(from_spilled.source.dtype(), from_resident.source.dtype());
            let chunks = chunks_of(&from_spilled).await;
            assert_eq!(chunks.len(), terms.len().div_ceil(window));
            assert!(chunks == chunks_of(&from_resident).await, "other chunks");
        }
    }

    /// A spilled dictionary writes the window bounds the resident one
    /// writes: each window's first and last term.
    #[tokio::test]
    async fn a_spilled_dictionary_writes_the_window_bounds_the_resident_one_writes() {
        use crate::store::layouts::dictionary::bounds::testing::rows_of;

        let terms = sorted_terms(11);
        let (resident, spilled) = both(&terms, 4);
        let (from_resident, from_spilled) = (
            resident.to_bounds_write().unwrap(),
            spilled.to_bounds_write().unwrap(),
        );
        assert_eq!(from_spilled.descriptor, from_resident.descriptor);
        let rows = rows_of(&from_spilled).await;
        let want: Vec<(String, String)> = [(0, 3), (4, 7), (8, 10)]
            .map(|(first, last)| (terms[first].clone(), terms[last].clone()))
            .into();
        assert_eq!(rows, want);
        assert_eq!(rows_of(&from_resident).await, want);
        assert_eq!(
            chunks_of(&from_spilled).await,
            chunks_of(&from_resident).await
        );
    }

    /// Whatever its terms' lengths, in runs, of one length or of one length
    /// but for a few, a spilled window writes what a held one writes.
    #[tokio::test]
    async fn a_spilled_window_writes_what_a_held_one_writes_whatever_its_lengths() {
        let one_length = (0..4_096).map(|i| format!("<urn:{i:08}>")).collect();
        for terms in [
            terms_in_runs_of_one_length(),
            one_length,
            terms_with_rare_long_ones(),
        ] {
            let (resident, spilled) = both(&terms, terms.len());
            let (from_resident, from_spilled) =
                (resident.to_write().unwrap(), spilled.to_write().unwrap());
            assert_eq!(
                chunks_of(&from_spilled).await,
                chunks_of(&from_resident).await
            );
        }
    }

    #[test]
    fn a_spilled_dictionary_reads_back_as_the_resident_one() {
        let terms = sorted_terms(11);
        let (resident, spilled) = both(&terms, 4);
        let back = spilled.to_resident().unwrap();
        assert_eq!(back.len(), resident.len());
        assert_eq!(spilled.len(), resident.len());
        assert_eq!(back.bracketed_iris(), resident.bracketed_iris());
        let windows = |d: &TermDictionary| -> Vec<usize> {
            d.term_chunks().iter().map(|chunk| chunk.len()).collect()
        };
        assert_eq!(windows(&back), windows(&resident));
        for (rank, term) in terms.iter().enumerate() {
            let code = resident.code_at(rank);
            assert_eq!(spilled.code_at(rank), code);
            assert_eq!(back.decode(code).as_deref(), Some(term.as_str()));
        }
        let chunks: Vec<ArrayRef> = back.term_chunks();
        let reader_terms: Vec<String> = chunks
            .iter()
            .flat_map(|c| {
                let c = c
                    .clone()
                    .execute::<VarBinViewArray>(&mut VORTEX_SESSION.create_execution_ctx())
                    .unwrap();
                (0..c.len())
                    .map(|i| StrColReader::new(&c).str_at(i).to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(reader_terms, terms);
    }

    /// Each window is spilled with the values of its valued terms, of every
    /// column, and reads them back as its builder handed them over.
    #[test]
    fn a_spilled_window_reads_back_the_values_of_its_valued_terms() {
        use crate::store::layouts::dictionary::order::testing::{
            generated_terms, in_order, mixed_terms,
        };
        use crate::store::layouts::dictionary::values::ColumnValues;
        use crate::store::layouts::dictionary::values::tests::values_of;

        for terms in [mixed_terms(), generated_terms(3_000, 3)] {
            let terms = in_order(terms);
            let (_, spilled) = both(&terms, 64);
            let mut all = ColumnValues::default();
            for (w, slice) in terms.chunks(64).enumerate() {
                let values = spilled.window_values(w).unwrap();
                assert_eq!(values, values_of(slice), "window {w}");
                all.append(values);
            }
            assert_eq!(all, values_of(&terms));
        }
    }

    #[test]
    fn a_spilled_dictionary_numbers_its_codes_from_the_code_base() {
        let _base = CodeBase::set(1 << 33);
        let (_, spilled) = both(&sorted_terms(11), 4);
        assert_eq!(spilled.code_at(3), (1 << 33) + 3);
    }
}
