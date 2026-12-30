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
use vortex_array::{ArrayContext, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_fsst::{FSST, FSSTArray};
use vortex_session::registry::ReadContext;

use super::bounds;
use super::order::TypeSectionMap;
use super::storage::{ChunkStarts, dict_child_chunk};
use super::term_dict::{CodeSpace, TermDictionary};
use super::windows::{ResidentWindows, WindowSink, Windows};
use crate::error::{Result, VortexRdfError};
use crate::io::container::{NativeComponentSource, NativeComponentWrite};
use crate::session::VORTEX_SESSION;
use crate::store::builders::spill::{spill_io_error, spill_open_error};
use crate::store::schema::TermCode;

/// One window in a [`SpillWindows`] file.
#[derive(Clone, Copy)]
struct SpilledWindow {
    offset: u64,
    bytes: usize,
    terms: usize,
}

/// The dtypes of a spilled dictionary: of its windows, and of the
/// `dictionary` child's chunks, each window wrapped as written.
struct SpilledDtypes {
    window: DType,
    child: DType,
}

/// Windows appended to one file, each in Vortex's own array serialization,
/// so it decodes back to the same array.
pub(crate) struct SpillWindows {
    path: PathBuf,
    /// The directory the file is in, for error messages.
    dir: PathBuf,
    file: BufWriter<File>,
    end: u64,
    /// The encodings the windows use, which their decode resolves.
    ctx: ArrayContext,
    windows: Vec<SpilledWindow>,
    dtypes: Option<SpilledDtypes>,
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
            dtypes: None,
        })
    }
}

impl WindowSink for SpillWindows {
    fn put(&mut self, window: FSSTArray) -> Result<()> {
        let terms = window.len();
        let window = window.into_array();
        if self.dtypes.is_none() {
            self.dtypes = Some(SpilledDtypes {
                window: window.dtype().clone(),
                child: dict_child_chunk(window.clone())?.dtype().clone(),
            });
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
        self.windows.push(SpilledWindow {
            offset: self.end,
            bytes,
            terms,
        });
        self.end += bytes as u64;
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
    dtypes: SpilledDtypes,
    starts: ChunkStarts,
    bracketed_iris: bool,
    /// The terms' sections, the first term at code 0.
    sections: TypeSectionMap,
    /// Each window's first and last term, as its builder recorded them.
    bounds: Vec<(Box<str>, Box<str>)>,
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
            dtypes,
            ..
        } = spill;
        file.into_inner()
            .map_err(|e| spill_io_error(&dir, "write", e.into_error()))?;
        let dtypes = dtypes.ok_or_else(|| {
            VortexRdfError::InvalidOperation("a spilled dictionary holds no window".into())
        })?;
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
            dtypes,
            code_space: CodeSpace::new(starts.len()),
            starts,
            bracketed_iris: built.bracketed_iris,
            sections: built.sections,
            bounds: built.bounds,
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

    /// Window `w`, read and decoded.
    fn window(&self, w: usize) -> Result<FSSTArray> {
        let SpilledWindow {
            offset,
            bytes,
            terms,
        } = self.windows[w];
        let dir = self.path.parent().unwrap_or(&self.path);
        let mut file = File::open(&self.path).map_err(|e| spill_open_error(dir, e))?;
        let mut buf = vec![0u8; bytes];
        file.seek(SeekFrom::Start(offset))
            .and_then(|_| file.read_exact(&mut buf))
            .map_err(|e| spill_io_error(dir, "read", e))?;
        let serialized = SerializedArray::try_from(ByteBuffer::from(buf))?;
        let array =
            serialized.decode(&self.dtypes.window, terms, &self.read_ctx, &VORTEX_SESSION)?;
        array.try_downcast::<FSST>().map_err(|other| {
            VortexRdfError::Deserialization(format!(
                "a spilled dictionary window decoded as {}, not FSST",
                other.encoding_id()
            ))
        })
    }

    /// This dictionary as the root's required `dictionary` component, as a
    /// [`TermDictionary`] of the same windows writes it, its source reading
    /// the windows back one at a time.
    pub(crate) fn to_write(self: &Arc<Self>) -> Result<NativeComponentWrite> {
        TermDictionary::write_component(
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
            windows.put(self.window(w)?)?;
        }
        let built = Windows {
            lens: self.windows.iter().map(|w| w.terms).collect(),
            bracketed_iris: self.bracketed_iris,
            sections: self.sections.clone(),
            bounds: self.bounds.clone(),
        };
        TermDictionary::from_windows(windows, built)
    }
}

/// A spilled dictionary's windows, wrapped as the `dictionary` child's
/// chunks, read back in order each time the writer opens it.
struct SpilledWindowsSource(Arc<SpilledDictionary>);

impl NativeComponentSource for SpilledWindowsSource {
    fn dtype(&self) -> &DType {
        &self.0.dtypes.child
    }

    fn open(&self) -> VortexResult<SendableArrayStream> {
        let dict = Arc::clone(&self.0);
        let chunks = futures::stream::iter(0..dict.windows.len()).map(move |w| {
            let chunk = dict
                .window(w)
                .and_then(|window| dict_child_chunk(window.into_array()));
            chunk.map_err(Into::into)
        });
        Ok(ArrayStreamExt::boxed(ArrayStreamAdapter::new(
            self.0.dtypes.child.clone(),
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

    #[test]
    fn a_spilled_dictionary_numbers_its_codes_from_the_code_base() {
        let _base = CodeBase::set(1 << 33);
        let (_, spilled) = both(&sorted_terms(11), 4);
        assert_eq!(spilled.code_at(3), (1 << 33) + 3);
    }
}
