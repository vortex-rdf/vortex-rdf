//! The index-entry runs of the out-of-core build: each requested family's
//! `(term ranks, row id)` entries, spilled sorted as the first merge numbers
//! the rows ([`EntrySpiller`]), the runs past the fan-in pre-merged
//! ([`EntrySpiller::finish`]), and merged back in global order
//! ([`EntryRuns::merger`]).

use std::path::{Path, PathBuf};

use super::{
    Rank, RankWidth, RecordReader, RecordWriter, RunMerger, RunRead, le_u32, le_u64, merge_pass,
    pre_merge, read_ranks, write_ranks,
};
use crate::error::{Result, VortexRdfError};
use crate::store::schema::RowId;

/// Bytes of an index run's header: its first row id, a `u64`.
pub(crate) const RUN_HEADER_BYTES: usize = 8;

/// Bytes of a row offset inside an index record.
const ROW_OFFSET_BYTES: usize = 4;
/// Bytes of a whole row id inside a pre-merged index record.
const ROW_ID_BYTES: usize = 8;

/// An index family's spilled entry: a key of term ranks, compared first,
/// and the primary row id.
pub(crate) trait IndexEntry: Copy + Ord {
    /// Ranks in the key.
    const RANKS: usize;

    fn row_id(&self) -> RowId;

    /// The key's ranks at `width`, little-endian, into `out`
    /// ([`key_bytes`](Self::key_bytes) long).
    fn write_key(&self, width: RankWidth, out: &mut [u8]) -> Result<()>;

    /// The entry of `key` (ranks at `width`, [`key_bytes`](Self::key_bytes)
    /// long) at `row_id`.
    fn from_parts(key: &[u8], width: RankWidth, row_id: RowId) -> Self;

    /// Bytes of the key in a record at `width`.
    fn key_bytes(width: RankWidth) -> usize {
        Self::RANKS * width.bytes()
    }
}

/// A reference-index entry: the value's rank, its row id, and the rank of
/// the graph of that row's quad (the column a Dictionary child holds beside
/// the row id). Entries order by value, then row id: a family's row ids are
/// unique, so the graph never decides.
pub(crate) type RefEntry = (Rank, RowId, Rank);

/// A copy-index entry: the quad's four ranks in the family's key order and
/// its row id.
pub(crate) type CopyEntry = ([Rank; 4], RowId);

impl IndexEntry for RefEntry {
    const RANKS: usize = 2;

    fn row_id(&self) -> RowId {
        self.1
    }

    fn write_key(&self, width: RankWidth, out: &mut [u8]) -> Result<()> {
        write_ranks(&[self.0, self.2], width, out)
    }

    fn from_parts(key: &[u8], width: RankWidth, row_id: RowId) -> Self {
        let [value, graph] = read_ranks(key, width);
        (value, row_id, graph)
    }
}

impl IndexEntry for CopyEntry {
    const RANKS: usize = 4;

    fn row_id(&self) -> RowId {
        self.1
    }

    fn write_key(&self, width: RankWidth, out: &mut [u8]) -> Result<()> {
        write_ranks(&self.0, width, out)
    }

    fn from_parts(key: &[u8], width: RankWidth, row_id: RowId) -> Self {
        (read_ranks(key, width), row_id)
    }
}

/// External sort of one index family's entries: buffers up to `capacity`
/// entries and spills each full buffer sorted as `{name}_run_N.bin`, every
/// entry kept (their row ids differ), its ranks at the build's width; runs
/// past the fan-in are pre-merged at [`finish`](Self::finish).
pub(crate) struct EntrySpiller<E: IndexEntry> {
    dir: PathBuf,
    name: &'static str,
    capacity: usize,
    width: RankWidth,
    buf: Vec<E>,
    run_paths: Vec<PathBuf>,
}

impl<E: IndexEntry> EntrySpiller<E> {
    /// Runs of up to `capacity` entries (at least one) under `dir`, ranks
    /// spilled at `width`. A capacity past `u32::MAX` is refused: a run's
    /// row offsets would not fit its records.
    pub(crate) fn new(
        dir: &Path,
        name: &'static str,
        capacity: usize,
        width: RankWidth,
    ) -> Result<Self> {
        if capacity > u32::MAX as usize {
            return Err(VortexRdfError::InvalidInput(format!(
                "an index spill run of {capacity} entries is past the {} a row offset reaches",
                u32::MAX
            )));
        }
        let capacity = capacity.max(1);
        Ok(Self {
            dir: dir.to_path_buf(),
            name,
            capacity,
            width,
            buf: Vec::with_capacity(capacity.min(4096)),
            run_paths: Vec::new(),
        })
    }

    pub(crate) fn push(&mut self, entry: E) -> Result<()> {
        if self.buf.len() == self.capacity {
            self.flush_run()?;
        }
        self.buf.push(entry);
        Ok(())
    }

    fn flush_run(&mut self) -> Result<()> {
        self.buf.sort_unstable();
        let first = self.buf.iter().map(IndexEntry::row_id).min().unwrap_or(0);
        let path = self
            .dir
            .join(format!("{}_run_{}.bin", self.name, self.run_paths.len()));
        let mut writer = RecordWriter::create(&path)?;
        writer.write(&first.to_le_bytes())?;
        let key_bytes = E::key_bytes(self.width);
        let mut record = vec![0u8; key_bytes + ROW_OFFSET_BYTES];
        for entry in &self.buf {
            let offset = u32::try_from(entry.row_id() - first).map_err(|_| {
                VortexRdfError::Serialization(format!(
                    "index spill run {} of {} spans row ids from {first} to {}, past a u32 offset",
                    self.run_paths.len(),
                    self.name,
                    entry.row_id()
                ))
            })?;
            entry.write_key(self.width, &mut record[..key_bytes])?;
            record[key_bytes..].copy_from_slice(&offset.to_le_bytes());
            writer.write(&record)?;
        }
        writer.finish()?;
        log::debug!(
            "[EntrySpiller] Wrote sorted run {} of {} ({} entries)",
            self.run_paths.len(),
            self.name,
            self.buf.len()
        );
        self.run_paths.push(path);
        self.buf.clear();
        Ok(())
    }

    /// The family's entries: when nothing spilled, the buffer sorted, the
    /// single in-memory run; else every run, the last buffer spilled too,
    /// those past `fan_in` pre-merged ([`pre_merge`]) into runs of whole row
    /// ids (`{name}_merged_N.bin`) until `fan_in` remain.
    pub(crate) fn finish(mut self, fan_in: usize) -> Result<EntryRuns<E>> {
        if self.run_paths.is_empty() {
            self.buf.sort_unstable();
            return Ok(EntryRuns::Memory(self.buf));
        }
        if !self.buf.is_empty() {
            self.flush_run()?;
        }
        let Self {
            dir,
            name,
            width,
            run_paths,
            ..
        } = self;
        let mut files: Vec<EntryRunFile> =
            run_paths.into_iter().map(EntryRunFile::Offsets).collect();
        let key_bytes = E::key_bytes(width);
        let mut passes = 0;
        pre_merge(&mut files, fan_in, |inputs| {
            let out = dir.join(format!("{name}_merged_{passes}.bin"));
            passes += 1;
            let readers = inputs
                .iter()
                .map(|file| file.open::<E>(width))
                .collect::<Result<_>>()?;
            let paths: Vec<&Path> = inputs.iter().map(EntryRunFile::path).collect();
            merge_pass(
                readers,
                &paths,
                &out,
                key_bytes + ROW_ID_BYTES,
                |entry, record| {
                    entry.write_key(width, &mut record[..key_bytes])?;
                    record[key_bytes..].copy_from_slice(&entry.row_id().to_le_bytes());
                    Ok(())
                },
            )?;
            Ok(EntryRunFile::RowIds(out))
        })?;
        Ok(EntryRuns::Spilled { files, width })
    }
}

/// One index family's entries once spilled ([`EntrySpiller::finish`]),
/// before their merge is opened.
pub(crate) enum EntryRuns<E> {
    /// Nothing spilled: the entries, sorted.
    Memory(Vec<E>),
    /// At most the fan-in's runs on disk, ranks at `width`.
    Spilled {
        files: Vec<EntryRunFile>,
        width: RankWidth,
    },
}

impl<E: IndexEntry> EntryRuns<E> {
    /// A merge of the runs, every entry in global order; it opens the run
    /// files.
    pub(crate) fn merger(self) -> Result<RunMerger<EntryRunReader<E>>> {
        match self {
            EntryRuns::Memory(entries) => RunMerger::new(vec![EntryRunReader(
                EntrySource::Memory(entries.into_iter()),
            )]),
            EntryRuns::Spilled { files, width } => RunMerger::new(
                files
                    .iter()
                    .map(|file| file.open(width))
                    .collect::<Result<_>>()?,
            ),
        }
    }
}

/// One index run on disk: as an [`EntrySpiller`] wrote it, a header of its
/// first row id and each record's row id an offset from it; or as a
/// pre-merge pass wrote it, no header and each record's row id whole.
pub(crate) enum EntryRunFile {
    Offsets(PathBuf),
    RowIds(PathBuf),
}

impl EntryRunFile {
    fn path(&self) -> &Path {
        match self {
            EntryRunFile::Offsets(path) | EntryRunFile::RowIds(path) => path,
        }
    }

    /// The run read back, ranks at `width`: an offsets run's header read
    /// first.
    fn open<E: IndexEntry>(&self, width: RankWidth) -> Result<EntryRunReader<E>> {
        let key_bytes = E::key_bytes(width);
        Ok(EntryRunReader(match self {
            EntryRunFile::Offsets(path) => {
                let mut reader = RecordReader::open(path)?;
                let mut header = [0u8; RUN_HEADER_BYTES];
                if !reader.read(&mut header, "header")? {
                    return Err(VortexRdfError::Deserialization(
                        "Unexpected EOF while reading spill record header".to_owned(),
                    ));
                }
                EntrySource::Offsets {
                    reader,
                    first: RowId::from_le_bytes(header),
                    width,
                    record: vec![0u8; key_bytes + ROW_OFFSET_BYTES],
                }
            }
            EntryRunFile::RowIds(path) => EntrySource::RowIds {
                reader: RecordReader::open(path)?,
                width,
                record: vec![0u8; key_bytes + ROW_ID_BYTES],
            },
        }))
    }
}

/// One index run read back.
pub(crate) struct EntryRunReader<E>(EntrySource<E>);

enum EntrySource<E> {
    Memory(std::vec::IntoIter<E>),
    /// A run an [`EntrySpiller`] wrote.
    Offsets {
        reader: RecordReader,
        /// The run's first row id, which its records' offsets count from.
        first: RowId,
        width: RankWidth,
        record: Vec<u8>,
    },
    /// A pre-merged run.
    RowIds {
        reader: RecordReader,
        width: RankWidth,
        record: Vec<u8>,
    },
}

impl<E: IndexEntry> RunRead for EntryRunReader<E> {
    type Item = E;

    fn next(&mut self) -> Result<Option<E>> {
        match &mut self.0 {
            EntrySource::Memory(entries) => Ok(entries.next()),
            EntrySource::Offsets {
                reader,
                first,
                width,
                record,
            } => {
                if !reader.read(record, "entry")? {
                    return Ok(None);
                }
                let key_bytes = E::key_bytes(*width);
                let offset = le_u32(&record[key_bytes..]);
                let row_id = first.checked_add(RowId::from(offset)).ok_or_else(|| {
                    VortexRdfError::Deserialization(format!(
                        "spill record's row offset {offset} past row id {first} overflows"
                    ))
                })?;
                Ok(Some(E::from_parts(&record[..key_bytes], *width, row_id)))
            }
            EntrySource::RowIds {
                reader,
                width,
                record,
            } => {
                if !reader.read(record, "entry")? {
                    return Ok(None);
                }
                let key_bytes = E::key_bytes(*width);
                let row_id = le_u64(&record[key_bytes..]);
                Ok(Some(E::from_parts(&record[..key_bytes], *width, row_id)))
            }
        }
    }
}
