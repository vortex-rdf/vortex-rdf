//! The index-entry runs of the out-of-core build: each requested family's
//! `(term ranks, row id)` entries, spilled sorted as the first merge numbers
//! the rows ([`EntrySpiller`]), the runs past the fan-in pre-merged
//! ([`EntrySpiller::finish`]), and merged back in global order
//! ([`EntryRuns::merger`]). An entry holds its ranks at the build's width,
//! in memory as in its records ([`EntryRank`]).

use std::path::{Path, PathBuf};

use super::{
    Rank, RankWidth, RecordReader, RecordWriter, RunMerger, RunRead, le_u32, le_u64, merge_pass,
    past_four_bytes, pre_merge,
};
use crate::error::{Result, VortexRdfError};
use crate::store::schema::RowId;

/// Bytes of an index run's header: its first row id, a `u64`.
pub(crate) const RUN_HEADER_BYTES: usize = 8;

/// Bytes of a row offset inside an index record.
const ROW_OFFSET_BYTES: usize = 4;
/// Bytes of a whole row id inside a pre-merged index record.
const ROW_ID_BYTES: usize = 8;

/// A rank as an index entry holds it, in memory and in its run's records:
/// a `u32` in a build whose ranks fit four bytes, a `u64` past that. The
/// build picks the type by its [`RankWidth`], so a family's buffer of a
/// build of up to 2^32 terms holds four-byte ranks: 16 bytes a reference
/// entry and 24 a copy entry, where `u64` ranks would take 24 and 40.
pub(crate) trait EntryRank: Copy + Ord + Default + Send + 'static {
    /// The width its records store it at.
    const WIDTH: RankWidth;

    /// `rank` held as this type: a rank past it is the `Serialization` error
    /// a four-byte record gives.
    fn narrow(rank: Rank) -> Result<Self>;

    /// The rank, as the rest of the build takes it.
    fn widen(self) -> Rank;

    /// Little-endian, into the first [`WIDTH`](Self::WIDTH) bytes of `out`.
    fn write(self, out: &mut [u8]);

    /// The rank at the start of `bytes`.
    fn read(bytes: &[u8]) -> Self;
}

impl EntryRank for u32 {
    const WIDTH: RankWidth = RankWidth::Four;

    #[inline]
    fn narrow(rank: Rank) -> Result<Self> {
        u32::try_from(rank).map_err(|_| past_four_bytes(rank))
    }

    #[inline]
    fn widen(self) -> Rank {
        Rank::from(self)
    }

    #[inline]
    fn write(self, out: &mut [u8]) {
        out[..4].copy_from_slice(&self.to_le_bytes());
    }

    #[inline]
    fn read(bytes: &[u8]) -> Self {
        le_u32(bytes)
    }
}

impl EntryRank for u64 {
    const WIDTH: RankWidth = RankWidth::Eight;

    #[inline]
    fn narrow(rank: Rank) -> Result<Self> {
        Ok(rank)
    }

    #[inline]
    fn widen(self) -> Rank {
        self
    }

    #[inline]
    fn write(self, out: &mut [u8]) {
        out[..8].copy_from_slice(&self.to_le_bytes());
    }

    #[inline]
    fn read(bytes: &[u8]) -> Self {
        le_u64(bytes)
    }
}

/// An index family's spilled entry: a key of term ranks, compared first,
/// and the primary row id.
pub(crate) trait IndexEntry: Copy + Ord {
    /// The rank its key holds, whose width its records store.
    type Rank: EntryRank;

    /// Ranks in the key.
    const RANKS: usize;

    /// Bytes of the key in a record.
    const KEY_BYTES: usize = Self::RANKS * <Self::Rank as EntryRank>::WIDTH.bytes();

    fn row_id(&self) -> RowId;

    /// The key's ranks, little-endian, into `out`
    /// ([`KEY_BYTES`](Self::KEY_BYTES) long).
    fn write_key(&self, out: &mut [u8]);

    /// The entry of `key` ([`KEY_BYTES`](Self::KEY_BYTES) long) at `row_id`.
    fn from_parts(key: &[u8], row_id: RowId) -> Self;
}

/// A reference-index entry: the value's rank, its row id, and the rank of
/// the graph of that row's quad (the column a Dictionary child holds beside
/// the row id), ranks held as `R`. Entries order by value, then row id: a
/// family's row ids are unique, so the graph never decides.
pub(crate) type RefEntry<R> = (R, RowId, R);

/// A copy-index entry: the quad's four ranks in the family's key order, held
/// as `R`, and its row id.
pub(crate) type CopyEntry<R> = ([R; 4], RowId);

impl<R: EntryRank> IndexEntry for RefEntry<R> {
    type Rank = R;
    const RANKS: usize = 2;

    fn row_id(&self) -> RowId {
        self.1
    }

    fn write_key(&self, out: &mut [u8]) {
        self.0.write(out);
        self.2.write(&mut out[R::WIDTH.bytes()..]);
    }

    fn from_parts(key: &[u8], row_id: RowId) -> Self {
        (R::read(key), row_id, R::read(&key[R::WIDTH.bytes()..]))
    }
}

impl<R: EntryRank> IndexEntry for CopyEntry<R> {
    type Rank = R;
    const RANKS: usize = 4;

    fn row_id(&self) -> RowId {
        self.1
    }

    fn write_key(&self, out: &mut [u8]) {
        for (rank, slot) in self.0.iter().zip(out.chunks_exact_mut(R::WIDTH.bytes())) {
            rank.write(slot);
        }
    }

    fn from_parts(key: &[u8], row_id: RowId) -> Self {
        let key = std::array::from_fn(|i| R::read(&key[i * R::WIDTH.bytes()..]));
        (key, row_id)
    }
}

/// External sort of one index family's entries: buffers up to `capacity`
/// entries and spills each full buffer sorted as `{name}_run_N.bin`, every
/// entry kept (their row ids differ), its ranks at the width `E` holds them
/// at; runs past the fan-in are pre-merged at [`finish`](Self::finish).
pub(crate) struct EntrySpiller<E: IndexEntry> {
    dir: PathBuf,
    name: &'static str,
    capacity: usize,
    buf: Vec<E>,
    run_paths: Vec<PathBuf>,
}

impl<E: IndexEntry> EntrySpiller<E> {
    /// Runs of up to `capacity` entries (at least one) under `dir`. A
    /// capacity past `u32::MAX` is refused: a run's row offsets would not
    /// fit its records.
    pub(crate) fn new(dir: &Path, name: &'static str, capacity: usize) -> Result<Self> {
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
            buf: Vec::with_capacity(capacity.min(4096)),
            run_paths: Vec::new(),
        })
    }

    #[inline]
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
        let key_bytes = E::KEY_BYTES;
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
            entry.write_key(&mut record[..key_bytes]);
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
            run_paths,
            ..
        } = self;
        let mut files: Vec<EntryRunFile> =
            run_paths.into_iter().map(EntryRunFile::Offsets).collect();
        let key_bytes = E::KEY_BYTES;
        let mut passes = 0;
        pre_merge(&mut files, fan_in, |inputs| {
            let out = dir.join(format!("{name}_merged_{passes}.bin"));
            passes += 1;
            let readers = inputs
                .iter()
                .map(EntryRunFile::open::<E>)
                .collect::<Result<_>>()?;
            let paths: Vec<&Path> = inputs.iter().map(EntryRunFile::path).collect();
            merge_pass(
                readers,
                &paths,
                &out,
                key_bytes + ROW_ID_BYTES,
                |entry, record| {
                    entry.write_key(&mut record[..key_bytes]);
                    record[key_bytes..].copy_from_slice(&entry.row_id().to_le_bytes());
                    Ok(())
                },
            )?;
            Ok(EntryRunFile::RowIds(out))
        })?;
        Ok(EntryRuns::Spilled(files))
    }
}

/// One index family's entries once spilled ([`EntrySpiller::finish`]),
/// before their merge is opened.
pub(crate) enum EntryRuns<E> {
    /// Nothing spilled: the entries, sorted.
    Memory(Vec<E>),
    /// At most the fan-in's runs on disk.
    Spilled(Vec<EntryRunFile>),
}

impl<E: IndexEntry> EntryRuns<E> {
    /// A merge of the runs, every entry in global order; it opens the run
    /// files.
    pub(crate) fn merger(self) -> Result<RunMerger<EntryRunReader<E>>> {
        match self {
            EntryRuns::Memory(entries) => RunMerger::new(vec![EntryRunReader(
                EntrySource::Memory(entries.into_iter()),
            )]),
            EntryRuns::Spilled(files) => RunMerger::new(
                files
                    .iter()
                    .map(EntryRunFile::open)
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

    /// The run read back as `E`s: an offsets run's header read first.
    fn open<E: IndexEntry>(&self) -> Result<EntryRunReader<E>> {
        let key_bytes = E::KEY_BYTES;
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
                    record: vec![0u8; key_bytes + ROW_OFFSET_BYTES],
                }
            }
            EntryRunFile::RowIds(path) => EntrySource::RowIds {
                reader: RecordReader::open(path)?,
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
        record: Vec<u8>,
    },
    /// A pre-merged run.
    RowIds {
        reader: RecordReader,
        record: Vec<u8>,
    },
}

impl<E: IndexEntry> RunRead for EntryRunReader<E> {
    type Item = E;

    #[inline]
    fn next(&mut self) -> Result<Option<E>> {
        match &mut self.0 {
            EntrySource::Memory(entries) => Ok(entries.next()),
            EntrySource::Offsets {
                reader,
                first,
                record,
            } => {
                if !reader.read(record, "entry")? {
                    return Ok(None);
                }
                let key_bytes = E::KEY_BYTES;
                let offset = le_u32(&record[key_bytes..]);
                let row_id = first.checked_add(RowId::from(offset)).ok_or_else(|| {
                    VortexRdfError::Deserialization(format!(
                        "spill record's row offset {offset} past row id {first} overflows"
                    ))
                })?;
                Ok(Some(E::from_parts(&record[..key_bytes], row_id)))
            }
            EntrySource::RowIds { reader, record } => {
                if !reader.read(record, "entry")? {
                    return Ok(None);
                }
                let key_bytes = E::KEY_BYTES;
                let row_id = le_u64(&record[key_bytes..]);
                Ok(Some(E::from_parts(&record[..key_bytes], row_id)))
            }
        }
    }
}
