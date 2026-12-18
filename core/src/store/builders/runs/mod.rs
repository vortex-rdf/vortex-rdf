//! Fixed-width spill runs of the out-of-core build — quads as four
//! provisional term ids, index-family entries as term ranks beside a row
//! offset — and the K-way merge that streams sorted runs back in global
//! order. Every record is little-endian, one width per kind of run, so a
//! run's size is its record count times that width (plus the header). A
//! rank takes the build's [`RankWidth`], W bytes: four while every rank
//! fits a `u32`, eight past that:
//!
//! | Run | Header | Record |
//! |---|---|---|
//! | `quads_run_N.bin` | none | `[u32; 4]` ids: 16 bytes |
//! | `quads_merged_N.bin` | none | four ranks, W bytes each: 16 bytes (W = 4) or 32 (W = 8) |
//! | `idx_o_run_N.bin`, `idx_p_run_N.bin` | the run's first row id, `u64` | value rank and graph rank, W bytes each, row offset `u32`: 12 bytes (W = 4) or 20 (W = 8) |
//! | `idx_posg_run_N.bin`, `idx_ospg_run_N.bin` | the run's first row id, `u64` | four ranks in key order, W bytes each, row offset `u32`: 20 bytes (W = 4) or 36 (W = 8) |
//! | `idx_…_merged_N.bin` | none | the family's ranks as in its runs, then the row id, `u64`: 16 or 24 bytes (W = 4), 24 or 40 (W = 8) |
//!
//! A merge reads at most the build's fan-in of runs at once
//! ([`DEFAULT_FAN_IN`](super::DEFAULT_FAN_IN)). A build that spills more
//! pre-merges its oldest runs ([`pre_merge`]) until that many remain, quad
//! runs into `quads_merged_N.bin` and a family's runs into
//! `idx_…_merged_N.bin`, deleting each pass's inputs once it ends; a merged
//! entry run holds whole row ids, as it may span more rows than a `u32`
//! offset reaches.
//!
//! A build that spills nothing keeps its one run in memory, unsorted, and
//! sorts it once the build's terms are ranked, as rank tuples: integers
//! that order the quads as their terms do ([`SpilledQuads::ranked`]). A
//! spilled run is sorted in its terms' order before it is written (term by
//! term through [`TermInterner::cmp_terms`], or as ranks among its own
//! terms where they repeat) and read back through `rank_of`, each id mapped
//! to its term's rank in byte order. A rank keeps its term's order, so a
//! run read back is sorted by rank tuple, the order the merge compares. An
//! index run is sorted by key, then row id; its row ids are offsets from the
//! run's first, which a `u32` holds because a run holds at most `u32::MAX`
//! entries numbered consecutively (one per quad, in row order). The runs'
//! tests are in `tests.rs`.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::interner::TermInterner;
use super::spill::{spill_io_error, spill_open_error};
use crate::error::{Result, VortexRdfError};
use crate::observe::observe;
use crate::store::schema::RowId;

/// Bytes of a quad record: four `u32` term ids.
pub(crate) const QUAD_RECORD_BYTES: usize = 16;
/// Bytes of an index run's header: its first row id, a `u64`.
pub(crate) const RUN_HEADER_BYTES: usize = 8;

/// Bytes of a row offset inside an index record.
const ROW_OFFSET_BYTES: usize = 4;
/// Bytes of a whole row id inside a pre-merged index record.
const ROW_ID_BYTES: usize = 8;

/// A term's rank: its position among the build's distinct terms in byte
/// order. Every rank read back after the freeze is one, whatever the width
/// its run stores it in, so a build is not bound to 2^32 terms.
pub(crate) type Rank = u64;

/// The bytes a spill record gives each rank. Chosen once, at the freeze
/// ([`for_terms`](Self::for_terms)), and handed to every run that stores
/// ranks: a build of up to 2^32 terms spills four bytes a rank, as it
/// always has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RankWidth {
    Four,
    Eight,
}

impl RankWidth {
    /// The width of a build of `terms` distinct terms, ranked from 0: four
    /// while its last rank fits a `u32` (at most 2^32 terms), eight past
    /// that. A `ForcedRankWidth` on this thread decides instead, so a test
    /// of a handful of terms writes the records a build past 2^32 writes.
    pub(crate) fn for_terms(terms: usize) -> Self {
        #[cfg(test)]
        if let Some(width) = crate::store::test_hooks::forced_rank_width() {
            return width;
        }
        if terms as u64 > 1 << 32 {
            RankWidth::Eight
        } else {
            RankWidth::Four
        }
    }

    /// Bytes per rank.
    pub(crate) const fn bytes(self) -> usize {
        match self {
            RankWidth::Four => 4,
            RankWidth::Eight => 8,
        }
    }

    /// Bytes of a quad's four ranks: a pre-merged quad run's record.
    const fn quad_bytes(self) -> usize {
        4 * self.bytes()
    }

    /// `rank`, little-endian, into the first [`bytes`](Self::bytes) of
    /// `out`. A rank past `u32::MAX` at width four is a `Serialization`
    /// error: only a build that picked the wrong width writes one.
    fn write(self, rank: Rank, out: &mut [u8]) -> Result<()> {
        match self {
            RankWidth::Four => {
                let narrow = u32::try_from(rank).map_err(|_| {
                    VortexRdfError::Serialization(format!(
                        "term rank {rank} does not fit a four-byte spill record"
                    ))
                })?;
                out[..4].copy_from_slice(&narrow.to_le_bytes());
            }
            RankWidth::Eight => out[..8].copy_from_slice(&rank.to_le_bytes()),
        }
        Ok(())
    }

    /// The rank at the start of `bytes`.
    fn read(self, bytes: &[u8]) -> Rank {
        match self {
            RankWidth::Four => Rank::from(le_u32(bytes)),
            RankWidth::Eight => le_u64(bytes),
        }
    }
}

/// A build's id → rank table ([`FrozenTerms::rank_of`]), shared by every
/// reader of its quad runs, the table moved in rather than copied.
///
/// [`FrozenTerms::rank_of`]: super::interner::FrozenTerms::rank_of
pub(crate) type RankTable = Arc<Vec<u32>>;

/// The little-endian `u32` at the start of `bytes`.
fn le_u32(bytes: &[u8]) -> u32 {
    let mut word = [0u8; 4];
    word.copy_from_slice(&bytes[..4]);
    u32::from_le_bytes(word)
}

/// The little-endian `u64` at the start of `bytes`.
fn le_u64(bytes: &[u8]) -> u64 {
    let mut word = [0u8; 8];
    word.copy_from_slice(&bytes[..8]);
    u64::from_le_bytes(word)
}

/// Four `u32`s, little-endian, into the first 16 bytes of `out`.
fn write_u32s(values: &[u32; 4], out: &mut [u8]) {
    let (slots, _) = out.as_chunks_mut::<4>();
    for (value, slot) in values.iter().zip(slots) {
        *slot = value.to_le_bytes();
    }
}

/// The four little-endian `u32`s at the start of `bytes`.
fn read_u32s(bytes: &[u8]) -> [u32; 4] {
    [
        le_u32(&bytes[0..]),
        le_u32(&bytes[4..]),
        le_u32(&bytes[8..]),
        le_u32(&bytes[12..]),
    ]
}

/// Sequential writer of one run file. Its failures, the final flush's
/// included, name the directory the file is in ([`spill_io_error`]).
pub(crate) struct RecordWriter {
    writer: BufWriter<File>,
    /// The directory the run file is in, for error messages.
    dir: PathBuf,
}

impl RecordWriter {
    pub(crate) fn create(path: &Path) -> Result<Self> {
        let dir = path.parent().unwrap_or(path).to_path_buf();
        let file = File::create(path).map_err(|e| spill_io_error(&dir, "file creation", e))?;
        Ok(Self {
            writer: BufWriter::new(file),
            dir,
        })
    }

    pub(crate) fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.writer
            .write_all(bytes)
            .map_err(|e| spill_io_error(&self.dir, "write", e))
    }

    /// Flush the run: a write the buffer still held fails here, never
    /// silently on drop.
    pub(crate) fn finish(mut self) -> Result<()> {
        self.writer
            .flush()
            .map_err(|e| spill_io_error(&self.dir, "write", e))
    }
}

/// Sequential reader of one run file's fixed-width records.
pub(crate) struct RecordReader {
    reader: BufReader<File>,
}

impl RecordReader {
    /// The run at `path`; a run that cannot be opened names its directory
    /// ([`spill_open_error`]).
    pub(crate) fn open(path: &Path) -> Result<Self> {
        let file =
            File::open(path).map_err(|e| spill_open_error(path.parent().unwrap_or(path), e))?;
        observe!(RunFileOpened);
        Ok(Self {
            reader: BufReader::new(file),
        })
    }

    /// Fill `buf` with the next `buf.len()` bytes: `false` when the run ends
    /// before the first of them. A run that ends partway through is a corrupt
    /// spill file, a `Deserialization` error naming `what` was being read;
    /// any other read failure is filesystem I/O.
    pub(crate) fn read(&mut self, buf: &mut [u8], what: &str) -> Result<bool> {
        let mut filled = 0;
        while filled < buf.len() {
            match self.reader.read(&mut buf[filled..]) {
                Ok(0) => break,
                Ok(n) => filled += n,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(VortexRdfError::Io(e)),
            }
        }
        match filled {
            0 => Ok(false),
            n if n == buf.len() => Ok(true),
            _ => Err(VortexRdfError::Deserialization(format!(
                "Unexpected EOF while reading spill record {what}"
            ))),
        }
    }
}

/// A run file read is closed with its reader: what a test counts against
/// the runs opened, to tell how many are open at once.
#[cfg(test)]
impl Drop for RecordReader {
    fn drop(&mut self) {
        observe!(RunFileClosed);
    }
}

/// One sorted run of a merge, read in order.
pub(crate) trait RunRead {
    type Item: Ord + Copy;

    /// The run's next item, or `None` once it is drained.
    fn next(&mut self) -> Result<Option<Self::Item>>;
}

/// Streams items in global sorted order: a K-way merge over sorted runs, an
/// item that appears more than once (in several runs, or repeated inside
/// one) coming out once.
pub(crate) struct RunMerger<R: RunRead> {
    runs: Vec<R>,
    /// Primed with each run's head; empty while a single run is read
    /// straight through.
    heap: BinaryHeap<Head<R::Item>>,
    /// The item last emitted. Equal items are adjacent in the merged order,
    /// so a repeat is the item just emitted.
    last: Option<R::Item>,
}

impl<R: RunRead> RunMerger<R> {
    /// Merge `runs`, each already sorted. A lone run reads straight
    /// through; several fill the heap with their heads.
    pub(crate) fn new(mut runs: Vec<R>) -> Result<Self> {
        observe!(MergeOpened(runs.len()));
        let mut heap = BinaryHeap::new();
        if runs.len() > 1 {
            for (run_idx, run) in runs.iter_mut().enumerate() {
                if let Some(item) = run.next()? {
                    heap.push(Head { item, run_idx });
                }
            }
        }
        Ok(Self {
            runs,
            heap,
            last: None,
        })
    }

    /// The next item in global order, a repeat of the last one skipped, or
    /// `None` once every run is drained.
    pub(crate) fn next(&mut self) -> Result<Option<R::Item>> {
        loop {
            let item = if self.runs.len() == 1 {
                match self.runs[0].next()? {
                    Some(item) => item,
                    None => return Ok(None),
                }
            } else {
                let Some(Head { item, run_idx }) = self.heap.pop() else {
                    return Ok(None);
                };
                self.refill(run_idx)?;
                item
            };
            if self.last != Some(item) {
                self.last = Some(item);
                return Ok(Some(item));
            }
        }
    }

    /// Put run `run_idx`'s next item, if it has one, back on the heap.
    fn refill(&mut self, run_idx: usize) -> Result<()> {
        if let Some(item) = self.runs[run_idx].next()? {
            self.heap.push(Head { item, run_idx });
        }
        Ok(())
    }

    /// Pull up to `n` items off the merge (fewer at the end of the data).
    pub(crate) fn next_batch(&mut self, n: usize) -> Result<Vec<R::Item>> {
        let mut batch = Vec::with_capacity(n.min(4096));
        while batch.len() < n {
            match self.next()? {
                Some(item) => batch.push(item),
                None => break,
            }
        }
        Ok(batch)
    }
}

/// A run's head in the merge heap; ordered by item, then run index, both
/// reversed so `BinaryHeap` pops the minimum.
struct Head<T> {
    item: T,
    run_idx: usize,
}

impl<T: Ord> Eq for Head<T> {}
impl<T: Ord> PartialEq for Head<T> {
    fn eq(&self, other: &Self) -> bool {
        self.item == other.item && self.run_idx == other.run_idx
    }
}
impl<T: Ord> Ord for Head<T> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .item
            .cmp(&self.item)
            .then_with(|| other.run_idx.cmp(&self.run_idx))
    }
}
impl<T: Ord> PartialOrd for Head<T> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Merges the oldest of `runs` (first in the list) while more than `fan_in`
/// remain, a fan-in below two counting as two, so a merge of what is left
/// opens at most `fan_in`. Each pass hands `merge` the `k` oldest runs and
/// puts the run it returns last: `k` is `fan_in`, or on the last pass just
/// enough to leave `fan_in` (a build of `fan_in + 1` runs merges two). A
/// merge yields its items sorted with repeats dropped, so which runs a pass
/// takes changes nothing a later merge yields.
fn pre_merge<T>(
    runs: &mut Vec<T>,
    fan_in: usize,
    mut merge: impl FnMut(Vec<T>) -> Result<T>,
) -> Result<()> {
    let fan_in = fan_in.max(2);
    while runs.len() > fan_in {
        let k = fan_in.min(runs.len() - fan_in + 1);
        let merged = merge(runs.drain(..k).collect())?;
        runs.push(merged);
    }
    Ok(())
}

/// One pre-merge pass: the runs at `inputs`, read through `readers`, merged
/// into a new run at `out`, `record_bytes` an item as `encode` spells it.
/// The inputs are deleted once their merge is closed, so a pass holds its
/// new run beside its inputs only until it ends.
fn merge_pass<R: RunRead>(
    readers: Vec<R>,
    inputs: &[&Path],
    out: &Path,
    record_bytes: usize,
    encode: impl Fn(&R::Item, &mut [u8]) -> Result<()>,
) -> Result<()> {
    let mut merger = RunMerger::new(readers)?;
    let mut writer = RecordWriter::create(out)?;
    let mut record = vec![0u8; record_bytes];
    let mut items = 0u64;
    while let Some(item) = merger.next()? {
        encode(&item, &mut record)?;
        writer.write(&record)?;
        items += 1;
    }
    writer.finish()?;
    drop(merger);
    let dir = out.parent().unwrap_or(out);
    for input in inputs {
        std::fs::remove_file(input).map_err(|e| spill_io_error(dir, "removal", e))?;
    }
    log::debug!(
        "[RunMerger] Pre-merged {} runs into {} ({items} records)",
        inputs.len(),
        out.display()
    );
    Ok(())
}

/// External sort of a build's quads as term ids: buffers up to `capacity`
/// quads, and spills each full buffer sorted in its terms' order, each quad
/// once, as `quads_run_N.bin`.
pub(crate) struct QuadSpiller {
    dir: PathBuf,
    capacity: usize,
    buf: Vec<[u32; 4]>,
    run_paths: Vec<PathBuf>,
    /// Scratch for sorting a buffer, two `u32`s per interned term: the rank
    /// of each term the buffer holds among the buffer's terms, and the sort
    /// that last saw each term, so no slot is cleared between sorts.
    ranks: Vec<u32>,
    seen: Vec<u32>,
    sorts: u32,
}

impl QuadSpiller {
    /// Runs of up to `capacity` quads (at least one) under `dir`.
    pub(crate) fn new(dir: &Path, capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            dir: dir.to_path_buf(),
            capacity,
            buf: Vec::with_capacity(capacity.min(4096)),
            run_paths: Vec::new(),
            ranks: Vec::new(),
            seen: Vec::new(),
            sorts: 0,
        }
    }

    /// Add one quad's ids, spilling the buffer first when it is full; `terms`
    /// is the interner the ids came from.
    pub(crate) fn push(&mut self, ids: [u32; 4], terms: &TermInterner) -> Result<()> {
        // Spill only when the next quad would not fit, so a dataset of exactly
        // `capacity` quads stays a single in-memory run.
        if self.buf.len() == self.capacity {
            self.flush_run(terms)?;
        }
        self.buf.push(ids);
        Ok(())
    }

    /// The buffer in its terms' order, each quad once, as a spilled run is
    /// written: before the build's terms are ranked. Where the buffer's terms
    /// repeat (at most one distinct term for two quads), they are compared
    /// once, to rank them among themselves, and the quads sort in place as
    /// tuples of those ranks, read back as ids; otherwise the quads are
    /// compared term by term, which reads a role's terms only where the
    /// roles before it tie, as a run of mostly distinct terms would have
    /// ranked them all. Equal quads (equal ids) end up adjacent.
    fn sort_buf(&mut self, terms: &TermInterner) {
        self.sorts = self.sorts.wrapping_add(1);
        if self.sorts == 0 {
            self.seen.fill(0);
            self.sorts = 1;
        }
        let sort = self.sorts;
        self.seen.resize(terms.len(), 0);
        self.ranks.resize(terms.len(), 0);
        let mut distinct: Vec<u32> = Vec::new();
        for &id in self.buf.iter().flatten() {
            let slot = &mut self.seen[id as usize];
            if *slot != sort {
                *slot = sort;
                distinct.push(id);
            }
        }
        if distinct.len().saturating_mul(2) > self.buf.len() {
            self.buf.sort_unstable_by(|a, b| {
                a.iter()
                    .zip(b)
                    .find(|(x, y)| x != y)
                    .map_or(Ordering::Equal, |(&x, &y)| terms.cmp_terms(x, y))
            });
            self.buf.dedup();
            return;
        }
        distinct.sort_unstable_by(|&a, &b| terms.cmp_terms(a, b));
        for (rank, &id) in distinct.iter().enumerate() {
            self.ranks[id as usize] = rank as u32;
        }
        for id in self.buf.iter_mut().flatten() {
            *id = self.ranks[*id as usize];
        }
        self.buf.sort_unstable();
        self.buf.dedup();
        for rank in self.buf.iter_mut().flatten() {
            *rank = distinct[*rank as usize];
        }
    }

    fn flush_run(&mut self, terms: &TermInterner) -> Result<()> {
        self.sort_buf(terms);
        let path = self
            .dir
            .join(format!("quads_run_{}.bin", self.run_paths.len()));
        let mut writer = RecordWriter::create(&path)?;
        let mut record = [0u8; QUAD_RECORD_BYTES];
        for ids in &self.buf {
            write_u32s(ids, &mut record);
            writer.write(&record)?;
        }
        writer.finish()?;
        log::debug!(
            "[QuadSpiller] Wrote sorted run {} ({} quads)",
            self.run_paths.len(),
            self.buf.len()
        );
        self.run_paths.push(path);
        self.buf.clear();
        Ok(())
    }

    /// The runs, the last buffer spilled too; when nothing spilled, the
    /// buffer as it stands, the single in-memory run, sorted once the
    /// build's terms are ranked ([`SpilledQuads::ranked`]).
    pub(crate) fn finish(mut self, terms: &TermInterner) -> Result<SpilledQuads> {
        if self.run_paths.is_empty() {
            return Ok(SpilledQuads::Memory(std::mem::take(&mut self.buf)));
        }
        if !self.buf.is_empty() {
            self.flush_run(terms)?;
        }
        Ok(SpilledQuads::Spilled {
            dir: self.dir,
            paths: self.run_paths,
        })
    }
}

/// A build's quads once ingested, before its terms are ranked.
pub(crate) enum SpilledQuads {
    /// Nothing spilled: the spiller's buffer of ids, unsorted.
    Memory(Vec<[u32; 4]>),
    /// The sorted runs a [`QuadSpiller`] wrote under `dir`, oldest first.
    Spilled { dir: PathBuf, paths: Vec<PathBuf> },
}

impl SpilledQuads {
    /// How many runs: the files written, or the one buffer.
    pub(crate) fn run_count(&self) -> usize {
        match self {
            SpilledQuads::Memory(_) => 1,
            SpilledQuads::Spilled { paths, .. } => paths.len(),
        }
    }

    /// The runs under the ranks `rank_of` gives the build's terms: an
    /// in-memory run's ids replaced by their ranks, then sorted and each quad
    /// kept once, integers alone compared, the terms' order being the ranks';
    /// spilled runs' ids mapped as they are read back. Past `fan_in` spilled
    /// runs, the oldest are pre-merged first ([`pre_merge`]), into runs of
    /// ranks at `width` (`quads_merged_N.bin`), until `fan_in` remain.
    pub(crate) fn ranked(
        self,
        rank_of: RankTable,
        width: RankWidth,
        fan_in: usize,
    ) -> Result<QuadRuns> {
        Ok(match self {
            SpilledQuads::Memory(mut quads) => {
                for id in quads.iter_mut().flatten() {
                    *id = rank_in(&rank_of, *id)?;
                }
                quads.sort_unstable();
                quads.dedup();
                QuadRuns::Memory(Arc::from(quads))
            }
            SpilledQuads::Spilled { dir, paths } => {
                let mut runs: Vec<QuadRunFile> = paths.into_iter().map(QuadRunFile::Ids).collect();
                let mut passes = 0;
                pre_merge(&mut runs, fan_in, |inputs| {
                    let out = dir.join(format!("quads_merged_{passes}.bin"));
                    passes += 1;
                    let readers = inputs
                        .iter()
                        .map(|run| run.open(&rank_of, width))
                        .collect::<Result<_>>()?;
                    let paths: Vec<&Path> = inputs.iter().map(QuadRunFile::path).collect();
                    merge_pass(readers, &paths, &out, width.quad_bytes(), |quad, record| {
                        write_ranks(quad, width, record)
                    })?;
                    Ok(QuadRunFile::Ranks(out))
                })?;
                QuadRuns::Spilled {
                    runs,
                    rank_of,
                    width,
                }
            }
        })
    }
}

/// One quad run on disk: as a [`QuadSpiller`] wrote it, term ids that its
/// reader maps to their ranks; or as a pre-merge pass wrote it, ranks at the
/// build's width.
pub(crate) enum QuadRunFile {
    Ids(PathBuf),
    Ranks(PathBuf),
}

impl QuadRunFile {
    fn path(&self) -> &Path {
        match self {
            QuadRunFile::Ids(path) | QuadRunFile::Ranks(path) => path,
        }
    }

    /// The run read back as ranks: its ids through `rank_of`, or its ranks
    /// at `width`.
    fn open(&self, rank_of: &RankTable, width: RankWidth) -> Result<QuadRunReader> {
        Ok(match self {
            QuadRunFile::Ids(path) => QuadRunReader::Ids {
                reader: RecordReader::open(path)?,
                rank_of: Arc::clone(rank_of),
            },
            QuadRunFile::Ranks(path) => QuadRunReader::Ranks {
                reader: RecordReader::open(path)?,
                width,
            },
        })
    }
}

/// A build's quad runs, read back as ranks. A merge over them can be opened
/// any number of times.
pub(crate) enum QuadRuns {
    /// A build that spilled nothing: its one run, held as ranks already.
    Memory(Arc<[[u32; 4]]>),
    /// At most the fan-in's runs on disk ([`SpilledQuads::ranked`]): id
    /// runs, read back through `rank_of`, and pre-merged runs of ranks at
    /// `width`.
    Spilled {
        runs: Vec<QuadRunFile>,
        rank_of: RankTable,
        width: RankWidth,
    },
}

impl QuadRuns {
    /// How many quads the in-memory run holds; `None` when the runs spilled.
    #[cfg(test)]
    pub(crate) fn memory_len(&self) -> Option<usize> {
        match self {
            QuadRuns::Memory(quads) => Some(quads.len()),
            QuadRuns::Spilled { .. } => None,
        }
    }

    /// How many runs: the files written, or the one in memory.
    #[cfg(test)]
    pub(crate) fn run_count(&self) -> usize {
        match self {
            QuadRuns::Memory(_) => 1,
            QuadRuns::Spilled { runs, .. } => runs.len(),
        }
    }

    /// A merge of the runs yielding each distinct quad once, in global order,
    /// as ranks.
    pub(crate) fn merger(&self) -> Result<RunMerger<QuadRunReader>> {
        let runs = match self {
            QuadRuns::Memory(ranks) => vec![QuadRunReader::Memory {
                ranks: Arc::clone(ranks),
                at: 0,
            }],
            QuadRuns::Spilled {
                runs,
                rank_of,
                width,
            } => runs
                .iter()
                .map(|run| run.open(rank_of, *width))
                .collect::<Result<_>>()?,
        };
        RunMerger::new(runs)
    }
}

/// One quad run read back as ranks.
pub(crate) enum QuadRunReader {
    /// The in-memory run, held as ranks already (a single run's ranks fit a
    /// `u32`), read from `at` on.
    Memory { ranks: Arc<[[u32; 4]]>, at: usize },
    /// A run a [`QuadSpiller`] wrote, its ids mapped to their ranks as they
    /// are read.
    Ids {
        reader: RecordReader,
        rank_of: RankTable,
    },
    /// A pre-merged run, its ranks at `width`.
    Ranks {
        reader: RecordReader,
        width: RankWidth,
    },
}

/// The rank of the term `id` names; an id past the table (a corrupt run) is
/// a `Deserialization` error.
fn rank_in(rank_of: &[u32], id: u32) -> Result<u32> {
    rank_of.get(id as usize).copied().ok_or_else(|| {
        VortexRdfError::Deserialization(format!(
            "spill record names term {id}, past the {} terms",
            rank_of.len()
        ))
    })
}

impl RunRead for QuadRunReader {
    type Item = [Rank; 4];

    fn next(&mut self) -> Result<Option<[Rank; 4]>> {
        match self {
            QuadRunReader::Memory { ranks, at } => {
                let Some(&quad) = ranks.get(*at) else {
                    return Ok(None);
                };
                *at += 1;
                Ok(Some(quad.map(Rank::from)))
            }
            QuadRunReader::Ids { reader, rank_of } => {
                let mut record = [0u8; QUAD_RECORD_BYTES];
                if !reader.read(&mut record, "quad")? {
                    return Ok(None);
                }
                let ids = read_u32s(&record);
                Ok(Some([
                    rank_in(rank_of, ids[0])?.into(),
                    rank_in(rank_of, ids[1])?.into(),
                    rank_in(rank_of, ids[2])?.into(),
                    rank_in(rank_of, ids[3])?.into(),
                ]))
            }
            QuadRunReader::Ranks { reader, width } => {
                let mut record = [0u8; RankWidth::Eight.quad_bytes()];
                let record = &mut record[..width.quad_bytes()];
                if !reader.read(record, "quad")? {
                    return Ok(None);
                }
                Ok(Some(read_ranks(record, *width)))
            }
        }
    }
}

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

/// `ranks` at `width`, one after another, into `out`.
fn write_ranks(ranks: &[Rank], width: RankWidth, out: &mut [u8]) -> Result<()> {
    for (&rank, slot) in ranks.iter().zip(out.chunks_exact_mut(width.bytes())) {
        width.write(rank, slot)?;
    }
    Ok(())
}

/// The `N` ranks at `width` at the start of `bytes`.
fn read_ranks<const N: usize>(bytes: &[u8], width: RankWidth) -> [Rank; N] {
    std::array::from_fn(|i| width.read(&bytes[i * width.bytes()..]))
}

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

#[cfg(test)]
mod tests;
