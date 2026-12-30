//! Fixed-width spill runs of the out-of-core build — quads as four
//! provisional term ids, index-family entries as term ranks beside a row
//! offset — and the K-way merge that streams sorted runs back in global
//! order. Every record is little-endian, one width per kind of run, so a
//! run's size is its record count times that width (plus the header). A
//! rank takes the build's [`RankWidth`], W bytes: four while every rank
//! fits a `u32`, eight past that. An index entry holds its ranks at that
//! width in memory too ([`EntryRank`]), so a family's buffer of a build of
//! up to 2^32 terms costs what four-byte ranks always did:
//!
//! | Run | Header | Record |
//! |---|---|---|
//! | `quads_run_N.bin` | none | `[u32; 4]` ids: 16 bytes |
//! | `quads_merged_N.bin` | none | four ranks, W bytes each: 16 bytes (W = 4) or 32 (W = 8) |
//! | `idx_o_run_N.bin`, `idx_p_run_N.bin` | the run's first row id, `u64` | value rank and graph rank, W bytes each, row offset `u32`: 12 bytes (W = 4) or 20 (W = 8) |
//! | `idx_posg_run_N.bin`, `idx_ospg_run_N.bin` | the run's first row id, `u64` | four ranks in key order, W bytes each, row offset `u32`: 20 bytes (W = 4) or 36 (W = 8) |
//! | `idx_…_merged_N.bin` | none | the family's ranks as in its runs, then the row id, `u64`: 16 or 24 bytes (W = 4), 24 or 40 (W = 8) |
//! | `pairs_run_N.bin`, `pairs_merged_N.bin` | none | a quad's predicate and object ranks, W bytes each: 8 bytes (W = 4) or 16 (W = 8) |
//!
//! A build whose terms close in batches ([`batches`](super::batches))
//! spills each batch's terms and rank table beside its id runs, then, once
//! frozen, merges the term files and rewrites the id runs as ranks:
//!
//! | File | Record |
//! |---|---|
//! | `terms_N.bin` | a batch's distinct terms in the build's order: length `u32`, then its bytes |
//! | `rank_of_N.bin` | per id of the batch, its term's rank within the batch: `u32` |
//! | `terms_merged_N.bin` | a pre-merge of term files: length `u32`, bytes, batch `u32`, rank within the batch `u32` |
//! | `granks.bin` | per batch, per rank within it, the term's global rank: `u64` |
//! | `quads_ranked_N.bin` | a batch's run rewritten: four global ranks, W bytes each |
//! | `dict_windows.bin` | the dictionary's FSST windows, each in Vortex's array serialization |
//! | `term_blocks.bin` | a string layout's terms, 64 to an FSST block: terms `u32`, offsets `u32` each, codes |
//! | `term_blocks_index.bin` | where each term block starts, then where the last ends: `u64` |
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
//! that order the quads as their terms do
//! ([`SpilledQuads::ranked`](quads::SpilledQuads::ranked)). A spilled run
//! is sorted in its terms' order before it is written (term by term through
//! [`TermInterner::cmp_terms`](super::interner::TermInterner::cmp_terms),
//! or as ranks among its own terms where they repeat) and read back through
//! `rank_of`, each id mapped to its term's rank in the build's order. A rank keeps
//! its term's order, so a run read back is sorted by rank tuple, the order
//! the merge compares. An index run is sorted by key, then row id; its row
//! ids are offsets from the run's first, which a `u32` holds because a run
//! holds at most `u32::MAX` entries numbered consecutively (one per quad, in
//! row order).
//!
//! A Dictionary build counts each predicate's distinct objects off the
//! quads its chunk pass merges: their `(p, o)` pairs are spilled sorted,
//! each once a run, and merged back once, each distinct pair once
//! ([`PairSpiller`](pairs::PairSpiller)). A full buffer of pairs drops its
//! repeats first and spills only when that leaves it more than half full.
//!
//! This module holds what every run shares: the rank width, the record
//! reader and writer, the merge and the pre-merge passes. The quad runs are
//! in `quads.rs`, the index-entry runs in `entries.rs`, the pair runs in
//! `pairs.rs`, and the runs' tests in `tests.rs`.

use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use super::spill::{spill_io_error, spill_open_error};
use crate::error::{Result, VortexRdfError};
use crate::observe::observe;

mod entries;
mod pairs;
mod quads;

pub(crate) use entries::{
    CopyEntry, EntryRank, EntryRunReader, EntryRuns, EntrySpiller, IndexEntry, RefEntry,
};
pub(crate) use pairs::PairSpiller;
pub(crate) use quads::{
    QUAD_RECORD_BYTES, QuadRunFile, QuadRuns, QuadSpiller, RankTable, SpilledQuads, read_u32s,
};

/// A term's rank: its position among the build's distinct terms in byte
/// order. Every rank read back after the freeze is one, whatever the width
/// its run stores it in, so a build is not bound to 2^32 terms; an index
/// entry alone holds its ranks at the build's width ([`EntryRank`]) and
/// widens them as they are spelled.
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
    pub(crate) fn for_terms(terms: u64) -> Self {
        #[cfg(test)]
        if let Some(width) = crate::store::test_hooks::forced_rank_width() {
            return width;
        }
        if terms > 1 << 32 {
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

    /// Bytes of a quad's four ranks: a ranked quad run's record.
    pub(crate) const fn quad_bytes(self) -> usize {
        4 * self.bytes()
    }

    /// `rank`, little-endian, into the first [`bytes`](Self::bytes) of
    /// `out`. A rank past `u32::MAX` at width four is a `Serialization`
    /// error: only a build that picked the wrong width writes one.
    fn write(self, rank: Rank, out: &mut [u8]) -> Result<()> {
        match self {
            RankWidth::Four => {
                let narrow = u32::try_from(rank).map_err(|_| past_four_bytes(rank))?;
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

/// The error of `rank` held at width four, past `u32::MAX`: only a build
/// that picked the wrong width meets it.
fn past_four_bytes(rank: Rank) -> VortexRdfError {
    VortexRdfError::Serialization(format!(
        "term rank {rank} does not fit a four-byte spill record"
    ))
}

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
    /// `None` once every run is drained. Inlined into each caller: called
    /// once an item, it cost an indexed build about 0.5% more instructions.
    #[inline(always)]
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
    #[inline]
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
pub(crate) fn pre_merge<T>(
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

/// `ranks` at `width`, one after another, into `out`.
pub(crate) fn write_ranks(ranks: &[Rank], width: RankWidth, out: &mut [u8]) -> Result<()> {
    for (&rank, slot) in ranks.iter().zip(out.chunks_exact_mut(width.bytes())) {
        width.write(rank, slot)?;
    }
    Ok(())
}

/// The `N` ranks at `width` at the start of `bytes`.
fn read_ranks<const N: usize>(bytes: &[u8], width: RankWidth) -> [Rank; N] {
    std::array::from_fn(|i| width.read(&bytes[i * width.bytes()..]))
}

#[cfg(test)]
mod tests;
