//! A string-layout build's terms when they span batches (#224). The string
//! layouts write terms, not codes, so a build spells every rank back into
//! its term as it writes; one batch keeps its sorted terms in memory, but a
//! build of several cannot. Its term merge writes them to a *block store*
//! instead: the terms in rank order, [`BLOCK_TERMS`] to a block, each block
//! one FSST array compressed with the build's table, so a term decodes
//! without its neighbours. Reads seek and read the files through one cache
//! of fixed size, a chunk's ranks spelled in rank order so each block they
//! fall in is read once.

use std::any::Any;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, ErrorKind, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use vortex_fsst::FSSTArray;

use super::term_merge::TermSink;
use crate::error::{Result, VortexRdfError};
use crate::observe::observe;
use crate::store::builders::budget::BLOCK_CACHE_BYTES;
use crate::store::builders::runs::Rank;
use crate::store::builders::spill::{spill_io_error, spill_open_error};
use crate::store::layouts::dictionary::sample::TermCompressor;
use crate::store::layouts::dictionary::storage::{fsst_code_offsets, fsst_decode_into};
use crate::store::layouts::dictionary::windows::TermColumn;

/// Terms a block holds: rank `r` is term `r % BLOCK_TERMS` of block
/// `r / BLOCK_TERMS`, and only the last block holds fewer.
pub(crate) const BLOCK_TERMS: usize = 64;

/// The blocks, end to end, each `[u32 terms][u32 offsets × (terms + 1)]
/// [codes]`, little-endian, the offsets into the block's codes.
const BLOCKS_FILE: &str = "term_blocks.bin";

/// Where each block starts in [`BLOCKS_FILE`], a little-endian `u64` each,
/// then where the last one ends.
const INDEX_FILE: &str = "term_blocks_index.bin";

/// A block's header and offsets are words of this many bytes.
const WORD_BYTES: usize = size_of::<u32>();

/// Bytes an [`INDEX_FILE`] entry takes.
const INDEX_ENTRY_BYTES: u64 = size_of::<u64>() as u64;

/// Writes a build's distinct terms, pushed in rank order, as a block store:
/// a block compressed and appended as it fills.
pub(crate) struct BlockStoreWriter {
    compressor: TermCompressor,
    dir: PathBuf,
    blocks: BufWriter<File>,
    index: BufWriter<File>,
    /// The filling block's terms.
    terms: TermColumn,
    /// The bytes of the blocks written: where the next one starts.
    end: u64,
    /// The terms pushed.
    len: u64,
}

impl BlockStoreWriter {
    /// A writer of a block store whose files are new in `dir`, its blocks
    /// compressed with `compressor`.
    pub(crate) fn create(dir: &Path, compressor: TermCompressor) -> Result<Self> {
        let create = |name| {
            File::create(dir.join(name))
                .map(BufWriter::new)
                .map_err(|e| spill_io_error(dir, "file creation", e))
        };
        Ok(Self {
            compressor,
            dir: dir.to_path_buf(),
            blocks: create(BLOCKS_FILE)?,
            index: create(INDEX_FILE)?,
            terms: TermColumn::new(),
            end: 0,
            len: 0,
        })
    }

    /// The filling block, compressed and appended, its start indexed.
    fn write_block(&mut self) -> Result<()> {
        let terms = std::mem::replace(&mut self.terms, TermColumn::new());
        let count = terms.len();
        let block = self.compressor.compress_column(terms)?;
        let offsets = fsst_code_offsets(&block)?;
        let (first, last) = (offsets[0], offsets[offsets.len() - 1]);
        let codes = &block.codes_bytes()[first as usize..last as usize];
        let mut bytes = Vec::with_capacity(WORD_BYTES * (offsets.len() + 1) + codes.len());
        // A block holds at most `BLOCK_TERMS` terms.
        bytes.extend_from_slice(&(count as u32).to_le_bytes());
        for offset in offsets.iter() {
            bytes.extend_from_slice(&(offset - first).to_le_bytes());
        }
        bytes.extend_from_slice(codes);
        self.index
            .write_all(&self.end.to_le_bytes())
            .and_then(|()| self.blocks.write_all(&bytes))
            .map_err(|e| spill_io_error(&self.dir, "write", e))?;
        self.end += bytes.len() as u64;
        Ok(())
    }

    /// The store of every term pushed, the last block written here, its
    /// files kept as long as `keep` is, caching [`BLOCK_CACHE_BYTES`] of
    /// blocks.
    pub(crate) fn finish(mut self, keep: Arc<dyn Any + Send + Sync>) -> Result<BlockStore> {
        if !self.terms.is_empty() {
            self.write_block()?;
        }
        let dir = self.dir;
        self.index
            .write_all(&self.end.to_le_bytes())
            .and_then(|()| self.index.flush())
            .and_then(|()| self.blocks.flush())
            .map_err(|e| spill_io_error(&dir, "write", e))?;
        let open = |name| File::open(dir.join(name)).map_err(|e| spill_open_error(&dir, e));
        Ok(BlockStore {
            blocks: open(BLOCKS_FILE)?,
            index: open(INDEX_FILE)?,
            len: self.len,
            table: self.compressor.compress_column(TermColumn::new())?,
            cache: HashMap::new(),
            cached: 0,
            cache_bytes: cache_bytes(),
            scratch: Vec::new(),
            dir,
            _keep: keep,
        })
    }
}

impl TermSink for BlockStoreWriter {
    fn push(&mut self, term: &str) -> Result<()> {
        self.terms.push(term);
        self.len += 1;
        if self.terms.len() == BLOCK_TERMS {
            self.write_block()?;
        }
        Ok(())
    }
}

/// A build's distinct terms in rank order, on disk in compressed blocks,
/// read back through a cache of [`BLOCK_CACHE_BYTES`].
pub(crate) struct BlockStore {
    blocks: File,
    index: File,
    len: u64,
    /// An FSST array of no terms, compressed with the blocks' table: what
    /// decodes their codes.
    table: FSSTArray,
    /// Blocks read, by number, and the bytes they hold in all.
    cache: HashMap<u64, Box<[u8]>>,
    cached: usize,
    /// The bytes the cache holds before it empties for the next block.
    cache_bytes: usize,
    /// What a term decodes into before it is copied out.
    scratch: Vec<u8>,
    /// The directory the files are in, for error messages.
    dir: PathBuf,
    /// What keeps the files: the build's spill directory guard. Last, so
    /// the files close before it goes.
    _keep: Arc<dyn Any + Send + Sync>,
}

/// The bytes a block store caches: [`BLOCK_CACHE_BYTES`], or the tests'
/// `ForcedBlockCache` hook's.
fn cache_bytes() -> usize {
    #[cfg(test)]
    if let Some(bytes) = crate::store::test_hooks::forced_block_cache() {
        return bytes;
    }
    BLOCK_CACHE_BYTES
}

impl BlockStore {
    /// The terms the store holds.
    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    /// The terms of `ranks`, in their order. The distinct ranks are spelled
    /// in rank order, so each block they fall in is read at most once,
    /// through the cache; a repeated rank's term is a copy of its first. A
    /// rank past the terms, which only a corrupt spill record names, is a
    /// `Deserialization` error.
    pub(crate) fn terms(&mut self, ranks: &[Rank]) -> Result<Vec<String>> {
        let mut order: Vec<usize> = (0..ranks.len()).collect();
        order.sort_unstable_by_key(|&i| ranks[i]);
        let mut terms = vec![String::new(); ranks.len()];
        let mut spelled: Option<(Rank, usize)> = None;
        for i in order {
            let rank = ranks[i];
            terms[i] = match spelled {
                Some((last, at)) if last == rank => terms[at].clone(),
                _ => {
                    spelled = Some((rank, i));
                    self.term(rank)?
                }
            };
        }
        Ok(terms)
    }

    /// The term of `rank`, its block read unless the cache holds it. A
    /// block with no room beside the cache empties it before it is read, so
    /// the cache and a block never sit together past the cache's bytes; a
    /// block larger than the whole cache is held alone.
    fn term(&mut self, rank: Rank) -> Result<String> {
        if rank >= self.len {
            return Err(VortexRdfError::Deserialization(format!(
                "spill record names term rank {rank}, past the {} terms",
                self.len
            )));
        }
        let block = rank / BLOCK_TERMS as u64;
        if !self.cache.contains_key(&block) {
            let (start, len) = self.block_span(block)?;
            if self.cached + len > self.cache_bytes {
                self.cache.clear();
                self.cached = 0;
            }
            let bytes = self.read_block(block, start, len)?;
            self.cached += len;
            self.cache.insert(block, bytes);
        }
        let local = (rank % BLOCK_TERMS as u64) as usize;
        let codes = block_codes(&self.cache[&block], local).ok_or_else(|| corrupt(block))?;
        let term = fsst_decode_into(&self.table, codes, &mut self.scratch);
        std::str::from_utf8(term)
            .map(str::to_owned)
            .map_err(|_| corrupt(block))
    }

    /// Where block `block`'s bytes start in the blocks file, and how many
    /// there are: its index entry and the next.
    fn block_span(&mut self, block: u64) -> Result<(u64, usize)> {
        let mut span = [0u8; 2 * INDEX_ENTRY_BYTES as usize];
        read_at(&mut self.index, block * INDEX_ENTRY_BYTES, &mut span)
            .map_err(|e| self.read_error(block, e))?;
        let (start, end) = span.split_at(INDEX_ENTRY_BYTES as usize);
        let start = u64::from_le_bytes(start.try_into().expect("an index entry"));
        let end = u64::from_le_bytes(end.try_into().expect("an index entry"));
        let len = end
            .checked_sub(start)
            .and_then(|len| usize::try_from(len).ok())
            .ok_or_else(|| corrupt(block))?;
        Ok((start, len))
    }

    /// Block `block`'s `len` bytes, read from `start` in the blocks file.
    fn read_block(&mut self, block: u64, start: u64, len: usize) -> Result<Box<[u8]>> {
        observe!(BlockRead);
        let mut bytes = vec![0u8; len].into_boxed_slice();
        read_at(&mut self.blocks, start, &mut bytes).map_err(|e| self.read_error(block, e))?;
        Ok(bytes)
    }

    /// A read of block `block` that failed with `e`: a file that ends
    /// inside it is corrupt; any other failure is the spill's I/O error.
    fn read_error(&self, block: u64, e: std::io::Error) -> VortexRdfError {
        if e.kind() == ErrorKind::UnexpectedEof {
            corrupt(block)
        } else {
            spill_io_error(&self.dir, "read", e)
        }
    }

    /// This store with a cache of `bytes`, emptied.
    #[cfg(test)]
    pub(crate) fn with_cache_bytes(mut self, bytes: usize) -> Self {
        self.cache.clear();
        self.cached = 0;
        self.cache_bytes = bytes;
        self
    }
}

/// `buf.len()` bytes of `file` from byte `at`.
fn read_at(file: &mut File, at: u64, buf: &mut [u8]) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(at))?;
    file.read_exact(buf)
}

/// The codes of term `local` of a block's `bytes`; `None` when the block
/// does not hold them.
fn block_codes(bytes: &[u8], local: usize) -> Option<&[u8]> {
    let word = |at: usize| {
        let word = bytes.get(at * WORD_BYTES..(at + 1) * WORD_BYTES)?;
        Some(u32::from_le_bytes(word.try_into().ok()?) as usize)
    };
    let terms = word(0)?;
    if local >= terms {
        return None;
    }
    // The header and `terms + 1` offsets come before the codes.
    let codes = (terms + 2) * WORD_BYTES;
    bytes.get(codes + word(1 + local)?..codes + word(2 + local)?)
}

/// A block whose bytes are not what the build wrote.
fn corrupt(block: u64) -> VortexRdfError {
    VortexRdfError::Deserialization(format!(
        "block {block} of the build's term block store is corrupt"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::VortexRdfError;
    use crate::observe::{Event, Recorder};
    use crate::store::layouts::dictionary::sample::TermSample;
    use crate::store::layouts::dictionary::windows::tests::sorted_terms;
    use crate::tests::heap::peak_growth;

    /// 1,000 distinct terms in byte order: IRIs, an unclosed one, non-ASCII
    /// and prefix-sharing literals, blank nodes, and a literal of 10 KiB.
    fn terms() -> Vec<String> {
        let mut terms = sorted_terms(999);
        terms.push(format!("\"{}\"", "ü".repeat(5 * 1024)));
        terms.sort_unstable();
        assert_eq!(terms.len(), 1_000);
        terms
    }

    /// The block store of `terms`, written under `dir` with a compressor
    /// trained on their sample, as a build's is.
    fn store_of(dir: &Path, terms: &[String]) -> BlockStore {
        let mut sample = TermSample::new();
        sample.absorb(terms.iter().map(String::as_str));
        let compressor = sample.train().unwrap();
        let mut writer = BlockStoreWriter::create(dir, compressor).unwrap();
        for term in terms {
            writer.push(term).unwrap();
        }
        writer.finish(Arc::new(())).unwrap()
    }

    /// The terms of `ranks`, in their order.
    fn spelled(terms: &[String], ranks: &[Rank]) -> Vec<String> {
        ranks.iter().map(|&r| terms[r as usize].clone()).collect()
    }

    /// Every rank reads back its term, whether the cache holds every block
    /// or one, the ranks in order or reversed.
    #[test]
    fn every_rank_reads_back_its_term() {
        let terms = terms();
        let dir = tempfile::tempdir().unwrap();
        let ranks: Vec<Rank> = (0..terms.len() as Rank).collect();
        let reversed: Vec<Rank> = ranks.iter().rev().copied().collect();
        let mut store = store_of(dir.path(), &terms);
        assert_eq!(store.len(), 1_000);
        assert_eq!(store.terms(&ranks).unwrap(), terms);
        let mut store = store.with_cache_bytes(1);
        assert_eq!(store.terms(&reversed).unwrap(), spelled(&terms, &reversed));
        assert_eq!(store.terms(&ranks).unwrap(), terms);
    }

    /// The ranks either side of a block's edge, and the last rank, in a
    /// last block shorter than the rest, read their own terms.
    #[test]
    fn ranks_on_block_boundaries_read_right() {
        let terms = terms();
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_of(dir.path(), &terms).with_cache_bytes(1);
        let ranks = [63, 64, 127, 128, 999, 0];
        assert_eq!(store.terms(&ranks).unwrap(), spelled(&terms, &ranks));
    }

    /// A chunk's ranks, shuffled and each twice, read each block they fall
    /// in once, even through a cache of one block.
    #[test]
    fn a_chunk_reads_each_block_once() {
        let terms = terms();
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_of(dir.path(), &terms).with_cache_bytes(1);
        // Blocks 0, 2, 5, 9 and 15.
        let picked: [Rank; 7] = [1, 2, 130, 330, 331, 600, 999];
        let mut ranks: Vec<Rank> = picked.iter().chain(&picked).copied().collect();
        ranks.sort_unstable_by_key(|&r| (r * 7_919) % 1_009);
        let rec = Recorder::start();
        let got = store.terms(&ranks).unwrap();
        assert_eq!(rec.count(&Event::BlockRead), 5);
        assert_eq!(got, spelled(&terms, &ranks));
    }

    /// A block read stays cached for later chunks until the cache would
    /// overflow: under the default cache a chunk read again reads nothing;
    /// under a cache of one block only the block read last is still there.
    #[test]
    fn blocks_stay_cached_until_the_cache_is_full() {
        let terms = terms();
        let dir = tempfile::tempdir().unwrap();
        let ranks: [Rank; 5] = [1, 130, 330, 600, 999];
        let mut store = store_of(dir.path(), &terms);
        store.terms(&ranks).unwrap();
        let mut rec = Recorder::start();
        store.terms(&ranks).unwrap();
        assert_eq!(rec.take_count(&Event::BlockRead), 0);

        let mut store = store.with_cache_bytes(1);
        store.terms(&[1, 999]).unwrap();
        assert_eq!(rec.take_count(&Event::BlockRead), 2);
        store.terms(&[999]).unwrap();
        assert_eq!(rec.take_count(&Event::BlockRead), 0);
        store.terms(&[1]).unwrap();
        assert_eq!(rec.take_count(&Event::BlockRead), 1);
    }

    /// 256 distinct terms of 2,048 pseudo-random hex digits, in byte
    /// order: blocks of about the same size, too varied to compress away.
    fn wide_terms() -> Vec<String> {
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut terms: Vec<String> = (0..256)
            .map(|_| {
                (0..2_048)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        char::from_digit((state % 16) as u32, 16).unwrap()
                    })
                    .collect()
            })
            .collect();
        terms.sort_unstable();
        terms
    }

    /// A block with no room beside the cache empties it before it is read:
    /// the heap holds the cache or the next block, never both at once.
    #[test]
    fn a_block_past_the_cache_is_read_once_the_cache_is_empty() {
        let terms = wide_terms();
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_of(dir.path(), &terms).with_cache_bytes(1);
        let (_, first) = peak_growth(|| store.terms(&[0]).unwrap());
        let (_, next) = peak_growth(|| store.terms(&[64]).unwrap());
        assert!(first > 64 << 10, "{first}");
        assert!(
            next < first / 4,
            "the next block grew the heap {next} B, the first {first} B"
        );
    }

    /// A block store whose files are not what the build wrote is a
    /// `Deserialization` error naming the block: its blocks file ending
    /// inside the last block, or a block's header counting no terms.
    #[test]
    fn a_corrupt_block_store_is_refused() {
        use std::io::{Seek, Write};

        let terms = terms();
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_of(dir.path(), &terms);
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join(BLOCKS_FILE))
            .unwrap();
        file.set_len(file.metadata().unwrap().len() - 1).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&0u32.to_le_bytes()).unwrap();
        drop(file);
        for (rank, block) in [(999, 15), (0, 0)] {
            let error = store.terms(&[rank]).unwrap_err();
            let want = format!("block {block} of the build's term block store is corrupt");
            assert!(
                matches!(&error, VortexRdfError::Deserialization(m) if *m == want),
                "{error}"
            );
        }
    }

    /// A rank past the store's terms, which only a corrupt spill record
    /// names, is a `Deserialization` error.
    #[test]
    fn a_rank_past_the_terms_is_refused() {
        let terms = terms();
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_of(dir.path(), &terms);
        let error = store.terms(&[3, 1_000]).unwrap_err();
        assert!(
            matches!(&error, VortexRdfError::Deserialization(m)
                if m == "spill record names term rank 1000, past the 1000 terms"),
            "{error}"
        );
    }
}
