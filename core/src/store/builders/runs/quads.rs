//! The quad runs of the out-of-core build: ingest spills sorted runs of
//! term ids ([`QuadSpiller`]), the freeze ranks them and pre-merges those
//! past the fan-in ([`SpilledQuads::ranked`]), and every pass over the quads
//! after it merges them back as ranks ([`QuadRuns`]).

use std::cmp::Ordering;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{
    Rank, RankWidth, RecordReader, RecordWriter, RunMerger, RunRead, le_u32, merge_pass, pre_merge,
    read_ranks, write_ranks,
};
use crate::error::{Result, VortexRdfError};
use crate::store::builders::interner::TermInterner;
use crate::store::builders::spill::make_run_dir;

/// Bytes of a quad record: four `u32` term ids.
pub(crate) const QUAD_RECORD_BYTES: usize = 16;

/// A build's id → rank table ([`FrozenTerms::rank_of`]), shared by every
/// reader of its quad runs, the table moved in rather than copied.
///
/// [`FrozenTerms::rank_of`]: crate::store::builders::interner::FrozenTerms::rank_of
pub(crate) type RankTable = Arc<Vec<u32>>;

/// Four `u32`s, little-endian, into the first 16 bytes of `out`.
fn write_u32s(values: &[u32; 4], out: &mut [u8]) {
    let (slots, _) = out.as_chunks_mut::<4>();
    for (value, slot) in values.iter().zip(slots) {
        *slot = value.to_le_bytes();
    }
}

/// The four little-endian `u32`s at the start of `bytes`.
pub(crate) fn read_u32s(bytes: &[u8]) -> [u32; 4] {
    [
        le_u32(&bytes[0..]),
        le_u32(&bytes[4..]),
        le_u32(&bytes[8..]),
        le_u32(&bytes[12..]),
    ]
}

/// External sort of a build's quads as term ids: buffers up to `capacity`
/// quads, and spills each full buffer sorted in its terms' order, each quad
/// once, as `quads_run_N.bin`.
pub(crate) struct QuadSpiller {
    dir: PathBuf,
    capacity: usize,
    buf: Vec<[u32; 4]>,
    run_paths: Vec<PathBuf>,
    /// The first run of the open batch of terms.
    batch_start: usize,
    /// Scratch for sorting a buffer, two `u32`s per interned term: the rank
    /// of each term the buffer holds among the buffer's terms, and the sort
    /// that last saw each term, so no slot is cleared between sorts.
    ranks: Vec<u32>,
    seen: Vec<u32>,
    sorts: u32,
}

impl QuadSpiller {
    /// Runs of up to `capacity` quads (at least one) under `dir`, which the
    /// first run makes ([`make_run_dir`]).
    pub(crate) fn new(dir: &Path, capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            dir: dir.to_path_buf(),
            capacity,
            buf: Vec::with_capacity(capacity.min(4096)),
            run_paths: Vec::new(),
            batch_start: 0,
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
        // Ranks pay off for at most half the quads' worth of distinct ids:
        // the collection stops at one more, and the run is compared term by
        // term instead.
        let most = self.buf.len() / 2;
        let mut distinct: Vec<u32> = Vec::with_capacity(most + 1);
        for &id in self.buf.iter().flatten() {
            let slot = &mut self.seen[id as usize];
            if *slot != sort {
                *slot = sort;
                distinct.push(id);
                if distinct.len() > most {
                    break;
                }
            }
        }
        if distinct.len() > most {
            self.buf.sort_unstable_by(|a, b| {
                a.iter()
                    .zip(b)
                    .find(|(x, y)| x != y)
                    .map_or(Ordering::Equal, |(&x, &y)| terms.cmp_terms(x, y))
            });
            self.buf.dedup();
            return;
        }
        terms.sort_ids(&mut distinct);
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
        if self.run_paths.is_empty() {
            make_run_dir(&self.dir)?;
        }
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

    /// Close the batch of terms the buffered ids came from: the buffer, if
    /// it holds a quad, spills as a run though not full, so no run mixes two
    /// batches' ids. The runs written since the last close, by index.
    pub(crate) fn close_batch(&mut self, terms: &TermInterner) -> Result<Range<usize>> {
        if !self.buf.is_empty() {
            self.flush_run(terms)?;
        }
        let runs = self.batch_start..self.run_paths.len();
        self.batch_start = self.run_paths.len();
        Ok(runs)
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
            runs: self.run_paths.into_iter().map(QuadRunFile::Ids).collect(),
        })
    }

    /// The runs of a build whose batches have all closed
    /// ([`close_batch`](Self::close_batch)), oldest first: runs of each
    /// batch's own ids, the buffer empty.
    pub(crate) fn into_runs(self) -> Vec<PathBuf> {
        debug_assert!(self.buf.is_empty(), "every batch closed");
        self.run_paths
    }
}

/// A build's quads once ingested, before its terms are ranked.
pub(crate) enum SpilledQuads {
    /// Nothing spilled: the spiller's buffer of ids, unsorted.
    Memory(Vec<[u32; 4]>),
    /// Sorted runs under `dir`, oldest first: the id runs a [`QuadSpiller`]
    /// wrote, or a build of several batches' runs, rewritten as ranks.
    Spilled {
        dir: PathBuf,
        runs: Vec<QuadRunFile>,
    },
}

impl SpilledQuads {
    /// How many runs: the files written, or the one buffer.
    pub(crate) fn run_count(&self) -> usize {
        match self {
            SpilledQuads::Memory(_) => 1,
            SpilledQuads::Spilled { runs, .. } => runs.len(),
        }
    }

    /// The runs under the ranks `rank_of` gives the build's terms: an
    /// in-memory run's ids replaced by their ranks, then sorted and each quad
    /// kept once, integers alone compared, the terms' order being the ranks';
    /// spilled id runs' ids mapped as they are read back, and runs of ranks
    /// read at `width`. Past `fan_in` spilled runs, the oldest are pre-merged
    /// first ([`pre_merge`]), into runs of ranks at `width`
    /// (`quads_merged_N.bin`), until `fan_in` remain.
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
            SpilledQuads::Spilled { dir, mut runs } => {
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
/// reader maps to their ranks; or ranks at the build's width, as a
/// pre-merge pass wrote it or as a build of several batches rewrote a
/// batch's run.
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
    /// runs, read back through `rank_of`, and runs of ranks at `width`.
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
    /// A run of ranks at `width`: pre-merged, or a batch's run rewritten.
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

    #[inline]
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
