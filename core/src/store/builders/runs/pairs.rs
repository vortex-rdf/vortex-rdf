//! The predicate-object pair runs of the out-of-core build: each quad's
//! `(p, o)` ranks, spilled sorted and each pair once ([`PairSpiller`]), then
//! merged back in order, each distinct pair once ([`PairRuns::merger`]), so a
//! predicate's distinct objects number as its pairs do.

use std::path::{Path, PathBuf};

use super::{
    Rank, RankWidth, RecordReader, RecordWriter, RunMerger, RunRead, merge_pass, pre_merge,
    read_ranks, write_ranks,
};
use crate::error::Result;

/// External sort of a build's `(p, o)` rank pairs: buffers up to `capacity`
/// pairs, and each time the buffer fills, sorts it and drops its repeats,
/// spilling it as `pairs_run_N.bin` only when that leaves it more than half
/// full, so pairs that repeat often never reach the disk. A run's ranks are
/// at the build's width.
pub(crate) struct PairSpiller {
    dir: PathBuf,
    capacity: usize,
    width: RankWidth,
    buf: Vec<[Rank; 2]>,
    run_paths: Vec<PathBuf>,
}

impl PairSpiller {
    /// Runs of up to `capacity` pairs (at least two, so a compacted buffer
    /// that spills holds more than one) under `dir`, ranks stored at `width`.
    pub(crate) fn new(dir: &Path, capacity: usize, width: RankWidth) -> Self {
        let capacity = capacity.max(2);
        Self {
            dir: dir.to_path_buf(),
            capacity,
            width,
            buf: Vec::with_capacity(capacity.min(4096)),
            run_paths: Vec::new(),
        }
    }

    /// Add one pair, first compacting a full buffer, and spilling it when
    /// compacting left it more than half full.
    #[inline]
    pub(crate) fn push(&mut self, pair: [Rank; 2]) -> Result<()> {
        if self.buf.len() == self.capacity {
            self.compact();
            if self.buf.len() > self.capacity / 2 {
                self.flush_run()?;
            }
        }
        self.buf.push(pair);
        Ok(())
    }

    /// The buffer sorted, each pair once.
    fn compact(&mut self) {
        self.buf.sort_unstable();
        self.buf.dedup();
    }

    /// Spill the buffer, compacted already, as the next run.
    fn flush_run(&mut self) -> Result<()> {
        let path = self
            .dir
            .join(format!("pairs_run_{}.bin", self.run_paths.len()));
        let mut writer = RecordWriter::create(&path)?;
        let mut record = [0u8; 2 * RankWidth::Eight.bytes()];
        let record = &mut record[..2 * self.width.bytes()];
        for pair in &self.buf {
            write_ranks(pair, self.width, record)?;
            writer.write(record)?;
        }
        writer.finish()?;
        log::debug!(
            "[PairSpiller] Wrote sorted run {} ({} pairs)",
            self.run_paths.len(),
            self.buf.len()
        );
        self.run_paths.push(path);
        self.buf.clear();
        Ok(())
    }

    /// The pairs: when nothing spilled, the buffer compacted, the single
    /// in-memory run; else every run, the last buffer spilled too, those past
    /// `fan_in` pre-merged ([`pre_merge`]) into `pairs_merged_N.bin` until
    /// `fan_in` remain.
    pub(crate) fn finish(mut self, fan_in: usize) -> Result<PairRuns> {
        self.compact();
        if self.run_paths.is_empty() {
            return Ok(PairRuns::Memory(self.buf));
        }
        if !self.buf.is_empty() {
            self.flush_run()?;
        }
        let Self {
            dir,
            width,
            run_paths: mut runs,
            ..
        } = self;
        let mut passes = 0;
        pre_merge(&mut runs, fan_in, |inputs| {
            let out = dir.join(format!("pairs_merged_{passes}.bin"));
            passes += 1;
            let readers = inputs
                .iter()
                .map(|run| PairRunReader::open(run, width))
                .collect::<Result<_>>()?;
            let paths: Vec<&Path> = inputs.iter().map(PathBuf::as_path).collect();
            merge_pass(readers, &paths, &out, 2 * width.bytes(), |pair, record| {
                write_ranks(pair, width, record)
            })?;
            Ok(out)
        })?;
        Ok(PairRuns::Spilled { runs, width })
    }
}

/// A build's pair runs, before their merge is opened.
pub(crate) enum PairRuns {
    /// Nothing spilled: the pairs, sorted, each once.
    Memory(Vec<[Rank; 2]>),
    /// At most the fan-in's runs on disk, ranks at `width`.
    Spilled {
        runs: Vec<PathBuf>,
        width: RankWidth,
    },
}

impl PairRuns {
    /// A merge of the runs yielding each distinct pair once, in order; it
    /// opens the run files.
    pub(crate) fn merger(self) -> Result<RunMerger<PairRunReader>> {
        let runs = match self {
            PairRuns::Memory(pairs) => vec![PairRunReader::Memory(pairs.into_iter())],
            PairRuns::Spilled { runs, width } => runs
                .iter()
                .map(|run| PairRunReader::open(run, width))
                .collect::<Result<_>>()?,
        };
        RunMerger::new(runs)
    }
}

/// One pair run read back.
pub(crate) enum PairRunReader {
    Memory(std::vec::IntoIter<[Rank; 2]>),
    File {
        reader: RecordReader,
        width: RankWidth,
    },
}

impl PairRunReader {
    /// The run at `path`, its ranks at `width`.
    fn open(path: &Path, width: RankWidth) -> Result<Self> {
        Ok(PairRunReader::File {
            reader: RecordReader::open(path)?,
            width,
        })
    }
}

impl RunRead for PairRunReader {
    type Item = [Rank; 2];

    #[inline]
    fn next(&mut self) -> Result<Option<[Rank; 2]>> {
        match self {
            PairRunReader::Memory(pairs) => Ok(pairs.next()),
            PairRunReader::File { reader, width } => {
                let mut record = [0u8; 2 * RankWidth::Eight.bytes()];
                let record = &mut record[..2 * width.bytes()];
                if !reader.read(record, "pair")? {
                    return Ok(None);
                }
                Ok(Some(read_ranks(record, *width)))
            }
        }
    }
}
