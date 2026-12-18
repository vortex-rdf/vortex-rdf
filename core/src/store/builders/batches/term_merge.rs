//! The global term merge of a build of several batches (#224). Each closed
//! batch spilled its distinct terms in byte order (`terms_{b}.bin`); the
//! merge reads them back in one byte order, hands each distinct term to a
//! sink once (the dictionary's window builder), and records the global rank
//! it gave the term for every batch that held it (`granks.bin`), so each
//! batch's runs of ids can be rewritten as runs of global ranks
//! ([`rewrite_batch`](super::rewrite::rewrite_batch)).
//!
//! Like every merge of the build it reads at most the fan-in's runs at
//! once: past that many batches, the oldest term files pre-merge
//! ([`pre_merge`]) into `terms_merged_{n}.bin`, whose records carry each
//! term's origin, repeats kept. Every term file is deleted once its pass
//! ends.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::collections::binary_heap::PeekMut;
use std::fs::File;
use std::io::{BufReader, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};

use super::{ClosedBatch, term_record_len};
use crate::error::{Result, VortexRdfError};
use crate::observe::observe;
use crate::store::builders::runs::{RecordReader, RecordWriter, pre_merge};
use crate::store::builders::spill::{spill_io_error, spill_open_error};
use crate::store::layouts::dictionary::windows::{WindowBuilder, WindowSink};

/// Bytes of a global rank in `granks.bin`.
const GRANK_BYTES: u64 = size_of::<u64>() as u64;

/// What the ranks waiting to be written to `granks.bin` take over every
/// batch, shared out: each batch's buffer holds its part within
/// [`MIN_GRANKS`] and [`MAX_GRANKS`] ranks, so past 2,048 batches each holds
/// its 512-byte least and they grow by that a batch, beside the 32 bytes of
/// counts the writer keeps a batch. The merge runs at the freeze, out of
/// the term share the batches' interner leaves: its least, 64 MiB, holds
/// the buffers of over 120,000 batches.
const GRANKS_BUFFER_BYTES: usize = 1 << 20;

/// The fewest ranks a batch's buffer holds before it is written.
const MIN_GRANKS: usize = 64;

/// The most ranks a batch's buffer holds before it is written.
const MAX_GRANKS: usize = 8_192;

/// The bytes a run reader's term buffer keeps between terms: a run read
/// buffer's ([`RecordReader`]'s), so a merge's heads hold no more than its
/// readers do, besides the terms they hold now.
const KEPT_TERM_BYTES: usize = 8 << 10;

/// Where the merge sends each distinct term, in byte order, once.
pub(crate) trait TermSink {
    fn push(&mut self, term: &str) -> Result<()>;
}

impl<S: WindowSink> TermSink for WindowBuilder<S> {
    fn push(&mut self, term: &str) -> Result<()> {
        WindowBuilder::push(self, term)
    }
}

/// Where a term came from: its batch, and its place among the batch's
/// terms in byte order (its rank within the batch).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Origin {
    batch: u32,
    position: u32,
}

/// One sorted run of terms: a batch's term file, each term's origin its
/// batch and its place in the file, or a pre-merged run, each term's origin
/// written after it.
enum TermRun {
    Batch { batch: u32, path: PathBuf },
    Merged(PathBuf),
}

impl TermRun {
    fn path(&self) -> &Path {
        match self {
            TermRun::Batch { path, .. } | TermRun::Merged(path) => path,
        }
    }

    fn open(&self) -> Result<TermRunReader> {
        Ok(TermRunReader {
            reader: RecordReader::open(self.path())?,
            batch: match self {
                TermRun::Batch { batch, .. } => Some(*batch),
                TermRun::Merged(_) => None,
            },
            next: 0,
        })
    }
}

/// A term run read in order.
struct TermRunReader {
    reader: RecordReader,
    /// The batch a batch's term file holds the terms of; `None` for a
    /// pre-merged run, whose records name their origins.
    batch: Option<u32>,
    /// The place of the next term in a batch's term file.
    next: u32,
}

impl TermRunReader {
    /// The run's next term, read into `term`, and its origin; `None` once
    /// the run ends. A run that ends inside a record is corrupt: a
    /// `Deserialization` error. A buffer a longer term grew past
    /// [`KEPT_TERM_BYTES`] shrinks back to it for a term that fits.
    fn next(&mut self, term: &mut Vec<u8>) -> Result<Option<Origin>> {
        let mut len = [0u8; 4];
        if !self.reader.read(&mut len, "term length")? {
            return Ok(None);
        }
        let len = u32::from_le_bytes(len) as usize;
        term.clear();
        if len <= KEPT_TERM_BYTES {
            term.shrink_to(KEPT_TERM_BYTES);
        }
        term.resize(len, 0);
        // An empty term (the default graph) has no bytes to read, and a read
        // of none reports the run's end.
        if !term.is_empty() && !self.reader.read(term, "term")? {
            return Err(cut_short("term"));
        }
        let origin = match self.batch {
            Some(batch) => {
                let position = self.next;
                self.next += 1;
                Origin { batch, position }
            }
            None => {
                let mut tail = [0u8; 8];
                if !self.reader.read(&mut tail, "term origin")? {
                    return Err(cut_short("term origin"));
                }
                let word = |at: usize| u32::from_le_bytes(tail[at..at + 4].try_into().unwrap());
                Origin {
                    batch: word(0),
                    position: word(4),
                }
            }
        };
        Ok(Some(origin))
    }
}

/// The error of a term run that ends inside a record.
fn cut_short(what: &str) -> VortexRdfError {
    VortexRdfError::Deserialization(format!("Unexpected EOF while reading spill record {what}"))
}

/// A run's head in a term merge: its term, the term's origin, and the run.
struct Head {
    term: Vec<u8>,
    origin: Origin,
    run: usize,
}

impl Eq for Head {}
impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.term == other.term && self.origin == other.origin
    }
}
/// By term, then origin, both reversed so `BinaryHeap` pops the least.
impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        (other.term.as_slice(), other.origin).cmp(&(self.term.as_slice(), self.origin))
    }
}
impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A K-way merge of term runs: every term of every run, repeats kept, in
/// byte order, a term's origins in batch order. Each head's buffer is read
/// into again once its term is visited, so the merge allocates nothing a
/// term.
struct TermMerger {
    readers: Vec<TermRunReader>,
    heap: BinaryHeap<Head>,
}

impl TermMerger {
    fn open(runs: &[TermRun]) -> Result<Self> {
        observe!(MergeOpened(runs.len()));
        let mut readers = runs.iter().map(TermRun::open).collect::<Result<Vec<_>>>()?;
        let mut heap = BinaryHeap::with_capacity(readers.len());
        for (run, reader) in readers.iter_mut().enumerate() {
            let mut term = Vec::new();
            if let Some(origin) = reader.next(&mut term)? {
                heap.push(Head { term, origin, run });
            }
        }
        Ok(Self { readers, heap })
    }

    /// Hand the least term and its origin to `visit`, then put its run's
    /// next term in its place: `false` once every run is drained.
    fn next(&mut self, visit: impl FnOnce(&[u8], Origin) -> Result<()>) -> Result<bool> {
        let Some(mut head) = self.heap.peek_mut() else {
            return Ok(false);
        };
        visit(&head.term, head.origin)?;
        let run = head.run;
        match self.readers[run].next(&mut head.term)? {
            // The head sinks to its place when `head` drops.
            Some(origin) => head.origin = origin,
            None => drop(PeekMut::pop(head)),
        }
        Ok(true)
    }
}

/// Delete `runs`, a pass's inputs, once its merge is closed.
fn remove_runs(dir: &Path, runs: &[TermRun]) -> Result<()> {
    for run in runs {
        std::fs::remove_file(run.path()).map_err(|e| spill_io_error(dir, "removal", e))?;
    }
    Ok(())
}

/// One pre-merge pass: `runs` merged into `out`, each term written with its
/// origin, repeats kept; `runs` deleted once it ends.
fn merge_pass(dir: &Path, runs: Vec<TermRun>, out: PathBuf) -> Result<TermRun> {
    let mut merger = TermMerger::open(&runs)?;
    let mut writer = RecordWriter::create(&out)?;
    while merger.next(|term, origin| {
        writer.write(&term_record_len(term.len())?.to_le_bytes())?;
        writer.write(term)?;
        writer.write(&origin.batch.to_le_bytes())?;
        writer.write(&origin.position.to_le_bytes())
    })? {}
    writer.finish()?;
    drop(merger);
    remove_runs(dir, &runs)?;
    log::debug!(
        "[TermMerge] Pre-merged {} term runs into {}",
        runs.len(),
        out.display()
    );
    Ok(TermRun::Merged(out))
}

/// The global ranks a term merge gave each batch's terms, in `granks.bin`:
/// batch `b`'s ranks, one `u64` a term in its byte order, from slot
/// `starts[b]` on.
#[derive(Debug)]
pub(crate) struct GlobalRanks {
    /// The distinct terms of every batch: one past the last rank.
    pub(crate) len: u64,
    pub(crate) granks: PathBuf,
    pub(crate) starts: Vec<u64>,
}

impl GlobalRanks {
    /// The global ranks of batch `batch`'s `terms` terms, in their byte
    /// order: what rank `r` within the batch is among every batch's terms.
    pub(crate) fn granks_of(&self, batch: usize, terms: usize) -> Result<Vec<u64>> {
        let dir = self.granks.parent().unwrap_or(&self.granks);
        let mut file = File::open(&self.granks).map_err(|e| spill_open_error(dir, e))?;
        file.seek(SeekFrom::Start(GRANK_BYTES * self.starts[batch]))
            .map_err(|e| spill_io_error(dir, "read", e))?;
        let mut file = BufReader::new(file);
        let mut ranks = Vec::with_capacity(terms);
        let mut word = [0u8; GRANK_BYTES as usize];
        for _ in 0..terms {
            file.read_exact(&mut word)
                .map_err(|e| spill_io_error(dir, "read", e))?;
            ranks.push(u64::from_le_bytes(word));
        }
        Ok(ranks)
    }

    /// Delete `granks.bin`: every batch's runs are rewritten.
    pub(crate) fn delete(self) -> Result<()> {
        let dir = self.granks.parent().unwrap_or(&self.granks);
        std::fs::remove_file(&self.granks).map_err(|e| spill_io_error(dir, "removal", e))
    }
}

/// The writer of `granks.bin`. The merge meets each batch's terms in their
/// order, so a batch's region fills front to back: each batch's ranks wait
/// in a buffer of their own, written at the region's next slot when full.
struct GranksWriter {
    file: File,
    /// The directory the file is in, for error messages.
    dir: PathBuf,
    /// Each batch's first slot.
    starts: Vec<u64>,
    /// Each batch's terms.
    terms: Vec<u64>,
    /// Each batch's ranks written to the file.
    written: Vec<u64>,
    /// The ranks waiting, `per_batch` slots a batch.
    waiting: Vec<u64>,
    held: Vec<usize>,
    per_batch: usize,
}

impl GranksWriter {
    fn create(path: &Path, batches: &[ClosedBatch]) -> Result<Self> {
        let dir = path.parent().unwrap_or(path).to_path_buf();
        let file = File::create(path).map_err(|e| spill_io_error(&dir, "file creation", e))?;
        let terms: Vec<u64> = batches.iter().map(|batch| batch.terms as u64).collect();
        let starts = terms
            .iter()
            .scan(0u64, |next, &n| {
                let start = *next;
                *next += n;
                Some(start)
            })
            .collect();
        let per_batch = (GRANKS_BUFFER_BYTES / GRANK_BYTES as usize / batches.len().max(1))
            .clamp(MIN_GRANKS, MAX_GRANKS);
        Ok(Self {
            file,
            dir,
            starts,
            written: vec![0; batches.len()],
            waiting: vec![0; per_batch * batches.len()],
            held: vec![0; batches.len()],
            per_batch,
            terms,
        })
    }

    /// Record `rank` as the global rank of the term at `origin`, which must
    /// be its batch's next: a term out of place, or past its batch's terms,
    /// is a corrupt spill file.
    fn record(&mut self, origin: Origin, rank: u64) -> Result<()> {
        let b = origin.batch as usize;
        let next = match (self.written.get(b), self.held.get(b)) {
            (Some(&written), Some(&held)) => written + held as u64,
            _ => {
                return Err(VortexRdfError::Deserialization(format!(
                    "spilled term names batch {b}, past the {} batches",
                    self.terms.len()
                )));
            }
        };
        if u64::from(origin.position) != next || next >= self.terms[b] {
            return Err(VortexRdfError::Deserialization(format!(
                "spilled term of batch {b} is at {}, where its {} terms put {next}",
                origin.position, self.terms[b]
            )));
        }
        self.waiting[b * self.per_batch + self.held[b]] = rank;
        self.held[b] += 1;
        if self.held[b] == self.per_batch {
            self.flush(b)?;
        }
        Ok(())
    }

    /// Write batch `b`'s waiting ranks at its region's next slot.
    fn flush(&mut self, b: usize) -> Result<()> {
        let held = self.held[b];
        if held == 0 {
            return Ok(());
        }
        let waiting = &self.waiting[b * self.per_batch..][..held];
        let mut bytes = Vec::with_capacity(held * GRANK_BYTES as usize);
        for rank in waiting {
            bytes.extend_from_slice(&rank.to_le_bytes());
        }
        let at = GRANK_BYTES * (self.starts[b] + self.written[b]);
        self.file
            .seek(SeekFrom::Start(at))
            .and_then(|_| self.file.write_all(&bytes))
            .map_err(|e| spill_io_error(&self.dir, "write", e))?;
        self.written[b] += held as u64;
        self.held[b] = 0;
        Ok(())
    }

    /// Write every rank still waiting: each batch must have had all of its
    /// terms ranked.
    fn finish(mut self) -> Result<Vec<u64>> {
        for b in 0..self.terms.len() {
            self.flush(b)?;
            if self.written[b] != self.terms[b] {
                return Err(VortexRdfError::Deserialization(format!(
                    "batch {b} spilled {} terms, its term file {}",
                    self.terms[b], self.written[b]
                )));
            }
        }
        Ok(self.starts)
    }
}

/// The last pass: `runs` merged, each distinct term given the next global
/// rank from 0 and pushed to `sink` once, its rank recorded for every
/// origin in `granks.bin`. A term that comes out before the last one, which
/// only a run out of byte order yields, is a corrupt spill file.
fn rank_terms(
    dir: &Path,
    runs: &[TermRun],
    batches: &[ClosedBatch],
    sink: &mut dyn TermSink,
) -> Result<GlobalRanks> {
    let path = dir.join("granks.bin");
    let mut granks = GranksWriter::create(&path, batches)?;
    let mut merger = TermMerger::open(runs)?;
    let mut last = Vec::new();
    let mut len = 0u64;
    while merger.next(|term, origin| {
        let new = len == 0
            || match term.cmp(last.as_slice()) {
                Ordering::Greater => true,
                Ordering::Equal => false,
                Ordering::Less => {
                    return Err(VortexRdfError::Deserialization(
                        "spilled terms are out of byte order".into(),
                    ));
                }
            };
        if new {
            let spelled = std::str::from_utf8(term).map_err(|e| {
                VortexRdfError::Deserialization(format!("spilled term is not UTF-8: {e}"))
            })?;
            sink.push(spelled)?;
            last.clear();
            last.extend_from_slice(term);
            len += 1;
        }
        granks.record(origin, len - 1)
    })? {}
    drop(merger);
    let starts = granks.finish()?;
    Ok(GlobalRanks {
        len,
        granks: path,
        starts,
    })
}

/// Merge the term files of `batches` (`terms_{b}.bin` under `dir`) into
/// one byte order, at most `fan_in` runs at once: each distinct term goes
/// to `sink` once, in order, and each batch's terms get their global ranks
/// ([`GlobalRanks`]). The term files are deleted.
pub(crate) fn merge_terms(
    dir: &Path,
    batches: &[ClosedBatch],
    fan_in: usize,
    sink: &mut dyn TermSink,
) -> Result<GlobalRanks> {
    let mut runs = (0..batches.len())
        .map(|b| {
            let batch = u32::try_from(b).map_err(|_| {
                VortexRdfError::Serialization(format!(
                    "a build of {} batches of terms is past the {} a spill record names",
                    batches.len(),
                    u32::MAX
                ))
            })?;
            let path = dir.join(format!("terms_{b}.bin"));
            Ok(TermRun::Batch { batch, path })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut passes = 0;
    pre_merge(&mut runs, fan_in, |inputs| {
        let out = dir.join(format!("terms_merged_{passes}.bin"));
        passes += 1;
        merge_pass(dir, inputs, out)
    })?;
    let ranks = rank_terms(dir, &runs, batches, sink)?;
    remove_runs(dir, &runs)?;
    log::debug!(
        "[TermMerge] Ranked {} distinct terms of {} batches",
        ranks.len,
        batches.len()
    );
    Ok(ranks)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::{Event, Recorder};
    use crate::store::builders::DEFAULT_FAN_IN;

    impl TermSink for Vec<String> {
        fn push(&mut self, term: &str) -> Result<()> {
            Vec::push(self, term.to_owned());
            Ok(())
        }
    }

    /// Batch `b`'s term file under `dir`, holding `terms` (in byte order),
    /// and the batch closed over it.
    fn write_batch(dir: &Path, b: usize, terms: &[&str]) -> ClosedBatch {
        let mut file = RecordWriter::create(&dir.join(format!("terms_{b}.bin"))).unwrap();
        for term in terms {
            file.write(&(term.len() as u32).to_le_bytes()).unwrap();
            file.write(term.as_bytes()).unwrap();
        }
        file.finish().unwrap();
        ClosedBatch {
            terms: terms.len(),
            runs: 0..0,
        }
    }

    /// Three batches sharing terms, each in byte order, the empty term in
    /// two.
    const BATCHES: [&[&str]; 3] = [
        &["", "\"é\"", "<a>", "<c>"],
        &["\"é\"", "<a>", "<b>", "e"],
        &["", "<b>", "<c>", "z"],
    ];

    /// The union of [`BATCHES`], in byte order: each term's global rank.
    const MERGED: [&str; 7] = ["", "\"é\"", "<a>", "<b>", "<c>", "e", "z"];

    /// A run reader gives back a long term's buffer once a shorter term
    /// follows: it keeps at most [`KEPT_TERM_BYTES`] between terms, so a
    /// merge of many runs never holds a long term's bytes a run.
    #[test]
    fn a_run_reader_gives_back_a_long_terms_buffer() {
        let dir = tempfile::tempdir().unwrap();
        let long = "x".repeat(100 << 10);
        write_batch(dir.path(), 0, &[long.as_str(), "y"]);
        let path = dir.path().join("terms_0.bin");
        let mut reader = TermRun::Batch { batch: 0, path }.open().unwrap();
        let mut term = Vec::new();
        reader.next(&mut term).unwrap();
        assert_eq!(term.len(), 100 << 10);
        reader.next(&mut term).unwrap();
        assert_eq!(term, b"y");
        assert!(term.capacity() <= KEPT_TERM_BYTES, "{}", term.capacity());
    }

    /// Each distinct term reaches the sink once, in byte order, and each
    /// batch's terms read back their global ranks, whether the term files
    /// merge at once or two at a time; no term file is left.
    #[test]
    fn the_merge_ranks_each_distinct_term_once_in_byte_order() {
        for fan_in in [DEFAULT_FAN_IN, 2] {
            let dir = tempfile::tempdir().unwrap();
            let batches: Vec<ClosedBatch> = BATCHES
                .iter()
                .enumerate()
                .map(|(b, terms)| write_batch(dir.path(), b, terms))
                .collect();
            let mut sink = Vec::new();
            let ranks = merge_terms(dir.path(), &batches, fan_in, &mut sink).unwrap();
            assert_eq!(sink, MERGED, "fan-in {fan_in}");
            assert_eq!(ranks.len, 7);
            assert_eq!(ranks.starts, [0, 4, 8]);
            for (b, terms) in BATCHES.iter().enumerate() {
                let want: Vec<u64> = terms
                    .iter()
                    .map(|term| MERGED.iter().position(|t| t == term).unwrap() as u64)
                    .collect();
                assert_eq!(ranks.granks_of(b, terms.len()).unwrap(), want, "batch {b}");
            }
            let mut left: Vec<String> = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            left.sort();
            assert_eq!(left, ["granks.bin"], "fan-in {fan_in}");
            ranks.delete().unwrap();
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        }
    }

    /// Ten batches under a fan-in of two merge two term files at a time,
    /// nine merges in all, and close every file they open.
    #[test]
    fn the_merge_opens_at_most_fan_in_runs() {
        let dir = tempfile::tempdir().unwrap();
        let words: Vec<String> = (0..10).map(|i| format!("<w{i}>")).collect();
        let batches: Vec<ClosedBatch> = (0..10)
            .map(|b| write_batch(dir.path(), b, &["<p>", &words[b]]))
            .collect();
        let rec = Recorder::start();
        let mut sink = Vec::new();
        let ranks = merge_terms(dir.path(), &batches, 2, &mut sink).unwrap();
        assert_eq!(ranks.len, 11);
        let (mut open, mut most) = (0usize, 0usize);
        let mut merges = Vec::new();
        for event in rec.events() {
            match event {
                Event::RunFileOpened => {
                    open += 1;
                    most = most.max(open);
                }
                Event::RunFileClosed => open -= 1,
                Event::MergeOpened(runs) => merges.push(runs),
                _ => {}
            }
        }
        assert_eq!(merges, [2; 9]);
        assert_eq!(most, 2);
        assert_eq!(open, 0);
    }

    /// A term file cut inside a record, or holding more terms than its batch
    /// closed with, fails the merge with a `Deserialization` error.
    #[test]
    fn a_corrupt_term_file_fails_the_merge() {
        let dir = tempfile::tempdir().unwrap();
        let batches = [write_batch(dir.path(), 0, &["<a>", "<b>"])];
        let path = dir.path().join("terms_0.bin");
        let bytes = std::fs::read(&path).unwrap();
        std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        let error = merge_terms(dir.path(), &batches, 2, &mut Vec::new()).unwrap_err();
        assert!(
            matches!(&error, VortexRdfError::Deserialization(m) if m.contains("EOF")),
            "{error}"
        );

        let dir = tempfile::tempdir().unwrap();
        let mut batches = [write_batch(dir.path(), 0, &["<a>", "<b>"])];
        batches[0].terms = 1;
        let error = merge_terms(dir.path(), &batches, 2, &mut Vec::new()).unwrap_err();
        assert!(
            matches!(&error, VortexRdfError::Deserialization(m)
                if m == "spilled term of batch 0 is at 1, where its 1 terms put 1"),
            "{error}"
        );
    }

    /// A term file out of byte order fails the merge with a
    /// `Deserialization` error rather than building a dictionary out of
    /// order.
    #[test]
    fn a_term_file_out_of_byte_order_fails_the_merge() {
        let dir = tempfile::tempdir().unwrap();
        let batches = [
            write_batch(dir.path(), 0, &["<a>", "<c>"]),
            write_batch(dir.path(), 1, &["<d>", "<b>"]),
        ];
        let error = merge_terms(dir.path(), &batches, 2, &mut Vec::new()).unwrap_err();
        assert!(
            matches!(&error, VortexRdfError::Deserialization(m)
                if m == "spilled terms are out of byte order"),
            "{error}"
        );
    }
}
