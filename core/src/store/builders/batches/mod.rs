//! A build's batches of terms. The interner holds one batch within the
//! term share of the build's budget (`MemoryPlan::term_share`); a full batch
//! closes ([`Batches::close`]) into files under the build's run directory
//! (its distinct terms in the build's order, `terms_{b}.bin`; each id's rank among
//! them, `rank_of_{b}.bin`; the runs of its quads' ids) and the interner
//! starts over. A build that never closes a batch takes the single-batch
//! path; one that closes any freezes them together ([`Batches::freeze`]):
//! their term files merge into global ranks
//! ([`merge_terms`](term_merge::merge_terms)) as the terms are written
//! where the layout reads them, the Dictionary layout's dictionary windows
//! spilled or the string layouts' [block store](blocks), then each batch's
//! runs are rewritten in those ranks
//! ([`rewrite_batch`](rewrite::rewrite_batch)).

use std::any::Any;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::BuildSizes;
use super::interner::{TermInterner, TermOrder};
use super::runs::{
    QuadRunFile, QuadRuns, QuadSpiller, RankTable, RankWidth, RecordWriter, SpilledQuads,
};
use super::spill::TempRunsGuard;
use crate::error::{Result, VortexRdfError};
use crate::observe::observe;
use crate::store::layouts::LayoutStrategy;
use crate::store::layouts::dictionary::sample::TermSample;
use crate::store::layouts::dictionary::spilled::{SpillWindows, SpilledDictionary};
use crate::store::layouts::dictionary::storage::DICT_CHUNK_ROWS;
use crate::store::layouts::dictionary::windows::WindowBuilder;

mod blocks;
mod rewrite;
mod term_merge;

pub(crate) use blocks::BlockStore;
use blocks::BlockStoreWriter;
use rewrite::rewrite_batch;
use term_merge::{GlobalRanks, merge_terms};

/// The most terms a batch holds before it closes: a quad brings at most four
/// new terms, so a batch closed after the quad that passes this limit
/// numbers every id within a `u32`.
pub(crate) const MAX_BATCH_TERMS: usize = u32::MAX as usize - 4;

/// Whether a batch closes after a quad: its estimated `cost` has reached the
/// term `share`, or its `terms` are past [`MAX_BATCH_TERMS`].
pub(crate) fn batch_full(cost: u64, share: u64, terms: usize) -> bool {
    cost >= share || terms > MAX_BATCH_TERMS
}

/// The length prefix of a spilled term's record: a term past `u32::MAX`
/// bytes is a `Serialization` error.
pub(crate) fn term_record_len(len: usize) -> Result<u32> {
    u32::try_from(len).map_err(|_| {
        VortexRdfError::Serialization(format!(
            "a term of {len} bytes is past the 4 GiB a spilled term holds"
        ))
    })
}

/// A closed batch: how many distinct terms it held, and its quad runs by
/// index ([`QuadSpiller::close_batch`]).
pub(crate) struct ClosedBatch {
    pub(crate) terms: usize,
    pub(crate) runs: Range<usize>,
}

/// A build of several batches, frozen: its terms, its quads as runs of
/// global ranks, and the width those ranks spill at.
pub(crate) struct FrozenBatches {
    pub(crate) terms: BatchTerms,
    pub(crate) runs: QuadRuns,
    pub(crate) width: RankWidth,
}

/// The terms of a build of several batches, every batch's in the build's
/// one order, the rank of each its place in that order.
pub(crate) enum BatchTerms {
    /// The Dictionary layout's term dictionary, its windows spilled.
    Dictionary(Arc<SpilledDictionary>),
    /// The string layouts' terms, in the block store their ranks are
    /// spelled back from.
    Blocks(BlockStore),
}

impl BatchTerms {
    /// The terms of the `closed` batches under `dir`, merged into the one
    /// order `target` reads them in (the dictionary's for its windows, byte
    /// order for the block store) `fan_in` runs at a time and written where
    /// it says, kept as long as `keep` is; beside them, each batch's terms'
    /// global ranks.
    fn merge(
        target: MergeTarget,
        dir: &Path,
        closed: &[ClosedBatch],
        fan_in: usize,
        keep: Arc<dyn Any + Send + Sync>,
    ) -> Result<(Self, GlobalRanks)> {
        match target {
            MergeTarget::Dictionary => {
                let spill = SpillWindows::create(&dir.join("dict_windows.bin"))?;
                let mut windows = WindowBuilder::new(DICT_CHUNK_ROWS, spill);
                let order = TermOrder::Dictionary;
                let ranks = merge_terms(dir, closed, fan_in, order, &mut windows)?;
                let (spill, built) = windows.finish()?;
                let dict = SpilledDictionary::from_spill(spill, built, keep)?;
                Ok((BatchTerms::Dictionary(Arc::new(dict)), ranks))
            }
            MergeTarget::Blocks(sample) => {
                let compressor = sample.train()?;
                drop(sample);
                let mut blocks = BlockStoreWriter::create(dir, compressor)?;
                let ranks = merge_terms(dir, closed, fan_in, TermOrder::Bytes, &mut blocks)?;
                Ok((BatchTerms::Blocks(blocks.finish(keep)?), ranks))
            }
        }
    }
}

/// Where a build's merged terms are written, by its layout, and what its
/// batches gather for them as they close.
enum MergeTarget {
    /// The Dictionary layout's dictionary windows, each compressed with a
    /// symbol table trained on its own terms: the batches gather nothing.
    Dictionary,
    /// The string layouts' block store, compressed with one symbol table
    /// trained on the sample of every term the batches held, each folded in
    /// as it closes.
    Blocks(TermSample),
}

/// The batches a build has closed, their files under `dir`, and what their
/// terms are merged into ([`MergeTarget`]).
pub(crate) struct Batches {
    dir: PathBuf,
    closed: Vec<ClosedBatch>,
    target: MergeTarget,
}

impl Batches {
    /// No batch closed yet; their files go under `dir`, and their terms
    /// merge where `layout` reads them.
    pub(crate) fn new(dir: &Path, layout: LayoutStrategy) -> Self {
        let target = match layout {
            LayoutStrategy::Dictionary => MergeTarget::Dictionary,
            LayoutStrategy::Default | LayoutStrategy::TypedObject => {
                MergeTarget::Blocks(TermSample::new())
            }
        };
        Self {
            dir: dir.to_path_buf(),
            closed: Vec::new(),
            target,
        }
    }

    /// Whether no batch has closed: the build is still single-batch.
    pub(crate) fn is_empty(&self) -> bool {
        self.closed.is_empty()
    }

    /// Close the batch `terms` holds: its quads' last run spilled
    /// ([`QuadSpiller::close_batch`]), its terms written in the build's
    /// order, each as a little-endian `u32` length and its bytes, beside each id's rank
    /// as a little-endian `u32` in id order, its terms folded into the
    /// block store's sample for a string layout, and `terms` cleared for the
    /// next batch.
    pub(crate) fn close(
        &mut self,
        terms: &mut TermInterner,
        spiller: &mut QuadSpiller,
    ) -> Result<()> {
        let runs = spiller.close_batch(terms)?;
        let batch = self.closed.len();
        let order = terms.sorted_ids();

        let mut file = RecordWriter::create(&self.dir.join(format!("terms_{batch}.bin")))?;
        for &id in &order {
            let term = terms.term(id);
            file.write(&term_record_len(term.len())?.to_le_bytes())?;
            file.write(term.as_bytes())?;
        }
        file.finish()?;

        // A batch's ids fit a `u32`, and so do its ranks.
        let mut rank_of = vec![0u32; order.len()];
        for (rank, &id) in order.iter().enumerate() {
            rank_of[id as usize] = rank as u32;
        }
        let mut file = RecordWriter::create(&self.dir.join(format!("rank_of_{batch}.bin")))?;
        for rank in rank_of {
            file.write(&rank.to_le_bytes())?;
        }
        file.finish()?;

        if let MergeTarget::Blocks(sample) = &mut self.target {
            sample.absorb(order.iter().map(|&id| terms.term(id)));
        }
        observe!(BatchClosed { terms: order.len() });
        self.closed.push(ClosedBatch {
            terms: order.len(),
            runs,
        });
        terms.clear();
        Ok(())
    }

    /// Freeze a build that closed a batch: the open batch, if `terms` holds
    /// any, closed too; then every batch's terms merged into the build's
    /// one order and written where the layout reads them ([`BatchTerms::merge`]), beside
    /// the runs and kept as long as `guard`; then each batch's runs
    /// rewritten as global ranks at the width the distinct terms take, and
    /// pre-merged down to `sizes.fan_in` runs.
    pub(crate) fn freeze(
        mut self,
        mut terms: TermInterner,
        mut spiller: QuadSpiller,
        sizes: BuildSizes,
        guard: &Arc<TempRunsGuard>,
    ) -> Result<FrozenBatches> {
        if terms.len() > 0 {
            self.close(&mut terms, &mut spiller)?;
        }
        drop(terms);
        let id_runs = spiller.into_runs();
        let Batches {
            dir,
            closed,
            target,
        } = self;

        let keep: Arc<dyn Any + Send + Sync> = guard.clone();
        let (batch_terms, ranks) = BatchTerms::merge(target, &dir, &closed, sizes.fan_in, keep)?;

        // Every run that stores ranks from here on stores them at this width.
        let width = RankWidth::for_terms(ranks.len);
        let mut next = 0;
        let mut runs = Vec::with_capacity(id_runs.len());
        for (b, batch) in closed.iter().enumerate() {
            let rewritten = rewrite_batch(
                &dir,
                b,
                &id_runs[batch.runs.clone()],
                &ranks,
                width,
                &mut next,
            )?;
            runs.extend(rewritten.into_iter().map(QuadRunFile::Ranks));
        }
        ranks.delete()?;
        let runs = SpilledQuads::Spilled { dir, runs }.ranked(
            RankTable::default(),
            width,
            sizes.fan_in,
        )?;
        Ok(FrozenBatches {
            terms: batch_terms,
            runs,
            width,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::{Event, Recorder};
    use crate::store::RawQuad;

    /// The terms of a batch's term file, in file order.
    fn read_terms(path: &Path) -> Vec<String> {
        let bytes = std::fs::read(path).unwrap();
        let mut rest = bytes.as_slice();
        let mut terms = Vec::new();
        while !rest.is_empty() {
            let (len, tail) = rest.split_at(4);
            let len = u32::from_le_bytes(len.try_into().unwrap()) as usize;
            let (term, tail) = tail.split_at(len);
            terms.push(String::from_utf8(term.to_vec()).unwrap());
            rest = tail;
        }
        terms
    }

    /// The `u32`s of a batch's rank file, in file order.
    fn read_ranks(path: &Path) -> Vec<u32> {
        let bytes = std::fs::read(path).unwrap();
        let (words, _) = bytes.as_chunks::<4>();
        words.iter().map(|&word| u32::from_le_bytes(word)).collect()
    }

    /// The quads of a run file, as ids.
    fn read_run(path: &Path) -> Vec<[u32; 4]> {
        let bytes = std::fs::read(path).unwrap();
        let (records, _) = bytes.as_chunks::<16>();
        records
            .iter()
            .map(|record| {
                let (words, _) = record.as_chunks::<4>();
                std::array::from_fn(|i| u32::from_le_bytes(words[i]))
            })
            .collect()
    }

    fn quad(s: &str, p: &str, o: &str, g: &str) -> RawQuad {
        RawQuad {
            s: s.into(),
            p: p.into(),
            o: o.into(),
            g: g.into(),
        }
    }

    /// Intern and push `quads` into the open batch.
    fn ingest(quads: &[RawQuad], terms: &mut TermInterner, spiller: &mut QuadSpiller) {
        for quad in quads {
            let ids = terms.intern_quad(quad.clone());
            spiller.push(ids, terms).unwrap();
        }
    }

    #[test]
    fn a_batch_is_full_at_its_share_or_its_id_limit() {
        let share = 1_000;
        assert!(!batch_full(share - 1, share, 0));
        assert!(batch_full(share, share, 0));
        assert!(!batch_full(0, share, MAX_BATCH_TERMS));
        assert!(batch_full(0, share, MAX_BATCH_TERMS + 1));
        // A quad brings at most four terms, so a batch past the limit by
        // one quad still numbers its ids within a `u32`.
        assert!(MAX_BATCH_TERMS + 4 <= u32::MAX as usize);
    }

    /// The terms a string-layout build's block store is trained on: the
    /// sample its batches gathered as they closed.
    fn sampled(batches: &Batches) -> Vec<&str> {
        match &batches.target {
            MergeTarget::Blocks(sample) => sample.byte_ordered(),
            MergeTarget::Dictionary => panic!("a dictionary build gathers no sample"),
        }
    }

    /// Closing a batch flushes its last run, writes its distinct terms in
    /// byte order and each id's rank in id order, folds its terms into the
    /// block store's sample and empties the interner for the next batch.
    #[test]
    fn a_closed_batch_spills_its_terms_sorted_and_its_ranks_by_id() {
        let dir = tempfile::tempdir().unwrap();
        let mut batches = Batches::new(dir.path(), LayoutStrategy::Default);
        assert!(batches.is_empty());
        let mut terms = TermInterner::new(TermOrder::Bytes);
        let mut spiller = QuadSpiller::new(dir.path(), 100);
        // Ids by arrival: c 0, a 1, b 2, é 3.
        ingest(
            &[quad("c", "a", "b", "é"), quad("a", "a", "c", "é")],
            &mut terms,
            &mut spiller,
        );
        let rec = Recorder::start();
        batches.close(&mut terms, &mut spiller).unwrap();

        assert_eq!(
            read_terms(&dir.path().join("terms_0.bin")),
            ["a", "b", "c", "é"]
        );
        assert_eq!(read_ranks(&dir.path().join("rank_of_0.bin")), [2, 0, 1, 3]);
        // The batch's one run, flushed though not full, sorted in its terms'
        // order: (a, a, c, é) before (c, a, b, é).
        assert_eq!(
            read_run(&dir.path().join("quads_run_0.bin")),
            [[1, 1, 0, 3], [0, 1, 2, 3]]
        );
        assert!(!batches.is_empty());
        assert_eq!(batches.closed.len(), 1);
        assert_eq!(batches.closed[0].terms, 4);
        assert_eq!(batches.closed[0].runs, 0..1);
        assert_eq!(terms.len(), 0);
        assert_eq!(sampled(&batches), ["a", "b", "c", "é"]);
        assert_eq!(rec.count(&Event::BatchClosed { terms: 4 }), 1);
    }

    /// Each batch owns the runs written since the one before it closed, its
    /// files numbered after it, and its ids start again from 0.
    #[test]
    fn each_batch_owns_the_runs_written_since_the_last_close() {
        let dir = tempfile::tempdir().unwrap();
        let mut batches = Batches::new(dir.path(), LayoutStrategy::Default);
        let mut terms = TermInterner::new(TermOrder::Bytes);
        // Runs of one quad: three quads cut two runs as they are pushed and
        // a third as their batch closes.
        let mut spiller = QuadSpiller::new(dir.path(), 1);
        let first = [
            quad("<x>", "<p>", "<y>", ""),
            quad("<y>", "<p>", "<x>", ""),
            quad("<z>", "<p>", "<x>", ""),
        ];
        ingest(&first, &mut terms, &mut spiller);
        batches.close(&mut terms, &mut spiller).unwrap();
        ingest(&[quad("<y>", "<q>", "<w>", "")], &mut terms, &mut spiller);
        assert_eq!(terms.intern("<y>".into()), 0, "ids start again");
        batches.close(&mut terms, &mut spiller).unwrap();

        let owned: Vec<_> = batches
            .closed
            .iter()
            .map(|batch| (batch.terms, batch.runs.clone()))
            .collect();
        assert_eq!(owned, [(5, 0..3), (4, 3..4)]);
        assert_eq!(
            read_terms(&dir.path().join("terms_1.bin")),
            ["", "<q>", "<w>", "<y>"]
        );
        assert_eq!(read_ranks(&dir.path().join("rank_of_1.bin")), [3, 1, 2, 0]);
        assert_eq!(
            sampled(&batches),
            ["", "<p>", "<q>", "<w>", "<x>", "<y>", "<z>"]
        );
    }

    #[test]
    fn a_term_past_four_gib_is_refused_its_record() {
        assert_eq!(term_record_len(7).unwrap(), 7);
        assert_eq!(term_record_len(u32::MAX as usize).unwrap(), u32::MAX);
        let error = term_record_len(u32::MAX as usize + 1).unwrap_err();
        assert!(
            matches!(&error, VortexRdfError::Serialization(m)
                if m == "a term of 4294967296 bytes is past the 4 GiB a spilled term holds"),
            "{error}"
        );
    }
}
