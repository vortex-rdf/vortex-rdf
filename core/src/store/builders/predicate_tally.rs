//! The out-of-core Dictionary build's predicate counts ([`PredicateStats`]),
//! tallied off its chunk pass. The pass merges every quad once, in
//! `(s, p, o, g)` rank order, so a predicate's rows count as they pass and
//! its distinct subjects as its `(s, p)` pair changes, the pair carried from
//! one batch of the merge to the next. Its distinct objects are its distinct
//! `(p, o)` pairs, which that order scatters: they spill as pair runs
//! ([`PairSpiller`]) and merge once the pass has ended, each distinct pair
//! once, in `p` order.
//!
//! A rank's code is its rank past the dictionary's first code
//! ([`code_of_rank`]), so ranks and codes order alike and the counts come
//! out in code order.

use std::sync::{Arc, Mutex, PoisonError};

use super::runs::{PairSpiller, Rank, RankWidth};
use super::sorted_stream::code_of_rank;
use super::spill::TempRunsGuard;
use super::{BuildSizes, BuiltDict};
use crate::error::{Result, VortexRdfError};
use crate::store::predicate_counts::{PredicateStats, PredicateTally};

/// A chunk pass's predicate counts, shared by the pass, which feeds them,
/// and whatever reads its chunks, which takes them once it has read every
/// chunk. Cloning is shallow.
#[derive(Clone)]
pub(crate) struct ChunkTally(Arc<Mutex<TallyState>>);

enum TallyState {
    /// The pass is merging.
    Counting(Counting),
    /// The merge has ended: every quad was tallied, the objects not yet
    /// counted.
    Drained(Counting),
    /// Counted.
    Counted(Arc<PredicateStats>),
    /// A count failed; the error went to whoever asked.
    Failed,
}

/// What the pass tallies as it merges.
struct Counting {
    /// Each predicate's rows and distinct subjects, by code.
    tally: PredicateTally,
    /// The subject and predicate ranks of the last quad tallied.
    last: Option<[Rank; 2]>,
    /// Each quad's `(p, o)` ranks.
    pairs: PairSpiller,
    dict: BuiltDict,
    fan_in: usize,
    /// Keeps the run directory the pairs spill into while they may be on
    /// disk.
    _runs: Arc<TempRunsGuard>,
}

impl ChunkTally {
    /// A tally of the quads a chunk pass over `dict`'s ranks merges, its
    /// pairs spilled into `runs`' directory in runs of `sizes.run_rows`,
    /// their ranks at `width`, and merged at `sizes.fan_in`.
    pub(crate) fn new(
        runs: Arc<TempRunsGuard>,
        dict: BuiltDict,
        sizes: BuildSizes,
        width: RankWidth,
    ) -> Self {
        let pairs = PairSpiller::new(runs.path(), sizes.run_rows, width);
        Self(Arc::new(Mutex::new(TallyState::Counting(Counting {
            tally: PredicateTally::default(),
            last: None,
            pairs,
            dict,
            fan_in: sizes.fan_in,
            _runs: runs,
        }))))
    }

    /// Tally the merge's next batch of quads, as ranks.
    pub(crate) fn add(&self, quads: &[[Rank; 4]]) -> Result<()> {
        match &mut *self.lock() {
            TallyState::Counting(counting) => counting.add(quads),
            _ => Err(VortexRdfError::Serialization(
                "predicate counts fed quads past the end of their merge".to_owned(),
            )),
        }
    }

    /// The merge has ended: every quad was tallied. Ending it again changes
    /// nothing.
    pub(crate) fn end(&self) {
        let mut state = self.lock();
        *state = match std::mem::replace(&mut *state, TallyState::Failed) {
            TallyState::Counting(counting) => TallyState::Drained(counting),
            ended => ended,
        };
    }

    /// The counts, once the pass has merged every quad: the first call
    /// merges the pairs. Before the merge has ended, a `Serialization`
    /// error: only a reader that stopped short of the last chunk asks then.
    pub(crate) fn counts(&self) -> Result<Arc<PredicateStats>> {
        let mut state = self.lock();
        match std::mem::replace(&mut *state, TallyState::Failed) {
            TallyState::Counted(stats) => {
                *state = TallyState::Counted(Arc::clone(&stats));
                Ok(stats)
            }
            TallyState::Drained(counting) => {
                let stats = Arc::new(counting.finish()?);
                *state = TallyState::Counted(Arc::clone(&stats));
                Ok(stats)
            }
            TallyState::Counting(counting) => {
                *state = TallyState::Counting(counting);
                Err(VortexRdfError::Serialization(
                    "predicate counts asked for before every chunk was read".to_owned(),
                ))
            }
            TallyState::Failed => Err(VortexRdfError::Serialization(
                "predicate counts failed earlier".to_owned(),
            )),
        }
    }

    /// The state, locked. A count that panicked left the state `Failed`.
    fn lock(&self) -> std::sync::MutexGuard<'_, TallyState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Counting {
    fn add(&mut self, quads: &[[Rank; 4]]) -> Result<()> {
        for &[s, p, o, _] in quads {
            let pair_starts = self.last != Some([s, p]);
            self.last = Some([s, p]);
            self.tally
                .add_row(code_of_rank(&self.dict, p)?, pair_starts);
            self.pairs.push([p, o])?;
        }
        Ok(())
    }

    /// The counts: the pairs merged, each distinct pair once, a predicate's
    /// objects its run of pairs.
    fn finish(self) -> Result<PredicateStats> {
        let Self {
            mut tally,
            pairs,
            dict,
            fan_in,
            ..
        } = self;
        let mut merger = pairs.finish(fan_in)?.merger()?;
        let mut run: Option<(Rank, u64)> = None;
        while let Some([p, _]) = merger.next()? {
            match &mut run {
                Some((last, objects)) if *last == p => *objects += 1,
                _ => {
                    if let Some((last, objects)) = run.replace((p, 1)) {
                        tally.add_objects(code_of_rank(&dict, last)?, objects);
                    }
                }
            }
        }
        if let Some((last, objects)) = run {
            tally.add_objects(code_of_rank(&dict, last)?, objects);
        }
        Ok(tally.finish())
    }
}
