//! The [`SortedStreamBuilder`] strategy: an external merge sort over term
//! ids. Every term is interned as it arrives ([`TermInterner`]), each quad
//! kept as four `u32` ids; full buffers are sorted in their terms' order and
//! spilled as fixed-width runs ([`runs`](super::runs)), then K-way merged back
//! into one global (s, p, o, g) order through the terms' ranks. The terms'
//! order is the one the layout's readers search ([`TermOrder`]): the
//! spellings' byte order under a string layout, the dictionary's order, by
//! type and then by value, under the Dictionary layout. It gives the
//! in-memory builder's guarantee (globally sorted `s` and index children)
//! with the dataset on disk as 16 bytes a quad; the requested indexes merge
//! from their own spilled `(ranks, row id)` runs and stream out as
//! components, never materialized whole
//! ([`stream_indexes`](super::stream_indexes)).
//!
//! Quads are unique and terms canonical in what this builder emits. A term is
//! interned by its canonical spelling, so equal ids are equal terms, and the
//! quad runs are spilled *distinct*: a quad that arrives more than once, in
//! one run or in several, is merged out once. Row ids are assigned by that
//! merge, after the repeats are gone, so every index family's records
//! describe the deduplicated rows and are unique, each carrying a row id of
//! its own; the families are spilled and merged as they are.
//!
//! The distinct terms are what this builder holds for the dataset, under
//! every layout: the interner during ingest, then the Dictionary layout's
//! term dictionary or, under the string layouts, the sorted terms the ranks
//! are spelled back from. The interner holds them within the term share of
//! the build's memory budget: past it, the terms close in batches
//! ([`batches`](super::batches)) and the build freezes them together, its
//! dictionary's windows spilled or its terms in a block store the ranks are
//! spelled back from, so no cap binds a build's distinct terms short of its
//! disk.

use super::batches::{BatchTerms, Batches, BlockStore, FrozenBatches, batch_full};
use super::budget::MemoryPlan;
use super::interner::{TermInterner, TermOrder};
use super::predicate_tally::ChunkTally;
use super::runs::{QuadRuns, QuadSpiller, Rank, RankWidth};
use super::spill::{RunsRemoval, TempRunsGuard};
use super::stream_indexes::{merge_feeding_indexes, one_a_rank};
use super::{
    BuildSizes, BuiltArray, BuiltCounts, BuiltDict, BuiltStream, ChunkStream, VortexArrayBuilder,
    build_struct_array,
};
use crate::error::{Result, VortexRdfError};
use crate::store::RawQuad;
use crate::store::array::with_subject_stamp;
use crate::store::indexes::{IndexComponent, Indexes};
use crate::store::layouts::dictionary::{QuadCodes, TermDictionary};
use crate::store::layouts::{LayoutStrategy, dictionary};
use crate::store::schema::TermCode;

use crate::debug;
use futures::{Stream, StreamExt, stream};
use std::ffi::OsStr;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use vortex_array::ArrayRef;
use vortex_array::dtype::DType;

/// The out-of-core, globally sorted builder: an external merge sort, so a
/// dataset larger than memory builds. Sorted runs of term ids are spilled to
/// disk (`build_vortex_array` spills under `VORTEX_RDF_SPILL_DIR`, else the
/// OS temp dir), then K-way merged into fixed-size chunks. The build's memory
/// budget is `VORTEX_RDF_BUILD_MEMORY` (1 GiB unset): a value that is not a
/// byte count, or a budget below the build's minimum, is an `InvalidInput`
/// error before any input is read.
///
/// With any secondary index requested, a first merge assigns the row ids
/// while each index family's `(ranks, row id)` entries are spilled as sorted
/// runs; the quad chunks then come off a second merge over the same runs,
/// and after them each family's child off its own merger, one family at a
/// time. Without indexes one lazy merge pass emits chunks as the consumer
/// polls.
pub struct SortedStreamBuilder;

impl VortexArrayBuilder for SortedStreamBuilder {
    async fn build_vortex_array(
        quad_stream: Box<dyn Stream<Item = Result<RawQuad>> + Unpin + Send + 'static>,
        layout: LayoutStrategy,
        indexes: Indexes,
    ) -> Result<BuiltArray> {
        build_array(quad_stream, layout, indexes, BuildSizes::from_env()?).await
    }
}

/// The chunk stream materialized into one array, its `s` column stamped
/// sorted (every chunk is a window of the global merge, and assembling chunks
/// loses the per-chunk stats `match_pattern` gates its binary searches on),
/// and each streamed index child materialized as an in-memory component
/// ([`IndexComponent::from_stream`]).
pub(crate) async fn build_array(
    quad_stream: Box<dyn Stream<Item = Result<RawQuad>> + Unpin + Send + 'static>,
    layout: LayoutStrategy,
    indexes: Indexes,
    sizes: BuildSizes,
) -> Result<BuiltArray> {
    let start = debug::timer();
    let BuiltStream {
        dtype,
        chunks,
        components: children,
        dict,
        predicate_counts,
        runs: _runs,
        ..
    } = build_chunk_stream(quad_stream, layout, indexes, sizes, None).await?;
    let rows = vortex_array::stream::ArrayStreamExt::read_all(
        vortex_array::stream::ArrayStreamAdapter::new(dtype, chunks),
    )
    .await?;
    let mut components = Vec::with_capacity(children.len());
    for child in children {
        components.push(IndexComponent::from_stream(child).await?);
    }
    let array = with_subject_stamp(rows, true)?;
    log::debug!(
        "[SortedStreamBuilder] Materialized {} quads in {:?}",
        array.len(),
        debug::elapsed(start)
    );
    Ok(BuiltArray {
        array,
        components,
        dict: dict.map(BuiltDict::into_resident).transpose()?,
        predicate_stats: predicate_counts
            .as_ref()
            .map(BuiltCounts::counts)
            .transpose()?,
    })
}

/// How merged rank quads become primary chunks: codes into the term
/// dictionary built from the ranked terms, or the string layout's columns
/// with each rank spelled back.
enum Encoding {
    Codes {
        dict: BuiltDict,
    },
    Strings {
        layout: LayoutStrategy,
        terms: TermSource,
    },
}

/// Where a string-layout build spells its ranks back: the sorted terms of
/// one batch, in memory, or the block store of several.
#[derive(Clone)]
enum TermSource {
    Resident(Arc<[Box<str>]>),
    Blocks(Arc<Mutex<BlockStore>>),
}

impl TermSource {
    /// The terms there are.
    fn len(&self) -> u64 {
        match self {
            TermSource::Resident(terms) => terms.len() as u64,
            TermSource::Blocks(store) => lock(store).len(),
        }
    }

    /// The terms of `ranks`, in their order.
    fn terms(&self, ranks: &[Rank]) -> Result<Vec<String>> {
        match self {
            TermSource::Resident(terms) => ranks.iter().map(|&r| term_of_rank(terms, r)).collect(),
            TermSource::Blocks(store) => lock(store).terms(ranks),
        }
    }

    /// The quads of `ranks`, their terms spelled: resident terms one rank
    /// at a time, the block store's all of a chunk's ranks at once, so it
    /// reads each block they fall in once.
    fn quads(&self, ranks: &[[Rank; 4]]) -> Result<Vec<RawQuad>> {
        match self {
            TermSource::Resident(terms) => ranks
                .iter()
                .map(|&[s, p, o, g]| {
                    Ok(RawQuad {
                        s: term_of_rank(terms, s)?,
                        p: term_of_rank(terms, p)?,
                        o: term_of_rank(terms, o)?,
                        g: term_of_rank(terms, g)?,
                    })
                })
                .collect(),
            TermSource::Blocks(store) => {
                quads_of(lock(store).terms(ranks.as_flattened())?, ranks.len())
            }
        }
    }
}

/// The `quads` quads `terms` spells, four terms a quad in order: a
/// spelling of another length is a `Serialization` error
/// ([`one_a_rank`]), never a quad dropped.
fn quads_of(terms: Vec<String>, quads: usize) -> Result<Vec<RawQuad>> {
    let mut terms = one_a_rank(terms, 4 * quads)?.into_iter();
    let mut spelled = Vec::with_capacity(quads);
    while let (Some(s), Some(p), Some(o), Some(g)) =
        (terms.next(), terms.next(), terms.next(), terms.next())
    {
        spelled.push(RawQuad { s, p, o, g });
    }
    Ok(spelled)
}

/// The block store, locked. A spelling that panicked left no half-made
/// state: every block read seeks first, and the cache holds whole blocks.
fn lock(store: &Mutex<BlockStore>) -> std::sync::MutexGuard<'_, BlockStore> {
    store.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Encoding {
    /// `layout`'s encoding of the build's terms, `sorted` in rank order:
    /// moved into the Dictionary layout's term dictionary, or kept to spell
    /// the ranks back.
    fn new(layout: LayoutStrategy, sorted: Vec<Box<str>>) -> Result<Self> {
        Ok(match layout {
            LayoutStrategy::Dictionary => Encoding::Codes {
                dict: BuiltDict::Resident(Arc::new(TermDictionary::from_sorted_terms(sorted)?)),
            },
            layout => Encoding::Strings {
                layout,
                terms: TermSource::Resident(Arc::from(sorted)),
            },
        })
    }

    /// `layout`'s encoding of the terms of a build of several batches.
    fn of_batches(layout: LayoutStrategy, terms: BatchTerms) -> Self {
        match terms {
            BatchTerms::Dictionary(dict) => Encoding::Codes {
                dict: BuiltDict::Spilled(dict),
            },
            BatchTerms::Blocks(store) => Encoding::Strings {
                layout,
                terms: TermSource::Blocks(Arc::new(Mutex::new(store))),
            },
        }
    }

    fn strategy(&self) -> LayoutStrategy {
        match self {
            Encoding::Strings { layout, .. } => *layout,
            Encoding::Codes { .. } => LayoutStrategy::Dictionary,
        }
    }

    /// The build's distinct terms.
    fn terms(&self) -> u64 {
        match self {
            Encoding::Strings { terms, .. } => terms.len(),
            Encoding::Codes { dict } => dict.len() as u64,
        }
    }

    /// `ranks`, a non-empty window of the global merge, as one chunk with
    /// `s` stamped sorted.
    fn chunk(&self, ranks: &[[Rank; 4]]) -> Result<ArrayRef> {
        match self {
            Encoding::Codes { dict } => {
                let n = ranks.len();
                let mut codes = QuadCodes::with_capacity(n);
                for &[s, p, o, g] in ranks {
                    codes.push([
                        code_of_rank(dict, s)?,
                        code_of_rank(dict, p)?,
                        code_of_rank(dict, o)?,
                        code_of_rank(dict, g)?,
                    ]);
                }
                dictionary::build_code_chunk(&codes, 0..n, true)
            }
            Encoding::Strings { layout, terms } => {
                build_struct_array(&terms.quads(ranks)?, *layout, true)
            }
        }
    }

    /// The dictionary that rides beside the chunks for the serializer.
    fn dict(&self) -> Option<BuiltDict> {
        match self {
            Encoding::Strings { .. } => None,
            Encoding::Codes { dict } => Some(dict.clone()),
        }
    }
}

/// A term rank past the build's terms: only a corrupt spill record names one.
fn rank_error(rank: Rank, terms: usize) -> VortexRdfError {
    VortexRdfError::Deserialization(format!(
        "spill record names term rank {rank}, past the {terms} terms"
    ))
}

/// `rank` as a position among `terms` terms; a rank past them is
/// [`rank_error`].
fn rank_position(rank: Rank, terms: usize) -> Result<usize> {
    usize::try_from(rank)
        .ok()
        .filter(|&at| at < terms)
        .ok_or_else(|| rank_error(rank, terms))
}

/// The dictionary code of the term of `rank`.
pub(super) fn code_of_rank(dict: &BuiltDict, rank: Rank) -> Result<TermCode> {
    Ok(dict.code_at(rank_position(rank, dict.len())?))
}

/// The spelling of the term of `rank`.
fn term_of_rank(terms: &[Box<str>], rank: Rank) -> Result<String> {
    Ok(terms[rank_position(rank, terms.len())?].to_string())
}

/// External merge sort into a lazily evaluated stream of sorted chunks, each
/// distinct quad once. Ingest into sorted runs completes before this returns:
/// no sorted output exists before all input is seen. Without secondary
/// indexes the K-way merge then builds chunks only as the consumer polls;
/// with them a first merge runs to the end (it assigns the row ids the index
/// runs carry) and the chunks come lazily off a second. Either way the
/// build's working memory stays within its budget ([`MemoryPlan`]): its
/// terms close in batches once they fill the budget's term share. The run
/// files are removed when the stream's [`runs`](BuiltStream::runs) are dropped.
///
/// `spill` is the output file's name and the directory to spill beside: a
/// build that writes a file passes its temp file's directory, beside the file
/// it writes or replaces, so the runs share the output's volume, in a run
/// directory named after the output. `None` takes
/// [`TempRunsGuard::create`]'s default.
pub(crate) async fn build_chunk_stream(
    mut quads_in: Box<dyn Stream<Item = Result<RawQuad>> + Unpin + Send + 'static>,
    layout: LayoutStrategy,
    indexes: Indexes,
    sizes: BuildSizes,
    spill: Option<(&OsStr, &Path)>,
) -> Result<BuiltStream> {
    let start = debug::timer();
    // A budget the build cannot run under is refused before anything is
    // spilled.
    let plan = MemoryPlan::new(layout, &indexes, sizes)?;
    log::debug!(
        "[SortedStreamBuilder] A budget of {} bytes: {} reserved, {} for terms",
        sizes.memory,
        plan.reserve(),
        plan.term_share(0)
    );
    let (output, base) = spill.unzip();
    let guard = Arc::new(TempRunsGuard::create(output, base)?);

    // The build's terms are ranked, and its rows sorted, in the order its
    // layout's readers search.
    let mut terms = TermInterner::new(TermOrder::of(layout));
    let mut spiller = QuadSpiller::new(guard.path(), sizes.run_rows);
    let mut batches = Batches::new(guard.path(), layout);
    let mut ingested = 0u64;
    while let Some(res) = quads_in.next().await {
        let ids = terms.intern_quad(res?);
        spiller.push(ids, &terms)?;
        ingested += 1;
        if batch_full(terms.cost(), plan.term_share(ingested), terms.len()) {
            batches.close(&mut terms, &mut spiller)?;
        }
    }
    log::debug!(
        "[SortedStreamBuilder] Ingested {} quads in {:?}",
        ingested,
        debug::elapsed(start)
    );

    let freeze = debug::timer();
    let (encoding, runs, width) = if batches.is_empty() {
        freeze_one_batch(terms, spiller, layout, sizes)?
    } else {
        let FrozenBatches { terms, runs, width } = batches.freeze(terms, spiller, sizes, &guard)?;
        (Encoding::of_batches(layout, terms), runs, width)
    };
    log::debug!(
        "[SortedStreamBuilder] Ranked {} terms in {:?}",
        encoding.terms(),
        debug::elapsed(freeze)
    );

    // Any requested index means a first pass over the merge: the index
    // children are globally sorted, which needs the row ids the merge
    // assigns before their entries can be sorted. Only the families the
    // requested types need are spilled, each once however often requested.
    let components = if indexes.is_empty() {
        Vec::new()
    } else {
        match &encoding {
            Encoding::Codes { dict } => {
                let dict = dict.clone();
                merge_feeding_indexes(&runs, &guard, sizes, width, &indexes, move |ranks| {
                    ranks
                        .iter()
                        .map(|&rank| code_of_rank(&dict, rank))
                        .collect()
                })?
            }
            Encoding::Strings { terms, .. } => {
                let terms = terms.clone();
                merge_feeding_indexes(&runs, &guard, sizes, width, &indexes, move |ranks| {
                    terms.terms(ranks)
                })?
            }
        }
    };

    let removal = RunsRemoval::of(&guard);
    let merger = runs.merger()?;
    let dict = encoding.dict();
    let strategy = encoding.strategy();
    // A Dictionary build counts each predicate's quads as the chunks pass.
    let tally = dict
        .clone()
        .map(|dict| ChunkTally::new(Arc::clone(&guard), dict, sizes, width));
    let (dtype, chunks) = chunk_stream(
        (merger, guard, tally.clone()),
        sizes.chunk_rows,
        move |(merger, _guard, tally), n| {
            let batch = merger.next_batch(n)?;
            if let Some(tally) = tally {
                if batch.is_empty() {
                    tally.end();
                } else {
                    tally.add(&batch)?;
                }
            }
            if batch.is_empty() {
                return Ok(None);
            }
            encoding.chunk(&batch).map(Some)
        },
        || build_struct_array(&[], strategy, false),
    )?;
    Ok(BuiltStream {
        dtype,
        chunks,
        components,
        quads_sorted: true,
        dict,
        predicate_counts: tally.map(BuiltCounts::Tallied),
        write_concurrency: Some(plan.write_concurrency()),
        runs: Some(removal),
    })
}

/// Freeze a build whose terms all fit one batch, as `terms` holds them:
/// ranked in the build's order, the encoding built from them, and the runs
/// `spiller` wrote read back as ranks at the width they take. A build that spilled
/// nothing sorts its one run here, by rank; one that spilled more runs than a
/// merge opens pre-merges the oldest here.
fn freeze_one_batch(
    terms: TermInterner,
    spiller: QuadSpiller,
    layout: LayoutStrategy,
    sizes: BuildSizes,
) -> Result<(Encoding, QuadRuns, RankWidth)> {
    let spilled = spiller.finish(&terms)?;
    log::debug!(
        "[SortedStreamBuilder] {} distinct terms in one batch, {} runs",
        terms.len(),
        spilled.run_count()
    );
    let frozen = terms.finish();
    // Every run that stores ranks from here on stores them at this width.
    let width = RankWidth::for_terms(frozen.rank_of.len() as u64);
    let encoding = Encoding::new(layout, frozen.sorted)?;
    let runs = spilled.ranked(Arc::new(frozen.rank_of), width, sizes.fan_in)?;
    Ok((encoding, runs, width))
}

/// The eager-first-chunk-then-unfold emission: `next` yields the next chunk
/// of at most `chunk_size` rows off `source`, `None` once exhausted, and
/// `empty` supplies the schema-carrying chunk of an empty dataset. The first
/// chunk is built before returning so the dtype is known up front; the rest
/// are built as polled.
fn chunk_stream<S: Send + 'static>(
    mut source: S,
    chunk_size: usize,
    mut next: impl FnMut(&mut S, usize) -> Result<Option<ArrayRef>> + Send + 'static,
    empty: impl FnOnce() -> Result<ArrayRef>,
) -> Result<(DType, ChunkStream)> {
    let first = match next(&mut source, chunk_size)? {
        Some(chunk) => chunk,
        None => empty()?,
    };
    let dtype = first.dtype().clone();
    let rest = stream::unfold((source, next), move |(mut source, mut next)| async move {
        match next(&mut source, chunk_size) {
            Ok(None) => None,
            Ok(Some(chunk)) => Some((Ok(chunk), (source, next))),
            Err(e) => Some((Err(e.into()), (source, next))),
        }
    });
    let chunks: ChunkStream = stream::once(async move { Ok(first) }).chain(rest).boxed();
    Ok((dtype, chunks))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A chunk's spelling one term short fails it with a `Serialization`
    /// error, never drops its last quad; a whole spelling groups by four.
    #[test]
    fn a_short_spelling_fails_the_quads() {
        let terms =
            |n: usize| -> Vec<String> { (0..n).map(|i| format!("<http://x/{i}>")).collect() };
        let whole = quads_of(terms(8), 2).unwrap();
        assert_eq!(whole.len(), 2);
        assert_eq!(whole[1].g, "<http://x/7>");
        let short = quads_of(terms(7), 2);
        assert!(
            matches!(&short, Err(VortexRdfError::Serialization(m)) if m.contains("spelled")),
            "{:?}",
            short.map(|quads| quads.len())
        );
    }
}
