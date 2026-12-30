//! The builders' hub: the [`VortexArrayBuilder`] contract and its products
//! ([`BuiltArray`], and the crate-private `BuiltStream` the file writer
//! consumes), the primary chunk build ([`build_struct_array`]) and the
//! globally sorted index emission ([`build_components`]). `sorted_in_memory`
//! and `sorted_stream` are the two pipelines; `interner` (the term ids),
//! `budget` (the build's memory budget and how it is split), `batches` (the
//! terms' batches and their merge), `runs` (the sort runs and their merge),
//! `spill` (the run directory) and `stream_indexes` (the index children)
//! back the out-of-core one.
//!
//! Which pipeline runs is a property of the target, never a caller's choice:
//! the out-of-core global sort (`SortedStreamBuilder`) wherever a filesystem
//! exists, which keeps its working memory within the build's memory budget
//! (1 GiB unless `VORTEX_RDF_BUILD_MEMORY` says otherwise) by closing its
//! terms in batches once they fill the budget's term share, so no cap binds
//! its distinct terms; the in-memory one ([`SortedInMemoryBuilder`]) on
//! `wasm32-unknown-unknown`, the only one compiled there, which holds the
//! dataset and its terms in memory and caps the Dictionary layout's terms
//! at `i32::MAX`.
//!
//! A builder emits primary-only quad rows plus one *component* per requested
//! index's persisted child, the one form index data takes: the in-memory sort
//! builds them over the whole dataset ([`build_components`]), the out-of-core
//! one streams each family off its own spill-run merger. Both sort globally,
//! as every index child must be: a reader binary-searches them without
//! checking. The rows' own subject sortedness travels as the `s` column's
//! `IsSorted` stamp and is re-read rather than assumed.
//!
//! Quads are unique and terms canonical in what a build emits. The input
//! arrives as canonical [`RawQuad`]s, one spelling per RDF term, so interning
//! a spelling interns the term; and both sorts drop repeated quads right after
//! sorting, before any column, row id or index child is derived, so the rows
//! and every child describe the same deduplicated dataset.

use crate::error::Result;
use crate::store::RawQuad;
use crate::store::array::{named_struct, stamp_is_sorted};
use crate::store::indexes::{
    ALL_INDEX_TYPES, IndexComponent, IndexInput, IndexType, Indexes, check_indexed_rows,
};
use crate::store::layouts::dictionary::TermDictionary;
use crate::store::layouts::{LayoutStrategy, dictionary};
use crate::store::predicate_counts::PredicateStats;
use futures::{Stream, stream};
use std::future::Future;
use std::sync::Arc;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, IntoArray};

/// Number of quads per StructArray chunk in streaming/chunked builders.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) const DEFAULT_CHUNK_ROWS: usize = 100_000;

/// Entries per spill run of the out-of-core build: quads per quad run, and
/// entries per run of each index family. A run's records are term ids and
/// ranks (16 bytes a quad, 12 or 20 an index entry at four bytes a rank), so
/// a run of ten chunks' worth is buffered in a few megabytes and a build opens a tenth as many
/// run files as runs of a chunk would.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) const DEFAULT_RUN_ROWS: usize = 1 << 20;

/// Most spill runs one merge of the out-of-core build reads at once. A
/// merge of more runs first pre-merges the oldest until this many remain,
/// so however large the dataset, a build holds at most this many runs open
/// for reading (and one for writing), under the common soft open-file
/// limits (1,024 on Linux, 256 on macOS).
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) const DEFAULT_FAN_IN: usize = 128;

/// The out-of-core build's sizes: rows per emitted chunk (quad chunks and
/// index-child chunks alike), entries per spill run, the most runs one merge
/// reads at once, and the memory budget the build splits
/// ([`budget::MemoryPlan`]).
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[derive(Clone, Copy, Debug)]
pub(crate) struct BuildSizes {
    pub(crate) chunk_rows: usize,
    pub(crate) run_rows: usize,
    pub(crate) fan_in: usize,
    pub(crate) memory: u64,
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
impl BuildSizes {
    /// [`DEFAULT_CHUNK_ROWS`], [`DEFAULT_RUN_ROWS`], [`DEFAULT_FAN_IN`] and
    /// [`budget::DEFAULT_BUILD_MEMORY`]: every build's, but for the budget
    /// [`from_env`](Self::from_env) reads.
    pub(crate) const DEFAULT: Self = Self {
        chunk_rows: DEFAULT_CHUNK_ROWS,
        run_rows: DEFAULT_RUN_ROWS,
        fan_in: DEFAULT_FAN_IN,
        memory: budget::DEFAULT_BUILD_MEMORY,
    };

    /// The default sizes under the budget [`budget::BUILD_MEMORY_VAR`]
    /// names, read once here by every build's entry point; unset, the
    /// default budget. A value that is not a budget is an `InvalidInput`
    /// error naming the variable.
    pub(crate) fn from_env() -> Result<Self> {
        let var = std::env::var_os(budget::BUILD_MEMORY_VAR);
        let value = var.as_deref().map(std::ffi::OsStr::to_string_lossy);
        Ok(Self {
            memory: budget::build_memory(value.as_deref())?,
            ..Self::DEFAULT
        })
    }

    /// One size for chunks and runs, so a test of a few quads cuts several
    /// runs and several chunks; the default fan-in and budget.
    #[cfg(test)]
    pub(crate) const fn uniform(rows: usize) -> Self {
        Self {
            chunk_rows: rows,
            run_rows: rows,
            ..Self::DEFAULT
        }
    }
}

/// A stream of StructArray chunks for the Vortex file writer. Items are
/// `VortexResult` because the writer polls the stream directly; builder
/// errors convert through `From<VortexRdfError> for VortexError`.
pub(crate) type ChunkStream = stream::BoxStream<'static, vortex_error::VortexResult<ArrayRef>>;

/// A built dataset: the quad array, the requested indexes' components and,
/// under the Dictionary layout, the term dictionary its code columns address
/// (a serialized file's `dictionary` child). Cloning is shallow, so one build
/// can be handed to
/// [`VortexRdfStore::from_built`](crate::VortexRdfStore::from_built), which
/// consumes it, more than once.
#[derive(Clone)]
pub struct BuiltArray {
    /// The quad rows as one struct array in the layout's column schema.
    pub array: ArrayRef,
    /// The requested indexes' children ([`IndexComponent`]s), the store's
    /// adoption currency; empty exactly when no indexes were requested.
    pub(crate) components: Vec<IndexComponent>,
    /// The Dictionary layout's term dictionary.
    pub(crate) dict: Option<Arc<TermDictionary>>,
    /// The Dictionary layout's per-predicate counts of the rows
    /// ([`PredicateStats`]); `None` when nothing counted these rows (a
    /// narrowed view's parts), which a write then counts
    /// ([`into_stream`](Self::into_stream)).
    pub(crate) predicate_stats: Option<Arc<PredicateStats>>,
}

/// The streaming counterpart of [`BuiltArray`]: the schema dtype, the lazy
/// stream of primary-only quad chunks, the index children as streams of
/// their rows, and the dictionary the serializer writes as the `dictionary`
/// child.
pub(crate) struct BuiltStream {
    /// The schema dtype shared by every chunk.
    pub dtype: DType,
    /// The lazy stream of primary-only quad chunks.
    pub chunks: ChunkStream,
    /// The index children riding beside the rows, each its identity and its
    /// rows in its key order: the writer spells their descriptors.
    pub(crate) components: Vec<crate::store::indexes::components::ChildStream>,
    /// Whether the chunks are in global `(s, p, o, g)` order; written as the
    /// root's `quads_sorted`.
    pub(crate) quads_sorted: bool,
    /// The Dictionary layout's terms: the `dictionary` child, or the
    /// dictionary of the [`BuiltArray`] the stream is materialized into.
    pub(crate) dict: Option<BuiltDict>,
    /// The Dictionary layout's per-predicate counts: the `stats:predicates`
    /// child, or the counts of the [`BuiltArray`] the stream is materialized
    /// into.
    pub(crate) predicate_counts: Option<BuiltCounts>,
    /// The chunks each column pipeline of the writer compresses at once, and
    /// the root chunks it takes ahead of the quad table held at
    /// [`ROOT_CHUNKS_AHEAD`](crate::io::container::gate::ROOT_CHUNKS_AHEAD):
    /// a build's, sized to its memory budget's writer share
    /// (`MemoryPlan::write_concurrency`). `None`, a store's parts, writes as
    /// Vortex does by default: a chunk a core, nothing held back.
    pub(crate) write_concurrency: Option<std::num::NonZeroUsize>,
    /// The run directory the rest of the stream reads: whoever consumes the
    /// stream keeps this until it is done, and the directory goes with it.
    /// `None`, a store's parts, reads no runs.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub(crate) runs: Option<spill::RunsRemoval>,
}

/// The Dictionary layout's term dictionary as a build hands it on: in
/// memory, or, from a build of several batches (#224), spilled window by
/// window, which the writer streams back and an in-memory store reads in.
#[derive(Clone)]
pub(crate) enum BuiltDict {
    Resident(Arc<TermDictionary>),
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    Spilled(Arc<dictionary::spilled::SpilledDictionary>),
}

impl BuiltDict {
    /// Its terms.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub(crate) fn len(&self) -> usize {
        match self {
            BuiltDict::Resident(dict) => dict.len(),
            BuiltDict::Spilled(dict) => dict.len(),
        }
    }

    /// The code of the term at `rank`.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub(crate) fn code_at(&self, rank: usize) -> crate::store::schema::TermCode {
        match self {
            BuiltDict::Resident(dict) => dict.code_at(rank),
            BuiltDict::Spilled(dict) => dict.code_at(rank),
        }
    }

    /// The root's `dictionary` component.
    pub(crate) fn to_write(&self) -> Result<crate::io::container::NativeComponentWrite> {
        match self {
            BuiltDict::Resident(dict) => dict.to_write(),
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            BuiltDict::Spilled(dict) => dict.to_write(),
        }
    }

    /// The root's `dictionary:windows` component: the bounds of the
    /// windows [`to_write`](Self::to_write) writes.
    pub(crate) fn to_bounds_write(&self) -> Result<crate::io::container::NativeComponentWrite> {
        match self {
            BuiltDict::Resident(dict) => dict.to_bounds_write(),
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            BuiltDict::Spilled(dict) => dict.to_bounds_write(),
        }
    }

    /// The dictionary in memory: a spilled one read back.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub(crate) fn into_resident(self) -> Result<Arc<TermDictionary>> {
        match self {
            BuiltDict::Resident(dict) => Ok(dict),
            BuiltDict::Spilled(dict) => dict.to_resident().map(Arc::new),
        }
    }
}

/// The Dictionary layout's per-predicate counts as a build hands them on:
/// counted with its rows, or, from the out-of-core build, tallied as its
/// chunk stream is read, ready once every chunk has been.
#[derive(Clone)]
pub(crate) enum BuiltCounts {
    Resident(Arc<PredicateStats>),
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    Tallied(predicate_tally::ChunkTally),
}

impl BuiltCounts {
    /// The counts: a tally's once its chunk stream has been read to the end,
    /// a `Serialization` error before that.
    pub(crate) fn counts(&self) -> Result<Arc<PredicateStats>> {
        match self {
            BuiltCounts::Resident(stats) => Ok(Arc::clone(stats)),
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            BuiltCounts::Tallied(tally) => tally.counts(),
        }
    }

    /// The root's `stats:predicates` component, its one chunk taken from
    /// [`counts`](Self::counts) when the writer opens it: after the quad
    /// table, whose chunks a tally counts as the writer reads them.
    pub(crate) fn to_write(
        &self,
        concurrency: Option<std::num::NonZeroUsize>,
    ) -> Result<crate::io::container::NativeComponentWrite> {
        let source = CountsSource {
            counts: self.clone(),
            dtype: PredicateStats::dtype(),
        };
        PredicateStats::write_component(Arc::new(source), concurrency)
    }
}

/// A build's counts as the `stats:predicates` child's one chunk
/// ([`PredicateStats::to_array`]), counted when the writer opens the child.
struct CountsSource {
    counts: BuiltCounts,
    dtype: DType,
}

impl crate::io::container::NativeComponentSource for CountsSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn open(&self) -> vortex_error::VortexResult<vortex_array::stream::SendableArrayStream> {
        let chunk = self.counts.counts().and_then(|stats| stats.to_array())?;
        crate::io::container::BufferedComponentSource::try_new(vec![chunk])?.open()
    }
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) mod batches;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) mod budget;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) mod interner;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) mod predicate_tally;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) mod runs;
pub(crate) mod sorted_in_memory;
// No filesystem to spill to on wasm32-unknown-unknown; compiling the external
// sort out also keeps uuid out of the wasm artifact.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) mod sorted_stream;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) mod spill;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) mod stream_indexes;

pub use sorted_in_memory::SortedInMemoryBuilder;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub use sorted_stream::SortedStreamBuilder;

/// A build pipeline from a quad stream to a materialized dataset, sorted
/// globally by (s, p, o, g), for
/// [`VortexRdfStore::from_built`](crate::VortexRdfStore::from_built). Which
/// implementation exists is decided by the target (see the module doc); the
/// lazy chunk stream for the file writer is `SortedStreamBuilder`'s alone.
///
/// The input quads must be canonical (from [`RawQuad::from_quad`], the parser
/// or [`RawQuad::canonical`]): a builder interns and compares the spelling it
/// is given and does not parse a term again.
pub trait VortexArrayBuilder {
    /// The complete dataset as one (possibly chunked) array, with its index
    /// components and the Dictionary layout's term dictionary.
    fn build_vortex_array(
        quad_stream: Box<dyn Stream<Item = Result<RawQuad>> + Unpin + Send + 'static>,
        layout: LayoutStrategy,
        indexes: Indexes,
    ) -> impl Future<Output = Result<BuiltArray>> + Send;
}

/// One StructArray chunk of primary quad columns for `layout`; indexes are
/// built beside it as components ([`build_components`]). An empty `quads`
/// builds every layout's empty chunk, the Dictionary layout's over no codes;
/// a non-empty Dictionary chunk needs the dictionary's codes
/// ([`dictionary::build_code_chunk`]).
///
/// `s_sorted` stamps `IsSorted` on the `s` column, which `match_pattern`
/// trusts as global `(s, p, o, g)` order: it must be `true` only when `quads`
/// is sorted that way, or query results are corrupt.
pub(crate) fn build_struct_array(
    quads: &[RawQuad],
    layout: LayoutStrategy,
    s_sorted: bool,
) -> Result<ArrayRef> {
    if layout == LayoutStrategy::Dictionary && quads.is_empty() {
        return dictionary::build_code_chunk(&dictionary::QuadCodes::default(), 0..0, s_sorted);
    }
    let field_arrays = layout.build_columns(quads)?;

    if s_sorted {
        // `s` is the first column of every layout.
        stamp_is_sorted(&field_arrays[0]);
    }

    named_struct(layout.primary_column_names(), field_arrays, quads.len()).map(|a| a.into_array())
}

/// The requested indexes' children over a complete in-memory dataset in final
/// row order: its term strings, or its codes under the Dictionary layout,
/// each sorted as its own layout's rows are, so the children stay
/// binary-searchable. Every
/// in-memory index emission goes through here (the builders and the
/// rebuilds). A dataset with more rows than an index can address is refused
/// ([`check_indexed_rows`]). Each index builds once, however often it is
/// requested, and the children come in [`ALL_INDEX_TYPES`] order, each
/// globally sorted and marked so.
pub(crate) fn build_components(
    indexes: &[IndexType],
    input: IndexInput<'_>,
) -> Result<Vec<IndexComponent>> {
    if !indexes.is_empty() {
        check_indexed_rows(input.rows() as u64)?;
    }
    let mut components = Vec::new();
    for index in ALL_INDEX_TYPES {
        if indexes.contains(&index) {
            components.extend(index.components(input)?);
        }
    }
    Ok(components)
}

/// A store's parts rebuilt from raw quads under `strategy`: the primary rows,
/// the requested indexes' components over them and, under the Dictionary
/// layout, a fresh term dictionary derived from `raws` (empty for no rows,
/// with the components over empty codes, so the index roster and its code
/// dtypes survive). The in-memory builder runs it under the string layouts.
/// `raws` must be SPOG-sorted with each quad once (as the in-memory
/// builder's sort hands them over): the `s` column is
/// stamped sorted and the index children are numbered by these rows. Under
/// the Dictionary layout the rows are sorted again, by code: a Dictionary
/// store's row order is its dictionary's order of the terms.
pub(crate) fn build_parts_from_raws(
    raws: &[RawQuad],
    strategy: LayoutStrategy,
    indexes: &[IndexType],
) -> Result<BuiltArray> {
    debug_assert!(
        raws.windows(2).all(|pair| pair[0] < pair[1]),
        "sorted rows must ascend with each quad once"
    );
    match strategy {
        LayoutStrategy::Dictionary => {
            let (dict, code_map) = TermDictionary::from_quads_with_map(raws)?;
            // The rows of a Dictionary store sort by code, the dictionary's
            // order of their terms, not by spelling as `raws` do.
            let codes = dictionary::encode_quads(raws, &code_map)?.sorted();
            dictionary::ingest::parts_of_codes(dict, &codes, indexes)
        }
        strategy => Ok(BuiltArray {
            array: build_struct_array(raws, strategy, true)?,
            components: build_components(indexes, IndexInput::Quads(raws))?,
            dict: None,
            predicate_stats: None,
        }),
    }
}
