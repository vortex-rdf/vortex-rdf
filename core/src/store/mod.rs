// This module and its submodules are crate-private: the public items below
// are re-exported at the crate root, each one's only public path. `construct`,
// `persist`, `query`, `read` and `write` hold `impl VortexRdfStore` blocks.
pub(crate) mod array;
pub(crate) mod builders;
mod construct;
pub(crate) mod indexes;
pub(crate) mod layouts;
pub(crate) mod persist;
pub(crate) mod predicate_counts;
pub(crate) mod probes;
pub(crate) mod query;
pub(crate) mod read;
pub(crate) mod resident;
pub(crate) mod scan;
pub(crate) mod schema;
#[cfg(test)]
pub(crate) mod test_hooks;
pub(crate) mod view;

pub use builders::{BuiltArray, SortedInMemoryBuilder, VortexArrayBuilder};
// The out-of-core builder needs a filesystem to spill to.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub use builders::SortedStreamBuilder;
pub use indexes::{IndexType, Indexes};
pub use layouts::LayoutStrategy;
pub use layouts::dictionary::DictionaryQuadSink;
pub use layouts::dictionary::{
    CaseMap, CodeValues, DictReader, DictSnapshot, FilterRanges, KindRanges, LangRangeSections,
    NumOp, Number, Temporal, TermClass, TermPredicate, TermValue, TextOptions, TextPredicate,
    TypeSection, TypeSectionMap, ValueBuffer, ValueColumn, Verdict, distinct_codes,
};
pub use persist::export::export_rdf;
pub use query::batch::{Probe, QuadRows, QuadRowsStream, default_lookahead};
pub use query::keep::{CodeRanges, Keep};
pub use query::located::{CodePattern, FoundProbe, LocatedCodes};
pub(crate) use query::matching::IdsNeed;
pub use read::chunks::{CodeChunkStream, RowChunkStream};
pub use read::metadata::{
    DistinctCountHint, IndexComponentInfo, RowCountHint, SelectionKind, SortOrder, ViewStatistics,
};
pub use schema::{QuadColumn, RowId, Slot, TermCode};
// The quads are RDF text, so they live in `common`; the crate root re-exports
// them from here with the store's types.
pub use crate::common::quad::{RawQuad, SharedQuad};

pub(crate) use view::{Backend, MemoryBase, QuadsSource};
#[cfg(feature = "file-io")]
pub(crate) use view::{ConstantRun, FileBase, FileFilter};

/// The next store generation (see [`VortexRdfStore::generation`]), from one
/// process-wide counter: two stores share a generation only when one was
/// derived from the other.
pub(crate) fn next_generation() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

use std::sync::Arc;

use crate::error::{Result, VortexRdfError};
use layouts::ResolvedLayout;
use predicate_counts::{HeldPredicate, PredicateStats};
use query::keep::PendingKeeps;

/// An RDF quad store over a Vortex array or file. A store is a base (in
/// memory or a file) plus a view over it (a row selection), with the layout
/// and secondary indexes the base was built with;
/// [`match_pattern`](Self::match_pattern) derives narrower views that share
/// the base. A store never changes once built or opened.
#[derive(Clone)]
pub struct VortexRdfStore {
    /// The base (an in-memory array or a lazily scanned file) with the row
    /// selection that defines the base rows this view sees.
    quads: QuadsSource,
    /// The layout resolved against the base; a Dictionary layout carries its
    /// `DictAccess`, shared by every derived view.
    layout: ResolvedLayout,
    /// The secondary indexes this store routes through, read at construction
    /// off its components (file-backed: its index children). A derived view
    /// keeps them, since it narrows a [`RowSelection`] and never renumbers
    /// rows, so the components' `rid`s still address the base; an empty view
    /// drops them.
    ///
    /// [`RowSelection`]: view::selection::RowSelection
    indexes: Indexes,
    /// The identity of the data behind this view: see
    /// [`generation`](Self::generation).
    generation: u64,
    /// Each predicate's rows, distinct subjects and distinct objects
    /// ([`PredicateStats`]), counted when the store was built, read back
    /// when it is opened, and shared by every view: `None` under a string
    /// layout, and for a store opened from a file without them or with
    /// counts an open skips.
    predicate_stats: Option<Arc<PredicateStats>>,
    /// The predicate every row of this view holds and its counts, which bound
    /// its rows and their distinct subjects and objects, or count them
    /// ([`HeldPredicate::counted`], [`view_statistics`](Self::view_statistics)):
    /// its match bound the predicate, or a view it narrows was such a match.
    predicate_counts: Option<HeldPredicate>,
    /// The keeps waiting on this unserved view, which only a pass over its
    /// rows answers, run by its first read (`query/keep/pending.rs`): `None`
    /// for every view the store's own paths read.
    pending_keeps: Option<Arc<PendingKeeps>>,
}

impl VortexRdfStore {
    /// A view over the same data as this store (its layout, indexes,
    /// [`generation`](Self::generation) and predicate counts) reading
    /// `quads`, its rows still holding the predicate this view's do, bounded
    /// but not counted by its counts, unless it reads every base row: the
    /// constructor every derived view goes through. Its receiver holds no
    /// waiting keep: a view's reads run its waiting keeps first, and derive
    /// from the view they leave.
    #[inline]
    pub(crate) fn derived(&self, quads: QuadsSource) -> Self {
        debug_assert!(
            self.pending_keeps.is_none(),
            "a view derived from one whose keeps still wait"
        );
        Self {
            layout: self.layout.clone(),
            indexes: self.indexes.clone(),
            generation: self.generation,
            predicate_stats: self.predicate_stats.clone(),
            // A view of every base row holds every predicate's rows.
            predicate_counts: HeldPredicate::derived(self.predicate_counts, quads.is_unrefined()),
            quads,
            pending_keeps: None,
        }
    }

    /// Whether this view's rows are code-addressable: the Dictionary layout,
    /// the only one with codes. Only such a view reads code columns
    /// ([`probe_codes`](Self::probe_codes),
    /// [`code_columns_gathered`](Self::code_columns_gathered),
    /// [`code_chunks`](Self::code_chunks)) or binds a code ([`Slot`]).
    pub fn is_code_view(&self) -> bool {
        self.layout.strategy() == LayoutStrategy::Dictionary
    }

    /// Err unless this view's rows are code-addressable
    /// ([`is_code_view`](Self::is_code_view)).
    pub(in crate::store) fn ensure_code_view(&self, operation: &str) -> Result<()> {
        if self.layout.strategy() != LayoutStrategy::Dictionary {
            return Err(VortexRdfError::InvalidOperation(format!(
                "{operation} needs the Dictionary layout: this store's {:?} layout stores terms \
                 as strings and has no term dictionary",
                self.layout.strategy()
            )));
        }
        Ok(())
    }

    // ── accessors ─────────────────────────────────────────────────────────────

    /// The secondary indexes this view routes through: those its store holds
    /// components for, kept by every derived view except an empty one (an
    /// empty match result), which carries none.
    pub fn indexes(&self) -> &[IndexType] {
        &self.indexes
    }

    /// The layout strategy this store's rows are stored in, whether a
    /// Dictionary layout's dictionary is resident or file-backed.
    pub fn layout(&self) -> LayoutStrategy {
        self.layout.strategy()
    }

    /// A [`DictReader`] on this store's term dictionary, resident or
    /// file-backed: what translates the codes
    /// [`code_columns_gathered`](Self::code_columns_gathered) serves. Taking
    /// one is O(1) and retains only the dictionary, not the store or its quad
    /// columns; [`DictSnapshot`] says why a holder of codes decodes against it
    /// rather than the store.
    ///
    /// `Some` for the Dictionary layout, the only one with codes: a store of
    /// another layout stores its terms as strings. A file-backed dictionary
    /// answers by reading its child on demand; [`DictReader::snapshot`] is a
    /// resident one's synchronous [`DictSnapshot`].
    pub fn dict_reader(&self) -> Option<DictReader> {
        match &self.layout {
            ResolvedLayout::Dictionary(access) => Some(access.reader()),
            _ => None,
        }
    }

    /// An empty view of this store: the same base, selecting none of its
    /// rows, so scans plan no work and `size()` answers 0 without touching
    /// the data. Indexes and components are dropped, so chained matches run
    /// no lookups, and no serve plan or waiting keep carries over.
    pub(crate) fn empty_view(&self) -> Self {
        Self {
            indexes: vec![],
            ..self.without_pending_keeps().derived(self.quads.emptied())
        }
    }
}
