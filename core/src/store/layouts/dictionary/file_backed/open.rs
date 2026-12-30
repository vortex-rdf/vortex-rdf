//! Opening a [`FileBackedDict`]: the dictionary child's term column is taken
//! apart into its flat leaves, one per FSST window, and each window's first
//! and last term are read from the bounds the store holds beside the child
//! ([`bounds`](super::super::bounds)), in one read; without them, from the
//! leaves, a read a leaf. The value columns' leaves are listed with no read
//! ([`ValueLeaves`]). A child no window search can address opens nothing,
//! and the caller lifts it resident; windows out of term order, sections of
//! another number of terms, or a value column of another number of rows,
//! fail the open.

use std::cmp::Ordering;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use vortex_array::VortexSessionExecute;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::layouts::struct_::Struct as StructLayout;
use vortex_layout::segments::SegmentSource;
use vortex_layout::{LayoutChildType, LayoutRef};
use vortex_rdf_encoded_search::{fetch_flat, flat_leaves};

use crate::error::{Result, VortexRdfError};
use crate::io::container::DICT_COMPONENT_NAME;
use crate::session::VORTEX_SESSION;
use crate::store::array::trusted_str;
use crate::store::persist::native_file::NativeStoreFile;

use super::super::order::cmp_terms;
use super::super::storage::{COL_DICT_TERM, ChunkStarts, TermChunk};
use super::super::term_dict::{CodeSpace, next_dictionary_id, sections_over};
use super::cache::{WINDOW_CACHE_BYTES, WindowCache};
use super::values::{VALUE_CACHE_BYTES, ValueLeaves};
use super::{FileBackedDict, Window, Windows};

/// The budgets of the window cache and of the kept value leaves.
#[cfg(test)]
const BUDGETS: [usize; 2] = [WINDOW_CACHE_BYTES, VALUE_CACHE_BYTES];

/// A window's first and last term.
type Bounds = super::super::bounds::WindowTerms;

/// The term column's flat leaves, each with its row count.
type Leaves = Vec<(FlatLayout, usize)>;

impl FileBackedDict {
    /// The file-backed form of `native`'s dictionary child: its reader, its
    /// leaves, each window's bounds (the ones the store holds beside the
    /// child, or else read from the leaves) and its descriptor's type
    /// section map. `None` when the file has no
    /// dictionary component, or the child's shape cannot be searched by
    /// window (an empty child, a single flat struct leaf): the caller lifts
    /// it resident. Windows out of term order, and sections that hold
    /// another number of terms than the child, are an invalid dictionary,
    /// not a shape: a `Deserialization` error.
    pub(crate) async fn open(native: &NativeStoreFile) -> Result<Option<Self>> {
        Self::open_with_budget(native, WINDOW_CACHE_BYTES).await
    }

    /// [`open`](Self::open) with a window cache of `budget` bytes.
    pub(in crate::store::layouts::dictionary) async fn open_with_budget(
        native: &NativeStoreFile,
        budget: usize,
    ) -> Result<Option<Self>> {
        Self::open_with_budgets(native, budget, VALUE_CACHE_BYTES).await
    }

    /// [`open`](Self::open) with a window cache of `windows` bytes and
    /// value leaves kept within `values` bytes.
    pub(in crate::store::layouts::dictionary) async fn open_with_budgets(
        native: &NativeStoreFile,
        windows: usize,
        values: usize,
    ) -> Result<Option<Self>> {
        Self::open_over(native, [windows, values], native.segment_source()).await
    }

    /// [`open`](Self::open) over a source whose every segment read waits
    /// once before it completes, as a read of storage not in memory would.
    #[cfg(test)]
    pub(crate) async fn open_with_waiting_reads(native: &NativeStoreFile) -> Result<Option<Self>> {
        let source = Arc::new(super::fixtures::WaitingSource(native.segment_source()));
        Self::open_over(native, BUDGETS, source).await
    }

    /// [`open`](Self::open) over a source whose every read fails while
    /// `fail` is set.
    #[cfg(test)]
    pub(crate) async fn open_with_failing_reads(
        native: &NativeStoreFile,
        fail: Arc<AtomicBool>,
    ) -> Result<Option<Self>> {
        let source = Arc::new(super::fixtures::FailingSource {
            inner: native.segment_source(),
            fail,
        });
        Self::open_over(native, BUDGETS, source).await
    }

    /// [`open`](Self::open) over a source that counts the segment reads
    /// asked of it, the open's own included: the handle, and the count.
    #[cfg(test)]
    pub(crate) async fn open_counting_reads(
        native: &NativeStoreFile,
    ) -> Result<(Option<Self>, Arc<std::sync::atomic::AtomicUsize>)> {
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let source = Arc::new(super::fixtures::CountingSource {
            inner: native.segment_source(),
            reads: Arc::clone(&reads),
        });
        let opened = Self::open_over(native, BUDGETS, source).await?;
        Ok((opened, reads))
    }

    /// [`open_with_budgets`](Self::open_with_budgets), the budgets of the
    /// window cache and of the kept value leaves as `budgets`, reading the
    /// file's segments through `source`.
    async fn open_over(
        native: &NativeStoreFile,
        [budget, value_budget]: [usize; 2],
        source: Arc<dyn SegmentSource>,
    ) -> Result<Option<Self>> {
        let Some(reader) = native.component_reader(DICT_COMPONENT_NAME)? else {
            return Ok(None);
        };
        let Some(child) = native.component_layout(DICT_COMPONENT_NAME)? else {
            return Ok(None);
        };
        let Some(leaves) = term_column(&child) else {
            return Ok(None);
        };
        let terms = leaves.iter().map(|(_, rows)| rows).sum();
        let Some(values) = ValueLeaves::of(&child, terms, value_budget)? else {
            return Ok(None);
        };
        let bounds = match stored_bounds(native, &source, leaves.len()).await? {
            Some(bounds) => bounds,
            None => leaf_bounds(&leaves, &source).await?,
        };
        if !ordered(&bounds) {
            return Err(VortexRdfError::Deserialization(
                "the dictionary child's windows are not in term order; rebuild the store from \
                 its RDF source"
                    .to_string(),
            ));
        }
        let mut windows = Vec::with_capacity(leaves.len());
        let mut start = 0usize;
        for ((layout, rows), (first, last)) in leaves.into_iter().zip(bounds) {
            windows.push(Window {
                layout,
                start,
                rows,
                first,
                last,
            });
            start += rows;
        }
        let starts = ChunkStarts::new(windows.iter().map(|window| window.rows));
        let code_space = CodeSpace::new(start);
        let sections = sections_over(native.dict_sections().clone(), code_space)?;
        Ok(Some(Self(Arc::new(Windows {
            id: next_dictionary_id(),
            reader,
            windows,
            starts,
            code_space,
            source,
            kinds: sections.kind_ranges(),
            sections,
            bracketed_iris: native.dict_bracketed_iris(),
            cache: Mutex::new(WindowCache::new(budget)),
            values,
            reads_wait: AtomicBool::new(false),
            #[cfg(test)]
            rebuilt: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            requested: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            lifted: std::sync::atomic::AtomicUsize::new(0),
        }))))
    }
}

/// The term column's flat leaves, one per FSST window, in row order, with
/// their row counts. `None` for any shape a window search cannot address.
fn term_column(dict: &LayoutRef) -> Option<Leaves> {
    dict.as_opt::<StructLayout>()?;
    let column = (0..dict.nslots()).find_map(|i| {
        matches!(dict.slot_type(i), Some(LayoutChildType::Field(ref n)) if n.as_ref() == COL_DICT_TERM)
            .then(|| dict.slot(i).ok().flatten())
            .flatten()
    })?;
    // An empty child has nothing to search; a term count past what a `usize`
    // holds cannot be ranked on this target.
    if !usize::try_from(column.row_count()).is_ok_and(|rows| rows > 0) {
        return None;
    }
    // A dictionary layout's codes leaves hold codes, not terms.
    flat_leaves(&column)?
        .into_iter()
        .map(|leaf| {
            let rows = usize::try_from(leaf.layout.row_count()).ok()?;
            leaf.dict_values.is_none().then_some((leaf.layout, rows))
        })
        .collect::<Option<Leaves>>()
}

/// The bounds `native` holds beside its dictionary child for a term column
/// of `windows` windows: `None` when it holds none, or holds ones that are
/// not this column's.
async fn stored_bounds(
    native: &NativeStoreFile,
    source: &Arc<dyn SegmentSource>,
    windows: usize,
) -> Result<Option<Vec<Bounds>>> {
    match native.dict_bounds_layout()? {
        Some(layout) => super::super::bounds::read(&layout, source, windows).await,
        None => Ok(None),
    }
}

/// Each window's bounds read from its own leaf, for a child with no bounds
/// beside it: every leaf is fetched at open for two single-term reads, and
/// none is cached.
async fn leaf_bounds(
    leaves: &[(FlatLayout, usize)],
    source: &Arc<dyn SegmentSource>,
) -> Result<Vec<Bounds>> {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let mut bounds = Vec::with_capacity(leaves.len());
    for (layout, rows) in leaves {
        let leaf = fetch_flat(layout, source, &VORTEX_SESSION).await?;
        let chunk = TermChunk::from_wire(leaf, &mut ctx)?;
        let mut cursor = chunk.cursor();
        let first = Box::from(cursor.bytes_at(0));
        let last = Box::from(cursor.bytes_at(rows - 1));
        bounds.push((first, last));
    }
    Ok(bounds)
}

/// Whether window bounds are sorted and disjoint in the dictionary's order
/// (`first <= last` within a window, `last < next first` across), as the
/// window search requires.
fn ordered(bounds: &[Bounds]) -> bool {
    let cmp = |a: &[u8], b: &[u8]| cmp_terms(trusted_str(a), trusted_str(b));
    bounds
        .iter()
        .all(|(first, last)| cmp(first, last) != Ordering::Greater)
        && bounds
            .windows(2)
            .all(|pair| cmp(&pair[0].1, &pair[1].0) == Ordering::Less)
}

#[cfg(test)]
mod tests;
