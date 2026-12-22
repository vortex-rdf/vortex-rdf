//! Opening a [`FileBackedDict`]: the dictionary child's term column is taken
//! apart into its flat leaves, one per FSST window, and each window's first
//! and last term are read from the column's exact zone maps when the zones
//! are cut at the leaves, else from the leaves themselves. A child no window
//! search can address opens nothing, and the caller lifts it resident;
//! windows out of term order fail the open.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock};

use vortex_array::VortexSessionExecute;
use vortex_array::arrays::VarBinViewArray;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::layouts::struct_::Struct as StructLayout;
use vortex_layout::segments::SegmentSource;
use vortex_layout::{LayoutChildType, LayoutRef};
use vortex_rdf_encoded_search::{fetch_flat, flat_leaves};

use crate::error::{Result, VortexRdfError};
use crate::io::container::DICT_COMPONENT_NAME;
use crate::session::VORTEX_SESSION;
use crate::store::array::StrColReader;
use crate::store::persist::native_file::NativeStoreFile;
use crate::zone_stats::zone_map::ExactZoneMap;

use super::super::storage::{COL_DICT_TERM, ChunkStarts, TermChunk};
use super::super::term_dict::{CodeSpace, next_dictionary_id};
use super::cache::{WINDOW_CACHE_BYTES, WindowCache};
use super::{FileBackedDict, Window, Windows};

/// A window's first and last term.
type Bounds = (Box<[u8]>, Box<[u8]>);

/// The term column's flat leaves, each with its row count.
type Leaves = Vec<(FlatLayout, usize)>;

impl FileBackedDict {
    /// The file-backed form of `native`'s dictionary child: its reader, its
    /// leaves, and each window's bounds (from the exact zone maps, else from
    /// the leaves). `None` when the file has no dictionary component, or the
    /// child's shape cannot be searched by window (an empty child, a single
    /// flat struct leaf): the caller lifts it resident. Windows out of term
    /// order are an invalid dictionary, not a shape: a `Deserialization`
    /// error.
    pub(crate) async fn open(native: &NativeStoreFile) -> Result<Option<Self>> {
        Self::open_with_budget(native, WINDOW_CACHE_BYTES).await
    }

    /// [`open`](Self::open) with a window cache of `budget` bytes.
    pub(in crate::store::layouts::dictionary) async fn open_with_budget(
        native: &NativeStoreFile,
        budget: usize,
    ) -> Result<Option<Self>> {
        Self::open_over(native, budget, native.segment_source()).await
    }

    /// [`open`](Self::open) over a source whose every segment read waits
    /// once before it completes, as a read of storage not in memory would.
    #[cfg(test)]
    pub(crate) async fn open_with_waiting_reads(native: &NativeStoreFile) -> Result<Option<Self>> {
        let source = Arc::new(super::fixtures::WaitingSource(native.segment_source()));
        Self::open_over(native, WINDOW_CACHE_BYTES, source).await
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
        Self::open_over(native, WINDOW_CACHE_BYTES, source).await
    }

    /// [`open_with_budget`](Self::open_with_budget) reading the file's
    /// segments through `source`.
    async fn open_over(
        native: &NativeStoreFile,
        budget: usize,
        source: Arc<dyn SegmentSource>,
    ) -> Result<Option<Self>> {
        let Some(reader) = native.component_reader(DICT_COMPONENT_NAME)? else {
            return Ok(None);
        };
        let Some(child) = native.component_layout(DICT_COMPONENT_NAME)? else {
            return Ok(None);
        };
        let Some((leaves, zones)) = term_column(&child) else {
            return Ok(None);
        };
        let zoned = match &zones {
            Some(zones) => zone_bounds(zones, &leaves, &source).await?,
            None => None,
        };
        let bounds = match zoned {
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
        Ok(Some(Self(Arc::new(Windows {
            id: next_dictionary_id(),
            reader,
            windows,
            starts,
            code_space: CodeSpace::new(start),
            source,
            kinds: OnceLock::new(),
            bracketed_iris: native.dict_bracketed_iris(),
            cache: Mutex::new(WindowCache::new(budget)),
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

/// The term column's flat leaves (one per FSST window, in row order, with
/// their row counts) and, when the column is zone-mapped with exact window
/// bounds, its zone map. `None` for any shape a window search cannot address.
fn term_column(dict: &LayoutRef) -> Option<(Leaves, Option<ExactZoneMap>)> {
    dict.as_opt::<StructLayout>()?;
    let column = (0..dict.nslots()).find_map(|i| {
        matches!(dict.slot_type(i), Some(LayoutChildType::Field(ref n)) if n.as_ref() == COL_DICT_TERM)
            .then(|| dict.slot(i).ok().flatten())
            .flatten()
    })?;
    let zones = ExactZoneMap::of(&column);
    // An empty child has nothing to search; a term count past what a `usize`
    // holds cannot be ranked on this target.
    if !usize::try_from(column.row_count()).is_ok_and(|rows| rows > 0) {
        return None;
    }
    // A dictionary layout's codes leaves hold codes, not terms.
    let leaves = flat_leaves(&column)?
        .into_iter()
        .map(|leaf| {
            let rows = usize::try_from(leaf.layout.row_count()).ok()?;
            leaf.dict_values.is_none().then_some((leaf.layout, rows))
        })
        .collect::<Option<Leaves>>()?;
    Some((leaves, zones))
}

/// Whether zone `i` of `zones` covers exactly leaf `i`: one zone per leaf,
/// every leaf but the last holding `zone_len` rows and the last at most that.
/// A column written with its windows as zones is cut so; a foreign writer's
/// may have as many zones as leaves and still cut them elsewhere, which would
/// hand a window the bounds of other rows.
fn zones_cut_at_leaves(zones: &ExactZoneMap, leaves: &[(FlatLayout, usize)]) -> bool {
    let Some(((_, last), rest)) = leaves.split_last() else {
        return false;
    };
    zones.table.row_count() == leaves.len() as u64
        && zones.zone_len > 0
        && rest.iter().all(|(_, rows)| *rows == zones.zone_len)
        && *last <= zones.zone_len
}

/// Each window's bounds from the term column's zone table, one zone per
/// window; `None` when the zones are not cut at the leaves
/// ([`zones_cut_at_leaves`]) or a bound is null.
async fn zone_bounds(
    zones: &ExactZoneMap,
    leaves: &[(FlatLayout, usize)],
    source: &Arc<dyn SegmentSource>,
) -> Result<Option<Vec<Bounds>>> {
    if !zones_cut_at_leaves(zones, leaves) {
        return Ok(None);
    }
    let Some((maxes, mins)) = zones.read_bounds::<VarBinViewArray>(source).await? else {
        return Ok(None);
    };
    let (maxes, mins) = (StrColReader::new(&maxes), StrColReader::new(&mins));
    Ok(Some(
        (0..leaves.len())
            .map(|w| (Box::from(mins.bytes_at(w)), Box::from(maxes.bytes_at(w))))
            .collect(),
    ))
}

/// Each window's bounds read from its own leaf, for a term column without
/// exact zone maps (chunks of uneven length, or a foreign writer's): every
/// leaf is fetched at open for two single-term reads, and none is cached.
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

/// Whether window bounds are sorted and disjoint (`first <= last` within a
/// window, `last < next first` across), as the window search requires.
fn ordered(bounds: &[Bounds]) -> bool {
    bounds.iter().all(|(first, last)| first <= last)
        && bounds.windows(2).all(|pair| pair[0].1 < pair[1].0)
}

#[cfg(test)]
mod tests;
