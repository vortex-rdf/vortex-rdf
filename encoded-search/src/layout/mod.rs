//! File-side probing behind the `layout` feature: one column's flat chunk
//! leaves located inside a layout tree ([`flat_leaves`]), then global bounds
//! queries and point reads that fetch and probe only the leaves a search
//! touches. A fetch reads the leaf's whole segment and rebuilds the array in
//! its wire encoding, metadata over the segment buffers with nothing
//! decompressed ([`fetch_flat`]); each fetched leaf is resolved into an
//! [`OwnedSortedProbe`] once and cached.
//!
//! A column the writer dictionary-encoded at the layout level (a
//! `vortex.dict` node: a values leaf beside a codes subtree) is probed
//! through its codes leaves, each composed with the dictionary's values into
//! a dictionary array: the probe bisects the decoded values, so the order the
//! writer gave the codes in never matters. The values leaf is fetched once
//! and shared by every codes leaf beneath it; a run of dictionaries (the
//! writer opens a new one when one outgrows its constraints) is a chunked
//! layout of such nodes.
//!
//! This module holds the column's chunk leaves and the cache their fetches
//! fill; [`bounds`] holds the bounds queries, [`reads`] the point reads, and
//! [`leaves`] the layout walk that finds the flat leaves and the fetch of one.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use vortex_array::arrays::{Dict, PrimitiveArray};
use vortex_array::dtype::DType;
use vortex_array::{Array, ArrayRef, IntoArray, VortexSessionExecute};
use vortex_error::{VortexExpect as _, VortexResult};
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::layouts::struct_::Struct as StructLayout;
use vortex_layout::segments::SegmentSource;
use vortex_layout::{LayoutChildType, LayoutRef};
use vortex_session::VortexSession;

use crate::{OwnedSortedProbe, SortedProbe};

mod bounds;
mod leaves;
mod reads;

pub use leaves::{FlatLeaf, fetch_flat, flat_leaves};

/// A dictionary layout's values leaf, shared by every codes leaf beneath it:
/// fetched and reconstructed in its wire encoding on first use, then cached.
struct DictValues {
    layout: FlatLayout,
    cell: OnceLock<ArrayRef>,
}

impl DictValues {
    /// The values array, fetched through `source` on first use.
    async fn array(
        &self,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<ArrayRef> {
        if let Some(values) = self.cell.get() {
            return Ok(values.clone());
        }
        let values = fetch_flat(&self.layout, source, session).await?;
        let _ = self.cell.set(values);
        Ok(self
            .cell
            .get()
            .vortex_expect("values cell was just populated")
            .clone())
    }
}

/// A fetched chunk leaf: its resolved probe, or the array itself when the
/// chunk's encoding declines resolution, which a take still reads.
enum FetchedLeaf {
    Probe(OwnedSortedProbe),
    Declined(ArrayRef),
}

impl FetchedLeaf {
    /// The resolved probe; `None` when the encoding declined it.
    fn probe(&self) -> Option<&OwnedSortedProbe> {
        match self {
            Self::Probe(probe) => Some(probe),
            Self::Declined(_) => None,
        }
    }

    /// The chunk's array in its wire encoding.
    fn array(&self) -> &ArrayRef {
        match self {
            Self::Probe(probe) => probe.array(),
            Self::Declined(array) => array,
        }
    }
}

/// One flat chunk leaf, never empty: its layout, its first row in the
/// column, the dictionary its values index into (when it holds a
/// `vortex.dict` layout's codes), and its [`FetchedLeaf`] (filled on first
/// use).
struct ChunkLeaf {
    layout: FlatLayout,
    row_offset: u64,
    row_count: u64,
    dict: Option<Arc<DictValues>>,
    cell: OnceLock<FetchedLeaf>,
    /// The chunk's last value, read once from its probe: the chunk bisection
    /// compares against it, and a probe's `value_at` can cost a search of its
    /// own (a RunEnd one searches its run ends).
    last: OnceLock<u64>,
}

impl ChunkLeaf {
    /// The column row past the leaf's last row.
    fn end(&self) -> u64 {
        self.row_offset + self.row_count
    }
}

/// The flat chunk leaves of one non-nullable unsigned-integer column of a
/// struct layout, addressable for global bounds queries and point reads.
///
/// [`Self::lower_bound`] and [`Self::bounds`] require the column to be sorted
/// ascending across the whole file, a caller contract as for
/// [`SortedProbe`](crate::SortedProbe). [`Self::value_at`] is exact
/// regardless of sort order. Rows are `u64` column positions.
pub struct ColumnChunks {
    chunks: Vec<ChunkLeaf>,
    row_count: u64,
    dtype: DType,
}

impl ColumnChunks {
    /// Walks `root` (a struct layout) to `field`'s child and takes its
    /// [`flat_leaves`]: the column's values, or the codes of the dictionary
    /// layouts encoding it, each decoding through its dictionary's values
    /// leaf. Returns `None` when the shape or the field's dtype (non-nullable
    /// unsigned integer) is unsupported.
    pub fn from_struct_layout(root: &LayoutRef, field: &str) -> Option<Self> {
        root.as_opt::<StructLayout>()?;
        let column = (0..root.nslots()).find_map(|i| {
            matches!(root.slot_type(i), Some(LayoutChildType::Field(ref name)) if name.as_ref() == field)
                .then(|| root.slot(i).ok().flatten())
                .flatten()
        })?;
        let dtype = column.dtype().clone();
        if !dtype.is_unsigned_int() || dtype.is_nullable() {
            return None;
        }

        let row_count = column.row_count();
        let mut chunks: Vec<ChunkLeaf> = Vec::new();
        for leaf in flat_leaves(&column)? {
            // A dictionary's codes leaves are adjacent and name its one
            // values leaf (one segment): they share one cache of it.
            let prev = chunks.last().and_then(|prev| prev.dict.as_ref());
            let dict = leaf.dict_values.map(|layout| match prev {
                Some(shared) if shared.layout.segment_id() == layout.segment_id() => {
                    Arc::clone(shared)
                }
                _ => Arc::new(DictValues {
                    layout,
                    cell: OnceLock::new(),
                }),
            });
            chunks.push(ChunkLeaf {
                row_offset: leaf.row_offset,
                row_count: leaf.layout.row_count(),
                layout: leaf.layout,
                dict,
                cell: OnceLock::new(),
                last: OnceLock::new(),
            });
        }
        Some(Self {
            chunks,
            row_count,
            dtype,
        })
    }

    /// Number of rows in the column.
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    /// The column's dtype (a non-nullable unsigned integer, by construction).
    pub fn dtype(&self) -> &DType {
        &self.dtype
    }

    /// Number of flat chunk leaves the column is cut into.
    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    /// How many chunk leaves have been fetched so far: those whose probe was
    /// resolved and those whose encoding declined it.
    #[doc(hidden)]
    pub fn fetched_chunks(&self) -> usize {
        self.chunks
            .iter()
            .filter(|chunk| chunk.cell.get().is_some())
            .count()
    }

    /// Index of the chunk leaf holding `row`: the leaf count for a row past
    /// every leaf.
    fn leaf_holding(&self, row: u64) -> usize {
        self.chunks.partition_point(|c| c.end() <= row)
    }

    /// The chunk's resolved probe, fetched through `source` and resolved on
    /// first use; `None` when its encoding declines.
    async fn chunk_probe(
        &self,
        idx: usize,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<&OwnedSortedProbe>> {
        Ok(self.chunk_leaf(idx, source, session).await?.probe())
    }

    /// The chunk's [`FetchedLeaf`], fetched through `source` and resolved on
    /// first use. A codes leaf is composed with its dictionary's values
    /// before resolution, so the probe, or the declined array, reads the
    /// column's values.
    async fn chunk_leaf(
        &self,
        idx: usize,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<&FetchedLeaf> {
        let leaf = &self.chunks[idx];
        if leaf.cell.get().is_none() {
            let array = fetch_flat(&leaf.layout, source, session).await?;
            let array = match &leaf.dict {
                None => array,
                Some(dict) => {
                    let values = dict.array(source, session).await?;
                    Array::<Dict>::try_new(array, values)?.into_array()
                }
            };
            // VORTEX_RDF_ENCODED_SEARCH=0: the leaf is decoded first and its decoded values searched.
            use crate::counters::{LEAF_DECODED, LEAF_ENCODED, note};
            let array = if crate::encoded_search_enabled()
                || !array.dtype().is_unsigned_int()
                || array.dtype().is_nullable()
            {
                note(LEAF_ENCODED, array.len());
                array
            } else {
                note(LEAF_DECODED, array.len());
                let mut ctx = session.create_execution_ctx();
                array.execute::<PrimitiveArray>(&mut ctx)?.into_array()
            };
            let fetched = match OwnedSortedProbe::resolve(array.clone()) {
                Some(probe) => FetchedLeaf::Probe(probe),
                None => FetchedLeaf::Declined(array),
            };
            let _ = leaf.cell.set(fetched);
        }
        Ok(leaf
            .cell
            .get()
            .vortex_expect("chunk cell was just populated"))
    }
}

/// A row window of a [`ColumnChunks`] column inside one chunk leaf, from
/// [`ColumnChunks::leaf_rows`]: bounds searches within the window and point
/// reads through the leaf's probe, in the column's absolute rows.
pub struct LeafRows<'a> {
    probe: &'a SortedProbe<'a>,
    row_offset: u64,
    window: Range<usize>,
}

/// Reports the column's shape and how much of it has been fetched: a fetched
/// chunk has already cost a segment read.
impl std::fmt::Debug for ColumnChunks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ColumnChunks")
            .field("row_count", &self.row_count)
            .field("dtype", &self.dtype)
            .field("chunks", &self.chunk_count())
            .field(
                "dictionary_coded",
                &self.chunks.iter().filter(|c| c.dict.is_some()).count(),
            )
            .field("fetched", &self.fetched_chunks())
            .finish()
    }
}
