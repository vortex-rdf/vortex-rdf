//! Serialization: a store's parts (rows, components and dictionary), which
//! `to_bytes` writes and the in-memory open (`from_file_in_memory`) adopts.

use crate::error::Result;
use crate::store::Backend;
#[cfg(feature = "file-io")]
use crate::store::FileBase;
use crate::store::builders::BuiltArray;
use crate::store::layouts::ResolvedLayout;

#[cfg(feature = "file-io")]
use crate::observe::observe;
use crate::store::VortexRdfStore;
#[cfg(feature = "file-io")]
use crate::store::persist::open::file::scanned_index_components;

impl BuiltArray {
    /// These parts as a single-chunk [`BuiltStream`] for the writer: the rows
    /// as the one chunk, each component as a write, the dictionary beside
    /// them, and the rows' subject stamp as the root's `quads_sorted`. A
    /// Dictionary-layout primary comes with its dictionary
    /// (`to_serializable_parts` always pairs them) and its predicate counts:
    /// the parts' own, or counted off the rows when the parts have none (a
    /// narrowed view's rows, or a store's opened from a file without them).
    ///
    /// [`BuiltStream`]: crate::store::builders::BuiltStream
    pub(crate) fn into_stream(self) -> Result<crate::store::builders::BuiltStream> {
        use crate::store::array::subject_sorted;
        use crate::store::indexes::IndexComponent;
        use crate::store::layouts::LayoutStrategy;
        use crate::store::predicate_counts::PredicateStats;
        use futures::StreamExt as _;

        let BuiltArray {
            array,
            components,
            dict,
            predicate_stats,
        } = self;
        let codes = LayoutStrategy::from_dtype(array.dtype()) == LayoutStrategy::Dictionary;
        debug_assert!(
            !codes || dict.is_some(),
            "to_serializable_parts always pairs a Dictionary primary with its dictionary"
        );
        let predicate_stats = match predicate_stats {
            None if codes => Some(std::sync::Arc::new(PredicateStats::of_rows(&array)?)),
            stats => stats,
        };
        let components = components
            .iter()
            .map(IndexComponent::to_stream)
            .collect::<Result<Vec<_>>>()?;
        let quads_sorted = subject_sorted(&array);
        Ok(crate::store::builders::BuiltStream {
            dtype: array.dtype().clone(),
            chunks: futures::stream::once(async move { Ok(array) }).boxed(),
            components,
            quads_sorted,
            dict: dict.map(crate::store::builders::BuiltDict::Resident),
            predicate_counts: predicate_stats.map(crate::store::builders::BuiltCounts::Resident),
            write_concurrency: None,
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            runs: None,
        })
    }
}

impl VortexRdfStore {
    /// This store's serializable parts, as a [`BuiltArray`]: the rows this
    /// view covers, as one array of primary columns, their sortedness
    /// traveling as their `s` column's stamp, the index components
    /// describing them and, under the Dictionary layout, the term dictionary
    /// their codes address. `to_bytes` writes them
    /// ([`BuiltArray::into_stream`]) and the in-memory open
    /// (`from_file_in_memory`) adopts them back
    /// ([`from_parts`](Self::from_parts)).
    ///
    /// Components come only when their `rid`s address the returned rows: an
    /// unrefined view passes its components through (in memory) or lifts its
    /// index children (file); a narrowed view returns none, its gathered rows
    /// being renumbered. The store's predicate counts come the same way,
    /// only for an unrefined view: a narrowed view's rows are counted when
    /// they are written.
    ///
    /// The parts carry the store's own dictionary, a file-backed one lifted
    /// resident for the write, and the rows are read alone (`base_read`),
    /// which never materializes components.
    pub(crate) async fn to_serializable_parts(&self) -> Result<BuiltArray> {
        let owner_shaped = self.quads.is_unrefined();
        let base = self.base_selected_rows().await?;
        let components = if owner_shaped {
            match &self.quads.backend {
                Backend::InMemory(memory) => memory.components.to_vec(),
                // An unrefined file view reads its index children
                // wholesale, so a file-backed store's serialization (and
                // its in-memory open) keeps its indexes.
                #[cfg(feature = "file-io")]
                Backend::File(FileBase { file, .. }) => scanned_index_components(file).await?,
            }
        } else {
            Vec::new()
        };
        let dict = match &self.layout {
            ResolvedLayout::Dictionary(access) => Some(access.ensure_resident().await?),
            _ => None,
        };
        Ok(BuiltArray {
            array: base,
            components,
            dict,
            predicate_stats: self.predicate_stats.clone().filter(|_| owner_shaped),
        })
    }

    /// This store as native-container bytes, the bindings' exchange format:
    /// the quad table as the transparent root child, the dictionary and index
    /// children as auxiliary children. Read back with
    /// [`from_bytes`](Self::from_bytes), or written as a `.vortex` file.
    ///
    /// A store opened from a file it has not narrowed is that file: its
    /// mapped bytes are copied as they are, with no row read or written.
    pub async fn to_bytes(&self) -> Result<Vec<u8>> {
        if self.has_pending_keeps() {
            return Box::pin(self.resolved().await?.to_bytes()).await;
        }
        #[cfg(feature = "file-io")]
        if let Some(bytes) = self.untouched_file_bytes() {
            observe!(BytesCopied);
            return Ok(bytes.as_slice().to_vec());
        }
        let parts = self.to_serializable_parts().await?;
        let start = crate::debug::timer();
        let mut bytes = Vec::new();
        crate::io::write::built_stream_to_vortex_writer(parts.into_stream()?, &mut bytes).await?;
        log::debug!(
            "[persist::serialize::to_bytes] Vortex writing took {:?}",
            crate::debug::elapsed(start)
        );
        Ok(bytes)
    }

    /// The bytes of the file this store was opened from, while the store is
    /// still exactly that file's: a mapped file's base with no pushed-down
    /// filter and an all-rows selection. `None` otherwise, and for a file not
    /// mapped.
    #[cfg(feature = "file-io")]
    fn untouched_file_bytes(&self) -> Option<&vortex_buffer::ByteBuffer> {
        let Backend::File(FileBase { file, .. }) = &self.quads.backend else {
            return None;
        };
        if self.quads.is_unrefined() {
            file.bytes()
        } else {
            None
        }
    }
}
