//! Opening a store file at a path: memory-mapped
//! ([`from_file`](VortexRdfStore::from_file)) or loaded whole
//! ([`from_file_in_memory`](VortexRdfStore::from_file_in_memory)), both
//! through one open; and a file view's index children lifted into in-memory
//! components ([`scanned_index_components`]).

use std::sync::Arc;

use crate::error::Result;
use crate::io::container;
use crate::io::file::{FileAccess, open_vortex_file};
use crate::io::read;
use crate::store::construct::resolved_layout;
use crate::store::indexes::IndexComponent;
use crate::store::layouts::DictAccess;
use crate::store::layouts::dictionary::TermDictionary;
use crate::store::predicate_counts::PredicateStats;
use crate::store::resident::CodeTable;
use crate::store::{
    Backend, FileBase, FileFilter, QuadsSource, VortexRdfStore, array::into_struct_array,
    indexes::Indexes, layouts::dictionary::FileBackedDict, persist::native_file::NativeStoreFile,
};
use crate::zone_stats::quad_zones::QuadZones;

/// The zone maps of a store file's index children, by component name, as
/// an in-memory component keeps them ([`QuadZones::read`] of each child's
/// table): its code columns' and, under a string layout, its graph
/// column's, read concurrently, each from its columns' zone tables through
/// `source`. A column whose zone table is missing or shaped otherwise has
/// no map; one that fails to decode fails the open, as the quad child's
/// does.
async fn component_zones(
    file: &NativeStoreFile,
    source: &Arc<dyn vortex_layout::segments::SegmentSource>,
) -> Result<Vec<(&'static str, QuadZones)>> {
    let reads = file.index_children().iter().map(|child| async move {
        let table = file.index_child_layout(child)?;
        let zones = QuadZones::read(&table, source, CodeTable::Component).await?;
        Result::Ok((child.identity.name, zones))
    });
    futures::future::try_join_all(reads).await
}

/// Lift an unrefined file view's index children into in-memory components:
/// each known child of the file's roster is scanned whole and executed to its
/// rows (every consumer, a write or an in-memory open, reads them at once).
pub(in crate::store) async fn scanned_index_components(
    file: &NativeStoreFile,
) -> Result<Vec<IndexComponent>> {
    let mut components = Vec::with_capacity(file.index_children().len());
    for child in file.index_children() {
        let scanned = read::scan_all_reader(file.index_child_reader(child)?).await?;
        components.push(IndexComponent::built(
            child.identity,
            into_struct_array(scanned)?,
        ));
    }
    Ok(components)
}

impl VortexRdfStore {
    /// Open a store file memory-mapped (`memmap2`, through Vortex's
    /// `open_buffer`): a segment read is a slice of the map, so what stays in
    /// RAM is the kernel's page cache (file-backed, reclaimable) and the
    /// dictionary's bounded window cache, never a copy of the file on this
    /// process's heap. Only the footer is read up front, plus, under the
    /// Dictionary layout, the dictionary child's per-window term bounds and
    /// the predicate counts (a row per predicate).
    ///
    /// The file is read in place for the store's lifetime: it must not be
    /// truncated or rewritten while open. Replacing it by a rename (as the
    /// file writers do) is fine on Unix,
    /// where the mapping keeps the old file; Windows refuses to rename over a
    /// mapped file. Network filesystems are not supported for mapping.
    pub async fn from_file<P: AsRef<std::path::Path>>(path: P) -> Result<Self> {
        Self::open_file(path, FileAccess::Mapped).await
    }

    /// Load a store file whole into memory (quad rows, dictionary and every
    /// index child) through Vortex's file reader rather than a mapping, so the
    /// loaded store owns its memory and never reads the file again (Python's
    /// `in_memory=True`). Each column keeps its compressed form wherever a
    /// match can bind it directly.
    pub async fn from_file_in_memory<P: AsRef<std::path::Path>>(path: P) -> Result<Self> {
        let opened = Self::open_file(path, FileAccess::Read).await?;
        // The base's zone bounds come from the file's zone maps (its rows are
        // the file's quad rows, in file order), read beside the parts so the
        // two reads' waits overlap.
        let file = &opened
            .quads
            .file()
            .expect("a store opened from a file reads that file")
            .file;
        let (quads, source) = (file.quad_layout()?, file.segment_source());
        let (mut parts, zones, mut children) = futures::try_join!(
            opened.to_serializable_parts(),
            QuadZones::read(&quads, &source, CodeTable::Base),
            component_zones(file, &source),
        )?;
        // Each index component keeps its child's zone maps.
        parts.components = parts
            .components
            .into_iter()
            .map(|component| {
                let zones = children
                    .iter_mut()
                    .find(|(name, _)| *name == component.identity.name)
                    .map(|(_, zones)| std::mem::take(zones))
                    .unwrap_or_default();
                component.with_zones(zones)
            })
            .collect();
        Self::from_parts(parts, zones)
    }

    /// The open behind both: footer, component roster and resolved layout,
    /// the file reached through `access`. The dictionary stays in its child,
    /// read through the leaves a probe or decode touches, unless the child's
    /// shape declines that handle: then it is held whole, the only way left
    /// to read it.
    async fn open_file<P: AsRef<std::path::Path>>(path: P, access: FileAccess) -> Result<Self> {
        // The footer only (schema and layout metadata); no row is read yet.
        // The handle owns the reader tree, so this store and the views
        // derived from it share decoded zone-map stats; it refuses a file this
        // version cannot read and classifies its roster once
        // (`ComponentRoster::of`).
        let file = Arc::new(NativeStoreFile::try_new(
            open_vortex_file(path.as_ref(), access).await?,
        )?);
        log::debug!(
            "[open] {} {}",
            path.as_ref().display(),
            if file.is_mapped() {
                "memory-mapped"
            } else {
                "through the file reader"
            }
        );
        // The roster's known index children map onto the index set, in
        // roster order.
        let mut indexes: Indexes = Vec::new();
        for child in file.index_children() {
            if !indexes.contains(&child.identity.index) {
                indexes.push(child.identity.index);
            }
        }
        // The roster holds a dictionary under the Dictionary layout only.
        let dict = match FileBackedDict::open(&file).await? {
            Some(dict) => Some(DictAccess::FileBacked(dict)),
            // One full scan of the dictionary child; the chunks keep their
            // FSST.
            None => match file.component_reader(container::DICT_COMPONENT_NAME)? {
                Some(reader) => Some(DictAccess::Resident(Arc::new(
                    TermDictionary::from_child_reader(
                        reader,
                        file.dict_sections().clone(),
                        file.dict_bracketed_iris(),
                    )
                    .await?,
                ))),
                None => None,
            },
        };
        let layout = resolved_layout(dict, file.dtype())?;
        // A few rows, one per predicate: read now, so the statistics read
        // nothing.
        let predicate_stats = match file.predicate_counts_reader()? {
            Some(reader) => PredicateStats::from_child_reader(reader, file.row_count()).await?,
            None => None,
        };
        // No filter and no selection yet: this view covers all quad rows.
        // A file-backed store holds no in-memory components (a `FileBase`
        // has no place for them): resolution reaches the index children
        // through pushed-down scans.
        Ok(Self {
            layout,
            indexes,
            pending_keeps: None,
            generation: crate::store::next_generation(),
            predicate_stats: predicate_stats.map(Arc::new),
            predicate_counts: None,
            quads: QuadsSource::new(Backend::File(FileBase {
                file,
                filter: FileFilter::None,
                serve: None,
                constant_run: None,
            })),
        })
    }
}
