//! Opening a serialized store: the file constructors (memory-mapped, or
//! loaded whole; behind `file-io`, in [`file`](mod@file)), the bytes
//! constructors, and the component-roster interpretation every open path
//! shares ([`ComponentRoster`]).

use crate::error::{Result, VortexRdfError};
use crate::io::container;
use crate::io::read;
use crate::session::VORTEX_SESSION;
use crate::store::indexes::{ComponentIdentity, adopt_component, check_component_rows};
use crate::store::layouts::dictionary::values::ValueFields;
use crate::store::layouts::dictionary::{TermDictionary, TypeSectionMap};
use crate::store::layouts::{DictAccess, LayoutStrategy};
use crate::store::predicate_counts::PredicateStats;

use std::sync::Arc;

use vortex_array::arrays::StructArray;
use vortex_array::dtype::DType;
use vortex_array::{IntoArray, VortexSessionExecute};

use crate::store::VortexRdfStore;
use crate::store::construct::resolved_layout;
use crate::store::indexes::COL_RID;
use crate::store::resident::CodeTable;
use crate::store::schema::{CODE_PTYPE, ROW_ID_PTYPE, is_code_column_name};
use crate::zone_stats::quad_zones::QuadZones;

#[cfg(feature = "file-io")]
pub(super) mod file;

/// Refuse a table whose id columns are integers of another width than this
/// version reads: an integer `s`, `p`, `o`, `g` (the quad table and the copy
/// index's children) or `val` (the reference index's) is read as a `u64` code
/// ([`TermCode`](crate::store::TermCode)) and an index child's `rid` as a
/// `u64` row id ([`RowId`](crate::store::RowId)), so a file with narrower
/// codes or row ids must not open. `table` names the table in the error.
pub(in crate::store) fn check_id_columns(table: &str, dtype: &DType) -> Result<()> {
    let DType::Struct(fields, _) = dtype else {
        return Ok(());
    };
    for (name, field) in fields.names().iter().zip(fields.fields()) {
        let DType::Primitive(ptype, _) = field else {
            continue;
        };
        if is_code_column_name(name.as_ref()) && ptype != CODE_PTYPE {
            return Err(VortexRdfError::Deserialization(format!(
                "the {table} column {name} holds {ptype} term codes, but this version of \
                 vortex-rdf reads {CODE_PTYPE} codes only; rebuild the store from its RDF \
                 source"
            )));
        }
        if name.as_ref() == COL_RID && ptype != ROW_ID_PTYPE {
            return Err(VortexRdfError::Deserialization(format!(
                "the {table} column {name} holds {ptype} row ids, but this version of \
                 vortex-rdf reads {ROW_ID_PTYPE} row ids only; rebuild the store from its RDF \
                 source"
            )));
        }
    }
    Ok(())
}

/// What one entry of a store's component roster means to this version.
enum ComponentKind {
    /// The required `dictionary` child (the Dictionary layout's terms).
    Dict,
    /// A known index child: the registry row carrying the identity an
    /// in-memory [`IndexComponent`](crate::store::indexes::IndexComponent)
    /// adopts and the index type it makes queryable.
    Index(&'static ComponentIdentity),
    /// The `stats:predicates` child: each predicate's counts, which only a
    /// view's statistics read.
    Counts,
    /// The `dictionary:windows` child: the bounds of the dictionary child's
    /// windows, which only a file-backed dictionary's open reads.
    DictBounds,
    /// An optional component this version does not interpret: ignoring it
    /// cannot change query results.
    Skip,
}

/// Interpret one component descriptor for every open path (through
/// [`ComponentRoster::of`]). Refused: a dictionary child of an unknown
/// implementation or of any version but
/// [`DICT_VERSION`](container::DICT_VERSION), an index child newer than
/// [`INDEX_VERSION`](container::INDEX_VERSION) or with id columns of another
/// width, and an *uninterpretable required* component, since skipping one
/// would change query results. An index child is
/// classified by its implementation slug alone, never by its name, and so
/// are the `stats:predicates` and `dictionary:windows` children; one newer
/// than [`PREDICATE_COUNTS_VERSION`](container::PREDICATE_COUNTS_VERSION) or
/// [`DICT_BOUNDS_VERSION`](container::DICT_BOUNDS_VERSION) is
/// uninterpretable like any unknown component, so skipped while optional.
fn classify_component(descriptor: &container::StoreComponentDescriptor) -> Result<ComponentKind> {
    if descriptor.name == container::DICT_COMPONENT_NAME {
        if descriptor.implementation != container::DICT_IMPLEMENTATION {
            return Err(VortexRdfError::Deserialization(format!(
                "unsupported dictionary component implementation: {} v{}",
                descriptor.implementation, descriptor.version
            )));
        }
        // Fail closed on a layout this reader was never checked against.
        if descriptor.version > container::DICT_VERSION {
            return Err(VortexRdfError::Deserialization(format!(
                "unsupported dictionary component version: this store's dictionary component \
                 is version {}, but this version of vortex-rdf reads up to version {}; \
                 open it with a newer vortex-rdf",
                descriptor.version,
                container::DICT_VERSION
            )));
        }
        // An earlier one sorts its terms by spelling: every search would miss.
        if descriptor.version < container::DICT_VERSION {
            return Err(VortexRdfError::Deserialization(format!(
                "unsupported dictionary component version: this store's dictionary component \
                 is version {}, whose terms an earlier vortex-rdf sorted by spelling, but this \
                 version of vortex-rdf reads version {} only, sorted by type and value; \
                 build the store again with this version",
                descriptor.version,
                container::DICT_VERSION
            )));
        }
        return Ok(ComponentKind::Dict);
    }
    if let Some(known) = crate::store::indexes::known_component(&descriptor.implementation) {
        // Fail closed on a layout this reader was never checked against.
        if descriptor.version > container::INDEX_VERSION {
            return Err(VortexRdfError::Deserialization(format!(
                "unsupported index component version: this store's component {} is version {}, \
                 but this version of vortex-rdf reads up to version {}; it was written by a \
                 newer vortex-rdf, so open it with a newer version of vortex-rdf",
                descriptor.name,
                descriptor.version,
                container::INDEX_VERSION
            )));
        }
        check_id_columns(&descriptor.name, &descriptor.dtype)?;
        return Ok(ComponentKind::Index(known));
    }
    if descriptor.implementation == container::PREDICATE_COUNTS_IMPLEMENTATION
        && descriptor.version <= container::PREDICATE_COUNTS_VERSION
    {
        return Ok(ComponentKind::Counts);
    }
    if descriptor.implementation == container::DICT_BOUNDS_IMPLEMENTATION
        && descriptor.version <= container::DICT_BOUNDS_VERSION
    {
        return Ok(ComponentKind::DictBounds);
    }
    if descriptor.required {
        return Err(VortexRdfError::Deserialization(format!(
            "this store carries a required component this version cannot \
             interpret: {} ({} v{})",
            descriptor.name, descriptor.implementation, descriptor.version
        )));
    }
    Ok(ComponentKind::Skip)
}

/// One known index child of a store's component roster: the registry row its
/// implementation slug names and its slot in the inventory (descriptor
/// `components[slot]`, which only the open paths read). Its rows are in its
/// key order, as every index child's are, whatever its descriptor's `sorted`
/// says.
pub(in crate::store) struct IndexChild {
    pub(in crate::store) identity: &'static ComponentIdentity,
    pub(super) slot: usize,
}

/// A store's component roster as this version reads it, classified once at
/// open: the slots of its dictionary child, its known index children, in
/// inventory order, and its predicate counts. Skipped components are left out, so whatever reaches a
/// child through the roster (the resolvers, the listing, the adoptions)
/// reaches only the children classified here.
pub(super) struct ComponentRoster {
    /// The slot of the `dictionary` child the quad table's codes read. Only
    /// the Dictionary layout has codes, and the quad table's dtype alone
    /// decides the layout, so a dictionary child beside string columns is
    /// left out like a skipped component.
    pub(super) dict: Option<usize>,
    /// That child's `bracketed_iris` provenance; `false` without one.
    pub(super) dict_bracketed_iris: bool,
    /// That child's type section map, its first section at code 0; no
    /// sections without one.
    pub(super) dict_sections: TypeSectionMap,
    /// The known index children, in inventory order.
    pub(super) index_children: Vec<IndexChild>,
    /// The slot of the first `stats:predicates` child. Only the Dictionary
    /// layout has the codes it counts by, so one beside string columns is
    /// left out like a skipped component.
    pub(super) predicate_counts: Option<usize>,
    /// The slot of the first `dictionary:windows` child, the bounds of the
    /// dictionary child's windows; left out beside string columns, as the
    /// dictionary child is.
    pub(super) dict_bounds: Option<usize>,
}

impl ComponentRoster {
    /// The roster of the native store file `file`, refused unless this
    /// version can read it, by the checks every open runs before it reads a
    /// row: the root must be the native store layout, the quad table's id
    /// columns this version's width ([`check_id_columns`]) and every
    /// component interpretable ([`classify_component`]); then each known
    /// index child must hold one row per quad ([`check_component_rows`]).
    /// The structural refusals come first: a roster at fault both ways is
    /// refused for its structure.
    pub(super) fn of(file: &vortex_file::VortexFile) -> Result<Self> {
        if !container::is_native_file(file) {
            return Err(read::unsupported_file_error(file));
        }
        check_id_columns("quad table", file.dtype())?;
        let root = file
            .footer()
            .layout()
            .as_::<container::RdfStoreLayoutVTable>();
        let descriptors = &root.data().components;
        let dictionary_layout =
            LayoutStrategy::from_dtype(file.dtype()) == LayoutStrategy::Dictionary;
        let mut roster = Self {
            dict: None,
            dict_bracketed_iris: false,
            dict_sections: TypeSectionMap::empty(0),
            index_children: Vec::new(),
            predicate_counts: None,
            dict_bounds: None,
        };
        for (slot, descriptor) in descriptors.iter().enumerate() {
            match classify_component(descriptor)? {
                ComponentKind::Dict if dictionary_layout => {
                    roster.dict = Some(slot);
                    roster.dict_bracketed_iris = descriptor.bracketed_iris;
                    let sections = descriptor.sections.as_ref().ok_or_else(|| {
                        VortexRdfError::Deserialization(
                            "the dictionary component's descriptor holds no type sections".into(),
                        )
                    })?;
                    roster.dict_sections = TypeSectionMap::from_wire(sections, 0)?;
                    // Its value columns are read by what it declares of them.
                    ValueFields::declared(
                        &descriptor.dtype,
                        &descriptor.rules,
                        &roster.dict_sections,
                    )?;
                }
                ComponentKind::Index(identity) => {
                    roster.index_children.push(IndexChild { identity, slot })
                }
                ComponentKind::Counts if dictionary_layout => {
                    roster.predicate_counts.get_or_insert(slot);
                }
                ComponentKind::DictBounds if dictionary_layout => {
                    roster.dict_bounds.get_or_insert(slot);
                }
                ComponentKind::Dict
                | ComponentKind::Counts
                | ComponentKind::DictBounds
                | ComponentKind::Skip => {}
            }
        }
        for child in &roster.index_children {
            check_component_rows(
                &descriptors[child.slot].name,
                container::component_child(root, child.slot)?.row_count(),
                file.row_count(),
            )?;
        }
        Ok(roster)
    }
}

impl VortexRdfStore {
    /// Load a store from Vortex file bytes ([`to_bytes`](Self::to_bytes)'s
    /// output, or a `.vortex` file read into memory): the quad child is read
    /// into an in-memory base, the dictionary child is lifted resident, the
    /// predicate counts are read, and the index children become in-memory
    /// components adopted *un-executed* (buffer-backed) and canonicalized on
    /// their first use, so a load pays only an index's zone tables for an
    /// index it never queries.
    ///
    /// The subject binary-search stamp is restored from the file's own
    /// provenance, never assumed: only when the root metadata records a
    /// sorted build. An index child is searched whatever its descriptor's
    /// `sorted` says: its rows are in its key order by definition.
    /// Runs without a runtime handle: buffer-backed segment reads resolve
    /// synchronously.
    pub async fn from_bytes(bytes: &[u8]) -> Result<Self> {
        // The borrowed form's one copy: the caller lends a slice, and the
        // file machinery hands out refcounted slices of a buffer it must keep
        // alive. A caller that owns the bytes hands them to
        // `from_bytes_owned` and skips it.
        Self::from_bytes_owned(bytes.to_vec()).await
    }

    /// [`from_bytes`](Self::from_bytes) taking ownership of the buffer: the
    /// file machinery slices it refcounted, so no copy is made. Use it
    /// whenever the caller already owns the bytes; `from_bytes` copies a
    /// borrowed slice into one.
    pub async fn from_bytes_owned(bytes: impl Into<vortex_buffer::ByteBuffer>) -> Result<Self> {
        let file = read::open_store_buffer(bytes.into())?;
        // Refused before a row is read, for a fault of the roster too.
        let roster = ComponentRoster::of(&file)?;
        // The root scan is the transparent quad child.
        let quads = read::scan_all_reader(file.layout_reader()?).await?;
        let root = file.footer().layout();
        let typed = root.as_::<container::RdfStoreLayoutVTable>();
        // The base's zone bounds, from the quad child's zone maps.
        let zones = QuadZones::read(
            &container::quad_source(typed)?,
            &file.segment_source(),
            CodeTable::Base,
        )
        .await?;
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let quads = quads.execute::<StructArray>(&mut ctx)?.into_array();
        // Restore the subject stamp from the file's recorded provenance,
        // through the same helper every materializing read path uses.
        let quads = crate::store::array::with_subject_stamp(quads, typed.data().quads_sorted)?;

        // A reader of the roster's component in `slot`, over the buffer.
        let reader = |slot: usize| container::component_reader(&file, slot);
        let dict = match roster.dict {
            Some(slot) => Some(DictAccess::Resident(Arc::new(
                TermDictionary::from_child_reader(
                    reader(slot)?,
                    roster.dict_sections.clone(),
                    roster.dict_bracketed_iris,
                )
                .await?,
            ))),
            None => None,
        };
        // Adopted by reader, nothing read but the zone tables of its code
        // columns and, under a string layout, of its graph column: the
        // child's scan and canonicalization wait for the component's first
        // use (an index probe, serialization). Sound because each reader
        // sits over the buffer the file was opened from (see
        // `adopt_component`).
        let source = file.segment_source();
        let mut components = Vec::with_capacity(roster.index_children.len());
        for child in &roster.index_children {
            let table = container::component_child(typed, child.slot)?;
            let zones = QuadZones::read(&table, &source, CodeTable::Component).await?;
            components.push(adopt_component(child.identity, reader(child.slot)?).with_zones(zones));
        }
        let predicate_stats = match roster.predicate_counts {
            Some(slot) => {
                PredicateStats::from_child_reader(reader(slot)?, file.row_count()).await?
            }
            None => None,
        };
        let layout = resolved_layout(dict, quads.dtype())?;
        Self::assemble_resident(
            quads,
            components,
            layout,
            zones,
            predicate_stats.map(Arc::new),
        )
    }
}
