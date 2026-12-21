//! Secondary-index vocabulary and the store's dispatch into it: the
//! [`IndexType`] enum and its exhaustive dispatch into the per-index modules
//! (persisted-child identities, the children an in-memory build emits over
//! an [`IndexInput`], the probe a pattern shape chooses), the resolution
//! currency both backends answer in (`IndexResolution`, `ResolvedRoles`, the
//! eager/lazy `ResolvedRowIds` and its `LazyRowIds` recipe), and the
//! planners that try a store's indexes in preference order.
//!
//! A leaf (`copy`, `reference`) owns an index's column names, sort orders,
//! child builds and probe choice; the hub names no column but the primary
//! row id every child carries ([`COL_RID`]). Every probe runs through one
//! resolver per backend, `resolve` in memory and `file` on file. `serve`
//! (reading matched quads out of an index's own columns) and `components`
//! (the persisted-child model and the slug registry) are re-exported here,
//! so callers see one `indexes::` surface.

#[cfg(feature = "file-io")]
use std::sync::Arc;
use std::sync::OnceLock;

#[cfg(feature = "file-io")]
use vortex_buffer::Buffer;

use crate::error::{Result, VortexRdfError};
use crate::store::RawQuad;
use crate::store::layouts::dictionary::QuadCodes;
use crate::store::layouts::{PatternCodes, QuadPattern, ResolvedLayout};
use crate::store::schema::RowId;
use resolve::IndexProbe;

pub(crate) mod components;
pub(crate) mod copy;
#[cfg(feature = "file-io")]
pub(crate) mod file;
mod graph_check;
mod lazy_ids;
pub(crate) mod reference;
mod resolve;
#[cfg(feature = "file-io")]
mod rid_reads;
mod row_ids;
pub(crate) mod serve;

pub(crate) use components::{
    ComponentIdentity, IndexComponent, adopt_component, check_component_rows,
    indexes_from_components, known_component,
};
pub(crate) use lazy_ids::{CheckedRun, ComponentRun, LazyRowIds};
pub(crate) use serve::ServedSpan;
#[cfg(feature = "file-io")]
pub(crate) use serve::{FileServePlan, PlanRead};
pub(crate) use serve::{InMemoryServePlan, KeyRole, ServedKeys, ServedRows};

/// What `cell` holds, computed by `init` on the first call and kept; two
/// callers racing on the first call may both compute, and whichever stores
/// first wins.
pub(in crate::store) fn get_or_try_init<T: Clone>(
    cell: &OnceLock<T>,
    init: impl FnOnce() -> Result<T>,
) -> Result<T> {
    if let Some(value) = cell.get() {
        return Ok(value.clone());
    }
    let value = init()?;
    Ok(cell.get_or_init(|| value).clone())
}

/// The primary-row-id column every persisted index child carries beside its
/// own columns: the currency every resolution answers in, and the one column
/// name the index families share.
pub(crate) const COL_RID: &str = "rid";

/// A table of a store whose code columns a read searches, or whose zone
/// maps it asks for: the quad table, a copy index's child or a reference
/// index's, on file or in memory alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StoreTable {
    Quads,
    Posg,
    Ospg,
    RefP,
    RefO,
}

impl StoreTable {
    /// The index child holding the table, by the name its index gives it;
    /// `None` for the quad table.
    pub(crate) fn component(self) -> Option<&'static str> {
        let identity = match self {
            StoreTable::Quads => return None,
            StoreTable::Posg => copy::CopyFamily::Posg.identity(),
            StoreTable::Ospg => copy::CopyFamily::Ospg.identity(),
            StoreTable::RefP => reference::RefFamily::Predicate.identity(),
            StoreTable::RefO => reference::RefFamily::Object.identity(),
        };
        Some(identity.name)
    }

    /// The table of the index child `name` names, as its index names it
    /// ([`component`](Self::component)); `None` for any other name.
    #[cfg(feature = "file-io")]
    pub(crate) fn of_component(name: &str) -> Option<Self> {
        crate::zone_stats::file_maps::TABLES
            .into_iter()
            .find(|table| table.component() == Some(name))
    }
}

/// The row id an indexed build gives its first row: 0, unless the tests'
/// `RowIdBase` hook offsets the ids (past `u32::MAX`, so a handful of quads
/// carry ids a 32-bit width cannot hold, or close to [`RowId::MAX`], so the
/// refusal of an id past the last one is reachable). Every reader takes the
/// base off again ([`base_row`]).
#[inline]
fn row_id_base() -> RowId {
    #[cfg(test)]
    if let Some(base) = crate::store::test_hooks::row_id_base() {
        return base;
    }
    0
}

/// The most quads an indexed build numbers: one per row id from the base up
/// to [`RowId::MAX`]. No store reaches it, but the builds count against it
/// with checked arithmetic ([`check_indexed_rows`], or row by row
/// [`next_row_id`]), so a row id is refused, never wrapped onto row 0.
#[inline]
fn row_limit() -> u64 {
    RowId::MAX - row_id_base()
}

/// `n` with thousands separators, as the refusal spells the limit.
fn with_separators(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// A build's refusal of a store whose row ids would run past the last one;
/// `rows`, when known, is how many quads it would hold.
fn too_many_rows(rows: Option<u64>) -> VortexRdfError {
    VortexRdfError::Serialization(format!(
        "the store would exceed {} quads{}, the most a store with secondary indexes can \
         number: an index child records each row id as a u64, and no id is wrapped",
        with_separators(row_limit()),
        rows.map(|n| format!(" ({} quads)", with_separators(n)))
            .unwrap_or_default()
    ))
}

/// Refuses to index `rows` quads past the row limit: the check every
/// in-memory index build runs before it assigns a row id, which lets
/// [`row_id`] number the rows unchecked.
pub(crate) fn check_indexed_rows(rows: u64) -> Result<()> {
    if rows > row_limit() {
        return Err(too_many_rows(Some(rows)));
    }
    Ok(())
}

/// The id of the next row of an indexed build that has numbered `assigned`
/// rows so far, counting it: the checked increment of a build that numbers
/// rows as they stream past, without the count up front. The refusal comes
/// at the first row past the row limit, before any id wraps, and leaves the
/// count as it was. Compiled where its one caller, the out-of-core
/// builder, is.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) fn next_row_id(assigned: &mut u64) -> Result<RowId> {
    if *assigned >= row_limit() {
        return Err(too_many_rows(None));
    }
    // Below the limit, so neither sum overflows.
    let rid = row_id_base() + *assigned;
    *assigned += 1;
    Ok(rid)
}

/// Row `i`'s id as an index child records it, for `i` below a row count
/// [`check_indexed_rows`] admitted: the in-memory index builds' numbering.
/// The check comes first on every path that reaches here, so a sum past
/// [`RowId::MAX`] is a broken invariant, never a silent wrap.
pub(crate) fn row_id(i: usize) -> RowId {
    // A usize is at most 64 bits wide on every target: the cast is exact.
    let row = i as RowId;
    row_id_base()
        .checked_add(row)
        .expect("index builds refuse a store whose row ids would run past RowId::MAX")
}

/// The base row an index child's row id `rid` names: the id itself, less the
/// tests' `RowIdBase` offset under that hook (which must be the one the store
/// was built under).
#[inline]
pub(crate) fn base_row(rid: RowId) -> RowId {
    #[cfg(test)]
    {
        rid.checked_sub(row_id_base())
            .expect("a row id read under the RowIdBase hook was written under it")
    }
    #[cfg(not(test))]
    {
        rid
    }
}

/// [`base_row`] of each of an index child's row ids as read: the buffer
/// itself, mapped only under the tests' `RowIdBase` hook.
#[cfg(feature = "file-io")]
pub(crate) fn base_rows(rids: Buffer<RowId>) -> Buffer<RowId> {
    #[cfg(test)]
    {
        rids.iter().map(|&rid| base_row(rid)).collect()
    }
    #[cfg(not(test))]
    {
        rids
    }
}

/// The base row `row` as an `I` position, refused when `I` cannot hold it:
/// a row past what the index type addresses is past every row any base of
/// that width holds, so it is out of range, never narrowed onto another row.
/// [`row_index`] is the `usize` form every reader uses; this one is generic
/// so that the 32-bit case (wasm) is testable on any host.
pub(crate) fn index_of<I: TryFrom<RowId>>(row: RowId) -> Result<I> {
    I::try_from(row).map_err(|_| {
        VortexRdfError::Deserialization(format!(
            "an index child names row {row}, past the rows this platform addresses"
        ))
    })
}

/// The base row `row` as a `usize` position ([`index_of`]): exact on a
/// 64-bit target; on a 32-bit one, an error for a row past `usize::MAX`.
#[inline]
pub(crate) fn row_index(row: RowId) -> Result<usize> {
    index_of(row)
}

/// A secondary index, built as its own sorted children beside the primary
/// quad rows.
///
/// Variant declaration order is the resolution preference order: pattern
/// matching tries each index the store's component roster carries, in this
/// order, and takes the first that doesn't decline (see
/// `resolve_indexes_in_memory`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "clap", derive(clap::ValueEnum))]
pub enum IndexType {
    /// Two complete extra copies of the quad columns, each in its own sort
    /// order and paired with the primary row ids it permutes: the classic
    /// triple-store permutation indexes, giving predicate- and object-bound
    /// patterns the sorted-column access the primary (s, p, o, g) order gives
    /// subjects.
    ///
    /// Adds two children beside the quad rows, each a `{s, p, o, g, rid}`
    /// table (`VarBin<Utf8>` term strings, or u64 codes under the Dictionary
    /// layout; `rid` always a u64 [`RowId`]):
    /// - `index:posg`: the quads sorted by (p, o, s, g)
    /// - `index:ospg`: the quads sorted by (o, s, p, g)
    ///
    /// A bound predicate binary-searches `index:posg`'s `p` column, a bound
    /// predicate **and** object prefix-search (p, o) in one probe, and a
    /// bound object binary-searches `index:ospg`'s `o` column. Reads take the
    /// matching rows from a *contiguous* run of the copy columns instead of
    /// scattering row-id reads across the primary columns. Routing assumes
    /// the children globally sorted, as the format requires of every index
    /// child.
    SecondaryByCopy,

    /// Sorted back-references for both predicates **and** objects.
    ///
    /// Adds two children beside the quad rows, each a `{val, rid}` table:
    /// - `index:ref-o`: object values sorted (`VarBin<Utf8>`; u64 codes under
    ///   the Dictionary layout), each paired with the primary row id (a u64
    ///   [`RowId`]) it came from
    /// - `index:ref-p`: the same for predicate values
    ///
    /// A pattern with a bound predicate or object and no bound subject
    /// binary-searches them instead of scanning (the object's child when both
    /// are bound). Routing assumes the children sorted by `(val, rid)`, as
    /// the format requires of every index child.
    SecondaryByReference,
}

/// The canonical index name: kebab-case (`"secondary-by-copy"`,
/// `"secondary-by-reference"`), the spelling the `clap` derive exposes on the
/// CLI, so every frontend reports one vocabulary and a value one prints
/// another parses.
impl std::fmt::Display for IndexType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            IndexType::SecondaryByCopy => "secondary-by-copy",
            IndexType::SecondaryByReference => "secondary-by-reference",
        })
    }
}

/// Accepts exactly the canonical kebab-case names
/// [`Display`](std::fmt::Display) emits (`"secondary-by-copy"`,
/// `"secondary-by-reference"`), the one vocabulary every frontend shares. Any
/// other name is an [`InvalidInput`](VortexRdfError::InvalidInput) error.
impl std::str::FromStr for IndexType {
    type Err = VortexRdfError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "secondary-by-copy" => Ok(IndexType::SecondaryByCopy),
            "secondary-by-reference" => Ok(IndexType::SecondaryByReference),
            _ => Err(VortexRdfError::InvalidInput(format!(
                "unknown index type {s:?}; expected \"secondary-by-copy\" or \
                 \"secondary-by-reference\""
            ))),
        }
    }
}

/// Every [`IndexType`], in declaration (preference) order: what the slug
/// registry scans, what the in-memory index set
/// ([`indexes_from_components`]) is filtered out of, and the order an
/// in-memory build emits the requested indexes' children in
/// ([`build_components`](crate::store::builders::build_components)).
pub(crate) const ALL_INDEX_TYPES: [IndexType; 2] =
    [IndexType::SecondaryByCopy, IndexType::SecondaryByReference];

/// What an in-memory index build reads: the complete dataset in final row
/// order, as its quads' term strings or, under the Dictionary layout, as
/// their codes. A row's position in the input is its row id ([`row_id`]).
#[derive(Copy, Clone)]
pub(crate) enum IndexInput<'a> {
    /// The quads of a string layout (Default, TypedObject).
    Quads(&'a [RawQuad]),
    /// The Dictionary layout's codes.
    Codes(&'a QuadCodes),
}

impl IndexInput<'_> {
    pub(crate) fn rows(self) -> usize {
        match self {
            IndexInput::Quads(quads) => quads.len(),
            IndexInput::Codes(codes) => codes.s.len(),
        }
    }
}

impl IndexType {
    /// This index's persisted-child identities: the static table the generic
    /// loops are parameterized by, the slug registry ([`known_component`])
    /// and each leaf's component build. The exhaustive match makes a new
    /// variant answer here once for all of them.
    pub(crate) const fn component_identities(self) -> &'static [ComponentIdentity] {
        match self {
            IndexType::SecondaryByCopy => &copy::IDENTITIES,
            IndexType::SecondaryByReference => &reference::IDENTITIES,
        }
    }

    /// This index's persisted children over `input`, one per identity, in
    /// [`component_identities`](Self::component_identities) order, each
    /// globally sorted over the whole dataset and stamped so. The exhaustive
    /// match demands a build from every new variant.
    pub(crate) fn components(self, input: IndexInput<'_>) -> Result<Vec<IndexComponent>> {
        match self {
            IndexType::SecondaryByCopy => copy::components(input),
            IndexType::SecondaryByReference => reference::components(input),
        }
    }

    /// The probe this index runs for `pattern` (the child it searches, by
    /// which sort keys, what a hit resolves, and whether the child serves the
    /// matched quads), or `None` for a shape it does not accelerate
    /// (`SecondaryByReference` declines a bound subject, say), and the store
    /// tries the next index or falls back to a scan. A probe without keys
    /// bounds no run, so it is declined here, for both backends.
    ///
    /// The one step each index owns at query time: one resolver per backend
    /// executes every index's probe (`resolve::resolve_in_memory`,
    /// `file::resolve_file`). The exhaustive match demands a query-side
    /// answer from every new variant.
    fn choose<'a>(
        self,
        pattern: QuadPattern<'a>,
        layout: &ResolvedLayout,
    ) -> Option<IndexProbe<'a>> {
        let probe = match self {
            IndexType::SecondaryByCopy => copy::choose(pattern, layout),
            IndexType::SecondaryByReference => reference::choose(pattern),
        };
        probe.filter(|probe| !probe.keys.is_empty())
    }
}

/// Which pattern roles an index lookup resolved; residual filtering over the
/// fetched rows omits them, as the index's row ids are exactly their matches.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedRoles {
    predicate: bool,
    object: bool,
    /// The bound graph, decided on the index's own graph column: checked
    /// inside the run in memory ([`GraphCheck`](graph_check::GraphCheck)),
    /// and on file the located run narrowed to its rows of the graph.
    graph: bool,
}

impl ResolvedRoles {
    /// The predicate alone.
    pub(crate) const PREDICATE: Self = Self {
        predicate: true,
        object: false,
        graph: false,
    };
    /// The object alone.
    pub(crate) const OBJECT: Self = Self {
        predicate: false,
        object: true,
        graph: false,
    };
    /// Both predicate and object at once: a prefix search of the
    /// (p, o, …)-sorted copy in [`IndexType::SecondaryByCopy`].
    pub(crate) const PREDICATE_OBJECT: Self = Self {
        predicate: true,
        object: true,
        graph: false,
    };

    /// These roles and the graph.
    pub(crate) fn with_graph(self) -> Self {
        Self {
            graph: true,
            ..self
        }
    }

    /// The pattern with the resolved roles cleared: what still needs checking
    /// against the rows the index returned.
    pub(crate) fn clear<'a>(self, pattern: QuadPattern<'a>) -> QuadPattern<'a> {
        QuadPattern {
            predicate: pattern.predicate.filter(|_| !self.predicate),
            object: pattern.object.filter(|_| !self.object),
            graph: pattern.graph.filter(|_| !self.graph),
            ..pattern
        }
    }
}

/// The outcome of asking an index to resolve a quad pattern on a backend.
///
/// Both backends answer in ascending, unique *base* row ids, which the store
/// folds into a [`RowSelection`] alike. `Plan` is the backend's serve-plan
/// type ([`InMemoryServePlan`] in memory, `FileServePlan` on file), so a
/// resolution can only hand the store a plan its own backend executes.
///
/// [`RowSelection`]: crate::store::view::selection::RowSelection
// `Resolved` dwarfs the dataless `Declined`, but the enum is a transient
// per-match return value that is destructured immediately and never stored
// in bulk.
#[allow(clippy::large_enum_variant)]
pub(crate) enum IndexResolution<Plan> {
    /// The index does not accelerate this pattern: either its shape isn't one
    /// this index covers, or (in memory) its value column isn't in a usable
    /// sorted form. The caller falls back to its non-indexed path.
    Declined,
    /// The index applies and proved the pattern matches no row: the probed
    /// term is absent from the indexed column, say. The caller short-circuits
    /// to an empty result.
    Empty,
    /// The index resolved `resolves`, yielding exactly `row_ids`: ascending,
    /// unique base row ids, eager or lazy ([`ResolvedRowIds`]). The caller
    /// narrows its selection to them and drops `resolves` from any residual
    /// filtering.
    ///
    /// `serve` is the optional *serving plan* of an index that holds the
    /// matched quads in its own columns, so the store reads them there (a
    /// contiguous file scan, or an array slice in memory) instead of
    /// gathering the primary columns by scattered row id; a back-reference
    /// index leaves it `None`. The plan only optimizes: `row_ids` resolve
    /// the pattern on their own.
    Resolved {
        row_ids: ResolvedRowIds,
        resolves: ResolvedRoles,
        serve: Option<Plan>,
    },
}

/// How a resolution answers its row ids.
///
/// `Eager`: the ids were computed at match time (the pushed-down scan an
/// unlocated back-reference probe needs, or a small located run's rid point
/// reads); non-empty by construction, as an empty scan answers
/// [`IndexResolution::Empty`]. Only the file resolver answers so: an
/// in-memory resolution is always `Lazy`, so a build without `file-io` has
/// no `Eager`.
///
/// `Lazy`: the ids are a recipe. The match leaves them pending beside a serve
/// plan it keeps, which reads from the index's own columns, or alone over a
/// located run of known width on a view built for a count or a window
/// (`IdsNeed::CountOrWindow`), whose width answers the count, and computes
/// them at once otherwise. Pending ids are computed when a consumer needs the
/// selection (a count the width cannot answer, a chained match, a
/// base-order gather), and may materialize to an *empty* set, which the
/// view's pending selection handles like any other narrow selection.
pub(crate) enum ResolvedRowIds {
    #[cfg(feature = "file-io")]
    Eager(Buffer<RowId>),
    Lazy(LazyRowIds),
}

/// The pattern resolved against the configured indexes over an in-memory
/// base: the first outcome that isn't `Declined`, the indexes tried in
/// declaration (preference) order. `Declined` when none applies, and the
/// store falls back to a mask scan.
///
/// `windowed` says the caller only windows the view (or caps its count): a
/// run whose ids do not ascend then leaves its bound graph to the residual,
/// as [`resolve::resolve_in_memory`] says.
pub(crate) fn resolve_indexes_in_memory(
    indexes: &[IndexType],
    components: &[IndexComponent],
    layout: &ResolvedLayout,
    pattern: QuadPattern<'_>,
    codes: &mut PatternCodes,
    windowed: bool,
) -> Result<IndexResolution<InMemoryServePlan>> {
    for index in indexes {
        let Some(probe) = index.choose(pattern, layout) else {
            continue;
        };
        match resolve::resolve_in_memory(probe, components, codes, windowed)? {
            IndexResolution::Declined => continue,
            resolved => return Ok(resolved),
        }
    }
    Ok(IndexResolution::Declined)
}

/// The file counterpart of [`resolve_indexes_in_memory`]: the first file
/// resolution that isn't `Declined`, in declaration (preference) order. A
/// serve plan rides inside the resolution
/// ([`IndexResolution::Resolved::serve`]), so the store never needs to know
/// which index answered.
#[cfg(feature = "file-io")]
pub(crate) async fn resolve_indexes_file(
    indexes: &[IndexType],
    file: &Arc<crate::store::persist::native_file::NativeStoreFile>,
    layout: &ResolvedLayout,
    pattern: QuadPattern<'_>,
    codes: &mut PatternCodes,
) -> Result<IndexResolution<FileServePlan>> {
    for index in indexes {
        let Some(probe) = index.choose(pattern, layout) else {
            continue;
        };
        match file::resolve_file(probe, file, codes).await? {
            IndexResolution::Declined => continue,
            resolved => return Ok(resolved),
        }
    }
    Ok(IndexResolution::Declined)
}

/// The set of optional secondary indexes to embed in a store.
///
/// An empty `Indexes` writes no index children: the fastest write, and every
/// pattern without a bound subject scans. Use
/// `vec![IndexType::SecondaryByReference]` for the compact (value, row id)
/// predicate and object indexes, or `vec![IndexType::SecondaryByCopy]` for
/// the full sorted quad copies.
pub type Indexes = Vec<IndexType>;

#[cfg(test)]
mod tests {
    use super::*;
    use oxrdf::{GraphName, Literal, NamedNode, NamedOrBlankNode, Term};

    #[test]
    fn slug_registry_covers_every_identity() {
        // Every declared identity's slug resolves back to its own index and
        // component name — the mapping a persisted child is read through.
        for index in ALL_INDEX_TYPES {
            for identity in index.component_identities() {
                let known = known_component(identity.slug).expect("declared slug is known");
                assert_eq!(known.index, index);
                assert_eq!(known.name, identity.name);
            }
        }

        // A slug this version does not implement is skippable, not fatal.
        assert!(known_component("secondary-by-copy/spog").is_none());
        assert!(known_component("").is_none());
    }

    /// Each index child's table is found by the name its index gives the
    /// child; the quad table, and any other name, by none.
    #[cfg(feature = "file-io")]
    #[test]
    fn a_table_is_found_by_its_child_name() {
        for table in crate::zone_stats::file_maps::TABLES {
            match table.component() {
                Some(name) => assert_eq!(StoreTable::of_component(name), Some(table), "{name}"),
                None => assert_eq!(table, StoreTable::Quads),
            }
        }
        assert_eq!(StoreTable::of_component("quads"), None);
        assert_eq!(StoreTable::of_component(""), None);
    }

    #[test]
    fn resolved_roles_clear() {
        let s = NamedOrBlankNode::NamedNode(NamedNode::new("http://example.org/s").unwrap());
        let p = NamedNode::new("http://example.org/p").unwrap();
        let o = Term::Literal(Literal::new_simple_literal("o"));
        let g = GraphName::NamedNode(NamedNode::new("http://example.org/g").unwrap());

        let bound = QuadPattern::new(Some(&s), Some(&p), Some(&o), Some(&g));

        let r = ResolvedRoles::OBJECT.clear(bound);
        assert!(
            r.subject.is_some() && r.predicate.is_some() && r.object.is_none() && r.graph.is_some()
        );

        let r = ResolvedRoles::PREDICATE.clear(bound);
        assert!(
            r.subject.is_some() && r.predicate.is_none() && r.object.is_some() && r.graph.is_some()
        );

        let r = ResolvedRoles::PREDICATE_OBJECT.clear(bound);
        assert!(
            r.subject.is_some() && r.predicate.is_none() && r.object.is_none() && r.graph.is_some()
        );

        // A run that checked the graph inside its component clears it too.
        let r = ResolvedRoles::PREDICATE.with_graph().clear(bound);
        assert!(
            r.subject.is_some() && r.predicate.is_none() && r.object.is_some() && r.graph.is_none()
        );
    }
}
