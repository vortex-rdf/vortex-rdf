//! Planner-facing metadata about a view, answered without reading its rows:
//! how many it holds and how surely, the order they come out in, the codes
//! that bound them, the store's index children, and the identity of the data
//! behind it.

use vortex_mask::Mask;

use crate::error::Result;
#[cfg(feature = "file-io")]
use crate::store::FileBase;
use crate::store::indexes::copy::CopyFamily;
use crate::store::indexes::{ComponentIdentity, IndexType};
use crate::store::read::count::BaseRows;
use crate::store::schema::{QuadColumn, TermCode};
use crate::store::view::selection::{RowSelection, SelectedRows, ViewSelection};
use crate::store::{Backend, LayoutStrategy, MemoryBase, VortexRdfStore};

/// A sort order of quad rows, by the columns compared first to last.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SortOrder {
    /// `(s, p, o, g)`: the base's order in every store this crate builds.
    Spog,
    /// `(p, o, s, g)`: the `index:posg` child's order.
    Posg,
    /// `(o, s, p, g)`: the `index:ospg` child's order.
    Ospg,
}

/// How many rows a view holds: exactly, or at most while a pushed-down file
/// filter has rows still to test, or while a file view's index run has row
/// ids unread that its width cannot count (the run is not located, or
/// tombstones are to be counted out).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowCountHint {
    /// The row count, when it is known without reading.
    pub exact: Option<usize>,
    /// A count the view never exceeds (`exact`, when that is known).
    pub upper_bound: usize,
}

impl RowCountHint {
    /// A known count.
    pub fn exact(rows: usize) -> Self {
        Self {
            exact: Some(rows),
            upper_bound: rows,
        }
    }

    /// A bound only.
    pub fn at_most(rows: usize) -> Self {
        Self {
            exact: None,
            upper_bound: rows,
        }
    }
}

/// The shape of a view's selection over its base rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectionKind {
    /// Every base row (an unrefined view).
    All,
    /// One contiguous run of base rows: a subject prefix search or a
    /// zone-map envelope.
    Range,
    /// An explicit list of base rows: an index lookup or a mask scan.
    Ids,
    /// An index run whose base row ids are not read yet: a served match, or
    /// a window, keep, partition or chained match of one, whose reads take
    /// its rows off the index. Reading such a view in base order, or reading
    /// a view built only to be counted or windowed, materializes them.
    PendingIndexRun,
}

/// What a view promises about its rows before they are read: how many, the
/// order every read of them follows (a served view's base rows in its
/// index's order, any other view's in base row order, then the tail's), the
/// code ranges they lie in, and how the view selects them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewStatistics {
    /// The row count, base and tail, exact or bounded.
    pub rows: RowCountHint,
    /// The order the view's rows come out in, when it is a known sort: the
    /// order every read follows ([`quads`](VortexRdfStore::quads),
    /// [`row_chunks`](VortexRdfStore::row_chunks),
    /// [`code_chunks`](VortexRdfStore::code_chunks), the exports). `Posg` for
    /// a view the `index:posg` copy serves with the object unbound (`?p??`,
    /// and `?p?g` on file or with its graph checked inside an in-memory run)
    /// and for its windows, keeps, partitions and chained matches, but a
    /// subject set kept of its whole run, which is located in the base
    /// ([`keep`](VortexRdfStore::keep)); `Spog` for any other view over a
    /// globally sorted base (every base this crate writes), that keep among
    /// them, a served one's index order being base order within its bound
    /// terms. A view that reads any tail row has none, since the tail's rows
    /// follow the base's in append order.
    pub sort_order: Option<SortOrder>,
    /// Per column (`s`, `p`, `o`, `g`), the inclusive code range the view's
    /// base rows are known to lie in (a pushed-down equality's code, a
    /// subject run's first and last code), or `None` when nothing is known
    /// without reading. Only the Dictionary layout has codes, and only in the
    /// base.
    pub code_bounds: [Option<(TermCode, TermCode)>; 4],
    /// The shape of the view's selection over its base rows.
    pub selection: SelectionKind,
    /// The index child that answered the match and serves every read of the
    /// view, in its own order (see [`sort_order`](Self::sort_order)), if
    /// any. A window, keep, partition or chained match of a served view is
    /// served by the same child, but a subject set kept of the view's whole
    /// run and located in the base, which reads off the base
    /// ([`keep`](VortexRdfStore::keep)).
    pub served_component: Option<&'static str>,
    /// Whether a pushed-down file filter is still to be evaluated, or an
    /// in-memory compare still to run: then the row count is a bound, and
    /// every read runs the filter (the compare runs once, on first need, and
    /// keeps its matches). A filter a window has evaluated over every row,
    /// finding it cuts none, is not pending: its matches are counted exactly
    /// and read without running it again.
    pub pending_filter: bool,
    /// Rows tombstoned in the base (never counted).
    pub tombstones: usize,
    /// Live rows in the append tail, which follow the base.
    pub tail_rows: usize,
    /// Whether the base is read from a file.
    pub file_backed: bool,
    /// The [`generation`](VortexRdfStore::generation) of the data.
    pub generation: u64,
}

/// One of a store's index children.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexComponentInfo {
    /// The child's component name (`index:posg`, `index:ref-o`, …).
    pub name: &'static str,
    /// The index the child belongs to.
    pub index: IndexType,
    /// The child's row order when it is a quad order (`index:posg`,
    /// `index:ospg`); the reference children are sorted `{val, rid}` pairs.
    /// Every child's rows are in its order, which is what makes it
    /// binary-searchable.
    pub sort_order: Option<SortOrder>,
    /// The child's row count: one row per quad of the base.
    pub rows: usize,
}

impl VortexRdfStore {
    /// The identity of the data behind this view. Every view derived from a
    /// store (by `match_pattern`, `keep`, `window` or `partitions`) carries
    /// its generation; a build, an open, `add_quads`, `delete_matching` and
    /// `compact` each take a new one from one process-wide counter (an
    /// `add_quads` that adds nothing returns the store as it is). Views of
    /// one generation select from the same base rows, codes and tail, so a
    /// consumer can key what it caches about the data on it; different
    /// generations promise nothing. A generation is never persisted.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// What this view promises about its rows before they are read (see
    /// [`ViewStatistics`]), without I/O: a count that would need a scan is a
    /// bound, a code range that would need a read is `None`, and an in-memory
    /// compare left pending is not run, its rows bounding the count. It is
    /// not a pure read in one case: to count an in-memory pending run's live
    /// rows under tombstones, it decodes the run's row ids, cached in the
    /// run's shared `LazyRowIds` for the view and every clone of it; that
    /// decode is the one way it fails.
    pub fn view_statistics(&self) -> Result<ViewStatistics> {
        let tail_rows = self.tail_size();
        // A filter whose masks a window kept is evaluated: the masks count
        // the base's live rows, an explicit set of them.
        let evaluated = self.quads.evaluated_len();
        // An in-memory compare not yet run stands as a pending filter does.
        let filtered = (self.quads.has_filter() && evaluated.is_none())
            || self.quads.selection.rows_to_compare().is_some();
        let selection = &self.quads.selection;
        // The base's live rows when known without I/O; else at most the
        // selection's rows before tombstones (a pending run's width), or the
        // base's.
        let base = self.quads.base_rows(|_| true)?;
        Ok(ViewStatistics {
            rows: row_count_hint(base, filtered, tail_rows),
            sort_order: (tail_rows == 0).then(|| self.quads.read_order()).flatten(),
            code_bounds: self.code_bounds(),
            selection: match evaluated {
                Some(_) => SelectionKind::Ids,
                None => selection_kind(selection),
            },
            served_component: self.quads.served_component(),
            pending_filter: filtered,
            tombstones: self.quads.deleted.as_ref().map_or(0, Mask::true_count),
            tail_rows,
            file_backed: self.quads.is_file_backed(),
            generation: self.generation,
        })
    }

    /// The [`code_bounds`](ViewStatistics::code_bounds) of this view: only a
    /// Dictionary layout has codes, and only in the base.
    fn code_bounds(&self) -> [Option<(TermCode, TermCode)>; 4] {
        let mut code_bounds = [None; 4];
        if self.layout.strategy() != LayoutStrategy::Dictionary {
            return code_bounds;
        }
        match &self.quads.backend {
            Backend::InMemory(MemoryBase { base, probes, .. }) => {
                let base_len = base.len();
                // A contiguous, tombstone-free run of a sorted base: codes are
                // sorted ranks, so the subject column's first and last codes
                // bound the view's.
                if self.quads.subject_sorted()
                    && self.quads.deleted.is_none()
                    && let ViewSelection::Exact(sel) = &self.quads.selection
                    && let SelectedRows::Run(run) = sel.as_rows(base_len)
                    && !run.is_empty()
                    && let Some(owned) = probes.by_name(base, QuadColumn::S.name()).flatten()
                {
                    let probe = owned.probe();
                    code_bounds[QuadColumn::S.index()] =
                        Some((probe.value_at(run.start), probe.value_at(run.end - 1)));
                }
            }
            #[cfg(feature = "file-io")]
            Backend::File(FileBase { filter, .. }) => {
                // The pushed-down equalities bound their columns exactly.
                if let Some(eqs) = filter.over_selection().and_then(|f| f.eqs()) {
                    for (column, code) in eqs.iter() {
                        if let Some(column) = QuadColumn::from_name(column.as_ref()) {
                            code_bounds[column.index()] = Some((code, code));
                        }
                    }
                }
            }
        }
        code_bounds
    }

    /// The store's index children (see [`IndexComponentInfo`]), in the order
    /// the store holds them, each classified by its implementation slug when
    /// the store was built or opened: a child under a slug this version does
    /// not know is not listed.
    pub fn index_components(&self) -> Result<Vec<IndexComponentInfo>> {
        let info = |identity: &ComponentIdentity, rows: usize| IndexComponentInfo {
            name: identity.name,
            index: identity.index,
            sort_order: sort_order_of(identity.name),
            rows,
        };
        Ok(match &self.quads.backend {
            Backend::InMemory(MemoryBase {
                base, components, ..
            }) => components
                .iter()
                .map(|c| info(c.identity, base.len()))
                .collect(),
            #[cfg(feature = "file-io")]
            Backend::File(FileBase { file, .. }) => file
                .index_children()
                .iter()
                .map(|child| info(child.identity, file.row_count() as usize))
                .collect(),
        })
    }
}

/// The count of a view whose base holds `base` rows, with a filter still to
/// test them when `filtered`, and `tail_rows` tail rows after them: exact
/// when the live base rows are counted and no filter is pending, else at
/// most their [`upper_bound`](BaseRows::upper_bound) plus the tail's.
fn row_count_hint(base: BaseRows, filtered: bool, tail_rows: usize) -> RowCountHint {
    let upper_bound = base.upper_bound() + tail_rows;
    match (base.live, filtered) {
        (Some(_), false) => RowCountHint::exact(upper_bound),
        _ => RowCountHint::at_most(upper_bound),
    }
}

fn selection_kind(selection: &ViewSelection) -> SelectionKind {
    let rows = match selection {
        ViewSelection::Exact(rows) => rows,
        // A compare left pending is its matches once compared, else the rows
        // it compares, as a pending filter's view is the rows it filters.
        ViewSelection::Residual(residual) => residual.known_rows(),
        ViewSelection::Pending { .. } => return SelectionKind::PendingIndexRun,
    };
    match rows {
        RowSelection::All => SelectionKind::All,
        RowSelection::Range(_) => SelectionKind::Range,
        RowSelection::Ids(_) => SelectionKind::Ids,
    }
}

/// The quad order of a copy child, `None` for every other child.
fn sort_order_of(name: &str) -> Option<SortOrder> {
    [
        (CopyFamily::Posg, SortOrder::Posg),
        (CopyFamily::Ospg, SortOrder::Ospg),
    ]
    .into_iter()
    .find_map(|(family, order)| (family.identity().name == name).then_some(order))
}
