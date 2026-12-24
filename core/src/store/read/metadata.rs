//! Planner-facing metadata about a view, answered without reading its rows:
//! how many it holds and how surely, the order they come out in, the codes
//! that bound them, the store's index children, and the identity of the data
//! behind it.

use crate::error::Result;
#[cfg(feature = "file-io")]
use crate::store::FileBase;
use crate::store::indexes::copy::CopyFamily;
use crate::store::indexes::{ComponentIdentity, IndexType};
use crate::store::predicate_counts::HeldPredicate;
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
/// filter, an in-memory compare or keeps waiting on the view have rows still to
/// test that no predicate's counts count, or while a file view's index run has
/// row ids unread that its width cannot count (the run is not located).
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

/// How many distinct values a column of a view's rows holds: exactly, or at
/// most.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DistinctCountHint {
    /// The distinct count, when it is known without reading.
    pub exact: Option<usize>,
    /// A count the column's distinct values never exceed (`exact`, when that
    /// is known).
    pub upper_bound: usize,
}

impl DistinctCountHint {
    /// A known count.
    pub fn exact(values: usize) -> Self {
        Self {
            exact: Some(values),
            upper_bound: values,
        }
    }

    /// A bound only.
    pub fn at_most(values: usize) -> Self {
        Self {
            exact: None,
            upper_bound: values,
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
    /// its rows off the index; or a match a by-reference index answers,
    /// which no plan serves, whose first read takes the ids. Reading a
    /// served view in base order materializes them too.
    PendingIndexRun,
}

/// What a view promises about its rows before they are read: how many, the
/// order every read of them follows (a served view's in its index's order,
/// any other view's in base row order), the code ranges they lie in, and how
/// the view selects them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewStatistics {
    /// The row count, exact or bounded.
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
    /// terms.
    pub sort_order: Option<SortOrder>,
    /// Per column (`s`, `p`, `o`, `g`), the inclusive code range the view's
    /// base rows are known to lie in, or `None` when nothing is known without
    /// reading: the code a pushed-down equality binds the column to, or the
    /// code the pattern binds it to of a match that left a run of at least
    /// 1,024 rows unread on a view no copy index serves (a by-reference
    /// `?p??` view's predicate, say), and a subject run's first and last
    /// code. A range the rows lie in, not codes they are known to hold: a
    /// view with no rows may still report one. Only the Dictionary layout has
    /// codes.
    pub code_bounds: [Option<(TermCode, TermCode)>; 4],
    /// Per column (`s`, `p`, `o`, `g`), how many distinct values the view's
    /// rows hold, or `None` when nothing is known without reading.
    pub distinct_counts: [Option<DistinctCountHint>; 4],
    /// The shape of the view's selection over its base rows.
    pub selection: SelectionKind,
    /// The index child that answered the match and serves every read of the
    /// view, in its own order (see [`sort_order`](Self::sort_order)), if
    /// any. A window, keep, partition or chained match of a served view is
    /// served by the same child, but a subject set kept of the view's whole
    /// run and located in the base, which reads off the base
    /// ([`keep`](VortexRdfStore::keep)).
    pub served_component: Option<&'static str>,
    /// Whether a pushed-down file filter is still to be evaluated, an in-memory
    /// compare still to run, or keeps wait on the view
    /// ([`keep`](VortexRdfStore::keep)): then the row count is a bound, unless
    /// the store's predicate counts count it. Every read runs the filter; the
    /// compare runs once, on first need, and keeps its matches, as the waiting
    /// keeps run once for the view and its clones, a window or capped count
    /// running them only as far as it reaches. A filter a window has evaluated
    /// over every row, finding it cuts none, is not pending: its matches are
    /// counted exactly and read without running it again.
    pub pending_filter: bool,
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
    /// its generation; each build and each open takes a new one from one
    /// process-wide counter, so two opens of one file have different
    /// generations. Views of one generation select from the same base rows
    /// and codes, so a consumer can key what it caches about the data on it;
    /// different generations promise nothing, and a store's
    /// generation is never persisted.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// What this view promises about its rows before they are read (see
    /// [`ViewStatistics`]), without I/O: a count that would need a scan or a
    /// compare is a bound, a code range that would need a read is `None`, and
    /// an in-memory compare left pending is not run, nor are keeps waiting on
    /// the view ([`keep`](Self::keep)): until a read runs them, the rows before
    /// them stand for the view's, bounding its count, with
    /// [`pending_filter`](ViewStatistics::pending_filter) set. A subject set
    /// waiting to be located in the base already reads off the base, in base
    /// order, as its run will.
    pub fn view_statistics(&self) -> ViewStatistics {
        // Keeps waiting on the view that a read has run: their run's rows.
        if let Some(run) = self.resolved_if_run() {
            return run.view_statistics();
        }
        // A filter whose masks a window kept is evaluated: the masks count
        // the base's rows, an explicit set of them.
        let evaluated = self.quads.evaluated_len();
        // An in-memory compare not yet run, and keeps waiting on the view,
        // stand as a pending filter does.
        let filtered = (self.quads.has_filter() && evaluated.is_none())
            || self.quads.selection.rows_to_compare().is_some()
            || self.has_pending_keeps();
        let selection = &self.quads.selection;
        // The base's rows when known without I/O; else at most the
        // selection's rows (a pending run's width), or the base's.
        let base = self.quads.base_rows();
        let (rows, distinct_counts) =
            predicate_bounds(row_count_hint(base, filtered), self.predicate_counts);
        // A subject set waiting to be located in the base is read off it, in
        // base order, served by no index, as when it is located when called.
        let (sort_order, served_component) = if self.waits_to_locate() {
            (self.quads.base_order(), None)
        } else {
            (self.quads.read_order(), self.quads.served_component())
        };
        ViewStatistics {
            rows,
            sort_order,
            code_bounds: self.code_bounds(),
            distinct_counts,
            selection: match evaluated {
                Some(_) => SelectionKind::Ids,
                None => selection_kind(selection),
            },
            served_component,
            pending_filter: filtered,
            file_backed: self.quads.is_file_backed(),
            generation: self.generation,
        }
    }

    /// The [`code_bounds`](ViewStatistics::code_bounds) of this view: each
    /// column's [`view_code_bounds`](Self::view_code_bounds).
    fn code_bounds(&self) -> [Option<(TermCode, TermCode)>; 4] {
        QuadColumn::ALL.map(|column| self.view_code_bounds(column))
    }

    /// The inclusive range of codes this view's base rows lie in, in
    /// `column`, where it is free to know: on an unserved view whose pending
    /// run names its pattern, the code the match resolved for a column the
    /// pattern binds ([`NamedRun`](crate::store::view::selection::NamedRun));
    /// in memory, the subject's first and last codes over a contiguous run of
    /// a base sorted by it; on file, the code a pushed-down equality binds
    /// the column to, while the view carries the filter. `None` for any other
    /// column or view, and on a layout other than Dictionary, which has no
    /// codes. The bounds a keep is settled by before its column's over the
    /// whole base ([`settled_by_bounds`](Self::settled_by_bounds)).
    pub(in crate::store) fn view_code_bounds(
        &self,
        column: QuadColumn,
    ) -> Option<(TermCode, TermCode)> {
        if self.layout.strategy() != LayoutStrategy::Dictionary {
            return None;
        }
        // A served view is left to its serve plan's keep, which settles the
        // columns its run's key pins.
        if let ViewSelection::Pending {
            matches: Some(named),
            ..
        } = &self.quads.selection
            && let Some(code) = named.codes[column.index()]
            && self.quads.served_component().is_none()
        {
            return Some((code, code));
        }
        match &self.quads.backend {
            Backend::InMemory(MemoryBase { base, probes, .. }) => {
                // A contiguous run of a sorted base: codes are sorted ranks,
                // so the subject column's first and last codes bound the
                // view's.
                if column != QuadColumn::S || !self.quads.subject_sorted() {
                    return None;
                }
                let ViewSelection::Exact(sel) = &self.quads.selection else {
                    return None;
                };
                let SelectedRows::Run(run) = sel.as_rows(base.len()) else {
                    return None;
                };
                if run.is_empty() {
                    return None;
                }
                let owned = probes.by_name(base, QuadColumn::S.name()).flatten()?;
                let probe = owned.probe();
                Some((probe.value_at(run.start), probe.value_at(run.end - 1)))
            }
            #[cfg(feature = "file-io")]
            Backend::File(FileBase { filter, .. }) => {
                // The pushed-down equalities bound their columns exactly.
                let eqs = filter.over_selection()?.eqs()?;
                eqs.iter()
                    .filter(|(name, _)| QuadColumn::from_name(name.as_ref()) == Some(column))
                    .last()
                    .map(|(_, code)| (code, code))
            }
        }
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
/// test them when `filtered`: exact when the rows are known and no filter is
/// pending, else at most their [`upper_bound`](BaseRows::upper_bound).
fn row_count_hint(base: BaseRows, filtered: bool) -> RowCountHint {
    match (base.rows, filtered) {
        (Some(rows), false) => RowCountHint::exact(rows),
        _ => RowCountHint::at_most(base.upper_bound()),
    }
}

/// A view's `rows`, counted by the quads with the predicate every row of the
/// view holds (`held`'s) when those counts count it, else a bound of
/// them capped by those quads, beside the
/// [`distinct_counts`](ViewStatistics::distinct_counts) their subjects and
/// objects set: exact when `rows` is exact and counts every one of the
/// quads, else at most theirs and the view's rows. Without such a
/// predicate, no distinct count is known.
fn predicate_bounds(
    rows: RowCountHint,
    held: Option<HeldPredicate>,
) -> (RowCountHint, [Option<DistinctCountHint>; 4]) {
    let Some(HeldPredicate { counts, counted }) = held else {
        return (rows, [None; 4]);
    };
    let count = |count: u64| usize::try_from(count).unwrap_or(usize::MAX);
    let predicate_rows = count(counts.rows);
    let rows = match (counted, rows.exact) {
        (true, _) => RowCountHint::exact(predicate_rows),
        (false, Some(_)) => rows,
        (false, None) => RowCountHint::at_most(rows.upper_bound.min(predicate_rows)),
    };
    let distinct = |values: u64| match rows.exact == Some(predicate_rows) {
        true => DistinctCountHint::exact(count(values)),
        false => DistinctCountHint::at_most(count(values).min(rows.upper_bound)),
    };
    let mut distinct_counts = [None; 4];
    distinct_counts[QuadColumn::S.index()] = Some(distinct(counts.subjects));
    distinct_counts[QuadColumn::O.index()] = Some(distinct(counts.objects));
    (rows, distinct_counts)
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
