//! Choosing the located run that answers a pattern of codes: an exact run
//! of a sorted table's key prefix, the run of its longest bound prefix (the
//! gap run) checked against the slots past it, or a bound `p`'s or `o`'s
//! run in its reference index, whichever is shorter and answers. The
//! tables are a file's or an in-memory base's ([`Tables`]), searched and
//! read alike.

use super::CodePattern;
use super::column::{Column, Columns};
use super::run::{Check, CheckKind, LocatedRun, OtherReference, RunTable};
use super::statistics::{StatisticsSource, admit, gap_rows};
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::{IndexComponent, StoreTable};
#[cfg(feature = "file-io")]
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::schema::{GRAPH_SLOT, PRIMARY_COLUMNS, TermCode};
use crate::store::view::{Backend, MemoryBase};
use std::borrow::Cow;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

/// The sorted tables whose key prefix a pattern's bound slots may be: the
/// quad table and the copy indexes, each with its key order as
/// `(s, p, o, g)` positions.
pub(super) const TABLES: [(StoreTable, [usize; 4]); 3] = [
    (StoreTable::Quads, [0, 1, 2, 3]),
    (StoreTable::Posg, [1, 2, 0, 3]),
    (StoreTable::Ospg, [2, 0, 1, 3]),
];

/// The [`TABLES`] index of sorted table `table`; `None` for a table not
/// sorted by its key.
pub(super) fn sorted_table(table: StoreTable) -> Option<usize> {
    TABLES.iter().position(|(sorted, _)| *sorted == table)
}

/// The slot a run of `codes` in sorted table `table` ascends in: the key
/// after the bound slots leading the table's order (`o` of `s p ? ?` in the
/// quad table, `s` of `? p o ?` in `index:posg`), `None` where every slot
/// is bound.
pub(super) fn sorted_slot(table: StoreTable, codes: &[Option<TermCode>; 4]) -> Option<usize> {
    let (_, order) = TABLES.iter().find(|(sorted, _)| *sorted == table)?;
    order.iter().copied().find(|&slot| codes[slot].is_none())
}

/// The run at `found` of sorted table `table` of `tables` (a [`TABLES`]
/// index), whose key order leads with `prefix` of `codes`' bound slots: its
/// rows checked, at the table's own columns, against the bound slots past
/// those, in the table's order. An exact run, led by every bound slot,
/// checks none, and [`located_run`](VortexRdfStore::located_run) builds it
/// where it finds it. `None` without the table ([`Tables::run`]).
pub(super) fn sorted_run<'a>(
    codes: [Option<TermCode>; 4],
    table: usize,
    prefix: usize,
    found: Range<u64>,
    tables: &Tables<'a>,
) -> Option<LocatedRun<'a>> {
    let (table, order) = TABLES[table];
    let checks = order[prefix..]
        .iter()
        .filter_map(|&slot| {
            let code = codes[slot]?;
            let kind = CheckKind::Positional;
            Some(Check { slot, code, kind })
        })
        .collect();
    tables.run(codes, found, RunTable::Sorted { table }, checks)
}

/// The columns of the tables a located run is found in, each table's
/// resolved on its first search and kept with its base: a file's
/// ([`NativeStoreFile::located_tables`]) or an in-memory base's
/// ([`MemoryBase::located`], which the views over it share). `None` where a
/// column declines its probe or the base has no such table. A table no
/// pattern searches is never resolved, so an in-memory index component
/// adopted from bytes stays deferred until a run reads it. A run names its
/// tables and reads their columns here ([`LocatedRun::tables`]).
#[derive(Default)]
pub(crate) struct LocatedTables {
    /// Per sorted table ([`TABLES`]), its `(s, p, o, g)` columns.
    sorted: [OnceLock<Option<Columns>>; 3],
    /// Per sorted table, a copy index's `rid` (the quad-table row of each of
    /// its rows), `None` for the quad table.
    copy_rids: [OnceLock<Option<Column>>; 3],
    /// Per reference index ([`REFERENCES`]), its `(val, rid)`.
    references: [OnceLock<Option<[Column; 2]>>; 2],
    /// Per reference index, its child's `g` (each row's graph), `None` for a
    /// child written without it.
    reference_graphs: [OnceLock<Option<Column>>; 2],
}

impl LocatedTables {
    /// The `(s, p, o, g)` columns of sorted table `table`, for a run located
    /// in it or listing its rows: [`Tables::run`] resolved them, as it did
    /// [`rid`](Self::rid)'s.
    pub(super) fn columns(&self, table: StoreTable) -> &Columns {
        resolved(sorted_table(table).and_then(|table| self.sorted[table].get()))
    }

    /// The `rid` of reference index `index` (a [`REFERENCES`] index).
    pub(super) fn rid(&self, index: usize) -> &Column {
        let [_, rid] = resolved(self.references[index].get());
        rid
    }

    /// Reference index `index`'s own `g`, for a run that checks the graph
    /// there, as it does only once [`by_reference`] found the column.
    pub(super) fn reference_graph(&self, index: usize) -> &Column {
        resolved(self.reference_graphs[index].get())
    }
}

/// The columns in `cell`, which a located run reads.
fn resolved<T>(cell: Option<&Option<T>>) -> &T {
    cell.and_then(Option::as_ref)
        .expect("a located run's tables are resolved")
}

/// A base's [`LocatedTables`], beside the base that resolves them.
pub(super) struct Tables<'a> {
    cache: &'a Arc<LocatedTables>,
    base: Base<'a>,
}

/// The base whose tables a located run reads.
#[derive(Clone, Copy)]
enum Base<'a> {
    #[cfg(feature = "file-io")]
    File(&'a Arc<NativeStoreFile>),
    Memory(&'a MemoryBase),
}

impl<'a> Tables<'a> {
    /// The tables of `store`'s base, when a located run may answer for its
    /// view: one nothing but its selection restricts, neither served (a
    /// served view reads its index's own run) nor left to a filter on file
    /// (a filter resolved into the selection restricts nothing more). The
    /// caller checks the selection: every row for a probe's run, one run of
    /// rows for a view's.
    pub(super) fn of(store: &'a VortexRdfStore) -> Option<Self> {
        let (cache, base) = match &store.quads.backend {
            Backend::InMemory(memory) if memory.serve.is_none() => {
                (&memory.located, Base::Memory(memory))
            }
            #[cfg(feature = "file-io")]
            Backend::File(base)
                if base.serve.is_none() && base.filter.over_selection().is_none() =>
            {
                (base.file.located_tables(), Base::File(&base.file))
            }
            _ => return None,
        };
        Some(Tables { cache, base })
    }

    /// The tables of `store`'s base whatever its view's serve plan, filter
    /// or selection, which leave the base's tables as they are: a view's
    /// listing, which cuts the rows it lists to the view's
    /// ([`view_listing`](VortexRdfStore::view_listing)).
    pub(super) fn base(store: &'a VortexRdfStore) -> Self {
        let (cache, base) = match &store.quads.backend {
            Backend::InMemory(memory) => (&memory.located, Base::Memory(memory)),
            #[cfg(feature = "file-io")]
            Backend::File(base) => (base.file.located_tables(), Base::File(&base.file)),
        };
        Tables { cache, base }
    }

    /// The run at `positions` of `table`, its rows passing `checks`, those
    /// of a reference child's own `g` resolved by the caller: `None` where a
    /// column its rows are found or read through declines its probe, or the
    /// base has no such table.
    pub(super) fn run(
        &self,
        codes: [Option<TermCode>; 4],
        positions: Range<u64>,
        table: RunTable,
        checks: Vec<Check>,
    ) -> Option<LocatedRun<'a>> {
        self.sorted(sorted_table(table.rows_table())?)?;
        if let RunTable::Reference { index, .. } = table {
            self.reference(index)?;
        }
        let tables = Cow::Borrowed(self.cache);
        Some(LocatedRun::new(tables, codes, positions, table, checks))
    }

    /// The `(s, p, o, g)` columns of sorted table `table` (a [`TABLES`]
    /// index).
    pub(super) fn sorted(&self, table: usize) -> Option<&'a Columns> {
        let cache: &'a LocatedTables = self.cache;
        cache.sorted[table]
            .get_or_init(|| {
                let column = |name| self.base.column(TABLES[table].0, name);
                let [s, p, o, g] = PRIMARY_COLUMNS;
                Some([column(s)?, column(p)?, column(o)?, column(g)?])
            })
            .as_ref()
    }

    /// The `rid` of sorted table `table` (a [`TABLES`] index), a copy
    /// index's quad-table row of each of its rows: `None` for the quad table.
    pub(super) fn sorted_rid(&self, table: usize) -> Option<&'a Column> {
        let cache: &'a LocatedTables = self.cache;
        cache.copy_rids[table]
            .get_or_init(|| match TABLES[table].0 {
                StoreTable::Quads => None,
                copy => self.base.column(copy, "rid"),
            })
            .as_ref()
    }

    /// The `(val, rid)` of reference index `index` (a [`REFERENCES`] index).
    pub(super) fn reference(&self, index: usize) -> Option<&'a [Column; 2]> {
        let cache: &'a LocatedTables = self.cache;
        cache.references[index]
            .get_or_init(|| {
                let table = REFERENCES[index].0;
                Some([
                    self.base.column(table, "val")?,
                    self.base.column(table, "rid")?,
                ])
            })
            .as_ref()
    }

    /// Reference index `index`'s own `g`, where its child holds one.
    pub(super) fn reference_graph(&self, index: usize) -> Option<&'a Column> {
        let cache: &'a LocatedTables = self.cache;
        cache.reference_graphs[index]
            .get_or_init(|| {
                self.base
                    .column(REFERENCES[index].0, PRIMARY_COLUMNS[GRAPH_SLOT])
            })
            .as_ref()
    }

    /// The statistics that answer for a run in `table`
    /// ([`StatisticsSource`]): the file's, or the in-memory base's zone maps
    /// with those of `table`'s index component.
    pub(super) fn statistics(&self, table: StoreTable) -> StatisticsSource {
        match self.base {
            #[cfg(feature = "file-io")]
            Base::File(file) => StatisticsSource::File(Arc::clone(file)),
            Base::Memory(memory) => StatisticsSource::Memory {
                quads: Arc::clone(&memory.zones),
                component: table
                    .component()
                    .and_then(|name| IndexComponent::find(&memory.components, name))
                    .map(|component| Arc::clone(component.zones())),
            },
        }
    }
}

#[cfg(test)]
impl Tables<'_> {
    /// How many handles hold the base's tables, then each column they have
    /// resolved, the base's own among them.
    pub(super) fn handles(&self) -> Vec<usize> {
        let LocatedTables {
            sorted,
            copy_rids,
            references,
            reference_graphs,
        } = &**self.cache;
        let sorted = sorted.iter().filter_map(|table| table.get()?.as_ref());
        let references = references.iter().filter_map(|table| table.get()?.as_ref());
        let single = copy_rids.iter().chain(reference_graphs);
        let columns = sorted
            .flatten()
            .chain(references.flatten())
            .chain(single.filter_map(|column| column.get()?.as_ref()));
        std::iter::once(Arc::strong_count(self.cache))
            .chain(columns.map(Column::handles))
            .collect()
    }
}

impl Base<'_> {
    /// `table`'s column `name` through its probes: a file's chunk probes, or
    /// in memory the base's or the index component's probe. `None` when the
    /// base has no such table or column, or the column declines its probe.
    fn column(self, table: StoreTable, name: &str) -> Option<Column> {
        match self {
            #[cfg(feature = "file-io")]
            Base::File(file) => {
                let chunks = match table.component() {
                    None => file.column_chunks(name),
                    Some(component) => file.component_column_chunks(component, name),
                }?;
                Some(Column::of_file(chunks, file))
            }
            Base::Memory(memory) => {
                let probe = match table.component() {
                    None => memory.probes.by_name(&memory.base, name).flatten().cloned(),
                    Some(component) => {
                        IndexComponent::find(&memory.components, component)?.probe(name)
                    }
                }?;
                Some(Column::in_memory(probe))
            }
        }
    }
}

impl VortexRdfStore {
    /// The located run answering `pattern` ([`locate_codes`](Self::locate_codes)
    /// says when one does), found by binary search; `None` when none does.
    pub(super) async fn located_run(&self, pattern: CodePattern) -> Result<Option<LocatedRun<'_>>> {
        if !self.can_locate() {
            return Ok(None);
        }
        let Some(tables) = Tables::of(self) else {
            return Ok(None);
        };
        let codes = pattern.slots();
        let bound = codes.iter().filter(|c| c.is_some()).count();
        if bound == 0 {
            return Ok(None);
        }
        let quads_sorted = self.quads.subject_sorted();
        // The table whose key order starts with the most bound slots, when
        // none starts with all of them: a bound graph after a free slot.
        let mut gap: Option<(usize, usize, &Columns)> = None;
        for (table, (store_table, order)) in TABLES.iter().enumerate() {
            let prefix = order.iter().take_while(|&&c| codes[c].is_some()).count();
            // A table no bound slot leads is neither searched nor resolved.
            if prefix == 0 || (*store_table == StoreTable::Quads && !quads_sorted) {
                continue;
            }
            let Some(columns) = tables.sorted(table) else {
                continue;
            };
            if prefix != bound {
                if gap.is_none_or(|(_, longest, _)| prefix > longest) {
                    gap = Some((table, prefix, columns));
                }
                continue;
            }
            let Some(found) = locate_run(columns, order, prefix, &codes).await? else {
                continue;
            };
            // An exact run needs none of `sorted_run`'s checks.
            let table = RunTable::Sorted {
                table: *store_table,
            };
            return Ok(tables.run(codes, found, table, Vec::new()));
        }
        // The bound reference slots' runs, each searched once and only for a
        // step that uses it: the gap step weighs the runs of the slots past
        // its prefix (a slot in the prefix holds every row of the gap run,
        // so its run is never shorter), and the lookup by reference, reached
        // when the gap step does not answer, reads the rest too.
        let past_prefix = |slot: usize| {
            gap.is_none_or(|(table, prefix, _)| !TABLES[table].1[..prefix].contains(&slot))
        };
        let mut runs = reference_runs(codes, &tables, past_prefix).await?;
        // The run of the longest bound prefix, its rows checked against the
        // bound slots past it, in the table's order, unless a reference run
        // answers in its place: one strictly shorter and within the cap on a
        // run checked row by row, as a hub subject's many quads give way to
        // its rare object's few (`s?o`).
        if let Some((table, prefix, columns)) = gap {
            let order = &TABLES[table].1;
            let shorter_reference = |found: &Range<u64>| {
                runs.iter().flatten().any(|run| {
                    let rows = run.end - run.start;
                    rows < found.end - found.start && rows <= gap_rows()
                })
            };
            if let Some(found) = locate_run(columns, order, prefix, &codes)
                .await?
                .filter(|found| !shorter_reference(found))
                && let Some(located) = sorted_run(codes, table, prefix, found, &tables)
                && let Some(located) = admit(located, &tables).await?
            {
                return Ok(Some(located));
            }
            // The prefix's slots' reference runs, for the lookup by reference.
            let rest = reference_runs(codes, &tables, |slot| !past_prefix(slot));
            for (run, found) in runs.iter_mut().zip(rest.await?) {
                *run = run.take().or(found);
            }
        }
        match by_reference(codes, &tables, runs) {
            Some(located) => admit(located, &tables).await,
            None => Ok(None),
        }
    }
}

/// The reference indexes, each `(val, rid)` sorted by `val` then `rid`: a
/// run of one code's `val` lists, ascending, the quad-table rows holding it
/// at the `(s, p, o, g)` position given here.
pub(super) const REFERENCES: [(StoreTable, usize); 2] =
    [(StoreTable::RefP, 1), (StoreTable::RefO, 2)];

/// The run of each bound reference slot's code that `wanted` names, in its
/// reference index's `val`, by [`REFERENCES`] index: `None` where the slot
/// is free or not wanted, the base holds no such index, or a leaf declines
/// the search.
pub(super) async fn reference_runs(
    codes: [Option<TermCode>; 4],
    tables: &Tables<'_>,
    wanted: impl Fn(usize) -> bool,
) -> Result<[Option<Range<u64>>; 2]> {
    let mut runs: [Option<Range<u64>>; 2] = [None, None];
    for (i, &(_, slot)) in REFERENCES.iter().enumerate() {
        let Some(code) = codes[slot].filter(|_| wanted(slot)) else {
            continue;
        };
        let Some([val, _]) = tables.reference(i) else {
            continue;
        };
        observe!(ReferenceSearched { slot });
        // Boxed: a search's state would otherwise enlarge every lookup's
        // future, the sorted tables' too.
        runs[i] = Box::pin(val.bounds(code)).await?;
    }
    Ok(runs)
}

/// [`located_run`](VortexRdfStore::located_run) through a reference index:
/// the shortest of `runs` ([`reference_runs`]) gives the quad-table rows in
/// order, all of them, or, with other slots bound, those that hold them,
/// checked: `g` in place on the child's own `g` where it holds one, the
/// other slots by row id in the quad table, `p` or `o` against the other
/// reference's run where it was located. The caller caps a run its
/// statistics leave checked row by row at [`GAP_ROWS`]. A bound subject's
/// own run is the gap step's, which reads it unless a shorter reference run
/// answers in its place.
pub(super) fn by_reference<'a>(
    codes: [Option<TermCode>; 4],
    tables: &Tables<'a>,
    runs: [Option<Range<u64>>; 2],
) -> Option<LocatedRun<'a>> {
    let (index, run) = (0..2)
        .filter_map(|i| Some((i, runs[i].clone()?)))
        .min_by_key(|(_, run)| run.end - run.start)?;
    let (_, key) = REFERENCES[index];
    // Room for every slot but the key at once, so no check after the first
    // grows the list.
    let mut checks = Vec::with_capacity(codes.len() - 1);
    // The graph in place, on the child's own `g`, first.
    let own_graph = codes[GRAPH_SLOT].filter(|_| tables.reference_graph(index).is_some());
    let in_place = own_graph.is_some();
    checks.extend(own_graph.map(|code| Check {
        slot: GRAPH_SLOT,
        code,
        kind: CheckKind::Positional,
    }));
    for (slot, code) in codes.into_iter().enumerate() {
        let Some(code) = code else {
            continue;
        };
        if slot == key || (slot == GRAPH_SLOT && in_place) {
            continue;
        }
        let other = (0..2)
            .filter(|&i| i != index && REFERENCES[i].1 == slot)
            .find_map(|index| {
                let run = runs[index].clone()?;
                Some(OtherReference { index, run })
            });
        let kind = CheckKind::ById { other };
        checks.push(Check { slot, code, kind });
    }
    let table = RunTable::Reference { index, span: None };
    tables.run(codes, run, table, checks)
}

/// The run of a sorted table's rows holding `codes` in the first `prefix`
/// slots of its key `order` (`(s, p, o, g)` positions): the lead key's
/// bounds, narrowed key by key inside the run until it empties. `None` when a
/// chunk declines its probe.
pub(super) async fn locate_run(
    columns: &Columns,
    order: &[usize; 4],
    prefix: usize,
    codes: &[Option<TermCode>; 4],
) -> Result<Option<Range<u64>>> {
    let lead = order[0];
    let Some(mut run) = columns[lead]
        .bounds(codes[lead].expect("a bound lead key"))
        .await?
    else {
        return Ok(None);
    };
    for &key in &order[1..prefix] {
        if run.is_empty() {
            break;
        }
        let code = codes[key].expect("a bound key");
        let Some(narrowed) = columns[key].bounds_in(run, code).await? else {
            return Ok(None);
        };
        run = narrowed;
    }
    Ok(Some(run))
}
