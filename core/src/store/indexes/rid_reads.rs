//! Reads of an index child's row ids, each an ascending, unique
//! `Buffer<RowId>` of base rows: point reads through the child's cached
//! chunk probes, and rid-only pushed-down scans (by row range, or under a
//! term-equality filter). The file resolver ([`resolve_file`](super::file))
//! and the deferred ids ([`LazyRowIds`](super::LazyRowIds)) read through
//! them. A reference child's rows of one value hold their rids in order,
//! as the file writes them (docs/file-format.md §6): a read of a run of
//! them takes the ids as read, checked only in debug builds; any other
//! run's are sorted.

use std::ops::Range;

use vortex_array::arrays::struct_::{StructArray, StructArrayExt};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_buffer::Buffer;
use vortex_layout::scan::scan_builder::ScanBuilder;

use super::COL_RID;
use super::row_ids::{check_addressable, run_order_row_ids, sort_unique_ids, sorted_row_ids};
use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
#[cfg(test)]
use crate::store::persist::native_file::FileCounter;
use crate::store::persist::native_file::{ChildReader, NativeStoreFile};
use crate::store::scan::column_reads::read_code_pieces;
use crate::store::scan::file_exprs::eq_conjunction;
use crate::store::scan::file_reads::values_at;
use crate::store::schema::RowId;
use crate::store::view::selection::point_sized;

/// The row ids of a located index-child run, read point by point from the
/// child's rid column through its cached chunk probes, in base row order:
/// as read where the run's rids ascend (`ascending`: a reference child's
/// rows of one value), else re-sorted. The file counterpart of slicing an
/// in-memory rid run. `Ok(None)` when the rid column's chunks decline (the
/// caller keeps its scan). Rids are unique by construction, so sorting
/// alone suffices; a row past what a `usize` holds is refused.
pub(super) async fn rid_point_reads(
    file: &NativeStoreFile,
    child: &ChildReader,
    range: Range<u64>,
    ascending: bool,
) -> Result<Option<Buffer<RowId>>> {
    let Some(chunks) = file.component_column_chunks(child.name, COL_RID) else {
        return Ok(None);
    };
    // A point-read run is at most `LOCATED_POINT_READ_MAX_ROWS` wide.
    let rows: Vec<u64> = range.collect();
    let Some(mut ids) = values_at(file, &chunks, &rows).await? else {
        return Ok(None);
    };
    for id in &mut ids {
        *id = super::base_row(*id);
    }
    if ascending {
        debug_check_ascending(&ids);
    } else {
        observe!(RidsSorted(ids.len()));
        ids.sort_unstable();
    }
    check_addressable(&ids)?;
    Ok(Some(Buffer::from(ids)))
}

/// The primary row ids of `child`'s rows where every `(value_column, probe)`
/// equality holds, by a rid-only scan, as an ascending, unique buffer (the
/// shape vortex's `Selection::IncludeByIndex` requires): the file probe the
/// secondary indexes share.
///
/// Each equality is a plain `eq`, as in the serve-plan filter: a binary `Eq`
/// falsifies against the same zone min/max envelope as a
/// `>= probe AND <= probe` range pair (see vortex's
/// `stats/rewrite/builtins.rs`) while evaluating a single conjunct. The
/// scan's output order does not matter, as the ids are sorted afterwards.
pub(crate) async fn scan_index_row_ids(
    child: &ChildReader,
    value_constraints: &[(&'static str, Scalar)],
) -> Result<Buffer<RowId>> {
    // Every index probes at least one value column; an empty constraint set
    // would mean "all rows", which no resolver asks for.
    let Some(filter) = eq_conjunction(value_constraints.iter().cloned()) else {
        return Ok(Buffer::empty());
    };
    let filter = child.bind(&filter)?;

    observe!(RidScan);
    read_scanned_row_ids(child.scan(&[COL_RID])?.with_filter(filter), false).await
}

/// The row ids of a *located* index-child run (the rows a resolver bounded
/// by binary-searching the child's cached chunk probes), read by a rid-only
/// scan restricted to that range: the wide-run counterpart of
/// [`rid_point_reads`], for runs too large to read point by point.
///
/// The scan carries no filter: the location bounded exactly the rows the
/// constraints select. A resolver whose location covers only *some* of its
/// constraints must keep [`scan_index_row_ids`], whose filter tests them all.
async fn scan_located_row_ids(
    child: &ChildReader,
    range: Range<u64>,
    ascending: bool,
) -> Result<Buffer<RowId>> {
    let scan = child.scan(&[COL_RID])?.with_row_range(range);
    read_scanned_row_ids(scan, ascending).await
}

/// The row ids of a located index-child run, or of a window of one, in base
/// row order: point reads through the rid column's chunk probes for a range
/// within the point-read cap, else (or when a chunk declines mid-read) a
/// rid-only scan restricted to the range, with no filter re-tested. Taken
/// as read where the run's rids ascend (`ascending`: a reference child's
/// rows of one value), else sorted.
///
/// `range` is not empty: an empty run or window reads nothing at all, so its
/// caller answers it without asking.
pub(crate) async fn read_located_rids(
    file: &NativeStoreFile,
    child: &ChildReader,
    range: Range<u64>,
    ascending: bool,
) -> Result<Buffer<RowId>> {
    debug_assert!(
        range.start < range.end,
        "an empty run or window reads nothing: its caller does not ask"
    );
    #[cfg(test)]
    {
        file.note(
            FileCounter::LocatedRidReads,
            (range.end - range.start) as usize,
        );
        file.note(FileCounter::LocatedRidPasses, 1);
    }
    if point_sized(range.end - range.start)
        && let Some(ids) = rid_point_reads(file, child, range.clone(), ascending).await?
    {
        return Ok(ids);
    }
    #[cfg(test)]
    file.note(FileCounter::LocatedRidScans, 1);
    scan_located_row_ids(child, range, ascending).await
}

/// Rows of their span read, at most, per row of runs read together, for
/// the runs to be read as their whole span, a piece at a time, rather
/// than at their own rows alone: a row read in place costs a small part of
/// what a point read costs, and the span's rows between the runs are read
/// for nothing.
const SPAN_ROWS_PER_RUN_ROW: u64 = 16;

/// The row ids of located index-child runs (ascending, disjoint, none
/// empty), in base row order: none for no run. One run's are read as one
/// run's are ([`read_located_rids`]); several runs' in one pass through the
/// rid column's chunk probes, however many the runs: the span from the
/// first run's start to the last's end read a piece at a time
/// ([`read_code_pieces`]) and the runs' rows copied out of each piece, where
/// the runs hold at least one row per [`SPAN_ROWS_PER_RUN_ROW`] rows of it,
/// else the runs' rows alone, each leaf found once ([`values_at`]). Where
/// the rid column has no probes, or a leaf declines its probe for the runs'
/// rows alone, each run is read as one run's are. Taken as read where the
/// rids ascend across the runs (`ascending`: runs of one value of a
/// reference child), else sorted.
pub(crate) async fn read_located_runs_rids(
    file: &NativeStoreFile,
    child: &ChildReader,
    runs: &[Range<u64>],
    ascending: bool,
) -> Result<Buffer<RowId>> {
    let (first, last) = match runs {
        [] => return Ok(Buffer::empty()),
        [run] => return read_located_rids(file, child, run.clone(), ascending).await,
        [first, .., last] => (first, last),
    };
    let rows: u64 = runs.iter().map(|run| run.end - run.start).sum();
    let span = first.start..last.end;
    let values = match file.component_column_chunks(child.name, COL_RID) {
        Some(rids) if rows.saturating_mul(SPAN_ROWS_PER_RUN_ROW) >= span.end - span.start => {
            let (source, session) = (file.segment_source(), file.session());
            let mut values = Vec::with_capacity(rows as usize);
            let mut pending = runs;
            read_code_pieces(&rids, span, &source, session, |first, piece| {
                let end = first + piece.len() as u64;
                while let Some((run, rest)) = pending.split_first() {
                    if run.start >= end {
                        break;
                    }
                    let at = run.start.max(first) - first..run.end.min(end) - first;
                    values.extend_from_slice(&piece[at.start as usize..at.end as usize]);
                    if run.end > end {
                        break;
                    }
                    pending = rest;
                }
            })
            .await?;
            Some(values)
        }
        Some(rids) => {
            let positions: Vec<u64> = runs.iter().flat_map(Range::clone).collect();
            values_at(file, &rids, &positions).await?
        }
        None => None,
    };
    let Some(values) = values else {
        let mut ids = Vec::with_capacity(rows as usize);
        for run in runs {
            ids.extend_from_slice(&read_located_rids(file, child, run.clone(), ascending).await?);
        }
        into_base_order(&mut ids, ascending);
        check_addressable(&ids)?;
        return Ok(Buffer::from(ids));
    };
    #[cfg(test)]
    {
        file.note(FileCounter::LocatedRidReads, rows as usize);
        file.note(FileCounter::LocatedRidPasses, 1);
    }
    let mut ids: Vec<RowId> = values.into_iter().map(super::base_row).collect();
    into_base_order(&mut ids, ascending);
    check_addressable(&ids)?;
    Ok(Buffer::from(ids))
}

/// `ids`, read off runs of a child's rows in their order, in base row
/// order: as read where their rids ascend (`ascending`), else sorted
/// ([`sort_unique_ids`]).
fn into_base_order(ids: &mut [RowId], ascending: bool) {
    if ascending {
        debug_check_ascending(ids);
    } else {
        sort_unique_ids(ids);
    }
}

/// In debug builds, checks ids a read took as read: a reference child's
/// rows of one value hold their rids in order, as the file writes them.
fn debug_check_ascending(ids: &[RowId]) {
    debug_assert!(
        ids.is_sorted(),
        "a reference child's rids ascend within one value"
    );
}

/// Run a rid-only scan and decode its row-id column into the ascending,
/// unique buffer every index resolution answers in: in the scan's order,
/// the child's, where the rids ascend there (`ascending`), else sorted. The
/// scan is driven inline by `file_scans::read_index_row_ids`.
async fn read_scanned_row_ids(
    scan: ScanBuilder<ArrayRef>,
    ascending: bool,
) -> Result<Buffer<RowId>> {
    let arr = crate::store::scan::file_scans::read_index_row_ids(scan).await?;

    if arr.is_empty() {
        return Ok(Buffer::empty());
    }

    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let struct_arr = arr.execute::<StructArray>(&mut ctx)?;
    let rids = struct_arr.unmasked_field_by_name(COL_RID).cloned()?;
    if !ascending {
        return sorted_row_ids(rids);
    }
    let ids = run_order_row_ids(rids)?;
    debug_check_ascending(&ids);
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::arrays::PrimitiveArray;

    /// No run holds no row id: the ids of an empty list of runs are empty,
    /// read from nowhere, as an empty narrowing's are.
    #[tokio::test]
    async fn located_runs_of_no_run_hold_no_row_id() {
        use crate::{IndexType, LayoutStrategy};

        let quads = crate::tests::modular_quads(50, 3, 4);
        let (_dir, path) = crate::tests::write_store_file(
            quads,
            LayoutStrategy::Dictionary,
            vec![IndexType::SecondaryByReference],
        )
        .await;
        let file = crate::tests::open_mapped(&path).await;
        let child = file
            .child_reader("index:ref-p")
            .unwrap()
            .expect("the reference child of the predicate column");
        let ids = read_located_runs_rids(&file, &child, &[], true)
            .await
            .unwrap();
        assert!(ids.is_empty());
        assert_eq!(file.count(FileCounter::LocatedRidPasses), 0, "nothing read");
    }

    /// A reference child's rows of one value hold their rids in order, as
    /// the file writes them (`(val, rid)`), so a read of such a run takes
    /// them as read and sorts none: one run's, by point reads or by its
    /// rid-only scan, and runs' read together. Read as a run not taken to
    /// ascend, the same rows are sorted, into the same ids.
    #[tokio::test]
    async fn a_reference_run_takes_its_ids_as_read() {
        use crate::observe::{Event, Recorder};
        use crate::store::test_hooks::ForcedPointCap;
        use crate::{IndexType, LayoutStrategy, VortexRdfStore};

        // 300 quads to each of three predicates: a predicate's run is wider
        // than the point-read cap, here 64.
        let _cap = ForcedPointCap::set(64);
        let quads = crate::tests::modular_quads(900, 3, 7);
        let (_dir, path) = crate::tests::write_store_file(
            quads,
            LayoutStrategy::Dictionary,
            vec![IndexType::SecondaryByReference],
        )
        .await;
        let p1 = oxrdf::NamedNode::new("http://example.org/p1").unwrap();
        let run = VortexRdfStore::from_file(&path)
            .await
            .unwrap()
            .debug_reference_index_located_run(Some(&p1), None)
            .await
            .unwrap()
            .expect("a predicate's run of the reference child");
        assert_eq!(run.end - run.start, 300);
        let file = crate::tests::open_mapped(&path).await;
        let child = file
            .child_reader("index:ref-p")
            .unwrap()
            .expect("the reference child of the predicate column");
        let sorted = |rec: &Recorder| rec.count_where(|e| matches!(e, Event::RidsSorted(_)));

        let rec = Recorder::start();
        let whole = read_located_rids(&file, &child, run.clone(), true)
            .await
            .unwrap();
        let first = read_located_rids(&file, &child, run.start..run.start + 9, true)
            .await
            .unwrap();
        let runs = [run.start..run.start + 40, run.start + 100..run.start + 220];
        let together = read_located_runs_rids(&file, &child, &runs, true)
            .await
            .unwrap();
        assert_eq!(sorted(&rec), 0, "a reference run's ids are taken as read");
        assert_eq!(
            file.count(FileCounter::LocatedRidScans),
            1,
            "the whole run scanned, its first rows point-read"
        );
        assert_eq!(whole.len(), 300);
        assert!(whole.as_slice().is_sorted());
        assert_eq!(first.as_slice(), &whole[..9]);
        assert_eq!(
            together.as_slice(),
            [&whole[..40], &whole[100..220]].concat()
        );

        // Read as a run not taken to ascend, the same rows are sorted.
        let rec = Recorder::start();
        let resorted = read_located_rids(&file, &child, run.clone(), false)
            .await
            .unwrap();
        assert_eq!(resorted, whole);
        assert_eq!(rec.count(&Event::RidsSorted(300)), 1);
        assert_eq!(sorted(&rec), 1);
    }

    /// Both rid scans, the located run and the pushed-down equality, spawn
    /// nothing with the split limit at zero and bind through the file's memo,
    /// each shape once; a control row scan of the file spawns all of its
    /// splits.
    #[tokio::test]
    async fn index_row_id_scans_drive_inline_whatever_the_limit() {
        use crate::io::read::scan_all_reader;
        use crate::observe::{Event, Recorder};
        use crate::store::array::{field_as, into_struct_array};
        use crate::store::scan::file_exprs::QUAD_SCOPE;
        use crate::store::scan::file_scans::{RowScan, SplitWork};
        use crate::store::schema::COL_S;
        use crate::store::test_hooks::ForcedLimit;
        use crate::{IndexType, LayoutStrategy};
        use vortex_expr::{get_item, gt_eq, lit, root};

        let rows = 50;
        let quads = crate::tests::modular_quads(rows, 3, 4);
        let (_dir, path) = crate::tests::write_store_file(
            quads,
            LayoutStrategy::Dictionary,
            vec![IndexType::SecondaryByReference],
        )
        .await;
        let file = crate::tests::open_mapped(&path).await;
        let child = file
            .child_reader("index:ref-p")
            .unwrap()
            .expect("the reference child of the predicate column");
        let _limit = ForcedLimit::set(0);
        let mut spawned = Recorder::start();

        // The located-run scan: every row of the child.
        let ids = scan_located_row_ids(&child, 0..rows as u64, false)
            .await
            .unwrap();
        assert_eq!(
            spawned.take_count(&Event::SplitSpawned),
            0,
            "located-run scan spawned"
        );
        assert_eq!(ids.as_slice(), (0..rows as RowId).collect::<Vec<_>>());

        // The pushed-down equality, probing the child's first value.
        let scanned = scan_all_reader(child.reader.clone()).await.unwrap();
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let scanned = into_struct_array(scanned).unwrap();
        let first = field_as::<PrimitiveArray>(&scanned, "val", &mut ctx)
            .unwrap()
            .as_slice::<u64>()[0];
        let matched = scan_index_row_ids(&child, &[("val", Scalar::from(first))])
            .await
            .unwrap();
        assert_eq!(
            spawned.take_count(&Event::SplitSpawned),
            0,
            "equality scan spawned"
        );
        assert!(!matched.is_empty() && matched.len() < rows);
        assert!(matched.as_slice().windows(2).all(|pair| pair[0] < pair[1]));
        // The rid projection both scans share, and the equality filter.
        assert_eq!(file.debug_bound_exprs(), 2);

        // Control: a filtered row scan of the same file goes to the
        // workers, every split of it.
        let scan = file.scan().unwrap();
        let every_row = gt_eq(get_item(COL_S, root()), lit(0u64));
        let scope = scan.dtype().unwrap();
        let every_row = file.bound_exprs().bind(QUAD_SCOPE, &every_row, &scope);
        let splits = file.scan().unwrap().build().unwrap().len();
        assert!(splits > 0);
        let scan = RowScan::filtered(scan, every_row.unwrap(), SplitWork::Light);
        scan.read_all().await.unwrap();
        assert_eq!(spawned.take_count(&Event::SplitSpawned), splits);
    }
}
