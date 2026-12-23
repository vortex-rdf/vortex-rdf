//! The file side of the index hub: the one file resolver every index's probe
//! runs through ([`resolve_file`]). It locates a probe's run in the index
//! child (a binary search over the child's cached chunk probes), reads the
//! run's row ids or defers them, and hands a serving child to a
//! [`FileServePlan`], which reads a resolved view's quads out of the
//! child's own columns.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::scalar::Scalar;

use super::resolve::IndexProbe;
use super::rid_reads::{rid_point_reads, scan_index_row_ids};
use super::serve::FileServePlan;
use super::{IndexResolution, LazyRowIds, ResolvedRoles, ResolvedRowIds, StoreTable};
use crate::error::{Result, VortexRdfError};
use crate::observe::observe;
use crate::store::array::unsigned_value;
use crate::store::layouts::{PatternCodes, TermRef};
use crate::store::persist::native_file::{ChildReader, NativeStoreFile};
use crate::store::scan::column_reads::read_code_pieces;
use crate::store::scan::residual::asks_statistics;
use crate::store::schema::{COL_G, GRAPH_SLOT, TermCode};
use crate::zone_stats::rules::zones_enabled;
use crate::zone_stats::zone_set::{ZoneCheck, ZoneClass, ZoneSet};

/// Rows up to which a match reads a located run's row ids at once, by rid
/// point reads, instead of deferring them. Every match of the run pays this
/// read, whether or not a consumer then needs the ids (a served read, a
/// window or a count reads none), so it stays below the cap on reads of
/// located rows a consumer asks for
/// ([`LOCATED_POINT_READ_MAX_ROWS`](crate::store::view::selection::LOCATED_POINT_READ_MAX_ROWS)).
const EAGER_RID_READ_MAX_ROWS: u64 = 256;

/// The `[lo, hi)` run of a sorted component column's rows equal to `native`,
/// located by binary search over the column's cached chunk probes, reading
/// only the chunk leaves the bisection crosses. Searched over the whole
/// column, or `within` a row range whose slice of the column is itself sorted
/// (a lead run for a prefix probe).
///
/// `Ok(None)` declines the location (the caller keeps its pushed-down scan):
/// a probe value that is not an integer (string value columns), or a column
/// whose chunks resolve no probe. The child's rows are in its key order, as
/// every index child's are.
async fn locate_component_run(
    file: &NativeStoreFile,
    child: &ChildReader,
    column: &str,
    native: &Scalar,
    within: Option<Range<u64>>,
) -> Result<Option<Range<u64>>> {
    let Some(needle) = crate::store::array::unsigned_value(native) else {
        return Ok(None);
    };
    let Some(chunks) = file.component_column_chunks(child.name, column) else {
        return Ok(None);
    };
    let source = file.segment_source();
    let session = file.session();
    match within {
        None => chunks.bounds(needle, &source, session).await,
        Some(range) => chunks.bounds_in(range, needle, &source, session).await,
    }
    .map_err(VortexRdfError::Vortex)
}

/// An eager file resolution off the rid-only pushed-down scan: the file
/// resolver's answer for a non-serving probe whose ids no located run of
/// ascending rids defers. `Empty` when the scan proves it matches nothing.
async fn resolve_eager_from_scan(
    child: &ChildReader,
    constraints: &[(&'static str, Scalar)],
    resolves: ResolvedRoles,
) -> Result<IndexResolution<FileServePlan>> {
    let row_ids = scan_index_row_ids(child, constraints).await?;
    if row_ids.is_empty() {
        return Ok(IndexResolution::Empty);
    }
    Ok(IndexResolution::Resolved {
        row_ids: ResolvedRowIds::Eager(row_ids),
        resolves,
        serve: None,
    })
}

/// `probe` resolved against a file's index children: the file counterpart of
/// `resolve::resolve_in_memory`, reaching the probed child's columns through
/// their cached chunk probes (the file mirror of the in-memory binary search)
/// or, failing that, a pushed-down scan.
///
/// The keys' rows are one contiguous run, as every index child is sorted by
/// its keys, located key by key, each search windowed to the run of the keys before it; a
/// located empty run proves the pattern matches nothing. What answers the
/// row ids then depends on the probe:
/// - A serving probe's ids are a deferred rid-only scan filtered by its keys,
///   which a located run's width counts (a small located run's are read now
///   by rid point reads, a handful of cached-chunk accesses), and a
///   [`FileServePlan`] reads the matched quads from the child: the located
///   run, or the rows its keys and residual terms filter.
/// - A non-serving probe whose rids ascend keeps a located run's ids deferred
///   ([`resolve_located_run`]), so that a count takes the run's width and a
///   window reads only its own rows; a bound graph narrows the run first to
///   its rows whose own `g` holds it.
/// - Any other non-serving resolution answers eager ids off the pushed-down
///   scan ([`resolve_eager_from_scan`]).
///
/// `Declined` when the probed child is absent (a foreign writer could omit
/// one); `Empty` when a key or residual term is absent from the dictionary.
pub(super) async fn resolve_file(
    probe: IndexProbe<'_>,
    file: &Arc<NativeStoreFile>,
    codes: &mut PatternCodes,
) -> Result<IndexResolution<FileServePlan>> {
    let (child, keys, located) = match locate(file, &probe, codes).await? {
        Located::Declined => return Ok(IndexResolution::Declined),
        Located::Absent => return Ok(IndexResolution::Empty),
        Located::Run { child, keys, range } => (child, keys, range),
    };
    // A located empty run proves the keys' combination absent from the data:
    // the short-circuit a scan reaches only after reading it.
    if located.as_ref().is_some_and(Range::is_empty) {
        return Ok(IndexResolution::Empty);
    }
    let Some(decode) = probe.serve else {
        return match located {
            // The located range is exactly the keys' rows. Its ids are read
            // only when a consumer needs them.
            Some(range) if probe.rids_ascend => {
                resolve_located_run(file, child, range, probe.graph, probe.resolves, codes).await
            }
            _ => resolve_eager_from_scan(&child, &keys, probe.resolves).await,
        };
    };
    // The plan filters on every bound term the child holds: the keys, then
    // the residual terms. A residual term absent from the dictionary matches
    // nothing.
    let searched = keys.len();
    let mut constraints = keys.clone();
    for &(column, term) in &probe.residual {
        let Some(native) = codes.probe_scalar(term)? else {
            return Ok(IndexResolution::Empty);
        };
        constraints.push((column, native));
    }
    // A small located run's row ids are read now by rid point reads, a
    // handful of cached-chunk accesses, instead of deferring a whole child
    // scan that a count or a chained match would then pay for.
    let point_read = match &located {
        Some(range) if range.end - range.start <= EAGER_RID_READ_MAX_ROWS => {
            rid_point_reads(file, &child, range.clone(), probe.rids_ascend).await?
        }
        _ => None,
    };
    // A located run is exactly the keys' rows, so its width counts the
    // deferred ids whatever residual terms the plan filters on.
    let row_ids = match point_read {
        Some(ids) => ResolvedRowIds::Eager(ids),
        None => ResolvedRowIds::Lazy(LazyRowIds::from_index_child_scan(
            child.clone(),
            keys,
            located.clone(),
        )),
    };
    Ok(IndexResolution::Resolved {
        row_ids,
        resolves: probe.resolves,
        // A serving resolution reads the matched quads straight from the
        // child's columns: point reads or a range scan over a located run,
        // or the pushed-down filter scan. A located range is exactly the
        // constrained rows only when the location covered every constraint:
        // it searched the keys alone, so a residual term (never a searched
        // key) leaves the run unlocated within the keys' range.
        serve: Some(FileServePlan::new(
            decode,
            child,
            constraints,
            searched,
            located,
        )),
    })
}

/// A non-serving probe's located `range` of `child` (not empty), whose rids
/// ascend, resolved with its ids deferred: one run's
/// ([`LazyRowIds::from_located_run`]) or several runs' as one
/// ([`LazyRowIds::from_located_runs`]), whose rids ascend across them too.
/// Either way a count takes their widths and a window reads only its own
/// rows.
///
/// A bound `graph` is checked here, on the child's own `g`, where the child
/// holds one: the range narrows to the runs of its rows holding the graph
/// ([`graph_runs`]), which are then the pattern's matches, so the graph
/// leaves the match and no base row's graph is compared; no run left proves
/// the pattern matches nothing, as a graph absent from the dictionary does.
/// A child without `g` (a file written before reference children held each
/// row's graph), or a graph whose code is not an integer, leaves the graph
/// to the match, as a residual term.
async fn resolve_located_run(
    file: &Arc<NativeStoreFile>,
    child: ChildReader,
    range: Range<u64>,
    graph: Option<TermRef<'_>>,
    resolves: ResolvedRoles,
    codes: &mut PatternCodes,
) -> Result<IndexResolution<FileServePlan>> {
    let pending = |runs: &[Range<u64>], resolves| {
        let ids = match runs {
            [run] => {
                LazyRowIds::from_located_run(Arc::clone(file), child.clone(), run.clone(), true)
            }
            runs => LazyRowIds::from_located_runs(Arc::clone(file), child.clone(), runs, true),
        };
        IndexResolution::Resolved {
            row_ids: ResolvedRowIds::Lazy(ids),
            resolves,
            serve: None,
        }
    };
    let Some(graph) = graph else {
        return Ok(pending(&[range], resolves));
    };
    let Some(native) = codes.probe_scalar(graph)? else {
        return Ok(IndexResolution::Empty);
    };
    let runs = match unsigned_value(&native) {
        Some(code) => graph_runs(file, &child, range.clone(), code).await?,
        None => None,
    };
    Ok(match runs {
        Some(runs) if runs.is_empty() => IndexResolution::Empty,
        Some(runs) => pending(&runs, resolves.with_graph()),
        None => pending(&[range], resolves),
    })
}

/// The runs of `range` (a located run of a reference `child`, not empty)
/// whose rows' own `g` holds `code`, ascending, disjoint, none empty and
/// none adjacent: the child's `g` read over the range a piece at a time
/// ([`read_code_pieces`]), or, over a range longer than a zone with zones
/// on, zone by zone off the child's zone map of its `g` ([`graph_zones`]),
/// a zone holding none of the graph skipped and one holding only the graph
/// taken unread. `None` when the child holds no `g`.
async fn graph_runs(
    file: &NativeStoreFile,
    child: &ChildReader,
    range: Range<u64>,
    code: TermCode,
) -> Result<Option<Vec<Range<u64>>>> {
    let Some(column) = file.component_column_chunks(child.name, COL_G) else {
        return Ok(None);
    };
    let parts = match graph_zones(file, child, &range, code).await? {
        Some(zones) => zones.runs_in_order(range),
        None => vec![(ZoneClass::Mixed { unsettled: 1 }, range)],
    };
    let (source, session) = (file.segment_source(), file.session());
    let mut runs = Vec::new();
    for (class, part) in parts {
        match class {
            ZoneClass::None => {}
            ZoneClass::All => push_run(&mut runs, part),
            ZoneClass::Mixed { .. } => {
                observe!(ReferenceGraphRead(part.end - part.start));
                let mut from = None;
                read_code_pieces(&column, part.clone(), &source, session, |first, graphs| {
                    for (row, &graph) in (first..).zip(graphs) {
                        match (graph == code, from) {
                            (true, None) => from = Some(row),
                            (false, Some(start)) => {
                                push_run(&mut runs, start..row);
                                from = None;
                            }
                            _ => {}
                        }
                    }
                })
                .await?;
                if let Some(start) = from {
                    push_run(&mut runs, start..part.end);
                }
            }
        }
    }
    Ok(Some(runs))
}

/// `run` (not empty) after `runs`, joined to the last of them where it
/// starts at its end.
fn push_run(runs: &mut Vec<Range<u64>>, run: Range<u64>) {
    match runs.last_mut() {
        Some(last) if last.end == run.start => last.end = run.end,
        _ => runs.push(run),
    }
}

/// The zones of a reference `child`'s `g` against `code` (its zone map, one
/// check), asked for a `range` longer than a zone with zones on, as a
/// located run asks its statistics: a shorter one is read whole for less
/// than the map's read. `None` otherwise, or where the file has no such map.
async fn graph_zones(
    file: &NativeStoreFile,
    child: &ChildReader,
    range: &Range<u64>,
    code: TermCode,
) -> Result<Option<ZoneSet>> {
    if !(zones_enabled() && asks_statistics((range.end - range.start) as usize)) {
        return Ok(None);
    }
    let Some(table) = StoreTable::of_component(child.name) else {
        return Ok(None);
    };
    let zones = file.zone_maps().get(table, GRAPH_SLOT).await?;
    Ok(zones.and_then(|zones| ZoneSet::new(vec![ZoneCheck::eq(0, code, zones)], 0)))
}

/// The file resolver's front half: the probed child, the keys as its native
/// probe values, and the run of child rows they select when the child's
/// cached chunk probes locate it.
enum Located {
    /// The probed child is absent (a foreign writer could omit one).
    Declined,
    /// A key's term is absent from the dictionary: nothing can match.
    Absent,
    /// The probe applies; `range` is the keys' run when located, `None` when
    /// the location declined (a string value column, a chunk resolving no
    /// probe) and the pushed-down scan answers instead.
    Run {
        child: ChildReader,
        keys: Vec<(&'static str, Scalar)>,
        range: Option<Range<u64>>,
    },
}

/// Open `probe`'s child, translate its keys and locate their run through the
/// child's chunk probes: the first key over the whole child, each later one
/// windowed to the run before it. A declined search abandons the location
/// wholesale, and an empty run ends it, as no later key can widen it. The
/// shared front half of [`resolve_file`] and the test hook
/// `debug_located_run`.
async fn locate(
    file: &NativeStoreFile,
    probe: &IndexProbe<'_>,
    codes: &mut PatternCodes,
) -> Result<Located> {
    let Some(child) = file.child_reader(probe.identity.name)? else {
        return Ok(Located::Declined);
    };
    let mut keys = Vec::with_capacity(probe.keys.len());
    for &(column, term) in &probe.keys {
        let Some(native) = codes.probe_scalar(term)? else {
            return Ok(Located::Absent);
        };
        keys.push((column, native));
    }
    let mut range = None;
    for (column, native) in &keys {
        range = locate_component_run(file, &child, column, native, range).await?;
        match &range {
            Some(run) if !run.is_empty() => {}
            _ => break,
        }
    }
    Ok(Located::Run { child, keys, range })
}

/// Test-only hook exposing the run [`resolve_file`] locates when `index`
/// resolves `pattern` (`None` when the index declines the pattern, its child
/// is absent, a key's term is absent, or the location declines and the
/// resolution falls back to its pushed-down scan), so tests can assert
/// engagement instead of inferring it from results.
#[cfg(test)]
pub(crate) async fn debug_located_run(
    index: super::IndexType,
    file: &NativeStoreFile,
    layout: &crate::store::layouts::ResolvedLayout,
    pattern: crate::store::layouts::QuadPattern<'_>,
    codes: &mut PatternCodes,
) -> Result<Option<Range<u64>>> {
    let Some(probe) = index.choose(pattern, layout) else {
        return Ok(None);
    };
    Ok(match locate(file, &probe, codes).await? {
        Located::Run { range, .. } => range,
        Located::Declined | Located::Absent => None,
    })
}
