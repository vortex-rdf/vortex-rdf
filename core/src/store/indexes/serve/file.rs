//! [`FileServePlan`]: a resolved file view's quads read out of the serving
//! index child's own columns, its located run by row range (or point by
//! point when small), else under the pushed-down term-equality filter.

use std::borrow::Cow;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use vortex_array::ArrayRef;
use vortex_array::scalar::Scalar;
use vortex_buffer::Buffer;
use vortex_expr::{BoundExpression, root};
use vortex_functions::expr::select;
use vortex_layout::scan::scan_builder::ScanBuilder;
use vortex_layout::scan::split_by::SplitBy;
use vortex_mask::Mask;
use vortex_rdf_encoded_search::RunReads;

use super::{
    PointRead, RowsRead, ServeDecode, ServedKeys, ServedRows, ServedSpan, SpanRows, positions_of,
};
use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::SortOrder;
use crate::store::indexes::{COL_RID, LazyRowIds, base_rows, get_or_try_init};
use crate::store::persist::native_file::{ChildReader, NativeStoreFile};
use crate::store::read::chunks::extract_codes;
use crate::store::scan::file_exprs::eq_conjunction;
use crate::store::scan::file_reads::{ReadRows, component_point_rows, component_point_values};
use crate::store::scan::file_scans::read_all_rows;
use crate::store::schema::{PRIMARY_COLUMNS, QuadColumn, TermCode};

mod keep;
mod run;

use run::RunBound;

/// An index's serving plan for a file-backed view: the matched rows are those
/// where every `(column, value)` term equality holds, a contiguous run of
/// the index child that its sort order clusters, read by a scan of that run
/// when the resolution located it, else by a scan pushing the equalities
/// down as a zone-prunable filter, instead of scattering row-id reads across
/// the primary columns.
///
/// The file-backed half of the serving path (see the `serve` module docs;
/// [`InMemoryServePlan`] is the in-memory half). `FileBase` carries only this
/// type, so a file view can never hold an in-memory plan.
///
/// [`InMemoryServePlan`]: super::InMemoryServePlan
#[derive(Clone)]
pub(crate) struct FileServePlan {
    decode: ServeDecode,
    /// The serving index child: its cached layout reader, its name
    /// (addressing its cached chunk probes on the file handle for point-read
    /// serving), and the file handle's bind memo, through which the plan
    /// binds its projection and filter on FIRST READ, not at construction: a
    /// match-only call builds the plan without ever scanning through it, and
    /// must not pay for binds a count-only consumer never uses. The memo keys
    /// the bound trees by shape, so every plan for a repeated pattern carries
    /// the same identity and hits the child reader's identity-keyed caches
    /// (see `BoundExprMemo`).
    child: ChildReader,
    /// The term equalities the matched rows hold, shared by every clone.
    constraints: Arc<[(&'static str, Scalar)]>,
    /// The copy's sort keys beside the codes the term equalities pin.
    keys: ServedKeys,
    /// What the plan fills on first use, shared across clones so the first
    /// reader's work serves them all ([`PlanCells`]): one allocation a plan.
    cells: Arc<PlanCells>,
    /// The child rows of the match's run, when the resolution located them
    /// by chunk probes: exactly the constrained rows, letting a small run be
    /// point-read and a wide one scanned by range ([`Self::read`]) instead of
    /// filtered. `None` when unlocated, or when a constraint the location did
    /// not cover would make the range over-approximate.
    run: Option<Range<u64>>,
    /// The keys' run an unlocated run lies in, when the resolution located
    /// it but a residual term filters it ([`RunBound`]): what finds the
    /// run's rows reads only these. `None` when the location declined, or
    /// when `run` is known.
    bound: Option<RunBound>,
    /// The rows of the run a narrowing (a window, keep, partition or chained
    /// match) left the view; `None` for the match's own plan.
    narrowed: Option<ServedSpan>,
}

/// How a [`FileServePlan`] reads the view's rows, decided once from what it
/// covers ([`FileServePlan::read`]).
// Returned once per read and matched at once: boxing the scan would cost
// every served file read an allocation for nothing.
#[allow(clippy::large_enum_variant)]
pub(crate) enum PlanRead {
    /// Point by point at these child rows: the kept rows at their positions,
    /// or the runs a keep's searches found, or a located range a point read
    /// takes, each run whole ([`PointRead`]).
    Points(PointRead),
    /// A wider located range by row range, split across the workers, or an
    /// unlocated run under the plan's filter.
    Scan(ScanBuilder<ArrayRef>),
}

/// What a [`FileServePlan`] fills on first use, behind one `Arc` its clones
/// share.
#[derive(Default)]
struct PlanCells {
    /// The plan's projection, bound on first use
    /// ([`projection`](FileServePlan::projection)).
    projection: OnceLock<BoundExpression>,
    /// The plan's filter, bound on first use
    /// ([`filter`](FileServePlan::filter)): only a scan of an unlocated run
    /// applies it, so a located read never binds it.
    filter: OnceLock<BoundExpression>,
    /// An unlocated run's rows as its first narrowing locates them
    /// ([`located_span`](FileServePlan::located_span)), or a window of its
    /// first rows whose pieces reached its end
    /// ([`window_span`](FileServePlan::window_span)), read once by row index
    /// for every narrowing after.
    located: OnceLock<ServedSpan>,
    /// An unlocated run's rows as a count found them inside its bound
    /// ([`count`](FileServePlan::count), or a capped count whose pieces
    /// reached its end), for every count after.
    count: OnceLock<usize>,
}

/// The fewest rows a located run's scan split carries: below this the
/// per-split overhead (a spawned task, its segment requests, one decode
/// call) outweighs what spreading the decode buys.
const SERVE_SPLIT_MIN_ROWS: u64 = 1024;

/// Rows per split for the located run of child rows `range`: enough splits to
/// hand each of `workers` a couple, never fewer than [`SERVE_SPLIT_MIN_ROWS`]
/// rows each.
fn run_split_rows(range: &Range<u64>, workers: u64) -> usize {
    (range.end - range.start)
        .div_ceil(2 * workers)
        .max(SERVE_SPLIT_MIN_ROWS) as usize
}

impl FileServePlan {
    /// A plan serving a file's index columns, decoded through `decode`, the
    /// rows where every `constraints` equality holds: its `searched` leading
    /// keys, whose run of child rows the resolution `located` unless it
    /// declined, then its residual terms. A located run no residual term
    /// filters is exactly the plan's rows, read by point reads (a small run)
    /// or a range-restricted scan split across the workers (a wide one; see
    /// [`Self::read`]); any other run is unlocated, read by a pushed-down
    /// scan filtered to the equalities, over the keys' run when located
    /// ([`RunBound`]).
    pub(in crate::store::indexes) fn new(
        decode: ServeDecode,
        child: ChildReader,
        constraints: Vec<(&'static str, Scalar)>,
        searched: usize,
        located: Option<Range<u64>>,
    ) -> Self {
        let keys = ServedKeys::new(decode.keys, &constraints);
        let (run, bound) = match located {
            Some(rows) if searched < constraints.len() => (
                None,
                Some(RunBound {
                    rows,
                    keys: searched,
                }),
            ),
            run => (run, None),
        };
        Self {
            decode,
            child,
            constraints: constraints.into(),
            keys,
            cells: Arc::default(),
            run,
            bound,
            narrowed: None,
        }
    }

    /// The decode the plan's reads take.
    pub(crate) fn decoder(&self) -> &ServeDecode {
        &self.decode
    }

    /// The view's sort keys: the code each of the plan's term equalities
    /// pins (its keys and residual terms), and what its rows are sorted by
    /// ([`ServedKeys`]).
    pub(crate) fn keys(&self) -> ServedKeys {
        self.keys
    }

    /// The child rows the view covers, when known without reading: what a
    /// narrowing left of the run, else the run the resolution located.
    /// `None` for an unlocated run, read under the plan's filter.
    pub(crate) fn span(&self) -> Option<ServedSpan> {
        self.narrowed
            .clone()
            .or_else(|| self.run.clone().map(ServedSpan::Range))
    }

    /// The rows of the match's run its resolution located, known without
    /// reading, whatever a narrowing or a located graph check left the view:
    /// the located run's, else its keys' run's ([`RunBound`]), which a
    /// residual term filters. `None` where the location declined.
    pub(crate) fn run_rows(&self) -> Option<usize> {
        let run = self
            .run
            .as_ref()
            .or(self.bound.as_ref().map(|bound| &bound.rows))?;
        Some((run.end - run.start) as usize)
    }

    /// The most rows the view may hold, known without reading: its
    /// [`span`](Self::span)'s, an unlocated run's once a narrowing located
    /// it, else its bound's ([`run_bound`](Self::run_bound)).
    pub(crate) fn rows_at_most(&self) -> usize {
        match self.span() {
            Some(span) => span.len(),
            None => match self.cells.located.get() {
                Some(located) => located.len(),
                None => {
                    let bound = self.run_bound();
                    (bound.end - bound.start) as usize
                }
            },
        }
    }

    /// Whether a narrowing (a window, keep, partition or chained match) left
    /// the view only part of its match's run.
    pub(crate) fn is_narrowed(&self) -> bool {
        self.narrowed.is_some()
    }

    /// This plan over `span`, what a narrowing left of the view's rows.
    pub(crate) fn with_span(&self, span: ServedSpan) -> Self {
        Self {
            narrowed: Some(span),
            ..self.clone()
        }
    }

    /// The base row ids of the child rows `runs` (ascending runs of the run),
    /// read on first need off those rows of the child's rid column: what a
    /// narrowing of a range or of runs holds, counted without them. A copy
    /// child's rids follow its own sort order, which nothing ties to base
    /// row order: they are not taken to ascend.
    pub(crate) fn runs_ids(&self, file: &Arc<NativeStoreFile>, runs: &[Range<u64>]) -> LazyRowIds {
        match runs {
            [run] => LazyRowIds::from_located_run(
                Arc::clone(file),
                self.child.clone(),
                run.clone(),
                false,
            ),
            _ => LazyRowIds::from_located_runs(Arc::clone(file), self.child.clone(), runs, false),
        }
    }

    /// The child's `columns` at the child rows `rows` (not none), in their
    /// order: point by point through the child's cached chunk probes, kept
    /// rows at their positions and runs as runs (a long one whole, short
    /// ones at their rows), or, where a probe declines (a string column), by
    /// a scan of those rows (Vortex's row-indices selection), which reads
    /// only the child's chunks that hold them.
    pub(crate) async fn columns_at(
        &self,
        file: &NativeStoreFile,
        columns: &[&'static str],
        rows: &PointRead,
    ) -> Result<ArrayRef> {
        if let Some(read) =
            component_point_rows(file, self.child.name, columns, read_rows(rows)).await?
        {
            rows.observe_runs();
            return Ok(read);
        }
        // The scan is bounded to the positions' span as well as selected at
        // them: without a row range, Vortex plans the splits of dense
        // positions over the whole child, every chunk of every column read.
        let positions = rows.positions();
        let span = match (positions.first(), positions.last()) {
            (Some(&first), Some(&last)) => first..last + 1,
            _ => 0..0,
        };
        observe!(ServedPositionsScanned(span.clone()));
        let positions = vortex_scan::strict_sorted_buffer::StrictSortedBuffer::try_new(positions)?;
        read_all_rows(
            self.child
                .scan(columns)?
                .with_row_range(span)
                .with_row_indices(positions),
        )
        .await
    }

    /// The child's rows `rows` (not none), in their order: the quad's
    /// columns under the primary names ([`PRIMARY_COLUMNS`]), not the row
    /// id ([`columns_at`](Self::columns_at)).
    pub(crate) async fn rows_at(
        &self,
        file: &NativeStoreFile,
        rows: &PointRead,
    ) -> Result<ArrayRef> {
        self.columns_at(file, &PRIMARY_COLUMNS, rows).await
    }

    /// The child's `columns` at the rows `read` takes (not none), in the
    /// child's order: point by point ([`columns_at`](Self::columns_at)),
    /// else a scan of its range projecting them.
    async fn read_columns(
        &self,
        file: &NativeStoreFile,
        read: RowsRead,
        columns: &[&'static str],
    ) -> Result<ArrayRef> {
        match read {
            RowsRead::Points(rows) => self.columns_at(file, columns, &rows).await,
            RowsRead::VortexRange(range) => {
                read_all_rows(self.child.scan(columns)?.with_row_range(range)).await
            }
        }
    }

    /// The view's rows (`span`) in the child's order, each beside its base
    /// row id, and the child's `columns` at them: kept rows carry their ids,
    /// the columns read at their positions ([`columns_at`](Self::columns_at));
    /// a range's or runs' rows have their rid column read beside the columns,
    /// as the span reads them ([`ServedSpan::read`]).
    async fn span_columns(
        &self,
        file: &NativeStoreFile,
        span: &ServedSpan,
        columns: &[&'static str],
    ) -> Result<(ServedRows, ArrayRef)> {
        let runs = match span.rows() {
            SpanRows::Listed(kept) => {
                let rows = PointRead::At(kept.positions.clone());
                let read = self.columns_at(file, columns, &rows).await?;
                return Ok((kept.clone(), read));
            }
            SpanRows::Runs(runs) => runs,
        };
        let with_rids = [columns, &[COL_RID]].concat();
        let read = self
            .read_columns(file, span.read(0..span.len()), &with_rids)
            .await?;
        let rids = extract_codes(read.clone(), &[COL_RID])?.remove(0);
        observe!(RidsRead(rids.len()));
        let rows = ServedRows {
            positions: positions_of(runs),
            rids: base_rows(rids),
        };
        // The read covers the span's rows, which are its runs'.
        debug_assert_eq!(rows.positions.len(), rows.rids.len());
        Ok((rows, read))
    }

    /// The view's rows in the child's order, each with its base row id: the
    /// kept rows, or a range's or runs' (their rid column read), an
    /// unlocated run located first ([`located_span`](Self::located_span)).
    pub(crate) async fn served_rows(&self, file: &NativeStoreFile) -> Result<ServedRows> {
        let span = self.located_span().await?;
        match span.rows() {
            SpanRows::Listed(kept) => Ok(kept.clone()),
            SpanRows::Runs(_) => Ok(self.span_columns(file, &span, &[]).await?.0),
        }
    }

    /// The view's rows where `holds` holds, in the child's order: what a
    /// pattern chained on the view keeps. `holds` tests the child's `columns`
    /// over every row the view covers, read once
    /// ([`span_columns`](Self::span_columns)). An unlocated run is located
    /// first ([`located_span`](Self::located_span)).
    pub(crate) async fn rows_where(
        &self,
        file: &NativeStoreFile,
        columns: &[&'static str],
        holds: impl FnOnce(&ArrayRef) -> Result<Mask>,
    ) -> Result<ServedRows> {
        let span = self.located_span().await?;
        self.rows_where_in(file, &span, columns, holds).await
    }

    /// The rows of `span` (rows of the view's run) where `holds` holds of
    /// the child's `columns` there, in the child's order: the columns read
    /// once at those rows, beside their rids
    /// ([`span_columns`](Self::span_columns)).
    async fn rows_where_in(
        &self,
        file: &NativeStoreFile,
        span: &ServedSpan,
        columns: &[&'static str],
        holds: impl FnOnce(&ArrayRef) -> Result<Mask>,
    ) -> Result<ServedRows> {
        let (rows, read) = self.span_columns(file, span, columns).await?;
        let holding = holds(&read)?;
        let tested = rows.positions_and_rids().zip(0..);
        Ok(ServedRows::collect(tested, rows.len(), |(row, i)| {
            holding.value(i).then_some(row)
        }))
    }

    /// The plan's projection, the quad's columns under the primary names
    /// ([`PRIMARY_COLUMNS`]), not the row id: a view's quads need none, and
    /// its ids are read where it needs them (a keep, a partition, a chained
    /// match). Bound through the handle's memo on first use and shared
    /// across clones thereafter.
    fn projection(&self) -> Result<BoundExpression> {
        get_or_try_init(&self.cells.projection, || {
            self.child.bind(&select(PRIMARY_COLUMNS, root()))
        })
    }

    /// The term equalities a row of the run's bound must hold to be in the
    /// run: within a [`RunBound`], whose rows hold the keys, its residual
    /// terms; else every one.
    fn tested(&self) -> &[(&'static str, Scalar)] {
        let keys = self.bound.as_ref().map_or(0, |bound| bound.keys);
        &self.constraints[keys..]
    }

    /// The plan's filter, the conjunction of the equalities its run's rows
    /// are tested on ([`tested`](Self::tested)), bound as
    /// [`projection`](Self::projection) is. A serve plan always carries at
    /// least one constraint (the resolved lead component), and a bound at
    /// least one residual term, so the conjunction is never empty.
    fn filter(&self) -> Result<BoundExpression> {
        get_or_try_init(&self.cells.filter, || {
            let filter = eq_conjunction(self.tested().iter().cloned())
                .expect("a serve plan tests at least one column");
            self.child.bind(&filter)
        })
    }

    pub(crate) fn component(&self) -> &'static str {
        self.child.name
    }

    /// The order the view's reads follow, the child's
    /// ([`ServeDecode::order`]).
    pub(crate) fn read_order(&self) -> SortOrder {
        self.decode.order
    }

    /// How the plan reads the view's rows, decided once from what it covers
    /// ([`RowsRead`]): the kept rows, or a located range a point read takes,
    /// point by point; a wider located range by row range, split across the
    /// workers (`run_split_rows`); an unlocated run under the plan's filter.
    /// A scan's plan is bound before the read starts, so a bind failure fails
    /// this call rather than the read; rows read point by point bind nothing
    /// of the plan's.
    ///
    /// The range is split by row count, about two splits per worker
    /// (`run_split_rows`): the child's natural splits are its leaf chunks,
    /// which cluster a run into one split however wide it is, where row
    /// splits spread the run's reads over the workers. A stream of the
    /// view's quads (`quads()`, through Vortex's own scan stream) spawns its
    /// splits where a runtime runs, and decodes inside each split's task
    /// under every layout but a file-backed dictionary's: there the chunks
    /// leave their tasks as codes and decode two at a time ahead of the
    /// consumer (`scan_chunks`). A code read drives the splits as
    /// `ScanDriver::for_splits` says: spawned onto the runtime from two
    /// splits up, so a wide run's reads spread over the workers, and inline
    /// for one. No filter rides along a located run: its range is exactly
    /// the constrained rows (the same fact `size` and the point reads rely
    /// on).
    pub(crate) fn read(&self) -> Result<PlanRead> {
        let Some(span) = self.span() else {
            return Ok(PlanRead::Scan(self.filtered_scan()?));
        };
        Ok(match span.read(0..span.len()) {
            RowsRead::Points(rows) => PlanRead::Points(rows),
            RowsRead::VortexRange(range) => {
                let projection = self.projection()?;
                let workers = crate::io::read::available_parallelism() as u64;
                let split_rows = run_split_rows(&range, workers);
                let scan = self
                    .child_scan()
                    .with_projection(projection)
                    .with_row_range(range)
                    .with_split_by(SplitBy::RowCount(split_rows));
                PlanRead::Scan(scan)
            }
        })
    }

    /// A scan over the serving index child, to which the plan's projection
    /// and filter apply.
    fn child_scan(&self) -> ScanBuilder<ArrayRef> {
        ScanBuilder::new(VORTEX_SESSION.clone(), self.child.reader.clone())
    }

    /// [`Self::child_scan`] with the plan's projection and pushed-down
    /// filter (bound on first use) applied over the run's bound
    /// ([`run_bound`](Self::run_bound)): an unlocated run's scan, which
    /// within a [`RunBound`] filters on its residual terms alone.
    fn filtered_scan(&self) -> Result<ScanBuilder<ArrayRef>> {
        Ok(self
            .child_scan()
            .with_projection(self.projection()?)
            .with_filter(self.filter()?)
            .with_row_range(self.run_bound()))
    }

    /// The served rows' four [`TermCode`] columns, read off the index child's
    /// own columns: the file counterpart of
    /// [`InMemoryServePlan::code_columns`], read as the plan reads its rows
    /// ([`read`](Self::read)): rows taken point by point straight into code
    /// buffers ([`point_codes`](Self::point_codes)), else their chunk, or
    /// the plan's scan read whole. Rows come back in the index's order, as
    /// the served streams read them.
    ///
    /// Under a Dictionary decode layout only ([`ServeDecode::decodes_codes`]):
    /// the string layouts' copies hold terms, not codes.
    ///
    /// [`InMemoryServePlan::code_columns`]: super::InMemoryServePlan::code_columns
    pub(crate) async fn code_columns(
        &self,
        file: &NativeStoreFile,
    ) -> Result<[Buffer<TermCode>; 4]> {
        match self.read()? {
            PlanRead::Points(rows) => self.codes_at(file, &rows).await,
            PlanRead::Scan(scan) => self.decode.chunk_code_columns(&read_all_rows(scan).await?),
        }
    }

    /// The four code columns of the child rows `rows` (rows of the view's
    /// run, not none), in their order: point by point straight into code
    /// buffers ([`point_codes`](Self::point_codes)), else off the rows'
    /// chunk.
    pub(crate) async fn codes_at(
        &self,
        file: &NativeStoreFile,
        rows: &PointRead,
    ) -> Result<[Buffer<TermCode>; 4]> {
        if let Some(codes) = self.point_codes(file, rows).await? {
            return Ok(codes);
        }
        self.decode
            .chunk_code_columns(&self.rows_at(file, rows).await?)
    }

    /// The four code columns of the child rows `rows` (rows of the view's
    /// run), in their order, read point by point through the child's chunk
    /// probes straight into code buffers, kept rows at their positions and
    /// runs by their lengths
    /// ([`ColumnChunks::values_in`](vortex_rdf_encoded_search::ColumnChunks::values_in)),
    /// with no chunk built: a column the plan's terms pin filled with its
    /// code, not read. `None` declines (a column or chunk without a probe):
    /// the caller reads the rows' chunk.
    async fn point_codes(
        &self,
        file: &NativeStoreFile,
        rows: &PointRead,
    ) -> Result<Option<[Buffer<TermCode>; 4]>> {
        // Each quad column's code where the plan's terms pin it: every row
        // of the run holds it.
        let pinned = QuadColumn::ALL.map(|column| self.keys.pinned(column));
        let read: Vec<&'static str> = QuadColumn::ALL
            .into_iter()
            .filter(|column| pinned[column.index()].is_none())
            .map(QuadColumn::name)
            .collect();
        // The rows as the reads take them, counted by their plan.
        let planned = read_rows(rows);
        let len = planned.len();
        let Some(values) = component_point_values(file, self.child.name, &read, planned).await?
        else {
            return Ok(None);
        };
        if !read.is_empty() {
            rows.observe_runs();
        }
        observe!(ServedCodesRead(read));
        observe!(PointCodesRead(len));
        let mut values = values.into_iter();
        Ok(Some(std::array::from_fn(|k| match pinned[k] {
            Some(code) => Buffer::from(vec![code; len]),
            None => Buffer::from(values.next().expect("every unpinned column was read")),
        })))
    }
}

/// The child rows `rows` as the file's point reads take them
/// ([`ReadRows`]): kept rows at their positions, runs planned by their
/// lengths once for every column read at them ([`RunReads`]).
fn read_rows(rows: &PointRead) -> ReadRows<'_> {
    let planned = |runs: &[Range<u64>]| {
        ReadRows::Runs(RunReads::new(
            runs.iter().map(|run| run.start as usize..run.end as usize),
        ))
    };
    match rows {
        PointRead::At(positions) => ReadRows::At(Cow::Borrowed(positions.as_slice())),
        PointRead::Run(run) => planned(std::slice::from_ref(run)),
        PointRead::Runs(runs) => planned(runs),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_split_rows_floor_and_arithmetic() {
        // Small runs never split below the per-split floor, nor does a wide
        // one shared by many workers.
        for (range, workers) in [(0..100, 4), (5..5, 4), (10_000..20_000, 22)] {
            assert_eq!(
                run_split_rows(&range, workers),
                SERVE_SPLIT_MIN_ROWS as usize,
                "{range:?} over {workers}"
            );
        }

        // A wide run hands every worker a couple of splits: its width, not
        // where it sits, over twice the workers.
        for (range, workers, split) in [
            (10_000..20_000, 4, 1_250),
            (0..1 << 20, 8, 65_536),
            (1 << 20..1 << 21, 8, 65_536),
            (0..1 << 20, 22, 23_832),
        ] {
            assert_eq!(
                run_split_rows(&range, workers),
                split,
                "{range:?} over {workers}"
            );
        }
    }
}
