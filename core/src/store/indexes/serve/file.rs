//! [`FileServePlan`]: a resolved file view's quads read out of the serving
//! index child's own columns, its located run through the child's chunk
//! probes (its codes at any width, its rows when few) or by row range, else
//! under the pushed-down term-equality filter.

use std::borrow::Cow;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use vortex_array::ArrayRef;
use vortex_array::scalar::Scalar;
use vortex_buffer::Buffer;
use vortex_expr::BoundExpression;
use vortex_mask::Mask;
use vortex_rdf_encoded_search::RunReads;

use super::{
    PointRead, RowsRead, ServeDecode, ServedKeys, ServedRows, ServedSpan, SpanRows, all_four,
    positions_of,
};
use crate::error::Result;
use crate::observe::observe;
use crate::store::SortOrder;
use crate::store::indexes::{COL_RID, LazyRowIds, base_rows};
use crate::store::persist::native_file::{ChildReader, NativeStoreFile};
use crate::store::read::chunks::extract_codes;
use crate::store::scan::file_reads::{
    ReadRows, component_point_rows, component_point_values, component_run_codes,
};
use crate::store::scan::file_scans::RowScan;
use crate::store::schema::{PRIMARY_COLUMNS, QuadColumn, TermCode};

mod keep;
mod run;
mod scan;

use run::RunBound;
pub(crate) use scan::PlanRead;

/// An index's serving plan for a file-backed view: the matched rows are those
/// where every `(column, value)` term equality holds, a contiguous run of
/// the index child that its sort order clusters, read there when the
/// resolution located it, else by a scan pushing the equalities down as a
/// zone-prunable filter, instead of scattering row-id reads across the
/// primary columns.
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
    /// by chunk probes: exactly the constrained rows, letting their codes and
    /// a small run's rows be read through the probes and a wide run's rows
    /// be scanned by range ([`Self::read`]) instead of filtered. `None` when
    /// unlocated, or when a constraint the location did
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

impl FileServePlan {
    /// A plan serving a file's index columns, decoded through `decode`, the
    /// rows where every `constraints` equality holds: its `searched` leading
    /// keys, whose run of child rows the resolution `located` unless it
    /// declined, then its residual terms. A located run no residual term
    /// filters is exactly the plan's rows, read through the child's probes
    /// ([`Self::code_columns`]) or as [`Self::read`] has it; any other run
    /// is unlocated, read by a pushed-down scan filtered to the equalities,
    /// over the keys' run when located ([`RunBound`]).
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

    /// [`run_rows`](Self::run_rows), or, where the location declined, the
    /// child's every row.
    pub(crate) fn run_rows_at_most(&self) -> usize {
        self.run_rows()
            .unwrap_or(self.child.reader.row_count() as usize)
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
    /// a scan of those rows ([`scanned_columns`](Self::scanned_columns)).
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
        self.scanned_columns(columns, rows).await
    }

    /// The child's `columns` at the child rows `rows` (not none), in their
    /// order, by a scan of those rows, no probe asked: one run by its row
    /// range and any others selected (Vortex's row indices), which reads only
    /// the child's chunks that hold them.
    async fn scanned_columns(
        &self,
        columns: &[&'static str],
        rows: &PointRead,
    ) -> Result<ArrayRef> {
        let scan = self.child.scan(columns)?;
        // One run, which may be a wide one, needs no list of its positions.
        if let Some([run]) = rows.runs() {
            observe!(ServedPositionsScanned(run.clone()));
            return RowScan::plain(scan.with_row_range(run.clone()))
                .read_all()
                .await;
        }
        // The scan is bounded to the positions' span as well as selected at
        // them: without a row range, Vortex plans the splits of dense
        // positions over the whole child, every chunk of every column read.
        let positions = rows.positions();
        observe!(ServedPositionsListed(positions.len()));
        let span = match (positions.first(), positions.last()) {
            (Some(&first), Some(&last)) => first..last + 1,
            _ => 0..0,
        };
        observe!(ServedPositionsScanned(span.clone()));
        let positions = vortex_scan::strict_sorted_buffer::StrictSortedBuffer::try_new(positions)?;
        RowScan::plain(scan.with_row_range(span).with_row_indices(positions))
            .read_all()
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
                let scan = self.child.scan(columns)?.with_row_range(range);
                RowScan::plain(scan).read_all().await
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
        Ok((rows_beside(positions_of(runs), rids), read))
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

    /// The term equalities a row of the run's bound must hold to be in the
    /// run: within a [`RunBound`], whose rows hold the keys, its residual
    /// terms; else every one.
    fn tested(&self) -> &[(&'static str, Scalar)] {
        let keys = self.bound.as_ref().map_or(0, |bound| bound.keys);
        &self.constraints[keys..]
    }

    pub(crate) fn component(&self) -> &'static str {
        self.child.name
    }

    /// The order the view's reads follow, the child's
    /// ([`ServeDecode::order`]).
    pub(crate) fn read_order(&self) -> SortOrder {
        self.decode.order
    }

    /// The served rows' four [`TermCode`] columns, read off the index child's
    /// own columns: the file counterpart of
    /// [`InMemoryServePlan::code_columns`]. Rows known without reading
    /// ([`span`](Self::span)) are read however many they are as
    /// [`codes_at`](Self::codes_at) reads them, where the scan
    /// [`read`](Self::read) plans for the quads of a wide run would decode
    /// every column of it; an unlocated run's by the plan's scan under its
    /// filter. Rows come back in the index's order, as the served streams
    /// read them.
    ///
    /// Under a Dictionary decode layout only ([`ServeDecode::decodes_codes`]):
    /// the string layouts' copies hold terms, not codes.
    ///
    /// [`InMemoryServePlan::code_columns`]: super::InMemoryServePlan::code_columns
    pub(crate) async fn code_columns(
        &self,
        file: &NativeStoreFile,
    ) -> Result<[Buffer<TermCode>; 4]> {
        match self.span() {
            Some(span) => {
                let rows = span.points();
                let codes = self.codes_at(file, &rows, &QuadColumn::ALL).await?;
                Ok(all_four(codes))
            }
            None => {
                let rows = self.filtered_scan()?.read_all().await?;
                self.decode.chunk_code_columns(&rows)
            }
        }
    }

    /// The code columns `columns` of the child rows `rows` (rows of the
    /// view's run, not none), in their order: through the child's chunk
    /// probes straight into code buffers
    /// ([`point_codes`](Self::point_codes)), else off the rows' chunk.
    pub(crate) async fn codes_at(
        &self,
        file: &NativeStoreFile,
        rows: &PointRead,
        columns: &[QuadColumn],
    ) -> Result<Vec<Buffer<TermCode>>> {
        if let Some(codes) = self.point_codes(file, rows, columns).await? {
            return Ok(codes);
        }
        (self.decode).chunk_codes(&self.rows_at(file, rows).await?, columns)
    }

    /// The code columns `columns` of the child rows `rows` (rows of the
    /// view's run), in their order, read through the child's chunk probes
    /// ([`probed_codes`](Self::probed_codes)). Only the columns the plan's
    /// terms do not pin are read, and the pinned ones filled with their codes
    /// ([`ServedKeys::fill_pinned`]). `None` where the probes decline: the
    /// caller reads the rows' chunk.
    async fn point_codes(
        &self,
        file: &NativeStoreFile,
        rows: &PointRead,
        columns: &[QuadColumn],
    ) -> Result<Option<Vec<Buffer<TermCode>>>> {
        let read: Vec<&'static str> = (self.keys.unpinned(columns).into_iter())
            .map(QuadColumn::name)
            .collect();
        let Some(codes) = self.probed_codes(file, &read, rows).await? else {
            return Ok(None);
        };
        let len = rows.len();
        observe!(PointCodesRead(len));
        Ok(Some(self.keys.fill_pinned(columns, codes, len)))
    }

    /// The codes of the child's `columns` at the child rows `rows`, one
    /// buffer a column in that order, read through its chunk probes with no
    /// chunk built: one run whole, whatever its length
    /// ([`component_run_codes`]), several by their lengths
    /// ([`ColumnChunks::values_in`](vortex_rdf_encoded_search::ColumnChunks::values_in)),
    /// and kept rows at their positions. `None` declines (a column without
    /// probes, or a chunk without one under several runs or kept rows).
    async fn probed_codes(
        &self,
        file: &NativeStoreFile,
        columns: &[&'static str],
        rows: &PointRead,
    ) -> Result<Option<Vec<Buffer<TermCode>>>> {
        let component = self.child.name;
        let codes = match rows.runs() {
            Some([run]) => component_run_codes(file, component, columns, run.clone()).await?,
            _ => (component_point_values(file, component, columns, read_rows(rows)).await?)
                .map(|values| values.into_iter().map(Buffer::from).collect()),
        };
        if codes.is_some() {
            observe!(ServedCodesRead(columns.to_vec()));
            if !columns.is_empty() {
                rows.observe_runs();
            }
        }
        Ok(codes)
    }
}

/// The child rows `positions` beside their base row ids: `rids`, the child's
/// rid column read at them.
fn rows_beside(positions: Buffer<u64>, rids: Buffer<u64>) -> ServedRows {
    observe!(RidsRead(rids.len()));
    debug_assert_eq!(positions.len(), rids.len(), "an id a row");
    ServedRows {
        positions,
        rids: base_rows(rids),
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
