//! [`FileServePlan`]: a resolved file view's quads read out of the serving
//! index child's own columns, its located run by row range (or point by
//! point when small), else under the pushed-down term-equality filter.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use vortex_array::ArrayRef;
use vortex_array::dtype::Nullability;
use vortex_array::scalar::Scalar;
use vortex_buffer::Buffer;
use vortex_expr::{BoundExpression, col, pack, root};
use vortex_functions::expr::select;
use vortex_layout::layouts::row_idx::row_idx;
use vortex_layout::scan::scan_builder::ScanBuilder;
use vortex_layout::scan::split_by::SplitBy;
use vortex_mask::{AllOr, Mask};

use super::{RowsRead, ServeDecode, ServedKeys, ServedRows, ServedSpan, SpanRows};
use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::SortOrder;
use crate::store::array::bool_array_to_mask;
use crate::store::indexes::{COL_RID, LazyRowIds, base_row, get_or_try_init};
use crate::store::persist::native_file::{ChildReader, NativeStoreFile};
use crate::store::read::chunks::extract_codes;
use crate::store::scan::file_exprs::eq_conjunction;
use crate::store::scan::file_reads::{component_point_rows, component_point_values};
use crate::store::scan::file_scans::read_all_rows;
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces};
use crate::store::scan::residual::mask_for;
use crate::store::schema::{PRIMARY_COLUMNS, QuadColumn, RowId, TermCode};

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
    /// Point by point at these child rows: the kept rows, or a located range
    /// a point read takes ([`RowsRead`]).
    Points(Buffer<u64>),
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

/// The child rows an unlocated run lies in: the run of the plan's keys,
/// located by them, when a residual term (never a searched key) filters it.
/// Every row of it holds the keys, so a row of it is in the run when it
/// holds the residual terms.
#[derive(Clone)]
struct RunBound {
    /// The keys' run of child rows.
    rows: Range<u64>,
    /// How many of the plan's constraints lead as its keys: those after are
    /// its residual terms.
    keys: usize,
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

/// The span of a run's rows at the child rows `positions` (ascending), each
/// beside its rid: the range they cover when contiguous in the child, else
/// the rows kept, each beside its base row id, built in one pass.
fn run_span(positions: &[u64], rids: &[u64]) -> ServedSpan {
    match (positions.first(), positions.last()) {
        (Some(&first), Some(&last)) if last - first + 1 == positions.len() as u64 => {
            ServedSpan::Range(first..last + 1)
        }
        _ => {
            let rows = positions
                .iter()
                .copied()
                .zip(rids.iter().map(|&rid| base_row(rid)));
            ServedSpan::Kept(Arc::new(ServedRows::collect(rows, positions.len(), Some)))
        }
    }
}

/// A keep pass over a file plan's rows that stops once `reach` are kept
/// ([`kept_rows_reaching`](FileServePlan::kept_rows_reaching)): the rows
/// it kept so far, in the child's order, and how many it tested.
struct ReachingRows<A> {
    /// Whether a code is admitted: the column's index among the keeps', the
    /// code.
    admits: A,
    /// How many kept rows the pass stops at.
    reach: usize,
    /// A piece's rows kept, as indices among its rows, in order.
    kept: Vec<usize>,
    /// The kept rows' positions in the child, in order.
    positions: Vec<u64>,
    /// The kept rows' base row ids.
    rids: Vec<RowId>,
    /// How many rows were tested.
    tested: usize,
}

impl<A: Fn(usize, TermCode) -> bool> ReachingRows<A> {
    /// A pass keeping the rows whose codes are admitted, which stops once
    /// `reach` are kept.
    fn new(admits: A, reach: usize) -> Self {
        Self {
            admits,
            reach,
            kept: Vec::new(),
            positions: Vec::new(),
            rids: Vec::new(),
            tested: 0,
        }
    }

    /// Tests a piece of `len` rows, keeping those whose code in every one
    /// of `codes` (the keeps' columns read at the rows, in the keeps' order)
    /// is admitted, each beside its position and base row id (`row` of its
    /// index among the piece's rows). The first column is tested at every
    /// row in one loop, each later one at the rows still kept.
    fn take(
        &mut self,
        len: usize,
        codes: &[Buffer<TermCode>],
        row: impl Fn(usize) -> (u64, RowId),
    ) {
        self.tested += len;
        self.kept.clear();
        match codes.split_first() {
            None => self.kept.extend(0..len),
            Some((first, rest)) => {
                for (k, &code) in first.iter().enumerate() {
                    if (self.admits)(0, code) {
                        self.kept.push(k);
                    }
                }
                for (i, column) in rest.iter().enumerate() {
                    self.kept.retain(|&k| (self.admits)(i + 1, column[k]));
                }
            }
        }
        for &k in &self.kept {
            let (position, rid) = row(k);
            self.positions.push(position);
            self.rids.push(rid);
        }
    }

    /// Whether `reach` rows are kept.
    fn reached(&self) -> bool {
        self.positions.len() >= self.reach
    }

    /// The first `reach` rows kept, beside how many rows were tested.
    fn kept(mut self) -> (ServedRows, usize) {
        self.positions.truncate(self.reach);
        self.rids.truncate(self.reach);
        let rows = ServedRows {
            positions: Buffer::from(self.positions),
            rids: Buffer::from(self.rids),
        };
        (rows, self.tested)
    }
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

    /// The child rows an unlocated run lies in: its [`bound`](Self::bound)'s,
    /// else the whole child.
    fn run_bound(&self) -> Range<u64> {
        match &self.bound {
            Some(bound) => bound.rows.clone(),
            None => 0..self.child.reader.row_count(),
        }
    }

    /// The rows of an unlocated run among the child rows `rows` (of its
    /// bound), in the child's order, which is the index's: each row's child
    /// position beside its rid. Within a [`RunBound`], whose rows hold the
    /// keys, those rows' residual columns and rids are read by row range and
    /// the residual terms compared in them ([`mask_for`]), no filter pushed
    /// down: a filter's zone maps cost more to consult than a piece of the
    /// run costs to read. Without one, one scan of those rows under the
    /// plan's filter, its zones pruned by every term, projecting each row's
    /// child position (vortex's `#row_idx`) beside its rid.
    async fn run_rows_in(&self, rows: Range<u64>) -> Result<(Buffer<u64>, Buffer<u64>)> {
        if self.bound.is_some() {
            return self.residual_rows_in(self.tested(), rows).await;
        }
        let filter = self.filter()?;
        let projection = self.child.bind(&pack(
            [("position", row_idx()), ("rid", col(COL_RID))],
            Nullability::NonNullable,
        ))?;
        let rows = read_all_rows(
            self.child_scan()
                .with_projection(projection)
                .with_filter(filter)
                .with_row_range(rows),
        )
        .await?;
        let mut columns = extract_codes(rows, &["position", "rid"])?;
        let rids = columns.remove(1);
        Ok((columns.remove(0), rids))
    }

    /// The child rows among `rows` holding every `residual` equality, each
    /// beside its rid: the residual columns and the rid column read over
    /// `rows` by row range, the equalities compared in them
    /// ([`residual_read`](Self::residual_read)), and the rids of the rows
    /// holding them taken off the read.
    async fn residual_rows_in(
        &self,
        residual: &[(&'static str, Scalar)],
        rows: Range<u64>,
    ) -> Result<(Buffer<u64>, Buffer<u64>)> {
        let (read, holds) = self
            .residual_read(residual, &[COL_RID], rows.clone())
            .await?;
        let positions = match holds.indices() {
            AllOr::All => rows.collect(),
            AllOr::None => Buffer::empty(),
            AllOr::Some(at) => at.iter().map(|&at| rows.start + at as u64).collect(),
        };
        let rids = extract_codes(read.filter(holds)?, &[COL_RID])?.remove(0);
        Ok((positions, rids))
    }

    /// The child's `residual` columns, then its `also` columns, over the
    /// child rows `rows`, read by row range, beside which of those rows hold
    /// every `residual` equality, compared in the read ([`mask_for`]).
    async fn residual_read(
        &self,
        residual: &[(&'static str, Scalar)],
        also: &[&'static str],
        rows: Range<u64>,
    ) -> Result<(ArrayRef, Mask)> {
        let columns: Vec<&'static str> = residual
            .iter()
            .map(|&(column, _)| column)
            .chain(also.iter().copied())
            .collect();
        let read = read_all_rows(self.child.scan(&columns)?.with_row_range(rows)).await?;
        let holds = bool_array_to_mask(mask_for(&read, residual)?)?;
        Ok((read, holds))
    }

    /// The first `limit` rows of an unlocated run: its rows read as
    /// [`located_span`](Self::located_span) reads them, but in growing pieces
    /// of its bound ([`growing_pieces`]), stopping at the piece that brings
    /// them to `limit`, so a window of a wide run's first rows reads about
    /// as many of its rows as it holds. Pieces that reach the bound's end
    /// have located the run: it is kept as `located_span` keeps it. `None`
    /// when the window holds no row; a limit of none reads nothing.
    async fn first_rows(&self, limit: usize) -> Result<Option<ServedSpan>> {
        if limit == 0 {
            return Ok(None);
        }
        let bound = self.run_bound();
        let (mut positions, mut rids) = (Vec::new(), Vec::new());
        for (_, piece) in growing_pieces([bound.clone()], FIRST_PIECE_ROWS as u64) {
            observe!(ServedRunPiece(piece.clone()));
            let (found, found_rids) = self.run_rows_in(piece.clone()).await?;
            positions.extend_from_slice(&found);
            rids.extend_from_slice(&found_rids);
            if piece.end == bound.end {
                observe!(ServedRunLocated);
                let span = self
                    .cells
                    .located
                    .get_or_init(|| run_span(&positions, &rids));
                return Ok(span.window(0, limit));
            }
            if positions.len() >= limit {
                return Ok(Some(run_span(&positions[..limit], &rids[..limit])));
            }
        }
        Ok(None)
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

    /// What a narrowing cuts: [`span`](Self::span), or an unlocated run
    /// located on the first call and kept for every clone of the plan. The
    /// run's rows are read once by row index, over its bound
    /// ([`run_rows_in`](Self::run_rows_in)); they are the range they span
    /// when contiguous in the child (a run no residual term filters, such as
    /// a string layout's), else kept rows ([`run_span`]).
    pub(crate) async fn located_span(&self) -> Result<ServedSpan> {
        if let Some(span) = self.span().or_else(|| self.cells.located.get().cloned()) {
            return Ok(span);
        }
        observe!(ServedRunLocated);
        let (positions, rids) = self.run_rows_in(self.run_bound()).await?;
        Ok(self
            .cells
            .located
            .get_or_init(|| run_span(&positions, &rids))
            .clone())
    }

    /// How many rows the view holds, when the plan counts them: unread where
    /// they are known ([`known_count`](Self::known_count)), else, for an
    /// unlocated run within a [`RunBound`], inside the keys' run, in one
    /// read ([`rows_holding`](Self::rows_holding)), and the count kept for
    /// every count after. `None` for an unlocated run with no bound that no
    /// narrowing has located, which the general count answers.
    pub(crate) async fn count(&self) -> Result<Option<usize>> {
        if let Some(rows) = self.known_count() {
            return Ok(Some(rows));
        }
        let Some(bound) = &self.bound else {
            return Ok(None);
        };
        let rows = self.rows_holding(bound.rows.clone()).await?;
        Ok(Some(*self.cells.count.get_or_init(|| rows)))
    }

    /// `min(rows, limit)` exactly, when the plan counts the view: a count
    /// known unread, capped; else, for an unlocated run within a
    /// [`RunBound`], the growing pieces of the keys' run a window of its
    /// first rows reads ([`growing_pieces`]) counted in order
    /// ([`rows_holding`](Self::rows_holding)), stopping at the piece that
    /// brings the count to `limit`. Pieces that reach the bound's end have
    /// counted the run: the count is kept as [`count`](Self::count) keeps
    /// it. A limit of at least the bound's rows, which no piece meets before
    /// its end, is the run counted whole, as `count` counts it. `None` where
    /// `count` is.
    pub(crate) async fn count_capped(&self, limit: usize) -> Result<Option<usize>> {
        if limit == 0 {
            return Ok(Some(0));
        }
        if let Some(rows) = self.known_count() {
            return Ok(Some(rows.min(limit)));
        }
        let Some(bound) = &self.bound else {
            return Ok(None);
        };
        if bound.rows.end - bound.rows.start <= limit as u64 {
            return self.count().await;
        }
        let mut rows = 0;
        for (_, piece) in growing_pieces([bound.rows.clone()], FIRST_PIECE_ROWS as u64) {
            let end = piece.end;
            rows += self.rows_holding(piece).await?;
            if rows >= limit && end < bound.rows.end {
                return Ok(Some(limit));
            }
        }
        Ok(Some((*self.cells.count.get_or_init(|| rows)).min(limit)))
    }

    /// How many of the child rows `rows`, inside the plan's keys' run, hold
    /// its residual terms: their residual columns read by row range and
    /// compared ([`residual_read`](Self::residual_read)), no row id read.
    async fn rows_holding(&self, rows: Range<u64>) -> Result<usize> {
        observe!(ServedRunCounted(rows.clone()));
        let (_, holds) = self.residual_read(self.tested(), &[], rows).await?;
        Ok(holds.true_count())
    }

    /// The view's rows when known without reading: what a narrowing left of
    /// the run (whose plan shares its cells with the match's, so they never
    /// answer for it), the run the resolution located, an unlocated run's
    /// rows a narrowing located, or a count kept.
    fn known_count(&self) -> Option<usize> {
        if let Some(span) = &self.narrowed {
            return Some(span.len());
        }
        if let Some(run) = &self.run {
            return Some((run.end - run.start) as usize);
        }
        let located = self.cells.located.get().map(ServedSpan::len);
        located.or_else(|| self.cells.count.get().copied())
    }

    /// Rows `offset..offset + limit` of the view in the index's order, `None`
    /// when the window holds none. A window of an unlocated run's first rows
    /// reads only the pieces of the run that hold them
    /// ([`first_rows`](Self::first_rows)); any other is cut from the
    /// [`located_span`](Self::located_span), an unlocated run located once
    /// for every narrowing after, so paging by repeated windows reads the
    /// run once.
    pub(crate) async fn window_span(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<ServedSpan>> {
        if offset == 0 && self.span().is_none() && self.cells.located.get().is_none() {
            return self.first_rows(limit).await;
        }
        Ok(self.located_span().await?.window(offset, limit))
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
            _ => LazyRowIds::from_located_runs(Arc::clone(file), self.child.clone(), runs),
        }
    }

    /// The child's `columns` at the child rows `positions` (strictly
    /// ascending, not empty), in that order: point by point through the
    /// child's cached chunk probes, or, where a probe declines (a string
    /// column), by a scan of those rows (Vortex's row-indices selection),
    /// which reads only the child's chunks that hold them.
    pub(crate) async fn columns_at(
        &self,
        file: &NativeStoreFile,
        columns: &[&'static str],
        positions: &Buffer<u64>,
    ) -> Result<ArrayRef> {
        if let Some(rows) = component_point_rows(file, self.child.name, columns, positions).await? {
            return Ok(rows);
        }
        // The scan is bounded to the positions' span as well as selected at
        // them: without a row range, Vortex plans the splits of dense
        // positions over the whole child, every chunk of every column read.
        let span = match (positions.first(), positions.last()) {
            (Some(&first), Some(&last)) => first..last + 1,
            _ => 0..0,
        };
        observe!(ServedPositionsScanned(span.clone()));
        let positions =
            vortex_scan::strict_sorted_buffer::StrictSortedBuffer::try_new(positions.clone())?;
        read_all_rows(
            self.child
                .scan(columns)?
                .with_row_range(span)
                .with_row_indices(positions),
        )
        .await
    }

    /// The child's rows at `positions` (strictly ascending, not empty), in
    /// that order: the quad's columns under the primary names
    /// ([`PRIMARY_COLUMNS`]), not the row id
    /// ([`columns_at`](Self::columns_at)).
    pub(crate) async fn rows_at(
        &self,
        file: &NativeStoreFile,
        positions: &Buffer<u64>,
    ) -> Result<ArrayRef> {
        self.columns_at(file, &PRIMARY_COLUMNS, positions).await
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
            RowsRead::Listed(positions) => self.columns_at(file, columns, &positions).await,
            RowsRead::PointRange(range) => {
                let positions: Buffer<u64> = range.collect();
                self.columns_at(file, columns, &positions).await
            }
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
                let read = self.columns_at(file, columns, &kept.positions).await?;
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
        let rows = runs
            .iter()
            .flat_map(Range::clone)
            .zip(rids.iter().map(|&rid| base_row(rid)));
        Ok((ServedRows::collect(rows, rids.len(), Some), read))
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

    /// The view's rows whose `column` code `admits`, in the child's order:
    /// what a keep of the view keeps, the column read at the view's rows
    /// ([`span_columns`](Self::span_columns)). An unlocated run is located
    /// first ([`located_span`](Self::located_span)); the view covers a row.
    pub(crate) async fn kept_rows(
        &self,
        file: &NativeStoreFile,
        column: &'static str,
        admits: impl Fn(TermCode) -> bool,
    ) -> Result<ServedRows> {
        let span = self.located_span().await?;
        let (rows, read) = self.span_columns(file, &span, &[column]).await?;
        let codes = extract_codes(read, &[column])?.remove(0);
        let tested = rows.positions_and_rids().zip(codes.iter());
        Ok(ServedRows::collect(tested, rows.len(), |(row, &code)| {
            admits(code).then_some(row)
        }))
    }

    /// The first `reach` of the view's rows whose code in every one of
    /// `columns` is admitted (`admits` takes the column's index among them
    /// and the code), in the child's order, beside how many rows were
    /// tested: what a window or capped count of a view keeps wait on keeps.
    /// The rows of the view's span ([`located_span`](Self::located_span))
    /// are read in pieces that grow from a zone's rows ([`growing_pieces`]),
    /// their columns read as [`span_columns`](Self::span_columns) reads
    /// them, stopping at the piece that brings `reach`. An unlocated run's
    /// rows are found as the pass reaches them
    /// ([`unlocated_rows_reaching`](Self::unlocated_rows_reaching)).
    pub(crate) async fn kept_rows_reaching(
        &self,
        file: &NativeStoreFile,
        columns: &[&'static str],
        admits: impl Fn(usize, TermCode) -> bool,
        reach: usize,
    ) -> Result<(ServedRows, usize)> {
        if self.span().is_none() && self.cells.located.get().is_none() {
            return self
                .unlocated_rows_reaching(file, columns, admits, reach)
                .await;
        }
        let span = self.located_span().await?;
        let mut pass = ReachingRows::new(admits, reach);
        for (_, piece) in growing_pieces(
            std::iter::once(0..span.len() as u64),
            FIRST_PIECE_ROWS as u64,
        ) {
            let piece = span.slice(piece.start as usize..piece.end as usize);
            let (rows, read) = self.span_columns(file, &piece, columns).await?;
            let codes = extract_codes(read, columns)?;
            pass.take(rows.len(), &codes, |k| (rows.positions[k], rows.rids[k]));
            if pass.reached() {
                break;
            }
        }
        Ok(pass.kept())
    }

    /// [`kept_rows_reaching`](Self::kept_rows_reaching) of an unlocated
    /// run: its rows found as [`first_rows`](Self::first_rows) finds them,
    /// in growing pieces of its bound, each piece's rows tested as found
    /// (`columns` read at them, [`columns_at`](Self::columns_at)), stopping
    /// at the piece that brings `reach`. Pieces that reach the bound's end
    /// have located the run: it is kept as
    /// [`located_span`](Self::located_span) keeps it.
    async fn unlocated_rows_reaching(
        &self,
        file: &NativeStoreFile,
        columns: &[&'static str],
        admits: impl Fn(usize, TermCode) -> bool,
        reach: usize,
    ) -> Result<(ServedRows, usize)> {
        let bound = self.run_bound();
        let (mut run_positions, mut run_rids) = (Vec::new(), Vec::new());
        let mut pass = ReachingRows::new(admits, reach);
        for (_, piece) in growing_pieces([bound.clone()], FIRST_PIECE_ROWS as u64) {
            observe!(ServedRunPiece(piece.clone()));
            let (found, found_rids) = self.run_rows_in(piece.clone()).await?;
            if !found.is_empty() {
                let codes = extract_codes(self.columns_at(file, columns, &found).await?, columns)?;
                pass.take(found.len(), &codes, |k| (found[k], base_row(found_rids[k])));
            }
            run_positions.extend_from_slice(&found);
            run_rids.extend_from_slice(&found_rids);
            if piece.end == bound.end {
                observe!(ServedRunLocated);
                self.cells
                    .located
                    .get_or_init(|| run_span(&run_positions, &run_rids));
                break;
            }
            if pass.reached() {
                break;
            }
        }
        Ok(pass.kept())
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
        let (rows, read) = self.span_columns(file, &span, columns).await?;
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
    /// `ScanDriver::for_row_scan` says: inline on its calling task up to
    /// `MAX_INLINE_SPLITS`, spawned past that, as a wide run's are on 22 or
    /// more workers. No filter rides along a located run: its range is
    /// exactly the constrained rows (the same fact `size` and the point reads
    /// rely on).
    pub(crate) fn read(&self) -> Result<PlanRead> {
        let Some(span) = self.span() else {
            return Ok(PlanRead::Scan(self.filtered_scan()?));
        };
        Ok(match span.read(0..span.len()) {
            RowsRead::Listed(positions) => PlanRead::Points(positions),
            RowsRead::PointRange(range) => PlanRead::Points(range.collect()),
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
            PlanRead::Points(positions) => self.codes_at(file, &positions).await,
            PlanRead::Scan(scan) => self.decode.chunk_code_columns(&read_all_rows(scan).await?),
        }
    }

    /// The four code columns of the child rows `positions` (ascending, rows
    /// of the view's run, not empty), in that order: point by point straight
    /// into code buffers ([`point_codes`](Self::point_codes)), else off the
    /// rows' chunk.
    pub(crate) async fn codes_at(
        &self,
        file: &NativeStoreFile,
        positions: &Buffer<u64>,
    ) -> Result<[Buffer<TermCode>; 4]> {
        if let Some(codes) = self.point_codes(file, positions).await? {
            return Ok(codes);
        }
        self.decode
            .chunk_code_columns(&self.rows_at(file, positions).await?)
    }

    /// The four code columns of the child rows `positions` (ascending, rows
    /// of the view's run), in that order, read point by point through the
    /// child's chunk probes straight into code buffers, with no chunk built:
    /// a column the plan's terms pin filled with its code, not read. `None`
    /// declines (a column or chunk without a probe): the caller reads the
    /// rows' chunk.
    async fn point_codes(
        &self,
        file: &NativeStoreFile,
        positions: &[u64],
    ) -> Result<Option<[Buffer<TermCode>; 4]>> {
        // Each quad column's code where the plan's terms pin it: every row
        // of the run holds it.
        let pinned = QuadColumn::ALL.map(|column| self.keys.pinned(column));
        let read: Vec<&'static str> = QuadColumn::ALL
            .into_iter()
            .filter(|column| pinned[column.index()].is_none())
            .map(QuadColumn::name)
            .collect();
        let Some(values) = component_point_values(file, self.child.name, &read, positions).await?
        else {
            return Ok(None);
        };
        observe!(ServedCodesRead(read));
        let rows = positions.len();
        observe!(PointCodesRead(rows));
        let mut values = values.into_iter();
        Ok(Some(std::array::from_fn(|k| match pinned[k] {
            Some(code) => Buffer::from(vec![code; rows]),
            None => Buffer::from(values.next().expect("every unpinned column was read")),
        })))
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
