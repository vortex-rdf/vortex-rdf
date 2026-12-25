//! [`InMemoryServePlan`]: a resolved in-memory view's quads sliced out of
//! the answering index component's matched run, or read point by point
//! through the component's probes: kept rows, and the runs a keep's
//! searches found, whatever their count, as a file view reads them, and a
//! run when it is small.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::arrays::struct_::{StructArray, StructArrayExt};
use vortex_array::dtype::FieldNames;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::Buffer;
use vortex_mask::Mask;

use super::{
    PointRead, RowsRead, ServeDecode, ServedKeys, ServedRows, ServedSpan, SpanRows, positions_of,
};
use crate::error::Result;
use crate::observe::observe;
use crate::store::SortOrder;
use crate::store::array::{batch_ranges, into_struct_array};
use crate::store::indexes::lazy_ids::NarrowedRun;
use crate::store::indexes::{COL_RID, CheckedRun, ComponentRun, IndexComponent, LazyRowIds};
use crate::store::layouts::ChunkDecode;
use crate::store::probes::StructProbes;
use crate::store::schema::{PRIMARY_COLUMNS, QuadColumn, RowId, TermCode};
use crate::zone_stats::quad_zones::QuadZones;
use crate::zone_stats::zone_map::ColumnZones;
use vortex_rdf_encoded_search::{RunReads, SortedProbe};

mod keep;

/// An index's serving plan for an in-memory view: the matched rows are the
/// contiguous run `range` of the index component's own array, bounded by a
/// binary search over its sorted lead column, so `quads()` slices them from
/// the component (an `Arc` bump) or point-reads kept rows and a small run,
/// instead of gathering the primary columns at scattered row ids. Every read
/// of the view follows the component's order. `MemoryBase` carries only this
/// type; `FileServePlan` (in `file.rs`) is the file-backed half.
#[derive(Clone)]
pub(crate) struct InMemoryServePlan {
    decode: ServeDecode,
    /// The serving component's name (`index:posg`, `index:ospg`).
    component: &'static str,
    /// The index component's rows, in child schema.
    array: ArrayRef,
    /// The component's quad columns, `(s, p, o, g)` under the primary names
    /// ([`PRIMARY_COLUMNS`]), projected once per component and shared
    /// ([`IndexComponent::quads`]): what a slice or take of the view's rows
    /// reads ([`chunk`](Self::chunk)), leaving the row id out.
    quads: ArrayRef,
    /// The rows of the component the match resolved: the run.
    run: Range<u64>,
    /// The rows of the run the view covers ([`span`](Self::span)).
    span: PlanSpan,
    /// Whether a narrowing (a window, keep, partition or chained match) cut
    /// the view's rows ([`is_narrowed`](Self::is_narrowed)).
    narrowed: bool,
    /// The run's row ids, shared with the view's lazy ids, so they decode
    /// once for the plan's reads of the whole run and the ids alike; a part
    /// of the run reads its own rows' ids instead ([`ComponentRun::ids_at`]).
    ids: Arc<ComponentRun>,
    /// The component's shared probe cache, so kept rows and a small run
    /// read point by point at their global positions instead of a take or a
    /// slice (a slice's probe would be re-resolved per call).
    probes: Arc<StructProbes>,
    /// The component's sort keys beside the codes the match's keys pin.
    keys: ServedKeys,
    /// The zone maps of the component's code columns, which a keep's pass
    /// over the view's rows classes their zones by
    /// ([`column_zones`](Self::column_zones)).
    zones: Arc<QuadZones>,
}

/// The rows of its run an [`InMemoryServePlan`] covers.
#[derive(Clone)]
enum PlanSpan {
    /// The run, or what a narrowing left of it.
    Known(ServedSpan),
    /// The run's rows its graph check keeps, found on first need and kept by
    /// the check for every clone of the plan and the view's ids alike
    /// ([`CheckedRun::served_span`]); a window finds its own rows alone
    /// ([`CheckedRun::served_window`]).
    Checked(Arc<CheckedRun>),
}

impl InMemoryServePlan {
    /// A plan serving the contiguous `range` of the rows of the in-memory
    /// copy `component`, decoded through `decode`, sharing the component's
    /// rows, quad columns and probes; `ids` is the run's row ids, which the
    /// view's lazy ids share, and `terms` the term equalities its rows hold
    /// ([`ServedKeys::new`]). With `checked`, the run's graph check, which
    /// the view's lazy ids share, the plan serves the rows the check keeps.
    pub(in crate::store::indexes) fn new(
        decode: ServeDecode,
        component: &IndexComponent,
        range: Range<usize>,
        ids: Arc<ComponentRun>,
        terms: &[(&str, Scalar)],
        checked: Option<Arc<CheckedRun>>,
    ) -> Result<Self> {
        let run = range.start as u64..range.end as u64;
        let keys = ServedKeys::new(decode.keys, terms);
        let span = match checked {
            Some(checked) => PlanSpan::Checked(checked),
            None => PlanSpan::Known(ServedSpan::Range(run.clone())),
        };
        Ok(Self {
            decode,
            component: component.identity.name,
            array: component.rows()?.clone().into_array(),
            quads: component.quads()?,
            span,
            run,
            narrowed: false,
            ids,
            probes: component.probes_arc(),
            keys,
            zones: Arc::clone(component.zones()),
        })
    }

    /// The view's sort keys: what its terms pin, and what its rows are
    /// sorted by ([`ServedKeys`]).
    pub(crate) fn keys(&self) -> ServedKeys {
        self.keys
    }

    /// The rows of the component the view covers: the run, what a narrowing
    /// left of it, or the run's rows its graph check keeps, found on the
    /// first call ([`CheckedRun::served_span`]).
    pub(crate) fn span(&self) -> Result<&ServedSpan> {
        match &self.span {
            PlanSpan::Known(span) => Ok(span),
            PlanSpan::Checked(checked) => checked.served_span(),
        }
    }

    /// The rows of the run the match resolved, whatever its span: a graph
    /// check found, or a narrowing, leaves it as it is.
    pub(crate) fn run_rows(&self) -> usize {
        (self.run.end - self.run.start) as usize
    }

    /// The most rows the view may hold, known without reading: its span's,
    /// or, while the run's graph check is pending, the run's width.
    pub(crate) fn rows_at_most(&self) -> usize {
        match &self.span {
            PlanSpan::Known(span) => span.len(),
            PlanSpan::Checked(checked) => checked
                .found_span()
                .map_or((self.run.end - self.run.start) as usize, ServedSpan::len),
        }
    }

    /// The run, while its graph check is pending (no read has found the
    /// rows it keeps): what a lookup of the view searches or locates
    /// against before it checks the rows it found ([`span_in`](Self::span_in)).
    /// `None` once they are found, and for a run no check narrows.
    pub(crate) fn pending_run(&self) -> Option<Range<u64>> {
        match &self.span {
            PlanSpan::Checked(checked) if checked.found_span().is_none() => Some(self.run.clone()),
            _ => None,
        }
    }

    /// The view's rows among the component rows `runs` (ascending runs of
    /// the run), in the component's order: cut from its span, or, while the
    /// run's graph check is pending, those the check keeps of `runs`,
    /// checked there alone ([`CheckedRun::served_in`]).
    pub(crate) fn span_in(&self, runs: &[Range<u64>]) -> Result<ServedSpan> {
        match &self.span {
            PlanSpan::Known(span) => Ok(span.in_runs(runs)),
            PlanSpan::Checked(checked) => checked.served_in(runs),
        }
    }

    /// Rows `offset..offset + limit` of the view's, in the component's
    /// order: what a window of the view covers, cut from its
    /// [`span`](Self::span), or, while the run's graph check is pending, the
    /// window's rows alone ([`CheckedRun::served_window`]). `None` when the
    /// window holds no row.
    pub(crate) fn window_span(&self, offset: usize, limit: usize) -> Result<Option<ServedSpan>> {
        match &self.span {
            PlanSpan::Known(span) => Ok(span.window(offset, limit)),
            PlanSpan::Checked(checked) => checked.served_window(offset, limit),
        }
    }

    pub(crate) fn component(&self) -> &'static str {
        self.component
    }

    /// The order the view's reads follow ([`ServeDecode::order`]).
    pub(crate) fn read_order(&self) -> SortOrder {
        self.decode.order
    }

    /// The decode the plan's reads take.
    pub(crate) fn decoder(&self) -> &ServeDecode {
        &self.decode
    }

    /// Whether a narrowing (a window, keep, partition or chained match) left
    /// the view only part of its match's run.
    pub(crate) fn is_narrowed(&self) -> bool {
        self.narrowed
    }

    /// This plan over `span`, what a narrowing left of the view's rows.
    #[inline]
    pub(crate) fn with_span(&self, span: ServedSpan) -> Self {
        Self {
            span: PlanSpan::Known(span),
            narrowed: true,
            ..self.clone()
        }
    }

    /// The lazy ids of the component rows `runs` (ascending runs of the
    /// run) a narrowing leaves the view, in the component's order: cut at
    /// once from the run's ids where a read has decoded them, else counted
    /// up front and read on first need ([`NarrowedRun`]).
    pub(crate) fn ids_of(&self, runs: &[Range<u64>]) -> Result<LazyRowIds> {
        if self.ids.decoded().is_some() {
            let ids = self.ids.ids_at(self.run.start, None, runs)?;
            return Ok(LazyRowIds::from_unsorted_ids(ids));
        }
        let probe = self.probes.by_name(&self.array, COL_RID).flatten().cloned();
        let run = NarrowedRun::new(Arc::clone(&self.ids), self.run.start, probe, runs);
        Ok(LazyRowIds::Narrowed(Arc::new(run)))
    }

    /// The view's rows `admit` keeps, in the component's order: each row's
    /// index among the view's rows offered to `admit`, a range's or runs'
    /// ids read at their rows ([`rids_at`](Self::rids_at)). What a chained
    /// match of the view keeps.
    fn kept_rows(&self, mut admit: impl FnMut(usize) -> bool) -> Result<ServedRows> {
        let keep = |(row, i): ((u64, RowId), usize)| admit(i).then_some(row);
        Ok(match self.span()?.rows() {
            SpanRows::Listed(kept) => {
                ServedRows::collect(kept.positions_and_rids().zip(0..), kept.len(), keep)
            }
            SpanRows::Runs(runs) => {
                let rids = self.rids_at(runs)?;
                let rows = runs.iter().flat_map(Range::clone).zip(rids.iter().copied());
                ServedRows::collect(rows.zip(0..), rids.len(), keep)
            }
        })
    }

    /// The view's rows where `holds` holds, in the component's order: what a
    /// pattern chained on the view keeps. `holds` tests the component's
    /// `columns` over every row the view covers (a slice of one run, or one
    /// take at the rows' positions), the other columns never read; the rows
    /// are then kept in one pass ([`kept_rows`](Self::kept_rows)).
    pub(crate) fn rows_where(
        &self,
        columns: &[&'static str],
        holds: impl FnOnce(&ArrayRef) -> Result<Mask>,
    ) -> Result<ServedRows> {
        let rows = into_struct_array(self.array.clone())?;
        let span = self.span()?;
        let taken = match span.rows() {
            SpanRows::Runs([_]) => None,
            SpanRows::Runs(runs) => Some(positions_of(runs)),
            SpanRows::Listed(kept) => Some(kept.positions.clone()),
        }
        .map(|positions: Buffer<u64>| {
            PrimitiveArray::new(positions, Validity::NonNullable).into_array()
        });
        let extent = span.extent();
        let fields = columns
            .iter()
            .map(|name| {
                let column = rows.unmasked_field_by_name(name)?;
                Ok(match &taken {
                    Some(positions) => column.take(positions.clone())?,
                    None => column.slice(extent.start as usize..extent.end as usize)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let read = StructArray::try_new(
            FieldNames::from(columns),
            fields,
            span.len(),
            Validity::NonNullable,
        )?;
        let holding = holds(&read.into_array())?;
        self.kept_rows(|i| holding.value(i))
    }

    /// The zone map of the component's `column`, if it keeps one: what a
    /// keep's pass over the view's rows classes their zones by.
    pub(crate) fn column_zones(&self, column: QuadColumn) -> Option<Arc<ColumnZones>> {
        self.zones.get(column.index()).cloned()
    }

    /// The serving component's `name` column through its cached probe, which
    /// reads it at the rows' positions; `None` when no probe resolves it.
    pub(crate) fn component_probe(&self, name: &str) -> Option<&SortedProbe<'_>> {
        Some(self.probes.by_name(&self.array, name).flatten()?.probe())
    }

    /// The base row ids of the view's rows in the component's order: what a
    /// read gathers off the base in the index's order. Kept rows carry
    /// theirs; a range's or runs' are read at their rows
    /// ([`rids_at`](Self::rids_at)).
    pub(crate) fn span_rids(&self) -> Result<Buffer<RowId>> {
        match self.span()?.rows() {
            SpanRows::Listed(kept) => Ok(kept.rids.clone()),
            SpanRows::Runs(runs) => self.rids_at(runs),
        }
    }

    /// The base row ids of the component rows `runs` (ascending runs of the
    /// run), in its order: the whole run's decoded once for the plan's reads
    /// and the view's lazy ids alike, a part's read at its rows alone
    /// through the component's probe, as a file plan reads its child's
    /// ([`ComponentRun::ids_at`]).
    fn rids_at(&self, runs: &[Range<u64>]) -> Result<Buffer<RowId>> {
        self.ids
            .ids_at(self.run.start, self.component_probe(COL_RID), runs)
    }

    /// The four `(s, p, o, g)` columns of the component's rows `read` takes,
    /// read point by point at their global positions through the component's
    /// cached probes, with no slice or take ([`PointRead`]): kept rows at
    /// their positions a chunk of the column at a time, a range in one pass,
    /// and runs planned by their lengths once for all four ([`RunReads`]: a
    /// long run in one pass, a stretch of short ones at their rows in one
    /// batched read).
    /// Each column as the `u64`s its probe reads, which are the child's codes
    /// (a code column is `u64`, and a probe reads every width as one). The
    /// point read behind the decoded and the code-payload serve and the chunk
    /// streams alike. `None` for a range a Vortex read takes, and where a
    /// point read declines (a column no probe resolves, such as a string
    /// copy's); the caller takes the rows off the component
    /// ([`chunk`](Self::chunk)).
    fn point_columns(&self, read: &RowsRead) -> Option<[Buffer<TermCode>; 4]> {
        let RowsRead::Points(_) = read else {
            return None;
        };
        #[cfg(test)]
        if crate::store::test_hooks::forced_point_reads_decline() == Some(true) {
            return None;
        }
        let [s, p, o, g] = PRIMARY_COLUMNS.map(|name| self.component_probe(name));
        let probes = [s?, p?, o?, g?];
        let rows = PointRows::of(read);
        let columns = rows.read_columns(probes).map(Buffer::from);
        rows.observe_runs();
        observe!(ServedComponentPoints(columns[0].len()));
        observe!(PointCodesRead(columns[0].len()));
        Some(columns)
    }

    /// The component's quad columns ([`quads`](Self::quads)) at the rows
    /// `read` takes, not the row id: a slice of a range, or one take at kept
    /// rows' or runs' positions (where no probe reads them point by point).
    fn chunk(&self, read: &RowsRead) -> Result<ArrayRef> {
        Ok(match read {
            RowsRead::Points(PointRead::Run(range)) | RowsRead::VortexRange(range) => {
                self.quads.slice(range.start as usize..range.end as usize)?
            }
            RowsRead::Points(points) => {
                let indices =
                    PrimitiveArray::new(points.positions(), Validity::NonNullable).into_array();
                self.quads.take(indices)?
            }
        })
    }

    /// The served rows' four [`TermCode`] columns, read off the index
    /// component's own columns: the code-payload counterpart of
    /// [`decode`](Self::decode), in the index's order as `decode` serves them.
    /// Under the Dictionary layout a copy holds the view's codes contiguously,
    /// so no row id is materialized and no primary column gathered: the rows
    /// are read as [`RowsRead`] decides, point by point through the
    /// component's cached probes, or the component sliced to a wider run,
    /// each column decoded whole.
    ///
    /// Under a Dictionary decode layout only ([`ServeDecode::decodes_codes`]):
    /// the string layouts' copies hold terms, not codes.
    pub(crate) fn code_columns(&self) -> Result<[Buffer<TermCode>; 4]> {
        let span = self.span()?;
        let read = span.read(0..span.len());
        if let Some(columns) = self.point_columns(&read) {
            return Ok(columns);
        }
        self.decode.chunk_code_columns(&self.chunk(&read)?)
    }

    /// The matched rows decoded from the index component's own rows as the
    /// primary `(s, p, o, g)`, read as [`RowsRead`] decides: point reads at
    /// the rows' global positions through the cached probes for kept rows
    /// and a small run, decoded from their code buffers
    /// ([`decode_points`](Self::decode_points)), else the component sliced to
    /// the run.
    pub(crate) fn decode<T: ChunkDecode>(&self) -> Result<Vec<Result<T>>> {
        Ok(self.decode_span(self.span()?))
    }

    /// The rows of `span`, the view's, decoded as [`decode`](Self::decode)
    /// decodes them.
    fn decode_span<T: ChunkDecode>(&self, span: &ServedSpan) -> Vec<Result<T>> {
        let read = span.read(0..span.len());
        if let Some(columns) = self.point_columns(&read) {
            observe!(ServePointRead);
            return self.decode_points(columns);
        }
        self.decode_chunk(&read)
    }

    /// The matched rows decoded a chunk at a time, in the component's order,
    /// each chunk read and decoded when the iterator reaches it: a view of
    /// at most `chunk_rows` covered rows as one chunk, read as
    /// [`decode`](Self::decode) reads it; a wider one a window of
    /// `chunk_rows` covered rows a chunk, each read as the view's rows are
    /// ([`ServedSpan::read`]).
    pub(crate) fn decode_windows<'a, T: ChunkDecode>(
        &'a self,
        chunk_rows: usize,
    ) -> Result<impl Iterator<Item = Vec<Result<T>>> + Send + 'a> {
        let span = self.span()?;
        let fits = span.len() <= chunk_rows;
        Ok(batch_ranges(span.len(), chunk_rows).map(move |window| {
            observe!(InMemoryChunk(window.len()));
            if fits {
                return self.decode_span(span);
            }
            let read = span.read(window);
            match self.point_columns(&read) {
                Some(columns) => self.decode_points(columns),
                None => self.decode_chunk(&read),
            }
        }))
    }

    /// Four code columns read point by point, decoded as the primary
    /// `(s, p, o, g)` straight from their buffers
    /// ([`ServeDecode::decode_codes`]): a probe reads only a code column, so
    /// the copy is the Dictionary layout's.
    fn decode_points<T: ChunkDecode>(&self, columns: [Buffer<TermCode>; 4]) -> Vec<Result<T>> {
        self.decode.decode_codes(&columns)
    }

    /// The component's rows `read` takes ([`chunk`](Self::chunk)), decoded.
    fn decode_chunk<T: ChunkDecode>(&self, read: &RowsRead) -> Vec<Result<T>> {
        match self.chunk(read) {
            Ok(rows) => self.decode.decode_columns(&rows),
            Err(e) => vec![Err(e)],
        }
    }

    /// The view's rows `window` (positions in `rows`, the view's
    /// [`span`](Self::span)) off the component's own columns, as a
    /// primary-named `(s, p, o, g)` struct, read as [`RowsRead`] decides:
    /// point by point, as a file view reads them (kept rows and a small
    /// run), or a slice of a wider run
    /// ([`window_chunk`](Self::window_chunk)). What a served stream reads a
    /// chunk at a time when the base's columns are encoded, where a gather
    /// at the view's ids, in the index's order, would decode them out of
    /// order.
    pub(crate) fn window_rows(&self, rows: &ServedSpan, window: Range<usize>) -> Result<ArrayRef> {
        let read = rows.read(window);
        match self.point_columns(&read) {
            Some(columns) => primary_struct(columns),
            None => self.decode.chunk_rows(&self.window_chunk(&read)?),
        }
    }

    /// [`window_rows`](Self::window_rows) as the four code columns, under
    /// the Dictionary layout ([`ServeDecode::decodes_codes`]).
    pub(crate) fn window_code_columns(
        &self,
        rows: &ServedSpan,
        window: Range<usize>,
    ) -> Result<[Buffer<TermCode>; 4]> {
        let read = rows.read(window);
        match self.point_columns(&read) {
            Some(columns) => Ok(columns),
            None => self.decode.chunk_code_columns(&self.window_chunk(&read)?),
        }
    }

    /// A window of the component's rows taken by Vortex
    /// ([`chunk`](Self::chunk)), its quad columns only: a slice of the run,
    /// or, where no probe reads them point by point, one take at their
    /// positions.
    fn window_chunk(&self, read: &RowsRead) -> Result<ArrayRef> {
        let chunk = self.chunk(read)?;
        observe!(ServedComponentChunk(chunk.len()));
        Ok(chunk)
    }
}

/// The rows a point read of a view takes
/// ([`InMemoryServePlan::point_columns`]), or a piece of a pass reads
/// ([`keep::codes_in_pieces`]).
enum PointRows {
    /// A range.
    Range(Range<usize>),
    /// Runs (ascending, disjoint, none empty).
    Runs(Vec<Range<usize>>),
    /// Rows' positions.
    At(Vec<usize>),
}

impl PointRows {
    /// The rows `read` takes, read point by point however wide: a range in
    /// one pass, runs as runs, kept rows at their positions.
    fn of(read: &RowsRead) -> Self {
        let usize_range = |run: &Range<u64>| run.start as usize..run.end as usize;
        let points = match read {
            RowsRead::Points(points) => points,
            RowsRead::VortexRange(range) => return PointRows::Range(usize_range(range)),
        };
        match points.runs() {
            Some([run]) => PointRows::Range(usize_range(run)),
            Some(runs) => PointRows::Runs(runs.iter().map(usize_range).collect()),
            None => PointRows::At(
                (points.positions().iter())
                    .map(|&position| position as usize)
                    .collect(),
            ),
        }
    }

    /// How many rows these are.
    fn len(&self) -> usize {
        match self {
            PointRows::Range(range) => range.len(),
            PointRows::Runs(runs) => runs.iter().map(Range::len).sum(),
            PointRows::At(positions) => positions.len(),
        }
    }

    /// Calls `each` with every row's index among these rows and its
    /// position in the component, in order.
    fn each_position(&self, mut each: impl FnMut(usize, u64)) {
        match self {
            PointRows::Range(range) => {
                for (k, position) in range.clone().enumerate() {
                    each(k, position as u64);
                }
            }
            PointRows::Runs(runs) => {
                let mut k = 0;
                for run in runs {
                    for position in run.clone() {
                        each(k, position as u64);
                        k += 1;
                    }
                }
            }
            PointRows::At(positions) => {
                for (k, &position) in positions.iter().enumerate() {
                    each(k, position as u64);
                }
            }
        }
    }

    /// Calls `each` with every row's index among these rows, its position
    /// in the component and its value in `codes` (one a row, as
    /// [`read`](Self::read) fills it), in order: one loop over the codes
    /// beside a range's, each run's or the listed positions, inlined into
    /// the pass. Over 4,000-row runs a pass took 1.4 times the instructions
    /// with this called out of line, and 2.2 times looking each code up by
    /// its index beside chained iterators over the runs.
    #[inline(always)]
    fn each_coded(&self, codes: &[TermCode], mut each: impl FnMut(usize, u64, TermCode)) {
        debug_assert_eq!(codes.len(), self.len(), "a code a row");
        match self {
            PointRows::Range(range) => {
                for (k, &code) in codes.iter().enumerate() {
                    each(k, (range.start + k) as u64, code);
                }
            }
            PointRows::Runs(runs) => {
                let mut k = 0;
                for run in runs {
                    for (position, &code) in run.clone().zip(&codes[k..k + run.len()]) {
                        each(k, position as u64, code);
                        k += 1;
                    }
                }
            }
            PointRows::At(positions) => {
                for (k, (&position, &code)) in positions.iter().zip(codes).enumerate() {
                    each(k, position as u64, code);
                }
            }
        }
    }

    /// Calls `each` with every index of `picked` (indices among these rows,
    /// ascending) beside its row's position in the component, in order: a
    /// range's and listed rows' found at once, runs' in one walk over them.
    fn each_position_of(&self, picked: &[usize], mut each: impl FnMut(usize, u64)) {
        match self {
            PointRows::Range(range) => {
                for &k in picked {
                    each(k, (range.start + k) as u64);
                }
            }
            PointRows::Runs(runs) => {
                // `run` holds the rows from index `first` on.
                let (mut runs, mut run, mut first) = (runs.iter(), 0..0, 0);
                for &k in picked {
                    while k >= first + run.len() {
                        first += run.len();
                        run = runs.next().expect("a picked row among these").clone();
                    }
                    each(k, (run.start + (k - first)) as u64);
                }
            }
            PointRows::At(positions) => {
                for &k in picked {
                    each(k, positions[k] as u64);
                }
            }
        }
    }

    /// The values `probe`'s column holds at these rows into `out` (one a
    /// row): a range in one pass, runs as planned by their lengths
    /// ([`RunReads`]: a long one in one pass, a stretch of short ones in one
    /// batched read), positions in one batched read.
    fn read(&self, probe: &SortedProbe<'_>, out: &mut [u64]) {
        match self {
            PointRows::Range(range) => probe.read_into(range.start, out),
            PointRows::Runs(runs) => probe.read_runs(&RunReads::new(runs.iter().cloned()), out),
            PointRows::At(positions) => probe.read_at(positions, out),
        }
    }

    /// The values each of `probes`' columns holds at these rows, one a row,
    /// read as [`read`](Self::read) reads one column, with runs planned once
    /// for them all: listing a stretch of short runs' rows costs about what
    /// one column's read at them does.
    fn read_columns<const N: usize>(&self, probes: [&SortedProbe<'_>; N]) -> [Vec<u64>; N] {
        let planned = match self {
            PointRows::Runs(runs) => Some(RunReads::new(runs.iter().cloned())),
            PointRows::Range(_) | PointRows::At(_) => None,
        };
        let len = planned.as_ref().map_or_else(|| self.len(), RunReads::len);
        probes.map(|probe| {
            let mut out = vec![0; len];
            match &planned {
                Some(planned) => probe.read_runs(planned, &mut out),
                None => self.read(probe, &mut out),
            }
            out
        })
    }

    /// Notes the runs a read of these rows takes whole, by their lengths
    /// (`whole_runs`, `ServedRunsRead`): listed rows, short runs and no rows
    /// note nothing.
    #[inline]
    fn observe_runs(&self) {
        observe!(
            let (runs, rows) = match self {
                PointRows::Range(range) => super::whole_runs([range.len()]),
                PointRows::Runs(runs) => super::whole_runs(runs.iter().map(Range::len)),
                PointRows::At(_) => (0, 0),
            };
            when runs > 0,
            ServedRunsRead { runs, rows }
        );
    }
}

/// Four `(s, p, o, g)` code columns as a primary-named canonical struct.
fn primary_struct(columns: [Buffer<TermCode>; 4]) -> Result<ArrayRef> {
    let len = columns[0].len();
    Ok(StructArray::try_new(
        FieldNames::from(PRIMARY_COLUMNS),
        Vec::from(columns.map(IntoArray::into_array)),
        len,
        Validity::NonNullable,
    )?
    .into_array())
}
