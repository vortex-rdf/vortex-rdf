//! [`InMemoryServePlan`]: a resolved in-memory view's quads sliced out of
//! the answering index component's matched run, or read point by point
//! through the component's probes: kept rows whatever their count, as a
//! file view reads them, and a run when it is small.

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
    RowsRead, ServeDecode, ServedKeys, ServedRows, ServedSpan, SpanRows, kept_buffer, positions_of,
};
use crate::error::Result;
use crate::observe::observe;
use crate::store::SortOrder;
use crate::store::array::{batch_ranges, into_struct_array};
use crate::store::indexes::lazy_ids::NarrowedRun;
use crate::store::indexes::{COL_RID, CheckedRun, ComponentRun, IndexComponent, LazyRowIds};
use crate::store::layouts::ChunkDecode;
use crate::store::probes::StructProbes;
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces};
use crate::store::schema::{PRIMARY_COLUMNS, RowId, TermCode};
use crate::store::view::selection::{RowSelection, SelectedRows};
use vortex_rdf_encoded_search::SortedProbe;

/// How many of a view's rows a keep's pass over them in memory reads off
/// the component at once ([`InMemoryServePlan::rows_admitted`]): a piece's
/// codes in one bounded buffer (512 KiB), the work a read's rows share (a
/// chunk unpacked, a dictionary's values decoded) done once a piece rather
/// than once a row.
const PASS_PIECE_ROWS: usize = 1 << 16;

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

    /// The view's rows whose code in the component's column `column`
    /// `admits`, in the component's order: what a keep of the view keeps.
    /// The column is read through its cached probe a piece of the view's
    /// rows at a time ([`codes_in_pieces`]), and the admitted rows' base row
    /// ids at those rows alone ([`ComponentRun::ids_at_positions`]); kept
    /// rows carry theirs. Whether the base's codes are resident or encoded,
    /// this costs less than testing each row's code at its row id in the
    /// base, which takes every row's id and reads the base out of order.
    /// `None` where no probe reads the column.
    pub(crate) fn rows_admitted(
        &self,
        column: &str,
        admits: impl Fn(TermCode) -> bool,
    ) -> Result<Option<ServedRows>> {
        let Some(probe) = self.component_probe(column) else {
            return Ok(None);
        };
        let span = self.span()?;
        let offered = span.len();
        let mut positions = Vec::with_capacity(offered);
        let rids = match span.rows() {
            SpanRows::Listed(kept) => {
                let mut rids = Vec::with_capacity(offered);
                codes_in_pieces(span, probe, PASS_PIECE_ROWS, |i, position, code| {
                    if admits(code) {
                        positions.push(position);
                        rids.push(kept.rids[i]);
                    }
                });
                kept_buffer(rids, offered)
            }
            SpanRows::Runs(_) => {
                codes_in_pieces(span, probe, PASS_PIECE_ROWS, |_, position, code| {
                    if admits(code) {
                        positions.push(position);
                    }
                });
                self.ids.ids_at_positions(
                    self.run.start,
                    self.component_probe(COL_RID),
                    &positions,
                )?
            }
        };
        Ok(Some(ServedRows {
            positions: kept_buffer(positions, offered),
            rids,
        }))
    }

    /// The first `reach` of the view's rows whose code in every one of
    /// `columns` is admitted (`admits` takes the column's index among them
    /// and the code), in the component's order, beside how many rows were
    /// tested: what a window or capped count of a view keeps wait on keeps.
    /// The view's rows are tested in windows that grow from a zone's rows
    /// ([`growing_windows`]), stopping at the one that brings `reach`, each
    /// read through the component's probes ([`ReachingKeep`]). A run whose
    /// graph check has not run is checked only as far as the pass reaches:
    /// its matches walked part by part ([`CheckedRun::walk`]). The kept
    /// rows' base row ids are read at those rows alone
    /// ([`ComponentRun::ids_at_positions`]), kept rows carrying theirs.
    /// `None` where no probe reads one of the columns.
    pub(crate) fn rows_admitted_reaching(
        &self,
        columns: &[&str],
        admits: impl Fn(usize, TermCode) -> bool,
        reach: usize,
    ) -> Result<Option<(ServedRows, usize)>> {
        let Some(probes) = columns
            .iter()
            .map(|&column| self.component_probe(column))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let mut pass = ReachingKeep::new(probes, admits, reach);
        let listed = match &self.span {
            PlanSpan::Checked(checked) if checked.found_span().is_none() => {
                let len = self.array.len();
                checked.walk(reach, |matched| Ok(pass.take_matches(&matched, len)))?;
                false
            }
            _ => {
                let span = self.span()?;
                let listed = match span.rows() {
                    SpanRows::Listed(kept) => Some(&kept.rids),
                    SpanRows::Runs(_) => None,
                };
                for window in growing_windows(span.len()) {
                    let rows = PointRows::of(&span.read(window.clone()));
                    if !pass.take(&rows, listed.map(|rids| &rids[window])) {
                        break;
                    }
                }
                listed.is_some()
            }
        };
        let (positions, rids, tested) = pass.kept();
        let rids = if listed {
            Buffer::from(rids)
        } else {
            self.ids
                .ids_at_positions(self.run.start, self.component_probe(COL_RID), &positions)?
        };
        let positions = Buffer::from(positions);
        Ok(Some((ServedRows { positions, rids }, tested)))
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
    /// cached probes, with no slice or take: listed rows at their positions,
    /// and a range whole. Each column as the `u64`s its probe reads, which
    /// are the child's codes (a code column is `u64`, and a probe reads every
    /// width as one), a range in one pass and positions a chunk of the column
    /// at a time. The point read behind the decoded and the code-payload
    /// serve and the chunk streams alike. `None` for a range a Vortex read
    /// takes, and where a point read declines (a column no probe resolves,
    /// such as a string copy's); the caller takes the rows off the component
    /// ([`chunk`](Self::chunk)).
    fn point_columns(&self, read: &RowsRead) -> Option<[Buffer<TermCode>; 4]> {
        if let RowsRead::VortexRange(_) = read {
            return None;
        }
        let rows = PointRows::of(read);
        let column = |name: &str| -> Option<Buffer<TermCode>> {
            let probe = self.probes.by_name(&self.array, name).flatten()?.probe();
            let mut codes = vec![0; rows.len()];
            rows.read(probe, &mut codes);
            Some(Buffer::from(codes))
        };
        let [s, p, o, g] = PRIMARY_COLUMNS;
        let columns = [column(s)?, column(p)?, column(o)?, column(g)?];
        observe!(ServedComponentPoints(columns[0].len()));
        observe!(PointCodesRead(columns[0].len()));
        Some(columns)
    }

    /// The component's quad columns ([`quads`](Self::quads)) at the rows
    /// `read` takes, not the row id: a slice of a range, or one take at
    /// listed rows' positions (where no probe reads them point by point).
    fn chunk(&self, read: &RowsRead) -> Result<ArrayRef> {
        Ok(match read {
            RowsRead::Listed(positions) => {
                let indices =
                    PrimitiveArray::new(positions.clone(), Validity::NonNullable).into_array();
                self.quads.take(indices)?
            }
            RowsRead::PointRange(range) | RowsRead::VortexRange(range) => {
                self.quads.slice(range.start as usize..range.end as usize)?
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
/// ([`codes_in_pieces`]).
enum PointRows {
    /// A range.
    Range(Range<usize>),
    /// Rows' positions.
    At(Vec<usize>),
}

impl PointRows {
    /// The rows `read` takes, read point by point however wide: a range in
    /// one pass, listed rows at their positions.
    fn of(read: &RowsRead) -> Self {
        match read {
            RowsRead::Listed(positions) => PointRows::At(
                positions
                    .iter()
                    .map(|&position| position as usize)
                    .collect(),
            ),
            RowsRead::PointRange(range) | RowsRead::VortexRange(range) => {
                PointRows::Range(range.start as usize..range.end as usize)
            }
        }
    }

    /// How many rows these are.
    fn len(&self) -> usize {
        match self {
            PointRows::Range(range) => range.len(),
            PointRows::At(positions) => positions.len(),
        }
    }

    /// The `k`th row's position in the component.
    fn position(&self, k: usize) -> u64 {
        match self {
            PointRows::Range(range) => (range.start + k) as u64,
            PointRows::At(positions) => positions[k] as u64,
        }
    }

    /// The values `probe`'s column holds at these rows into `out` (one a
    /// row): a range in one pass, positions in one batched read.
    fn read(&self, probe: &SortedProbe<'_>, out: &mut [u64]) {
        match self {
            PointRows::Range(range) => probe.read_into(range.start, out),
            PointRows::At(positions) => probe.read_at(positions, out),
        }
    }
}

/// Calls `each` with the index among `span`'s rows, the component position
/// and the code `probe` reads there of every row of the span, in order: the
/// codes read `piece_rows` rows at a time into one buffer, each piece as a
/// read of the span takes it ([`ServedSpan::read`]), a range in one pass and
/// listed rows in one batched read, rather than a probe walk a row.
fn codes_in_pieces(
    span: &ServedSpan,
    probe: &SortedProbe<'_>,
    piece_rows: usize,
    mut each: impl FnMut(usize, u64, TermCode),
) {
    let mut codes = Vec::new();
    for window in batch_ranges(span.len(), piece_rows) {
        let rows = PointRows::of(&span.read(window.clone()));
        codes.resize(rows.len(), 0);
        rows.read(probe, &mut codes);
        observe!(ServedPassRead(codes.len()));
        for (k, &code) in codes.iter().enumerate() {
            each(window.start + k, rows.position(k), code);
        }
    }
}

/// Rows `0..len` of a view in windows that grow from a zone's rows
/// ([`growing_pieces`]), each at most [`PASS_PIECE_ROWS`]: a pass that stops
/// at a read's reach reads about as many rows as it keeps, and a long one
/// reads its codes in bounded buffers.
fn growing_windows(len: usize) -> impl Iterator<Item = Range<usize>> {
    let whole = std::iter::once(0..len as u64);
    growing_pieces(whole, FIRST_PIECE_ROWS as u64).flat_map(|(_, piece)| {
        let start = piece.start as usize;
        batch_ranges((piece.end - piece.start) as usize, PASS_PIECE_ROWS)
            .map(move |window| start + window.start..start + window.end)
    })
}

/// A keep's pass over a view's rows that stops once `reach` rows are kept
/// ([`InMemoryServePlan::rows_admitted_reaching`]): each piece of the rows
/// it takes is tested through the component's probes ([`kept_in_piece`]).
struct ReachingKeep<'p, A> {
    /// The probes of the keeps' columns, in their order.
    probes: Vec<&'p SortedProbe<'p>>,
    /// Whether a code is admitted: the column's index among the probes', the
    /// code.
    admits: A,
    /// How many kept rows the pass stops at.
    reach: usize,
    scratch: PieceScratch,
    /// The kept rows' positions in the component, in order.
    positions: Vec<u64>,
    /// The kept rows' base row ids, where the rows taken carry theirs.
    rids: Vec<RowId>,
    /// How many rows were tested.
    tested: usize,
}

impl<'p, A: Fn(usize, TermCode) -> bool> ReachingKeep<'p, A> {
    /// A pass keeping the rows whose codes in the columns `probes` read
    /// `admits`, which stops once `reach` are kept.
    fn new(probes: Vec<&'p SortedProbe<'p>>, admits: A, reach: usize) -> Self {
        Self {
            probes,
            admits,
            reach,
            scratch: PieceScratch::default(),
            positions: Vec::new(),
            rids: Vec::new(),
            tested: 0,
        }
    }

    /// Tests `rows`, keeping those whose codes are admitted, beside their
    /// base row ids where `rids` lists them (one a row); whether the pass
    /// reads on: fewer than `reach` rows kept.
    fn take(&mut self, rows: &PointRows, rids: Option<&[RowId]>) -> bool {
        self.tested += rows.len();
        kept_in_piece(rows, &self.probes, &self.admits, &mut self.scratch);
        for &k in &self.scratch.kept {
            self.positions.push(rows.position(k));
            if let Some(rids) = rids {
                self.rids.push(rids[k]);
            }
        }
        self.positions.len() < self.reach
    }

    /// Tests the component rows `matched` (of a component of `len` rows; a
    /// part of a checked run's matches) in pieces of at most
    /// [`PASS_PIECE_ROWS`]; whether the pass reads on.
    fn take_matches(&mut self, matched: &RowSelection, len: usize) -> bool {
        match matched.as_rows(len) {
            SelectedRows::Run(run) => batch_ranges(run.len(), PASS_PIECE_ROWS).all(|piece| {
                let rows = PointRows::Range(run.start + piece.start..run.start + piece.end);
                self.take(&rows, None)
            }),
            SelectedRows::Ids(positions) => {
                batch_ranges(positions.len(), PASS_PIECE_ROWS).all(|piece| {
                    let at = positions[piece].iter().map(|&row| row as usize).collect();
                    self.take(&PointRows::At(at), None)
                })
            }
        }
    }

    /// The first `reach` rows kept: their positions, their base row ids
    /// where the rows taken carried them, and how many rows were tested.
    fn kept(mut self) -> (Vec<u64>, Vec<RowId>, usize) {
        self.positions.truncate(self.reach);
        self.rids.truncate(self.reach);
        (self.positions, self.rids, self.tested)
    }
}

/// The buffers a keep's pass reuses from piece to piece
/// ([`kept_in_piece`]).
#[derive(Default)]
struct PieceScratch {
    /// A column's codes at the rows read.
    codes: Vec<u64>,
    /// The piece's rows kept, as indices among its rows, in order.
    kept: Vec<usize>,
    /// The kept rows' positions in the component.
    at: Vec<usize>,
}

/// The rows of `rows` (a piece of a view's) whose code in the column of
/// every one of `probes` `admits` (the column's index, the code), into
/// `scratch.kept` as indices among `rows`, in order: the first column read
/// at every row ([`PointRows::read`]), each later one at the rows still
/// kept, in one batched read.
fn kept_in_piece(
    rows: &PointRows,
    probes: &[&SortedProbe<'_>],
    admits: &impl Fn(usize, TermCode) -> bool,
    scratch: &mut PieceScratch,
) {
    let PieceScratch { codes, kept, at } = scratch;
    kept.clear();
    let Some((first, rest)) = probes.split_first() else {
        kept.extend(0..rows.len());
        return;
    };
    codes.resize(rows.len(), 0);
    rows.read(first, codes);
    observe!(ServedPassRead(codes.len()));
    // A plain loop: `extend` over a filter of the rows costs about 1.7 times
    // as much a row.
    for (k, &code) in codes.iter().enumerate() {
        if admits(0, code) {
            kept.push(k);
        }
    }
    for (i, probe) in rest.iter().enumerate() {
        if kept.is_empty() {
            break;
        }
        at.clear();
        at.extend(kept.iter().map(|&k| rows.position(k) as usize));
        codes.resize(at.len(), 0);
        probe.read_at(at, codes);
        let mut codes = codes.iter();
        kept.retain(|_| codes.next().is_some_and(|&code| admits(i + 1, code)));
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::IntoArray;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::validity::Validity;
    use vortex_buffer::Buffer;
    use vortex_rdf_encoded_search::OwnedSortedProbe;

    use super::codes_in_pieces;
    use crate::observe::{Event, Recorder};
    use crate::store::indexes::serve::{ServedRows, ServedSpan};

    /// A pass over a span in pieces of any size offers each of its rows
    /// once, in order, with the row's index among the span's rows, its
    /// position and the code the column holds there: a range, runs and kept
    /// rows alike, each piece one read.
    #[test]
    fn a_pass_in_pieces_offers_every_row_once_in_order() {
        // Not sorted: a pass reads codes, it searches none.
        let column: Vec<u64> = (0..100).map(|row| row * 37 % 101).collect();
        let array = PrimitiveArray::new(Buffer::from(column.clone()), Validity::NonNullable);
        let probe = OwnedSortedProbe::resolve(array.into_array()).expect("a u64 column resolves");
        let runs = [3..5, 20..40, 41..42, 60..95];
        let kept = ServedRows {
            positions: Buffer::from(vec![1, 4, 9, 16, 25, 36, 49, 64, 81]),
            rids: Buffer::from(vec![9, 8, 7, 6, 5, 4, 3, 2, 1]),
        };
        let spans = [
            ("a range", ServedSpan::Range(10..90), (10..90).collect()),
            ("no rows", ServedSpan::Range(5..5), Vec::new()),
            (
                "runs",
                ServedSpan::of_runs(runs.clone()),
                runs.into_iter().flatten().collect(),
            ),
            (
                "kept rows",
                ServedSpan::Kept(Arc::new(kept.clone())),
                kept.positions.to_vec(),
            ),
        ];
        for (shape, span, positions) in &spans {
            let want: Vec<(usize, u64, u64)> = (positions.iter().enumerate())
                .map(|(i, &position)| (i, position, column[position as usize]))
                .collect();
            for piece_rows in [1, 3, 7, positions.len().max(1), positions.len() + 5] {
                let tag = format!("{shape} in pieces of {piece_rows}");
                let rec = Recorder::start();
                let mut offered = Vec::new();
                codes_in_pieces(span, probe.probe(), piece_rows, |i, position, code| {
                    offered.push((i, position, code))
                });
                assert_eq!(offered, want, "{tag}");
                let pieces = rec.picked(|e| match e {
                    Event::ServedPassRead(rows) => Some(*rows),
                    _ => None,
                });
                assert_eq!(
                    pieces.len(),
                    positions.len().div_ceil(piece_rows),
                    "{tag}: a read a piece"
                );
                assert!(pieces.iter().all(|&rows| rows <= piece_rows), "{tag}");
            }
        }
    }
}
