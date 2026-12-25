//! The zone maps of an in-memory table ([`QuadZones`]), the base's quad
//! table's and each index component's: one [`ColumnZones`] per code column,
//! each 8,192-row zone's exact bounds, and for `g` the graphs each zone
//! holds (`vortexrdf.value_counts`); and beside them a map of each string
//! column of the `Default` and `TypedObject` layouts and of the typed
//! object's kind ([`zones_other_column`]), each zone's bounds as Vortex's
//! writer records them. A build takes the code columns' in the pass that
//! compresses them, which reads every code anyway ([`ZoneBuilder`]), and
//! the others from the zone tables the writer would record
//! ([`column_map_of`]); a store loaded from a file or from bytes reads them
//! from the file's zone tables ([`QuadZones::read`]). A residual's
//! equality takes its check from the map of the column it names
//! ([`QuadZones::eq_check`]) and asks the column's whole bounds first, then
//! classes the zones a selection touches
//! ([`ResidualCompare`](crate::store::scan::residual::ResidualCompare)); a
//! base without them compares every row. A located run of an index
//! component classes its checks and keeps against the component's code
//! maps, and a run bound to a graph checks it against the component's graph
//! column's map, a code column's or a string column's
//! ([`GraphCheck`](crate::store::indexes::graph_check::GraphCheck)).

use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, FieldName};
use vortex_array::scalar::Scalar;
use vortex_layout::LayoutRef;
use vortex_layout::segments::SegmentSource;

use crate::error::Result;
use crate::session::VORTEX_SESSION;
use crate::store::array::unsigned_value;
use crate::store::resident::CodeTable;
#[cfg(test)]
use crate::store::schema::PRIMARY_COLUMNS;
use crate::store::schema::{CODE_DTYPE, COL_G, COL_O_KIND, TermCode, primary_slot};
use crate::zone_stats::strings::StringZones;
use crate::zone_stats::value_counts::{Counts, MAX_VALUES};
use crate::zone_stats::zone_map::{
    ColumnZones, ExactZoneMap, RecordedZones, ZONE_ROWS, is_unsigned_column,
};
use crate::zone_stats::zone_set::{ColumnMap, ZoneCheck};

/// A table's zone maps, the base's quad table's or an index component's:
/// its code columns', in `(s, p, o, g)` slot order (a column without one is
/// `None`), and its other columns' that have one ([`zones_other_column`]),
/// by name in the table's column order.
#[derive(Default)]
pub(crate) struct QuadZones {
    codes: [Option<Arc<ColumnZones>>; 4],
    others: Vec<(FieldName, ColumnMap)>,
}

impl QuadZones {
    /// Slot `slot`'s zone map, if its code column has one.
    pub(crate) fn get(&self, slot: usize) -> Option<&Arc<ColumnZones>> {
        self.codes.get(slot).and_then(Option::as_ref)
    }

    /// Code column `name`'s zone map (`s`, `p`, `o` or `g`), if it has one.
    pub(crate) fn of_column(&self, name: &str) -> Option<&Arc<ColumnZones>> {
        self.get(primary_slot(name)?)
    }

    /// Record `zones` as slot `slot`'s.
    pub(crate) fn set(&mut self, slot: usize, zones: ColumnZones) {
        self.codes[slot] = Some(Arc::new(zones));
    }

    /// Record `map` as column `name`'s, a column beside the code columns
    /// ([`zones_other_column`]).
    pub(crate) fn set_other(&mut self, name: FieldName, map: ColumnMap) {
        self.others.push((name, map));
    }

    /// Whether column `field` keeps a zone map, a code column's or another.
    pub(crate) fn keeps(&self, field: &str) -> bool {
        self.of_column(field).is_some()
            || self.others.iter().any(|(name, _)| name.as_ref() == field)
    }

    /// The maps of the columns beside the code columns, by name.
    #[cfg(test)]
    pub(crate) fn others(&self) -> &[(FieldName, ColumnMap)] {
        &self.others
    }

    /// The check of `field = value` against `field`'s zone map, named by
    /// `bit`: a code column's for an unsigned value, another column's by
    /// its map's kind ([`ColumnMap::eq_check`]). `None` where the column
    /// keeps no map, or `value` is of the other kind (a string against a
    /// code column, a code against a string column) or null.
    pub(crate) fn eq_check(&self, bit: u32, field: &str, value: &Scalar) -> Option<ZoneCheck> {
        if let Some(zones) = self.of_column(field) {
            return Some(ZoneCheck::eq(
                bit,
                unsigned_value(value)?,
                Arc::clone(zones),
            ));
        }
        let (_, map) = self
            .others
            .iter()
            .find(|(name, _)| name.as_ref() == field)?;
        map.eq_check(bit, value)
    }

    /// The maps whose zones cover exactly `rows` rows in zones of
    /// [`ZONE_ROWS`]: a map of other zones or rows is dropped, since its
    /// zones do not line up with a table of `rows` rows.
    pub(crate) fn covering(mut self, rows: u64) -> Self {
        let lines_up = |zone_len: u64, zones: u64, row_count: u64| {
            zone_len == ZONE_ROWS as u64
                && zones == rows.div_ceil(ZONE_ROWS as u64)
                && row_count == rows
        };
        for column in &mut self.codes {
            if column
                .as_ref()
                .is_some_and(|zones| !lines_up(zones.zone_len(), zones.zones(), zones.row_count()))
            {
                *column = None;
            }
        }
        self.others.retain(|(_, map)| match map {
            ColumnMap::Codes(zones) => lines_up(zones.zone_len(), zones.zones(), zones.row_count()),
            ColumnMap::Terms(zones) => lines_up(zones.zone_len(), zones.zones(), zones.row_count()),
        });
        self
    }

    /// The zone maps of a store file's table, the quad child's or an index
    /// child's (`kind`), read from their zone tables: each of `s`, `p`, `o`
    /// and `g` that is a non-nullable `u64` column zoned in [`ZONE_ROWS`]-row
    /// zones with exact bounds, with `g`'s recorded graphs
    /// ([`ColumnZones::read`]); and each other column `kind` keeps a map of
    /// ([`zones_other_column`]), from its zone table or its constant
    /// ([`read_column_map`]). `table` is the child's struct layout, its
    /// segments read from `source`; a column without such a map has none (a
    /// reference child's `val`, a column zoned otherwise). The columns are
    /// read concurrently: over a file read through I/O, each read waits.
    pub(crate) async fn read(
        table: &LayoutRef,
        source: &Arc<dyn SegmentSource>,
        kind: CodeTable,
    ) -> Result<Self> {
        use vortex_layout::LayoutChildType;

        /// A column's map, read for a code slot or by name.
        enum Read {
            Code(usize, Option<ColumnZones>),
            Other(FieldName, Option<ColumnMap>),
        }

        if table
            .as_opt::<vortex_layout::layouts::struct_::Struct>()
            .is_none()
        {
            return Ok(Self::default());
        }
        let mut columns = Vec::new();
        for slot in 0..table.nslots() {
            let Some(LayoutChildType::Field(name)) = table.slot_type(slot) else {
                continue;
            };
            let Some(column) = table.slot(slot)? else {
                continue;
            };
            let code_slot = primary_slot(name.as_ref()).filter(|_| zoned_code_column(&column));
            if code_slot.is_some() || zones_other_column(kind, name.as_ref(), column.dtype()) {
                columns.push((code_slot, name, column));
            }
        }
        let read = columns
            .into_iter()
            .map(|(code_slot, name, column)| async move {
                Result::Ok(match code_slot {
                    Some(slot) => Read::Code(slot, ColumnZones::read(&column, source).await?),
                    None => Read::Other(name, read_column_map(&column, source).await?),
                })
            });
        let mut zones = Self::default();
        for read in futures::future::try_join_all(read).await? {
            match read {
                Read::Code(slot, Some(column)) => zones.codes[slot] = Some(Arc::new(column)),
                Read::Other(name, Some(map)) => zones.others.push((name, map)),
                Read::Code(_, None) | Read::Other(_, None) => {}
            }
        }
        Ok(zones)
    }

    /// The code columns that have zones, in `(s, p, o, g)` order.
    #[cfg(test)]
    pub(crate) fn columns(&self) -> Vec<String> {
        PRIMARY_COLUMNS
            .iter()
            .zip(&self.codes)
            .filter(|(_, zones)| zones.is_some())
            .map(|(name, _)| name.to_string())
            .collect()
    }
}

/// Whether a `kind` table keeps a map of its column `name`, of dtype
/// `dtype`, beside its code columns': each string column of the base and
/// the typed object's kind (a non-nullable unsigned column), which a
/// residual's equalities name; of a component, a string graph column alone,
/// the one column a component's graph check asks.
pub(crate) fn zones_other_column(kind: CodeTable, name: &str, dtype: &DType) -> bool {
    let string = matches!(dtype, DType::Utf8(_));
    match kind {
        CodeTable::Base => string || (name == COL_O_KIND && is_unsigned_column(dtype)),
        CodeTable::Component => string && name == COL_G,
    }
}

/// The map of `column`, a column beside the code columns, as a build takes
/// it from the rows: a string column's [`StringZones`], an unsigned one's
/// [`ColumnZones`] (the typed object's kind), each decoded from the zone
/// table Vortex's writer records for it. `None` for a column of no rows or
/// of another dtype.
pub(crate) fn column_map_of(column: &ArrayRef) -> Result<Option<ColumnMap>> {
    if column.is_empty() {
        return Ok(None);
    }
    Ok(match column.dtype() {
        DType::Utf8(_) => Some(ColumnMap::Terms(Arc::new(StringZones::of_column(column)?))),
        dtype if is_unsigned_column(dtype) => {
            ColumnZones::of_column(column)?.map(|zones| ColumnMap::Codes(Arc::new(zones)))
        }
        _ => None,
    })
}

/// The map of `column`, a column beside the code columns, as a load reads
/// it through `source`: from its zone table (a string column's
/// [`StringZones::read`], an unsigned one's [`ColumnZones::read`]); or,
/// where Vortex wrote the column as one constant, which it zones not, from
/// the constant as a build takes it from the rows ([`column_map_of`]).
/// `None` for a column of no rows, or one zoned otherwise.
pub(crate) async fn read_column_map(
    column: &LayoutRef,
    source: &Arc<dyn SegmentSource>,
) -> Result<Option<ColumnMap>> {
    if column.row_count() == 0 {
        return Ok(None);
    }
    if let Some(constant) = constant_column(column, source).await? {
        return column_map_of(&constant);
    }
    Ok(match column.dtype() {
        DType::Utf8(_) => StringZones::read(column, source)
            .await?
            .map(|zones| ColumnMap::Terms(Arc::new(zones))),
        _ => ColumnZones::read(column, source)
            .await?
            .map(|zones| ColumnMap::Codes(Arc::new(zones))),
    })
}

/// `column`'s rows, read through `source`, where Vortex's writer wrote them
/// as one constant: a flat layout of a constant array, which its constant
/// step writes for a column of one value. `None` for any other layout.
async fn constant_column(
    column: &LayoutRef,
    source: &Arc<dyn SegmentSource>,
) -> Result<Option<ArrayRef>> {
    if column
        .as_opt::<vortex_layout::layouts::flat::Flat>()
        .is_none()
    {
        return Ok(None);
    }
    let reader = column.new_reader(
        "constant-column".into(),
        Arc::clone(source),
        &VORTEX_SESSION,
        &Default::default(),
    )?;
    let chunks = crate::io::read::scan_reader_layout_chunks(reader).await?;
    Ok(match chunks.as_slice() {
        [array] if array.as_constant().is_some() => Some(array.clone()),
        _ => None,
    })
}

/// A column's zone map gathered in row order, a run of rows at a time, each
/// run within one zone ([`room`](Self::room)): the pass that compresses a
/// build's codes reads each zone's smallest and largest code as it goes, so
/// the bounds cost a few instructions a zone. A graph column's builder
/// ([`recording`](Self::recording)) counts each zone's graphs with their rows
/// in the same pass, as the file writer's `vortexrdf.value_counts` records
/// them ([`Counts`]).
pub(crate) struct ZoneBuilder {
    mins: Vec<TermCode>,
    maxes: Vec<TermCode>,
    lo: TermCode,
    hi: TermCode,
    /// Rows in the zone being filled.
    filled: usize,
    /// Rows seen in all.
    rows: usize,
    /// The closed zones' recorded values, beside the counts of the zone being
    /// filled; `None` for a column that records none.
    records: Option<(RecordedZones, Counts)>,
}

impl ZoneBuilder {
    /// A builder of a column's zone bounds alone.
    pub(crate) fn new() -> Self {
        Self {
            mins: Vec::new(),
            maxes: Vec::new(),
            lo: TermCode::MAX,
            hi: TermCode::MIN,
            filled: 0,
            rows: 0,
            records: None,
        }
    }

    /// A builder of a column's zone bounds and of each zone's values with
    /// their rows: a graph column's.
    pub(crate) fn recording() -> Self {
        Self {
            records: Some((Vec::new(), Counts::new())),
            ..Self::new()
        }
    }

    /// How many rows the zone being filled still takes.
    pub(crate) fn room(&self) -> usize {
        ZONE_ROWS - self.filled
    }

    /// Fold in the next rows' codes `part`, at most [`room`](Self::room) of
    /// them, which lie within `lo..=hi`.
    pub(crate) fn push(&mut self, part: &[TermCode], lo: TermCode, hi: TermCode) {
        debug_assert!(part.len() <= self.room(), "a run must end within its zone");
        if part.is_empty() {
            return;
        }
        if let Some((_, counts)) = &mut self.records {
            counts.add_all(part, MAX_VALUES);
        }
        self.lo = self.lo.min(lo);
        self.hi = self.hi.max(hi);
        self.filled += part.len();
        self.rows += part.len();
        if self.filled == ZONE_ROWS {
            self.close();
        }
    }

    fn close(&mut self) {
        self.mins.push(self.lo);
        self.maxes.push(self.hi);
        if let Some((zones, counts)) = &mut self.records {
            zones.push(counts.recorded());
            *counts = Counts::new();
        }
        (self.lo, self.hi, self.filled) = (TermCode::MAX, TermCode::MIN, 0);
    }

    /// The column's zone map, if the runs folded in cover exactly `rows`
    /// rows (a column whose codes were only partly seen has none), with each
    /// zone's recorded values where the builder records them; the last zone
    /// is as short as the rows left.
    pub(crate) fn finish(mut self, rows: usize) -> Result<Option<ColumnZones>> {
        if self.rows != rows || rows == 0 {
            return Ok(None);
        }
        if self.filled > 0 {
            self.close();
        }
        let zones = ColumnZones::from_bounds(
            self.mins.into(),
            self.maxes.into(),
            ZONE_ROWS as u64,
            rows as u64,
        )?;
        match self.records {
            Some((records, _)) => zones.with_records(records).map(Some),
            None => Ok(Some(zones)),
        }
    }
}

/// Whether `column` is a code column zoned in [`ZONE_ROWS`]-row zones with
/// exact bounds, a zone per [`ZONE_ROWS`] of its rows: a zone table of other
/// zones would not line up with an in-memory copy of its rows, so such a
/// column has none.
fn zoned_code_column(column: &vortex_layout::LayoutRef) -> bool {
    column.dtype() == &CODE_DTYPE
        && ExactZoneMap::of(column).is_some_and(|map| {
            map.zone_len == ZONE_ROWS
                && map.table.row_count() == column.row_count().div_ceil(ZONE_ROWS as u64)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::schema::GRAPH_SLOT;

    /// A zone's bounds are its own codes' smallest and largest, whether the
    /// codes arrive in one slice or across slices cut anywhere; the last zone
    /// is as short as the rows left, and a column seen only in part has none.
    #[test]
    fn zones_bound_their_own_codes_however_the_slices_cut_them() {
        let codes: Vec<TermCode> = (0..2 * ZONE_ROWS as u64 + 5)
            .map(|i| (i * 7919) % 100_003)
            .collect();
        let want: Vec<(TermCode, TermCode)> = codes
            .chunks(ZONE_ROWS)
            .map(|zone| (*zone.iter().min().unwrap(), *zone.iter().max().unwrap()))
            .collect();
        assert_eq!(want.len(), 3);
        let built = |cut: usize| {
            let mut builder = ZoneBuilder::new();
            for slice in codes.chunks(cut) {
                let mut rest = slice;
                while !rest.is_empty() {
                    let (run, next) = rest.split_at(builder.room().min(rest.len()));
                    let lo = run.iter().copied().min().unwrap();
                    let hi = run.iter().copied().max().unwrap();
                    builder.push(run, lo, hi);
                    rest = next;
                }
            }
            builder
                .finish(codes.len())
                .unwrap()
                .expect("every row seen")
        };
        for cut in [1, 100, ZONE_ROWS - 1, ZONE_ROWS, ZONE_ROWS + 3, codes.len()] {
            let zones = built(cut);
            assert_eq!(zones.zone_bounds_list(), want, "slices of {cut}");
            let folded = (
                want.iter().map(|z| z.0).min(),
                want.iter().map(|z| z.1).max(),
            );
            assert_eq!(
                zones.column_bounds(),
                folded.0.zip(folded.1),
                "the column's, slices of {cut}"
            );
            assert!(zones.recorded().is_none(), "bounds alone");
        }
        assert!(ZoneBuilder::new().finish(codes.len()).unwrap().is_none());
        // A table keeps only the columns zoned for the base's row count.
        let mut zones = QuadZones::default();
        zones.set(0, built(codes.len()));
        let short = &codes[..ZONE_ROWS];
        let mut builder = ZoneBuilder::new();
        builder.push(short, 0, 1);
        zones.set(2, builder.finish(short.len()).unwrap().unwrap());
        // It drops one of as many zones over another number of rows too.
        let fewer = &codes[..codes.len() - 1];
        let mut builder = ZoneBuilder::new();
        builder.push(&fewer[..ZONE_ROWS], 0, 1);
        builder.push(&fewer[ZONE_ROWS..2 * ZONE_ROWS], 0, 1);
        builder.push(&fewer[2 * ZONE_ROWS..], 0, 1);
        zones.set(1, builder.finish(fewer.len()).unwrap().unwrap());
        assert_eq!(zones.covering(codes.len() as u64).columns(), ["s"]);
    }

    /// Each [`ZONE_ROWS`]-row zone's graphs with their rows, as Vortex's
    /// accumulator of `vortexrdf.value_counts` records them in a written zone
    /// table (the file writer's records): `None` for a zone past its 16
    /// values. The oracle the compress pass's records are held to.
    fn accumulated_records(
        column: &vortex_array::ArrayRef,
        ctx: &mut vortex_array::ExecutionCtx,
    ) -> RecordedZones {
        use crate::zone_stats::value_counts::{
            MAX_VALUES, ValueCounts, ValueCountsOptions, decode_state,
        };
        use vortex_array::aggregate_fn::{Accumulator, DynAccumulator as _};

        let options = ValueCountsOptions {
            max_values: MAX_VALUES,
        };
        let mut records = Vec::new();
        for start in (0..column.len()).step_by(ZONE_ROWS) {
            let end = (start + ZONE_ROWS).min(column.len());
            let mut acc = Accumulator::try_new(ValueCounts, options, CODE_DTYPE).unwrap();
            acc.accumulate(&column.slice(start..end).unwrap(), ctx)
                .unwrap();
            records.push(decode_state(&acc.finish().unwrap()).map(Vec::into_boxed_slice));
        }
        records
    }

    /// The pass that compresses a graph column records each zone's graphs
    /// with their rows as the file writer's accumulator does over the same
    /// rows: a zone of 3 graphs, one of 17 (past the 16 the statistic
    /// records, so none), one of exactly 16, and a short last zone; the same
    /// whether the column is one array or chunks of 7, 8,192 or 20,000 rows,
    /// in a base or an index component.
    #[test]
    fn one_pass_records_each_zones_graphs() {
        use crate::session::VORTEX_SESSION;
        use crate::store::resident::{CodeTable, with_compressed_int_children};
        use vortex_array::arrays::{ChunkedArray, PrimitiveArray, StructArray};
        use vortex_array::validity::Validity;
        use vortex_array::{IntoArray as _, VortexSessionExecute as _};

        let mut codes: Vec<TermCode> = (0..ZONE_ROWS as u64).map(|i| 1 + i % 3).collect();
        codes.extend((0..ZONE_ROWS as u64).map(|i| 1 + i % 17));
        codes.extend((0..ZONE_ROWS as u64).map(|i| 100 + i / 512));
        codes.extend([5, 5, 6]);
        let column = |rows: usize| -> vortex_array::ArrayRef {
            let chunks: Vec<vortex_array::ArrayRef> = codes
                .chunks(rows)
                .map(|chunk| PrimitiveArray::from_iter(chunk.iter().copied()).into_array())
                .collect();
            match chunks.len() {
                1 => chunks[0].clone(),
                _ => ChunkedArray::try_new(chunks, CODE_DTYPE)
                    .unwrap()
                    .into_array(),
            }
        };
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let want = accumulated_records(&column(codes.len()), &mut ctx);
        let third = (ZONE_ROWS / 3) as u32;
        let sixteen: Vec<(u64, u32)> = (100..116).map(|graph| (graph, 512)).collect();
        assert_eq!(
            want,
            vec![
                Some(vec![(1, third + 1), (2, third + 1), (3, third)].into_boxed_slice()),
                None,
                Some(sixteen.into_boxed_slice()),
                Some(vec![(5, 2), (6, 1)].into_boxed_slice()),
            ],
            "the oracle"
        );
        for rows in [7, ZONE_ROWS, 20_000, codes.len()] {
            let quads = StructArray::try_new(
                ["g"].into(),
                vec![column(rows)],
                codes.len(),
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            for table in [CodeTable::Base, CodeTable::Component] {
                let (_, zones) = with_compressed_int_children(quads.clone(), table).unwrap();
                let graphs = zones.get(GRAPH_SLOT).expect("g's zone map");
                assert_eq!(
                    graphs.recorded(),
                    Some(&want),
                    "chunks of {rows}, {table:?}"
                );
            }
        }
    }
}
