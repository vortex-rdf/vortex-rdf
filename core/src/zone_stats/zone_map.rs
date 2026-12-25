//! The zone maps a store file carries, read back exactly: a zoned column
//! whose zone table records each zone's exact bounds
//! ([`exact_bound_aggregates`]), and for a graph column the values each zone
//! holds (`vortexrdf.value_counts`). A quad child's code columns are zoned
//! every [`ZONE_ROWS`] rows, a dictionary's term column once per window. A
//! build computes the zone table the writer records for a column
//! ([`zone_table`]), so one decoder reads a built and a read map.

use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt as _;
use vortex_array::{Executable, ExecutionCtx, VortexSessionExecute as _};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::segments::SegmentSource;

use crate::error::Result;
use crate::session::VORTEX_SESSION;
use crate::zone_stats::codes::ZoneCodes;

/// Rows per zone of a quad child's zone maps, and the length every block the
/// writer repartitions a quad child into is a multiple of: the
/// `WriteStrategyBuilder` default the store keeps.
pub(crate) const ZONE_ROWS: usize = 8_192;

/// The zone aggregates recording a zone's exact bounds, in the order a zone
/// table holds them: `vortex.max()`, then `vortex.min()`. A primitive
/// column's default zone map records these; a dictionary's term column names
/// them in place of the bounded string aggregates Vortex writes by default,
/// which truncate long terms.
pub(crate) fn exact_bound_aggregates() -> Arc<[AggregateFnRef]> {
    use vortex_aggregates::{max::Max, min::Min};
    use vortex_array::aggregate_fn::{AggregateFnVTableExt as _, NumericalAggregateOpts};
    Arc::from([
        Max.bind(NumericalAggregateOpts::skip_nans()),
        Min.bind(NumericalAggregateOpts::skip_nans()),
    ])
}

/// A zoned column's zone table that records each zone's exact bounds.
pub(crate) struct ExactZoneMap {
    /// The zone table: one row per zone, a column per aggregate.
    pub(crate) table: LayoutRef,
    /// Rows per zone, the last zone's excepted.
    pub(crate) zone_len: usize,
}

impl ExactZoneMap {
    /// `column`'s zone map, when `column` is zoned with every aggregate of
    /// [`exact_bound_aggregates`].
    pub(crate) fn of(column: &LayoutRef) -> Option<Self> {
        let (table, zone_len) = zone_table_layout(column, &exact_bound_aggregates())?;
        Some(Self { table, zone_len })
    }

    /// The zone table, read through `source`: one row per zone, a column
    /// per aggregate.
    pub(crate) async fn read_table(&self, source: &Arc<dyn SegmentSource>) -> Result<StructArray> {
        read_zone_table(&self.table, source).await
    }

    #[cfg(feature = "file-io")]
    /// Each zone's `(max, min)` columns, read through `source` and executed
    /// to `A`: `None` when the table lacks either or either holds a null.
    pub(crate) async fn read_bounds<A: Executable>(
        &self,
        source: &Arc<dyn SegmentSource>,
    ) -> Result<Option<(A, A)>> {
        let table = self.read_table(source).await?;
        bounds_of(&table, &mut VORTEX_SESSION.create_execution_ctx())
    }
}

/// The zone map of `column` that records every aggregate of `wanted`
/// (named as each prints) in zones that are not empty: its zone table's
/// layout and its rows per zone, the last zone's excepted. `None` when
/// `column` is not zoned, or none of its zone maps records them.
pub(crate) fn zone_table_layout(
    column: &LayoutRef,
    wanted: &[AggregateFnRef],
) -> Option<(LayoutRef, usize)> {
    let zoned = column.as_opt::<Zoned>()?;
    // A zoned layout holds one zone map or more (a store file, written
    // under the core edition, one), each with its own zone length and
    // aggregates; the table of zone map `i` is the layout's child `i + 1`.
    // A zone map whose zones are empty (some old files) bounds nothing.
    let (index, spec) = zoned.zone_maps().iter().enumerate().find(|(_, spec)| {
        let present: Vec<String> = spec.aggregate_fns().iter().map(|a| a.to_string()).collect();
        spec.zone_len() > 0
            && wanted
                .iter()
                .all(|aggregate| present.contains(&aggregate.to_string()))
    })?;
    let table = column.slot(index + 1).ok().flatten()?;
    Some((table, spec.zone_len()))
}

/// The zone table whose layout is `table`, read through `source`: one row
/// per zone, a column per aggregate.
pub(crate) async fn read_zone_table(
    table: &LayoutRef,
    source: &Arc<dyn SegmentSource>,
) -> Result<StructArray> {
    let reader = table.new_reader(
        "zone-table".into(),
        Arc::clone(source),
        &VORTEX_SESSION,
        &Default::default(),
    )?;
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    Ok(crate::io::read::scan_all_reader(reader)
        .await?
        .execute::<StructArray>(&mut ctx)?)
}

/// The zone table Vortex's zoned writer records for `column` with
/// `aggregates`, zoned every [`ZONE_ROWS`] rows: a row per zone, a column
/// per aggregate (named as it prints), each zone's partial state
/// accumulated over the zone's rows as one array, as the writer
/// accumulates a block. A build takes a column's zone map from it, so a
/// built store's zones are those its file records.
pub(crate) fn zone_table(column: &ArrayRef, aggregates: &[AggregateFnRef]) -> Result<StructArray> {
    use vortex_array::builders::builder_with_capacity_in;
    use vortex_array::dtype::FieldName;
    use vortex_array::memory::BufferAllocatorRef;
    use vortex_array::validity::Validity;

    let (dtype, len) = (column.dtype(), column.len());
    let zones = len.div_ceil(ZONE_ROWS);
    let slices = (0..zones)
        .map(|zone| column.slice(zone * ZONE_ROWS..((zone + 1) * ZONE_ROWS).min(len)))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let (mut names, mut states) = (Vec::new(), Vec::new());
    for aggregate in aggregates {
        let state = aggregate
            .state_dtype(dtype)
            .ok_or_else(|| {
                crate::error::VortexRdfError::InvalidInput(format!(
                    "no {aggregate} zone state of {dtype}"
                ))
            })?
            .as_nullable();
        let mut builder = builder_with_capacity_in(&state, zones, BufferAllocatorRef::static_ref());
        for slice in &slices {
            let mut accumulator = aggregate.accumulator(dtype)?;
            accumulator.accumulate(slice, &mut ctx)?;
            builder.append_scalar(&accumulator.partial_scalar()?.cast(&state)?)?;
        }
        names.push(FieldName::from(aggregate.to_string()));
        states.push(builder.finish());
    }
    Ok(StructArray::try_new(
        names.into(),
        states,
        zones,
        Validity::NonNullable,
    )?)
}

/// A non-nullable unsigned column's zone map, a code column's or the typed
/// object's kind's: each zone's exact bounds (the zone table's
/// [`exact_bound_aggregates`]), widened to `u64`; and beside them, where the
/// column records them (`vortexrdf.value_counts`, a graph column of a file
/// written since the `vortexrdf 2026.11.0` edition), the values each zone
/// holds with their rows, decoded once. How a zone stands against a check's
/// codes ([`ZoneCodes`]) is [`holds`](Self::holds); its recorded rows of
/// them are [`recorded_rows`](Self::recorded_rows).
pub(crate) struct ColumnZones {
    /// Each zone's exact minimum and maximum, in zone order.
    mins: vortex_buffer::Buffer<u64>,
    maxes: vortex_buffer::Buffer<u64>,
    /// The whole column's exact `(min, max)`, the zones' folded; `None` for
    /// a column of no rows.
    bounds: Option<(u64, u64)>,
    /// Each zone's recorded values, `None` for every zone of a column
    /// without the statistic.
    recorded: Option<RecordedZones>,
    /// Rows per zone, the last zone's excepted.
    zone_len: u64,
    /// The rows the zones cover.
    row_count: u64,
}

/// Each zone's recorded `(code, rows)` pairs, ascending by code: `None` for a
/// zone that held more values than the statistic records.
pub(crate) type RecordedZones = Vec<Option<Box<[(u64, u32)]>>>;

impl ColumnZones {
    /// The zone map of a column whose zone `z` holds codes `mins[z]..=maxes[z]`,
    /// `zone_len` rows each but the last, `row_count` rows in all. It records
    /// no zone's values. An `InvalidInput` error where the bounds are not one
    /// pair a zone of those rows, or where a zone's minimum lies above its
    /// maximum, as no writer leaves one.
    pub(crate) fn from_bounds(
        mins: vortex_buffer::Buffer<u64>,
        maxes: vortex_buffer::Buffer<u64>,
        zone_len: u64,
        row_count: u64,
    ) -> Result<Self> {
        let zones = mins.len();
        if maxes.len() != zones || zone_len == 0 || row_count.div_ceil(zone_len) != zones as u64 {
            return Err(crate::error::VortexRdfError::InvalidInput(format!(
                "{zones} minimums and {} maximums for {row_count} rows in zones of {zone_len}",
                maxes.len()
            )));
        }
        if let Some(zone) = mins
            .iter()
            .zip(maxes.iter())
            .position(|(min, max)| min > max)
        {
            return Err(crate::error::VortexRdfError::InvalidInput(format!(
                "zone {zone} holds codes {}..={}, its minimum above its maximum",
                mins[zone], maxes[zone]
            )));
        }
        let bounds = mins.iter().min().zip(maxes.iter().max());
        Ok(Self {
            bounds: bounds.map(|(&min, &max)| (min, max)),
            mins,
            maxes,
            recorded: None,
            zone_len,
            row_count,
        })
    }

    /// This zone map with each zone's recorded `(code, rows)` pairs, as a
    /// build counts them (`vortexrdf.value_counts` over each zone).
    pub(crate) fn with_records(mut self, records: RecordedZones) -> Result<Self> {
        if records.len() as u64 != self.zones() {
            return Err(crate::error::VortexRdfError::InvalidInput(format!(
                "{} recorded zones for {} zone bounds",
                records.len(),
                self.zones()
            )));
        }
        self.recorded = Some(records);
        Ok(self)
    }

    /// The whole column's exact `(min, max)`: the smallest of its zones'
    /// minimums and the largest of their maximums, folded once when the map
    /// is made. A residual asks it before the zones ([`eq_on_bounds`]).
    /// `None` for a column of no rows.
    pub(crate) fn column_bounds(&self) -> Option<(u64, u64)> {
        self.bounds
    }

    /// Each zone's `(min, max)`, in zone order.
    #[cfg(test)]
    pub(crate) fn zone_bounds_list(&self) -> Vec<(u64, u64)> {
        self.mins
            .iter()
            .copied()
            .zip(self.maxes.iter().copied())
            .collect()
    }

    /// Zone `zone`'s exact `(min, max)`.
    pub(crate) fn zone_bounds(&self, zone: u64) -> (u64, u64) {
        (self.mins[zone as usize], self.maxes[zone as usize])
    }

    /// How zone `zone` stands against `codes`, by its exact bounds
    /// ([`ZoneCodes::on_bounds`]) and then, where they settle nothing, the
    /// values it recorded ([`ZoneCodes::on_records`]): `Some(false)` where no
    /// row holds an admitted code, `Some(true)` where every one does, `None`
    /// where neither is known. Inline: a read asks it of every zone it
    /// checks, from [`ZoneSet`](super::zone_set::ZoneSet) in another module.
    #[inline]
    pub(crate) fn holds(&self, zone: u64, codes: &ZoneCodes) -> Option<bool> {
        let (min, max) = self.zone_bounds(zone);
        codes
            .on_bounds(min, max)
            .or_else(|| codes.on_records(self.recorded_pairs(zone)?))
    }

    /// Each zone's recorded `(code, rows)` pairs, `None` without them.
    #[cfg(feature = "file-io")]
    pub(crate) fn recorded(&self) -> Option<&RecordedZones> {
        self.recorded.as_ref()
    }

    /// This zone map with the values `states` records for each zone (the
    /// zone table's `vortexrdf.value_counts` column), decoded once
    /// ([`decode_states`]).
    fn with_recorded(mut self, states: ArrayRef) -> Result<Self> {
        if states.len() as u64 != self.zones() {
            return Err(crate::error::VortexRdfError::InvalidInput(format!(
                "{} recorded zones for {} zone bounds",
                states.len(),
                self.zones()
            )));
        }
        let rows = |zone| {
            let rows = self.zone_rows(zone);
            rows.end - rows.start
        };
        self.recorded = Some(decode_states(states, rows)?);
        Ok(self)
    }

    /// `column`'s zone map, read through `source`: `None` when `column` is
    /// not a non-nullable unsigned column zoned with exact bounds
    /// ([`ExactZoneMap`]), or a bound is null. The values each zone holds
    /// come with it where the zone table records them.
    pub(crate) async fn read(
        column: &LayoutRef,
        source: &Arc<dyn SegmentSource>,
    ) -> Result<Option<Self>> {
        if !is_unsigned_column(column.dtype()) {
            return Ok(None);
        }
        let Some(map) = ExactZoneMap::of(column) else {
            return Ok(None);
        };
        let table = map.read_table(source).await?;
        Self::of_table(&table, map.zone_len as u64, column.row_count())
    }

    /// The zone map of `column`, a non-nullable unsigned column zoned every
    /// [`ZONE_ROWS`] rows, as a build takes it: the zone table Vortex's
    /// writer records for it ([`zone_table`] of [`exact_bound_aggregates`]),
    /// decoded. `None` for a column of no rows.
    pub(crate) fn of_column(column: &ArrayRef) -> Result<Option<Self>> {
        if column.is_empty() {
            return Ok(None);
        }
        let table = zone_table(column, &exact_bound_aggregates())?;
        Self::of_table(&table, ZONE_ROWS as u64, column.len() as u64)
    }

    /// The zone map whose zone table is `table`, `zone_len` rows a zone but
    /// the last and `row_count` rows in all: each zone's exact bounds,
    /// unsigned and widened to `u64`, with the values each zone holds where
    /// the table records them. `None` when the table lacks a bound, holds a
    /// null one or bounds of another type; an error when its zones do not
    /// cover `row_count` rows in zones of `zone_len`.
    pub(crate) fn of_table(
        table: &StructArray,
        zone_len: u64,
        row_count: u64,
    ) -> Result<Option<Self>> {
        use crate::zone_stats::value_counts::{state_dtype, value_counts};
        use vortex_array::arrays::PrimitiveArray;

        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let Some((maxes, mins)) = bounds_of::<PrimitiveArray>(table, &mut ctx)? else {
            return Ok(None);
        };
        if !maxes.ptype().is_unsigned_int() || !mins.ptype().is_unsigned_int() {
            return Ok(None);
        }
        // A column of another dtype under the statistic's name is not one
        // this store wrote: its zones are left to their bounds.
        let states = table
            .unmasked_field_by_name_opt(value_counts().to_string())
            .filter(|states| states.dtype() == &state_dtype())
            .cloned();
        let zones = Self::from_bounds(
            widened(mins, &mut ctx)?,
            widened(maxes, &mut ctx)?,
            zone_len,
            row_count,
        )?;
        match states {
            Some(states) => zones.with_recorded(states).map(Some),
            None => Ok(Some(zones)),
        }
    }

    /// Rows per zone, the last zone's excepted.
    pub(crate) fn zone_len(&self) -> u64 {
        self.zone_len
    }

    /// How many zones the column has.
    pub(crate) fn zones(&self) -> u64 {
        self.mins.len() as u64
    }

    /// The rows the zones cover.
    pub(crate) fn row_count(&self) -> u64 {
        self.row_count
    }

    /// The column's rows in zone `zone`: [`zone_len`](Self::zone_len) of
    /// them from its first, or to the column's end.
    pub(crate) fn zone_rows(&self, zone: u64) -> std::ops::Range<u64> {
        zone * self.zone_len..((zone + 1) * self.zone_len).min(self.row_count)
    }

    /// The rows of zone `zone` holding a code of `codes`, as the zone
    /// recorded them: `Some(0)` for a recorded zone without any; `None` for a
    /// zone that held more values than the statistic records, and for every
    /// zone of a column without it. Inline, as [`holds`](Self::holds).
    #[inline]
    pub(crate) fn recorded_rows(&self, zone: u64, codes: &ZoneCodes) -> Option<u64> {
        Some(
            self.recorded_pairs(zone)?
                .iter()
                .filter(|&&(code, _)| codes.admits(code))
                .map(|&(_, rows)| u64::from(rows))
                .sum(),
        )
    }

    /// Zone `zone`'s recorded `(code, rows)` pairs, ascending by code:
    /// `None` for a zone that held more values than the statistic records,
    /// and for every zone of a column without it.
    fn recorded_pairs(&self, zone: u64) -> Option<&[(u64, u32)]> {
        let zone = usize::try_from(zone).ok()?;
        self.recorded.as_ref()?.get(zone)?.as_deref()
    }
}

/// How rows of exact bounds `min..=max` stand against `x = code`:
/// `Some(false)` where none can hold `code` (it lies outside the bounds),
/// `Some(true)` where every one does (`min = max = code`), `None` where the
/// bounds settle neither, as crossed bounds (`min` above `max`, which no
/// rows' bounds are) settle nothing. The store's one rule for `x = c` on exact bounds,
/// a file's footer and zones and an in-memory column's statistics alike: it
/// refutes where Vortex's own falsifier of `x = c` does, and proves where
/// its satisfier does on a column without nulls. Read off the bounds
/// directly, for a read asks it of a column and of every zone it touches on
/// every call, where building and evaluating Vortex's proofs cost tens of
/// µs a column, more than many reads' whole compare.
pub(crate) fn eq_on_bounds(min: u64, max: u64, code: u64) -> Option<bool> {
    if min > max {
        None
    } else if code < min || code > max {
        Some(false)
    } else if min == code && max == code {
        Some(true)
    } else {
        None
    }
}

/// The footer's exact `(min, max)` of `file`'s top-level `u64` column
/// `column` (a store file's quad table: its footer statistics); `None`
/// when the file keeps no exact bounds for it. The column's entry is found
/// by a scan of the file's few paths, where `get_by_path` would index every
/// one on its first call, and only its two bounds are read, where
/// `to_stats_set` converts every statistic: a handle's first keep on a
/// column asks them before anything else is read.
#[cfg(feature = "file-io")]
pub(crate) fn footer_bounds(file: &vortex_file::VortexFile, column: &str) -> Option<(u64, u64)> {
    use vortex_aggregates::stat_aggregate_fn;
    use vortex_array::stats::Stat;

    use crate::observe::observe;

    observe!(FooterBounds(column.to_string()));
    let stats = file.file_stats()?;
    let at = stats
        .paths()
        .iter()
        .position(|path| matches!(path.parts(), [field] if field.as_name() == Some(column)))?;
    let (aggregates, dtype) = stats.get(at);
    if !dtype.is_unsigned_int() {
        return None;
    }
    let bound = |stat| {
        let value = aggregates.get(&stat_aggregate_fn(stat)?).as_exact()?;
        u64::try_from(&value).ok()
    };
    Some((bound(Stat::Min)?, bound(Stat::Max)?))
}

/// Whether `dtype` is a non-nullable unsigned integer: a code column's, or
/// the typed object's kind's.
pub(crate) fn is_unsigned_column(dtype: &vortex_array::dtype::DType) -> bool {
    use vortex_array::dtype::{DType, Nullability};
    matches!(dtype, DType::Primitive(ptype, Nullability::NonNullable) if ptype.is_unsigned_int())
}

/// `bounds`, an unsigned zone table column, widened to `u64`.
fn widened(
    bounds: vortex_array::arrays::PrimitiveArray,
    ctx: &mut ExecutionCtx,
) -> Result<vortex_buffer::Buffer<u64>> {
    use vortex_array::IntoArray as _;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::builtins::ArrayBuiltins as _;
    use vortex_array::dtype::{DType, Nullability, PType};

    if bounds.ptype() == PType::U64 {
        return Ok(bounds.into_buffer::<u64>());
    }
    Ok(bounds
        .into_array()
        .cast(DType::Primitive(PType::U64, Nullability::Nullable))?
        .execute::<PrimitiveArray>(ctx)?
        .into_buffer::<u64>())
}

/// A zone table's exact `(max, min)` columns executed to `A`: `None` when
/// the table lacks either or either holds a null.
fn bounds_of<A: Executable>(table: &StructArray, ctx: &mut ExecutionCtx) -> Result<Option<(A, A)>> {
    let aggregates = exact_bound_aggregates();
    let max = bound_column(table, &aggregates[0].to_string(), ctx)?;
    let min = bound_column(table, &aggregates[1].to_string(), ctx)?;
    Ok(max.zip(min))
}

/// Each zone's `(code, rows)` pairs, read from a zone table's
/// `vortexrdf.value_counts` column (of the statistic's dtype) executed once
/// to canonical arrays all through, straight from their buffers. `None` for
/// a zone past the statistic's limit (a null state), and for a record no
/// store writes, whose zone then stands on its bounds alone: lists of
/// unequal lengths, codes not strictly ascending, more than `MAX_VALUES`
/// codes or a zero count ([`pairs`]), or counts that do not sum to the
/// zone's `zone_rows`. So the memo keeps at most `MAX_VALUES` pairs a zone.
///
/// [`pairs`]: crate::zone_stats::value_counts::pairs
fn decode_states(states: ArrayRef, zone_rows: impl Fn(u64) -> u64) -> Result<RecordedZones> {
    use crate::zone_stats::value_counts::pairs;
    use vortex_array::arrays::listview::{ListViewArrayExt as _, ListViewArraySlotsExt as _};
    use vortex_array::arrays::struct_::StructArrayExt as _;
    use vortex_array::arrays::{ListViewArray, PrimitiveArray};
    use vortex_array::{IntoArray as _, RecursiveCanonical};

    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let states = states
        .execute::<RecursiveCanonical>(&mut ctx)?
        .0
        .into_array()
        .execute::<StructArray>(&mut ctx)?;
    let recorded = states
        .struct_validity()
        .execute_mask(states.len(), &mut ctx)?;
    let mut list = |name: &str| -> Result<(ListViewArray, PrimitiveArray)> {
        let list = states
            .unmasked_field_by_name(name)?
            .clone()
            .execute::<ListViewArray>(&mut ctx)?;
        let elements = list
            .elements()
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        Ok((list, elements))
    };
    let (codes, code_items) = list("values")?;
    let (counts, count_items) = list("counts")?;
    let (code_items, count_items) = (code_items.as_slice::<u64>(), count_items.as_slice::<u32>());
    let mut zones = Vec::with_capacity(states.len());
    for zone in 0..states.len() {
        let mut items = |list: &ListViewArray| {
            let start = list.offset_at(zone, &mut ctx);
            start..start.saturating_add(list.size_at(zone, &mut ctx))
        };
        let (codes, counts) = (items(&codes), items(&counts));
        let record = recorded
            .value(zone)
            .then(|| pairs(code_items.get(codes)?, count_items.get(counts)?))
            .flatten()
            .filter(|pairs| {
                pairs.iter().map(|&(_, n)| u64::from(n)).sum::<u64>() == zone_rows(zone as u64)
            });
        zones.push(record.map(Vec::into_boxed_slice));
    }
    Ok(zones)
}

/// Column `name` of a zone table executed to `A`, `None` when the table lacks
/// it or it holds a null.
fn bound_column<A: Executable>(
    table: &StructArray,
    name: &str,
    ctx: &mut ExecutionCtx,
) -> Result<Option<A>> {
    let Ok(column) = table.unmasked_field_by_name(name) else {
        return Ok(None);
    };
    if !column.all_valid(ctx)? {
        return Ok(None);
    }
    Ok(Some(column.clone().execute::<A>(ctx)?))
}

#[cfg(test)]
mod tests;
