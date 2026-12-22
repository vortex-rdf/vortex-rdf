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
    /// no zone's values.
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
    #[cfg(any(test, feature = "file-io"))]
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
/// bounds settle neither. The store's one rule for `x = c` on exact bounds,
/// a file's footer and zones and an in-memory column's statistics alike: it
/// refutes where Vortex's own falsifier of `x = c` does, and proves where
/// its satisfier does on a column without nulls. Read off the bounds
/// directly, for a read asks it of a column and of every zone it touches on
/// every call, where building and evaluating Vortex's proofs cost tens of
/// µs a column, more than many reads' whole compare.
pub(crate) fn eq_on_bounds(min: u64, max: u64, code: u64) -> Option<bool> {
    if code < min || code > max {
        Some(false)
    } else if min == code && max == code {
        Some(true)
    } else {
        None
    }
}

/// The footer's exact `(min, max)` of `file`'s top-level `u64` column
/// `column` (a store file's quad table: its footer statistics); `None`
/// when the file keeps no exact bounds for it.
#[cfg(feature = "file-io")]
pub(crate) fn footer_bounds(file: &vortex_file::VortexFile, column: &str) -> Option<(u64, u64)> {
    use vortex_array::dtype::FieldPath;
    use vortex_array::stats::Stat;

    use crate::observe::observe;

    observe!(FooterBounds(column.to_string()));
    let (aggregates, dtype) = file
        .file_stats()?
        .get_by_path(&FieldPath::from_name(column))?;
    if !dtype.is_unsigned_int() {
        return None;
    }
    let set = aggregates.to_stats_set();
    let min = set.get_as::<u64>(Stat::Min, dtype).as_exact()?;
    let max = set.get_as::<u64>(Stat::Max, dtype).as_exact()?;
    Some((min, max))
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
mod tests {
    use super::*;

    /// A zone recording more values than the statistic's limit (a record no
    /// store writes) stands on its bounds, as one its writer left null
    /// does: the memo keeps at most `MAX_VALUES` pairs a zone.
    #[test]
    fn records_past_the_limit_stand_on_their_bounds() {
        use crate::zone_stats::value_counts::{state_dtype, state_of};
        use vortex_array::builders::builder_with_capacity_in;
        use vortex_array::memory::BufferAllocatorRef;

        let values: Vec<u64> = (0..1_000).collect();
        let mut counts = vec![1u32; 1_000];
        counts[0] = 8_192 - 999;
        let mut states =
            builder_with_capacity_in(&state_dtype(), 1, BufferAllocatorRef::static_ref());
        states.append_scalar(&state_of(&values, &counts)).unwrap();
        let zones = ColumnZones::from_bounds(
            vortex_buffer::buffer![0u64],
            vortex_buffer::buffer![999u64],
            8_192,
            8_192,
        )
        .unwrap()
        .with_recorded(states.finish())
        .unwrap();
        assert!(
            zones.recorded().unwrap()[0].is_none(),
            "a record past the limit"
        );
    }
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_expr::stats::rewrite::BoundExpressionPruneExt as _;
    use vortex_expr::{eq, lit, root};

    /// Vortex's own zone map of zones with exact bounds `bounds`, `zone_len`
    /// rows each but the last, `row_count` rows in all, and no nulls (the
    /// statistic Vortex's satisfiers ask beside the bounds): the map its
    /// scans prune with.
    fn vortex_zone_map(
        bounds: &[(u64, u64)],
        zone_len: u64,
        row_count: u64,
    ) -> vortex_layout::layouts::zoned::zone_map::ZoneMap {
        use vortex_aggregates::null_count::NullCount;
        use vortex_array::IntoArray as _;
        use vortex_array::aggregate_fn::{AggregateFnVTableExt as _, EmptyOptions};
        use vortex_array::arrays::PrimitiveArray;
        use vortex_array::validity::Validity;

        let column = |bound: fn(&(u64, u64)) -> u64| {
            let values: vortex_buffer::Buffer<u64> = bounds.iter().map(bound).collect();
            PrimitiveArray::new(values, Validity::AllValid).into_array()
        };
        let aggregates: Arc<[AggregateFnRef]> = exact_bound_aggregates()
            .iter()
            .cloned()
            .chain([NullCount.bind(EmptyOptions)])
            .collect();
        let names: Vec<String> = aggregates
            .iter()
            .map(|aggregate| aggregate.to_string())
            .collect();
        let table = StructArray::try_new(
            names.iter().map(String::as_str).collect::<Vec<_>>().into(),
            vec![column(|b| b.1), column(|b| b.0), column(|_| 0)],
            bounds.len(),
            Validity::NonNullable,
        )
        .unwrap();
        vortex_layout::layouts::zoned::zone_map::ZoneMap::try_new(
            DType::Primitive(PType::U64, Nullability::NonNullable),
            table,
            aggregates,
            zone_len,
            row_count,
        )
        .unwrap()
    }

    /// The zones [`ZONE_BOUNDS`] describe: codes below, inside, on and
    /// above every zone's bounds, with a last zone of fewer rows.
    const ZONE_BOUNDS: [(u64, u64); 6] = [(5, 5), (4, 5), (5, 6), (6, 7), (1, 3), (7, 7)];

    /// The store's zone map of [`ZONE_BOUNDS`] beside Vortex's own.
    fn zone_maps() -> (
        ColumnZones,
        vortex_layout::layouts::zoned::zone_map::ZoneMap,
    ) {
        let (zone_len, row_count) = (8_192, 6 * 8_192 - 100);
        let zones = ColumnZones::from_bounds(
            ZONE_BOUNDS.iter().map(|b| b.0).collect(),
            ZONE_BOUNDS.iter().map(|b| b.1).collect(),
            zone_len,
            row_count,
        )
        .unwrap();
        (zones, vortex_zone_map(&ZONE_BOUNDS, zone_len, row_count))
    }

    /// Vortex's own proofs of `predicate` over `map`'s zones: the zones its
    /// falsifier holds on (no row passes), then those its satisfier holds
    /// on (every row passes), `None` where Vortex has no such proof.
    fn vortex_proofs(
        predicate: vortex_expr::Expression,
        map: &vortex_layout::layouts::zoned::zone_map::ZoneMap,
    ) -> (Option<vortex_mask::Mask>, Option<vortex_mask::Mask>) {
        let predicate = predicate
            .bind(&DType::Primitive(PType::U64, Nullability::NonNullable))
            .unwrap();
        let session = vortex_session::VortexSession::empty();
        let falsifier = predicate.falsify(&session).unwrap();
        let satisfier = predicate.satisfy(&session).unwrap();
        let prune =
            |proof: Option<_>| proof.map(|proof| map.prune(&proof, &VORTEX_SESSION).unwrap());
        (prune(falsifier), prune(satisfier))
    }

    /// Whether every code of `min..=max` is admitted.
    fn every_code(codes: &ZoneCodes, min: u64, max: u64) -> bool {
        (min..=max).all(|code| codes.admits(code))
    }

    /// The bounds' rule of `x = c` ([`ColumnZones::holds`] of one code)
    /// refutes a zone exactly where Vortex's own falsifier of `x = c` holds
    /// on it, and proves it exactly where the zone's bounds are the code
    /// alone, which is where Vortex's satisfier holds, for codes below,
    /// inside, on and above every zone's bounds and at the top of the `u64`
    /// range; the recorded values refute a zone whose bounds hold the code
    /// but whose records lack it.
    #[test]
    fn eq_holds_matches_vortex_proofs() {
        let (zones, map) = zone_maps();
        for code in 0..=9u64 {
            let (refuted, satisfied) = vortex_proofs(eq(root(), lit(code)), &map);
            let refuted = refuted.expect("Vortex falsifies an equality");
            let satisfied = satisfied.expect("Vortex satisfies an equality");
            for (zone, &(min, max)) in ZONE_BOUNDS.iter().enumerate() {
                let held = zones.holds(zone as u64, &ZoneCodes::One(code));
                assert_eq!(
                    held == Some(false),
                    refuted.value(zone),
                    "zone {zone}, code {code}: refuted"
                );
                assert_eq!(
                    held == Some(true),
                    min == code && max == code,
                    "zone {zone}, code {code}: proved"
                );
                assert_eq!(
                    held == Some(true),
                    satisfied.value(zone),
                    "zone {zone}, code {code}: satisfied"
                );
            }
        }
        let top = u64::MAX;
        assert_eq!(eq_on_bounds(top, top, top), Some(true));
        assert_eq!(eq_on_bounds(top - 1, top, top), None);
        assert_eq!(eq_on_bounds(top - 1, top - 1, top), Some(false));
        let recorded = recorded_zones(zones);
        let one = ZoneCodes::One;
        assert_eq!(
            recorded.holds(2, &one(5)),
            Some(false),
            "5 in the bounds, not the records"
        );
        assert_eq!(recorded.holds(4, &one(2)), Some(false));
        assert_eq!(
            recorded.holds(3, &one(6)),
            None,
            "a zone that recorded nothing"
        );
        assert_eq!(recorded.holds(1, &one(5)), None);
        assert_eq!(recorded.holds(0, &one(5)), Some(true));
    }

    /// [`ZONE_BOUNDS`]' zones with records of their values: zone 3 records
    /// none.
    fn recorded_zones(zones: ColumnZones) -> ColumnZones {
        zones
            .with_records(vec![
                Some(vec![(5, 8_192)].into()),
                Some(vec![(4, 8_000), (5, 192)].into()),
                Some(vec![(6, 8_192)].into()),
                None,
                Some(vec![(1, 4_000), (3, 4_192)].into()),
                Some(vec![(7, 8_092)].into()),
            ])
            .unwrap()
    }

    /// A set's rule refutes a zone exactly where Vortex's falsifier of the
    /// `or` of its equalities holds on it, for every set of the codes below,
    /// inside and above the zones' bounds; it proves a zone exactly where
    /// the set holds every code of its bounds, wherever Vortex's satisfier
    /// does and on bounds of more than one code, where Vortex has no proof.
    #[test]
    fn set_holds_matches_vortex_proofs() {
        let (zones, map) = zone_maps();
        for bits in 1u32..1 << 9 {
            let codes: vortex_buffer::Buffer<u64> =
                (0..9u64).filter(|code| bits >> code & 1 == 1).collect();
            let predicate =
                vortex_expr::or_collect(codes.iter().map(|&code| eq(root(), lit(code)))).unwrap();
            let (refuted, satisfied) = vortex_proofs(predicate, &map);
            let refuted = refuted.expect("Vortex falsifies an or of equalities");
            let satisfied = satisfied.expect("Vortex satisfies an or of equalities");
            let codes = ZoneCodes::Set(codes);
            for (zone, &(min, max)) in ZONE_BOUNDS.iter().enumerate() {
                let held = zones.holds(zone as u64, &codes);
                assert_eq!(
                    held == Some(false),
                    refuted.value(zone),
                    "zone {zone}, {codes:?}: refuted"
                );
                assert_eq!(
                    held == Some(true),
                    every_code(&codes, min, max),
                    "zone {zone}, {codes:?}: proved"
                );
                assert!(
                    !satisfied.value(zone) || held == Some(true),
                    "zone {zone}, {codes:?}: satisfied"
                );
            }
        }
    }

    /// A range's rule refutes a zone exactly where Vortex's falsifier of
    /// `x >= lo and x < hi` holds on it, and proves it exactly where the
    /// range spans its bounds, which is where Vortex's satisfier holds, for
    /// every range of the codes below, inside and above the zones' bounds.
    #[test]
    fn range_holds_matches_vortex_proofs() {
        use vortex_expr::{and, gt_eq, lt};

        let (zones, map) = zone_maps();
        for lo in 0..=9u64 {
            for hi in lo + 1..=10 {
                let predicate = and(gt_eq(root(), lit(lo)), lt(root(), lit(hi)));
                let (refuted, satisfied) = vortex_proofs(predicate, &map);
                let refuted = refuted.expect("Vortex falsifies a range");
                let satisfied = satisfied.expect("Vortex satisfies a range");
                let codes = ZoneCodes::Range(lo..hi);
                for (zone, &(min, max)) in ZONE_BOUNDS.iter().enumerate() {
                    let held = zones.holds(zone as u64, &codes);
                    assert_eq!(
                        held == Some(false),
                        refuted.value(zone),
                        "zone {zone}, {lo}..{hi}: refuted"
                    );
                    assert_eq!(
                        held == Some(true),
                        every_code(&codes, min, max),
                        "zone {zone}, {lo}..{hi}: proved"
                    );
                    assert_eq!(
                        held == Some(true),
                        satisfied.value(zone),
                        "zone {zone}, {lo}..{hi}: satisfied"
                    );
                }
            }
        }
    }

    /// A zone's records settle a set or a range its bounds leave open: none
    /// where it recorded no admitted code, all where it recorded only
    /// admitted ones; a zone that recorded nothing stays open. Its recorded
    /// rows of a set are the rows of the admitted codes it recorded.
    #[test]
    fn records_settle_sets_and_ranges() {
        let (zones, _) = zone_maps();
        let recorded = recorded_zones(zones);
        let set = |codes: &[u64]| ZoneCodes::Set(codes.iter().copied().collect());
        assert_eq!(recorded.holds(1, &set(&[5, 6])), None);
        assert_eq!(recorded.holds(2, &set(&[5])), Some(false));
        assert_eq!(
            recorded.holds(4, &ZoneCodes::Range(2..3)),
            Some(false),
            "bounds 1..=3 leave 2 open, the records hold no 2"
        );
        assert_eq!(recorded.holds(4, &set(&[1, 3])), Some(true));
        assert_eq!(recorded.holds(3, &set(&[6])), None);
        assert_eq!(recorded.recorded_rows(1, &set(&[4, 5])), Some(8_192));
        assert_eq!(
            recorded.recorded_rows(1, &ZoneCodes::Range(5..9)),
            Some(192)
        );
        assert_eq!(recorded.recorded_rows(2, &set(&[5])), Some(0));
        assert_eq!(recorded.recorded_rows(3, &set(&[6])), None);
    }

    /// A zone table's recorded states as another writer of the statistic
    /// could leave them: a zone whose lists differ in length, whose codes do
    /// not ascend strictly, or whose counts do not sum to its rows reads as
    /// unrecorded, as a zone past the limit does; well-formed zones read as
    /// written, the last one by its own rows.
    #[test]
    fn malformed_records_read_as_unrecorded() {
        use crate::zone_stats::value_counts::{state_dtype, state_of as state};
        use vortex_array::builders::builder_with_capacity_in;
        use vortex_array::memory::BufferAllocatorRef;
        use vortex_array::scalar::Scalar;

        let written = [
            state(&[1, 3], &[5_000, 3_192]),
            state(&[1, 3], &[8_192]),
            state(&[3, 1], &[5_000, 3_192]),
            state(&[2, 2], &[5_000, 3_192]),
            state(&[1, 3], &[5_000, 3_000]),
            Scalar::null(state_dtype()),
            state(&[7], &[100]),
        ];
        let mut states = builder_with_capacity_in(
            &state_dtype(),
            written.len(),
            BufferAllocatorRef::static_ref(),
        );
        for zone in &written {
            states.append_scalar(zone).unwrap();
        }
        let zones = ColumnZones::from_bounds(
            vortex_buffer::buffer![1u64, 1, 1, 2, 1, 0, 7],
            vortex_buffer::buffer![3u64, 3, 3, 2, 3, 9, 7],
            8_192,
            6 * 8_192 + 100,
        )
        .unwrap()
        .with_recorded(states.finish())
        .unwrap();
        let recorded: Vec<Option<Vec<(u64, u32)>>> = zones
            .recorded()
            .unwrap()
            .iter()
            .map(|zone| zone.as_deref().map(<[_]>::to_vec))
            .collect();
        assert_eq!(
            recorded,
            [
                Some(vec![(1, 5_000), (3, 3_192)]),
                None,
                None,
                None,
                None,
                None,
                Some(vec![(7, 100)]),
            ]
        );
        assert_eq!(
            zones.recorded_rows(1, &ZoneCodes::One(3)),
            None,
            "unequal lists"
        );
        assert_eq!(
            zones.holds(2, &ZoneCodes::One(2)),
            None,
            "codes out of order"
        );
    }
}
