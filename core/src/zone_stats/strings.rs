//! The zone map of a string column ([`StringZones`]): for each 8,192-row
//! zone, the bounds Vortex's writer records for a Utf8 column (its default
//! zone aggregates, `vortex.bounded_max(64)` and `vortex.bounded_min(64)`),
//! and whether the zone holds a null (`vortex.null_count`). A bound keeps
//! at most [`STRING_BOUND_BYTES`]: a longer minimum is cut to a prefix,
//! which sorts below it, and a longer maximum is cut and raised past it,
//! or is unknown where no string of that length sorts above it. A build
//! computes a column's zone table with the writer's own aggregates
//! ([`string_zone_table`]), a load reads the one its file carries; one
//! decoder reads both ([`StringZones::of_table`]), so a built store's zones
//! are its file's. The rule of `x = v` on a zone is Vortex's own
//! ([`StringZones::holds`]).

use std::num::NonZeroUsize;
use std::sync::Arc;

use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::struct_::StructArrayExt as _;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::{ArrayRef, ExecutionCtx, VortexSessionExecute as _};
use vortex_layout::LayoutRef;
use vortex_layout::segments::SegmentSource;

use crate::error::{Result, VortexRdfError};
use crate::session::VORTEX_SESSION;
use crate::store::array::StrColReader;
use crate::zone_stats::zone_map::{ZONE_ROWS, read_zone_table, zone_table, zone_table_layout};

/// The bytes a string zone bound keeps: Vortex's default for the bounded
/// zone aggregates (`default_bounded_stat_max_bytes`, which vortex-layout
/// does not export), so a build's bounds are those its writer records.
pub(crate) const STRING_BOUND_BYTES: usize = 64;

/// The zone aggregates a Utf8 column's zone table holds, in the order
/// Vortex's writer records them (the stock `default_zoned_aggregate_fns`,
/// less the NaN count a string column has none of): the bounded maximum,
/// the bounded minimum and the null count.
pub(crate) fn string_zone_aggregates() -> Arc<[AggregateFnRef]> {
    use vortex_aggregates::bounded_max::{BoundedMax, BoundedMaxOptions};
    use vortex_aggregates::bounded_min::{BoundedMin, BoundedMinOptions};
    use vortex_aggregates::null_count::NullCount;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt as _, EmptyOptions};

    let max_bytes = NonZeroUsize::new(STRING_BOUND_BYTES).expect("a bound keeps bytes");
    Arc::from([
        BoundedMax.bind(BoundedMaxOptions { max_bytes }),
        BoundedMin.bind(BoundedMinOptions { max_bytes }),
        NullCount.bind(EmptyOptions),
    ])
}

/// The zone table Vortex's zoned writer records for `column`, a Utf8
/// column zoned every [`ZONE_ROWS`] rows: [`zone_table`] of
/// [`string_zone_aggregates`]. Each zone's bounded maximum and minimum
/// share one pass over its strings, cached on its slice.
pub(crate) fn string_zone_table(column: &ArrayRef) -> Result<StructArray> {
    zone_table(column, &string_zone_aggregates())
}

/// A zone's upper bound ([`StringZones`]).
#[derive(Clone, Debug, PartialEq, Eq)]
enum ZoneMax {
    /// The zone holds no value but nulls.
    Empty,
    /// The zone's largest value has no bound within
    /// [`STRING_BOUND_BYTES`]: no string that long sorts above it.
    Unknown,
    /// No value of the zone sorts above this: its largest, or that cut and
    /// raised past it.
    Known(Box<[u8]>),
}

/// A string column's zone map: each zone's lower bound (its smallest value,
/// or a prefix of it), its upper bound ([`ZoneMax`]) and whether it holds a
/// null, the bounds Vortex's writer records for the column. How a zone
/// stands against `x = v` is [`holds`](Self::holds), the column's whole
/// bounds [`on_column`](Self::on_column).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct StringZones {
    /// Each zone's lower bound, `None` for a zone of nulls alone.
    mins: Vec<Option<Box<[u8]>>>,
    maxes: Vec<ZoneMax>,
    /// Whether each zone holds no null.
    null_free: Vec<bool>,
    /// The whole column's bounds, the zones' folded
    /// ([`on_column`](Self::on_column)): the lowest lower bound, the highest
    /// upper bound (unknown where any zone's is) and whether no zone holds
    /// a null.
    column: (Option<Box<[u8]>>, ZoneMax, bool),
    /// Rows per zone, the last zone's excepted.
    zone_len: u64,
    /// The rows the zones cover.
    row_count: u64,
}

impl StringZones {
    /// The zone map whose zone table (a row per zone, a column per
    /// aggregate of [`string_zone_aggregates`], named as it prints) is
    /// `table`, `zone_len` rows a zone but the last and `row_count` rows in
    /// all: `None` when the table lacks an aggregate, or its zones do not
    /// cover `row_count` rows in zones of `zone_len`.
    pub(crate) fn of_table(
        table: &StructArray,
        zone_len: u64,
        row_count: u64,
    ) -> Result<Option<Self>> {
        let zones = table.len();
        if zone_len == 0 || row_count.div_ceil(zone_len) != zones as u64 {
            return Ok(None);
        }
        let aggregates = string_zone_aggregates();
        let column = |at: usize| table.unmasked_field_by_name_opt(aggregates[at].to_string());
        let (Some(maxes), Some(mins), Some(nulls)) = (column(0), column(1), column(2)) else {
            return Ok(None);
        };
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let maxes = decode_maxes(maxes, &mut ctx)?;
        let mins = decode_strings(mins, &mut ctx)?;
        // A zone whose count is null (left out, as a foreign writer may)
        // may hold nulls: only a known count of none is null-free.
        let counted = nulls.validity()?.execute_mask(nulls.len(), &mut ctx)?;
        let nulls = nulls.clone().execute::<PrimitiveArray>(&mut ctx)?;
        let null_free: Vec<bool> = nulls
            .as_slice::<u64>()
            .iter()
            .enumerate()
            .map(|(zone, &n)| counted.value(zone) && n == 0)
            .collect();
        let column = (
            mins.iter().flatten().min().cloned(),
            fold_maxes(&maxes),
            null_free.iter().all(|&free| free),
        );
        Ok(Some(Self {
            mins,
            maxes,
            null_free,
            column,
            zone_len,
            row_count,
        }))
    }

    /// The zone map of `column`, a Utf8 column zoned every [`ZONE_ROWS`]
    /// rows, as a build takes it: its zone table as Vortex's writer records
    /// it ([`string_zone_table`]), decoded.
    pub(crate) fn of_column(column: &ArrayRef) -> Result<Self> {
        let table = string_zone_table(column)?;
        Self::of_table(&table, ZONE_ROWS as u64, column.len() as u64)?.ok_or_else(|| {
            VortexRdfError::InvalidInput("a built zone table is not a string zone map".into())
        })
    }

    /// `column`'s zone map as its file carries it: a Utf8 column zoned with
    /// every aggregate of [`string_zone_aggregates`] in [`ZONE_ROWS`]-row
    /// zones, its zone table read through `source` and decoded
    /// ([`of_table`](Self::of_table)). `None` for any other column, one
    /// zoned in zones of another length included: those would not line up
    /// with an in-memory copy of its rows.
    pub(crate) async fn read(
        column: &LayoutRef,
        source: &Arc<dyn SegmentSource>,
    ) -> Result<Option<Self>> {
        if !matches!(column.dtype(), vortex_array::dtype::DType::Utf8(_)) {
            return Ok(None);
        }
        let Some((table, zone_len)) = zone_table_layout(column, &string_zone_aggregates()) else {
            return Ok(None);
        };
        if zone_len != ZONE_ROWS {
            return Ok(None);
        }
        let table = read_zone_table(&table, source).await?;
        Self::of_table(&table, zone_len as u64, column.row_count())
    }

    /// How zone `zone` stands against `x = value`, by Vortex's own rule:
    /// `Some(false)` where `value` sorts below the zone's lower bound or
    /// above a known upper bound, as Vortex's falsifier prunes the zone;
    /// `Some(true)` where both bounds are `value` and the zone holds no
    /// null, as its satisfier proves it; `None` otherwise, a zone of nulls
    /// alone included.
    pub(crate) fn holds(&self, zone: u64, value: &[u8]) -> Option<bool> {
        let zone = usize::try_from(zone).ok()?;
        eq_on_string_bounds(
            self.mins.get(zone)?.as_deref(),
            self.maxes.get(zone)?,
            *self.null_free.get(zone)?,
            value,
        )
    }

    /// How the whole column stands against `x = value`: the rule of
    /// [`holds`](Self::holds) on the zones' folded bounds. A residual asks
    /// it before the zones.
    pub(crate) fn on_column(&self, value: &[u8]) -> Option<bool> {
        let (min, max, null_free) = &self.column;
        eq_on_string_bounds(min.as_deref(), max, *null_free, value)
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
}

/// How rows bounded below by `min` and above by `max`, of which none is
/// null where `null_free`, stand against `x = value`
/// ([`StringZones::holds`]).
fn eq_on_string_bounds(
    min: Option<&[u8]>,
    max: &ZoneMax,
    null_free: bool,
    value: &[u8],
) -> Option<bool> {
    let below = min.is_some_and(|min| value < min);
    let above = matches!(max, ZoneMax::Known(max) if value > &**max);
    if below || above {
        return Some(false);
    }
    let only = min == Some(value) && matches!(max, ZoneMax::Known(max) if &**max == value);
    (only && null_free).then_some(true)
}

/// The highest of `maxes`: unknown where any is, empty where every one is.
fn fold_maxes(maxes: &[ZoneMax]) -> ZoneMax {
    let mut folded = ZoneMax::Empty;
    for max in maxes {
        folded = match (folded, max) {
            (ZoneMax::Unknown, _) | (_, ZoneMax::Unknown) => return ZoneMax::Unknown,
            (ZoneMax::Empty, max) => max.clone(),
            (ZoneMax::Known(high), ZoneMax::Known(max)) if **max > *high => {
                ZoneMax::Known(max.clone())
            }
            (high, _) => high,
        };
    }
    folded
}

/// Each row of `strings`, a nullable Utf8 column: its bytes, `None` where
/// it is null.
fn decode_strings(strings: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<Vec<Option<Box<[u8]>>>> {
    let valid = strings.validity()?.execute_mask(strings.len(), ctx)?;
    let strings = strings.clone().execute::<VarBinViewArray>(ctx)?;
    let reader = StrColReader::new(&strings);
    Ok((0..strings.len())
        .map(|row| valid.value(row).then(|| Box::from(reader.bytes_at(row))))
        .collect())
}

/// Each zone's upper bound from the bounded maximum's partial states
/// (`{bound, unknown}`, a null state for a zone of nulls alone), as
/// Vortex reads them back: a null state or a null bound is empty, an
/// unknown one unknown.
fn decode_maxes(states: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<Vec<ZoneMax>> {
    use vortex_aggregates::bounded_max::{BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN};

    let states = states.clone().execute::<StructArray>(ctx)?;
    let present = states.struct_validity().execute_mask(states.len(), ctx)?;
    let bounds = decode_strings(states.unmasked_field_by_name(BOUNDED_MAX_BOUND)?, ctx)?;
    let unknown = states
        .unmasked_field_by_name(BOUNDED_MAX_UNKNOWN)?
        .clone()
        .execute::<BoolArray>(ctx)?
        .into_bit_buffer();
    Ok(bounds
        .into_iter()
        .enumerate()
        .map(
            |(zone, bound)| match (present.value(zone), unknown.value(zone), bound) {
                (false, _, _) => ZoneMax::Empty,
                (true, true, _) => ZoneMax::Unknown,
                (true, false, Some(bound)) => ZoneMax::Known(bound),
                (true, false, None) => ZoneMax::Empty,
            },
        )
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::IntoArray as _;
    use vortex_array::arrays::VarBinViewArray;
    use vortex_array::dtype::{DType, Nullability};
    use vortex_expr::stats::rewrite::BoundExpressionPruneExt as _;
    use vortex_expr::{eq, lit, root};

    use crate::zone_stats::zone_map::ZONE_ROWS;

    /// 70 bytes: `x` 63 times, then `tail`, padded with `.`.
    fn long(tail: &str) -> String {
        let mut value = "x".repeat(63);
        value.push_str(tail);
        while value.len() < 70 {
            value.push('.');
        }
        value
    }

    /// The rows of [`zones`]' column, zone by zone: one value alone; three
    /// values; values past 64 bytes, cut; values whose cut maximum has no
    /// greater string (`U+10FFFF` throughout), so it is unknown; one value
    /// beside nulls; nulls alone; a cut inside a two-byte character, in a
    /// last zone of fewer rows.
    fn zone_values() -> Vec<Vec<Option<String>>> {
        let full = |values: &[Option<String>]| -> Vec<Option<String>> {
            (0..ZONE_ROWS)
                .map(|i| values[i % values.len()].clone())
                .collect()
        };
        let some = |value: &str| Some(value.to_string());
        let top = "\u{10FFFF}".repeat(18);
        let accented = format!("{}é{}", "a".repeat(63), "z".repeat(8));
        vec![
            full(&[some("b")]),
            full(&[some("a"), some("b"), some("c")]),
            full(&[Some(long("a")), Some(long("b"))]),
            full(&[Some(top.clone()), some("m")]),
            full(&[some("b"), None]),
            full(&[None]),
            (0..100).map(|_| Some(accented.clone())).collect(),
        ]
    }

    /// The column of [`zone_values`]' rows, nullable.
    fn zones_column() -> ArrayRef {
        let rows: Vec<Option<String>> = zone_values().into_iter().flatten().collect();
        VarBinViewArray::from_iter_nullable_str(rows).into_array()
    }

    /// The values the rule is asked of: below, inside, on and above every
    /// zone's bounds, past 64 bytes on either side of a cut, and in the
    /// characters a cut must not split.
    fn probes() -> Vec<String> {
        let top = "\u{10FFFF}".repeat(18);
        let accented = format!("{}é{}", "a".repeat(63), "z".repeat(8));
        let mut probes: Vec<String> = ["", "0", "a", "b", "bb", "c", "m", "z"]
            .into_iter()
            .map(str::to_string)
            .collect();
        probes.extend([long("a"), long("b"), long("c"), long("")]);
        probes.push("x".repeat(64));
        probes.push("x".repeat(63) + "b");
        probes.push(top.clone());
        probes.push(top[..64].to_string());
        probes.push(accented.clone());
        probes.push(accented[..63].to_string());
        probes.push(accented[..65].to_string());
        probes
    }

    /// Vortex's own proofs of `x = value` over the zone map of `table`: the
    /// zones its falsifier holds on (no row passes), then those its
    /// satisfier holds on (every row passes).
    fn vortex_proofs(
        table: &StructArray,
        rows: u64,
        value: &str,
    ) -> (vortex_mask::Mask, vortex_mask::Mask) {
        let dtype = DType::Utf8(Nullability::Nullable);
        let map = vortex_layout::layouts::zoned::zone_map::ZoneMap::try_new(
            dtype.clone(),
            table.clone(),
            string_zone_aggregates(),
            ZONE_ROWS as u64,
            rows,
        )
        .unwrap();
        let predicate = eq(root(), lit(value)).bind(&dtype).unwrap();
        let session = vortex_session::VortexSession::empty();
        let prune = |proof: Option<_>| {
            map.prune(
                &proof.expect("Vortex has a proof of an equality"),
                &VORTEX_SESSION,
            )
            .unwrap()
        };
        (
            prune(predicate.falsify(&session).unwrap()),
            prune(predicate.satisfy(&session).unwrap()),
        )
    }

    /// The rule of `x = v` on a string zone ([`StringZones::holds`])
    /// refutes a zone exactly where Vortex's own falsifier of `x = v` does,
    /// and proves it exactly where Vortex's satisfier does, over the zone
    /// table Vortex's writer records: values below, inside, on and above
    /// every zone's bounds, past the 64 bytes a bound keeps, against an
    /// unknown maximum, beside nulls and in a zone of nulls alone. Each
    /// answer holds of the rows themselves.
    #[test]
    fn string_holds_matches_vortex_proofs() {
        let column = zones_column();
        let rows = column.len() as u64;
        let table = string_zone_table(&column).unwrap();
        let zones = StringZones::of_column(&column).unwrap();
        assert_eq!(zones.zones(), 7);
        assert_eq!(zones.row_count(), rows);
        let values = zone_values();
        for probe in probes() {
            let (refuted, satisfied) = vortex_proofs(&table, rows, &probe);
            for (zone, values) in values.iter().enumerate() {
                let held = zones.holds(zone as u64, probe.as_bytes());
                let what = format!("zone {zone}, {probe:?}");
                assert_eq!(held == Some(false), refuted.value(zone), "{what}: refuted");
                assert_eq!(
                    held == Some(true),
                    satisfied.value(zone),
                    "{what}: satisfied"
                );
                let matching = values.iter().filter(|v| v.as_deref() == Some(&*probe));
                match held {
                    Some(false) => assert_eq!(matching.count(), 0, "{what}: a row holds it"),
                    Some(true) => assert_eq!(matching.count(), values.len(), "{what}"),
                    None => {}
                }
            }
        }
        // The cases the zones were laid out for, so the agreement above is
        // not one of empty proofs.
        let top = "\u{10FFFF}".repeat(18);
        let holds = |zone: u64, value: &str| zones.holds(zone, value.as_bytes());
        assert_eq!(holds(0, "b"), Some(true), "one value alone");
        assert_eq!(holds(1, "bb"), None);
        assert_eq!(holds(1, "z"), Some(false));
        assert_eq!(holds(2, &long("b")), None, "inside cut bounds");
        assert_eq!(holds(2, &long("c")), Some(false), "above a raised cut");
        assert_eq!(holds(2, &long("")), Some(false), "below a cut prefix");
        assert_eq!(holds(3, "a"), Some(false), "below a known minimum");
        assert_eq!(holds(3, &top), None, "under an unknown maximum");
        assert_eq!(holds(3, "z"), None);
        assert_eq!(holds(4, "b"), None, "one value beside nulls");
        assert_eq!(holds(5, "b"), None, "nulls alone");
        assert_eq!(holds(6, "b"), Some(false));
        assert_eq!(holds(6, &"a".repeat(63)), None, "the cut prefix itself");
        assert_eq!((zones.zones(), zones.row_count()), (7, rows));
        assert_eq!(zones.zone_len(), ZONE_ROWS as u64);
    }

    /// A zone whose null count its table leaves out (a null entry, as a
    /// foreign writer may record it) may hold nulls: its bounds being one
    /// value prove no row holds it unless the zone holds no null, so
    /// neither the zone nor the column is known to hold it on every row.
    #[test]
    fn a_missing_null_count_proves_no_zone_whole() {
        use crate::store::array::named_struct;

        let one = std::iter::repeat_n("q", 2 * ZONE_ROWS);
        let column = VarBinViewArray::from_iter_str(one).into_array();
        let written = string_zone_table(&column).unwrap();
        let names: Vec<String> = string_zone_aggregates()
            .iter()
            .map(ToString::to_string)
            .collect();
        let mut fields: Vec<ArrayRef> = names
            .iter()
            .map(|name| written.unmasked_field_by_name(name).unwrap().clone())
            .collect();
        fields[2] = PrimitiveArray::from_option_iter([None, Some(0u64)]).into_array();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let table = named_struct(&names, fields, 2).unwrap();
        let rows = 2 * ZONE_ROWS as u64;
        let zones = StringZones::of_table(&table, ZONE_ROWS as u64, rows)
            .unwrap()
            .unwrap();
        assert_eq!(zones.holds(0, b"q"), None, "a zone of unknown nulls");
        assert_eq!(zones.holds(1, b"q"), Some(true), "a zone of no null");
        assert_eq!(zones.holds(0, b"r"), Some(false), "the bounds still refute");
        assert_eq!(zones.on_column(b"q"), None, "the column may hold nulls");
    }

    /// The whole column's bounds settle what lies below every zone's
    /// minimum or above every known maximum, and nothing a zone may hold;
    /// a column of one value and no null holds it on every row.
    #[test]
    fn column_bounds_settle_values_outside_every_zone() {
        let zones = StringZones::of_column(&zones_column()).unwrap();
        assert_eq!(zones.on_column(b"0"), Some(false), "below every minimum");
        assert_eq!(zones.on_column(b"b"), None);
        assert_eq!(zones.on_column("\u{10FFFF}".repeat(20).as_bytes()), None);
        let one = std::iter::repeat_n("q", 2 * ZONE_ROWS + 1);
        let one = VarBinViewArray::from_iter_str(one).into_array();
        let one = StringZones::of_column(&one).unwrap();
        assert_eq!(one.on_column(b"q"), Some(true));
        assert_eq!(one.on_column(b"r"), Some(false), "above every maximum");
    }
}
