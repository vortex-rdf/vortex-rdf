//! A dictionary's value columns: the native values of its valued terms,
//! each in the column its section names ([`ValueColumn`]), and beside them
//! the timezones of the dates and the dateTimes that have one. A section is
//! searched by its column, but the dates with a timezone by their first
//! moments, which take both columns ([`ZonedDates`]).

pub(crate) mod by_code;

use std::collections::BTreeMap;
use std::ops::Range;

use vortex_array::arrays::{
    BoolArray, ChunkedArray, ConstantArray, DecimalArray, PrimitiveArray, StructArray,
};
use vortex_array::dtype::{DType, DecimalDType, FieldName, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_decimal_value_type};
use vortex_buffer::{BitBuffer, Buffer};
use vortex_mask::{AllOr, Mask};

pub use self::by_code::{CodeValues, ValueBuffer};

use self::by_code::valued_runs;
use super::order::{TermValue, TypeSectionMap, ValueColumn};
use super::storage::COL_DICT_TERM;
use super::term_dict::lower_bound_by;
use crate::error::{Result, VortexRdfError};
use crate::io::read::scan_reader_field_chunks;
use crate::store::schema::TermCode;

/// The values of valued terms by column, each column's in code order: one
/// window's, as its builder hands them over, or a whole dictionary's.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct ColumnValues {
    boolean: Vec<bool>,
    int: Vec<i64>,
    /// In units of 10^-18, as [`TermValue::Decimal`] holds them.
    decimal: Vec<i128>,
    float: Vec<f32>,
    double: Vec<f64>,
    number: Vec<f64>,
    datetime: Vec<i64>,
    date: Vec<i32>,
    tz_offset: Vec<i16>,
}

/// Where the values of a section's valued terms start among those of each
/// column they fill; 0 for a column they do not.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ValueStarts {
    /// Among the values of the section's own column.
    pub(crate) column: usize,
    /// Among the timezones.
    pub(crate) tz_offset: usize,
}

impl ValueStarts {
    /// The start among the values of `column`, one the section fills.
    pub(crate) fn of(self, column: ValueColumn) -> usize {
        match column {
            ValueColumn::TzOffset => self.tz_offset,
            ValueColumn::Boolean
            | ValueColumn::Int
            | ValueColumn::Decimal
            | ValueColumn::Float
            | ValueColumn::Double
            | ValueColumn::Number
            | ValueColumn::Datetime
            | ValueColumn::Date => self.column,
        }
    }
}

/// A run of zoned dates, `days` and `offsets` index by index: terms of one
/// section in code order, so their first moments ascend.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ZonedDates<'a> {
    days: &'a [i32],
    offsets: &'a [i16],
}

impl<'a> ZonedDates<'a> {
    /// The dates of `days`, each at the offset beside it in `offsets`,
    /// which are of one length.
    pub(crate) fn new(days: &'a [i32], offsets: &'a [i16]) -> Self {
        debug_assert_eq!(days.len(), offsets.len(), "a day without its offset");
        Self { days, offsets }
    }
}

/// The indices are from the run's start.
impl ZonedDates<'_> {
    /// The date at `at`; `None` past the last.
    pub(crate) fn get(&self, at: usize) -> Option<TermValue> {
        Some(TermValue::ZonedDate {
            day: *self.days.get(at)?,
            tz_offset: *self.offsets.get(at)?,
        })
    }

    /// The index of the first date that is not `below`, the run's length
    /// when every one is. `below` holds for the run's first dates and for
    /// none after them.
    pub(crate) fn first_not(&self, below: impl Fn(TermValue) -> bool) -> usize {
        lower_bound_by(0..self.days.len(), |at| self.get(at).is_some_and(&below))
    }

    /// The run of the dates that start at `value`'s first moment, and no
    /// date, where it would stand, when none does.
    pub(crate) fn equal_run(&self, value: TermValue) -> Range<usize> {
        let needle = value.order_bits();
        let first = self.first_not(|held| held.order_bits() < needle);
        let past = lower_bound_by(first..self.days.len(), |at| {
            self.get(at).is_some_and(|held| held.order_bits() == needle)
        });
        first..past
    }
}

impl ColumnValues {
    /// Append `value` to the column of its type; a zoned date to its two
    /// columns.
    pub(crate) fn push(&mut self, value: TermValue) {
        match value {
            TermValue::Boolean(value) => self.boolean.push(value),
            TermValue::Int(value) => self.int.push(value),
            TermValue::Decimal(value) => self.decimal.push(value),
            TermValue::Float(value) => self.float.push(value),
            TermValue::Double(value) => self.double.push(value),
            TermValue::Number(value) => self.number.push(value),
            TermValue::Datetime(value) => self.datetime.push(value),
            TermValue::Date(value) => self.date.push(value),
            TermValue::ZonedDate { day, tz_offset } => {
                self.date.push(day);
                self.tz_offset.push(tz_offset);
            }
            TermValue::TzOffset(value) => self.tz_offset.push(value),
        }
    }

    /// Append `other`'s values, whose terms follow these in code order.
    pub(crate) fn append(&mut self, mut other: ColumnValues) {
        self.boolean.append(&mut other.boolean);
        self.int.append(&mut other.int);
        self.decimal.append(&mut other.decimal);
        self.float.append(&mut other.float);
        self.double.append(&mut other.double);
        self.number.append(&mut other.number);
        self.datetime.append(&mut other.datetime);
        self.date.append(&mut other.date);
        self.tz_offset.append(&mut other.tz_offset);
    }

    /// The number of values of `column`.
    pub(crate) fn len(&self, column: ValueColumn) -> usize {
        match column {
            ValueColumn::Boolean => self.boolean.len(),
            ValueColumn::Int => self.int.len(),
            ValueColumn::Decimal => self.decimal.len(),
            ValueColumn::Float => self.float.len(),
            ValueColumn::Double => self.double.len(),
            ValueColumn::Number => self.number.len(),
            ValueColumn::Datetime => self.datetime.len(),
            ValueColumn::Date => self.date.len(),
            ValueColumn::TzOffset => self.tz_offset.len(),
        }
    }

    /// The bytes the values take.
    #[cfg(feature = "file-io")]
    pub(crate) fn heap_bytes(&self) -> usize {
        self.boolean.len()
            + size_of_val(self.int.as_slice())
            + size_of_val(self.decimal.as_slice())
            + size_of_val(self.float.as_slice())
            + size_of_val(self.double.as_slice())
            + size_of_val(self.number.as_slice())
            + size_of_val(self.datetime.as_slice())
            + size_of_val(self.date.as_slice())
            + size_of_val(self.tz_offset.as_slice())
    }

    pub(crate) fn boolean(&self) -> &[bool] {
        &self.boolean
    }

    pub(crate) fn int(&self) -> &[i64] {
        &self.int
    }

    /// The decimals, in units of 10^-18.
    pub(crate) fn decimal(&self) -> &[i128] {
        &self.decimal
    }

    pub(crate) fn float(&self) -> &[f32] {
        &self.float
    }

    pub(crate) fn double(&self) -> &[f64] {
        &self.double
    }

    pub(crate) fn number(&self) -> &[f64] {
        &self.number
    }

    pub(crate) fn datetime(&self) -> &[i64] {
        &self.datetime
    }

    /// The dates' days, as written.
    pub(crate) fn date(&self) -> &[i32] {
        &self.date
    }

    pub(crate) fn tz_offset(&self) -> &[i16] {
        &self.tz_offset
    }

    /// The zoned dates whose days are the values `days` of the `date`
    /// column and whose offsets are the values `offsets` of the `tz_offset`
    /// column. `days` and `offsets` are of one length.
    pub(crate) fn zoned_dates(&self, days: Range<usize>, offsets: Range<usize>) -> ZonedDates<'_> {
        ZonedDates::new(&self.date[days], &self.tz_offset[offsets])
    }
}

impl ColumnValues {
    /// The value at `at` among `column`'s; `None` past its last.
    pub(crate) fn get(&self, column: ValueColumn, at: usize) -> Option<TermValue> {
        Some(match column {
            ValueColumn::Boolean => TermValue::Boolean(*self.boolean.get(at)?),
            ValueColumn::Int => TermValue::Int(*self.int.get(at)?),
            ValueColumn::Decimal => TermValue::Decimal(*self.decimal.get(at)?),
            ValueColumn::Float => TermValue::Float(*self.float.get(at)?),
            ValueColumn::Double => TermValue::Double(*self.double.get(at)?),
            ValueColumn::Number => TermValue::Number(*self.number.get(at)?),
            ValueColumn::Datetime => TermValue::Datetime(*self.datetime.get(at)?),
            ValueColumn::Date => TermValue::Date(*self.date.get(at)?),
            ValueColumn::TzOffset => TermValue::TzOffset(*self.tz_offset.get(at)?),
        })
    }

    /// Among the values `run` of `column`: the index of the first that is
    /// not `below`, `run.end` when every one is. `below` holds for the
    /// run's first values and for none after them.
    pub(crate) fn first_not(
        &self,
        column: ValueColumn,
        run: Range<usize>,
        below: impl Fn(TermValue) -> bool,
    ) -> usize {
        run.start
            + match column {
                ValueColumn::Boolean => {
                    self.boolean[run].partition_point(|&held| below(TermValue::Boolean(held)))
                }
                ValueColumn::Int => {
                    self.int[run].partition_point(|&held| below(TermValue::Int(held)))
                }
                ValueColumn::Decimal => {
                    self.decimal[run].partition_point(|&held| below(TermValue::Decimal(held)))
                }
                ValueColumn::Float => {
                    self.float[run].partition_point(|&held| below(TermValue::Float(held)))
                }
                ValueColumn::Double => {
                    self.double[run].partition_point(|&held| below(TermValue::Double(held)))
                }
                ValueColumn::Number => {
                    self.number[run].partition_point(|&held| below(TermValue::Number(held)))
                }
                ValueColumn::Datetime => {
                    self.datetime[run].partition_point(|&held| below(TermValue::Datetime(held)))
                }
                ValueColumn::Date => {
                    self.date[run].partition_point(|&held| below(TermValue::Date(held)))
                }
                ValueColumn::TzOffset => {
                    self.tz_offset[run].partition_point(|&held| below(TermValue::TzOffset(held)))
                }
            }
    }

    /// Among the values `run` of `column`, which ascend: the run of those
    /// equal to `value`, one of the column's type, and no value, where it
    /// would stand, when none is. `-0.0` equals `0.0`, as it does in the
    /// dictionary's order.
    pub(crate) fn equal_run(
        &self,
        column: ValueColumn,
        run: Range<usize>,
        value: TermValue,
    ) -> Range<usize> {
        let needle = value.order_bits();
        let first = self.first_not(column, run.clone(), |held| held.order_bits() < needle);
        let past = self.first_not(column, first..run.end, |held| held.order_bits() == needle);
        first..past
    }

    /// Where each of `sections` starts among the values of each column it
    /// fills: by section, the number of valued terms the sections before it
    /// name for the column. A `Deserialization` error unless every column
    /// holds one value for each valued term the sections name for it.
    pub(crate) fn section_starts(&self, sections: &TypeSectionMap) -> Result<Box<[ValueStarts]>> {
        let mut named = [0usize; ValueColumn::ALL.len()];
        let starts = sections
            .iter()
            .map(|section| {
                let valued = section.valued();
                let mut starts = ValueStarts::default();
                if let Some(column) = section.column() {
                    starts.column = named[column.index()];
                }
                if section.holds(ValueColumn::TzOffset) {
                    starts.tz_offset = named[ValueColumn::TzOffset.index()];
                }
                for column in section.columns() {
                    named[column.index()] += (valued.end - valued.start) as usize;
                }
                starts
            })
            .collect();
        for column in ValueColumn::ALL {
            let (held, named) = (self.len(column), named[column.index()]);
            if held != named {
                return Err(VortexRdfError::Deserialization(format!(
                    "the dictionary holds {held} values in its {} column, but its type sections \
                     name {named} valued terms for it",
                    column.name()
                )));
            }
        }
        Ok(starts)
    }

    /// Append the values `rows` holds, rows of `column` as a dictionary
    /// child stores them, which `valued` cuts in the pieces its sections
    /// name ([`pieces`]): its null rows give none, and a decimal is taken
    /// in units of 10^-18. A `Deserialization` error for a value at a row
    /// of a null piece or a null at a row of a piece of values, and for a
    /// decimal those units do not hold.
    pub(crate) fn take(
        &mut self,
        column: ValueColumn,
        rows: &ArrayRef,
        valued: &[Piece],
        ctx: &mut ExecutionCtx,
    ) -> Result<()> {
        let misplaced = || {
            VortexRdfError::Deserialization(format!(
                "the dictionary component's {} column holds a value at the row of a term with \
                 none, or none at the row of a valued term",
                column.name()
            ))
        };
        // A run of nulls is one constant: nothing to decode.
        if rows.all_invalid(ctx)? {
            let none = valued.iter().all(|piece| matches!(piece, Piece::Null(_)));
            return if none { Ok(()) } else { Err(misplaced()) };
        }
        let valid = rows.validity()?.execute_mask(rows.len(), ctx)?;
        let mut row = 0;
        for piece in valued {
            let (len, held) = match *piece {
                Piece::Null(len) => (len, false),
                Piece::Values(len) => (len, true),
            };
            let piece = valid.slice(row..row + len);
            if !(if held {
                piece.all_true()
            } else {
                piece.all_false()
            }) {
                return Err(misplaced());
            }
            row += len;
        }
        let primitive = |ctx: &mut ExecutionCtx| rows.clone().execute::<PrimitiveArray>(ctx);
        match column {
            ValueColumn::Boolean => {
                let bits = rows.clone().execute::<BoolArray>(ctx)?.into_bit_buffer();
                match valid.indices() {
                    AllOr::All => self.boolean.extend(bits.iter()),
                    AllOr::None => {}
                    AllOr::Some(held) => {
                        self.boolean.extend(held.iter().map(|&row| bits.value(row)))
                    }
                }
            }
            ValueColumn::Int => extend_valid(&mut self.int, &valid, primitive(ctx)?.as_slice()),
            ValueColumn::Float => extend_valid(&mut self.float, &valid, primitive(ctx)?.as_slice()),
            ValueColumn::Double => {
                extend_valid(&mut self.double, &valid, primitive(ctx)?.as_slice())
            }
            ValueColumn::Number => {
                extend_valid(&mut self.number, &valid, primitive(ctx)?.as_slice())
            }
            ValueColumn::Datetime => {
                extend_valid(&mut self.datetime, &valid, primitive(ctx)?.as_slice())
            }
            ValueColumn::Date => extend_valid(&mut self.date, &valid, primitive(ctx)?.as_slice()),
            ValueColumn::TzOffset => {
                extend_valid(&mut self.tz_offset, &valid, primitive(ctx)?.as_slice())
            }
            ValueColumn::Decimal => {
                let decimals = rows.clone().execute::<DecimalArray>(ctx)?;
                let dtype = decimals.decimal_dtype();
                let outside = || {
                    VortexRdfError::Deserialization(format!(
                        "the dictionary's decimal column, {dtype}, holds a value past 18 \
                         fraction digits or 38 digits in all"
                    ))
                };
                let unit = u32::try_from(dtype.scale())
                    .ok()
                    .and_then(|scale| u32::from(TermValue::DECIMAL_SCALE).checked_sub(scale))
                    .map(|digits| 10i128.pow(digits))
                    .ok_or_else(outside)?;
                match_each_decimal_value_type!(decimals.values_type(), |D| {
                    let unscaled = decimals.buffer::<D>();
                    let mut units = Vec::with_capacity(valid.true_count());
                    for value in valid_of(&valid, unscaled.as_slice()) {
                        let value = <i128 as vortex_array::dtype::BigCast>::from(value);
                        units.push(
                            value
                                .and_then(|value| value.checked_mul(unit))
                                .ok_or_else(outside)?,
                        );
                    }
                    self.decimal.append(&mut units);
                });
            }
        }
        Ok(())
    }
}

/// The values among `rows` at the rows `valid` holds, in row order.
fn valid_of<'a, T: Copy>(valid: &'a Mask, rows: &'a [T]) -> impl Iterator<Item = T> + 'a {
    let (all, held) = match valid.indices() {
        AllOr::All => (rows, &[][..]),
        AllOr::None => (&rows[..0], &[][..]),
        AllOr::Some(held) => (&rows[..0], held),
    };
    all.iter()
        .copied()
        .chain(held.iter().map(move |&row| rows[row]))
}

/// Append to `out` the values among `rows` at the rows `valid` holds.
fn extend_valid<T: Copy>(out: &mut Vec<T>, valid: &Mask, rows: &[T]) {
    out.extend(valid_of(valid, rows));
}

/// How a spill file holds a window's values: column by column in
/// [`ValueColumn::ALL`]'s order, each value little-endian, a boolean one
/// byte. The file is read back by the process that wrote it.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
impl ColumnValues {
    /// The number of values of each column, in [`ValueColumn::ALL`]'s
    /// order.
    pub(crate) fn counts(&self) -> [usize; ValueColumn::ALL.len()] {
        ValueColumn::ALL.map(|column| self.len(column))
    }

    /// The bytes [`encode_into`](Self::encode_into) writes for values of
    /// `counts`.
    pub(crate) fn encoded_len(counts: [usize; ValueColumn::ALL.len()]) -> usize {
        let [
            boolean,
            int,
            decimal,
            float,
            double,
            number,
            datetime,
            date,
            tz_offset,
        ] = counts;
        boolean
            + 8 * int
            + 16 * decimal
            + 4 * float
            + 8 * double
            + 8 * number
            + 8 * datetime
            + 4 * date
            + 2 * tz_offset
    }

    /// Append the values to `out`.
    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        out.reserve(Self::encoded_len(self.counts()));
        out.extend(self.boolean.iter().map(|&value| u8::from(value)));
        out.extend(self.int.iter().flat_map(|value| value.to_le_bytes()));
        out.extend(self.decimal.iter().flat_map(|value| value.to_le_bytes()));
        out.extend(self.float.iter().flat_map(|value| value.to_le_bytes()));
        out.extend(self.double.iter().flat_map(|value| value.to_le_bytes()));
        out.extend(self.number.iter().flat_map(|value| value.to_le_bytes()));
        out.extend(self.datetime.iter().flat_map(|value| value.to_le_bytes()));
        out.extend(self.date.iter().flat_map(|value| value.to_le_bytes()));
        out.extend(self.tz_offset.iter().flat_map(|value| value.to_le_bytes()));
    }

    /// The values of `counts` that [`encode_into`](Self::encode_into) wrote
    /// as `bytes`; `None` when `bytes` is of another length.
    pub(crate) fn decode(counts: [usize; ValueColumn::ALL.len()], bytes: &[u8]) -> Option<Self> {
        if bytes.len() != Self::encoded_len(counts) {
            return None;
        }
        /// The next `count` values of `N` bytes each, read off `bytes`.
        fn take<const N: usize, T>(
            bytes: &mut &[u8],
            count: usize,
            read: impl Fn([u8; N]) -> T,
        ) -> Vec<T> {
            let (values, rest) = bytes.split_at(count * N);
            *bytes = rest;
            // `values` holds `count` whole chunks, and no byte past them.
            let (values, _) = values.as_chunks::<N>();
            values.iter().copied().map(read).collect()
        }
        let [
            boolean,
            int,
            decimal,
            float,
            double,
            number,
            datetime,
            date,
            tz_offset,
        ] = counts;
        let mut bytes = bytes;
        Some(Self {
            boolean: take(&mut bytes, boolean, |[value]: [u8; 1]| value != 0),
            int: take(&mut bytes, int, i64::from_le_bytes),
            decimal: take(&mut bytes, decimal, i128::from_le_bytes),
            float: take(&mut bytes, float, f32::from_le_bytes),
            double: take(&mut bytes, double, f64::from_le_bytes),
            number: take(&mut bytes, number, f64::from_le_bytes),
            datetime: take(&mut bytes, datetime, i64::from_le_bytes),
            date: take(&mut bytes, date, i32::from_le_bytes),
            tz_offset: take(&mut bytes, tz_offset, i16::from_le_bytes),
        })
    }
}

/// The precision and the scale of a decimal column: each value a whole
/// number of 10^-`scale`, of `precision` digits at most.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DecimalShape {
    pub(crate) precision: u8,
    pub(crate) scale: u8,
}

impl DecimalShape {
    /// The shape of a decimal field of `dtype`, one the decimal column is
    /// read from (a scale of 0 to 18: [`ValueColumn::takes`]); `None` for
    /// another type.
    pub(crate) fn of(dtype: &DType) -> Option<Self> {
        let DType::Decimal(decimal, _) = dtype else {
            return None;
        };
        Some(Self {
            precision: decimal.precision(),
            scale: decimal.scale() as u8,
        })
    }
}

/// What a builder has seen of its decimal values: the smallest shape that
/// holds them all is read off it ([`shape`](Self::shape)).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DecimalExtent {
    /// The greatest magnitude, in units of 10^-18; `None` before the first
    /// value.
    magnitude: Option<u128>,
    /// The digits of the longest fraction, trailing zeros apart.
    scale: u8,
}

impl DecimalExtent {
    /// Take in a value of `units` of 10^-18.
    pub(crate) fn note(&mut self, units: i128) {
        let magnitude = units.unsigned_abs();
        self.magnitude = Some(self.magnitude.map_or(magnitude, |seen| seen.max(magnitude)));
        self.scale = self.scale.max(fraction_digits(magnitude));
    }

    /// The smallest shape holding every value taken in: the scale of the
    /// longest fraction, and the digits of the greatest magnitude at that
    /// scale, as many as the scale at least (a decimal's precision counts
    /// its fraction's digits) and one for a zero. `None` with no value.
    pub(crate) fn shape(self) -> Option<DecimalShape> {
        let magnitude = self.magnitude?;
        let unscaled = magnitude / 10u128.pow(u32::from(TermValue::DECIMAL_SCALE - self.scale));
        let digits = unscaled.checked_ilog10().map_or(1, |log| log + 1);
        Some(DecimalShape {
            precision: (digits as u8).max(self.scale),
            scale: self.scale,
        })
    }
}

/// The digits of the fraction of `magnitude`, a count of units of 10^-18,
/// trailing zeros apart: the scale the value needs.
fn fraction_digits(magnitude: u128) -> u8 {
    // A fraction is below 10^18, which a `u64` holds.
    let mut fraction = (magnitude % 10u128.pow(u32::from(TermValue::DECIMAL_SCALE))) as u64;
    if fraction == 0 {
        return 0;
    }
    let mut digits = TermValue::DECIMAL_SCALE;
    while fraction.is_multiple_of(10) {
        fraction /= 10;
        digits -= 1;
    }
    digits
}

/// A run of a value column's rows: every row null, or every row a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Piece {
    /// Rows of terms with no value in the column.
    Null(usize),
    /// Rows of one section's valued part, in value order.
    Values(usize),
}

/// `column`'s rows over `codes`, which one array holds, as pieces: cut where
/// a valued part of the column starts and where it ends, so that the rows
/// between two valued parts are one null piece and each valued part's rows a
/// piece of their own, in value order.
pub(crate) fn pieces(
    sections: &TypeSectionMap,
    column: ValueColumn,
    codes: Range<TermCode>,
) -> Vec<Piece> {
    let rows = |codes: Range<TermCode>| (codes.end - codes.start) as usize;
    let mut pieces = Vec::new();
    // The rows before this code are in `pieces`.
    let mut at = codes.start;
    for (_, held) in valued_runs(sections, column, codes.clone()) {
        if at < held.start {
            pieces.push(Piece::Null(rows(at..held.start)));
        }
        pieces.push(Piece::Values(rows(held.clone())));
        at = held.end;
    }
    if at < codes.end {
        pieces.push(Piece::Null(rows(at..codes.end)));
    }
    pieces
}

/// A resident dictionary's value columns: the values of its valued terms by
/// column, each column's in code order, and the shape of its decimals.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct ValueColumns {
    pub(crate) values: ColumnValues,
    /// The precision and scale the decimal column is written with; `None`
    /// with no decimal.
    pub(crate) decimal: Option<DecimalShape>,
}

/// Where a walk of a dictionary's chunks stands in each column's values: the
/// number of values the chunks before took, in [`ValueColumn::ALL`]'s order.
pub(crate) type ValueCursor = [usize; ValueColumn::ALL.len()];

/// The value fields of a dictionary child: the columns its terms fill, in
/// their fields' order, each with its field's type. A column no term has a
/// value in has no field.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ValueFields(Vec<(ValueColumn, DType)>);

impl ValueFields {
    /// The fields of a dictionary of `sections` whose decimals are of
    /// `decimal`: one per column a section has a valued term in. An
    /// `InvalidOperation` error for decimals of no shape, or of one no
    /// decimal field takes.
    pub(crate) fn of(sections: &TypeSectionMap, decimal: Option<DecimalShape>) -> Result<Self> {
        let mut filled = [false; ValueColumn::ALL.len()];
        for section in sections.iter() {
            if section.valued().is_empty() {
                continue;
            }
            for column in section.columns() {
                filled[column.index()] = true;
            }
        }
        ValueColumn::ALL
            .into_iter()
            .filter(|column| filled[column.index()])
            .map(|column| Ok((column, field_dtype(column, decimal)?)))
            .collect::<Result<_>>()
            .map(Self)
    }

    /// The value fields of a dictionary child of `dtype`: every field
    /// beside the term column, each a value column's by its name and of the
    /// column's type. A `Deserialization` error for a child that is no
    /// struct, for a field no column has the name of, and for a field of
    /// another type than its column's.
    pub(crate) fn of_child(dtype: &DType) -> Result<Self> {
        let DType::Struct(fields, _) = dtype else {
            return Err(VortexRdfError::Deserialization(format!(
                "the dictionary component is no struct of columns: {dtype}"
            )));
        };
        let mut held = Vec::new();
        for (name, dtype) in fields.names().iter().zip(fields.fields()) {
            if name.as_ref() == COL_DICT_TERM {
                continue;
            }
            let column = ValueColumn::ALL
                .into_iter()
                .find(|column| column.name() == name.as_ref())
                .ok_or_else(|| {
                    VortexRdfError::Deserialization(format!(
                        "the dictionary component holds a column this version of vortex-rdf \
                         does not know: {name}"
                    ))
                })?;
            if !column.takes(&dtype) {
                return Err(VortexRdfError::Deserialization(format!(
                    "the dictionary component's {name} column is of a type this version of \
                     vortex-rdf does not read it in: {dtype}"
                )));
            }
            held.push((column, dtype));
        }
        Ok(Self(held))
    }

    /// The value fields a dictionary child declares, each one this version
    /// reads: the fields of its `dtype` ([`of_child`](Self::of_child)), each
    /// following, by `rules`, the rule this version reads its column by, and
    /// among them the column of every valued term `sections` name. A
    /// `Deserialization` error naming the column otherwise: one of another
    /// rule or of none, and valued terms of a column the child does not
    /// hold.
    pub(crate) fn declared(
        dtype: &DType,
        rules: &BTreeMap<String, String>,
        sections: &TypeSectionMap,
    ) -> Result<Self> {
        let fields = Self::of_child(dtype)?;
        for column in fields.columns() {
            let name = column.name();
            match rules.get(name) {
                Some(rule) if rule == column.rule() => {}
                Some(rule) => {
                    return Err(VortexRdfError::Deserialization(format!(
                        "the dictionary component's {name} column follows the rule {rule}, \
                         which this version of vortex-rdf does not know: it reads the column \
                         by {}; open the store with a newer vortex-rdf",
                        column.rule()
                    )));
                }
                None => {
                    return Err(VortexRdfError::Deserialization(format!(
                        "the dictionary component's {name} column declares no rule for its \
                         values"
                    )));
                }
            }
        }
        for section in sections.iter() {
            if section.valued().is_empty() {
                continue;
            }
            let missing = section
                .columns()
                .find(|&column| !fields.columns().any(|held| held == column));
            if let Some(column) = missing {
                return Err(VortexRdfError::Deserialization(format!(
                    "the dictionary component's type sections name valued terms of a {} \
                     column the component does not hold",
                    column.name()
                )));
            }
        }
        Ok(fields)
    }

    /// The values of these columns in the dictionary child `reader` reads,
    /// whose terms' sections are `sections`, the first at row 0: each
    /// column read alone and a leaf at a time, its null rows left out; with
    /// the decimal column's precision and scale. A `Deserialization` error
    /// unless a column's values are at the rows of its valued terms, and
    /// there alone.
    pub(crate) async fn read(
        &self,
        reader: &vortex_layout::LayoutReaderRef,
        sections: &TypeSectionMap,
        ctx: &mut ExecutionCtx,
    ) -> Result<ValueColumns> {
        let mut read = ValueColumns::default();
        for (column, dtype) in &self.0 {
            if let Some(shape) = DecimalShape::of(dtype) {
                read.decimal = Some(shape);
            }
            let mut row: TermCode = 0;
            for rows in scan_reader_field_chunks(reader.clone(), column.name()).await? {
                let codes = row..row + rows.len() as TermCode;
                row = codes.end;
                let valued = pieces(sections, *column, codes);
                read.values.take(*column, &rows, &valued, ctx)?;
            }
        }
        Ok(read)
    }

    /// The columns, in their fields' order.
    pub(crate) fn columns(&self) -> impl Iterator<Item = ValueColumn> + '_ {
        self.0.iter().map(|(column, _)| *column)
    }

    /// The dtype of the dictionary child's chunks: the term column, then a
    /// nullable field per column.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub(crate) fn child_dtype(&self) -> DType {
        let names = std::iter::once(COL_DICT_TERM).chain(self.columns().map(ValueColumn::name));
        let dtypes = std::iter::once(DType::Utf8(Nullability::NonNullable))
            .chain(self.0.iter().map(|(_, dtype)| dtype.clone()))
            .collect();
        DType::Struct(
            vortex_array::dtype::StructFields::new(names.collect(), dtypes),
            Nullability::NonNullable,
        )
    }

    /// The rule each field's values follow, by the field's name.
    pub(crate) fn rules(&self) -> BTreeMap<String, String> {
        self.columns()
            .map(|column| (column.name().to_owned(), column.rule().to_owned()))
            .collect()
    }

    /// One chunk of the dictionary child: `terms`, as stored, the terms of
    /// `codes` in a dictionary of `sections`, and beside them each column's
    /// rows as pieces ([`pieces`]): a piece of nulls one constant, a piece
    /// of values the next of the column's `values` from `at`, which moves
    /// past them. An `InvalidOperation` error when `values` holds fewer
    /// than the sections' valued terms.
    pub(crate) fn chunk(
        &self,
        terms: ArrayRef,
        sections: &TypeSectionMap,
        codes: Range<TermCode>,
        values: &ColumnValues,
        at: &mut ValueCursor,
        ctx: &mut ExecutionCtx,
    ) -> Result<ArrayRef> {
        let rows = terms.len();
        let mut names: Vec<FieldName> = vec![COL_DICT_TERM.into()];
        let mut fields = vec![terms];
        for (column, dtype) in &self.0 {
            let at = &mut at[column.index()];
            let mut held = Vec::new();
            for piece in pieces(sections, *column, codes.clone()) {
                held.push(match piece {
                    Piece::Null(rows) => {
                        ConstantArray::new(Scalar::null(dtype.clone()), rows).into_array()
                    }
                    Piece::Values(rows) => {
                        let run = *at..*at + rows;
                        if run.end > values.len(*column) {
                            return Err(VortexRdfError::InvalidOperation(format!(
                                "the dictionary holds {} values of its {} column, fewer than its \
                                 sections' valued terms",
                                values.len(*column),
                                column.name()
                            )));
                        }
                        *at = run.end;
                        values_array(*column, dtype, values, run, ctx)?
                    }
                });
            }
            names.push(column.name().into());
            fields.push(ChunkedArray::try_new(held, dtype.clone())?.into_array());
        }
        Ok(StructArray::try_new(names.into(), fields, rows, Validity::NonNullable)?.into_array())
    }
}

impl ValueColumn {
    /// Whether a field of `dtype` is one this column is read from: the
    /// column's own type, nullable; for decimals any precision up to 38 and
    /// any scale from 0 to 18 the precision holds.
    fn takes(self, dtype: &DType) -> bool {
        match (self, dtype) {
            (ValueColumn::Decimal, DType::Decimal(decimal, Nullability::Nullable)) => {
                let (precision, scale) = (decimal.precision(), decimal.scale());
                (1..=38).contains(&precision)
                    && u8::try_from(scale)
                        .is_ok_and(|scale| scale <= TermValue::DECIMAL_SCALE && scale <= precision)
            }
            (ValueColumn::Decimal, _) => false,
            (column, dtype) => field_dtype(column, None).is_ok_and(|own| own == *dtype),
        }
    }
}

/// The type of `column`'s field, nullable: the decimal column's of the
/// precision and scale `decimal` gives.
fn field_dtype(column: ValueColumn, decimal: Option<DecimalShape>) -> Result<DType> {
    let nullable = Nullability::Nullable;
    Ok(match column {
        ValueColumn::Boolean => DType::Bool(nullable),
        ValueColumn::Int | ValueColumn::Datetime => DType::Primitive(PType::I64, nullable),
        ValueColumn::Date => DType::Primitive(PType::I32, nullable),
        ValueColumn::TzOffset => DType::Primitive(PType::I16, nullable),
        ValueColumn::Float => DType::Primitive(PType::F32, nullable),
        ValueColumn::Double | ValueColumn::Number => DType::Primitive(PType::F64, nullable),
        ValueColumn::Decimal => {
            let shape = decimal.ok_or_else(|| {
                VortexRdfError::InvalidOperation(
                    "a dictionary of decimals holds no precision and scale for them".into(),
                )
            })?;
            let dtype = DecimalDType::try_new(shape.precision, shape.scale as i8)?;
            DType::Decimal(dtype, nullable)
        }
    })
}

/// The values `run` of `column` among `values`, as an array of the column's
/// field type `dtype`, every row a value.
fn values_array(
    column: ValueColumn,
    dtype: &DType,
    values: &ColumnValues,
    run: Range<usize>,
    ctx: &mut ExecutionCtx,
) -> Result<ArrayRef> {
    let valid = Validity::AllValid;
    Ok(match column {
        ValueColumn::Boolean => {
            let bits: BitBuffer = values.boolean()[run].iter().copied().collect();
            BoolArray::new(bits, valid).into_array()
        }
        ValueColumn::Int => {
            PrimitiveArray::new(Buffer::copy_from(&values.int()[run]), valid).into_array()
        }
        ValueColumn::Float => {
            PrimitiveArray::new(Buffer::copy_from(&values.float()[run]), valid).into_array()
        }
        ValueColumn::Double => {
            PrimitiveArray::new(Buffer::copy_from(&values.double()[run]), valid).into_array()
        }
        ValueColumn::Number => {
            PrimitiveArray::new(Buffer::copy_from(&values.number()[run]), valid).into_array()
        }
        ValueColumn::Datetime => {
            PrimitiveArray::new(Buffer::copy_from(&values.datetime()[run]), valid).into_array()
        }
        ValueColumn::Date => {
            PrimitiveArray::new(Buffer::copy_from(&values.date()[run]), valid).into_array()
        }
        ValueColumn::TzOffset => {
            PrimitiveArray::new(Buffer::copy_from(&values.tz_offset()[run]), valid).into_array()
        }
        ValueColumn::Decimal => {
            let DType::Decimal(decimal, _) = dtype else {
                return Err(VortexRdfError::InvalidOperation(format!(
                    "a decimal column of type {dtype}"
                )));
            };
            decimal_array(&values.decimal()[run], *decimal, ctx)?
        }
    })
}

/// `units`, decimals in units of 10^-18, as an array of `dtype`, every row a
/// value: each a whole number of 10^-scale, held in the integer type the
/// precision takes. An `InvalidOperation` error for a decimal outside
/// `dtype`.
fn decimal_array(units: &[i128], dtype: DecimalDType, ctx: &mut ExecutionCtx) -> Result<ArrayRef> {
    let outside = || {
        VortexRdfError::InvalidOperation(format!("a decimal outside its column's type, {dtype}"))
    };
    let scale = u32::try_from(dtype.scale())
        .ok()
        .filter(|&scale| scale <= u32::from(TermValue::DECIMAL_SCALE))
        .ok_or_else(outside)?;
    let unit = 10i128.pow(u32::from(TermValue::DECIMAL_SCALE) - scale);
    match_each_decimal_value_type!(dtype.canonical_values_type(), |D| {
        let unscaled: Option<Buffer<D>> = units
            .iter()
            .map(|&units| {
                (units % unit == 0)
                    .then(|| <D as vortex_array::dtype::BigCast>::from(units / unit))
                    .flatten()
            })
            .collect();
        let unscaled = unscaled.ok_or_else(outside)?;
        Ok(DecimalArray::try_new(unscaled, dtype, Validity::AllValid, ctx)?.into_array())
    })
}

#[cfg(test)]
pub(crate) mod tests;
