//! Reads of a value column by code: the values of a list or a range of
//! codes, a row a code, null at a code with no value in the column
//! ([`CodeValues`]). The type section map says which codes have a value in
//! a column ([`valued_positions`], [`valued_runs`]), and a builder copies
//! those values out of wherever they are held ([`CodeValuesBuilder`]), so
//! equal reads are equal buffers.

use std::ops::Range;

use vortex_buffer::{BitBuffer, BitBufferMut, Buffer};
use vortex_mask::Mask;

use crate::error::{Result, VortexRdfError};
use crate::store::layouts::dictionary::order::{
    TermValue, TypeSection, TypeSectionMap, ValueColumn,
};
use crate::store::layouts::dictionary::term_dict::outside_dictionary;
use crate::store::schema::TermCode;

use super::{ColumnValues, DecimalShape};

/// The values a value column holds for a list or a range of codes, a row
/// a code.
#[derive(Clone, Debug, PartialEq)]
pub struct CodeValues {
    /// The rows' values; 0 or `false` at a null row.
    pub values: ValueBuffer,
    /// Which rows hold a value.
    pub validity: Mask,
}

/// Values of one value column, in the column's type.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum ValueBuffer {
    /// The values of [`ValueColumn::Boolean`].
    Boolean(BitBuffer),
    /// The values of [`ValueColumn::Int`].
    Int(Buffer<i64>),
    /// The values of [`ValueColumn::Decimal`]: whole numbers of
    /// 10^-`scale`, of `precision` digits at most.
    Decimal {
        /// The unscaled values.
        values: Buffer<i128>,
        /// The most digits an unscaled value has, 1 to 38.
        precision: u8,
        /// The digits of the fraction, 0 to 18.
        scale: u8,
    },
    /// The values of [`ValueColumn::Float`].
    Float(Buffer<f32>),
    /// The values of [`ValueColumn::Double`].
    Double(Buffer<f64>),
    /// The values of [`ValueColumn::Number`].
    Number(Buffer<f64>),
    /// The values of [`ValueColumn::Datetime`].
    Datetime(Buffer<i64>),
    /// The values of [`ValueColumn::Date`].
    Date(Buffer<i32>),
    /// The values of [`ValueColumn::TzOffset`].
    TzOffset(Buffer<i16>),
}

/// `visit(position, section, code)` for each of `codes` with a value in
/// `column`, in the codes' order. An `InvalidInput` error at the first code
/// outside the dictionary, whether or not a code before it has a value.
pub(crate) fn valued_positions(
    sections: &TypeSectionMap,
    column: ValueColumn,
    codes: &[TermCode],
    mut visit: impl FnMut(usize, &TypeSection<'_>, TermCode),
) -> Result<()> {
    // The section of the code before: a run of codes of one section is
    // searched for once.
    let mut last: Option<TypeSection<'_>> = None;
    for (position, &code) in codes.iter().enumerate() {
        let section = match last {
            Some(section) if section.codes().contains(&code) => section,
            _ => {
                let index = sections
                    .section_of_code(code)
                    .ok_or_else(|| outside_dictionary(code, sections.term_count() as usize))?;
                *last.insert(sections.section(index))
            }
        };
        if section.holds(column) && code < section.valued().end {
            visit(position, &section, code);
        }
    }
    Ok(())
}

/// The runs of `codes` with a value in `column`, ascending, one a section.
pub(crate) fn valued_runs<'a>(
    sections: &'a TypeSectionMap,
    column: ValueColumn,
    codes: Range<TermCode>,
) -> impl Iterator<Item = (TypeSection<'a>, Range<TermCode>)> {
    let first = sections
        .section_of_code(codes.start)
        .unwrap_or(sections.len());
    (first..sections.len())
        .map(|index| sections.section(index))
        .take_while(move |section| section.codes().start < codes.end)
        .filter(move |section| section.holds(column))
        .map(move |section| {
            let valued = section.valued();
            let run = valued.start.max(codes.start)..valued.end.min(codes.end);
            (section, run)
        })
        .filter(|(_, run)| !run.is_empty())
}

/// How many codes `codes` holds. An `InvalidInput` error unless
/// `code_start() <= start <= end <= code_end()`.
pub(crate) fn check_range(sections: &TypeSectionMap, codes: &Range<TermCode>) -> Result<usize> {
    let (start, end) = (codes.start, codes.end);
    if start > end {
        return Err(VortexRdfError::InvalidInput(format!(
            "the code range {start}..{end} ends before it starts"
        )));
    }
    let past = sections.code_end();
    let outside = if start < sections.code_start() || start > past {
        Some(start)
    } else {
        (end > past).then_some(past)
    };
    match outside {
        Some(code) => Err(outside_dictionary(code, sections.term_count() as usize)),
        None => Ok((end - start) as usize),
    }
}

/// The rows of a read being filled, null until a value is put in them.
pub(crate) struct CodeValuesBuilder {
    column: ValueColumn,
    /// The rows, all in `column`'s values; zero at a null row.
    rows: ColumnValues,
    valid: BitBufferMut,
    decimal: DecimalShape,
}

impl CodeValuesBuilder {
    /// `rows` null rows of `column`, whose decimals are of `decimal`: with
    /// none, of the shape of a lone zero.
    pub(crate) fn nulls(column: ValueColumn, rows: usize, decimal: Option<DecimalShape>) -> Self {
        let mut held = ColumnValues::default();
        match column {
            ValueColumn::Boolean => held.boolean = vec![false; rows],
            ValueColumn::Int => held.int = vec![0; rows],
            ValueColumn::Decimal => held.decimal = vec![0; rows],
            ValueColumn::Float => held.float = vec![0.0; rows],
            ValueColumn::Double => held.double = vec![0.0; rows],
            ValueColumn::Number => held.number = vec![0.0; rows],
            ValueColumn::Datetime => held.datetime = vec![0; rows],
            ValueColumn::Date => held.date = vec![0; rows],
            ValueColumn::TzOffset => held.tz_offset = vec![0; rows],
        }
        Self {
            column,
            rows: held,
            valid: BitBufferMut::new_unset(rows),
            decimal: decimal.unwrap_or(DecimalShape {
                precision: 1,
                scale: 0,
            }),
        }
    }

    /// Rows `at..at + run.len()` take the values `run` of the column.
    pub(crate) fn put_run(&mut self, at: usize, values: &ColumnValues, run: Range<usize>) {
        let to = at..at + run.len();
        self.valid.fill_range(to.start, to.end, true);
        let rows = &mut self.rows;
        match self.column {
            ValueColumn::Boolean => rows.boolean[to].copy_from_slice(&values.boolean[run]),
            ValueColumn::Int => rows.int[to].copy_from_slice(&values.int[run]),
            ValueColumn::Decimal => rows.decimal[to].copy_from_slice(&values.decimal[run]),
            ValueColumn::Float => rows.float[to].copy_from_slice(&values.float[run]),
            ValueColumn::Double => rows.double[to].copy_from_slice(&values.double[run]),
            ValueColumn::Number => rows.number[to].copy_from_slice(&values.number[run]),
            ValueColumn::Datetime => rows.datetime[to].copy_from_slice(&values.datetime[run]),
            ValueColumn::Date => rows.date[to].copy_from_slice(&values.date[run]),
            ValueColumn::TzOffset => rows.tz_offset[to].copy_from_slice(&values.tz_offset[run]),
        }
    }

    /// Each `(row, index)`: the row takes the column's value at the index.
    pub(crate) fn put_each(
        &mut self,
        values: &ColumnValues,
        placed: impl Iterator<Item = (usize, usize)>,
    ) {
        /// The values of `from` placed in `rows`, each row marked valid.
        fn place<T: Copy>(
            rows: &mut [T],
            valid: &mut BitBufferMut,
            from: &[T],
            placed: impl Iterator<Item = (usize, usize)>,
        ) {
            for (row, index) in placed {
                rows[row] = from[index];
                valid.set(row);
            }
        }
        let (rows, valid) = (&mut self.rows, &mut self.valid);
        match self.column {
            ValueColumn::Boolean => place(&mut rows.boolean, valid, &values.boolean, placed),
            ValueColumn::Int => place(&mut rows.int, valid, &values.int, placed),
            ValueColumn::Decimal => place(&mut rows.decimal, valid, &values.decimal, placed),
            ValueColumn::Float => place(&mut rows.float, valid, &values.float, placed),
            ValueColumn::Double => place(&mut rows.double, valid, &values.double, placed),
            ValueColumn::Number => place(&mut rows.number, valid, &values.number, placed),
            ValueColumn::Datetime => place(&mut rows.datetime, valid, &values.datetime, placed),
            ValueColumn::Date => place(&mut rows.date, valid, &values.date, placed),
            ValueColumn::TzOffset => place(&mut rows.tz_offset, valid, &values.tz_offset, placed),
        }
    }

    /// The rows as a read returns them, decimals in the column's scale.
    pub(crate) fn finish(self) -> CodeValues {
        let rows = self.rows;
        let values = match self.column {
            ValueColumn::Boolean => ValueBuffer::Boolean(BitBuffer::from(rows.boolean)),
            ValueColumn::Int => ValueBuffer::Int(Buffer::from(rows.int)),
            ValueColumn::Decimal => {
                let DecimalShape { precision, scale } = self.decimal;
                let mut units = rows.decimal;
                let unit = 10i128.pow(u32::from(TermValue::DECIMAL_SCALE - scale));
                if unit != 1 {
                    // Exact: every value is a whole number of 10^-scale.
                    units.iter_mut().for_each(|value| *value /= unit);
                }
                ValueBuffer::Decimal {
                    values: Buffer::from(units),
                    precision,
                    scale,
                }
            }
            ValueColumn::Float => ValueBuffer::Float(Buffer::from(rows.float)),
            ValueColumn::Double => ValueBuffer::Double(Buffer::from(rows.double)),
            ValueColumn::Number => ValueBuffer::Number(Buffer::from(rows.number)),
            ValueColumn::Datetime => ValueBuffer::Datetime(Buffer::from(rows.datetime)),
            ValueColumn::Date => ValueBuffer::Date(Buffer::from(rows.date)),
            ValueColumn::TzOffset => ValueBuffer::TzOffset(Buffer::from(rows.tz_offset)),
        };
        CodeValues {
            values,
            validity: Mask::from_buffer(self.valid.freeze()),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
