use std::sync::Arc;

use super::*;
use crate::observe::{Event, Recorder};
use crate::store::layouts::dictionary::DictSnapshot;
use crate::store::layouts::dictionary::order::testing::{
    DATE_CELLS, DATETIME_CELLS, dates, datetimes,
};
use crate::store::layouts::dictionary::order::{OrderedBy, TermKey, TermValue};
use crate::store::layouts::dictionary::verdicts::tests::{dictionary, every_kind_of_term};
use crate::store::test_hooks::CodeBase;

/// A read's rows as the model's values, `None` at a null, whose slot is
/// checked to hold 0 or `false`.
pub(crate) fn rows_of(read: &CodeValues) -> Vec<Option<TermValue>> {
    let slots: Vec<TermValue> = match &read.values {
        ValueBuffer::Boolean(bits) => bits.iter().map(TermValue::Boolean).collect(),
        ValueBuffer::Int(values) => values.iter().copied().map(TermValue::Int).collect(),
        ValueBuffer::Decimal { values, scale, .. } => {
            let unit = 10i128.pow(u32::from(18 - scale));
            let units = values.iter().map(|value| value * unit);
            units.map(TermValue::Decimal).collect()
        }
        ValueBuffer::Float(values) => values.iter().copied().map(TermValue::Float).collect(),
        ValueBuffer::Double(values) => values.iter().copied().map(TermValue::Double).collect(),
        ValueBuffer::Number(values) => values.iter().copied().map(TermValue::Number).collect(),
        ValueBuffer::Datetime(values) => values.iter().copied().map(TermValue::Datetime).collect(),
        ValueBuffer::Date(values) => values.iter().copied().map(TermValue::Date).collect(),
        ValueBuffer::TzOffset(values) => values.iter().copied().map(TermValue::TzOffset).collect(),
    };
    assert_eq!(slots.len(), read.validity.len());
    slots
        .into_iter()
        .enumerate()
        .map(|(row, slot)| {
            if read.validity.value(row) {
                return Some(slot);
            }
            let zero = match slot {
                TermValue::Boolean(value) => !value,
                TermValue::Int(value) | TermValue::Datetime(value) => value == 0,
                TermValue::Date(value) => value == 0,
                TermValue::ZonedDate { .. } => unreachable!("a column holds a day or an offset"),
                TermValue::TzOffset(value) => value == 0,
                TermValue::Decimal(value) => value == 0,
                TermValue::Float(value) => value.to_bits() == 0,
                TermValue::Double(value) | TermValue::Number(value) => value.to_bits() == 0,
            };
            assert!(zero, "null row {row} holds {slot:?}");
            None
        })
        .collect()
}

/// Codes in any order and repeated read as the values the model parses from
/// their terms' spellings, null for a term with none in the column, and no
/// term is decompressed.
#[test]
fn values_of_codes_are_the_values_their_spellings_give() {
    for base in [0, 1 << 33] {
        let _base = (base > 0).then(|| CodeBase::set(base));
        let (dict, terms) = dictionary(every_kind_of_term());
        let dict = DictSnapshot(Arc::new(dict));
        // Every rank, descending, then every seventh again.
        let ranks: Vec<usize> = (0..terms.len())
            .rev()
            .chain((0..terms.len()).step_by(7))
            .collect();
        let codes: Vec<TermCode> = ranks.iter().map(|&rank| base + rank as TermCode).collect();
        let mut rec = Recorder::start();
        for column in ValueColumn::ALL {
            let read = dict.values_of_codes(column, &codes).unwrap();
            let want: Vec<Option<TermValue>> = ranks
                .iter()
                .map(|&rank| {
                    TermKey::of(&terms[rank])
                        .cells()
                        .find(|cell| cell.column() == column)
                })
                .collect();
            assert!(want.iter().any(Option::is_some) && want.iter().any(Option::is_none));
            assert_eq!(
                format!("{:?}", rows_of(&read)),
                format!("{want:?}"),
                "{column:?}"
            );
        }
        assert_eq!(rec.take_count(&Event::TermDecompressed), 0);
        // The hook counts: a decode does decompress.
        dict.decode(base + terms.len() as TermCode - 1).unwrap();
        assert_eq!(rec.take_count(&Event::TermDecompressed), 1);
    }
}

/// A range reads as the list of its codes does, bit for bit and at any code
/// base: every row set inside a valued part, null over a tail and over the
/// sections of other columns, wherever the range starts and ends. A valued
/// part's terms ascend by value, and its column alone does where the part
/// is ordered by one column.
#[test]
fn values_of_a_range_are_the_columns_slice() {
    for base in [0, 1 << 33] {
        let _base = (base > 0).then(|| CodeBase::set(base));
        let (dict, terms) = dictionary(every_kind_of_term());
        let dict = DictSnapshot(Arc::new(dict));
        let len = terms.len() as TermCode;
        let same = |column, codes: Range<TermCode>| {
            let codes_of: Vec<TermCode> = codes.clone().collect();
            let list = dict.values_of_codes(column, &codes_of).unwrap();
            let read = dict.values_of_range(column, codes).unwrap();
            assert_eq!(read, list);
            assert_eq!(
                format!("{:?}", rows_of(&read)),
                format!("{:?}", rows_of(&list))
            );
            read
        };
        let (mut valued, mut tails, mut inside, mut by_two) = (0, 0, 0, 0);
        for section in dict.sections().iter() {
            let Some(column) = section.column() else {
                continue;
            };
            let part = section.valued();
            let read = same(column, part.clone());
            assert!(read.validity.all_true());
            let ascend = |bits: &[u128]| bits.windows(2).all(|pair| pair[0] <= pair[1]);
            let ranks = (part.start - base) as usize..(part.end - base) as usize;
            let values: Vec<u128> = terms[ranks]
                .iter()
                .map(|term| TermKey::of(term).value().unwrap().order_bits())
                .collect();
            assert!(ascend(&values), "{:?}", section.label());
            let bits: Vec<u128> = rows_of(&read)
                .iter()
                .map(|v| v.unwrap().order_bits())
                .collect();
            match section.ordered_by() {
                Some(OrderedBy::Column(by)) => {
                    assert_eq!(by, column);
                    assert!(ascend(&bits), "{:?}", section.label());
                }
                Some(OrderedBy::ZonedDates) => {
                    assert!(!ascend(&bits), "no day descends");
                    by_two += 1;
                }
                None => panic!("a column and no order"),
            }
            valued += bits.len();
            if bits.len() >= 3 {
                let read = same(column, part.start + 1..part.end - 1);
                assert!(read.validity.all_true());
                assert_eq!(read.validity.len(), bits.len() - 2);
                inside += 1;
            }
            let whole = same(column, section.codes());
            let tail = section.tail().end - section.tail().start;
            assert_eq!(whole.validity.false_count() as TermCode, tail);
            tails += tail;
        }
        assert!(valued > 100 && tails > 0 && inside > 0);
        assert_eq!(by_two, 1, "the dates with a timezone");
        for column in ValueColumn::ALL {
            same(column, base..base + len); // every section
            same(column, base + len / 3..base + 2 * len / 3); // across sections
            same(column, base + len / 3..base + len / 3); // no code
        }
    }
}

/// The dictionary of [`datetimes`] after the integers `1` and `2`, whose
/// values are in another column: the codes of the dateTimes start at 2.
pub(crate) fn datetimes_after_integers() -> Vec<String> {
    let mut terms: Vec<String> = ["1", "2"]
        .map(|lexical| format!("\"{lexical}\"^^<http://www.w3.org/2001/XMLSchema#integer>"))
        .into();
    terms.extend(datetimes());
    terms
}

/// What `column` holds for each of [`datetimes`], by code, after `before`
/// codes of no value in it.
pub(crate) fn datetime_rows(column: ValueColumn, before: usize) -> Vec<Option<TermValue>> {
    let cells = DATETIME_CELLS.map(|(micros, tz_offset)| match column {
        ValueColumn::Datetime => micros.map(TermValue::Datetime),
        ValueColumn::TzOffset => tz_offset.map(TermValue::TzOffset),
        other => panic!("{other:?} holds no dateTime"),
    });
    std::iter::repeat_n(None, before).chain(cells).collect()
}

/// A dateTime's instant and its offset read by code out of their two
/// columns, a list's and a range's, null where a term has none: the
/// offsets' first value is the first dateTime's with a timezone, whatever
/// valued terms are before it in the `datetime` column and in others.
#[test]
fn a_datetimes_columns_read_by_code() {
    for (terms, before) in [(datetimes(), 0), (datetimes_after_integers(), 2)] {
        let (dict, sorted) = dictionary(terms.clone());
        assert_eq!(sorted, terms);
        let dict = DictSnapshot(Arc::new(dict));
        let len = terms.len() as TermCode;
        for column in [ValueColumn::Datetime, ValueColumn::TzOffset] {
            let mut want = datetime_rows(column, before);
            let range = dict.values_of_range(column, 0..len).unwrap();
            assert_eq!(rows_of(&range), want, "{column:?}");
            // From inside the dateTimes with a timezone.
            let first = before + 7;
            let part = dict.values_of_range(column, first as TermCode..len);
            assert_eq!(rows_of(&part.unwrap()), want[first..], "{column:?}");
            let codes: Vec<TermCode> = (0..len).rev().collect();
            let list = dict.values_of_codes(column, &codes).unwrap();
            want.reverse();
            assert_eq!(rows_of(&list), want, "{column:?}");
        }
    }
}

/// What `column` holds for each of [`dates`], by code.
pub(crate) fn date_rows(column: ValueColumn) -> Vec<Option<TermValue>> {
    let cells = DATE_CELLS.map(|(day, tz_offset)| match column {
        ValueColumn::Date => day.map(TermValue::Date),
        ValueColumn::TzOffset => tz_offset.map(TermValue::TzOffset),
        other => panic!("{other:?} holds no date"),
    });
    cells.into()
}

/// A date's day as written and its offset read by code out of their two
/// columns, a list's and a range's, null where a term has none; and a
/// term's value, with no search, is the two together.
#[test]
fn a_dates_columns_read_by_code() {
    let (dict, terms) = dictionary(dates());
    assert_eq!(terms, dates());
    for (code, term) in terms.iter().enumerate() {
        let value = TermKey::of(term).value();
        assert_eq!(dict.value_at(code as TermCode), value, "{term}");
    }
    let dict = DictSnapshot(Arc::new(dict));
    for column in [ValueColumn::Date, ValueColumn::TzOffset] {
        let mut want = date_rows(column);
        let range = dict.values_of_range(column, 0..9).unwrap();
        assert_eq!(rows_of(&range), want, "{column:?}");
        let codes: Vec<TermCode> = (0..9).rev().collect();
        let list = dict.values_of_codes(column, &codes).unwrap();
        want.reverse();
        assert_eq!(rows_of(&list), want, "{column:?}");
    }
}

/// Decimals read as whole numbers of the column's scale, whatever each
/// one's own fraction, and a column the dictionary does not hold reads as
/// null.
#[test]
fn decimals_read_in_the_columns_precision_and_scale() {
    let decimal =
        |lexical: &str| format!("\"{lexical}\"^^<http://www.w3.org/2001/XMLSchema#decimal>");
    let (dict, _) = dictionary(["12.25", "x", "-0.5", "1.5"].map(decimal).to_vec());
    let dict = DictSnapshot(Arc::new(dict));
    let want = CodeValues {
        values: ValueBuffer::Decimal {
            values: Buffer::from(vec![-50i128, 150, 1225, 0]),
            precision: 4,
            scale: 2,
        },
        validity: Mask::from_iter([true, true, true, false]),
    };
    let range = dict.values_of_range(ValueColumn::Decimal, 0..4).unwrap();
    assert_eq!(range, want);
    let list = dict.values_of_codes(ValueColumn::Decimal, &[0, 1, 2, 3]);
    assert_eq!(list.unwrap(), want);

    let (dict, _) = dictionary(vec!["<a>".to_owned()]);
    let dict = DictSnapshot(Arc::new(dict));
    let no_decimal = ValueBuffer::Decimal {
        values: Buffer::from(vec![0i128]),
        precision: 1,
        scale: 0,
    };
    let no_int = ValueBuffer::Int(Buffer::from(vec![0i64]));
    for (column, values) in [
        (ValueColumn::Decimal, no_decimal),
        (ValueColumn::Int, no_int),
    ] {
        let want = CodeValues {
            values,
            validity: Mask::new_false(1),
        };
        assert_eq!(dict.values_of_range(column, 0..1).unwrap(), want);
        assert_eq!(dict.values_of_codes(column, &[0]).unwrap(), want);
    }
}

/// A code no term has, alone or among good ones, and a range that is
/// reversed or leaves the dictionary at either end are `InvalidInput`; no
/// code at all reads as no row.
#[test]
fn codes_outside_the_dictionary_are_invalid_input() {
    for base in [0, 1 << 33] {
        let _base = (base > 0).then(|| CodeBase::set(base));
        let (dict, terms) = dictionary(every_kind_of_term());
        let dict = DictSnapshot(Arc::new(dict));
        let end = base + terms.len() as TermCode;
        let invalid = |read: Result<CodeValues>| {
            assert!(
                matches!(read, Err(VortexRdfError::InvalidInput(_))),
                "{read:?}"
            )
        };
        for codes in [
            vec![end],
            vec![base, end, base],
            vec![TermCode::MAX],
            vec![base.wrapping_sub(1)],
        ] {
            invalid(dict.values_of_codes(ValueColumn::Int, &codes));
        }
        invalid(dict.values_of_range(ValueColumn::Int, base..end + 1));
        invalid(dict.values_of_range(ValueColumn::Int, end + 1..end + 1));
        invalid(dict.values_of_range(ValueColumn::Int, end..base)); // reversed
        if base > 0 {
            invalid(dict.values_of_range(ValueColumn::Int, base - 1..end));
        }
        let none = dict.values_of_range(ValueColumn::Int, end..end).unwrap();
        assert_eq!(none.validity.len(), 0);
        let none = dict.values_of_codes(ValueColumn::Int, &[]).unwrap();
        assert_eq!(none.validity.len(), 0);
    }
}
