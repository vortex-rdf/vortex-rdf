//! The kernels of a grouped aggregate over columns JS holds ([`group_ids`],
//! [`fold_by_group`], [`sum_selections`]), and their answers and those of the
//! two reads of a pattern's column as plain objects whose arrays JS owns.
//! The arguments are read here, uncoerced: the values of a fold are a typed
//! array or a `CodeValues` object ([`ValueArgument`]), copied into wasm
//! memory once. Every rule and refusal of a fold is core's.

use js_sys::{
    Array, ArrayBuffer, BigInt64Array, Float32Array, Float64Array, Int16Array, Int32Array, Object,
    Reflect, Uint8Array,
};
use vortex_rdf_core::columns::{self, FoldError, FoldValues, Sums};
use vortex_rdf_core::{TermCode, ValueColumn};
use wasm_bindgen::prelude::*;

use crate::codes::{code_array, code_to_js, safe_u64};
use crate::error::{js_err, js_range_err, js_type_err};
use crate::probes::{Fields, code_list, shape_of};
use crate::values::{byte_array, parse_column, words};

/// The options of `sumSelections`.
const SELECTION_OPTIONS: [&str; 2] = ["allBut", "validity"];

/// The typed arrays a fold takes values in, for an error message.
const VALUE_ARRAYS: &str = "a Uint8Array, an Int16Array, an Int32Array, a BigInt64Array, \
                            a Float32Array or a Float64Array";

/// Core's [`columns::group_ids`] over code columns, each an array or a
/// `Float64Array`.
#[wasm_bindgen(js_name = groupIds, skip_typescript)]
pub fn group_ids(columns: JsValue) -> Result<JsValue, JsValue> {
    if !Array::is_array(&columns) {
        return Err(js_type_err(format!(
            "groupIds takes an array of code columns, got {}",
            shape_of(&columns)
        )));
    }
    let columns = columns
        .unchecked_ref::<Array>()
        .iter()
        .map(|column| key_column(&column))
        .collect::<Result<Vec<_>, _>>()?;
    let columns: Vec<&[TermCode]> = columns.iter().map(Vec::as_slice).collect();
    let groups = columns::group_ids(&columns)
        .ok_or_else(|| js_type_err("groupIds columns differ in length"))?;
    object([
        ("ids", code_array(&groups.ids)?.into()),
        ("firstRows", code_array(&groups.first_rows)?.into()),
    ])
}

/// Core's [`columns::fold_by_group`].
#[wasm_bindgen(js_name = foldByGroup, skip_typescript)]
pub fn fold_by_group(
    values: JsValue,
    group_ids: JsValue,
    groups: JsValue,
    validity: JsValue,
) -> Result<JsValue, JsValue> {
    let validity = (!validity.is_null_or_undefined()).then_some(validity);
    let values = ValueArgument::read(&values, validity.as_ref())?;
    let group_ids = number_list(&group_ids, "groupIds", "a group id")?;
    let groups = number(&groups, "groups")?;
    // The text of `FoldError::TooManyGroups`, which holds a `usize`.
    let groups = usize::try_from(groups)
        .map_err(|_| js_range_err(format!("cannot hold the partials of {groups} groups")))?;
    let fold = columns::fold_by_group(
        values.rows.as_fold_values(),
        values.validity.as_deref(),
        &group_ids,
        groups,
    )
    .map_err(fold_err)?;
    let answer = object([
        ("length", (fold.counts.len() as f64).into()),
        ("counts", code_array(&fold.counts)?.into()),
        ("nulls", code_array(&fold.nulls)?.into()),
        ("least", row_array(&fold.least).into()),
        ("greatest", row_array(&fold.greatest).into()),
        ("sums", sums_array(&fold.sums)),
        (
            "overflowed",
            byte_array(fold.overflowed.iter().copied()).into(),
        ),
    ])?;
    values.rows.with_scale(answer)
}

/// Core's [`columns::sum_selections`].
#[wasm_bindgen(js_name = sumSelections, skip_typescript)]
pub fn sum_selections(
    values: JsValue,
    rows: JsValue,
    offsets: JsValue,
    options: Option<Object>,
) -> Result<JsValue, JsValue> {
    let mut options = Fields::read(options.as_deref(), "options", "option", &SELECTION_OPTIONS)?;
    let values = ValueArgument::read(&values, options.take("validity").as_ref())?;
    let rows = number_list(&rows, "rows", "a row")?;
    let offsets = number_list(&offsets, "offsets", "an offset")?;
    let all_but = match options.take("allBut") {
        Some(all_but) => all_but.as_bool().ok_or_else(|| {
            js_type_err(format!("allBut is a boolean, got {}", shape_of(&all_but)))
        })?,
        None => false,
    };
    let sums = columns::sum_selections(
        values.rows.as_fold_values(),
        values.validity.as_deref(),
        &rows,
        &offsets,
        all_but,
    )
    .map_err(fold_err)?;
    let answer = object([
        ("length", (sums.counts.len() as f64).into()),
        ("counts", code_array(&sums.counts)?.into()),
        ("nulls", code_array(&sums.nulls)?.into()),
        ("sums", sums_array(&sums.sums)),
        (
            "overflowed",
            byte_array(sums.overflowed.iter().copied()).into(),
        ),
    ])?;
    values.rows.with_scale(answer)
}

/// The answer of `matchCodeBounds`: `{ least, greatest }`, or `null` for no
/// row.
pub(crate) fn bounds_object(bounds: Option<(TermCode, TermCode)>) -> Result<JsValue, JsValue> {
    let Some((least, greatest)) = bounds else {
        return Ok(JsValue::NULL);
    };
    object([
        ("least", code_to_js(least).map_err(js_err)?.into()),
        ("greatest", code_to_js(greatest).map_err(js_err)?.into()),
    ])
}

/// The answer of `matchValueCounts`: `{ codes, counts, length }`.
pub(crate) fn value_counts_object(codes: &[TermCode], counts: &[u64]) -> Result<JsValue, JsValue> {
    object([
        ("codes", code_array(codes)?.into()),
        ("counts", code_array(counts)?.into()),
        ("length", (codes.len() as f64).into()),
    ])
}

/// A plain object of `fields`, set in their order.
fn object<const N: usize>(fields: [(&str, JsValue); N]) -> Result<JsValue, JsValue> {
    let object = Object::new();
    for (key, value) in fields {
        Reflect::set(&object, &key.into(), &value)?;
    }
    Ok(object.into())
}

/// The sums of a fold in the typed array of their type, two 64-bit words a
/// sum for a decimal's ([`words`]), or `null` for values with no sum.
fn sums_array(sums: &Sums) -> JsValue {
    match sums {
        Sums::None => JsValue::NULL,
        Sums::I64(sums) => BigInt64Array::from(sums.as_slice()).into(),
        Sums::I128(sums) => BigInt64Array::from(words(sums).as_slice()).into(),
        Sums::F32(sums) => Float32Array::from(sums.as_slice()).into(),
        Sums::F64(sums) => Float64Array::from(sums.as_slice()).into(),
    }
}

/// The least or the greatest rows of a fold as a `Float64Array`
/// ([`row_numbers`]).
fn row_array(rows: &[u64]) -> Float64Array {
    Float64Array::from(row_numbers(rows).as_slice())
}

/// The least or the greatest rows of a fold as numbers: -1 for core's
/// `u64::MAX`, a group with no value.
fn row_numbers(rows: &[u64]) -> Vec<f64> {
    rows.iter()
        .map(|&row| match row {
            u64::MAX => -1.0,
            // A row of a column in memory is below 2^53, so the cast is
            // exact.
            row => row as f64,
        })
        .collect()
}

/// Core's refusal of a fold as the JS exception value, its text unchanged: a
/// `RangeError` for a number outside its range, a `TypeError` for arguments
/// that do not fit together.
fn fold_err(error: FoldError) -> JsValue {
    match error {
        FoldError::GroupOutOfRange { .. }
        | FoldError::RowOutOfRange { .. }
        | FoldError::TooManyGroups { .. } => js_range_err(error),
        _ => js_type_err(error),
    }
}

/// The codes of one key column of `groupIds`.
fn key_column(column: &JsValue) -> Result<Vec<TermCode>, JsValue> {
    code_list(column, "a key column's")?.ok_or_else(|| {
        js_type_err(format!(
            "a key column is an array or a Float64Array of codes, got {}",
            shape_of(column)
        ))
    })
}

/// The numbers of the argument `name`, an array or a `Float64Array` of
/// integers from 0 to 2^53 − 1. `item` names one of them in the errors, with
/// its article ("a group id").
fn number_list(list: &JsValue, name: &str, item: &str) -> Result<Vec<u64>, JsValue> {
    if Array::is_array(list) {
        let items = list.unchecked_ref::<Array>().iter();
        return items.map(|value| number(&value, item)).collect();
    }
    let Some(numbers) = list.dyn_ref::<Float64Array>() else {
        return Err(js_type_err(format!(
            "{name} is an array or a Float64Array of numbers, got {}",
            shape_of(list)
        )));
    };
    numbers
        .to_vec()
        .into_iter()
        .map(|value| whole_number(value, item).map_err(js_range_err))
        .collect()
}

/// The integer from 0 to 2^53 − 1 that `value`, named by `what`, is.
fn number(value: &JsValue, what: &str) -> Result<u64, JsValue> {
    let number = value
        .as_f64()
        .ok_or_else(|| js_type_err(format!("{what} is a number, got {}", shape_of(value))))?;
    whole_number(number, what).map_err(js_range_err)
}

/// [`safe_u64`] of `value`, or the error naming it by `what`.
fn whole_number(value: f64, what: &str) -> Result<u64, String> {
    safe_u64(value).ok_or_else(|| format!("{what} is an integer from 0 to 2^53 - 1, got {value}"))
}

/// The values of a fold as its caller passes them, and which rows hold one.
struct ValueArgument {
    rows: Rows,
    /// Whether each row holds a value; `None` where every row does.
    validity: Option<Vec<bool>>,
}

impl ValueArgument {
    /// The values of a typed array beside `validity`, or those of a
    /// `CodeValues` object, whose own validity applies: one beside it is
    /// refused.
    fn read(values: &JsValue, validity: Option<&JsValue>) -> Result<Self, JsValue> {
        if let Some(rows) = Rows::of_array(values) {
            let validity = validity.map(bytes_as_bools).transpose()?;
            return Ok(ValueArgument { rows, validity });
        }
        if !values.is_object() || Array::is_array(values) || ArrayBuffer::is_view(values) {
            return Err(js_type_err(format!(
                "values is a CodeValues, {VALUE_ARRAYS}, got {}",
                shape_of(values)
            )));
        }
        if validity.is_some() {
            return Err(js_type_err(
                "a CodeValues has its own validity: pass none beside it",
            ));
        }
        let field = |key: &str| Reflect::get(values, &key.into());
        let rows = match parse_column(&field("column")?)? {
            ValueColumn::Decimal => Rows::of_decimals(&field("values")?, &field("scale")?)?,
            _ => {
                let array = field("values")?;
                Rows::of_array(&array).ok_or_else(|| {
                    js_type_err(format!(
                        "a CodeValues' values is {VALUE_ARRAYS}, got {}",
                        shape_of(&array)
                    ))
                })?
            }
        };
        let validity = Some(bytes_as_bools(&field("validity")?)?);
        Ok(ValueArgument { rows, validity })
    }
}

/// Whether each byte of a validity, a `Uint8Array`, is not 0.
fn bytes_as_bools(validity: &JsValue) -> Result<Vec<bool>, JsValue> {
    let bytes = validity.dyn_ref::<Uint8Array>().ok_or_else(|| {
        js_type_err(format!(
            "a validity is a Uint8Array, got {}",
            shape_of(validity)
        ))
    })?;
    Ok(truths(bytes))
}

/// Whether each of `bytes` is not 0.
fn truths(bytes: &Uint8Array) -> Vec<bool> {
    bytes.to_vec().into_iter().map(|byte| byte != 0).collect()
}

/// A copy of a fold's values, in their native type.
enum Rows {
    Bool(Vec<bool>),
    I16(Vec<i16>),
    I32(Vec<i32>),
    I64(Vec<i64>),
    /// Whole numbers of 10^-`scale`.
    Decimal {
        values: Vec<i128>,
        scale: u64,
    },
    F32(Vec<f32>),
    F64(Vec<f64>),
}

impl Rows {
    /// The values of a typed array, by its class; `None` for a value of
    /// another shape.
    fn of_array(values: &JsValue) -> Option<Self> {
        Some(if let Some(values) = values.dyn_ref::<Uint8Array>() {
            Rows::Bool(truths(values))
        } else if let Some(values) = values.dyn_ref::<Int16Array>() {
            Rows::I16(values.to_vec())
        } else if let Some(values) = values.dyn_ref::<Int32Array>() {
            Rows::I32(values.to_vec())
        } else if let Some(values) = values.dyn_ref::<BigInt64Array>() {
            Rows::I64(values.to_vec())
        } else if let Some(values) = values.dyn_ref::<Float32Array>() {
            Rows::F32(values.to_vec())
        } else {
            Rows::F64(values.dyn_ref::<Float64Array>()?.to_vec())
        })
    }

    /// The decimals of a `CodeValues`: its words, two a row, and its scale.
    fn of_decimals(values: &JsValue, scale: &JsValue) -> Result<Self, JsValue> {
        let words = values.dyn_ref::<BigInt64Array>().ok_or_else(|| {
            js_type_err(format!(
                "a decimal's values is a BigInt64Array of two words a row, got {}",
                shape_of(values)
            ))
        })?;
        let words = words.to_vec();
        let values = decimals(&words).ok_or_else(|| {
            js_type_err(format!(
                "a decimal's values have two words a row, got {} words",
                words.len()
            ))
        })?;
        let scale = number(scale, "a decimal's scale")?;
        Ok(Rows::Decimal { values, scale })
    }

    fn as_fold_values(&self) -> FoldValues<'_> {
        match self {
            Rows::Bool(values) => FoldValues::Bool(values),
            Rows::I16(values) => FoldValues::I16(values),
            Rows::I32(values) => FoldValues::I32(values),
            Rows::I64(values) => FoldValues::I64(values),
            Rows::Decimal { values, .. } => FoldValues::I128(values),
            Rows::F32(values) => FoldValues::F32(values),
            Rows::F64(values) => FoldValues::F64(values),
        }
    }

    /// `answer`, a fold of these values, with the scale of its sums where
    /// they are decimals.
    fn with_scale(&self, answer: JsValue) -> Result<JsValue, JsValue> {
        if let Rows::Decimal { scale, .. } = self {
            Reflect::set(&answer, &"scale".into(), &(*scale as f64).into())?;
        }
        Ok(answer)
    }
}

/// The 128-bit integers `words` holds, two 64-bit words each, the low one
/// first: [`words`](crate::values::words) read back. `None` for an odd
/// number of words.
fn decimals(words: &[i64]) -> Option<Vec<i128>> {
    let (pairs, []) = words.as_chunks::<2>() else {
        return None;
    };
    let value = |&[low, high]: &[i64; 2]| (i128::from(high) << 64) | i128::from(low as u64);
    Some(pairs.iter().map(value).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A decimal's words read back as the integer they were cut from,
    /// whatever its sign and past 64 bits, and half a decimal is none.
    #[test]
    fn decimals_are_read_back_from_their_words() {
        let values = [
            -50,
            125,
            9_999_999_999_999_999_999_950,
            i128::MIN,
            i128::MAX,
        ];
        assert_eq!(decimals(&words(&values)), Some(values.to_vec()));
        assert_eq!(decimals(&[-50, -1]), Some(vec![-50]));
        assert_eq!(decimals(&[]), Some(Vec::new()));
        assert_eq!(decimals(&[1, 0, 1]), None);
    }

    /// The row of a group with no value is -1, any other the number it is.
    #[test]
    fn no_row_is_minus_one() {
        assert_eq!(row_numbers(&[0, u64::MAX, 7]), [0.0, -1.0, 7.0]);
    }

    /// Only an integer from 0 to 2^53 − 1 is taken, and the error says which
    /// argument was given what.
    #[test]
    fn a_number_out_of_range_is_named() {
        assert_eq!(whole_number(3.0, "a row"), Ok(3));
        for value in [-1.0, 0.5, f64::NAN, 2f64.powi(53)] {
            let expected = format!("a row is an integer from 0 to 2^53 - 1, got {value}");
            assert_eq!(whole_number(value, "a row"), Err(expected));
        }
    }
}
