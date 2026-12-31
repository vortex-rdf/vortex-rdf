//! The values of a value column read by code (core's [`CodeValues`]) as a JS
//! value: a plain object, api.d.ts's `CodeValues`, whose typed arrays JS
//! owns, so it holds no wasm memory and needs no freeing. What a read is
//! given, its column and its codes, is parsed here too, uncoerced.

use std::ops::Range;

use js_sys::{
    Array, ArrayBuffer, BigInt64Array, Float32Array, Float64Array, Int16Array, Int32Array, Object,
    Reflect, Uint8Array,
};
use vortex_rdf_core::{CodeValues, TermCode, ValueBuffer, ValueColumn, VortexRdfError};
use wasm_bindgen::JsValue;

use crate::error::{core_err, js_type_err};
use crate::probes::{code_list, code_range, one_of, type_of};

/// How the messages of [`code_list`] and [`code_range`] name what a value
/// read is given.
const READ: &str = "a value read's";

/// The column `name` spells; a `TypeError` for a value that is no string,
/// and one listing core's names for any other text.
pub(crate) fn parse_column(name: &JsValue) -> Result<ValueColumn, JsValue> {
    let Some(name) = name.as_string() else {
        return Err(js_type_err(format!(
            "a value column is a string, got {}",
            type_of(name)
        )));
    };
    ValueColumn::from_name(&name).ok_or_else(|| {
        js_type_err(format!(
            "unknown value column {name:?}: expected {}",
            one_of(&ValueColumn::ALL.map(ValueColumn::name))
        ))
    })
}

/// The codes `valuesOfCodes` is given.
pub(crate) fn parse_codes(codes: &JsValue) -> Result<Vec<TermCode>, JsValue> {
    code_list(codes, READ)?.ok_or_else(|| {
        js_type_err(format!(
            "valuesOfCodes takes an array or a Float64Array of codes, got {}",
            shape_of(codes)
        ))
    })
}

/// The range `valuesOfRange` is given, as written: core refuses a reversed
/// one.
pub(crate) fn parse_range(codes: &JsValue) -> Result<Range<TermCode>, JsValue> {
    code_range(codes, READ)?.ok_or_else(|| {
        js_type_err(format!(
            "valuesOfRange takes a code range ({{ start, end }}, the half-open codes \
             start <= code < end), got {}",
            shape_of(codes)
        ))
    })
}

/// What `value` is, for an error message: its `typeof`, or `null` or the kind
/// of array where that would say `object`.
fn shape_of(value: &JsValue) -> String {
    if value.is_null() {
        "null".to_owned()
    } else if Array::is_array(value) {
        "an array".to_owned()
    } else if ArrayBuffer::is_view(value) {
        "a typed array".to_owned()
    } else {
        type_of(value)
    }
}

/// What a read of `column` answered as a `CodeValues` object: the values in
/// the typed array of the column's type, two 64-bit words a row for a decimal
/// ([`words`]), and the precision and scale of the decimal column alone. An
/// `InvalidOperation` for a type of values this binding has no array for.
pub(crate) fn values_object(column: ValueColumn, read: &CodeValues) -> Result<JsValue, JsValue> {
    let mut shape = None;
    // Each `from` copies into an array JS owns, never a view of wasm memory,
    // which the memory's growth would detach.
    let values: JsValue = match &read.values {
        ValueBuffer::Boolean(bits) => byte_array(bits.iter()).into(),
        ValueBuffer::Int(values) | ValueBuffer::Datetime(values) => {
            BigInt64Array::from(values.as_slice()).into()
        }
        ValueBuffer::Decimal {
            values,
            precision,
            scale,
        } => {
            shape = Some((*precision, *scale));
            BigInt64Array::from(words(values).as_slice()).into()
        }
        ValueBuffer::Float(values) => Float32Array::from(values.as_slice()).into(),
        ValueBuffer::Double(values) | ValueBuffer::Number(values) => {
            Float64Array::from(values.as_slice()).into()
        }
        ValueBuffer::Date(values) => Int32Array::from(values.as_slice()).into(),
        ValueBuffer::TzOffset(values) => Int16Array::from(values.as_slice()).into(),
        _ => {
            return Err(core_err(VortexRdfError::InvalidOperation(format!(
                "the JS binding cannot read the value column \"{}\"",
                column.name()
            ))));
        }
    };
    let validity = byte_array(read.validity.iter());
    let object = Object::new();
    let set = |key: &str, value: JsValue| Reflect::set(&object, &key.into(), &value);
    set("column", column.name().into())?;
    set("length", validity.length().into())?;
    set("values", values)?;
    set("validity", validity.into())?;
    if let Some((precision, scale)) = shape {
        set("precision", precision.into())?;
        set("scale", scale.into())?;
    }
    Ok(object.into())
}

/// A JS-owned `Uint8Array` of 1 for each `true` and 0 for each `false`.
fn byte_array(bits: impl Iterator<Item = bool>) -> Uint8Array {
    Uint8Array::from(bits.map(u8::from).collect::<Vec<u8>>().as_slice())
}

/// Each value's two 64-bit words, the low one first.
fn words(values: &[i128]) -> Vec<i64> {
    values
        .iter()
        .flat_map(|&value| [value as i64, (value >> 64) as i64])
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A decimal crosses as the two words of its unscaled value, the low one
    /// first, whatever its sign and past 64 bits.
    #[test]
    fn a_decimal_is_two_words_the_low_one_first() {
        assert_eq!(
            words(&[-50, 125, 9_999_999_999_999_999_999_950]),
            [-50, -1, 125, 0, 1_864_712_049_423_024_078, 542]
        );
        assert_eq!(words(&[]), Vec::<i64>::new());
    }
}
