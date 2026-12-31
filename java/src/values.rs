//! The values of a value column read by code (core's [`CodeValues`]) as `CodeValues.java` reads them, and the column a
//! read names. Columns cross by core's names, which `ValueColumn.java` spells.

use jni::Env;
use jni::objects::{JObject, JObjectArray};
use vortex_rdf_core::{CodeValues, ValueBuffer, ValueColumn, VortexRdfError};

use crate::Failure;
use crate::convert::java_array;

/// The refusal of a column name `ValueColumn.java` never sends: a fault of the binding, not of the caller.
const MALFORMED: &str = "an unknown value column";

/// The column `name` spells.
pub(crate) fn column(name: &str) -> Result<ValueColumn, Failure> {
    ValueColumn::from_name(name).ok_or_else(|| MALFORMED.into())
}

/// `{values, boolean[] validity, int[] {precision, scale} or null}` of what a read of `column` answered: the values in
/// the Java array of the column's type, two `long`s a row for a decimal ([`words`]), and the precision and scale of the
/// decimal column alone. `InvalidOperation` for a type of values this binding has no array for.
pub(crate) fn java_values<'local>(
    env: &mut Env<'local>,
    column: ValueColumn,
    read: &CodeValues,
) -> Result<JObjectArray<'local, JObject<'local>>, Failure> {
    let mut shape = None;
    let values: JObject = match &read.values {
        ValueBuffer::Boolean(bits) => java_array(env, &bits.iter().collect::<Vec<bool>>())?.into(),
        ValueBuffer::Int(values) | ValueBuffer::Datetime(values) => java_array(env, values)?.into(),
        ValueBuffer::Decimal {
            values,
            precision,
            scale,
        } => {
            shape = Some([i32::from(*precision), i32::from(*scale)]);
            java_array(env, &words(values))?.into()
        }
        ValueBuffer::Float(values) => java_array(env, values)?.into(),
        ValueBuffer::Double(values) | ValueBuffer::Number(values) => {
            java_array(env, values)?.into()
        }
        ValueBuffer::Date(values) => java_array(env, values)?.into(),
        ValueBuffer::TzOffset(values) => java_array(env, values)?.into(),
        _ => {
            let refusal = format!(
                "the Java binding cannot read the value column \"{}\"",
                column.name()
            );
            return Err(VortexRdfError::InvalidOperation(refusal).into());
        }
    };
    let validity = java_array(env, &read.validity.iter().collect::<Vec<bool>>())?;
    let answer = JObjectArray::<JObject>::new(env, 3, JObject::null())?;
    answer.set_element(env, 0, &values)?;
    answer.set_element(env, 1, &validity)?;
    if let Some(shape) = shape {
        let shape = java_array(env, &shape)?;
        answer.set_element(env, 2, &shape)?;
    }
    Ok(answer)
}

/// Each value's two 64-bit words, the low one first.
pub(crate) fn words(values: &[i128]) -> Vec<i64> {
    values
        .iter()
        .flat_map(|&value| [value as i64, (value >> 64) as i64])
        .collect()
}

/// The values whose [`words`] are `words`; `None` for an odd number of them.
pub(crate) fn joined(words: &[i64]) -> Option<Vec<i128>> {
    let (pairs, []) = words.as_chunks::<2>() else {
        return None;
    };
    let value = |&[low, high]: &[i64; 2]| i128::from(high) << 64 | i128::from(low as u64);
    Some(pairs.iter().map(value).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A decimal crosses as the two words of its unscaled value, the low one first, whatever its sign and past 64 bits.
    #[test]
    fn a_decimal_is_two_words_the_low_one_first() {
        assert_eq!(
            words(&[-50, 125, 9_999_999_999_999_999_999_950]),
            [-50, -1, 125, 0, 1_864_712_049_423_024_078, 542]
        );
        assert_eq!(words(&[]), Vec::<i64>::new());
    }

    /// The words of values join to the values again, a low word whose top bit is set among them; half a value is none.
    #[test]
    fn joined_words_are_the_values() {
        let values = [-50, 125, i128::from(u64::MAX), i128::MIN, i128::MAX, -1, 0];
        assert_eq!(joined(&words(&values)).unwrap(), values);
        assert_eq!(joined(&[1, 0, 2]), None);
    }

    /// A name no column has is a fault of the binding.
    #[test]
    fn a_column_the_java_side_never_sends_is_malformed() {
        assert_eq!(column("tz_offset").unwrap(), ValueColumn::TzOffset);
        let failure = column("TZ_OFFSET").unwrap_err();
        assert_eq!(failure.to_string(), MALFORMED);
    }
}
