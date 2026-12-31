//! The kernels of a grouped aggregate (core's `columns::{group_ids, fold_by_group, sum_selections}`) over the arrays
//! `Columns.java` sends. Each array is copied in and each answer copied out; every rule and refusal is core's, a
//! refusal an `InvalidInput` of its text. Values cross in the Java array of their type, two `long`s a value for a
//! decimal, beside their kind ([`fold`]). Group ids, codes and rows cross as their 64 bits, so core's `u64::MAX`, no
//! row, reads `-1`.

use jni::Env;
use jni::objects::{
    JBooleanArray, JDoubleArray, JFloatArray, JIntArray, JLongArray, JObject, JObjectArray,
    JShortArray,
};
use jni::sys::jint;
use vortex_rdf_core::VortexRdfError;
use vortex_rdf_core::columns::{self, FoldError, FoldValues, GroupFold, SelectionSums, Sums};

use crate::Failure;
use crate::convert::{elements, java_array, java_longs, size};
use crate::values::{joined, words};

/// The refusal of values `CodeValues.java` and `Columns.java` never send: a fault of the binding, not of the caller.
const MALFORMED: &str = "malformed values of a fold";

/// The kind of a `boolean[]` (`CodeValues.Rows.BOOLEANS`).
const BOOLEANS: jint = 0;

/// The kind of a `short[]` (`CodeValues.Rows.SHORTS`).
const SHORTS: jint = 1;

/// The kind of an `int[]` (`CodeValues.Rows.INTS`).
const INTS: jint = 2;

/// The kind of a `long[]` of a value an element (`CodeValues.Rows.LONGS`).
const LONGS: jint = 3;

/// The kind of a `long[]` of two words a value, the low one first (`CodeValues.Rows.DECIMAL_WORDS`).
const DECIMAL_WORDS: jint = 4;

/// The kind of a `float[]` (`CodeValues.Rows.FLOATS`).
const FLOATS: jint = 5;

/// The kind of a `double[]` (`CodeValues.Rows.DOUBLES`).
const DOUBLES: jint = 6;

/// `{ids, firstRows}` of the rows of key columns ([`columns::group_ids`]); `InvalidInput` where their lengths differ.
pub(crate) fn java_group_ids<'local>(
    env: &mut Env<'local>,
    key_columns: &JObjectArray<'_, JLongArray<'_>>,
) -> Result<JObjectArray<'local, JLongArray<'local>>, Failure> {
    let mut read = Vec::with_capacity(key_columns.len(env)?);
    for i in 0..read.capacity() {
        let column = key_columns.get_element(env, i)?;
        read.push(unsigned(env, &column)?);
        env.delete_local_ref(column);
    }
    let read: Vec<&[u64]> = read.iter().map(Vec::as_slice).collect();
    let groups = columns::group_ids(&read).ok_or_else(|| {
        VortexRdfError::InvalidInput("groupIds columns differ in length".to_string())
    })?;
    let answer = JObjectArray::<JLongArray>::new(env, 2, JLongArray::null())?;
    for (slot, column) in [(0, &groups.ids), (1, &groups.first_rows)] {
        let column = java_unsigned(env, column)?;
        answer.set_element(env, slot, &column)?;
    }
    Ok(answer)
}

/// `{counts, nulls, least, greatest, sums or null, overflowed}` of `values` of `kind`, folded by group
/// ([`columns::fold_by_group`]); the Java side sends no negative number of `groups`.
pub(crate) fn java_fold_by_group<'local>(
    env: &mut Env<'local>,
    values: JObject<'_>,
    kind: jint,
    validity: &JBooleanArray<'_>,
    group_ids: &JLongArray<'_>,
    groups: jint,
) -> Result<JObjectArray<'local, JObject<'local>>, Failure> {
    let validity = optional(env, validity)?;
    let group_ids = unsigned(env, group_ids)?;
    let GroupFold {
        counts,
        nulls,
        least,
        greatest,
        sums,
        overflowed,
    } = fold(env, values, kind, |values| {
        columns::fold_by_group(values, validity.as_deref(), &group_ids, size(groups))
    })?;
    java_partials(
        env,
        &[&counts, &nulls, &least, &greatest],
        &sums,
        &overflowed,
    )
}

/// `{counts, nulls, sums or null, overflowed}` of `values` of `kind`, summed over row selections
/// ([`columns::sum_selections`]).
pub(crate) fn java_sum_selections<'local>(
    env: &mut Env<'local>,
    values: JObject<'_>,
    kind: jint,
    validity: &JBooleanArray<'_>,
    rows: &JLongArray<'_>,
    offsets: &JLongArray<'_>,
    all_but: bool,
) -> Result<JObjectArray<'local, JObject<'local>>, Failure> {
    let validity = optional(env, validity)?;
    let rows = unsigned(env, rows)?;
    let offsets = unsigned(env, offsets)?;
    let SelectionSums {
        counts,
        nulls,
        sums,
        overflowed,
    } = fold(env, values, kind, |values| {
        columns::sum_selections(values, validity.as_deref(), &rows, &offsets, all_but)
    })?;
    java_partials(env, &[&counts, &nulls], &sums, &overflowed)
}

/// `kernel` over the values of the array `values`, whose type `kind` names. Its refusal is an `InvalidInput` of core's
/// text; an unknown kind, an array of another type and half a decimal are faults of the binding.
fn fold<T>(
    env: &Env<'_>,
    values: JObject<'_>,
    kind: jint,
    kernel: impl FnOnce(FoldValues<'_>) -> Result<T, FoldError>,
) -> Result<T, Failure> {
    let answer = match kind {
        BOOLEANS => {
            let values = elements(env, &env.cast_local::<JBooleanArray>(values)?)?;
            kernel(FoldValues::Bool(&values))
        }
        SHORTS => {
            let values = elements(env, &env.cast_local::<JShortArray>(values)?)?;
            kernel(FoldValues::I16(&values))
        }
        INTS => {
            let values = elements(env, &env.cast_local::<JIntArray>(values)?)?;
            kernel(FoldValues::I32(&values))
        }
        LONGS => {
            let values = elements(env, &env.cast_local::<JLongArray>(values)?)?;
            kernel(FoldValues::I64(&values))
        }
        DECIMAL_WORDS => {
            let words = elements(env, &env.cast_local::<JLongArray>(values)?)?;
            kernel(FoldValues::I128(&joined(&words).ok_or(MALFORMED)?))
        }
        FLOATS => {
            let values = elements(env, &env.cast_local::<JFloatArray>(values)?)?;
            kernel(FoldValues::F32(&values))
        }
        DOUBLES => {
            let values = elements(env, &env.cast_local::<JDoubleArray>(values)?)?;
            kernel(FoldValues::F64(&values))
        }
        _ => return Err(MALFORMED.into()),
    };
    answer.map_err(|refusal| VortexRdfError::InvalidInput(refusal.to_string()).into())
}

/// The partials of a fold as their Java array: a `long[]` for each of `columns`, then the sums in the array of their
/// type, `null` for none, and which of them are wrapped, a `boolean[]`.
fn java_partials<'local>(
    env: &mut Env<'local>,
    columns: &[&[u64]],
    sums: &Sums,
    overflowed: &[bool],
) -> Result<JObjectArray<'local, JObject<'local>>, Failure> {
    let answer = JObjectArray::<JObject>::new(env, columns.len() + 2, JObject::null())?;
    for (slot, column) in columns.iter().enumerate() {
        let column = java_unsigned(env, column)?;
        answer.set_element(env, slot, &column)?;
    }
    let sums: JObject = match sums {
        Sums::None => JObject::null(),
        Sums::I64(sums) => java_array(env, sums)?.into(),
        Sums::I128(sums) => java_array(env, &words(sums))?.into(),
        Sums::F32(sums) => java_array(env, sums)?.into(),
        Sums::F64(sums) => java_array(env, sums)?.into(),
    };
    answer.set_element(env, columns.len(), &sums)?;
    let overflowed = java_array(env, overflowed)?;
    answer.set_element(env, columns.len() + 1, &overflowed)?;
    Ok(answer)
}

/// A validity, `None` for `null`: every row holds a value.
fn optional(env: &Env<'_>, validity: &JBooleanArray<'_>) -> Result<Option<Vec<bool>>, Failure> {
    match validity.is_null() {
        true => Ok(None),
        false => elements(env, validity).map(Some),
    }
}

/// The `long`s of an array as the 64 bits they are.
fn unsigned(env: &Env<'_>, array: &JLongArray<'_>) -> Result<Vec<u64>, Failure> {
    let longs = elements(env, array)?;
    Ok(longs.into_iter().map(|long| long as u64).collect())
}

/// A `long[]` of the 64 bits of `values`.
pub(crate) fn java_unsigned<'local>(
    env: &mut Env<'local>,
    values: &[u64],
) -> Result<JLongArray<'local>, Failure> {
    let longs: Vec<i64> = values.iter().map(|&value| value as i64).collect();
    java_longs(env, &longs)
}
