//! The values that cross between Java and the engine: sizes and term codes from `int`s and `long`s, the
//! arrays a read returns (a chunk's packed payload among them, [`java_payload`]), and the rows of a direct
//! buffer a read writes codes into ([`direct_rows`]).

use jni::Env;
use jni::objects::{JByteBuffer, JIntArray, JLongArray, JObject, JObjectArray, JString};
use jni::sys::{jint, jlong};

use crate::Failure;
use crate::payload::{Limits, Payload, ROW_BYTES};

/// A size a native call's `int` gives: a negative one is 0, which every size check refuses.
pub(crate) fn size(value: jint) -> usize {
    usize::try_from(value).unwrap_or(0)
}

/// The chunk limits a native call's `int`s give; out of range (a negative value included) is `InvalidInput`.
pub(crate) fn limits(rows: jint, bytes: jint, large_term: jint) -> Result<Limits, Failure> {
    Ok(Limits::new(size(rows), size(bytes), size(large_term))?)
}

/// A chunk as the `Object[5]` `Payload.java` reads: the text (`byte[]`), the distinct terms' bounds and each
/// position's term (`int[]` each), the large terms (`String[]`, or `null` when there are none), and `tail`
/// (`long[]`, or `null`).
pub(crate) fn java_payload<'local>(
    env: &mut Env<'local>,
    payload: &Payload,
    tail: Option<&[i64]>,
) -> Result<JObjectArray<'local, JObject<'local>>, Failure> {
    let array = JObjectArray::<JObject>::new(env, 5, JObject::null())?;
    let text = env.byte_array_from_slice(&payload.text)?;
    array.set_element(env, 0, &text)?;
    for (slot, ints) in [(1, &payload.bounds), (2, &payload.terms)] {
        let java = JIntArray::new(env, ints.len())?;
        java.set_region(env, 0, ints)?;
        array.set_element(env, slot, &java)?;
    }
    if !payload.large.is_empty() {
        let large = java_strings(env, payload.large.iter().map(|t| Some(t.as_str())))?;
        array.set_element(env, 3, &large)?;
    }
    if let Some(tail) = tail {
        let tail = java_longs(env, tail)?;
        array.set_element(env, 4, &tail)?;
    }
    Ok(array)
}

/// A `long[]` of `values`.
pub(crate) fn java_longs<'local>(
    env: &mut Env<'local>,
    values: &[i64],
) -> Result<JLongArray<'local>, Failure> {
    let array = JLongArray::new(env, values.len())?;
    array.set_region(env, 0, values)?;
    Ok(array)
}

/// `count` codes of the `long[]` `codes` from `from`, each a term code; a negative one is no code, read as
/// `u64::MAX`, which is outside every dictionary and so decodes to `None`.
pub(crate) fn java_codes(
    env: &Env<'_>,
    codes: &JLongArray<'_>,
    from: jint,
    count: usize,
) -> Result<Vec<u64>, Failure> {
    let mut buf = vec![0i64; count];
    codes.get_region(env, from, &mut buf)?;
    Ok(buf
        .into_iter()
        .map(|c| code(c).unwrap_or(u64::MAX))
        .collect())
}

/// A `String[]` of `strings`, a `null` element for a `None`.
pub(crate) fn java_strings<'local, 'a>(
    env: &mut Env<'local>,
    strings: impl ExactSizeIterator<Item = Option<&'a str>>,
) -> Result<JObjectArray<'local, JString<'local>>, Failure> {
    let array = JObjectArray::<JString>::new(env, strings.len(), JString::null())?;
    for (i, s) in strings.enumerate() {
        if let Some(s) = s {
            let element = JString::from_str(env, s)?;
            array.set_element(env, i, &element)?;
            env.delete_local_ref(element);
        }
    }
    Ok(array)
}

/// The first `max_rows` rows of the direct buffer `buf`, `ROW_BYTES` each, for `call` to write codes into; an
/// error naming `call` when `buf` is not a direct buffer of that many rows.
pub(crate) fn direct_rows<'a>(
    env: &Env<'_>,
    buf: &JByteBuffer<'_>,
    max_rows: jint,
    call: &str,
) -> Result<&'a mut [[u8; ROW_BYTES]], Failure> {
    let not_a_buffer = || format!("{call}: not a direct buffer of 32 * maxRows bytes");
    let addr = env
        .get_direct_buffer_address(buf)
        .map_err(|_| not_a_buffer())?;
    let capacity = env
        .get_direct_buffer_capacity(buf)
        .map_err(|_| not_a_buffer())?;
    let rows = size(max_rows);
    if rows.checked_mul(ROW_BYTES).is_none_or(|len| len > capacity) {
        return Err(not_a_buffer().into());
    }
    // SAFETY: the buffer's memory holds `rows` rows (checked above) and stays valid for the native call, the
    // Java caller holding the buffer.
    Ok(unsafe { std::slice::from_raw_parts_mut(addr.cast::<[u8; ROW_BYTES]>(), rows) })
}

/// A term code from a `long`: `None` for `-1` (and any negative value).
pub(crate) fn code(c: jlong) -> Option<u64> {
    (c >= 0).then_some(c as u64)
}
