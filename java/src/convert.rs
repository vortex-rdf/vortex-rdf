//! The values that cross between Java and the engine: sizes and term codes from `int`s and `long`s, the
//! arrays a read returns (a chunk's packed payload among them, [`java_payload`]), the document a build reads
//! ([`ArrayReader`]), the rows of a direct buffer a read writes codes into ([`direct_rows`]), and a term's bytes
//! ([`bytes`], [`java_bytes`]). The rows and the bytes are for the calls that attach no [`Env`]
//! ([`call_without_env`](crate::exceptions::call_without_env)), so they go through the JVM's own functions.

use std::io::{self, Read};
use std::ops::Range;

use jni::objects::{
    Global, JByteArray, JByteBuffer, JIntArray, JLongArray, JObject, JObjectArray, JPrimitiveArray,
    JString, TypeArray,
};
use jni::sys::{jbyte, jbyteArray, jint, jlong, jsize};
use jni::{Env, EnvUnowned, JavaVM};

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

/// Every element of a Java array.
pub(crate) fn elements<T: TypeArray + Default>(
    env: &Env<'_>,
    array: &JPrimitiveArray<'_, T>,
) -> Result<Vec<T>, Failure> {
    let mut values = vec![T::default(); array.len(env)?];
    array.get_region(env, 0, &mut values)?;
    Ok(values)
}

/// A Java array of `values`.
pub(crate) fn java_array<'local, T: TypeArray>(
    env: &mut Env<'local>,
    values: &[T],
) -> Result<JPrimitiveArray<'local, T>, Failure> {
    let array = JPrimitiveArray::new(env, values.len())?;
    array.set_region(env, 0, values)?;
    Ok(array)
}

/// A `long[]` of `values`.
pub(crate) fn java_longs<'local>(
    env: &mut Env<'local>,
    values: &[i64],
) -> Result<JLongArray<'local>, Failure> {
    java_array(env, values)
}

/// A `long[]` of the 64 bits of `values`.
pub(crate) fn java_unsigned<'local>(
    env: &mut Env<'local>,
    values: &[u64],
) -> Result<JLongArray<'local>, Failure> {
    let longs: Vec<i64> = values.iter().map(|&value| value as i64).collect();
    java_longs(env, &longs)
}

/// The `long[][]` of two columns, each the 64 bits of its values ([`java_unsigned`]).
pub(crate) fn java_unsigned_pair<'local>(
    env: &mut Env<'local>,
    columns: [&[u64]; 2],
) -> Result<JObjectArray<'local, JLongArray<'local>>, Failure> {
    let answer = JObjectArray::<JLongArray>::new(env, columns.len(), JLongArray::null())?;
    for (slot, column) in columns.into_iter().enumerate() {
        let column = java_unsigned(env, column)?;
        answer.set_element(env, slot, &column)?;
    }
    Ok(answer)
}

/// `{long[] passed, long[] undecided}`, each range's start then its end.
pub(crate) fn java_ranges<'local>(
    env: &mut Env<'local>,
    passed: &[Range<u64>],
    undecided: &[Range<u64>],
) -> Result<JObjectArray<'local, JObject<'local>>, Failure> {
    let answer = JObjectArray::<JObject>::new(env, 2, JObject::null())?;
    for (slot, ranges) in [(0, passed), (1, undecided)] {
        let ends: Vec<i64> = ranges
            .iter()
            .flat_map(|range| [range.start as i64, range.end as i64])
            .collect();
        let ends = java_longs(env, &ends)?;
        answer.set_element(env, slot, &ends)?;
    }
    Ok(answer)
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

/// The text of a Java string, `None` for a `null`.
pub(crate) fn nullable(env: &Env<'_>, string: &JString<'_>) -> Result<Option<String>, Failure> {
    Ok(match string.is_null() {
        true => None,
        false => Some(string.try_to_string(env)?),
    })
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

/// The bytes of a `byte[]`, read where they are: each read copies its own share out of the Java heap, so a document
/// is not held a second time outside it. The array stays reachable for as long as its reader lives.
pub(crate) struct ArrayReader {
    array: Global<JByteArray<'static>>,
    /// Where the bytes not read yet are.
    left: Range<usize>,
}

impl ArrayReader {
    pub(crate) fn new(env: &Env<'_>, array: &JByteArray<'_>) -> Result<Self, Failure> {
        Ok(ArrayReader {
            array: env.new_global_ref(array)?,
            left: 0..array.len(env)?,
        })
    }
}

impl Read for ArrayReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let len = out.len().min(self.left.len());
        // SAFETY: the first `len` bytes of `out`, borrowed as it is; a `jbyte` is a byte, any bits a value of both.
        let out = unsafe { std::slice::from_raw_parts_mut(out.as_mut_ptr().cast::<jbyte>(), len) };
        // An array's length is a `jsize`, and so is any place in it.
        let from = self.left.start as jsize;
        JavaVM::singleton()
            .and_then(|vm| vm.attach_current_thread(|env| self.array.get_region(env, from, out)))
            .map_err(io::Error::other)?;
        self.left.start += len;
        Ok(len)
    }
}

/// The first `max_rows` rows of the direct buffer `buf`, `ROW_BYTES` each, for `call` to write codes into; an
/// error naming `call` when `buf` is not a direct buffer.
///
/// # Safety
///
/// A direct `buf` holds `max_rows` rows, as the Java side checks before the call (`VortexRdfStore.checkCodeBuffer`).
pub(crate) unsafe fn direct_rows<'a>(
    env: &EnvUnowned<'_>,
    buf: &JByteBuffer<'_>,
    max_rows: jint,
    call: &str,
) -> Result<&'a mut [[u8; ROW_BYTES]], Failure> {
    let env = env.as_raw();
    // SAFETY: the environment and the buffer are the ones the JVM passed this native call.
    let addr = unsafe { ((**env).v1_4.GetDirectBufferAddress)(env, buf.as_raw()) };
    if addr.is_null() {
        return Err(format!("{call}: not a direct buffer").into());
    }
    let rows = size(max_rows);
    // SAFETY: the buffer's memory holds `rows` rows (the caller's promise) and stays valid for the native call, the
    // Java caller holding the buffer.
    Ok(unsafe { std::slice::from_raw_parts_mut(addr.cast::<[u8; ROW_BYTES]>(), rows) })
}

/// The bytes of a `byte[]`.
pub(crate) fn bytes(env: &EnvUnowned<'_>, array: &JByteArray<'_>) -> Vec<u8> {
    let (env, array) = (env.as_raw(), array.as_raw());
    // SAFETY: the environment and the array are the ones the JVM passed this native call, and the vector has room
    // for the array's length, which never changes.
    unsafe {
        let len = ((**env).v1_1.GetArrayLength)(env, array);
        let mut bytes = vec![0u8; size(len)];
        ((**env).v1_1.GetByteArrayRegion)(env, array, 0, len, bytes.as_mut_ptr().cast());
        bytes
    }
}

/// A `byte[]` of `bytes`, for a call to return at once: null when the JVM cannot allocate it, its
/// `OutOfMemoryError` pending.
pub(crate) fn java_bytes(env: &EnvUnowned<'_>, bytes: &[u8]) -> jbyteArray {
    let env = env.as_raw();
    // More bytes than an array holds ask for the longest one, which the JVM refuses the same way.
    let len = jsize::try_from(bytes.len()).unwrap_or(jsize::MAX);
    // SAFETY: the environment is the one the JVM passed this native call, and the array holds `len` bytes, no more
    // than `bytes` does.
    unsafe {
        let array = ((**env).v1_1.NewByteArray)(env, len);
        if !array.is_null() {
            ((**env).v1_1.SetByteArrayRegion)(env, array, 0, len, bytes.as_ptr().cast());
        }
        array
    }
}

/// A term code from a `long`: `None` for `-1` (and any negative value).
pub(crate) fn code(c: jlong) -> Option<u64> {
    (c >= 0).then_some(c as u64)
}
