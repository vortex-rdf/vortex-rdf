//! JNI entry points for `org.vortexrdf.Native`, the package-private native methods behind the public
//! `org.vortexrdf` classes. Thin: every function converts its arguments, calls [`engine::Store`] inside
//! [`call`], and returns its answer; an error or a panic becomes a Java exception ([`ThrowJavaException`]) and
//! never unwinds into the JVM.
//!
//! Conventions: a store handle is the address of a boxed [`engine::Store`] (the Java side owns it and never calls
//! after `close`); a stream handle is the address of a boxed [`Stream`], which the Java side frees once, through
//! its `NativeStream`; a cancel token handle is the address of a boxed [`Token`], which the Java side frees once,
//! through its `CancelToken`'s cleaner, and a read takes `0` for no token; a term code is a non-negative `long`, a
//! negative one is no code (a free position), and [`ABSENT`] is the code of a term the dictionary lacks; a `null`
//! string is a free position, while `""` is the default graph.
//!
//! Probes cross as their terms, four per probe, beside their specs ([`java_probes`]). Terms come back in packed
//! chunks (`Payload.java`, [`java_payload`]): the UTF-8 text of a chunk's distinct terms once, and an `int` per
//! position naming its term.

pub mod engine;
pub mod payload;
pub mod streams;

use std::sync::LazyLock;
use std::sync::atomic::{AtomicI64, Ordering};

use engine::Store;
use jni::errors::ErrorPolicy;
use jni::objects::{
    JByteBuffer, JClass, JIntArray, JLongArray, JObject, JObjectArray, JString, JThrowable, JValue,
};
use jni::strings::JNIString;
use jni::sys::{jboolean, jint, jlong};
use jni::{Env, EnvUnowned, jni_sig, jni_str};
use payload::{Limits, Pace, Payload, ROW_BYTES};
use streams::{CodeStream, TermStream};
use vortex_rdf_core::blocking::{Pulled, Token, default_lookahead};
use vortex_rdf_core::{Keep, Probe, QuadColumn, Slot, VortexRdfError};

/// One runtime for every store of the process, as in the Python bindings: a store's reads are async, the
/// caller's threads block on them.
pub(crate) static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("start the vortex-rdf native library's async runtime")
});

/// A native call's failure: the store's own, or a JNI call's.
type Failure = Box<dyn std::error::Error>;

/// Raises a failure or a panic as a Java exception typed by its cause and returns the default value: the caller's
/// argument (an `InvalidInput`, a malformed term among them) as an `IllegalArgumentException`; a file that cannot
/// be opened or read (`Io`) as an `UncheckedIOException` whose cause is an `IOException` of the same message; a read
/// its cancel token stopped ([`Cancelled`]) as a `java.util.concurrent.CancellationException`; anything else as an
/// `org.vortexrdf.VortexException`. An exception the JVM raised itself (a failed allocation, say) is left pending
/// instead.
struct ThrowJavaException;

/// What a native call's failure is, as [`ThrowJavaException`] types it.
enum Cause<'a> {
    /// The store's own error.
    Store(&'a VortexRdfError),
    /// A cancel token's cancel.
    Cancelled,
    /// Anything else: a JNI call's failure, a fault of the binding, a panic.
    Other,
}

impl<'a> Cause<'a> {
    fn of(failure: &'a Failure) -> Self {
        if failure.is::<Cancelled>() {
            Cause::Cancelled
        } else if let Some(error) = failure.downcast_ref() {
            Cause::Store(error)
        } else {
            Cause::Other
        }
    }
}

impl ThrowJavaException {
    fn throw<T: Default>(
        env: &mut Env<'_>,
        cause: Cause<'_>,
        message: String,
    ) -> jni::errors::Result<T> {
        if !env.exception_check() {
            let message = JNIString::from(message);
            // An `Err` here only reports the exception now pending, which is the point.
            let _ = match cause {
                Cause::Store(VortexRdfError::InvalidInput(_)) => {
                    env.throw_new(jni_str!("java/lang/IllegalArgumentException"), message)
                }
                Cause::Store(VortexRdfError::Io(_)) => throw_unchecked_io(env, message),
                Cause::Cancelled => env.throw_new(
                    jni_str!("java/util/concurrent/CancellationException"),
                    message,
                ),
                Cause::Store(_) | Cause::Other => {
                    env.throw_new(jni_str!("org/vortexrdf/VortexException"), message)
                }
            };
        }
        Ok(T::default())
    }
}

/// Throws an `UncheckedIOException` caused by an `IOException`, both of `message`.
fn throw_unchecked_io(env: &mut Env<'_>, message: JNIString) -> jni::errors::Result<()> {
    let message = JString::from_jni_str(env, &message)?;
    let cause = env.new_object(
        jni_str!("java/io/IOException"),
        jni_sig!("(Ljava/lang/String;)V"),
        &[JValue::from(&message)],
    )?;
    let error = env.new_object(
        jni_str!("java/io/UncheckedIOException"),
        jni_sig!("(Ljava/lang/String;Ljava/io/IOException;)V"),
        &[JValue::from(&message), JValue::from(&cause)],
    )?;
    let error = env.cast_local::<JThrowable>(error)?;
    env.throw(error)
}

impl<T: Default> ErrorPolicy<T, Failure> for ThrowJavaException {
    type Captures<'local: 'native_method, 'native_method> = ();

    fn on_error<'local: 'native_method, 'native_method>(
        env: &mut Env<'local>,
        _: &mut (),
        failure: Failure,
    ) -> jni::errors::Result<T> {
        Self::throw(env, Cause::of(&failure), failure.to_string())
    }

    fn on_panic<'local: 'native_method, 'native_method>(
        env: &mut Env<'local>,
        _: &mut (),
        payload: Box<dyn std::any::Any + Send + 'static>,
    ) -> jni::errors::Result<T> {
        let reason = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("no message");
        let message = format!("panic in the vortex-rdf native library: {reason}");
        Self::throw(env, Cause::Other, message)
    }
}

/// Runs a native method's body with its [`Env`] under [`ThrowJavaException`].
fn call<'local, T: Default + 'local>(
    env: &mut EnvUnowned<'local>,
    body: impl FnOnce(&mut Env<'local>) -> Result<T, Failure>,
) -> T {
    env.with_env(body).resolve::<ThrowJavaException>()
}

/// A read its cancel token stopped, at one of its awaits or before it started.
#[derive(Debug)]
struct Cancelled;

impl std::fmt::Display for Cancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("cancelled through its CancelToken")
    }
}

impl std::error::Error for Cancelled {}

/// A raced read's answer: its value, its error, or [`Cancelled`].
fn settled<T>(pulled: Pulled<vortex_rdf_core::Result<T>>) -> Result<T, Failure> {
    match pulled {
        Pulled::Done(answer) => Ok(answer?),
        Pulled::Cancelled => Err(Cancelled.into()),
    }
}

/// The token a read races, cloned from the handle the Java side passes (`0` for none). A token cancelled already
/// refuses the read before it starts.
fn token_of(h: jlong) -> Result<Option<Token>, Failure> {
    if h == 0 {
        return Ok(None);
    }
    // SAFETY: the Java side passes only handles `tokenOpen` returned, and keeps their `CancelToken` reachable, so
    // the token unfreed, until the call returns.
    let token = unsafe { cancel_token(h) }.clone();
    if token.is_cancelled() {
        return Err(Cancelled.into());
    }
    Ok(Some(token))
}

/// The store a handle addresses.
fn store<'a>(h: jlong) -> &'a Store {
    // SAFETY: the Java side passes only handles `open` returned, never after `close`, and `close` waits for the
    // calls in progress.
    unsafe { &*(h as *const Store) }
}

/// The code of a term the dictionary lacks: `VortexRdfStore.ABSENT`, past every dictionary.
const ABSENT: jlong = jlong::MAX;

/// A probe spec the Java side never sends: a fault of the binding, not of the caller.
const MALFORMED: &str = "a malformed probe spec";

/// The probes `Probe.java` sends in a batch (`Probe.specs`, `Probe.terms`): the probes' specs, one after another,
/// beside four terms per probe ([`java_terms`]). A spec is the probe's four codes (negative unless the position binds
/// a code), then its narrowing ([`narrow`]). Every probe is parsed before any is read: a malformed term is an
/// `InvalidInput` naming its position.
fn java_probes(
    env: &mut Env<'_>,
    terms: &JObjectArray<'_, JString<'_>>,
    specs: &JLongArray<'_>,
) -> Result<Vec<Probe>, Failure> {
    let slots = java_slots(env, terms)?;
    let mut spec = java_spec(env, specs)?.into_iter().peekable();
    let mut probes = Vec::new();
    while spec.peek().is_some() {
        let mut codes = [0; 4];
        for code in &mut codes {
            *code = spec.next().ok_or(MALFORMED)?;
        }
        let probe = pattern(java_terms(env, terms, slots, probes.len())?, codes)?;
        probes.push(narrow(probe, &mut spec)?);
    }
    if slots != 0 && slots != 4 * probes.len() {
        return Err(MALFORMED.into());
    }
    Ok(probes)
}

/// The one probe a read takes, as `Probe.java` sends it alone: its four terms as [`java_probes`] takes a probe's, its
/// four codes, and its narrowing (`Probe.narrowing`, [`narrow`]), or no array when it narrows nothing. A probe of
/// codes alone thus crosses with no array to read.
fn java_probe(
    env: &mut Env<'_>,
    terms: &JObjectArray<'_, JString<'_>>,
    codes: [jlong; 4],
    narrowing: &JLongArray<'_>,
) -> Result<Probe, Failure> {
    let slots = java_slots(env, terms)?;
    if slots != 0 && slots != 4 {
        return Err(MALFORMED.into());
    }
    let probe = pattern(java_terms(env, terms, slots, 0)?, codes)?;
    if narrowing.is_null() {
        return Ok(probe);
    }
    let mut narrowing = java_spec(env, narrowing)?.into_iter();
    let probe = narrow(probe, &mut narrowing)?;
    match narrowing.next() {
        None => Ok(probe),
        Some(_) => Err(MALFORMED.into()),
    }
}

/// The length of the terms array `Probe.terms` sends, four per probe; 0 when none came, no probe binding a term.
fn java_slots(env: &Env<'_>, terms: &JObjectArray<'_, JString<'_>>) -> Result<usize, Failure> {
    Ok(if terms.is_null() { 0 } else { terms.len(env)? })
}

/// The four terms of the `index`th probe in `terms`, `slots` long ([`java_slots`]): N-Triples spellings, each `None`
/// unless its position binds a term, every one when no array came.
fn java_terms(
    env: &mut Env<'_>,
    terms: &JObjectArray<'_, JString<'_>>,
    slots: usize,
    index: usize,
) -> Result<[Option<String>; 4], Failure> {
    let mut bound: [Option<String>; 4] = Default::default();
    if slots == 0 {
        return Ok(bound);
    }
    let first = 4 * index;
    if first + 4 > slots {
        return Err(MALFORMED.into());
    }
    for (i, slot) in bound.iter_mut().enumerate() {
        let term = terms.get_element(env, first + i)?;
        if !term.is_null() {
            *slot = Some(term.try_to_string(env)?);
        }
        env.delete_local_ref(term);
    }
    Ok(bound)
}

/// Every `long` of a probe spec's array.
fn java_spec(env: &Env<'_>, array: &JLongArray<'_>) -> Result<Vec<jlong>, Failure> {
    let mut spec = vec![0; array.len(env)?];
    array.get_region(env, 0, &mut spec)?;
    Ok(spec)
}

/// A probe's pattern: each position bound to its code where `codes` binds one (not negative), else to its term, else
/// free.
fn pattern(terms: [Option<String>; 4], codes: [jlong; 4]) -> Result<Probe, Failure> {
    let term = |i: usize| terms[i].as_deref();
    let mut probe = Probe::parse(term(0), term(1), term(2), term(3))?;
    let [s, p, o, g] = codes.map(code);
    probe.subject = s.map(Slot::Code).or(probe.subject.take());
    probe.predicate = p.map(Slot::Code).or(probe.predicate.take());
    probe.object = o.map(Slot::Code).or(probe.object.take());
    probe.graph = g.map(Slot::Code).or(probe.graph.take());
    Ok(probe)
}

/// `probe` narrowed as `narrowing` says, read off it: its offset, its limit (negative for none) and its number of
/// keeps, then each keep's position (0 to 3, `(s, p, o, g)`), kind (0 a set of codes, 1 the range from its first code
/// to its second), number of codes and codes.
fn narrow(mut probe: Probe, narrowing: &mut impl Iterator<Item = jlong>) -> Result<Probe, Failure> {
    let mut next = || narrowing.next().ok_or(MALFORMED);
    let unsigned = |value: jlong| usize::try_from(value).map_err(|_| MALFORMED);
    let (offset, limit) = (unsigned(next()?)?, usize::try_from(next()?).ok());
    for _ in 0..unsigned(next()?)? {
        let (position, kind, codes) = (unsigned(next()?)?, next()?, unsigned(next()?)?);
        let column = *QuadColumn::ALL.get(position).ok_or(MALFORMED)?;
        let codes = (0..codes)
            .map(|_| next().and_then(|c| code(c).ok_or(MALFORMED)))
            .collect::<Result<Vec<_>, _>>()?;
        let keep = match (kind, codes.as_slice()) {
            (0, _) => Keep::set(codes),
            (1, &[start, end]) => Keep::range(start..end),
            _ => return Err(MALFORMED.into()),
        };
        probe = probe.keep(column, keep);
    }
    Ok(probe.window(offset, limit))
}

/// Native objects the Java side holds by handle and has not freed: term and code streams.
static OPEN_HANDLES: AtomicI64 = AtomicI64::new(0);

/// The most rows a read hands over: what a Java `ArrayList` holds.
const MAX_JAVA_LIST: usize = i32::MAX as usize - 8;

/// A size a native call's `int` gives: a negative one is 0, which every size check refuses.
fn size(value: jint) -> usize {
    usize::try_from(value).unwrap_or(0)
}

/// The chunk limits a native call's `int`s give; out of range (a negative value included) is `InvalidInput`.
fn limits(rows: jint, bytes: jint, large_term: jint) -> Result<Limits, Failure> {
    Ok(Limits::new(size(rows), size(bytes), size(large_term))?)
}

/// A chunk as the `Object[5]` `Payload.java` reads: the text (`byte[]`), the distinct terms' bounds and each
/// position's term (`int[]` each), the large terms (`String[]`, or `null` when there are none), and `tail`
/// (`long[]`, or `null`).
fn java_payload<'local>(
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
fn java_longs<'local>(
    env: &mut Env<'local>,
    values: &[i64],
) -> Result<JLongArray<'local>, Failure> {
    let array = JLongArray::new(env, values.len())?;
    array.set_region(env, 0, values)?;
    Ok(array)
}

/// `count` codes of the `long[]` `codes` from `from`, each a term code; a negative one is no code, read as
/// `u64::MAX`, which is outside every dictionary and so decodes to `None`.
fn java_codes(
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
fn java_strings<'local, 'a>(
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
fn direct_rows<'a>(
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
fn code(c: jlong) -> Option<u64> {
    (c >= 0).then_some(c as u64)
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_open<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    path: JString<'local>,
    in_memory: jboolean,
) -> jlong {
    call(&mut env, |env| {
        let store = Store::open(&path.try_to_string(env)?, in_memory)?;
        Ok(Box::into_raw(Box::new(store)) as jlong)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_close<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) {
    call(&mut env, |_| {
        if h != 0 {
            // SAFETY: as for `store`, and nothing uses the handle after `close`.
            drop(unsafe { Box::from_raw(h as *mut Store) });
        }
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_size<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) -> jlong {
    call(&mut env, |_| Ok(store(h).size() as jlong))
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_layout<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) -> JString<'local> {
    call(&mut env, |env| {
        Ok(JString::from_str(env, store(h).layout())?)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_indexes<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) -> JObjectArray<'local, JString<'local>> {
    call(&mut env, |env| {
        let indexes = store(h).indexes();
        java_strings(env, indexes.iter().map(|s| Some(s.as_str())))
    })
}

/// One probe's count ([`java_probe`]): the rows it keeps of its match, within its window, counted racing the token
/// ([`token_of`]).
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_count<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    terms: JObjectArray<'local, JString<'local>>,
    s: jlong,
    p: jlong,
    o: jlong,
    g: jlong,
    narrowing: JLongArray<'local>,
    token: jlong,
) -> jlong {
    call(&mut env, |env| {
        let probe = java_probe(env, &terms, [s, p, o, g], &narrowing)?;
        let token = token_of(token)?;
        Ok(settled(store(h).count(probe, token.as_ref()))? as jlong)
    })
}

/// Each probe's count, in their order ([`java_probes`]): the rows it keeps of its match, within its window. At most
/// `lookahead` probes run at a time, [`default_lookahead`] for `0`; the batch is one read racing the token
/// ([`token_of`]).
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_countMany<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    terms: JObjectArray<'local, JString<'local>>,
    specs: JLongArray<'local>,
    lookahead: jint,
    token: jlong,
) -> JLongArray<'local> {
    call(&mut env, |env| {
        let probes = java_probes(env, &terms, &specs)?;
        let lookahead = match usize::try_from(lookahead) {
            Ok(0) => default_lookahead(),
            Ok(lookahead) => lookahead,
            Err(_) => return Err("countMany: a negative lookahead".into()),
        };
        let token = token_of(token)?;
        let counts = settled(store(h).count_many(probes, lookahead, token.as_ref()))?;
        let counts: Vec<i64> = counts.into_iter().map(|count| count as i64).collect();
        java_longs(env, &counts)
    })
}

/// The native stream behind a Java read, its terms or its codes, which the Java side holds by handle: counted
/// in [`OPEN_HANDLES`] from [`open`](Self::open) to its drop.
enum Stream {
    Terms(TermStream),
    Codes(CodeStream),
}

impl Stream {
    /// Boxes the stream for the Java side; returns its handle.
    fn open(self) -> jlong {
        OPEN_HANDLES.fetch_add(1, Ordering::Relaxed);
        Box::into_raw(Box::new(self)) as jlong
    }

    /// The stream a handle addresses.
    ///
    /// # Safety
    ///
    /// `h` came from [`open`](Self::open), is not closed, and no other call uses it meanwhile.
    unsafe fn get<'a>(h: jlong) -> &'a mut Stream {
        // SAFETY: as the caller promises.
        unsafe { &mut *(h as *mut Stream) }
    }

    /// Frees a handle; `0` is a no-op.
    ///
    /// # Safety
    ///
    /// As for [`get`](Self::get), and nothing uses the handle afterwards.
    unsafe fn close(h: jlong) {
        if h != 0 {
            // SAFETY: as the caller promises.
            drop(unsafe { Box::from_raw(h as *mut Stream) });
        }
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        OPEN_HANDLES.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A read of the rows one probe keeps ([`java_probe`]) as a stream of chunks of at most `batchRows` rows, in the
/// match's order (a `secondary-by-copy` index's for a pattern it serves, else base row order), each sent as packed
/// payloads of at most `chunkRows` rows and `chunkBytes` bytes of terms, terms over `largeTerm` bytes crossing on
/// their own; the probe is parsed and matched now. The match and each pull of a chunk race the token
/// ([`token_of`]). Returns the stream's handle.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_termStreamOpen<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    terms: JObjectArray<'local, JString<'local>>,
    s: jlong,
    p: jlong,
    o: jlong,
    g: jlong,
    narrowing: JLongArray<'local>,
    batch_rows: jint,
    chunk_rows: jint,
    chunk_bytes: jint,
    large_term: jint,
    token: jlong,
) -> jlong {
    call(&mut env, |env| {
        let probe = java_probe(env, &terms, [s, p, o, g], &narrowing)?;
        let limits = limits(chunk_rows, chunk_bytes, large_term)?;
        let token = token_of(token)?;
        let opened = store(h).term_stream(probe, size(batch_rows), limits, token.as_ref());
        Ok(Stream::Terms(settled(opened)?).open())
    })
}

/// The rows of `termStreamOpen` read whole now, sent as it sends them, as their first chunk; the last slot is
/// `{stream, rows}`: the term stream of the chunks left ([`Java_org_vortexrdf_Native_termStreamNext`]), `0` when this
/// one holds every row, and the read's rows. A match that fits one chunk so crosses in this one call.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_quadsOpen<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    terms: JObjectArray<'local, JString<'local>>,
    s: jlong,
    p: jlong,
    o: jlong,
    g: jlong,
    narrowing: JLongArray<'local>,
    chunk_rows: jint,
    chunk_bytes: jint,
    large_term: jint,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        let probe = java_probe(env, &terms, [s, p, o, g], &narrowing)?;
        let limits = limits(chunk_rows, chunk_bytes, large_term)?;
        let (mut stream, rows) = store(h).quads(&probe, limits)?;
        if rows > MAX_JAVA_LIST {
            return Err("the match has more rows than a Java list holds".into());
        }
        let first = settled(stream.next_payload())?.unwrap_or_default();
        let handle = if first.positions() / 4 < rows {
            Stream::Terms(stream).open()
        } else {
            0
        };
        java_payload(env, &first, Some(&[handle, rows as i64])).inspect_err(|_| {
            // SAFETY: the handle was just opened and never reached the Java side.
            unsafe { Stream::close(handle) }
        })
    })
}

/// A term stream's next payload (`Payload.java`, its last slot `null`); `null` once every row was sent.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_termStreamNext<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    stream: jlong,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        // SAFETY: the Java side passes a stream `termStreamOpen` returned, before freeing it, one call at a time
        // (its `NativeStream` serializes them).
        let Stream::Terms(terms) = (unsafe { Stream::get(stream) }) else {
            return Err("termStreamNext: not a term stream".into());
        };
        match settled(terms.next_payload())? {
            Some(payload) => java_payload(env, &payload, None),
            None => Ok(JObjectArray::default()),
        }
    })
}

/// A read of the rows one probe keeps ([`java_probe`]) as a stream of their codes, in chunks of at most `batchRows`
/// rows, in the match's order (a `secondary-by-copy` index's for a pattern it serves, else base row order). The match
/// and each pull of a chunk race the token ([`token_of`]). Returns the stream's handle.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_codeStreamOpen<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    terms: JObjectArray<'local, JString<'local>>,
    s: jlong,
    p: jlong,
    o: jlong,
    g: jlong,
    narrowing: JLongArray<'local>,
    batch_rows: jint,
    token: jlong,
) -> jlong {
    call(&mut env, |env| {
        let probe = java_probe(env, &terms, [s, p, o, g], &narrowing)?;
        let token = token_of(token)?;
        let opened = store(h).code_stream(probe, size(batch_rows), token.as_ref());
        Ok(Stream::Codes(settled(opened)?).open())
    })
}

/// Writes a code stream's next rows, up to `maxRows`, from the start of the direct buffer `buf` as
/// `matchCodes` writes them. Returns the rows written, 0 once every row was.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_codeStreamNext<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    stream: jlong,
    buf: JByteBuffer<'local>,
    max_rows: jint,
) -> jint {
    call(&mut env, |env| {
        let out = direct_rows(env, &buf, max_rows, "codeStreamNext")?;
        // SAFETY: the Java side passes a stream `codeStreamOpen` returned, before freeing it, one call at a
        // time (its `NativeStream` serializes them).
        let Stream::Codes(codes) = (unsafe { Stream::get(stream) }) else {
            return Err("codeStreamNext: not a code stream".into());
        };
        Ok(settled(codes.next(out))? as jint)
    })
}

/// Frees a term or code stream; `0` is a no-op.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_streamClose<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    stream: jlong,
) {
    call(&mut env, |_| {
        // SAFETY: the Java side passes a stream `termStreamOpen` or `codeStreamOpen` returned, once (through its
        // `NativeStream`), and nothing uses the stream afterwards.
        unsafe { Stream::close(stream) };
        Ok(())
    })
}

/// The native objects the Java side holds by handle and has not freed, in this process.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_openHandles<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
) -> jlong {
    call(&mut env, |_| Ok(OPEN_HANDLES.load(Ordering::Relaxed)))
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_hasDictionary<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) -> jboolean {
    call(&mut env, |_| Ok(store(h).has_dictionary()))
}

/// vortex-rdf's work counters (`VORTEX_RDF_COUNTERS=1`; all zero otherwise): the encoded search's, then the
/// store's zone decisions, cumulative in this process, in [`Java_org_vortexrdf_Native_engineCounterNames`] order.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_engineCounters<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
) -> JLongArray<'local> {
    call(&mut env, |env| {
        let values = vortex_rdf_core::counters::engine_snapshot().map(|v| v as i64);
        java_longs(env, &values)
    })
}

/// The names of [`Java_org_vortexrdf_Native_engineCounters`]'s values.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_engineCounterNames<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
) -> JObjectArray<'local, JString<'local>> {
    call(&mut env, |env| {
        let names = vortex_rdf_core::counters::ENGINE_NAMES;
        java_strings(env, names.iter().map(|&n| Some(n)))
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_termCount<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) -> jlong {
    call(&mut env, |_| Ok(store(h).term_count()? as jlong))
}

/// `[defaultGraph or ABSENT, literals.start, literals.end, iris.start, iris.end, blanks.start, blanks.end]`, ends
/// exclusive.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_ranges<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) -> JLongArray<'local> {
    call(&mut env, |env| {
        let r = store(h).ranges()?;
        let values = [
            r.default_graph.map_or(ABSENT, |c| c as i64),
            r.literals.start as i64,
            r.literals.end as i64,
            r.iris.start as i64,
            r.iris.end as i64,
            r.blanks.start as i64,
            r.blanks.end as i64,
        ];
        java_longs(env, &values)
    })
}

/// A term's code; [`ABSENT`] when the dictionary lacks it.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_encode<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    term: JString<'local>,
) -> jlong {
    call(&mut env, |env| {
        let code = store(h).encode(&term.try_to_string(env)?)?;
        Ok(code.map_or(ABSENT, |c| c as jlong))
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_decode<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    c: jlong,
) -> JString<'local> {
    call(&mut env, |env| {
        Ok(
            match code(c).map(|c| store(h).decode(c)).transpose()?.flatten() {
                Some(term) => JString::from_str(env, term)?,
                None => JString::null(),
            },
        )
    })
}

/// Each code's term, one `String` apiece (`null` for a negative code or one outside the dictionary): the
/// per-term call, for a lookup too small for a chunk's fixed cost to pay off.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_decodeStrings<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    codes: JLongArray<'local>,
) -> JObjectArray<'local, JString<'local>> {
    call(&mut env, |env| {
        let codes = java_codes(env, &codes, 0, codes.len(env)?)?;
        let terms = store(h).decode_many(&codes)?;
        java_strings(env, terms.iter().map(|t| t.as_deref()))
    })
}

/// The terms of `codes[from, from + count)` from the first, as one chunk of at most `chunkBytes` bytes of terms
/// and at least one code (unless `count` is 0); a negative code and one outside the dictionary hold no term.
/// The last slot is `{next}`, the codes the next slice should offer ([`Pace::next_slice`]).
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_decodeMany<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    codes: JLongArray<'local>,
    from: jint,
    count: jint,
    chunk_bytes: jint,
    large_term: jint,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        let len = codes.len(env)?;
        let (Ok(start), Ok(n)) = (usize::try_from(from), usize::try_from(count)) else {
            return Err("decodeMany: from and count must not be negative".into());
        };
        if start.checked_add(n).is_none_or(|end| end > len) {
            return Err("decodeMany: from + count passes the end of codes".into());
        }
        let codes = java_codes(env, &codes, from, n)?;
        let limits = limits(count.max(1), chunk_bytes, large_term)?;
        let (payload, held) = store(h).decode_payload(&codes, limits)?;
        let next = Pace::next_slice(n, held, payload.bytes(), limits.chunk_bytes);
        java_payload(env, &payload, Some(&[next.min(i64::MAX as usize) as i64]))
    })
}

/// Writes the rows one probe keeps ([`java_probe`]), at most `maxRows` of them, as `(s, p, o, g)` codes straight
/// into the direct buffer `buf` from its start (native byte order, `32 * maxRows` bytes at least), read racing the
/// token ([`token_of`]). Returns the rows written.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_matchCodes<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    terms: JObjectArray<'local, JString<'local>>,
    s: jlong,
    p: jlong,
    o: jlong,
    g: jlong,
    narrowing: JLongArray<'local>,
    buf: JByteBuffer<'local>,
    max_rows: jint,
    token: jlong,
) -> jint {
    call(&mut env, |env| {
        let out = direct_rows(env, &buf, max_rows, "matchCodes")?;
        let probe = java_probe(env, &terms, [s, p, o, g], &narrowing)?;
        let token = token_of(token)?;
        Ok(settled(store(h).match_codes(probe, out, token.as_ref()))? as jint)
    })
}

/// A new cancel token, for a `CancelToken`: its handle ([`token_of`]).
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_tokenOpen<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
) -> jlong {
    call(&mut env, |_| {
        Ok(Box::into_raw(Box::new(Token::new())) as jlong)
    })
}

/// The token a handle addresses.
///
/// # Safety
///
/// `h` came from `tokenOpen` and is not freed yet.
unsafe fn cancel_token<'a>(h: jlong) -> &'a Token {
    // SAFETY: as the caller promises.
    unsafe { &*(h as *const Token) }
}

/// Cancels a token: every read racing it stops at its next await, and a read given it later refuses to start.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_tokenCancel<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) {
    call(&mut env, |_| {
        // SAFETY: the Java side passes its `CancelToken`'s handle, which it frees only once that is unreachable.
        unsafe { cancel_token(h) }.cancel();
        Ok(())
    })
}

/// Whether a token was cancelled.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_tokenCancelled<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) -> jboolean {
    // SAFETY: as for `tokenCancel`.
    call(&mut env, |_| Ok(unsafe { cancel_token(h) }.is_cancelled()))
}

/// Frees a token's handle; the reads and streams that took the token keep their own clone of it.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_tokenClose<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) {
    call(&mut env, |_| {
        if h != 0 {
            // SAFETY: the Java side frees a handle once, through its `CancelToken`'s cleaner, after its last use.
            drop(unsafe { Box::from_raw(h as *mut Token) });
        }
        Ok(())
    })
}
