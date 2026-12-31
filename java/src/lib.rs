//! JNI entry points for `org.vortexrdf.Native`, the package-private native methods behind the public
//! `org.vortexrdf` classes. Thin: every function converts its arguments, calls [`engine::Store`], [`serialize`] to
//! build one from RDF, or a kernel that holds no store ([`folds`]), inside [`call`], and returns its answer; an error
//! or a panic becomes a Java exception ([`ThrowJavaException`](exceptions::ThrowJavaException)) and never unwinds
//! into the JVM. The calls a query makes most attach no `Env` ([`call_without_env`]): a search or count by codes, a
//! stream's next codes, and a term's encode or decode.
//!
//! Conventions: a store handle is the address of a boxed [`engine::Store`] (the Java side owns it and never calls
//! after `close`); a stream handle is the address of a boxed [`Stream`], which the Java side frees once, through
//! its `NativeStream`; a cancel token handle is the address of a boxed [`Token`], which the Java side frees once,
//! through its `CancelToken`'s cleaner, and a call takes `0` for no token; a term code is a non-negative `long`, a
//! negative one is no code (a free position), and [`ABSENT`] is the code of a term the dictionary lacks; a `null`
//! string is a free position, while `""` is the default graph; a single term is encoded from and decoded to a `byte[]`
//! of its UTF-8.
//!
//! Probes cross as their terms, four per probe, beside their specs ([`probes`]). Terms come back in packed
//! chunks (`Payload.java`, [`java_payload`]): the UTF-8 text of a chunk's distinct terms once, and an `int` per
//! position naming its term.
//!
//! `exceptions` raises a failure as a Java exception, `handles` holds what the Java side addresses by handle, and
//! `convert` converts the values that cross.

mod convert;
pub mod engine;
mod exceptions;
mod folds;
mod handles;
pub mod payload;
mod predicates;
mod probes;
mod sections;
pub mod serialize;
pub mod streams;
mod values;

use std::sync::atomic::Ordering;

use convert::{
    ArrayReader, bytes, code, direct_rows, java_bytes, java_codes, java_longs, java_payload,
    java_ranges, java_strings, java_unsigned, java_unsigned_pair, limits, nullable, size,
};
use engine::Store;
use exceptions::{bind_exceptions, call, call_without_env};
use handles::{OPEN_HANDLES, Stream, cancel_token, store, token_of};
use jni::objects::{
    JBooleanArray, JByteArray, JByteBuffer, JClass, JLongArray, JObject, JObjectArray, JString,
};
use jni::sys::{jboolean, jbyteArray, jint, jlong};
use jni::{Env, EnvUnowned};
use payload::Pace;
use probes::{call_with_probe, java_probe, java_probes, java_terms};
use serialize::{from_rdf, serialize_rdf};
use vortex_rdf_core::blocking::Token;
use vortex_rdf_core::{QuadColumn, default_lookahead};

/// A native call's failure: the store's own, or a JNI call's.
type Failure = Box<dyn std::error::Error>;

/// The code of a term the dictionary lacks: `VortexRdfStore.ABSENT`, past every dictionary.
const ABSENT: jlong = jlong::MAX;

/// The refusal of a position `Probe.Position` has no number for: a fault of the binding, not of the caller.
const UNKNOWN_POSITION: &str = "an unknown position";

/// The most rows a read hands over: what a Java `ArrayList` holds.
const MAX_JAVA_LIST: usize = i32::MAX as usize - 8;

/// Binds the classes a failed allocation is raised through; `Native` calls it once, as soon as the library is loaded.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_bindExceptions<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
) {
    bind_exceptions(&mut env);
}

/// Writes an RDF file as a store file ([`serialize_rdf`]): `format` is `null` for the one the input's extension names.
/// A cancel of the token ([`token_of`]) stops the build.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_serializeRdf<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    input: JString<'local>,
    output: JString<'local>,
    format: JString<'local>,
    layout: JString<'local>,
    indexes: JObjectArray<'local, JString<'local>>,
    token: jlong,
) {
    call(&mut env, |env| {
        let input = input.try_to_string(env)?;
        let output = output.try_to_string(env)?;
        let format = nullable(env, &format)?;
        let layout = layout.try_to_string(env)?;
        let indexes = index_names(env, &indexes)?;
        let token = token_of(token)?;
        Ok(serialize_rdf(
            input.as_ref(),
            output.as_ref(),
            format.as_deref(),
            &layout,
            &indexes,
            token.as_ref(),
        )?)
    })
}

/// Builds the RDF document `data` into a store in memory ([`from_rdf`]), and returns its handle. The array is read as
/// the build goes ([`ArrayReader`]). A cancel of the token ([`token_of`]) stops the build.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_fromRdf<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    data: JByteArray<'local>,
    format: JString<'local>,
    layout: JString<'local>,
    indexes: JObjectArray<'local, JString<'local>>,
    token: jlong,
) -> jlong {
    call(&mut env, |env| {
        let format = format.try_to_string(env)?;
        let layout = layout.try_to_string(env)?;
        let indexes = index_names(env, &indexes)?;
        let token = token_of(token)?;
        let document = ArrayReader::new(env, &data)?;
        let store = from_rdf(document, &format, &layout, &indexes, token.as_ref())?;
        Ok(Box::into_raw(Box::new(store)) as jlong)
    })
}

/// The index names a build is given.
fn index_names(
    env: &mut Env<'_>,
    names: &JObjectArray<'_, JString<'_>>,
) -> Result<Vec<String>, Failure> {
    let names: Option<Vec<String>> = java_terms(env, names)?.into_iter().collect();
    Ok(names.ok_or("a null index name")?)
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
    call_with_probe(&mut env, &terms, [s, p, o, g], &narrowing, |probe| {
        let token = token_of(token)?;
        Ok(store(h).count(probe, token.as_ref())? as jlong)
    })
}

/// One probe's view statistics ([`java_probe`]), built racing the token ([`token_of`]): the ten longs of
/// [`statistics_longs`](engine::statistics_longs), its row-count hint and each position's distinct-count hint.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_viewStatistics<'local>(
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
) -> JLongArray<'local> {
    call(&mut env, |env| {
        let probe = java_probe(env, &terms, [s, p, o, g], &narrowing)?;
        let token = token_of(token)?;
        let stats = store(h).view_statistics(probe, token.as_ref())?;
        java_longs(
            env,
            &engine::statistics_longs(stats.rows, stats.distinct_counts),
        )
    })
}

/// The column of the position `position` numbers, `Probe.Position.ordinal()`: 0 to 3, `(s, p, o, g)`.
fn java_position(position: jint) -> Result<QuadColumn, Failure> {
    let column = QuadColumn::ALL.get(usize::try_from(position).unwrap_or(usize::MAX));
    Ok(*column.ok_or(UNKNOWN_POSITION)?)
}

/// The least and the greatest code of the column at `position` ([`java_position`]) over one probe's rows
/// ([`java_probe`]), read racing the token ([`token_of`]): two `long`s, least first, or none where it keeps no row.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_matchCodeBounds<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    terms: JObjectArray<'local, JString<'local>>,
    s: jlong,
    p: jlong,
    o: jlong,
    g: jlong,
    narrowing: JLongArray<'local>,
    position: jint,
    token: jlong,
) -> JLongArray<'local> {
    call(&mut env, |env| {
        let probe = java_probe(env, &terms, [s, p, o, g], &narrowing)?;
        let column = java_position(position)?;
        let token = token_of(token)?;
        let bounds = store(h).code_bounds(probe, column, token.as_ref())?;
        let codes = bounds.map_or_else(Vec::new, |(least, greatest)| vec![least, greatest]);
        java_unsigned(env, &codes)
    })
}

/// The distinct codes of the column at `position` over one probe's rows beside their row counts, `{codes, counts}`, the
/// arguments those of [`Java_org_vortexrdf_Native_matchCodeBounds`].
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_matchValueCounts<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    terms: JObjectArray<'local, JString<'local>>,
    s: jlong,
    p: jlong,
    o: jlong,
    g: jlong,
    narrowing: JLongArray<'local>,
    position: jint,
    token: jlong,
) -> JObjectArray<'local, JLongArray<'local>> {
    call(&mut env, |env| {
        let probe = java_probe(env, &terms, [s, p, o, g], &narrowing)?;
        let column = java_position(position)?;
        let token = token_of(token)?;
        let (codes, counts) = store(h).value_counts(probe, column, token.as_ref())?;
        java_unsigned_pair(env, [&codes, &counts])
    })
}

/// Each probe's count, in their order ([`java_probes`]): the rows it keeps of its match, within its window. At most
/// `lookahead` probes run at a time, [`default_lookahead`] for `0` (the Java side sends no negative one); the batch is
/// one read racing the token ([`token_of`]).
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
        let lookahead = match size(lookahead) {
            0 => default_lookahead(),
            lookahead => lookahead,
        };
        let token = token_of(token)?;
        let counts = store(h).count_many(probes, lookahead, token.as_ref())?;
        let counts: Vec<i64> = counts.into_iter().map(|count| count as i64).collect();
        java_longs(env, &counts)
    })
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
        Ok(Stream::Terms(opened?).open())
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
        let first = stream.next_payload()?.unwrap_or_default();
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
        match terms.next_payload()? {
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
        Ok(Stream::Codes(opened?).open())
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
    call_without_env(&mut env, |env| {
        // SAFETY: `CodeChunks.next` has checked that the buffer holds the rows.
        let out = unsafe { direct_rows(env, &buf, max_rows, "codeStreamNext") }?;
        // SAFETY: the Java side passes a stream `codeStreamOpen` returned, before freeing it, one call at a
        // time (its `NativeStream` serializes them).
        let Stream::Codes(codes) = (unsafe { Stream::get(stream) }) else {
            return Err("codeStreamNext: not a code stream".into());
        };
        Ok(codes.next(out)? as jint)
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
    term: JByteArray<'local>,
) -> jlong {
    call_without_env(&mut env, |env| {
        let code = store(h).encode(str::from_utf8(&bytes(env, &term))?)?;
        Ok(code.map_or(ABSENT, |c| c as jlong))
    })
}

/// A code's term; `null` for a negative code or one outside the dictionary.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_decode<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    c: jlong,
) -> jbyteArray {
    let term = call_without_env(&mut env, |env| match code(c) {
        Some(c) => Ok(store(h).decode_with(c, |term| java_bytes(env, term.as_bytes()))?),
        None => Ok(None),
    });
    term.unwrap_or(std::ptr::null_mut())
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

/// The candidate `codes` a term predicate passes and those it leaves undecided ([`engine::Store::filter_codes`]),
/// as `{passed, undecided}`, a `long[]` each: the predicate of the members `texts` and `asStr` spell
/// ([`predicates`]), tested over the candidates, which must be sorted, unique and inside the dictionary.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_filterCodes<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    texts: JObjectArray<'local, JString<'local>>,
    as_str: JBooleanArray<'local>,
    codes: JLongArray<'local>,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        let predicate = predicates::java_predicate(env, &texts, &as_str, "filterCodesAll")?;
        let codes = predicates::java_candidates(env, &codes)?;
        let (passed, undecided) = store(h).filter_codes(&predicate, &codes)?;
        let answer = JObjectArray::<JObject>::new(env, 2, JObject::null())?;
        for (slot, codes) in [(0, passed), (1, undecided)] {
            // Each a candidate, so a non-negative `long`.
            let codes: Vec<i64> = codes.iter().map(|&code| code as i64).collect();
            let codes = java_longs(env, &codes)?;
            answer.set_element(env, slot, &codes)?;
        }
        Ok(answer)
    })
}

/// The code ranges a term predicate passes and those it leaves undecided ([`engine::Store::filter_ranges`]), as
/// [`java_ranges`] gives them: the predicate of the members `texts` and `asStr` spell ([`predicates`]), over every code
/// of the dictionary.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_filterRanges<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    texts: JObjectArray<'local, JString<'local>>,
    as_str: JBooleanArray<'local>,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        let predicate = predicates::java_predicate(env, &texts, &as_str, "filterRangesAll")?;
        let ranges = store(h).filter_ranges(&predicate)?;
        java_ranges(env, &ranges.passed, &ranges.undecided)
    })
}

/// The dictionary's type sections, in code order, as [`sections::java_sections`] lays them out.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_sections<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        sections::java_sections(env, store(h).sections()?)
    })
}

/// The position of the section holding a code; `-1` for a negative code or one outside the dictionary.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_sectionOfCode<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    c: jlong,
) -> jint {
    call(&mut env, |_| {
        let map = store(h).sections()?;
        Ok(sections::position(
            code(c).and_then(|c| map.section_of_code(c)),
        ))
    })
}

/// The position of the section of the class `termClass` names labelled `label`, a language tag or a datatype IRI as
/// spelled, `""` in a class of one section; `-1` for none.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_findSection<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    term_class: JString<'local>,
    label: JString<'local>,
) -> jint {
    call(&mut env, |env| {
        let class = sections::class(&term_class.try_to_string(env)?)?;
        let label = label.try_to_string(env)?;
        Ok(sections::position(store(h).sections()?.find(class, &label)))
    })
}

/// `{first, end}`: the positions of the sections of the class `termClass` names, `end` exclusive, equal for none.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_sectionsOfClass<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    term_class: JString<'local>,
) -> JLongArray<'local> {
    call(&mut env, |env| {
        let term_class = term_class.try_to_string(env)?;
        sections::java_class(env, store(h).sections()?, &term_class)
    })
}

/// The positions of the sections whose language tag SPARQL's `langMatches` matches against `range` and of those it
/// leaves undecided, as [`java_ranges`] gives ranges.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_langRange<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    range: JString<'local>,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        let range = range.try_to_string(env)?;
        let matched = store(h).sections()?.lang_range(&range);
        sections::java_lang_range(env, matched)
    })
}

/// The values the column `column` names holds for `codes`, a row a code in their order, as [`values::java_values`] lays
/// them out. A negative code is the caller's error, as a candidate of [`Java_org_vortexrdf_Native_filterCodes`] is.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_valuesOfCodes<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    column: JString<'local>,
    codes: JLongArray<'local>,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        let column = values::column(&column.try_to_string(env)?)?;
        let codes = predicates::java_candidates(env, &codes)?;
        let read = store(h).values_of_codes(column, &codes)?;
        values::java_values(env, column, &read)
    })
}

/// [`Java_org_vortexrdf_Native_valuesOfCodes`] for the codes `start` to `end`, exclusive, neither negative.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_valuesOfRange<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    h: jlong,
    column: JString<'local>,
    start: jlong,
    end: jlong,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        let column = values::column(&column.try_to_string(env)?)?;
        let read = store(h).values_of_range(column, start as u64..end as u64)?;
        values::java_values(env, column, &read)
    })
}

/// The groups of the rows of key columns, `{ids, firstRows}` ([`folds::java_group_ids`]).
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_groupIds<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    columns: JObjectArray<'local, JLongArray<'local>>,
) -> JObjectArray<'local, JLongArray<'local>> {
    call(&mut env, |env| folds::java_group_ids(env, &columns))
}

/// The partials of each of `groups` groups of `values`, an array of the type `kind` names, as
/// [`folds::java_fold_by_group`] lays them out: `groupIds` holds each row's group, and a row is null where `validity`,
/// unless `null`, is false or its value is NaN.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_foldByGroup<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    values: JObject<'local>,
    kind: jint,
    validity: JBooleanArray<'local>,
    group_ids: JLongArray<'local>,
    groups: jint,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        folds::java_fold_by_group(env, values, kind, &validity, &group_ids, groups)
    })
}

/// The partials of selections of the rows of `values`, which cross as in [`Java_org_vortexrdf_Native_foldByGroup`], as
/// [`folds::java_sum_selections`] lays them out: selection `i` lists `rows[offsets[i]..offsets[i + 1]]`, and is those
/// rows or, with `allBut`, every row but those.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_vortexrdf_Native_sumSelections<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    values: JObject<'local>,
    kind: jint,
    validity: JBooleanArray<'local>,
    rows: JLongArray<'local>,
    offsets: JLongArray<'local>,
    all_but: jboolean,
) -> JObjectArray<'local, JObject<'local>> {
    call(&mut env, |env| {
        folds::java_sum_selections(env, values, kind, &validity, &rows, &offsets, all_but)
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
    // SAFETY: `VortexRdfStore.matchCodes` has checked that the buffer holds the rows.
    let out = unsafe { direct_rows(&env, &buf, max_rows, "matchCodes") };
    call_with_probe(&mut env, &terms, [s, p, o, g], &narrowing, |probe| {
        let token = token_of(token)?;
        Ok(store(h).match_codes(probe, out?, token.as_ref())? as jint)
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

/// Cancels a token: every call racing it stops at its next await, and a call given it later refuses to start.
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

/// Frees a token's handle; the calls and streams that took the token keep their own clone of it.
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
