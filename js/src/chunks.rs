//! The wasm iterator handles behind `matchCodeChunks` (`CodeChunks`),
//! `matchCodesMany` (`ProbeAnswers`) and `match` (`QuadChunks`), the glue
//! that hands the first two to JS as a synchronous `Iterable` that is also
//! `Disposable` (`makeHandleIterable` in js-snippets/lazy-rdf.js), and the
//! JS shapes of core's probe reads: code columns ([`columns_object`]) and
//! the rows `match` and `getQuads` hand to the lazy read model
//! ([`rows_payload`]). A handle's `next()` pulls one chunk or answers one
//! probe on the calling thread: no wasm read path performs I/O, so nothing is
//! spawned and a pull never suspends (see `resolve_now`). A handle reads
//! through its own reference to the store's rows, so it reads the store as
//! it was when the handle was made, freed or mutated since.

use futures::stream::{self, LocalBoxStream};
use futures::{Stream, StreamExt, TryStreamExt};
use js_sys::{Object, Reflect};
use vortex_rdf_core::{
    CodeChunkStream, Probe, QuadColumn, QuadRows, Result as CoreResult, SharedQuad, TermCode,
    VortexRdfStore as CoreStore,
};
use wasm_bindgen::prelude::*;

use crate::codes::code_array;
use crate::error::js_err;
use crate::probes::DEFAULT_BATCH_ROWS;
use crate::resolve_now;

#[wasm_bindgen(module = "/js-snippets/lazy-rdf.js")]
extern "C" {
    /// Wrap an iterator handle into a synchronous `Iterable` that is also
    /// `Disposable`: each `next()` pulls the handle once, unless `signal` has
    /// aborted, and the handle is freed at its end, at an error, on
    /// `return()` and on `[Symbol.dispose]`.
    #[wasm_bindgen(js_name = makeHandleIterable)]
    fn make_handle_iterable(handle: JsValue, signal: &JsValue) -> JsValue;
}

/// `handle` as the `Iterable` its call returns, ended early by `signal`
/// (`undefined` for none).
pub(crate) fn handle_iterable(handle: impl Into<JsValue>, signal: &JsValue) -> JsValue {
    make_handle_iterable(handle.into(), signal)
}

/// An `Iterable` that has already finished, with no handle under it: what
/// a call given an already aborted signal returns.
pub(crate) fn finished_iterable() -> JsValue {
    make_handle_iterable(JsValue::UNDEFINED, &JsValue::UNDEFINED)
}

/// `stream`'s next item as `payload` makes it a JS value, or `undefined` at
/// the end: one `next()` of a chunk handle. The stream is dropped at its end
/// and at the first error, so every later pull answers `undefined`.
fn pull_next<T, S>(
    stream: &mut Option<S>,
    payload: impl FnOnce(T) -> Result<JsValue, JsValue>,
) -> Result<JsValue, JsValue>
where
    S: Stream<Item = CoreResult<T>> + Unpin,
{
    let Some(items) = stream.as_mut() else {
        return Ok(JsValue::UNDEFINED);
    };
    let pulled = resolve_now(items.try_next()).and_then(|item| item.map(payload).transpose());
    if !matches!(pulled, Ok(Some(_))) {
        *stream = None;
    }
    Ok(pulled?.unwrap_or(JsValue::UNDEFINED))
}

/// Code columns as `{ <column>: Float64Array, …, length }`, one copy per
/// column of `columns`: a chunk's, or all four of a match's (`matchCodes`).
pub(crate) fn columns_object(
    columns: &[QuadColumn],
    codes: &[impl AsRef<[TermCode]>],
) -> Result<JsValue, JsValue> {
    let object = Object::new();
    for (column, codes) in columns.iter().zip(codes) {
        let codes = code_array(codes.as_ref())?;
        Reflect::set(&object, &column.name().into(), &codes)?;
    }
    let rows = codes.first().map_or(0, |codes| codes.as_ref().len());
    Reflect::set(&object, &"length".into(), &JsValue::from_f64(rows as f64))?;
    Ok(object.into())
}

/// Rows as the payload `buildLazyQuads` takes: `getQuads`' whole match, or a
/// chunk of `match`'s stream. Code rows are their four code columns plus
/// `dict`, the store's `LazyDict`, which decodes them, so no term string is
/// touched; term rows are packed as N-Triples term columns
/// ([`TermColumns`]). Core reads codes exactly when the store's rows are
/// code-addressable, which is when the store has a `LazyDict`.
pub(crate) fn rows_payload(rows: QuadRows, dict: Option<&JsValue>) -> Result<JsValue, JsValue> {
    match rows {
        QuadRows::Codes(codes) => {
            let dict = dict.ok_or_else(|| js_err("code rows read without a term dictionary"))?;
            let payload = columns_object(&QuadColumn::ALL, &codes)?;
            Reflect::set(&payload, &"dict".into(), dict)?;
            Ok(payload)
        }
        QuadRows::Terms(quads) => {
            let mut columns = TermColumns::new();
            for quad in &quads {
                columns.push(quad);
            }
            columns.into_payload()
        }
    }
}

/// The handle under `matchCodeChunks`' iterable: the match's code chunks,
/// one pulled per `next()`.
#[wasm_bindgen(skip_typescript)]
pub struct CodeChunks {
    /// The chunk stream; `None` once it has ended or failed.
    stream: Option<CodeChunkStream>,
    /// The columns of each chunk, in `(s, p, o, g)` order.
    columns: Vec<QuadColumn>,
}

impl CodeChunks {
    pub(crate) fn new(stream: CodeChunkStream, columns: Vec<QuadColumn>) -> Self {
        CodeChunks {
            stream: Some(stream),
            columns,
        }
    }
}

#[wasm_bindgen]
impl CodeChunks {
    /// The JS `next()`: the next chunk, or `undefined` at the end
    /// ([`pull_next`]).
    #[wasm_bindgen(js_name = next)]
    pub fn pull(&mut self) -> Result<JsValue, JsValue> {
        let columns = &self.columns;
        pull_next(&mut self.stream, |chunk| columns_object(columns, &chunk))
    }
}

/// The handle under `matchCodesMany`' iterable: one probe answered per
/// `next()`, as `matchCodes` answers it.
#[wasm_bindgen(skip_typescript)]
pub struct ProbeAnswers {
    /// The store the probes run on; `None` when its rows have no codes, so
    /// that every probe answers `null` and none runs.
    store: Option<CoreStore>,
    /// The probes still to answer; empty once each has, or one has failed.
    probes: std::vec::IntoIter<Probe>,
}

impl ProbeAnswers {
    pub(crate) fn new(store: Option<CoreStore>, probes: Vec<Probe>) -> Self {
        ProbeAnswers {
            store,
            probes: probes.into_iter(),
        }
    }
}

#[wasm_bindgen]
impl ProbeAnswers {
    /// The JS `next()`. The probes are dropped at the first error, so every
    /// later call returns `undefined`.
    #[wasm_bindgen(js_name = next)]
    pub fn pull(&mut self) -> Result<JsValue, JsValue> {
        let Some(probe) = self.probes.next() else {
            return Ok(JsValue::UNDEFINED);
        };
        let Some(store) = &self.store else {
            return Ok(JsValue::NULL);
        };
        let answer = resolve_now(store.probe_codes(&probe))
            .and_then(|codes| columns_object(&QuadColumn::ALL, &codes));
        if answer.is_err() {
            self.probes = Vec::new().into_iter();
        }
        answer
    }
}

/// The handle under `match`'s stream (`makeLazyQuadStream` in
/// js-snippets/lazy-rdf.js): the match's rows in chunks of at most 8,192
/// (`DEFAULT_BATCH_ROWS`), one pulled per `next()`, each the payload
/// [`rows_payload`] makes of it, as `getQuads` makes one of the whole match.
/// Nothing is read until the first pull, which runs the probe.
#[wasm_bindgen(skip_typescript)]
pub struct QuadChunks {
    /// The match's rows; `None` once they have ended or failed.
    rows: Option<LocalBoxStream<'static, CoreResult<QuadRows>>>,
    /// The store's `LazyDict`, when its rows are code-addressable.
    dict: Option<JsValue>,
}

impl QuadChunks {
    /// The rows `probe` matches on `store`, read from the first pull on.
    pub(crate) fn new(store: CoreStore, probe: Probe, dict: Option<JsValue>) -> Self {
        let rows = stream::once(async move {
            store
                .probe_row_chunks(&probe, &QuadColumn::ALL, DEFAULT_BATCH_ROWS)
                .await
        })
        .try_flatten()
        .boxed_local();
        QuadChunks {
            rows: Some(rows),
            dict,
        }
    }
}

#[wasm_bindgen]
impl QuadChunks {
    /// The JS `next()`: the next chunk, or `undefined` at the end
    /// ([`pull_next`]).
    #[wasm_bindgen(js_name = next)]
    pub fn pull(&mut self) -> Result<JsValue, JsValue> {
        let dict = self.dict.as_ref();
        pull_next(&mut self.rows, |rows| rows_payload(rows, dict))
    }
}

/// Rows packed as N-Triples term columns, the term payload of `match` and
/// `getQuads`: `{ offsets, bytes }` under `s`, `p`, `o` and `g`, plus
/// `length`. Each term goes in as the shared decode hands it over, in its
/// N-Triples spelling already (the default graph as the empty string, this
/// payload's vocabulary for it), so the bytes go straight into the column:
/// no parse into oxrdf terms, no re-render.
struct TermColumns {
    /// Per column, `(s, p, o, g)`: the offsets, seeded with a leading 0, and
    /// the bytes.
    columns: [(Vec<u32>, Vec<u8>); 4],
}

impl TermColumns {
    fn new() -> Self {
        TermColumns {
            columns: std::array::from_fn(|_| (vec![0], Vec::new())),
        }
    }

    /// Append `row`'s four terms.
    fn push(&mut self, row: &SharedQuad) {
        let terms = [&row.s, &row.p, &row.o, &row.g];
        for ((offsets, bytes), term) in self.columns.iter_mut().zip(terms) {
            bytes.extend_from_slice(term.as_bytes());
            offsets.push(bytes.len() as u32);
        }
    }

    /// The payload object, each column copied into JS.
    fn into_payload(self) -> Result<JsValue, JsValue> {
        let payload = Object::new();
        for (column, (offsets, bytes)) in QuadColumn::ALL.iter().zip(&self.columns) {
            let packed = term_column(offsets, bytes)?;
            Reflect::set(&payload, &column.name().into(), &packed)?;
        }
        let rows = JsValue::from_f64((self.columns[0].0.len() - 1) as f64);
        Reflect::set(&payload, &"length".into(), &rows)?;
        Ok(payload.into())
    }
}

/// Pack one term column's offsets/bytes into a `{offsets, bytes}` JS object.
fn term_column(offsets: &[u32], bytes: &[u8]) -> Result<JsValue, JsValue> {
    let offs = js_sys::Uint32Array::new_with_length(offsets.len() as u32);
    offs.copy_from(offsets);
    let bys = js_sys::Uint8Array::new_with_length(bytes.len() as u32);
    bys.copy_from(bytes);
    let column = Object::new();
    Reflect::set(&column, &"offsets".into(), &offs)?;
    Reflect::set(&column, &"bytes".into(), &bys)?;
    Ok(column.into())
}
