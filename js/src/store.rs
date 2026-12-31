//! The `VortexRdfStore` and `TermDict` wasm bindings.
//!
//! Every `pub` method here is exported to JS under its `js_name`, or under
//! its own name without one. api.d.ts, the published type surface, documents
//! what each does; the docs here say only what the Rust side adds. The reads
//! are synchronous although core's are `async`: no wasm read path performs
//! I/O (see `resolve_now`), and only `match` defers its read, to its stream.

use std::cell::OnceCell;
use std::io::Cursor;

use futures::{Stream, stream};
use js_sys::{Array, Object};
use vortex_rdf_core::common::{formats::format_from_name, terms::parse_quads_from_reader};
use vortex_rdf_core::{
    DictSnapshot, LayoutStrategy, RawQuad, Result as CoreResult, TermCode,
    VortexRdfStore as CoreStore, export_rdf,
};
use wasm_bindgen::prelude::*;

use crate::chunks::{
    CodeChunks, ProbeAnswers, QuadChunks, handle_iterable, probe_codes, rows_payload,
};
use crate::codes::{ABSENT, code_from_js, code_to_js};
use crate::error::{core_err, core_err_ctx, js_err, js_range_err, js_type_err};
use crate::folds::{bounds_object, value_counts_object};
use crate::ingest::{js_array_to_dictionary_array, js_array_to_raw_quads, rdfjs_stream_to_quads};
use crate::options::{BuildConfig, parse_build_options};
use crate::predicates::{filter_ranges_object, parse_predicate};
use crate::probes::{
    batch_signal, chunk_probe, parse_probes, quad_column, read_probe, shape_of, string_arg,
};
use crate::resolve_now;
use crate::sections::{lang_sections, parse_class, section_array, section_object};
use crate::terms::{pattern_probe, quad_arg};
use crate::values::{parse_codes, parse_column, parse_range, values_object};

#[wasm_bindgen(module = "/js-snippets/lazy-rdf.js")]
extern "C" {
    /// Wrap a `TermDict` handle into a `LazyDict`, which decodes a term code to
    /// its string on demand and interns the result. Built once per store read.
    #[wasm_bindgen(js_name = makeDictView)]
    fn make_dict_view(dict: TermDict) -> JsValue;

    /// Build a `LazyQuad[]` from a column payload — for `getQuads`.
    #[wasm_bindgen(js_name = buildLazyQuads)]
    fn build_lazy_quads(payload: &JsValue) -> js_sys::Array;

    /// Build a `Stream<LazyQuad>` over a `QuadChunks` handle, which it pulls a
    /// chunk at a time as its quads are taken — for `match`.
    #[wasm_bindgen(js_name = makeLazyQuadStream)]
    fn make_lazy_quad_stream(chunks: QuadChunks) -> JsValue;

}

// ─── VortexRdfStore ─────────────────────────────────────────────────────────────

#[wasm_bindgen(skip_typescript)]
pub struct VortexRdfStore {
    inner: CoreStore,
    // The store's term dictionary as a JS `LazyDict`, built once on the first
    // Dictionary-layout read and shared by every LazyTerm this store produces
    // (their `.equals` fast path keys on its identity). Not exposed to JS.
    dict_view: OnceCell<JsValue>,
}

impl VortexRdfStore {
    fn wrap(inner: CoreStore) -> Self {
        Self {
            inner,
            dict_view: OnceCell::new(),
        }
    }

    /// Build a store from a quad stream under `config`, labelling a failure
    /// as the build's. `fromString` builds through here, and so does
    /// `fromQuads` but for a Dictionary-layout array, which goes through the
    /// interning sink.
    async fn build(
        quads: impl Stream<Item = CoreResult<RawQuad>> + Unpin + Send + 'static,
        config: BuildConfig,
    ) -> Result<Self, JsValue> {
        let inner = CoreStore::from_quads(quads, config.layout, config.indexes)
            .await
            .map_err(|e| core_err_ctx("Vortex build error", e))?;
        Ok(Self::wrap(inner))
    }

    /// The store's dictionary as a snapshot, or `None` when the code path
    /// does not apply. Core's [`dict_reader`](CoreStore::dict_reader) is the
    /// one "codes are decodable" gate (the Dictionary layout — see its doc for
    /// why anything less decodes to wrong terms), and a snapshot
    /// needs the dictionary resident, as every dictionary in this build is.
    fn dict_snapshot(&self) -> Option<DictSnapshot> {
        self.inner.dict_reader()?.snapshot()
    }

    /// The store's `LazyDict`, which decodes a match's code columns, built
    /// once over a snapshot and cached; `None` when the code path does not
    /// apply (see [`dict_snapshot`](Self::dict_snapshot)), where core reads
    /// a match's rows as terms.
    ///
    /// The `LazyDict` holds a [`DictSnapshot`] and decodes each code the first
    /// time it is observed, interning the result — so a query pays one boundary
    /// crossing per *distinct* term it actually reads, and a query that only
    /// counts rows or compares terms by code pays none at all. Building it is
    /// O(1): nothing is flattened or copied up front. `makeDictView` only
    /// constructs it and never calls back into the store, so the cache is
    /// filled once and never changes: the store's dictionary never does.
    fn lazy_dict(&self) -> Option<JsValue> {
        let snapshot = self.dict_snapshot()?;
        let view = self
            .dict_view
            .get_or_init(|| make_dict_view(TermDict { snapshot }));
        Some(view.clone())
    }
}

/// An immutable snapshot of a store's term dictionary, the JS `TermDict`. Its
/// codes cross as JS numbers, checked both ways by `crate::codes`.
///
/// Handed to the JS lazy read model, which decodes a read's codes through it.
/// Retains the dictionary only, not the store's quad data.
#[wasm_bindgen(skip_typescript)]
pub struct TermDict {
    snapshot: DictSnapshot,
}

#[wasm_bindgen]
impl TermDict {
    /// Takes the code as a `JsValue`, not an `f64`, so that nothing is
    /// coerced: `null`, `[]` or `false` never decodes as code 0, nor `true`,
    /// `'1'` or `[1]` as code 1.
    pub fn decode(&self, code: JsValue) -> Result<Option<String>, JsValue> {
        let code = term_code(&code)?;
        Ok(self.snapshot.decode(code))
    }

    /// Core's [`DictSnapshot::encode`], whose code must also fit a JS number,
    /// or [`ABSENT`] for a term the dictionary lacks. Takes the term
    /// uncoerced, a `TypeError` for a value that is no string.
    pub fn encode(&self, term: JsValue) -> Result<f64, JsValue> {
        let term = string_arg(&term, "a term")?;
        match self.snapshot.encode(&term).map_err(core_err)? {
            Some(code) => code_to_js(code).map_err(js_err),
            None => Ok(ABSENT),
        }
    }

    pub fn sections(&self) -> Result<Array, JsValue> {
        self.snapshot
            .sections()
            .iter()
            .map(section_object)
            .collect()
    }

    /// Takes the code as [`decode`](Self::decode) does, uncoerced.
    #[wasm_bindgen(js_name = sectionOfCode)]
    pub fn section_of_code(&self, code: JsValue) -> Result<JsValue, JsValue> {
        let sections = self.snapshot.sections();
        match sections.section_of_code(term_code(&code)?) {
            Some(index) => section_object(sections.section(index)),
            None => Ok(JsValue::UNDEFINED),
        }
    }

    /// Takes the class and the label as `JsValue`s, uncoerced, as
    /// [`decode`](Self::decode) takes its code.
    #[wasm_bindgen(js_name = findSection)]
    pub fn find_section(&self, term_class: JsValue, label: JsValue) -> Result<JsValue, JsValue> {
        let class = parse_class(&term_class)?;
        let label = string_arg(&label, "a section's label")?;
        let sections = self.snapshot.sections();
        match sections.find(class, &label) {
            Some(index) => section_object(sections.section(index)),
            None => Ok(JsValue::UNDEFINED),
        }
    }

    /// Takes the class uncoerced, as [`find_section`](Self::find_section)
    /// does.
    #[wasm_bindgen(js_name = sectionsOfClass)]
    pub fn sections_of_class(&self, term_class: JsValue) -> Result<Array, JsValue> {
        let class = parse_class(&term_class)?;
        let sections = self.snapshot.sections();
        section_array(sections, sections.sections_of_class(class))
    }

    /// Takes the range uncoerced, as [`find_section`](Self::find_section)
    /// takes its label.
    #[wasm_bindgen(js_name = langRange)]
    pub fn lang_range(&self, range: JsValue) -> Result<JsValue, JsValue> {
        let range = string_arg(&range, "a language range")?;
        let sections = self.snapshot.sections();
        lang_sections(sections, sections.lang_range(&range))
    }

    #[wasm_bindgen(js_name = filterRanges)]
    pub fn filter_ranges(&self, predicate: JsValue) -> Result<JsValue, JsValue> {
        let predicate = parse_predicate(&predicate)?;
        let ranges = self.snapshot.filter_ranges(&predicate).map_err(core_err)?;
        filter_ranges_object(&ranges)
    }

    /// Takes the column and the codes as `JsValue`s, uncoerced, as
    /// [`decode`](Self::decode) takes its code.
    #[wasm_bindgen(js_name = valuesOfCodes)]
    pub fn values_of_codes(&self, column: JsValue, codes: JsValue) -> Result<JsValue, JsValue> {
        let column = parse_column(&column)?;
        let codes = parse_codes(&codes)?;
        let read = self.snapshot.values_of_codes(column, &codes);
        values_object(column, &read.map_err(core_err)?)
    }

    /// Takes the column and the range uncoerced, as
    /// [`values_of_codes`](Self::values_of_codes) does.
    #[wasm_bindgen(js_name = valuesOfRange)]
    pub fn values_of_range(&self, column: JsValue, codes: JsValue) -> Result<JsValue, JsValue> {
        let column = parse_column(&column)?;
        let codes = parse_range(&codes)?;
        let read = self.snapshot.values_of_range(column, codes);
        values_object(column, &read.map_err(core_err)?)
    }
}

/// The code a `TermDict` method is given: a `TypeError` for a value that is
/// no number, a `RangeError` for a number that is no code.
fn term_code(code: &JsValue) -> Result<TermCode, JsValue> {
    let number = code.as_f64().ok_or_else(|| {
        js_type_err(format!(
            "a term code is a number, an integer from 0 to 2^53 - 1 \
             (Number.MAX_SAFE_INTEGER), got {}",
            shape_of(code)
        ))
    })?;
    code_from_js(number).map_err(js_range_err)
}

#[wasm_bindgen]
impl VortexRdfStore {
    /// `VortexRdfStore.ABSENT`, the code `TermDict.encode` answers for a term
    /// the dictionary lacks ([`ABSENT`]).
    #[wasm_bindgen(getter = ABSENT)]
    pub fn absent() -> f64 {
        ABSENT
    }

    /// Takes ownership of the buffer wasm-bindgen marshalled from the caller's
    /// `Uint8Array`, so the load holds a single copy of the bytes.
    #[wasm_bindgen(js_name = fromBytes)]
    pub async fn from_bytes(bytes: Vec<u8>) -> Result<VortexRdfStore, JsValue> {
        let inner = CoreStore::from_bytes_owned(bytes).await.map_err(core_err)?;
        Ok(VortexRdfStore::wrap(inner))
    }

    /// Takes the text and the format as `JsValue`s, uncoerced, a `TypeError`
    /// for either that is no string.
    #[wasm_bindgen(js_name = fromString)]
    pub async fn from_string(
        input: JsValue,
        format_name: JsValue,
        options: JsValue,
    ) -> Result<VortexRdfStore, JsValue> {
        let input = string_arg(&input, "the RDF text")?;
        let format_name = string_arg(&format_name, "a format name")?;
        let format = format_from_name(&format_name).map_err(core_err)?;
        let config = parse_build_options(options)?;
        Self::build(parse_quads_from_reader(Cursor::new(input), format), config).await
    }

    #[wasm_bindgen(js_name = fromQuads)]
    pub async fn from_quads(quads: JsValue, options: JsValue) -> Result<VortexRdfStore, JsValue> {
        let config = parse_build_options(options)?;
        if !Array::is_array(&quads) {
            return Self::build(rdfjs_stream_to_quads(quads)?, config).await;
        }
        let quads: Array = quads.unchecked_into();
        // Dictionary layout: push each decoded quad straight into the
        // interning sink so no `Vec<RawQuad>` of the whole array is ever built.
        if config.layout == LayoutStrategy::Dictionary {
            let built = js_array_to_dictionary_array(&quads, config.indexes)?;
            return Ok(Self::wrap(CoreStore::from_built(built).map_err(core_err)?));
        }
        let quads = js_array_to_raw_quads(&quads)?;
        Self::build(stream::iter(quads.into_iter().map(Ok)), config).await
    }

    pub fn layout(&self) -> String {
        // Core's Display: the canonical kebab-case name every frontend reports.
        self.inner.layout().to_string()
    }

    pub fn indexes(&self) -> Vec<String> {
        self.inner
            .indexes()
            .iter()
            .map(|index| index.to_string())
            .collect()
    }

    #[wasm_bindgen(js_name = toBytes)]
    pub async fn to_bytes(&self) -> Result<Vec<u8>, JsValue> {
        // Complete native-container bytes: the quad table is the transparent
        // root child and, under the Dictionary layout, the FSST-compressed
        // term dictionary and index copies ride as auxiliary children, so the
        // bytes are self-describing and `fromBytes` (or a native `from_file`
        // after writing them to disk) reads them back.
        self.inner
            .to_bytes()
            .await
            .map_err(|e| core_err_ctx("Vortex serialization error", e))
    }

    /// Takes the format uncoerced, a `TypeError` for a value that is no
    /// string.
    #[wasm_bindgen(js_name = toRdf)]
    pub async fn to_rdf(&self, format_name: JsValue) -> Result<String, JsValue> {
        let format_name = string_arg(&format_name, "a format name")?;
        let format = format_from_name(&format_name).map_err(core_err)?;
        let mut buffer = Vec::new();
        export_rdf(self.inner.clone(), &mut buffer, format)
            .await
            .map_err(|e| core_err_ctx("RDF serialization error", e))?;
        String::from_utf8(buffer).map_err(|e| js_err(format!("UTF-8 error: {e}")))
    }

    pub fn size(&self) -> Result<usize, JsValue> {
        resolve_now(self.inner.size())
    }

    pub fn has(&self, quad_js: JsValue) -> Result<bool, JsValue> {
        let quad = quad_arg(&quad_js)?;
        resolve_now(self.inner.contains(&quad))
    }

    /// The probe is parsed now; the match is read by the pulls of a
    /// [`QuadChunks`] handle, which lazy-rdf.js's `makeLazyQuadStream` serves
    /// as the RDF/JS stream.
    #[wasm_bindgen(js_name = match)]
    pub fn match_pattern(
        &self,
        subject: JsValue,
        predicate: JsValue,
        object: JsValue,
        graph: JsValue,
        options: Option<Object>,
    ) -> Result<JsValue, JsValue> {
        // Parsed now, so that an invalid probe throws from this call; a read
        // that fails later is the stream's 'error' event.
        let probe = read_probe(
            pattern_probe(subject, predicate, object, graph)?,
            options.as_deref(),
        )?;
        // The store's rows and its `LazyDict`, which the stream holds: a
        // later `free()` leaves them to it.
        let chunks = QuadChunks::new(self.inner.clone(), probe, self.lazy_dict());
        Ok(make_lazy_quad_stream(chunks))
    }

    /// Core's [`probe_rows`](CoreStore::probe_rows) as one payload
    /// ([`rows_payload`]), made lazy quads by lazy-rdf.js's
    /// `buildLazyQuads`; [`match`](Self::match_pattern) streams the same
    /// quads in the same order, a chunk at a time.
    #[wasm_bindgen(js_name = getQuads)]
    pub fn get_quads(
        &self,
        subject: JsValue,
        predicate: JsValue,
        object: JsValue,
        graph: JsValue,
        options: Option<Object>,
    ) -> Result<js_sys::Array, JsValue> {
        let probe = read_probe(
            pattern_probe(subject, predicate, object, graph)?,
            options.as_deref(),
        )?;
        let rows = resolve_now(self.inner.probe_rows(&probe))?;
        let payload = rows_payload(rows, self.lazy_dict().as_ref())?;
        Ok(build_lazy_quads(&payload))
    }

    #[wasm_bindgen(js_name = countQuads)]
    pub fn count_quads(
        &self,
        subject: JsValue,
        predicate: JsValue,
        object: JsValue,
        graph: JsValue,
        options: Option<Object>,
    ) -> Result<usize, JsValue> {
        let probe = read_probe(
            pattern_probe(subject, predicate, object, graph)?,
            options.as_deref(),
        )?;
        resolve_now(self.inner.count_probe(&probe))
    }

    /// Core's `count_many` counts through an ordered window, which polls the
    /// counts in input order and stops at the first error; each completes on
    /// its first poll here (see `resolve_now`), so the probes run one after
    /// another and none after a failing one runs.
    #[wasm_bindgen(js_name = countQuadsMany)]
    pub fn count_quads_many(&self, probes: JsValue) -> Result<js_sys::Array, JsValue> {
        let counts = resolve_now(self.inner.count_many(&parse_probes(&probes)?))?;
        Ok(counts
            .into_iter()
            .map(|count| JsValue::from_f64(count as f64))
            .collect())
    }

    #[wasm_bindgen(js_name = matchCodes)]
    pub fn match_codes(
        &self,
        subject: JsValue,
        predicate: JsValue,
        object: JsValue,
        graph: JsValue,
        options: Option<Object>,
    ) -> Result<JsValue, JsValue> {
        let probe = read_probe(
            pattern_probe(subject, predicate, object, graph)?,
            options.as_deref(),
        )?;
        // Same gate as `lazy_dict`: without a dictionary snapshot the codes
        // would not resolve via `termDict`.
        if self.dict_snapshot().is_none() {
            return Ok(JsValue::NULL);
        }
        probe_codes(&self.inner, &probe)
    }

    #[wasm_bindgen(js_name = matchCodeChunks)]
    pub fn match_code_chunks(
        &self,
        subject: JsValue,
        predicate: JsValue,
        object: JsValue,
        graph: JsValue,
        options: Option<Object>,
    ) -> Result<JsValue, JsValue> {
        let (probe, shape) = chunk_probe(
            pattern_probe(subject, predicate, object, graph)?,
            options.as_deref(),
        )?;
        shape.signal.refuse_if_aborted()?;
        if self.dict_snapshot().is_none() {
            return Ok(JsValue::NULL);
        }
        let stream = resolve_now(self.inner.probe_code_chunks(
            &probe,
            &shape.columns,
            shape.batch_rows,
        ))?;
        let chunks = CodeChunks::new(stream, shape.columns);
        Ok(handle_iterable(chunks, &shape.signal.value))
    }

    #[wasm_bindgen(js_name = matchCodesMany)]
    pub fn match_codes_many(
        &self,
        probes: JsValue,
        options: Option<Object>,
    ) -> Result<JsValue, JsValue> {
        let probes = parse_probes(&probes)?;
        let signal = batch_signal(options.as_deref())?;
        signal.refuse_if_aborted()?;
        let store = self.dict_snapshot().map(|_| self.inner.clone());
        let answers = ProbeAnswers::new(store, probes);
        Ok(handle_iterable(answers, &signal.value))
    }

    /// Core refuses a store whose rows have no codes, so `null` says only
    /// that no row is there.
    #[wasm_bindgen(js_name = matchCodeBounds)]
    pub fn match_code_bounds(
        &self,
        column: JsValue,
        subject: JsValue,
        predicate: JsValue,
        object: JsValue,
        graph: JsValue,
        options: Option<Object>,
    ) -> Result<JsValue, JsValue> {
        let column = quad_column(&column)?;
        let probe = read_probe(
            pattern_probe(subject, predicate, object, graph)?,
            options.as_deref(),
        )?;
        bounds_object(resolve_now(self.inner.probe_code_bounds(&probe, column))?)
    }

    /// Refused by core as [`match_code_bounds`](Self::match_code_bounds) is.
    #[wasm_bindgen(js_name = matchValueCounts)]
    pub fn match_value_counts(
        &self,
        column: JsValue,
        subject: JsValue,
        predicate: JsValue,
        object: JsValue,
        graph: JsValue,
        options: Option<Object>,
    ) -> Result<JsValue, JsValue> {
        let column = quad_column(&column)?;
        let probe = read_probe(
            pattern_probe(subject, predicate, object, graph)?,
            options.as_deref(),
        )?;
        let (codes, counts) = resolve_now(self.inner.probe_value_counts(&probe, column))?;
        value_counts_object(&codes, &counts)
    }

    /// A [`TermDict`] over `dict_snapshot`, the gate of every code read.
    #[wasm_bindgen(js_name = termDict)]
    pub fn term_dict(&self) -> Option<TermDict> {
        let snapshot = self.dict_snapshot()?;
        Some(TermDict { snapshot })
    }
}
