//! The binding's logic without JNI: a read-only Vortex-RDF store, read by core's [`Probe`]s (patterns whose
//! positions are free, terms or term codes, with keeps and a window), and its term dictionary.
//!
//! As in the Python bindings the default graph is spelled `""`, which is also how a pattern selects it. A term
//! code is the store's own, starting at 0.

use vortex_rdf_core::{
    DictReader, KindRanges, Probe, QuadColumn, Result, VortexRdfError, VortexRdfStore,
};

use crate::RUNTIME;
use crate::payload::{Limits, Payload, ROW_BYTES, encode_lookup, write_rows};
use crate::streams::{CodeStream, TermStream};

pub struct Store {
    store: VortexRdfStore,
    dict: Option<DictReader>,
    size: u64,
}

impl Store {
    /// Opens a `.vortex` file: memory-mapped and read in place, or with `in_memory` loaded whole.
    pub fn open(path: &str, in_memory: bool) -> Result<Store> {
        let store = RUNTIME.block_on(async {
            if in_memory {
                VortexRdfStore::from_file_in_memory(path).await
            } else {
                VortexRdfStore::from_file(path).await
            }
        })?;
        let size = RUNTIME.block_on(store.size())? as u64;
        let dict = store.dict_reader();
        Ok(Store { store, dict, size })
    }

    /// The number of quads.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// The column layout: `"default"`, `"typed-object"` or `"dictionary"`.
    pub fn layout(&self) -> String {
        self.store.layout().to_string()
    }

    /// The secondary indexes the file carries, by name (`"secondary-by-copy"`, `"secondary-by-reference"`).
    pub fn indexes(&self) -> Vec<String> {
        self.store
            .indexes()
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    // ---- probes ----

    /// A probe's count: the rows it keeps of its match, within its window, counted without reading terms.
    pub fn count(&self, probe: &Probe) -> Result<u64> {
        Ok(RUNTIME.block_on(self.store.count_probe(probe))? as u64)
    }

    /// Each probe's [`count`](Self::count), in their order; a file-backed store overlaps the probes' reads.
    pub fn count_many(&self, probes: &[Probe]) -> Result<Vec<u64>> {
        let counts = RUNTIME.block_on(self.store.count_many(probes))?;
        Ok(counts.into_iter().map(|count| count as u64).collect())
    }

    /// The rows a probe keeps as a stream, in the match's order (a `secondary-by-copy` index's for a pattern it
    /// serves, else base row order), read in chunks of at most `batch_rows` rows and sent as packed payloads under
    /// `limits` ([`TermStream`]): a Dictionary store's codes spelled through its dictionary, any other store's
    /// terms. The probe is matched now; the rows are read as the stream is pulled.
    pub fn term_stream(
        &self,
        probe: &Probe,
        batch_rows: usize,
        limits: Limits,
    ) -> Result<TermStream> {
        let chunks = RUNTIME.block_on(self.store.probe_row_chunks(
            probe,
            &QuadColumn::ALL,
            batch_rows,
        ))?;
        Ok(TermStream::pulling(chunks, self.dict.clone(), limits))
    }

    /// The rows of [`term_stream`](Self::term_stream), in its order, read whole now (core's `probe_rows`) and sent
    /// as packed payloads under `limits`, beside how many there are: one read, which a short match takes faster than
    /// the chunked one.
    pub fn quads(&self, probe: &Probe, limits: Limits) -> Result<(TermStream, usize)> {
        let rows = RUNTIME.block_on(self.store.probe_rows(probe))?;
        let len = rows.len();
        Ok((TermStream::whole(rows, self.dict.clone(), limits), len))
    }

    /// The rows a probe keeps as a stream of their codes, the rows of [`match_codes`](Self::match_codes) in its
    /// order, read in chunks of at most `batch_rows` rows ([`CodeStream`], from core's `probe_code_chunks`): a
    /// located run's rows are read once, a block at a time, where each `match_codes` window checks a run with other
    /// bound slots again from its start. Empty for a pattern no quad holds (a code past the dictionary, or one in a
    /// position no quad holds it at). Needs a Dictionary store.
    pub fn code_stream(&self, probe: &Probe, batch_rows: usize) -> Result<CodeStream> {
        let chunks = RUNTIME.block_on(self.store.probe_code_chunks(
            probe,
            &QuadColumn::ALL,
            batch_rows,
        ))?;
        Ok(CodeStream::pulling(chunks))
    }

    /// The rows a probe keeps, at most `out.len()` of them, one row of `out` each: the `(s, p, o, g)` codes,
    /// eight native-endian bytes apiece. Returns the rows written. Needs a Dictionary store.
    pub fn match_codes(&self, probe: Probe, out: &mut [[u8; ROW_BYTES]]) -> Result<usize> {
        let limit = probe.limit.map_or(out.len(), |limit| limit.min(out.len()));
        let offset = probe.offset;
        let probe = probe.window(offset, Some(limit));
        let columns = RUNTIME.block_on(self.store.probe_codes(&probe))?;
        Ok(write_rows(&columns, 0, out))
    }

    // ---- term codes, Dictionary layout ----

    fn dict(&self) -> Result<&DictReader> {
        self.dict.as_ref().ok_or_else(|| {
            VortexRdfError::InvalidOperation(format!(
                "a {} store has no term dictionary",
                self.layout()
            ))
        })
    }

    /// Whether the store has a term dictionary (Dictionary layout).
    pub fn has_dictionary(&self) -> bool {
        self.dict.is_some()
    }

    /// The number of terms in the dictionary.
    pub fn term_count(&self) -> Result<u64> {
        Ok(self.dict()?.len() as u64)
    }

    /// The code ranges of the term kinds.
    pub fn ranges(&self) -> Result<KindRanges> {
        RUNTIME.block_on(self.dict()?.kind_ranges())
    }

    /// The code of a term, or `None` when the dictionary lacks it. The spelling is tolerated as in the Python
    /// bindings (an IRI with or without angle brackets, the default graph as `""`).
    pub fn encode(&self, term: &str) -> Result<Option<u64>> {
        RUNTIME.block_on(self.dict()?.encode(term))
    }

    /// The N-Triples spelling of a code, or `None` for a code outside the dictionary.
    pub fn decode(&self, code: u64) -> Result<Option<String>> {
        RUNTIME.block_on(self.dict()?.decode(code))
    }

    /// [`decode`](Self::decode) of each code, in order, for codes in any order and with repeats.
    pub fn decode_many(&self, codes: &[u64]) -> Result<Vec<Option<String>>> {
        RUNTIME.block_on(self.dict()?.decode_many(codes))
    }

    /// The terms of `codes` from the first, as one packed chunk under `limits`, and how many codes it holds
    /// (at least one, unless `codes` is empty). A code outside the dictionary holds no term.
    pub fn decode_payload(&self, codes: &[u64], limits: Limits) -> Result<(Payload, usize)> {
        RUNTIME.block_on(encode_lookup(self.dict()?, codes, limits))
    }
}
