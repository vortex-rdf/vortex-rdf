//! The binding's logic without JNI: a read-only Vortex-RDF store, read by core's [`Probe`]s (patterns whose
//! positions are free, terms or term codes, with keeps and a window), and its term dictionary.
//!
//! A probe read races a cancel token, or none ([`pull`]): it answers [`Pulled::Cancelled`] once the token is
//! cancelled at one of its awaits, and a stream it opens races the token at each pull of a chunk.
//!
//! As in the Python bindings the default graph is spelled `""`, which is also how a pattern selects it. A term
//! code is the store's own, starting at 0.

use vortex_rdf_core::blocking::{Batch, Pulled, Token, pull};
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
    pub fn count(&self, probe: Probe, token: Option<&Token>) -> Pulled<Result<u64>> {
        let store = self.store.clone();
        pull(&RUNTIME, token, async move {
            Ok(store.count_probe(&probe).await? as u64)
        })
    }

    /// Each probe's [`count`](Self::count), in their order: each probe counted as a task of its own, so the probes
    /// spread over the runtime's workers and a file-backed store overlaps their reads, at most `lookahead` (at least
    /// one) of them running at a time ([`Batch`]). The first probe in their order that fails answers its error, and the
    /// probes after it are dropped; a cancel drops every probe in flight.
    pub fn count_many(
        &self,
        probes: Vec<Probe>,
        lookahead: usize,
        token: Option<&Token>,
    ) -> Pulled<Result<Vec<u64>>> {
        Batch::spawn(
            &RUNTIME,
            &self.store,
            probes,
            lookahead,
            |store, probe| async move { Ok(store.count_probe(&probe).await? as u64) },
        )
        .collect(&RUNTIME, token)
    }

    /// The rows a probe keeps as a stream, in the match's order (a `secondary-by-copy` index's for a pattern it
    /// serves, else base row order), read in chunks of at most `batch_rows` rows and sent as packed payloads under
    /// `limits` ([`TermStream`]): a Dictionary store's codes spelled through its dictionary, any other store's
    /// terms. The probe is matched now, racing `token`; the rows are read as the stream is pulled, each pull racing
    /// it again.
    pub fn term_stream(
        &self,
        probe: Probe,
        batch_rows: usize,
        limits: Limits,
        token: Option<&Token>,
    ) -> Pulled<Result<TermStream>> {
        let store = self.store.clone();
        pull(&RUNTIME, token, async move {
            store
                .probe_row_chunks(&probe, &QuadColumn::ALL, batch_rows)
                .await
        })
        .map(|chunks| {
            let dict = self.dict.clone();
            Ok(TermStream::pulling(chunks?, dict, limits, token.cloned()))
        })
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
    /// position no quad holds it at). Needs a Dictionary store. The probe is matched now and the stream pulled as
    /// [`term_stream`](Self::term_stream)'s, racing `token`.
    pub fn code_stream(
        &self,
        probe: Probe,
        batch_rows: usize,
        token: Option<&Token>,
    ) -> Pulled<Result<CodeStream>> {
        let store = self.store.clone();
        pull(&RUNTIME, token, async move {
            store
                .probe_code_chunks(&probe, &QuadColumn::ALL, batch_rows)
                .await
        })
        .map(|chunks| Ok(CodeStream::pulling(chunks?, token.cloned())))
    }

    /// The rows a probe keeps, at most `out.len()` of them, one row of `out` each: the `(s, p, o, g)` codes,
    /// eight native-endian bytes apiece, read racing `token`. Returns the rows written. Needs a Dictionary store.
    pub fn match_codes(
        &self,
        probe: Probe,
        out: &mut [[u8; ROW_BYTES]],
        token: Option<&Token>,
    ) -> Pulled<Result<usize>> {
        let limit = probe.limit.map_or(out.len(), |limit| limit.min(out.len()));
        let offset = probe.offset;
        let probe = probe.window(offset, Some(limit));
        let store = self.store.clone();
        pull(
            &RUNTIME,
            token,
            async move { store.probe_codes(&probe).await },
        )
        .map(|columns| Ok(write_rows(&columns?, 0, out)))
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
