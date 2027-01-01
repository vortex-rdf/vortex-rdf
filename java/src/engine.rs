//! The binding's logic without JNI: a read-only Vortex-RDF store, read by core's [`Probe`]s (patterns whose
//! positions are free, terms or term codes, with keeps and a window), and its term dictionary.
//!
//! A call waits on the calling thread until what it reads is done ([`block_on`]).
//!
//! As in the Python bindings the default graph is spelled `""`, which is also how a pattern selects it. A term
//! code is the store's own, starting at 0.

use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;

use vortex_buffer::Buffer;
use vortex_rdf_core::blocking::{Batch, block_on};
use vortex_rdf_core::{
    CodeValues, DictReader, DictSnapshot, FilterRanges, KindRanges, Probe, QuadColumn, Result,
    TermCode, TermPredicate, TypeSectionMap, ValueColumn, VortexRdfError, VortexRdfStore,
};

use crate::payload::{Limits, Payload, ROW_BYTES, encode_lookup, write_rows};
use crate::streams::{CodeStream, TermStream};

pub struct Store {
    /// Shared with the tasks a batch spawns ([`Batch`]), each of which owns what it reads.
    store: Arc<VortexRdfStore>,
    dict: Option<DictReader>,
    /// The dictionary of a store loaded into memory, taken at open. A lookup in it waits on nothing, so it answers on
    /// the caller's thread instead of blocking on the runtime. Taken once, since a store never changes, so that
    /// concurrent lookups share no reference count. `None` for a dictionary left in its file, whose lookups may read
    /// the file and so block on the runtime, and for a store without a dictionary.
    resident: Option<DictSnapshot>,
    size: u64,
}

impl Store {
    /// Opens a `.vortex` file: memory-mapped and read in place, or with `in_memory` loaded whole.
    pub fn open(path: &str, in_memory: bool) -> Result<Store> {
        let store = block_on(pin!(async {
            if in_memory {
                VortexRdfStore::from_file_in_memory(path).await
            } else {
                VortexRdfStore::from_file(path).await
            }
        }))?;
        Store::new(store)
    }

    /// `store` as the bindings read it, what they ask of it once taken now.
    pub(crate) fn new(store: VortexRdfStore) -> Result<Store> {
        let size = block_on(pin!(store.size()))? as u64;
        let dict = store.dict_reader();
        let resident = dict.as_ref().and_then(DictReader::snapshot);
        Ok(Store {
            store: Arc::new(store),
            dict,
            resident,
            size,
        })
    }

    /// The number of quads.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// The column layout: `"default"`, `"typed-object"` or `"dictionary"`.
    pub fn layout(&self) -> String {
        self.store.layout().to_string()
    }

    /// The secondary indexes the store carries, by name (`"secondary-by-copy"`, `"secondary-by-reference"`).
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
        Ok(block_on(pin!(self.store.count_probe(probe)))? as u64)
    }

    /// Each probe's [`count`](Self::count), in their order: each probe counted as a task of its own, so the probes
    /// spread over the runtime's workers and a file-backed store overlaps their reads, at most `lookahead` (at least
    /// one) of them running at a time ([`Batch::collect`]). The first probe in their order that fails answers its
    /// error, and the probes after it are dropped.
    pub fn count_many(&self, probes: Vec<Probe>, lookahead: usize) -> Result<Vec<u64>> {
        Batch::collect(&self.store, probes, lookahead, |store, probe| async move {
            Ok(store.count_probe(&probe).await? as u64)
        })
    }

    /// A probe's view statistics, core's [`VortexRdfStore::probe_statistics`]: those of the view Rust's
    /// `match_pattern`, `keep_many` and `window` chain for the probe, so a keep only a pass over the rows answers waits
    /// and the rows before it bound the count. A view binding a predicate of a Dictionary store written since its file
    /// counts each predicate holds the distinct-count hints of its subjects and objects.
    pub fn view_statistics(&self, probe: &Probe) -> Result<vortex_rdf_core::ViewStatistics> {
        block_on(pin!(self.store.probe_statistics(probe)))
    }

    /// The least and the greatest code of `column` over a probe's rows, `None` where it keeps none: core's
    /// [`VortexRdfStore::probe_code_bounds`]. Needs a Dictionary store.
    pub fn code_bounds(
        &self,
        probe: &Probe,
        column: QuadColumn,
    ) -> Result<Option<(TermCode, TermCode)>> {
        block_on(pin!(self.store.probe_code_bounds(probe, column)))
    }

    /// The distinct codes of `column` over a probe's rows, ascending, beside the number of rows holding each: core's
    /// [`VortexRdfStore::probe_value_counts`]. Needs a Dictionary store.
    pub fn value_counts(
        &self,
        probe: &Probe,
        column: QuadColumn,
    ) -> Result<(Buffer<TermCode>, Buffer<u64>)> {
        block_on(pin!(self.store.probe_value_counts(probe, column)))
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
        let chunks = pin!(
            self.store
                .probe_row_chunks(probe, &QuadColumn::ALL, batch_rows)
        );
        Ok(TermStream::pulling(block_on(chunks)?, limits))
    }

    /// Read all rows in [`term_stream`](Self::term_stream) order. Return
    /// the packed payloads and the total row count.
    pub fn quads(&self, probe: &Probe, limits: Limits) -> Result<(TermStream, usize)> {
        let rows = block_on(pin!(self.store.probe_rows(probe)))?;
        let len = rows.len();
        Ok((TermStream::whole(rows, limits), len))
    }

    /// The rows a probe keeps as a stream of their codes, the rows of [`match_codes`](Self::match_codes) in its
    /// order, read in chunks of at most `batch_rows` rows ([`CodeStream`], from core's `probe_code_chunks`): a
    /// located run's rows are read once, a block at a time, where each `match_codes` window checks a run with other
    /// bound slots again from its start. Empty for a pattern no quad holds (a code past the dictionary, or one in a
    /// position no quad holds it at). Needs a Dictionary store. The probe is matched now and the stream pulled as
    /// [`term_stream`](Self::term_stream)'s.
    pub fn code_stream(&self, probe: &Probe, batch_rows: usize) -> Result<CodeStream> {
        let chunks = pin!(
            self.store
                .probe_code_chunks(probe, &QuadColumn::ALL, batch_rows)
        );
        Ok(CodeStream::pulling(block_on(chunks)?))
    }

    /// The rows a probe keeps, at most `out.len()` of them, one row of `out` each: the `(s, p, o, g)` codes,
    /// eight native-endian bytes apiece. Returns the rows written. Needs a Dictionary store.
    pub fn match_codes(&self, probe: Probe, out: &mut [[u8; ROW_BYTES]]) -> Result<usize> {
        let limit = probe.limit.map_or(out.len(), |limit| limit.min(out.len()));
        let offset = probe.offset;
        let probe = probe.window(offset, Some(limit));
        let columns = block_on(pin!(self.store.probe_codes(&probe)))?;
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
        match &self.resident {
            Some(dict) => Ok(dict.kind_ranges()),
            None => block_on(pin!(self.dict()?.kind_ranges())),
        }
    }

    /// The code of a term, or `None` when the dictionary lacks it. The spelling is tolerated as in the Python
    /// bindings (an IRI with or without angle brackets, the default graph as `""`).
    pub fn encode(&self, term: &str) -> Result<Option<u64>> {
        match &self.resident {
            Some(dict) => dict.encode(term),
            None => block_on(pin!(self.dict()?.encode(term))),
        }
    }

    /// What `read` makes of a code's N-Triples spelling, lent to it where it was decompressed; `None` for a code
    /// outside the dictionary.
    pub fn decode_with<T>(&self, code: u64, mut read: impl FnMut(&str) -> T) -> Result<Option<T>> {
        let mut term = None;
        let visit = |_, spelling: Option<&str>| term = spelling.map(&mut read);
        match &self.resident {
            Some(dict) => dict.decode_many_with(&[code], visit),
            None => block_on(pin!(self.dict()?.decode_many_with(&[code], visit)))?,
        }
        Ok(term)
    }

    /// The N-Triples spelling of each code, in order, for codes in any order and with repeats; `None` for a code
    /// outside the dictionary.
    pub fn decode_many(&self, codes: &[u64]) -> Result<Vec<Option<String>>> {
        match &self.resident {
            Some(dict) => Ok(dict.decode_many(codes)),
            None => block_on(pin!(self.dict()?.decode_many(codes))),
        }
    }

    /// `predicate` over the candidate `codes`, which must be sorted, unique and inside the dictionary
    /// ([`DictSnapshot::filter_codes`]): the codes it passes and those it leaves undecided, each ascending; a
    /// candidate in neither fails it.
    pub fn filter_codes(
        &self,
        predicate: &TermPredicate,
        codes: &[u64],
    ) -> Result<(Buffer<u64>, Buffer<u64>)> {
        match &self.resident {
            Some(dict) => dict.filter_codes(predicate, codes),
            None => block_on(pin!(self.dict()?.filter_codes(predicate, codes))),
        }
    }

    /// The type sections of the dictionary, in code order, and the lookups over them, held in memory under either
    /// residency.
    pub fn sections(&self) -> Result<&TypeSectionMap> {
        Ok(self.dict()?.sections())
    }

    /// `predicate` over every code of the dictionary ([`DictSnapshot::filter_ranges`]): the code ranges it passes and
    /// those it leaves undecided, each ascending; a code in neither fails it.
    pub fn filter_ranges(&self, predicate: &TermPredicate) -> Result<FilterRanges> {
        match &self.resident {
            Some(dict) => dict.filter_ranges(predicate),
            None => block_on(pin!(self.dict()?.filter_ranges(predicate))),
        }
    }

    /// The values `column` holds for `codes`, a row a code in their order, in any order and with repeats
    /// ([`DictSnapshot::values_of_codes`]): null where the code has no value in the column.
    pub fn values_of_codes(&self, column: ValueColumn, codes: &[u64]) -> Result<CodeValues> {
        match &self.resident {
            Some(dict) => dict.values_of_codes(column, codes),
            None => block_on(pin!(self.dict()?.values_of_codes(column, codes))),
        }
    }

    /// [`values_of_codes`](Self::values_of_codes) over every code of a range, ascending.
    pub fn values_of_range(&self, column: ValueColumn, codes: Range<u64>) -> Result<CodeValues> {
        match &self.resident {
            Some(dict) => dict.values_of_range(column, codes),
            None => block_on(pin!(self.dict()?.values_of_range(column, codes))),
        }
    }

    /// The terms of `codes` from the first, as one packed chunk under `limits`, and how many codes it holds
    /// (at least one, unless `codes` is empty). A code outside the dictionary holds no term.
    pub fn decode_payload(&self, codes: &[u64], limits: Limits) -> Result<(Payload, usize)> {
        block_on(pin!(encode_lookup(self.dict()?, codes, limits)))
    }
}

/// A view's row-count and distinct-count hints as they cross JNI, ten longs that `ViewStatistics.java` reads back:
/// the rows' exact count (`-1` when only a bound is known) and bound, then the `(s, p, o, g)` distinct-count hints
/// the same way, `-1` twice for a position with none. A count past `long` is `Long.MAX_VALUE`.
pub fn statistics_longs(
    rows: vortex_rdf_core::RowCountHint,
    distinct_counts: [Option<vortex_rdf_core::DistinctCountHint>; 4],
) -> [i64; 10] {
    let long = |count: usize| i64::try_from(count).unwrap_or(i64::MAX);
    let pair =
        |exact: Option<usize>, upper_bound: usize| [exact.map_or(-1, long), long(upper_bound)];
    let mut longs = [-1; 10];
    let (pairs, []) = longs.as_chunks_mut::<2>() else {
        unreachable!("ten longs are five pairs")
    };
    pairs[0] = pair(rows.exact, rows.upper_bound);
    for (slot, hint) in pairs[1..].iter_mut().zip(distinct_counts) {
        if let Some(hint) = hint {
            *slot = pair(hint.exact, hint.upper_bound);
        }
    }
    longs
}
