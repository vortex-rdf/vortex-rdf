//! A term dictionary read in place from its file's `dictionary` child, the
//! file-backed arm of [`DictAccess`](super::handles::DictAccess). The handle
//! holds the term column's flat leaves (one per FSST window), each window's
//! first and last term, from the bounds the store holds beside the child or
//! else from the leaves, and the type section map of the child's
//! descriptor. A call reads only the windows its terms are in: over a mapped
//! file, a window is its segment sliced out of the map with the FSST array
//! rebuilt over it, and only the terms asked for are decompressed. Rebuilt
//! windows, with the search samples their lookups make, are kept in a
//! byte-bounded, least-recently-used cache
//! ([`WINDOW_CACHE_BYTES`](cache::WINDOW_CACHE_BYTES) per open file). The
//! value columns stay in the file too, and are read a leaf at a time
//! ([`values`]): where a predicate's verdicts need a section's values, and
//! where a needle with a value is searched by it. A child no window search
//! can address is lifted resident instead
//! ([`store::persist::open`](crate::store::persist::open)).
//!
//! [`open`] reads the child's shape and window bounds when the handle opens,
//! [`cache`] keeps the rebuilt windows, [`held`] holds the windows a chunk
//! decode reads in place, [`values`] reads the value columns, and this
//! module holds the handle and its lookups.

mod cache;
mod held;
mod open;
mod values;

#[cfg(test)]
pub(super) use self::cache::WINDOW_ENTRY_OVERHEAD;
pub(super) use self::held::{HeldCursor, HeldWindows};

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::{StreamExt as _, TryStreamExt as _};
use vortex_array::VortexSessionExecute;
use vortex_buffer::Buffer;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::segments::SegmentSource;
use vortex_rdf_encoded_search::fetch_flat;

use crate::error::{Result, VortexRdfError};
use crate::io::read::available_parallelism;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::schema::TermCode;

use self::cache::WindowCache;
use self::values::ValueLeaves;
use super::order::TypeSectionMap;
use super::predicates::{KindRanges, TermPredicate};
use super::storage::{ChunkStarts, TermChunk};
use super::term_dict::{
    CodeSpace, Needle, PrefixRange, TermDictionary, TextPrefix, check_candidates, check_code,
    closed_iri_range, decide_iris, iri_prefix_to_decide, split_verdicts, tolerant_fallback,
    underscore_range,
};
use super::verdicts::decide;
use super::window_search::{
    Bounded, WindowBounds, find_many_inside, group_by_window, search_bounds, search_inside,
};

/// One flat leaf of the term column (one FSST window as written): the rank of
/// its first term, its row count (never 0), and its first and last terms.
struct Window {
    layout: FlatLayout,
    start: usize,
    rows: usize,
    first: Box<[u8]>,
    last: Box<[u8]>,
}

/// What a [`FileBackedDict`] holds: the child's leaves and window bounds, and
/// the cache of rebuilt windows.
struct Windows {
    /// The identity of this dictionary (see
    /// [`DictReader::dictionary_id`](crate::DictReader::dictionary_id)): one
    /// per open, shared by every clone of the handle.
    id: u64,
    /// The child's layout reader, for the transient whole-column lift.
    reader: vortex_layout::LayoutReaderRef,
    windows: Vec<Window>,
    /// Where each window starts, by which a rank finds its window.
    starts: ChunkStarts,
    code_space: CodeSpace,
    /// Where the leaves' segments are read from: over a mapped file, the map.
    source: Arc<dyn SegmentSource>,
    /// The sections of the terms, by code: the child's descriptor's type
    /// section map.
    sections: TypeSectionMap,
    /// The kind ranges, read off the sections.
    kinds: KindRanges,
    /// Whether every IRI is spelled `<`, its text, `>`: the child's
    /// descriptor's `bracketed_iris` provenance, as `TermDictionary`'s.
    bracketed_iris: bool,
    /// The rebuilt windows. The lock is held for a lookup or an insert, never
    /// across an `.await`.
    cache: Mutex<WindowCache>,
    /// The value columns' leaves, and the ones kept decoded.
    values: ValueLeaves,
    /// Whether a leaf's segment read has had to wait: never over a mapped
    /// file or a buffer, whose reads complete when first polled. Once set, a
    /// chunk decode no longer reads windows in place
    /// ([`FileBackedDict::hold_windows`]).
    reads_wait: AtomicBool,
    /// Test hook: windows rebuilt from their segments since open.
    #[cfg(test)]
    rebuilt: std::sync::atomic::AtomicUsize,
    /// Test hook: windows asked for since open, hits and misses alike.
    #[cfg(test)]
    requested: std::sync::atomic::AtomicUsize,
    /// Test hook: whole-dictionary lifts since open.
    #[cfg(test)]
    lifted: std::sync::atomic::AtomicUsize,
}

impl WindowBounds for Windows {
    fn window_count(&self) -> usize {
        self.windows.len()
    }

    fn bounds(&self, w: usize) -> (&[u8], &[u8]) {
        let window = &self.windows[w];
        (&window.first, &window.last)
    }

    fn extent(&self, w: usize) -> (usize, usize) {
        let window = &self.windows[w];
        (window.start, window.rows)
    }

    fn window_of(&self, rank: usize) -> usize {
        self.starts.chunk_of(rank).0
    }
}

impl Windows {
    /// The cache's guard. Every entry is complete when it is inserted, so a
    /// lock poisoned by a panic elsewhere guards a consistent cache and is
    /// taken over.
    fn cache(&self) -> MutexGuard<'_, WindowCache> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Window `w`'s chunk if the cache holds it, the request counted.
    fn cached(&self, w: usize) -> Option<Arc<TermChunk>> {
        #[cfg(test)]
        self.requested
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.cache().get(w)
    }

    /// Window `w`'s chunk: the cached one, else [`rebuilt`](Self::rebuilt).
    async fn window_chunk(&self, w: usize) -> Result<Arc<TermChunk>> {
        match self.cached(w) {
            Some(chunk) => Ok(chunk),
            None => self.rebuilt(w).await,
        }
    }

    /// Window `w`'s leaf rebuilt over its segment, adopted
    /// ([`TermChunk::from_wire`]) and cached. The rebuild runs with the lock
    /// released, so two tasks missing one window both rebuild it and the
    /// cache keeps the first insert.
    async fn rebuilt(&self, w: usize) -> Result<Arc<TermChunk>> {
        let leaf = fetch_flat(&self.windows[w].layout, &self.source, &VORTEX_SESSION).await?;
        #[cfg(test)]
        self.rebuilt
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let chunk = TermChunk::from_wire(leaf, &mut VORTEX_SESSION.create_execution_ctx())?;
        Ok(self.cache().insert(w, Arc::new(chunk)))
    }

    /// [`window_chunk`](Self::window_chunk) when it needs no waiting: `None`
    /// when the leaf's segment read does not complete on its first poll,
    /// which sets [`reads_wait`](Self::reads_wait) and drops the read
    /// unfinished. Once reads wait, only a cached window is answered.
    fn window_chunk_now(&self, w: usize) -> Option<Result<Arc<TermChunk>>> {
        use futures::FutureExt as _;
        if self.reads_wait.load(std::sync::atomic::Ordering::Relaxed) {
            return self.cached(w).map(Ok);
        }
        let chunk = self.window_chunk(w).now_or_never();
        if chunk.is_none() {
            self.reads_wait
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        chunk
    }
}

/// A term dictionary left in its layout child: term → code probes and code →
/// term decodes read the windows they need from the (mapped) file, through a
/// bounded cache of rebuilt windows. Terms are read as UTF-8 unchecked, so
/// the child must be a Utf8 column of a file this crate wrote or the caller
/// trusts. Cloning is an `Arc` bump.
#[derive(Clone)]
pub(crate) struct FileBackedDict(Arc<Windows>);

impl FileBackedDict {
    pub(crate) fn id(&self) -> u64 {
        self.0.id
    }

    pub(crate) fn len(&self) -> usize {
        self.0.code_space.len()
    }

    /// Whether every IRI is spelled `<`, its text, `>` (the child's
    /// descriptor says).
    pub(crate) fn bracketed_iris(&self) -> bool {
        self.0.bracketed_iris
    }

    /// The sections of the terms, by code.
    pub(crate) fn sections(&self) -> &TypeSectionMap {
        &self.0.sections
    }

    /// A search of `ranks`, a run of the terms that ascend against `cmp`, as
    /// a resident dictionary searches its chunks
    /// ([`window_search`](super::window_search)): the rank of the term the
    /// needle is (`Ok`), or of the first of the run not below it (`Err`).
    /// The windows' bounds answer what they can; else one window's terms
    /// are searched, read through the cache, its search samples first and
    /// then the run between two of them.
    async fn search(
        &self,
        ranks: Range<usize>,
        cmp: impl Fn(&[u8]) -> Ordering,
    ) -> Result<std::result::Result<usize, usize>> {
        let inner = &*self.0;
        Ok(match search_bounds(inner, ranks, &cmp) {
            Bounded::Answered(answer) => answer,
            Bounded::Inside { w, rows } => {
                let (start, _) = inner.extent(w);
                let chunk = inner.window_chunk(w).await?;
                search_inside(&mut chunk.cursor(), rows, &cmp)
                    .map(|row| start + row)
                    .map_err(|row| start + row)
            }
        })
    }

    /// The rows of window `w` a needle of `value` may be at among `rows`,
    /// the rows its bounds left ([`Bounded::Inside`]): those of the terms
    /// of that value, which the leaf of its section's value column gives
    /// with no term read ([`Windows::equal_values`]); no row, where the
    /// needle would stand, when no term has the value. Every row for a
    /// needle with no value.
    async fn rows_of_value(
        &self,
        w: usize,
        rows: Range<usize>,
        value: Option<super::order::TermValue>,
    ) -> Result<Range<usize>> {
        let Some(value) = value else {
            return Ok(rows);
        };
        let (start, _) = self.0.extent(w);
        let ranks = start + rows.start..start + rows.end;
        let equal = self.0.equal_values(ranks, value).await?;
        Ok(equal.start - start..equal.end - start)
    }

    /// The search of `needle` among the codes of its part of its section:
    /// its code (`Ok`), or that of the first term above it in the order
    /// (`Err`). The windows' bounds answer what they can; else a needle
    /// with a value is searched by it among one window's rows
    /// ([`rows_of_value`](Self::rows_of_value)), and that window's terms
    /// are read only among the terms of its value.
    async fn search_needle(
        &self,
        needle: &Needle<'_>,
    ) -> Result<std::result::Result<TermCode, TermCode>> {
        let inner = &*self.0;
        let code_space = inner.code_space;
        let ranks = code_space.ranks_of(needle.codes(&inner.sections));
        let cmp = |term: &[u8]| needle.cmp(term);
        let found = match search_bounds(inner, ranks, cmp) {
            Bounded::Answered(answer) => answer,
            Bounded::Inside { w, rows } => {
                let (start, _) = inner.extent(w);
                let rows = self.rows_of_value(w, rows, needle.key().value()).await?;
                if rows.is_empty() {
                    Err(start + rows.start)
                } else {
                    let chunk = inner.window_chunk(w).await?;
                    search_inside(&mut chunk.cursor(), rows, cmp)
                        .map(|row| start + row)
                        .map_err(|row| start + row)
                }
            }
        };
        Ok(found
            .map(|rank| code_space.code_at(rank))
            .map_err(|rank| code_space.code_at(rank)))
    }

    /// The code of `term` exactly as spelled: a search of the part of the
    /// section its type names, as `TermDictionary::encode_exact`. A
    /// window's first or last term, a term between two windows and a term
    /// of a section the dictionary lacks read no window.
    pub(crate) async fn encode_exact(&self, term: &str) -> Result<Option<TermCode>> {
        Ok(self.search_needle(&Needle::of(term)).await?.ok())
    }

    /// The code of the first term not below `needle` in the dictionary's
    /// order, the needle standing where its key puts it; one past the last
    /// code when every term is below it. Reads at most the one window the
    /// bound is inside.
    pub(crate) async fn lower_bound(&self, needle: &str) -> Result<TermCode> {
        let (Ok(code) | Err(code)) = self.search_needle(&Needle::of(needle)).await?;
        Ok(code)
    }

    /// Visit the terms of `codes`, which must ascend strictly inside the
    /// dictionary ([`check_candidates`], checked before any window is read),
    /// in order: `visit` gets each code's position in `codes` and its term,
    /// read unchecked as UTF-8 (see [`FileBackedDict`]). Each window holding
    /// any of them is read once, through one cursor that decompresses only
    /// the asked rows.
    async fn visit_terms(
        &self,
        codes: &[TermCode],
        mut visit: impl FnMut(usize, &str),
    ) -> Result<()> {
        // Each window's run is a partition point, so a list out of order
        // would put a code before its window's start (wrapping
        // `rank - window.start`) or make a run of nothing (a loop that never
        // advances).
        let inner = &*self.0;
        check_candidates(codes, inner.code_space)?;
        // Every candidate is inside the dictionary (checked above), so its
        // offset from the first code is a rank below the term count: exact
        // as a `usize`.
        let base = inner.code_space.base();
        let rank = |code: TermCode| (code - base) as usize;
        let mut at = 0;
        // One scratch, carried from window to window.
        let mut scratch = Vec::new();
        while at < codes.len() {
            let (w, _) = inner.starts.chunk_of(rank(codes[at]));
            let window = &inner.windows[w];
            let end = window.start + window.rows;
            let run = codes[at..].partition_point(|&code| rank(code) < end);
            if run == 0 {
                // Not reachable past the check above; were it, an error is
                // better than a loop that never advances.
                return Err(VortexRdfError::InvalidOperation(format!(
                    "code {} lies outside window {w}",
                    codes[at]
                )));
            }
            let chunk = inner.window_chunk(w).await?;
            let mut cursor = chunk.cursor_with(std::mem::take(&mut scratch));
            for (i, &code) in codes[at..at + run].iter().enumerate() {
                visit(at + i, cursor.str_at(rank(code) - window.start));
            }
            scratch = cursor.take_scratch();
            at += run;
        }
        Ok(())
    }

    /// The terms of `codes`, which must ascend strictly (else an
    /// `InvalidInput` error); a code past the dictionary is a
    /// `Deserialization` error. Reads only the windows that hold them.
    pub(crate) async fn decode_many(&self, codes: &[TermCode]) -> Result<Vec<Arc<str>>> {
        let Some(&max) = codes.last() else {
            return Ok(Vec::new());
        };
        check_code(max, self.0.code_space)?;
        let mut terms = Vec::with_capacity(codes.len());
        self.visit_terms(codes, |_, term| terms.push(Arc::from(term)))
            .await?;
        Ok(terms)
    }

    /// The terms of `codes`, in any order and with repeats, each handed to
    /// `visit(position, term)` once per position (`None` for an out-of-range
    /// code), borrowed: no string is built per term. Out-of-range positions
    /// are visited first. The rest are grouped by window in one counting
    /// pass, not a sort, and visited window by window, ascending: each
    /// window holding any of them is asked for once, and its positions are
    /// visited in input order through one cursor, which decompresses only
    /// the asked rows, a repeated code at each of its positions as a
    /// resident decode does. The windows the cache holds are read in place,
    /// with nothing in flight; from the first it does not, the reads overlap,
    /// as [`encode_many`](Self::encode_many)'s.
    pub(crate) async fn decode_many_with(
        &self,
        codes: &[TermCode],
        mut visit: impl FnMut(usize, Option<&str>),
    ) -> Result<()> {
        let inner = &*self.0;
        // Each in-range position beside its window, and the windows
        // `lo..hi` they fall in.
        let mut located: Vec<(usize, usize)> = Vec::with_capacity(codes.len());
        let (mut lo, mut hi) = (usize::MAX, 0);
        // The window of the code before, whose ranks a code inside it finds
        // it by, with no search of the start table.
        let (mut w, mut ranks) = (0, 0..0);
        for (at, &code) in codes.iter().enumerate() {
            match inner.code_space.rank_of(code) {
                Some(rank) => {
                    if !ranks.contains(&rank) {
                        (w, _) = inner.starts.chunk_of(rank);
                        ranks = inner.starts.span(w);
                    }
                    lo = lo.min(w);
                    hi = hi.max(w + 1);
                    located.push((w, at));
                }
                None => visit(at, None),
            }
        }
        if located.is_empty() {
            return Ok(());
        }
        // In range (checked above), so a code's offset from the first code
        // is a rank below the term count: exact as a `usize`.
        let base = inner.code_space.base();
        let rank = |at: usize| (codes[at] - base) as usize;
        if hi - lo == 1 {
            // One window, as for a single code: read it straight and visit
            // in input order, with nothing to group.
            let chunk = match inner.cached(lo) {
                Some(chunk) => {
                    observe!(CachedWindowsRead(1));
                    chunk
                }
                None => inner.rebuilt(lo).await?,
            };
            let start = inner.windows[lo].start;
            let mut cursor = chunk.cursor();
            for &(_, at) in &located {
                visit(at, Some(cursor.str_at(rank(at) - start)));
            }
            return Ok(());
        }
        // A counting sort by window, which keeps input order within one:
        // window `lo + k`'s positions are `order[bounds[k]..bounds[k + 1]]`.
        let mut bounds = vec![0usize; hi - lo + 1];
        for &(w, _) in &located {
            bounds[w - lo + 1] += 1;
        }
        for k in 1..bounds.len() {
            bounds[k] += bounds[k - 1];
        }
        let mut next = bounds.clone();
        let mut order = vec![0usize; located.len()];
        for &(w, at) in &located {
            order[next[w - lo]] = at;
            next[w - lo] += 1;
        }
        // One scratch, carried from window to window.
        let mut scratch = Vec::new();
        let mut visit_window = |k: usize, chunk: &TermChunk| {
            let start = inner.windows[lo + k].start;
            let mut cursor = chunk.cursor_with(std::mem::take(&mut scratch));
            for &at in &order[bounds[k]..bounds[k + 1]] {
                visit(at, Some(cursor.str_at(rank(at) - start)));
            }
            scratch = cursor.take_scratch();
        };
        let mut touched = (0..hi - lo).filter(|&k| bounds[k] < bounds[k + 1]);
        // The leading windows the cache holds, read in place.
        let missed = loop {
            let Some(k) = touched.next() else {
                observe!(CachedWindowsRead(
                    (0..hi - lo).filter(|&k| bounds[k] < bounds[k + 1]).count()
                ));
                return Ok(());
            };
            match inner.cached(lo + k) {
                Some(chunk) => visit_window(k, &chunk),
                None => break k,
            }
        };
        // From the first window it does not hold, the reads overlap: that
        // window rebuilt, each after it from the cache or rebuilt.
        let mut chunks = futures::stream::iter(std::iter::once(missed).chain(touched))
            .map(|k| async move {
                let chunk = if k == missed {
                    inner.rebuilt(lo + k).await?
                } else {
                    inner.window_chunk(lo + k).await?
                };
                Ok::<_, VortexRdfError>((k, chunk))
            })
            .buffered(available_parallelism().max(4));
        while let Some((k, chunk)) = chunks.try_next().await? {
            visit_window(k, &chunk);
        }
        Ok(())
    }

    /// The code of `term`, tolerant of spelling as `TermDictionary::encode`.
    pub(crate) async fn encode(&self, term: &str) -> Result<Option<TermCode>> {
        if let Some(code) = self.encode_exact(term).await? {
            return Ok(Some(code));
        }
        match tolerant_fallback(term)? {
            Some(canonical) => self.encode_exact(&canonical).await,
            None => Ok(None),
        }
    }

    /// [`encode`](Self::encode) over a batch, in order. The exact lookups
    /// run in the order of the terms' keys, as a resident batch runs them:
    /// each is bounded to its part of its section, a term at a window's
    /// bounds, between two windows or of a section the dictionary lacks is
    /// answered without a read, and the rest are grouped by window
    /// ([`group_by_window`]). In each window a needle with a value is
    /// narrowed to the rows of the terms of its value
    /// ([`rows_of_value`](Self::rows_of_value)); a window that leaves any
    /// lookup a row is read once (the reads overlapped) and searched
    /// through one cursor, each search running only past where the one
    /// before landed ([`find_many_inside`]). Then each miss takes its
    /// canonical spelling's lookup, in input order, so the first malformed
    /// miss is the error, as the lookups one at a time report it.
    pub(crate) async fn encode_many(&self, terms: &[&str]) -> Result<Vec<Option<TermCode>>> {
        let inner = &*self.0;
        let needles: Vec<Needle<'_>> = terms.iter().map(|term| Needle::of(term)).collect();
        let needles = &needles;
        let mut order: Vec<usize> = (0..terms.len()).collect();
        order.sort_unstable_by(|&a, &b| needles[a].key().cmp(needles[b].key()));
        let mut codes: Vec<Option<TermCode>> = vec![None; terms.len()];
        let ranks = |at: usize| {
            inner
                .code_space
                .ranks_of(needles[at].codes(&inner.sections))
        };
        let cmp = |at: usize, term: &[u8]| needles[at].cmp(term);
        let reads = group_by_window(inner, &order, ranks, cmp, |at, rank| {
            codes[at] = Some(inner.code_space.code_at(rank));
        });
        let hits: Vec<Vec<(usize, TermCode)>> = futures::stream::iter(reads)
            .map(|(w, ats)| async move {
                let (start, _) = inner.extent(w);
                let mut left = Vec::with_capacity(ats.len());
                for (at, rows) in ats {
                    let value = needles[at].key().value();
                    let rows = self.rows_of_value(w, rows, value).await?;
                    if !rows.is_empty() {
                        left.push((at, rows));
                    }
                }
                let mut hits = Vec::new();
                if left.is_empty() {
                    return Ok(hits);
                }
                let chunk = inner.window_chunk(w).await?;
                find_many_inside(&mut chunk.cursor(), &left, cmp, |at, local| {
                    hits.push((at, inner.code_space.code_at(start + local)));
                });
                Ok::<_, VortexRdfError>(hits)
            })
            .buffered(available_parallelism().max(4))
            .try_collect()
            .await?;
        for (at, code) in hits.into_iter().flatten() {
            codes[at] = Some(code);
        }
        for (at, term) in terms.iter().enumerate() {
            if codes[at].is_none() {
                codes[at] = match tolerant_fallback(term)? {
                    Some(canonical) => self.encode_exact(&canonical).await?,
                    None => None,
                };
            }
        }
        Ok(codes)
    }

    /// The codes of the terms of `texts`' section whose text starts with
    /// its prefix: two searches of the section, a window read each at most.
    async fn text_range(&self, texts: &TextPrefix<'_>) -> Result<Range<TermCode>> {
        let code_space = self.0.code_space;
        let ranks = code_space.ranks_of(texts.codes.clone());
        let (Ok(lo) | Err(lo)) = self.search(ranks.clone(), |term| texts.start(term)).await?;
        let (Ok(hi) | Err(hi)) = self.search(lo..ranks.end, |term| texts.end(term)).await?;
        Ok(code_space.code_at(lo)..code_space.code_at(hi))
    }

    /// The code range of the terms spelled with `prefix`, as
    /// `TermDictionary::prefix_range`: a kind's, read off the sections, or
    /// the run of the IRIs or of the blank nodes whose text starts with the
    /// prefix's; an `InvalidInput` error for a prefix inside a literal.
    pub(crate) async fn prefix_range(&self, prefix: &str) -> Result<Range<TermCode>> {
        match PrefixRange::of(prefix, &self.0.sections)? {
            PrefixRange::Codes(codes) => Ok(codes),
            PrefixRange::Texts(texts) => self.text_range(&texts).await,
            PrefixRange::ClosedIri(texts) => closed_iri_range(
                prefix,
                self.search_needle(&Needle::of(prefix)).await?,
                self.text_range(&texts).await?,
            ),
            PrefixRange::Underscore { blanks, others } => {
                underscore_range(blanks, self.text_range(&others).await?)
            }
        }
    }

    /// The code ranges of the term kinds, read off the sections.
    pub(crate) fn kind_ranges(&self) -> &KindRanges {
        &self.0.kinds
    }

    /// `TermDictionary::filter_codes` over the file, under its precondition:
    /// a candidate its part of its section, a code range of its section's
    /// value column or its own value decides has no term read
    /// ([`decide`]), the values read a leaf at a time ([`values`]). The
    /// others, less the IRIs a `STR()` prefix decides by its code range
    /// (whose two bounds read a window each at most), are read through
    /// [`visit_terms`](Self::visit_terms), so only the windows holding them
    /// are read.
    pub(crate) async fn filter_codes(
        &self,
        predicate: &TermPredicate,
        codes: &[TermCode],
    ) -> Result<(Buffer<TermCode>, Buffer<TermCode>)> {
        check_candidates(codes, self.0.code_space)?;
        let kinds = self.kind_ranges();
        let (mut verdicts, mut read_at) = decide(self, &self.0.sections, predicate, codes).await?;
        if let Some(prefix) =
            iri_prefix_to_decide(predicate, self.bracketed_iris(), kinds, codes, &read_at)
        {
            // The prefix holds no `>`, so it names one run of the IRIs.
            let passing = self.prefix_range(&format!("<{prefix}")).await?;
            decide_iris(&mut verdicts, &mut read_at, codes, &kinds.iris, &passing);
        }
        let read: Vec<TermCode> = read_at.iter().map(|&at| codes[at]).collect();
        let mut scratch = String::new();
        self.visit_terms(&read, |j, spelling| {
            verdicts[read_at[j]] = predicate.eval_with(spelling, &mut scratch);
        })
        .await?;
        Ok(split_verdicts(codes, &verdicts))
    }

    /// The whole dictionary lifted resident with one scan of the term
    /// column: the transient read behind [`DictAccess::ensure_resident`].
    ///
    /// [`DictAccess::ensure_resident`]: super::handles::DictAccess::ensure_resident
    pub(crate) async fn lift_resident(&self) -> Result<TermDictionary> {
        #[cfg(test)]
        self.0
            .lifted
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // Its sections with its first section back at code 0, as a
        // descriptor gives them: the lifted dictionary takes its own base.
        let sections = self.0.sections.clone().rebased(0)?;
        TermDictionary::from_child_reader(self.0.reader.clone(), sections, self.bracketed_iris())
            .await
    }
}

/// What the tests read of the handle's windows, its window cache and its
/// counts, and the evictions they force.
#[cfg(test)]
mod hooks;

/// Dictionary children written from known terms and opened, for the tests of
/// this module, [`cache`] and [`open`].
#[cfg(test)]
mod fixtures;

#[cfg(test)]
mod tests;
