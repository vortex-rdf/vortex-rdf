//! A term dictionary read in place from its file's `dictionary` child, the
//! file-backed arm of [`DictAccess`](super::handles::DictAccess). The handle
//! holds the child's flat leaves (one per FSST window) and each window's
//! first and last term, from the child's exact zone maps or else from the
//! leaves. A call reads only the windows its terms are in: over a mapped
//! file, a window is its segment sliced out of the map with the FSST array
//! rebuilt over it, and only the terms asked for are decompressed. Rebuilt
//! windows, with the search samples their lookups make, are kept in a
//! byte-bounded, least-recently-used cache
//! ([`WINDOW_CACHE_BYTES`](cache::WINDOW_CACHE_BYTES) per open file). A
//! child no window search can address is lifted resident instead
//! ([`store::persist::open`](crate::store::persist::open)).
//!
//! [`open`] reads the child's shape and window bounds when the handle opens,
//! [`cache`] keeps the rebuilt windows, [`held`] holds the windows a chunk
//! decode reads in place, and this module holds the handle and its lookups.

mod cache;
mod held;
mod open;

#[cfg(test)]
pub(super) use self::cache::WINDOW_ENTRY_OVERHEAD;
pub(super) use self::held::{HeldCursor, HeldWindows};

use std::ops::Range;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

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
use super::predicates::{KindRanges, TermPredicate};
use super::storage::{TermChunk, chunk_of};
use super::term_dict::{
    CodeSpace, TermDictionary, check_candidates, check_code, decide_iris, iri_prefix_to_decide,
    kind_verdicts, prefix_range_from, prefix_successor, split_verdicts, tolerant_fallback,
};
use super::window_search::{
    Bounded, WindowBounds, find_by_bounds, find_inside, find_many_inside, group_by_window,
    lower_bound_by_bounds, lower_bound_inside,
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
    /// `starts[i]` = `windows[i].start`, ascending (for [`chunk_of`]).
    starts: Vec<usize>,
    code_space: CodeSpace,
    /// Where the leaves' segments are read from: over a mapped file, the map.
    source: Arc<dyn SegmentSource>,
    /// The kind ranges, computed on first use.
    kinds: OnceLock<KindRanges>,
    /// Whether every IRI is spelled `<`, its text, `>`: the child's
    /// descriptor's `bracketed_iris` provenance, as `TermDictionary`'s.
    bracketed_iris: bool,
    /// The rebuilt windows. The lock is held for a lookup or an insert, never
    /// across an `.await`.
    cache: Mutex<WindowCache>,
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

    /// The code of `term` exactly as spelled: the window whose bounds enclose
    /// it, then a search of that window's inside, its search samples first
    /// and then the run between two of them, read through the cache, as a
    /// resident dictionary searches its chunks
    /// ([`window_search`](super::window_search)). A window's first or last
    /// term, and a term between two windows, read no window.
    pub(crate) async fn encode_exact(&self, term: &str) -> Result<Option<TermCode>> {
        let inner = &*self.0;
        let needle = term.as_bytes();
        let rank = match find_by_bounds(inner, needle) {
            Bounded::Answered(rank) => rank,
            Bounded::Inside(w) => {
                let (start, rows) = inner.extent(w);
                let chunk = inner.window_chunk(w).await?;
                find_inside(&mut chunk.cursor(), rows, needle).map(|local| start + local)
            }
        };
        Ok(rank.map(|rank| inner.code_space.code_at(rank)))
    }

    /// The code of the first term not below `needle` in byte order; one past
    /// the last code when every term is below it. Reads at most the one
    /// window the bound is inside.
    pub(crate) async fn lower_bound(&self, needle: &[u8]) -> Result<TermCode> {
        let inner = &*self.0;
        let rank = match lower_bound_by_bounds(inner, needle, inner.code_space.len()) {
            Bounded::Answered(rank) => rank,
            Bounded::Inside(w) => {
                let (start, rows) = inner.extent(w);
                let chunk = inner.window_chunk(w).await?;
                start + lower_bound_inside(&mut chunk.cursor(), rows, needle)
            }
        };
        Ok(inner.code_space.code_at(rank))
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
            let (w, _) = chunk_of(&inner.starts, rank(codes[at]));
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
                        (w, _) = chunk_of(&inner.starts, rank);
                        let window = &inner.windows[w];
                        ranks = window.start..window.start + window.rows;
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
    /// run in the terms' byte order, as a resident batch runs them: a term at
    /// a window's bounds, below its first term or past every window is
    /// answered without a read, and the rest are grouped by window
    /// ([`group_by_window`]), each window read once (the reads overlapped)
    /// and searched through one cursor, each search running only past where
    /// the one before landed ([`find_many_inside`]). Then each miss takes its
    /// canonical spelling's lookup, in input order, so the first malformed
    /// miss is the error, as the lookups one at a time report it.
    pub(crate) async fn encode_many(&self, terms: &[&str]) -> Result<Vec<Option<TermCode>>> {
        let inner = &*self.0;
        let mut order: Vec<usize> = (0..terms.len()).collect();
        order.sort_unstable_by_key(|&at| terms[at]);
        let mut codes: Vec<Option<TermCode>> = vec![None; terms.len()];
        let needle = |at: usize| terms[at].as_bytes();
        let reads = group_by_window(inner, &order, needle, |at, rank| {
            codes[at] = Some(inner.code_space.code_at(rank));
        });
        let hits: Vec<Vec<(usize, TermCode)>> = futures::stream::iter(reads)
            .map(|(w, ats)| async move {
                let (start, rows) = inner.extent(w);
                let chunk = inner.window_chunk(w).await?;
                let mut hits = Vec::new();
                find_many_inside(&mut chunk.cursor(), rows, &ats, needle, |at, local| {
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

    /// The code range of the terms spelled with `prefix`, as
    /// `TermDictionary::prefix_range`: two lower bounds.
    pub(crate) async fn prefix_range(&self, prefix: &str) -> Result<Range<TermCode>> {
        let lo = self.lower_bound(prefix.as_bytes()).await?;
        let hi = match prefix_successor(prefix.as_bytes()) {
            Some(successor) => Some(self.lower_bound(&successor).await?),
            None => None,
        };
        Ok(prefix_range_from(lo, hi, self.0.code_space.code_end()))
    }

    /// The kind ranges, computed once per handle (a few window searches;
    /// the default graph's `""` is window 0's first bound).
    pub(crate) async fn kind_ranges(&self) -> Result<KindRanges> {
        if let Some(kinds) = self.0.kinds.get() {
            return Ok(kinds.clone());
        }
        let code_space = self.0.code_space;
        let first_is_empty = self
            .0
            .windows
            .first()
            .is_some_and(|window| window.first.is_empty());
        let kinds = KindRanges::new(
            code_space.base(),
            first_is_empty,
            self.prefix_range("\"").await?,
            self.prefix_range("<").await?,
            self.prefix_range("_:").await?,
            code_space.code_end(),
        );
        Ok(self.0.kinds.get_or_init(|| kinds).clone())
    }

    /// `TermDictionary::filter_codes` over the file, under its precondition:
    /// the candidates their kind does not decide, less the IRIs a `STR()`
    /// prefix decides by its code range (whose two bounds read a window
    /// each at most), are read through [`visit_terms`](Self::visit_terms),
    /// so only the windows holding them are read.
    pub(crate) async fn filter_codes(
        &self,
        predicate: &TermPredicate,
        codes: &[TermCode],
    ) -> Result<(Buffer<TermCode>, Buffer<TermCode>)> {
        check_candidates(codes, self.0.code_space)?;
        let kinds = self.kind_ranges().await?;
        let (mut verdicts, mut read_at) = kind_verdicts(predicate, &kinds, codes);
        if let Some(prefix) =
            iri_prefix_to_decide(predicate, self.bracketed_iris(), &kinds, codes, &read_at)
        {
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
        TermDictionary::from_child_reader(self.0.reader.clone(), self.bracketed_iris()).await
    }

    /// Whether a window read has had to wait ([`Windows::reads_wait`]):
    /// from then on a chunk decode reads no window in place.
    #[cfg(test)]
    pub(crate) fn debug_reads_wait(&self) -> bool {
        self.0.reads_wait.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Windows rebuilt from their segments since the handle opened.
    #[cfg(test)]
    pub(crate) fn debug_windows_rebuilt(&self) -> usize {
        self.0.rebuilt.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The number of windows (leaves) of the term column.
    #[cfg(test)]
    pub(crate) fn debug_window_count(&self) -> usize {
        self.0.windows.len()
    }

    /// The rank of each window's first term, ascending.
    #[cfg(test)]
    pub(crate) fn debug_window_starts(&self) -> Vec<usize> {
        self.0.starts.clone()
    }

    /// Windows asked for since the handle opened, from the cache or not.
    #[cfg(test)]
    pub(crate) fn debug_windows_requested(&self) -> usize {
        self.0.requested.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whole-dictionary lifts ([`lift_resident`](Self::lift_resident)) since
    /// the handle opened.
    #[cfg(test)]
    pub(crate) fn debug_lifts(&self) -> usize {
        self.0.lifted.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// What the window cache's windows are charged.
    #[cfg(test)]
    pub(crate) fn debug_cached_bytes(&self) -> usize {
        self.0.cache().bytes
    }

    /// The indices of the cached windows, ascending.
    #[cfg(test)]
    pub(crate) fn debug_cached_windows(&self) -> Vec<usize> {
        let mut cached: Vec<usize> = self.0.cache().windows.keys().copied().collect();
        cached.sort_unstable();
        cached
    }

    /// Drop window `w` from the cache, if it is there.
    #[cfg(test)]
    pub(crate) fn debug_evict(&self, w: usize) {
        self.0.cache().remove(w);
    }

    /// Drop every cached window.
    #[cfg(test)]
    pub(crate) fn debug_clear_cache(&self) {
        let mut cache = self.0.cache();
        cache.windows.clear();
        cache.bytes = 0;
    }
}

/// Dictionary children written from known terms and opened, for the tests of
/// this module, [`cache`] and [`open`].
#[cfg(test)]
mod fixtures;

#[cfg(test)]
mod tests;
