//! Observation points: the places in the store's code that tests watch to
//! tell which mechanism answered a call, recorded as `Event`s on the test's
//! thread.
//!
//! Production code marks a point with [`observe!`], which compiles to nothing
//! outside tests; in them it builds its event only while one is recorded. A
//! test starts a [`Recorder`] on its thread: while one lives, every event the
//! thread reaches lands in a thread-local log, and the test reads the events
//! since its own start, or since its last [`take`](Recorder::take). With no
//! recorder alive nothing is kept. Recorders nest, each reading its own span
//! of the log.
//!
//! The log is the thread's own: a test runs its store calls on its thread's
//! current-thread runtime, which polls every task the calls spawn there too,
//! and [`Recorder::start`] refuses a multi-thread runtime, whose workers'
//! events it would miss. Values a test forces on production code (a split
//! limit, a failing cut, a row-id base) are guards of
//! [`Override`](crate::store::test_hooks::Override), not events.

#[cfg(test)]
use std::cell::RefCell;
#[cfg(test)]
use std::collections::BTreeSet;
#[cfg(test)]
use std::ops::Range;
#[cfg(test)]
use std::path::PathBuf;

#[cfg(test)]
use crate::store::query::planner::{Pick, Question};
#[cfg(test)]
use crate::store::scan::read_plan::MaskedRead;

/// One point a test watches, reached.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Event {
    // ── I/O ──────────────────────────────────────────────────────────────
    /// A file mapped (`io::file`).
    FileMapped,
    /// A split future spawned onto the runtime (`io::read::spawned_splits`).
    SplitSpawned,
    /// A spill run file opened for reading (`builders::runs`).
    RunFileOpened,
    /// A spill run file read closed.
    RunFileClosed,
    /// A merge of this many spill runs opened: a pre-merge pass, or a merge
    /// a build reads (`builders::runs`).
    MergeOpened(usize),

    // ── Building ─────────────────────────────────────────────────────────
    /// A slice cut off an array by `rechunk`.
    RechunkCut,
    /// An out-of-core build spilled its runs under this directory.
    Spilled(PathBuf),
    /// An out-of-core build closed a batch of this many distinct terms
    /// into its term and rank files (`builders::batches`).
    BatchClosed { terms: usize },
    /// A block of a build's terms read from its block store
    /// (`builders::batches::blocks`).
    BlockRead,
    /// An FSST training sample drawn from terms by hash
    /// (`layouts::dictionary::sample`).
    SampleDrawn,
    /// A root chunk let out of a build's gate, `out` chunks now out ahead
    /// of the quad table (`io::container::gate`).
    RootChunkOut { out: usize },
    /// A term copied into a build's interner, on its first sight.
    TermInterned,
    /// An untouched file-backed store's bytes copied as they are.
    BytesCopied,
    /// A shared code column decoded into its cache, once.
    SharedDecoded,

    // ── The dictionary ───────────────────────────────────────────────────
    /// A term read into a dictionary cursor's scratch.
    ScratchRead,
    /// A cursor's scratch grown to hold a term: `fresh` when it held nothing
    /// before.
    ScratchGrown { fresh: bool },
    /// A term decompressed from an FSST chunk of a dictionary.
    TermDecompressed,
    /// A file-backed decode found every window it reads cached, this many,
    /// and read them in place, with no read in flight.
    CachedWindowsRead(usize),
    /// A pattern term resolved to its code by the match prelude.
    TermResolved,

    // ── Matching ─────────────────────────────────────────────────────────
    /// An in-memory index component's `rid` column decoded, this many rows.
    RidsDecoded(usize),
    /// An index's `rid` column read at this many rows a narrowing of a
    /// served view keeps, rather than its run's whole column: in memory
    /// through the component's probe, on file off the child's chunks at
    /// those rows.
    RidsRead(usize),
    /// A pending selection's ids sorted into base order, this many: a
    /// `LazyRowIds` filling its sorted cache.
    IdsSorted(usize),
    /// Row ids read off an index sorted into base row order, this many:
    /// `sort_unique_ids`'s, or a point read's of a run not taken to ascend.
    RidsSorted(usize),
    /// A typed residual's or a component's probe bound a column: `cached`
    /// when the store's own probe answered.
    ProbeBound { cached: bool },
    /// A residual narrowed by zone bounds.
    ZoneNarrowed,
    /// An in-memory residual compared this many rows: a zone run its zone
    /// maps kept, or the selection the typed loop or the mask scan read.
    ResidualCompared(u64),
    /// An in-memory residual took this many rows of its selection from
    /// zones where every row holds its codes, uncompared.
    ResidualZoneTaken(u64),
    /// An in-memory residual's zone checks built, once per residual, over
    /// the selection's this many zones.
    ZonesClassed(u64),
    /// An in-memory residual settled by its columns' whole bounds,
    /// with no row compared: `none` when no row holds a code, else every
    /// equality held on every row.
    ResidualSettled { none: bool },
    /// An in-memory index run bound to a graph read its component's graph
    /// column at this many rows, to check them.
    ComponentChecked(u64),
    /// A residual compare left pending.
    ResidualDeferred,
    /// A piece of a pending residual compared, of this many rows.
    ResidualPiece(usize),
    /// An in-memory compare spread over this many morsels.
    CompareSpread(usize),
    /// A chained match merged into one match of both patterns.
    ChainMerged,
    /// A file index child's row ids scanned.
    RidScan,
    /// A served view's rows read point by point in one read: its kept rows,
    /// or a run within the point-read cap.
    ServePointRead,
    /// A served file view's codes read point by point straight into code
    /// buffers: the index child's columns read (those its terms do not
    /// pin).
    ServedCodesRead(Vec<&'static str>),
    /// The columns of a chunk a served read hands its decode, by the chunk's
    /// own field names: what the read took off the copy (a file plan's scan
    /// or its rows at positions, an in-memory plan's slice or take).
    ServedColumnsRead(Vec<String>),
    /// A copy component's quad columns projected off its rows: the struct
    /// an in-memory serve plan slices or takes.
    ServedQuadsProjected,
    /// A served file view's child rows at its positions read by a scan
    /// (where no probe reads the child's columns), bounded to these child
    /// rows: the splits Vortex plans for it lie inside them.
    ServedPositionsScanned(Range<u64>),
    /// A served in-memory view's chunk read off its index component by
    /// Vortex (a slice of its run, or a take at its rows where a column has
    /// no probe), the base's code columns being encoded (a store read off
    /// a file), this many rows.
    ServedComponentChunk(usize),
    /// A served in-memory view's rows read point by point through its index
    /// component's probes, as a file view's are: rows at positions (kept
    /// rows), or a run a point read takes, this many rows.
    ServedComponentPoints(usize),
    /// A served view's runs of its index that a read hands its probes
    /// holding at least [`WHOLE_RUN_MIN_ROWS`](vortex_rdf_encoded_search::WHOLE_RUN_MIN_ROWS)
    /// rows, those the probes read whole, each in one pass, where they read
    /// shorter ones at their rows, a stretch of them in one batched read:
    /// this many runs, holding this many rows, in one read of the view's
    /// rows or one piece of a keep's pass over them. The runs as the read
    /// cuts them (a window in memory, a batch on file), planned once for
    /// every column read at them
    /// ([`RunReads`](vortex_rdf_encoded_search::RunReads)); on file a run
    /// read whole is read a leaf's piece at a time.
    ServedRunsRead { runs: usize, rows: usize },
    /// A chunk stream (code or row chunks) of a served view, read in its
    /// index's order as its serve plan decides ([`ServedRead`](crate::store::read::served::ServedRead)).
    ServedRunChunks,
    /// A served file run its index did not locate read by row index, its
    /// rows' child positions and row ids: in one scan, or piece by piece by a
    /// window of its first rows that reached its end.
    ServedRunLocated,
    /// A piece of a served file run its index did not locate, these child
    /// rows, read by row index for a window of its first rows.
    ServedRunPiece(Range<u64>),
    /// A served file run its index did not locate counted inside its keys'
    /// run, these child rows: their residual columns read by row range and
    /// compared, no row id read. The whole run for a count, a piece of it
    /// for a capped one.
    ServedRunCounted(Range<u64>),
    /// A bound graph left out of a base match, as every quad of the base (a
    /// file's, or an in-memory one) is in it.
    GraphImplied,
    /// A keep of a small, sparse file selection tested by point reads, this
    /// many rows.
    KeepByPoints(usize),
    /// A stream's pending filter read by its masks, a split at a time.
    MasksFirstStream,

    // ── Narrowing ────────────────────────────────────────────────────────
    /// A keep's choice between a lookup and a pass, asked of the planner
    /// (`query/planner`): the question and its pick.
    Planned { question: Question, pick: Pick },
    /// A window built past the checks that find it is the view as it is.
    Window,
    /// An in-memory keep answered by a sorted column's runs.
    SortedRunKeep,
    /// A keep's codes found by the encoding's own search of a sorted column
    /// whole, rather than by point reads at each step of a bounded search.
    WholeColumnSearched,
    /// An in-memory keep decoded a piece of its column.
    KeepPieceDecoded,
    /// An in-memory keep probed this many rows.
    KeepRowsProbed(usize),
    /// An in-memory keep's pass over this many selected rows, handed them as
    /// an id list (`listed`) or as a run of rows.
    KeepPassed { rows: usize, listed: bool },
    /// A keep's pass classed its rows by its column's zones (an in-memory
    /// view's selected rows, or a served view's index rows, the keeps a
    /// bounded pass tests together classed together): this many in zones
    /// holding none of its codes skipped, in zones holding only its codes
    /// taken untested, and the rest tested, up to where a bounded pass
    /// stopped. A served view's bounded pass tests its first piece whole,
    /// uncounted here.
    KeepZones {
        skipped: u64,
        taken: u64,
        tested: u64,
    },
    /// A keep settled by its column's bounds over the whole base, no row
    /// read: the view, or a probe's located run, emptied where they hold
    /// none of its codes (`none`), kept as it is where they hold only its
    /// codes.
    KeepSettled { none: bool },
    /// A probe's in-memory keep pass, stopped by its window or capped
    /// count, tested a part of this many rows: a pending compare's part's
    /// matches, or a piece of an exact selection.
    KeepPassPart(usize),
    /// A served view's keep on a column its terms pin, answered by the
    /// pinned code alone: the view as it is, or the empty view.
    ServedKeepPinned,
    /// A served view's keep on the sort key after the ones its terms pin,
    /// answered by searching the view's run for the kept codes: this many
    /// rows kept.
    ServedKeepSearched(usize),
    /// A subject keep located in the subject-sorted base and kept as a view
    /// on it, in base order (of a served view's whole run, or of a run whose
    /// ids are unread): this many base rows of the kept subjects and the
    /// view's predicate located, in every graph.
    SubjectsLocated(usize),
    /// A served view's keep that passed every row the view covers, this
    /// many: each tested, or skipped or taken by its zone
    /// ([`KeepZones`](Self::KeepZones)).
    ServedKeepPass(usize),
    /// An in-memory served keep's pass read this many of the view's rows'
    /// codes at once off the index component, through the kept column's
    /// probe: one piece of the rows it tests.
    ServedPassRead(usize),
    /// A served view's keep pass stopped by a window or capped count: it
    /// tested this many of the view's rows, in the index's order, and kept
    /// this many, at most the read's reach.
    ServedKeepReached { tested: usize, kept: usize },
    /// A served view's subject range, its run moved to the quad table's
    /// rows of the range, kept this many of those rows, at most the read's
    /// reach: none of the view's rows tested.
    ServedRangeMoved(usize),
    /// An unserved view's keep left waiting on the view for its first read:
    /// one only a pass over its rows answers, or one on `p`, `o` or `g` of
    /// a by-reference view, its run's ids unread.
    KeepPending,
    /// A served view's lookup that finds the kept rows in order (a search
    /// of its run, or a location of its subjects in the base), left waiting
    /// on the view for its read, which may stop it at its reach.
    LookupWaiting,
    /// A read ran this many keeps waiting on a view over its every row, the
    /// view's run, cached for the view and its clones: on a by-reference
    /// view, through its pattern's located run where that run answers,
    /// reported by [`PendingKeepsLocated`](Self::PendingKeepsLocated) after
    /// this.
    PendingKeepsRun(usize),
    /// Keeps waiting on a by-reference view run on the located run of the
    /// view's pattern, as a probe's keeps run: this many base rows kept, at
    /// most the read's reach.
    PendingKeepsLocated(usize),

    // ── Reading ──────────────────────────────────────────────────────────
    /// A chunk stream built.
    ChunkStream,
    /// A chunk its split task left undecoded, handed by its stream to its
    /// decode (awaited on the stream, or spawned ahead of the consumer), of
    /// this many rows.
    StreamDecode(usize),
    /// A chunk of an in-memory view's decoded stream (`quads`,
    /// `shared_quad_chunks`, the export) read and decoded as it was pulled,
    /// of this many rows: base rows (a served view's covered rows).
    InMemoryChunk(usize),
    /// A chunk of a Dictionary view's quads decoded from its codes read
    /// straight into code buffers, as the bindings' code reads read them
    /// (with no row struct built and read back), of this many rows.
    CodesDecoded(usize),
    /// Rows read point by point straight into code buffers, with no row
    /// struct built and read back, this many of them: an unserved view's off
    /// its base, a served view's off its index child.
    PointCodesRead(usize),
    /// An in-memory column read at an id list past the point cap a piece
    /// at a time, through its probe: `rows` read, `decoded` of them copied
    /// out of decoded pieces, the rest read through the probe.
    ListedColumnRead { rows: usize, decoded: usize },
    /// A point read resolved a column's encoded-search probe for itself, the
    /// store's probe cache not answering for the array it reads (a transient
    /// one: served rows, a projection of the base).
    ProbeResolved,
    /// An in-memory gather of a window of ids: `width`, the columns gathered
    /// off the base (as rows, or point by point into code buffers); `None`
    /// for a gather of the shared caches' code primitives.
    Gather { width: Option<usize> },
    /// A cut of an in-memory run's code buffers.
    RunCut,
    /// A gather from code primitives: all four columns, or one.
    CodeGather { all_four: bool },
    /// The columns a read by id or a masked read read.
    ColumnsRead(Vec<String>),
    /// A take by id: through the chunk probes, else split by split.
    Take { through_chunks: bool },
    /// A probe's count, window or chunks answered from the located run of
    /// its pattern (`probe_run`), not through the general match.
    ProbeLocated,
    /// A probe's keep on a slot its pattern binds, decided on its located
    /// run by the bound code alone: the run as it is, or no row.
    LocatedKeepPinned,
    /// A probe's keep on the slot its located run sorts, the run narrowed by
    /// binary search to the keep's span; or a subject range on a reference
    /// run over a base sorted by subject, the run cut to the positions
    /// listing the base's rows of the range.
    LocatedKeepSearched,
    /// A set keep on `p` or `o` read from its codes' own runs in that
    /// slot's own index (a copy whose key leads with it, else its reference
    /// index): this many rows listed between them, before any check in
    /// place or by id. A probe's located run lists so, as does a
    /// by-reference view's waiting keep on the pattern's run, a served
    /// `??o?` view's set on `p` and any other view's set on `p` or `o`.
    LocatedKeepListed(u64),
    /// A probe's located run declined for the general match to answer: it
    /// holds a set the general match looks up for less than testing the
    /// run costs, or would test a keep on more rows than a checked run is
    /// read row by row.
    LocatedKeepDeclined,
    /// A probe's located run left keeps to test on its rows as its blocks
    /// are read, zone by zone where its statistics class them: a run of
    /// this many positions.
    LocatedKeepTested(u64),
    /// A located run read a keep's column at this many rows to test it.
    LocatedKeepRead(u64),
    /// A block of a located run's rows read, for a lookup's window or a
    /// stream's chunk: this many rows of the run, before its checks.
    LocatedBlock(u64),
    /// A located run's codes read by Vortex instead of through probes, this
    /// many rows of one column: in memory those of a run past the point-read
    /// cap, sliced and decoded; on file those of a leaf whose encoding
    /// declines its probe, taken.
    LocatedVortexRead(u64),
    /// A located run's, an in-memory residual's or a checked in-memory index
    /// run's rows of a mixed zone counted on the checked column's encoding,
    /// this many rows.
    ZoneCounted(u64),
    /// A located run's, an in-memory residual's, a checked in-memory index
    /// run's or a file filter's count's mixed zone of this many rows counted
    /// from the checked column's recorded values, unread.
    ZoneRecorded(u64),
    /// A reference run read its child's own `g` at this many positions.
    ReferenceGraphRead(u64),
    /// A located run searched the reference index of slot `slot` (`p` or
    /// `o`) for its code's run.
    ReferenceSearched { slot: usize },
    /// A located run read slot `slot` of the quad table at this many
    /// scattered rows, to check them.
    CheckTaken { slot: usize, rows: u64 },
    /// A located run's rows read at a checked column to check them, this
    /// many rows.
    CheckRead(u64),
    /// A column's zone map read from its file, for a located run's checks or
    /// a file filter's every-row zones.
    ZoneMapRead,
    /// A file's footer statistics converted to the exact bounds of its quad
    /// table's column, named.
    FooterBounds(String),
    /// A located run's checked slots put to its file's statistics, footer
    /// and zone maps.
    StatisticsAsked,
    /// A row scan run (`read_all_rows`, `stream_rows`).
    RowScan,
    /// A restricted file scan built with a filter pushed down.
    FilteredScan,
    /// An `ExactRead` chosen.
    ExactRead,
    /// A read of a filter's kept rows, of this kind.
    MaskedRead(MaskedRead),
    /// A filter evaluated over one split.
    SplitEvaluated,
    /// A split's rows a filter of code equalities took uncompared, from
    /// zones where no row can differ from any of its codes.
    SplitAllRows(u64),
    /// A split's rows a filter's conjuncts were evaluated over, after its
    /// zones were pruned.
    SplitFilterRows(u64),
    /// A split's mask the in-order fold handed on, of this range.
    SplitConsumed(Range<u64>),
}

/// Marks a point a test watches: `observe!(Variant…)` records
/// `Event::Variant…` while a [`Recorder`] lives on this thread,
/// `observe!(when cond, Variant…)` only where `cond` holds, and
/// `observe!(let pattern = value; when cond, Variant…)` binds `value`, once
/// and only while recording, for the condition and the event. In builds
/// other than tests it compiles to nothing, the event, the value and the
/// condition included.
macro_rules! observe {
    (let $bind:pat = $value:expr; when $cond:expr, $($event:tt)*) => {
        #[cfg(test)]
        {
            if $crate::observe::recording() {
                let $bind = $value;
                if $cond {
                    $crate::observe::note($crate::observe::Event::$($event)*);
                }
            }
        }
    };
    (when $cond:expr, $($event:tt)*) => {
        #[cfg(test)]
        {
            if $crate::observe::recording() && $cond {
                $crate::observe::note($crate::observe::Event::$($event)*);
            }
        }
    };
    ($($event:tt)*) => {
        #[cfg(test)]
        {
            if $crate::observe::recording() {
                $crate::observe::note($crate::observe::Event::$($event)*);
            }
        }
    };
}
pub(crate) use observe;

/// Whether a [`Recorder`] lives on this thread, so an event is kept.
#[cfg(test)]
pub(crate) fn recording() -> bool {
    LOG.with_borrow(|log| log.recorders > 0)
}

/// Records `event` on this thread; what [`observe!`] calls while
/// [`recording`].
#[cfg(test)]
pub(crate) fn note(event: Event) {
    LOG.with_borrow_mut(|log| log.events.push(event));
}

#[cfg(test)]
thread_local! {
    static LOG: RefCell<Log> = const {
        RefCell::new(Log {
            recorders: 0,
            events: Vec::new(),
        })
    };
}

/// This thread's events, kept while a recorder lives.
#[cfg(test)]
struct Log {
    recorders: usize,
    events: Vec<Event>,
}

/// While alive, this thread's events are recorded; the recorder reads the
/// ones since it started, or since its last [`take`](Self::take).
#[cfg(test)]
pub(crate) struct Recorder {
    from: usize,
}

#[cfg(test)]
impl Recorder {
    /// Records this thread's events from now on. Panics on a multi-thread
    /// runtime, whose workers record nothing here.
    pub(crate) fn start() -> Self {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            assert_eq!(
                runtime.runtime_flavor(),
                tokio::runtime::RuntimeFlavor::CurrentThread,
                "probes record on the test's thread: run the test on a current-thread runtime"
            );
        }
        LOG.with_borrow_mut(|log| {
            log.recorders += 1;
            Self {
                from: log.events.len(),
            }
        })
    }

    /// The events since this recorder started or last took.
    pub(crate) fn events(&self) -> Vec<Event> {
        LOG.with_borrow(|log| log.events[self.from..].to_vec())
    }

    /// The events since this recorder started or last took, after which it
    /// reads only later ones.
    pub(crate) fn take(&mut self) -> Vec<Event> {
        let events = self.events();
        self.from += events.len();
        events
    }

    /// How many of [`events`](Self::events) `event` is.
    pub(crate) fn count(&self, event: &Event) -> usize {
        self.count_where(|e| e == event)
    }

    /// How many of [`events`](Self::events) `matches`.
    pub(crate) fn count_where(&self, matches: impl Fn(&Event) -> bool) -> usize {
        LOG.with_borrow(|log| {
            log.events[self.from..]
                .iter()
                .filter(|e| matches(e))
                .count()
        })
    }

    /// What `pick` reads off each of [`events`](Self::events) it picks, in
    /// order.
    pub(crate) fn picked<T>(&self, pick: impl Fn(&Event) -> Option<T>) -> Vec<T> {
        LOG.with_borrow(|log| log.events[self.from..].iter().filter_map(pick).collect())
    }

    /// The questions the planner answered among [`events`](Self::events),
    /// each kind with each pick it got, once.
    pub(crate) fn planned(&self) -> BTreeSet<(&'static str, Pick)> {
        let planned = self.picked(|event| match event {
            Event::Planned { question, pick } => Some((question.kind(), *pick)),
            _ => None,
        });
        planned.into_iter().collect()
    }

    /// What `pick` reads off each of [`events`](Self::events) it picks,
    /// summed: the rows a kind of event recorded, in the pick's own type.
    pub(crate) fn rows<T: std::iter::Sum>(&self, pick: impl Fn(&Event) -> Option<T>) -> T {
        LOG.with_borrow(|log| log.events[self.from..].iter().filter_map(pick).sum())
    }

    /// How many of the events since the last take `event` is, after which
    /// the recorder reads only later ones.
    pub(crate) fn take_count(&mut self, event: &Event) -> usize {
        self.take().iter().filter(|e| *e == event).count()
    }

    /// What `pick` reads off each event since the last take it picks, in
    /// order, after which the recorder reads only later ones.
    pub(crate) fn take_picked<T>(&mut self, pick: impl Fn(&Event) -> Option<T>) -> Vec<T> {
        self.take().iter().filter_map(pick).collect()
    }
}

#[cfg(test)]
impl Drop for Recorder {
    fn drop(&mut self) {
        LOG.with_borrow_mut(|log| {
            log.recorders -= 1;
            if log.recorders == 0 {
                log.events.clear();
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `rows` sums what its pick reads off the events since the recorder
    /// started, in the pick's own type.
    #[test]
    fn rows_sums_what_pick_reads() {
        let _earlier = Recorder::start();
        note(Event::CheckRead(100));
        let rec = Recorder::start();
        for event in [
            Event::CheckRead(3),
            Event::ZoneCounted(5),
            Event::CheckRead(4),
            Event::RidsDecoded(2),
        ] {
            note(event);
        }
        let checked: u64 = rec.rows(|e| match e {
            Event::CheckRead(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(checked, 7, "only the events since start");
        let read: u64 = rec.rows(|e| match e {
            Event::CheckRead(rows) | Event::ZoneCounted(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(read, 12);
        let decoded: usize = rec.rows(|e| match e {
            Event::RidsDecoded(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(decoded, 2);
    }
}
