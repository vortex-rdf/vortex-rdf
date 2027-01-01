#![doc = include_str!("../README.md")]
#![deny(missing_docs)]

mod bitpacked;
mod bounded;
mod delta;
mod dict;
mod node;
mod owned;
mod resolve;
mod runend;
mod runs;
mod search;
mod words;

pub use owned::OwnedSortedProbe;
use runs::RunRead;
pub use runs::{RunReads, WHOLE_RUN_MIN_ROWS};
pub use search::EqSearch;

#[cfg(feature = "layout")]
mod layout;
#[cfg(feature = "layout")]
pub use layout::{ColumnChunks, FlatLeaf, LeafRows, fetch_flat, flat_leaves};

use std::sync::OnceLock;

use vortex_array::ArrayRef;

/// Whether callers should probe encoded columns rather than decode first.
/// Reads `VORTEX_RDF_ENCODED_SEARCH` once per process. Only `0` disables it.
/// [`SortedProbe::resolve`] itself always probes the supplied array.
pub fn encoded_search_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("VORTEX_RDF_ENCODED_SEARCH").as_deref() != Ok("0"))
}

/// Process-wide counts of arrays and values by operation. Set
/// `VORTEX_RDF_COUNTERS=1` before the first use to enable counting.
pub mod counters {
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// How many counters there are: a pair per site.
    pub const LEN: usize = 18;

    /// Names in [`snapshot`] order.
    pub const NAMES: [&str; LEN] = [
        "leaf_encoded",
        "leaf_encoded_values",
        "leaf_decoded",
        "leaf_decoded_values",
        "probe_encoded",
        "probe_encoded_values",
        "probe_decoded",
        "probe_decoded_values",
        "gather_encoded",
        "gather_encoded_values",
        "gather_decoded",
        "gather_decoded_values",
        "shared_decoded",
        "shared_decoded_values",
        "typed_eq_probe",
        "typed_eq_probe_values",
        "typed_eq_primitive",
        "typed_eq_primitive_values",
    ];
    /// A chunk leaf loaded and resolved as it is encoded.
    pub const LEAF_ENCODED: usize = 0;
    /// A chunk leaf loaded and decoded before its probe resolves (`VORTEX_RDF_ENCODED_SEARCH=0`).
    pub const LEAF_DECODED: usize = 2;
    /// A resident column probe resolved on the encoded column.
    pub const PROBE_ENCODED: usize = 4;
    /// A resident column probe resolved on the decoded column.
    pub const PROBE_DECODED: usize = 6;
    /// A point gather read through the encoded column (no cached probe).
    pub const GATHER_ENCODED: usize = 8;
    /// A point gather that decoded the column first.
    pub const GATHER_DECODED: usize = 10;
    /// A shared column's canonical form computed (decoded once, then cached).
    pub const SHARED_DECODED: usize = 12;
    /// An equality scan offered an encoded-search probe (it falls back to the generic scan if the probe declines).
    pub const TYPED_EQ_PROBE: usize = 14;
    /// An equality scan bound to a primitive (decoded) column.
    pub const TYPED_EQ_PRIMITIVE: usize = 16;

    static C: [AtomicU64; LEN] = [const { AtomicU64::new(0) }; LEN];

    /// Whether the counters are on.
    pub fn on() -> bool {
        static ON: OnceLock<bool> = OnceLock::new();
        *ON.get_or_init(|| std::env::var("VORTEX_RDF_COUNTERS").as_deref() == Ok("1"))
    }

    /// One array of `values` values at `site`.
    pub fn note(site: usize, values: usize) {
        if on() {
            C[site].fetch_add(1, Ordering::Relaxed);
            C[site + 1].fetch_add(values as u64, Ordering::Relaxed);
        }
    }

    /// The counters, in [`NAMES`] order.
    pub fn snapshot() -> [u64; LEN] {
        std::array::from_fn(|i| C[i].load(Ordering::Relaxed))
    }
}

/// A resolved, borrowed probe over one encoded (or canonical) array.
///
/// Bounds queries require the array to be sorted ascending, a caller
/// contract as for `slice::partition_point`: an unsorted array yields an
/// unspecified bound, never a panic. [`Self::value_at`] is exact regardless
/// of sort order.
pub struct SortedProbe<'a> {
    root: node::Node<'a>,
}

impl<'a> SortedProbe<'a> {
    /// Resolves a host-resident, non-nullable unsigned-integer array whose
    /// encoding tree is drawn from the supported set ([`NodeKind`]); `None`
    /// otherwise. Resolution can read patch positions and run-length offsets
    /// but does not materialize the column.
    pub fn resolve(array: &'a ArrayRef) -> Option<Self> {
        if !array.is_host() {
            return None;
        }
        resolve::resolve_node(array).map(|root| Self { root })
    }

    /// Number of rows in the resolved array.
    pub fn len(&self) -> usize {
        self.root.len()
    }

    /// Whether the resolved array is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Index of the first element `>= needle`; the length when every element
    /// is below it.
    pub fn lower_bound(&self, needle: u64) -> usize {
        self.root.lower_bound(needle)
    }

    /// Index of the first element `> needle`: [`Self::lower_bound`] of
    /// `needle + 1`, and the length when `needle` is `u64::MAX`.
    pub fn upper_bound(&self, needle: u64) -> usize {
        self.root.upper_bound(needle)
    }

    /// `(lower_bound, upper_bound)`: the half-open run of elements equal to
    /// `needle`, empty at its insertion point when there is none.
    #[inline]
    pub fn bounds(&self, needle: u64) -> (usize, usize) {
        self.root.bounds(needle)
    }

    /// [`Self::bounds`] within `range`, in absolute row indices. Only the
    /// window must be sorted ascending, as for a secondary key within a group.
    ///
    /// # Panics
    /// Panics if `range.end > self.len()`.
    pub fn bounds_in(&self, range: std::ops::Range<usize>, needle: u64) -> (usize, usize) {
        assert!(range.end <= self.len(), "window out of bounds");
        self.root.bounds_in(range, needle)
    }

    /// Exact value at `index`, widened to `u64`.
    ///
    /// # Panics
    /// Panics if `index >= self.len()`.
    pub fn value_at(&self, index: usize) -> u64 {
        assert!(index < self.len(), "index {index} out of bounds");
        self.root.value_at(index)
    }

    /// Reads `start..start + out.len()` into `out`, widening values to `u64`.
    /// Batches work across rows, for example by locating the first run once
    /// and walking subsequent runs. No sort order is required.
    ///
    /// # Panics
    /// Panics if `start + out.len() > self.len()`.
    pub fn read_into(&self, start: usize, out: &mut [u64]) {
        assert!(
            start
                .checked_add(out.len())
                .is_some_and(|end| end <= self.len()),
            "{} values from {start} out of bounds",
            out.len()
        );
        self.root.read_into(start, out);
    }

    /// How many of the values at `start..start + len` equal `needle`, counted
    /// on the encoding where it allows (a constant at once, run ends by their
    /// runs, a dictionary by its codes, bit-packed values a chunk at a time)
    /// and read otherwise. Needs no sortedness.
    ///
    /// # Panics
    /// Panics if `start + len > self.len()`.
    pub fn count_eq(&self, start: usize, len: usize, needle: u64) -> usize {
        assert!(
            start.checked_add(len).is_some_and(|end| end <= self.len()),
            "{len} values from {start} out of bounds"
        );
        let mut count = search::Count(0);
        self.root.eq_into(start, len, needle, 0, &mut count);
        count.0
    }

    /// The offsets `k` in `0..len` whose value at `start + k` equals `needle`,
    /// ascending, appended to `out`: found on the encoding where it allows,
    /// as [`Self::count_eq`] counts them (a constant at once, run ends by
    /// their runs, a frame of reference against the shifted needle, a small
    /// dictionary's codes against the needle's code, bit-packed values a
    /// 1024-value chunk at a time), and read otherwise. Needs no sortedness.
    ///
    /// # Panics
    /// Panics if `start + len > self.len()`.
    pub fn eq_offsets(&self, start: usize, len: usize, needle: u64, out: &mut Vec<usize>) {
        assert!(
            start.checked_add(len).is_some_and(|end| end <= self.len()),
            "{len} values from {start} out of bounds"
        );
        self.root
            .eq_into(start, len, needle, 0, &mut search::Offsets(out));
    }

    /// A search for the values equal to `needle` in one window after another
    /// of the column ([`EqSearch`]). Needs no sortedness.
    pub fn eq_search(&self, needle: u64) -> EqSearch<'_> {
        EqSearch::new(&self.root, needle)
    }

    /// The exact values at `indices`, in their order, into `out`: ascending
    /// indices are read in one batched pass (or [`Self::read_into`] when
    /// contiguous), unpacking each touched FastLanes chunk once instead of
    /// one scalar at a time; unsorted indices fall back to consecutive runs
    /// and point reads.
    ///
    /// # Panics
    /// Panics if an index is `>= self.len()` or `out` is not as long as
    /// `indices`.
    pub fn read_at(&self, indices: &[usize], out: &mut [u64]) {
        assert_eq!(indices.len(), out.len(), "one value per index");
        if indices.is_empty() {
            return;
        }
        if indices.len() == 1 {
            out[0] = self.value_at(indices[0]);
            return;
        }
        if indices.is_sorted() {
            let first = indices[0];
            let last = *indices.last().expect("non-empty");
            assert!(last < self.len(), "index {last} out of bounds");
            if consecutive_run(indices) == indices.len() {
                self.root.read_into(first, out);
            } else {
                self.root.read_indices_into(indices, 0, out);
            }
            return;
        }
        let mut i = 0;
        while i < indices.len() {
            let run = consecutive_run(&indices[i..]);
            if run == 1 {
                out[i] = self.value_at(indices[i]);
            } else {
                self.read_into(indices[i], &mut out[i..i + run]);
            }
            i += run;
        }
    }

    /// Reads the ranges in `runs` in order. Uses [`Self::read_into`] for
    /// ranges of at least [`WHOLE_RUN_MIN_ROWS`] rows and [`Self::read_at`]
    /// for groups of shorter ranges. No sort order is required.
    ///
    /// # Panics
    /// Panics if a run's rows reach past `self.len()`, or `out` is not as
    /// long as the runs' rows.
    pub fn read_runs(&self, runs: &RunReads, out: &mut [u64]) {
        assert_eq!(out.len(), runs.len(), "one value per row");
        let mut at = 0;
        for read in runs.reads() {
            match read {
                RunRead::Whole(run) => {
                    self.read_into(run.start, &mut out[at..at + run.len()]);
                    at += run.len();
                }
                RunRead::Listed(rows) => {
                    self.read_at(rows, &mut out[at..at + rows.len()]);
                    at += rows.len();
                }
            }
        }
    }

    /// Appends the values at `start..start + len` to `out` in row order.
    /// Like [`Self::read_into`], this requires no sort order.
    ///
    /// # Panics
    /// Panics if `start + len > self.len()`.
    pub fn extend_into(&self, start: usize, len: usize, out: &mut Vec<u64>) {
        assert!(
            start.checked_add(len).is_some_and(|end| end <= self.len()),
            "{len} values from {start} out of bounds"
        );
        self.root.extend_into(start, len, out);
    }

    /// Appends the values from [`Self::read_runs`] to `out` in plan order.
    ///
    /// # Panics
    /// Panics if a run's rows reach past `self.len()`.
    pub fn extend_runs(&self, runs: &RunReads, out: &mut Vec<u64>) {
        out.reserve(runs.len());
        for read in runs.reads() {
            match read {
                RunRead::Whole(run) => self.extend_into(run.start, run.len(), out),
                RunRead::Listed(rows) => {
                    let at = out.len();
                    out.resize(at + rows.len(), 0);
                    self.read_at(rows, &mut out[at..]);
                }
            }
        }
    }

    /// Pre-order encoding kinds of the resolved tree, for tests and
    /// diagnostics.
    pub fn node_kinds(&self) -> Vec<NodeKind> {
        let mut kinds = Vec::new();
        self.root.collect_kinds(&mut kinds);
        kinds
    }
}

/// The length of the run of consecutive indices `indices` starts with, at
/// least one: each index is one past the index before it.
fn consecutive_run(indices: &[usize]) -> usize {
    1 + indices
        .windows(2)
        .take_while(|pair| pair[1] == pair[0] + 1)
        .count()
}

/// Reports what the probe resolved to, not the data it reads: the row count
/// and the pre-order encoding kinds of the tree.
impl std::fmt::Debug for SortedProbe<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SortedProbe")
            .field("len", &self.len())
            .field("nodes", &self.node_kinds())
            .finish()
    }
}

/// The probe-node shapes a [`SortedProbe`] resolves: a fixed set, not
/// vortex's open registry of encoding ids, and one that includes
/// [`NodeKind::Patches`], a component of bit-packed arrays rather than an
/// encoding. Non-exhaustive, so a new node shape breaks no downstream match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum NodeKind {
    /// A decoded buffer of unsigned integers, read directly.
    Primitive,
    /// One value repeated for the whole array.
    Constant,
    /// An arithmetic sequence, evaluated from its start and step.
    Sequence,
    /// Run-end encoding: a search over run ends, then the run's value.
    RunEnd,
    /// Frame of reference: a reference value added to an encoded child.
    FoR,
    /// Bit-packed words: a point read unpacks one value; a bulk read, count
    /// or find unpacks the parts of each 1,024-value chunk it covers.
    BitPacked,
    /// The exception values riding beside a [`NodeKind::BitPacked`] node.
    Patches,
    /// A window over a child, offsetting every index into it. A window over
    /// a run-end child resolves to a [`NodeKind::RunEnd`] node reading the
    /// window instead, whose searches stay searches of its runs.
    Slice,
    /// Chunks concatenated end to end, searched by each chunk's last value.
    Chunked,
    /// Dictionary encoding: codes indexing a values child. Dictionary values
    /// are not order-preserving, so bounds search probes the composed
    /// logical values rather than the values child.
    Dict,
    /// FastLanes delta: per 1024-value block, a lane of bases plus transposed
    /// deltas, decoded one block at a time on first touch.
    Delta,
    /// Sparse: one fill value, with exception values at patched positions.
    Sparse,
    /// FastLanes run-length: per 1024-value chunk, run values and an index
    /// per position into them.
    Rle,
}
