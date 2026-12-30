//! The out-of-core build's memory budget, [`BUILD_MEMORY_VAR`], and how a
//! build splits it ([`MemoryPlan`]): a *reserve* for what does not grow with
//! the dataset's distinct terms, and the *term share* left beside it, which
//! bounds the terms one batch of the build interns.
//!
//! The reserve is the build's own buffers, each part a constant here: the
//! quad spiller's buffer and the ids its sort ranks, both spillers of each
//! requested index family, the predicate-object pairs a Dictionary build
//! counts each predicate's objects by, the merges' read buffers, one
//! dictionary window and the training of its FSST symbol table (the
//! dictionary layout) or the block store's cache, the FSST training sample
//! its table is trained on and the keys that sample is drawn through (the
//! string layouts), the root chunks the writer holds, and the writer's
//! share of the budget, an eighth of it, which sets how many chunks each of
//! the writer's column pipelines compresses at once
//! ([`MemoryPlan::write_concurrency`]). The zone maps the writer keeps of
//! the quads seen so far come out of the term share too, so it shrinks a
//! little as quads arrive. The parts are estimates of what each buffer
//! holds at its fullest.

use std::mem::size_of;
use std::num::NonZeroUsize;

use super::BuildSizes;
use super::runs::{CopyEntry, RefEntry};
use crate::error::{Result, VortexRdfError};
use crate::io::container::gate::ROOT_CHUNKS_AHEAD;
use crate::store::indexes::{IndexType, copy, reference};
use crate::store::layouts::LayoutStrategy;
use crate::store::layouts::dictionary::sample::{DRAWN_KEYS_BYTES, SAMPLE_BYTES, SAMPLE_TERMS};
use crate::zone_stats::zone_map::ZONE_ROWS;

/// The environment variable a build reads its memory budget from, once,
/// when it starts ([`BuildSizes::from_env`]).
pub(crate) const BUILD_MEMORY_VAR: &str = "VORTEX_RDF_BUILD_MEMORY";

/// The budget of a build that sets none: 1 GiB.
pub(crate) const DEFAULT_BUILD_MEMORY: u64 = 1 << 30;

/// The least term share a build runs with: a budget that leaves less beside
/// its reserve is refused, and zone maps never shrink the share below it.
pub(crate) const MIN_TERM_SHARE: u64 = 64 << 20;

/// The binary multiples a budget may end in, any case, each with its shift.
const SUFFIXES: [(char, u32); 4] = [('K', 10), ('M', 20), ('G', 30), ('T', 40)];

const MIB: u64 = 1 << 20;

/// The quad spiller's buffered quad: four `u32` term ids.
const QUAD_BYTES: u64 = size_of::<[u32; 4]>() as u64;

/// What sorting a run of the quad spiller adds a quad: the distinct ids it
/// ranks, collected only while they number at most half its quads, a `u32`
/// each.
const RUN_SORT_BYTES: u64 = size_of::<u32>() as u64 / 2;

/// Spillers of each index family, one a sort order, each buffering a run.
const SPILLERS_PER_FAMILY: u64 = 2;

/// A predicate-object pair a Dictionary build buffers to count each
/// predicate's distinct objects: two ranks, eight bytes each.
const PAIR_BYTES: u64 = size_of::<[u64; 2]>() as u64;

/// The read buffer of each run a merge reads (`BufReader`'s default).
const RUN_READ_BYTES: u64 = 8 << 10;

/// The merge buffers the reserve counts, in fan-ins of run buffers: one
/// merge's readers, and as many bytes again for the writers a merge feeds
/// (its pre-merge output, the index families' spills).
const MERGE_BUFFER_SETS: u64 = 2;

/// What a sampled term holds beside its spelling: its hash, its box, and its
/// place in the sample's set.
const SAMPLED_TERM_BYTES: u64 = 64;

/// One dictionary window being built: up to `DICT_CHUNK_ROWS` terms end to
/// end, their offsets, their FSST compression, and its valued terms'
/// values, sixteen bytes a term at most.
const WINDOW_BYTES: u64 = 16 << 20;

/// What training a dictionary window's FSST symbol table holds beside the
/// window: about 4.3 MiB whatever the terms, measured on full windows of
/// IRIs and of literals.
const WINDOW_TRAINING_BYTES: u64 = 5 << 20;

/// The block store's cache, through which a string-layout build of several
/// batches spells its ranks back into terms: one, of fixed size.
pub(crate) const BLOCK_CACHE_BYTES: usize = 8 << 20;

/// Root chunks held beside the ones the writer takes ahead
/// ([`ROOT_CHUNKS_AHEAD`]): the one the merge is cutting and the one
/// being compressed.
const ROOT_CHUNKS_BESIDE: u64 = 2;

/// A root chunk's cell under the dictionary layout: one `u64` code.
const CODE_CELL_BYTES: u64 = size_of::<u64>() as u64;

/// A root chunk's cell under the string layouts: a term's view and its share
/// of the term bytes.
const STRING_CELL_BYTES: u64 = 96;

/// The writer's share of the budget is this fraction of it: its column
/// pipelines' compression in flight.
const WRITER_SHARE_DIVISOR: u64 = 8;

/// What a column pipeline holds for each chunk it compresses at once: the
/// chunk coalesced to 1 MiB, its canonical form and its compression.
const PER_TASK_BYTES: u64 = 4 << 20;

/// What a column pipeline buffers beside its chunks in compression: the
/// compressed chunks it holds until 2 MiB of them are written together.
const COLUMN_BUFFER_BYTES: u64 = 2 << 20;

/// The zone record of a code or row-id column: its bounds and counts.
const CODE_ZONE_BYTES: u64 = 48;

/// The zone record of a string column: bounds of up to 64 bytes each,
/// beside the counts.
const STRING_ZONE_BYTES: u64 = 160;

/// The budget `value` names: a whole number of bytes, optionally followed by
/// a binary multiple, `K`, `M`, `G` or `T` in any case (`1G`, `512m`,
/// `1073741824`). Anything else, a count past `u64::MAX` included, is an
/// `InvalidInput` error naming [`BUILD_MEMORY_VAR`] and the accepted form.
pub(crate) fn parse_build_memory(value: &str) -> Result<u64> {
    let malformed = || {
        VortexRdfError::InvalidInput(format!(
            "{BUILD_MEMORY_VAR}={value:?} is not a byte count: write a whole number of \
             bytes, optionally followed by K, M, G or T (binary multiples, any case), as in \
             1G, 512M or 1073741824"
        ))
    };
    let upper = value.to_ascii_uppercase();
    let (digits, shift) = SUFFIXES
        .iter()
        .find_map(|&(unit, shift)| upper.strip_suffix(unit).map(|digits| (digits, shift)))
        .unwrap_or((&upper, 0));
    // `u64::from_str` alone would take a leading `+`.
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(malformed());
    }
    digits
        .parse::<u64>()
        .ok()
        .and_then(|count| count.checked_mul(1 << shift))
        .ok_or_else(malformed)
}

/// The budget [`BUILD_MEMORY_VAR`]'s value `var` names, or
/// [`DEFAULT_BUILD_MEMORY`] when it is unset.
pub(crate) fn build_memory(var: Option<&str>) -> Result<u64> {
    var.map_or(Ok(DEFAULT_BUILD_MEMORY), parse_build_memory)
}

/// `bytes` as a budget is written: in the largest binary multiple that
/// divides it (`1G`, `512M`), else in bytes.
fn spelled(bytes: u64) -> String {
    SUFFIXES
        .iter()
        .rev()
        .find(|&&(_, shift)| bytes != 0 && bytes.trailing_zeros() >= shift)
        .map_or_else(
            || bytes.to_string(),
            |&(unit, shift)| format!("{}{unit}", bytes >> shift),
        )
}

/// How a build splits its memory budget: the reserve its buffers and the
/// writer's share take, and the term share left beside them for a batch of
/// terms, less the zone maps of the quads seen so far.
#[derive(Clone, Copy, Debug)]
pub(crate) struct MemoryPlan {
    /// The budget, in bytes.
    budget: u64,
    /// The reserve's parts that do not grow with the budget.
    buffers: u64,
    /// The columns of the widest table the writer holds at once.
    columns: u64,
    /// The zone-map bytes each zone of quads takes: a zone record of each
    /// of those columns.
    zone_bytes: u64,
}

impl MemoryPlan {
    /// The plan of a build of `layout` and `indexes` under `sizes`, its
    /// budget `sizes.memory`. A budget below the build's
    /// [`minimum`](Self::minimum) is an `InvalidInput` error naming it.
    pub(crate) fn new(
        layout: LayoutStrategy,
        indexes: &[IndexType],
        sizes: BuildSizes,
    ) -> Result<Self> {
        let columns = widest_table_columns(layout, indexes);
        let plan = Self {
            budget: sizes.memory,
            buffers: buffers(layout, indexes, sizes),
            columns,
            zone_bytes: columns * zone_record(layout),
        };
        let floor = Self {
            budget: plan.minimum(),
            ..plan
        };
        if plan.budget < floor.budget {
            return Err(VortexRdfError::InvalidInput(format!(
                "the build memory budget ({}, from {BUILD_MEMORY_VAR}, {} by default) is below \
                 this build's minimum of {} MiB: its fixed buffers take {} MiB and its terms \
                 need {} MiB more",
                spelled(plan.budget),
                spelled(DEFAULT_BUILD_MEMORY),
                floor.budget.div_ceil(MIB),
                floor.reserve().div_ceil(MIB),
                MIN_TERM_SHARE / MIB,
            )));
        }
        Ok(plan)
    }

    /// The least budget this build runs under: the least whose term share,
    /// beside the reserve it makes (the writer's share grows with it),
    /// reaches [`MIN_TERM_SHARE`].
    fn minimum(&self) -> u64 {
        // A budget b leaves b - b/d = ceil((d-1)b/d) beside the buffers, d
        // the share's divisor, so the least b leaving `need` is the least b
        // with (d-1)b > d(need - 1).
        let need = self.buffers + MIN_TERM_SHARE;
        WRITER_SHARE_DIVISOR * (need - 1) / (WRITER_SHARE_DIVISOR - 1) + 1
    }

    /// The bytes the build sets aside for what does not grow with its
    /// distinct terms: its buffers and the writer's share.
    pub(crate) fn reserve(&self) -> u64 {
        self.buffers + self.budget / WRITER_SHARE_DIVISOR
    }

    /// The bytes a batch of terms may take once `quads` quads have arrived:
    /// the budget less the reserve and those quads' zone maps, never below
    /// [`MIN_TERM_SHARE`]. A `ForcedTermShare` on this thread decides
    /// instead.
    pub(crate) fn term_share(&self, quads: u64) -> u64 {
        #[cfg(test)]
        if let Some(share) = crate::store::test_hooks::forced_term_share() {
            return share;
        }
        let zones = quads
            .div_ceil(ZONE_ROWS as u64)
            .saturating_mul(self.zone_bytes);
        self.budget
            .saturating_sub(self.reserve())
            .saturating_sub(zones)
            .max(MIN_TERM_SHARE)
    }

    /// The chunks each of the store writer's column pipelines compresses at
    /// once: as many as the writer's share holds for every column of the
    /// widest table, each column also buffering [`COLUMN_BUFFER_BYTES`] and
    /// each chunk taking [`PER_TASK_BYTES`]; at least one, and at most one a
    /// core (a `ForcedCores` on this thread counts the cores instead).
    pub(crate) fn write_concurrency(&self) -> NonZeroUsize {
        let column_share = self.budget / WRITER_SHARE_DIVISOR / self.columns;
        let chunks = column_share.saturating_sub(COLUMN_BUFFER_BYTES) / PER_TASK_BYTES;
        let chunks = usize::try_from(chunks).unwrap_or(usize::MAX).min(cores());
        NonZeroUsize::new(chunks).unwrap_or(NonZeroUsize::MIN)
    }
}

/// The cores the writer's column pipelines run on, as Vortex counts them
/// (`std::thread::available_parallelism`), or a `ForcedCores` on this
/// thread.
fn cores() -> usize {
    #[cfg(test)]
    if let Some(cores) = crate::store::test_hooks::forced_cores() {
        return cores;
    }
    std::thread::available_parallelism().map_or(1, NonZeroUsize::get)
}

/// The reserve's parts that do not grow with the budget, for a build of
/// `layout` and `indexes` under `sizes`.
fn buffers(layout: LayoutStrategy, indexes: &[IndexType], sizes: BuildSizes) -> u64 {
    let run_rows = sizes.run_rows as u64;
    // A family's entries at eight-byte ranks, the widest a build spills.
    let family = |index, entry: usize| {
        if indexes.contains(&index) {
            SPILLERS_PER_FAMILY * run_rows * entry as u64
        } else {
            0
        }
    };
    let spills = run_rows * (QUAD_BYTES + RUN_SORT_BYTES)
        + family(IndexType::SecondaryByReference, size_of::<RefEntry<u64>>())
        + family(IndexType::SecondaryByCopy, size_of::<CopyEntry<u64>>());
    let merges = MERGE_BUFFER_SETS * sizes.fan_in as u64 * RUN_READ_BYTES;
    let (terms, cell, pairs) = match layout {
        LayoutStrategy::Dictionary => (
            WINDOW_BYTES + WINDOW_TRAINING_BYTES,
            CODE_CELL_BYTES,
            run_rows * PAIR_BYTES,
        ),
        LayoutStrategy::Default | LayoutStrategy::TypedObject => {
            let sample = SAMPLE_BYTES as u64
                + SAMPLE_TERMS as u64 * SAMPLED_TERM_BYTES
                + DRAWN_KEYS_BYTES as u64;
            (BLOCK_CACHE_BYTES as u64 + sample, STRING_CELL_BYTES, 0)
        }
    };
    let root_chunks = (ROOT_CHUNKS_AHEAD as u64 + ROOT_CHUNKS_BESIDE)
        * sizes.chunk_rows as u64
        * layout.primary_column_names().len() as u64
        * cell;
    spills + pairs + merges + terms + root_chunks
}

/// The columns of the widest table the writer holds at once, the quad
/// table's or a requested index's child's: the writer takes them one at a
/// time, each keeping its zone maps until it is written and compressing all
/// of its columns at once.
fn widest_table_columns(layout: LayoutStrategy, indexes: &[IndexType]) -> u64 {
    let child = |index: &IndexType| match index {
        IndexType::SecondaryByReference => reference::GRAPH_CHILD_COLUMNS.len(),
        IndexType::SecondaryByCopy => copy::CHILD_COLUMNS.len(),
    };
    indexes
        .iter()
        .map(child)
        .fold(layout.primary_column_names().len(), usize::max) as u64
}

/// The zone record of each column under `layout`.
fn zone_record(layout: LayoutStrategy) -> u64 {
    match layout {
        LayoutStrategy::Dictionary => CODE_ZONE_BYTES,
        LayoutStrategy::Default | LayoutStrategy::TypedObject => STRING_ZONE_BYTES,
    }
}

#[cfg(test)]
mod tests;
