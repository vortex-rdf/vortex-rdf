//! The out-of-core build's memory budget, [`BUILD_MEMORY_VAR`], and how a
//! build splits it ([`MemoryPlan`]): a *reserve* for what does not grow with
//! the dataset's distinct terms, and the *term share* left beside it, which
//! bounds the terms one batch of the build interns.
//!
//! The reserve is the build's own buffers, each part a constant here: the
//! quad spiller's buffer and the ids its sort ranks, both spillers of each
//! requested index family, the predicate-object pairs a Dictionary build
//! counts each predicate's objects by, the merges' read buffers, the FSST
//! training sample and the keys it is drawn through, one dictionary window
//! (the dictionary layout) or the block store's cache (the string layouts),
//! the root chunks the writer holds, and the writer's share of the budget,
//! an eighth of it, which sets how many chunks each of the writer's column
//! pipelines compresses at once ([`MemoryPlan::write_concurrency`]). The zone
//! maps the writer keeps of the quads seen so far come out of the term share
//! too, so it shrinks a little as quads arrive. The parts are estimates of
//! what each buffer holds at its fullest.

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
/// end, their offsets, and their FSST compression.
const WINDOW_BYTES: u64 = 16 << 20;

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
    let sample =
        SAMPLE_BYTES as u64 + SAMPLE_TERMS as u64 * SAMPLED_TERM_BYTES + DRAWN_KEYS_BYTES as u64;
    let (terms, cell, pairs) = match layout {
        LayoutStrategy::Dictionary => (WINDOW_BYTES, CODE_CELL_BYTES, run_rows * PAIR_BYTES),
        LayoutStrategy::Default | LayoutStrategy::TypedObject => {
            (BLOCK_CACHE_BYTES as u64, STRING_CELL_BYTES, 0)
        }
    };
    let root_chunks = (ROOT_CHUNKS_AHEAD as u64 + ROOT_CHUNKS_BESIDE)
        * sizes.chunk_rows as u64
        * layout.primary_column_names().len() as u64
        * cell;
    spills + pairs + merges + sample + terms + root_chunks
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
mod tests {
    use super::*;
    use crate::store::indexes::ALL_INDEX_TYPES;
    use crate::store::test_hooks::{ForcedCores, ForcedTermShare};

    /// Spellings a person plausibly types that are not a byte count: a
    /// word, a sign, an unknown or two-letter suffix, nothing, a fraction,
    /// spaces, a suffix alone, and counts past `u64::MAX` with a suffix and
    /// without.
    const MALFORMED: [&str; 13] = [
        "x",
        "-1",
        "+1G",
        "1Q",
        "",
        "1GiB",
        "1.5G",
        " 1G",
        "1G ",
        "G",
        "99999999999999999999T",
        "16777216T",
        "18446744073709551616",
    ];

    /// The build sizes of every build, under `memory` bytes.
    fn sizes(memory: u64) -> BuildSizes {
        BuildSizes {
            memory,
            ..BuildSizes::DEFAULT
        }
    }

    /// The plan of a build of `layout` and `indexes` at the default sizes.
    fn plan(layout: LayoutStrategy, indexes: &[IndexType]) -> MemoryPlan {
        MemoryPlan::new(layout, indexes, BuildSizes::DEFAULT).unwrap()
    }

    /// Every layout under every index set.
    fn builds() -> Vec<(LayoutStrategy, Vec<IndexType>)> {
        let sets = [
            vec![],
            vec![IndexType::SecondaryByReference],
            vec![IndexType::SecondaryByCopy],
            ALL_INDEX_TYPES.to_vec(),
        ];
        [
            LayoutStrategy::Default,
            LayoutStrategy::TypedObject,
            LayoutStrategy::Dictionary,
        ]
        .into_iter()
        .flat_map(|layout| sets.iter().map(move |set| (layout, set.clone())))
        .collect()
    }

    #[test]
    fn budgets_parse_with_binary_suffixes() {
        for (value, bytes) in [
            ("1G", 1 << 30),
            ("512m", 512 << 20),
            ("1073741824", 1_073_741_824),
            ("4k", 4_096),
            ("2T", 2 << 40),
            ("0", 0),
        ] {
            assert_eq!(parse_build_memory(value).unwrap(), bytes, "{value}");
        }
    }

    #[test]
    fn malformed_budgets_name_the_variable_and_the_form() {
        for value in MALFORMED {
            let Err(VortexRdfError::InvalidInput(message)) = parse_build_memory(value) else {
                panic!("{value:?} was taken for a budget");
            };
            assert!(
                message.contains(&format!("VORTEX_RDF_BUILD_MEMORY=\"{value}\"")),
                "{message}"
            );
            assert!(message.contains("1G, 512M or 1073741824"), "{message}");
        }
    }

    #[test]
    fn an_unset_budget_is_a_gibibyte() {
        assert_eq!(build_memory(None).unwrap(), 1 << 30);
        assert_eq!(build_memory(Some("2G")).unwrap(), 2 << 30);
        assert!(matches!(
            build_memory(Some("2 G")),
            Err(VortexRdfError::InvalidInput(_))
        ));
    }

    /// The default budget clears the floor of every build, so no build
    /// that sets nothing is refused.
    #[test]
    fn the_default_budget_clears_every_builds_floor() {
        for (layout, indexes) in builds() {
            let plan = plan(layout, &indexes);
            assert!(
                plan.minimum() <= DEFAULT_BUILD_MEMORY,
                "{layout:?} {indexes:?}: {}",
                plan.minimum()
            );
            assert!(
                plan.term_share(0) >= MIN_TERM_SHARE,
                "{layout:?} {indexes:?}"
            );
        }
    }

    /// A build's minimum is the least budget whose term share, beside the
    /// reserve that budget makes (its writer share grows with it), reaches
    /// 64 MiB: one byte less is refused, naming the minimum in whole MiB,
    /// which is itself taken; and so is nothing at all.
    #[test]
    fn a_budget_below_the_floor_names_the_minimum() {
        for (layout, indexes) in [
            (LayoutStrategy::Dictionary, vec![]),
            (LayoutStrategy::Default, ALL_INDEX_TYPES.to_vec()),
        ] {
            let min = plan(layout, &indexes).minimum();
            let at = MemoryPlan::new(layout, &indexes, sizes(min)).unwrap();
            assert!(at.reserve() + MIN_TERM_SHARE <= min, "{layout:?}");
            assert_eq!(at.term_share(0), MIN_TERM_SHARE, "{layout:?}");

            let Err(VortexRdfError::InvalidInput(message)) =
                MemoryPlan::new(layout, &indexes, sizes(min - 1))
            else {
                panic!("{layout:?}: a budget of {} was taken", min - 1);
            };
            let mib = min.div_ceil(1 << 20);
            assert!(
                message.contains(&format!("minimum of {mib} MiB")),
                "{message}"
            );
            assert!(message.contains("VORTEX_RDF_BUILD_MEMORY"), "{message}");
            MemoryPlan::new(layout, &indexes, sizes(mib << 20)).unwrap();

            assert!(matches!(
                MemoryPlan::new(layout, &indexes, sizes(0)),
                Err(VortexRdfError::InvalidInput(_))
            ));
        }
    }

    /// The floor's message spells the budget the way it can be typed.
    #[test]
    fn the_floor_message_spells_the_budget() {
        let Err(VortexRdfError::InvalidInput(message)) =
            MemoryPlan::new(LayoutStrategy::Dictionary, &[], sizes(1 << 20))
        else {
            panic!("a budget of 1M was taken");
        };
        assert!(
            message.starts_with(
                "the build memory budget (1M, from VORTEX_RDF_BUILD_MEMORY, 1G by default) \
                 is below this build's minimum of "
            ),
            "{message}"
        );
        assert!(message.ends_with(" MiB more"), "{message}");
    }

    /// A Dictionary build without indexes reserves, beside the writer's
    /// share: the quad spiller's run of 1,048,576 quads at 16 bytes and the
    /// ids its sort ranks at 2 bytes a quad, a run of as many predicate-object
    /// pairs at 16 bytes, 128 runs' read buffers twice,
    /// the training sample's 16 MiB of terms at 64 bytes a term beside
    /// them and the 65,537 keys of 24 bytes that drawing it holds twice
    /// over, one 16 MiB dictionary window, and four root chunks of 100,000
    /// rows of four 8-byte codes.
    #[test]
    fn a_bare_reserve_is_its_parts() {
        let parts: u64 = (1 << 20) * (16 + 2)
            + (1 << 20) * 16
            + 2 * 128 * (8 << 10)
            + (16 << 20)
            + 65_536 * 64
            + 2 * 65_537 * 24
            + (16 << 20)
            + 4 * 100_000 * 4 * 8;
        let bare = plan(LayoutStrategy::Dictionary, &[]);
        assert_eq!(bare.reserve() - DEFAULT_BUILD_MEMORY / 8, parts);
    }

    /// Each requested index family reserves both of its spillers' buffers
    /// of entries at eight-byte ranks; the string layouts reserve more than
    /// the dictionary layout's codes, and the typed object's seven columns
    /// more than the default layout's four.
    #[test]
    fn indexes_and_string_layouts_reserve_more() {
        let reserve = |layout, indexes: &[IndexType]| plan(layout, indexes).reserve();
        let run_rows = BuildSizes::DEFAULT.run_rows as u64;
        let bare = reserve(LayoutStrategy::Dictionary, &[]);
        assert_eq!(
            reserve(
                LayoutStrategy::Dictionary,
                &[IndexType::SecondaryByReference]
            ) - bare,
            2 * run_rows * size_of::<RefEntry<u64>>() as u64
        );
        assert_eq!(
            reserve(LayoutStrategy::Dictionary, &[IndexType::SecondaryByCopy]) - bare,
            2 * run_rows * size_of::<CopyEntry<u64>>() as u64
        );
        assert!(
            reserve(LayoutStrategy::Dictionary, &[IndexType::SecondaryByCopy])
                < reserve(LayoutStrategy::Dictionary, &ALL_INDEX_TYPES)
        );
        assert!(bare < reserve(LayoutStrategy::Default, &[]));
        assert!(reserve(LayoutStrategy::Default, &[]) < reserve(LayoutStrategy::TypedObject, &[]));
    }

    /// The writer's share is an eighth of the budget, so a larger budget
    /// reserves more.
    #[test]
    fn the_writer_share_grows_with_the_budget() {
        let at = |memory| {
            MemoryPlan::new(LayoutStrategy::Dictionary, &[], sizes(memory))
                .unwrap()
                .reserve()
        };
        assert_eq!(at(2 << 30) - at(1 << 30), (1 << 30) / 8);
    }

    /// Every 8,192 quads seen take a zone of each column of the widest
    /// table the writer holds (four code columns, five in a copy child, seven
    /// typed-object columns) out of the term share: 48 bytes a zone for
    /// codes, 160 for strings. It never falls below 64 MiB, and a
    /// `ForcedTermShare` decides instead.
    #[test]
    fn the_term_share_shrinks_with_zone_maps_down_to_its_floor() {
        let codes = plan(LayoutStrategy::Dictionary, &[]);
        let share = codes.term_share(0);
        assert_eq!(share, DEFAULT_BUILD_MEMORY - codes.reserve());
        assert_eq!(codes.term_share(8_192 * 1_000), share - 1_000 * 4 * 48);
        assert_eq!(codes.term_share(8_192 * 1_000 + 1), share - 1_001 * 4 * 48);
        assert_eq!(codes.term_share(u64::MAX / 2), MIN_TERM_SHARE);
        assert_eq!(codes.term_share(u64::MAX), MIN_TERM_SHARE);

        let copies = plan(LayoutStrategy::Dictionary, &[IndexType::SecondaryByCopy]);
        assert_eq!(copies.term_share(8_192), copies.term_share(0) - 5 * 48);
        let typed = plan(LayoutStrategy::TypedObject, &ALL_INDEX_TYPES);
        assert_eq!(typed.term_share(8_192), typed.term_share(0) - 7 * 160);
        let strings = plan(LayoutStrategy::Default, &[IndexType::SecondaryByCopy]);
        assert_eq!(strings.term_share(8_192), strings.term_share(0) - 5 * 160);

        let _forced = ForcedTermShare::set(500);
        assert_eq!(codes.term_share(0), 500);
        assert_eq!(codes.term_share(u64::MAX), 500);
    }

    /// On 64 cores the writer's concurrency fills the writer's share and no
    /// more: under every layout and index set, at the default budget and at
    /// the floor, every column of the widest table compresses `c` chunks of
    /// 4 MiB beside its 2 MiB buffer within an eighth of the budget (one
    /// chunk a column even where that does not fit), and one more chunk a
    /// column would not fit. Four code columns under the default budget
    /// take seven chunks each (32 MiB a column); two cores take two.
    #[test]
    fn the_writer_share_holds_every_pipeline_on_64_cores() {
        let cores = ForcedCores::set(64);
        for (layout, indexes) in builds() {
            let columns = widest_table_columns(layout, &indexes);
            for memory in [DEFAULT_BUILD_MEMORY, plan(layout, &indexes).minimum()] {
                let share = memory / 8;
                let held = |chunks: u64| columns * (chunks * (4 << 20) + (2 << 20));
                let c = MemoryPlan::new(layout, &indexes, sizes(memory))
                    .unwrap()
                    .write_concurrency()
                    .get() as u64;
                let build = format!("{layout:?} {indexes:?} under {memory}: {c} chunks");
                assert!(c == 1 || held(c) <= share, "{build} overflow the share");
                assert!(c == 64 || held(c + 1) > share, "{build} leave room");
            }
        }
        let codes = plan(LayoutStrategy::Dictionary, &[]);
        assert_eq!(codes.write_concurrency().get(), 7);
        drop(cores);
        let _two = ForcedCores::set(2);
        assert_eq!(codes.write_concurrency().get(), 2);
    }
}
