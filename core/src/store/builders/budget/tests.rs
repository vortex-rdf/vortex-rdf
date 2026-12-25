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
/// pairs at 16 bytes, 128 runs' read buffers twice, one 16 MiB dictionary
/// window and the 5 MiB that training its symbol table takes, and four
/// root chunks of 100,000 rows of four 8-byte codes. It draws no training
/// sample.
#[test]
fn a_bare_reserve_is_its_parts() {
    let parts: u64 = (1 << 20) * (16 + 2)
        + (1 << 20) * 16
        + 2 * 128 * (8 << 10)
        + (16 << 20)
        + (5 << 20)
        + 4 * 100_000 * 4 * 8;
    let bare = plan(LayoutStrategy::Dictionary, &[]);
    assert_eq!(bare.reserve() - DEFAULT_BUILD_MEMORY / 8, parts);
}

/// A Default build without indexes reserves, beside the writer's share:
/// the quad spiller's run of 1,048,576 quads at 16 bytes and the ids its
/// sort ranks at 2 bytes a quad, 128 runs' read buffers twice, the block
/// store's 8 MiB cache and the training sample its table is trained on, 16
/// MiB of terms at 64 bytes a term beside them and the 65,537 keys of 24
/// bytes that drawing it holds twice over, and four root chunks of 100,000
/// rows of four 96-byte string cells.
#[test]
fn a_bare_string_layout_reserve_is_its_parts() {
    let parts: u64 = (1 << 20) * (16 + 2)
        + 2 * 128 * (8 << 10)
        + (8 << 20)
        + (16 << 20)
        + 65_536 * 64
        + 2 * 65_537 * 24
        + 4 * 100_000 * 4 * 96;
    let bare = plan(LayoutStrategy::Default, &[]);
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
