use super::*;

/// A zone recording more values than the statistic's limit (a record no
/// store writes) stands on its bounds, as one its writer left null
/// does: the memo keeps at most `MAX_VALUES` pairs a zone.
#[test]
fn records_past_the_limit_stand_on_their_bounds() {
    use crate::zone_stats::value_counts::{state_dtype, state_of};
    use vortex_array::builders::builder_with_capacity_in;
    use vortex_array::memory::BufferAllocatorRef;

    let values: Vec<u64> = (0..1_000).collect();
    let mut counts = vec![1u32; 1_000];
    counts[0] = 8_192 - 999;
    let mut states = builder_with_capacity_in(&state_dtype(), 1, BufferAllocatorRef::static_ref());
    states.append_scalar(&state_of(&values, &counts)).unwrap();
    let zones = ColumnZones::from_bounds(
        vortex_buffer::buffer![0u64],
        vortex_buffer::buffer![999u64],
        8_192,
        8_192,
    )
    .unwrap()
    .with_recorded(states.finish())
    .unwrap();
    assert!(
        zones.recorded().unwrap()[0].is_none(),
        "a record past the limit"
    );
}
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_expr::stats::rewrite::BoundExpressionPruneExt as _;
use vortex_expr::{eq, lit, root};

/// Vortex's own zone map of zones with exact bounds `bounds`, `zone_len`
/// rows each but the last, `row_count` rows in all, and no nulls (the
/// statistic Vortex's satisfiers ask beside the bounds): the map its
/// scans prune with.
fn vortex_zone_map(
    bounds: &[(u64, u64)],
    zone_len: u64,
    row_count: u64,
) -> vortex_layout::layouts::zoned::zone_map::ZoneMap {
    use vortex_aggregates::null_count::NullCount;
    use vortex_array::IntoArray as _;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt as _, EmptyOptions};
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::validity::Validity;

    let column = |bound: fn(&(u64, u64)) -> u64| {
        let values: vortex_buffer::Buffer<u64> = bounds.iter().map(bound).collect();
        PrimitiveArray::new(values, Validity::AllValid).into_array()
    };
    let aggregates: Arc<[AggregateFnRef]> = exact_bound_aggregates()
        .iter()
        .cloned()
        .chain([NullCount.bind(EmptyOptions)])
        .collect();
    let names: Vec<String> = aggregates
        .iter()
        .map(|aggregate| aggregate.to_string())
        .collect();
    let table = StructArray::try_new(
        names.iter().map(String::as_str).collect::<Vec<_>>().into(),
        vec![column(|b| b.1), column(|b| b.0), column(|_| 0)],
        bounds.len(),
        Validity::NonNullable,
    )
    .unwrap();
    vortex_layout::layouts::zoned::zone_map::ZoneMap::try_new(
        DType::Primitive(PType::U64, Nullability::NonNullable),
        table,
        aggregates,
        zone_len,
        row_count,
    )
    .unwrap()
}

/// The zones [`ZONE_BOUNDS`] describe: codes below, inside, on and
/// above every zone's bounds, with a last zone of fewer rows.
const ZONE_BOUNDS: [(u64, u64); 6] = [(5, 5), (4, 5), (5, 6), (6, 7), (1, 3), (7, 7)];

/// The store's zone map of [`ZONE_BOUNDS`] beside Vortex's own.
fn zone_maps() -> (
    ColumnZones,
    vortex_layout::layouts::zoned::zone_map::ZoneMap,
) {
    let (zone_len, row_count) = (8_192, 6 * 8_192 - 100);
    let zones = ColumnZones::from_bounds(
        ZONE_BOUNDS.iter().map(|b| b.0).collect(),
        ZONE_BOUNDS.iter().map(|b| b.1).collect(),
        zone_len,
        row_count,
    )
    .unwrap();
    (zones, vortex_zone_map(&ZONE_BOUNDS, zone_len, row_count))
}

/// Vortex's own proofs of `predicate` over `map`'s zones: the zones its
/// falsifier holds on (no row passes), then those its satisfier holds
/// on (every row passes), `None` where Vortex has no such proof.
fn vortex_proofs(
    predicate: vortex_expr::Expression,
    map: &vortex_layout::layouts::zoned::zone_map::ZoneMap,
) -> (Option<vortex_mask::Mask>, Option<vortex_mask::Mask>) {
    let predicate = predicate
        .bind(&DType::Primitive(PType::U64, Nullability::NonNullable))
        .unwrap();
    let session = vortex_session::VortexSession::empty();
    let falsifier = predicate.falsify(&session).unwrap();
    let satisfier = predicate.satisfy(&session).unwrap();
    let prune = |proof: Option<_>| proof.map(|proof| map.prune(&proof, &VORTEX_SESSION).unwrap());
    (prune(falsifier), prune(satisfier))
}

/// Whether every code of `min..=max` is admitted.
fn every_code(codes: &ZoneCodes, min: u64, max: u64) -> bool {
    (min..=max).all(|code| codes.admits(code))
}

/// The bounds' rule of `x = c` ([`ColumnZones::holds`] of one code)
/// refutes a zone exactly where Vortex's own falsifier of `x = c` holds
/// on it, and proves it exactly where the zone's bounds are the code
/// alone, which is where Vortex's satisfier holds, for codes below,
/// inside, on and above every zone's bounds and at the top of the `u64`
/// range; the recorded values refute a zone whose bounds hold the code
/// but whose records lack it.
#[test]
fn eq_holds_matches_vortex_proofs() {
    let (zones, map) = zone_maps();
    for code in 0..=9u64 {
        let (refuted, satisfied) = vortex_proofs(eq(root(), lit(code)), &map);
        let refuted = refuted.expect("Vortex falsifies an equality");
        let satisfied = satisfied.expect("Vortex satisfies an equality");
        for (zone, &(min, max)) in ZONE_BOUNDS.iter().enumerate() {
            let held = zones.holds(zone as u64, &ZoneCodes::One(code));
            assert_eq!(
                held == Some(false),
                refuted.value(zone),
                "zone {zone}, code {code}: refuted"
            );
            assert_eq!(
                held == Some(true),
                min == code && max == code,
                "zone {zone}, code {code}: proved"
            );
            assert_eq!(
                held == Some(true),
                satisfied.value(zone),
                "zone {zone}, code {code}: satisfied"
            );
        }
    }
    let top = u64::MAX;
    assert_eq!(eq_on_bounds(top, top, top), Some(true));
    assert_eq!(eq_on_bounds(top - 1, top, top), None);
    assert_eq!(eq_on_bounds(top - 1, top - 1, top), Some(false));
    let recorded = recorded_zones(zones);
    let one = ZoneCodes::One;
    assert_eq!(
        recorded.holds(2, &one(5)),
        Some(false),
        "5 in the bounds, not the records"
    );
    assert_eq!(recorded.holds(4, &one(2)), Some(false));
    assert_eq!(
        recorded.holds(3, &one(6)),
        None,
        "a zone that recorded nothing"
    );
    assert_eq!(recorded.holds(1, &one(5)), None);
    assert_eq!(recorded.holds(0, &one(5)), Some(true));
}

/// [`ZONE_BOUNDS`]' zones with records of their values: zone 3 records
/// none.
fn recorded_zones(zones: ColumnZones) -> ColumnZones {
    zones
        .with_records(vec![
            Some(vec![(5, 8_192)].into()),
            Some(vec![(4, 8_000), (5, 192)].into()),
            Some(vec![(6, 8_192)].into()),
            None,
            Some(vec![(1, 4_000), (3, 4_192)].into()),
            Some(vec![(7, 8_092)].into()),
        ])
        .unwrap()
}

/// A set's rule refutes a zone exactly where Vortex's falsifier of the
/// `or` of its equalities holds on it, for every set of the codes below,
/// inside and above the zones' bounds; it proves a zone exactly where
/// the set holds every code of its bounds, wherever Vortex's satisfier
/// does and on bounds of more than one code, where Vortex has no proof.
#[test]
fn set_holds_matches_vortex_proofs() {
    let (zones, map) = zone_maps();
    for bits in 1u32..1 << 9 {
        let codes: vortex_buffer::Buffer<u64> =
            (0..9u64).filter(|code| bits >> code & 1 == 1).collect();
        let predicate =
            vortex_expr::or_collect(codes.iter().map(|&code| eq(root(), lit(code)))).unwrap();
        let (refuted, satisfied) = vortex_proofs(predicate, &map);
        let refuted = refuted.expect("Vortex falsifies an or of equalities");
        let satisfied = satisfied.expect("Vortex satisfies an or of equalities");
        let codes = ZoneCodes::Set(codes);
        for (zone, &(min, max)) in ZONE_BOUNDS.iter().enumerate() {
            let held = zones.holds(zone as u64, &codes);
            assert_eq!(
                held == Some(false),
                refuted.value(zone),
                "zone {zone}, {codes:?}: refuted"
            );
            assert_eq!(
                held == Some(true),
                every_code(&codes, min, max),
                "zone {zone}, {codes:?}: proved"
            );
            assert!(
                !satisfied.value(zone) || held == Some(true),
                "zone {zone}, {codes:?}: satisfied"
            );
        }
    }
}

/// A range's rule refutes a zone exactly where Vortex's falsifier of
/// `x >= lo and x < hi` holds on it, and proves it exactly where the
/// range spans its bounds, which is where Vortex's satisfier holds, for
/// every range of the codes below, inside and above the zones' bounds.
#[test]
fn range_holds_matches_vortex_proofs() {
    use vortex_expr::{and, gt_eq, lt};

    let (zones, map) = zone_maps();
    for lo in 0..=9u64 {
        for hi in lo + 1..=10 {
            let predicate = and(gt_eq(root(), lit(lo)), lt(root(), lit(hi)));
            let (refuted, satisfied) = vortex_proofs(predicate, &map);
            let refuted = refuted.expect("Vortex falsifies a range");
            let satisfied = satisfied.expect("Vortex satisfies a range");
            let codes = ZoneCodes::Range(lo..hi);
            for (zone, &(min, max)) in ZONE_BOUNDS.iter().enumerate() {
                let held = zones.holds(zone as u64, &codes);
                assert_eq!(
                    held == Some(false),
                    refuted.value(zone),
                    "zone {zone}, {lo}..{hi}: refuted"
                );
                assert_eq!(
                    held == Some(true),
                    every_code(&codes, min, max),
                    "zone {zone}, {lo}..{hi}: proved"
                );
                assert_eq!(
                    held == Some(true),
                    satisfied.value(zone),
                    "zone {zone}, {lo}..{hi}: satisfied"
                );
            }
        }
    }
}

/// A zone's records settle a set or a range its bounds leave open: none
/// where it recorded no admitted code, all where it recorded only
/// admitted ones; a zone that recorded nothing stays open. Its recorded
/// rows of a set are the rows of the admitted codes it recorded.
#[test]
fn records_settle_sets_and_ranges() {
    let (zones, _) = zone_maps();
    let recorded = recorded_zones(zones);
    let set = |codes: &[u64]| ZoneCodes::Set(codes.iter().copied().collect());
    assert_eq!(recorded.holds(1, &set(&[5, 6])), None);
    assert_eq!(recorded.holds(2, &set(&[5])), Some(false));
    assert_eq!(
        recorded.holds(4, &ZoneCodes::Range(2..3)),
        Some(false),
        "bounds 1..=3 leave 2 open, the records hold no 2"
    );
    assert_eq!(recorded.holds(4, &set(&[1, 3])), Some(true));
    assert_eq!(recorded.holds(3, &set(&[6])), None);
    assert_eq!(recorded.recorded_rows(1, &set(&[4, 5])), Some(8_192));
    assert_eq!(
        recorded.recorded_rows(1, &ZoneCodes::Range(5..9)),
        Some(192)
    );
    assert_eq!(recorded.recorded_rows(2, &set(&[5])), Some(0));
    assert_eq!(recorded.recorded_rows(3, &set(&[6])), None);
}

/// A zone table's recorded states as another writer of the statistic
/// could leave them: a zone whose lists differ in length, whose codes do
/// not ascend strictly, or whose counts do not sum to its rows reads as
/// unrecorded, as a zone past the limit does; well-formed zones read as
/// written, the last one by its own rows.
#[test]
fn malformed_records_read_as_unrecorded() {
    use crate::zone_stats::value_counts::{state_dtype, state_of as state};
    use vortex_array::builders::builder_with_capacity_in;
    use vortex_array::memory::BufferAllocatorRef;
    use vortex_array::scalar::Scalar;

    let written = [
        state(&[1, 3], &[5_000, 3_192]),
        state(&[1, 3], &[8_192]),
        state(&[3, 1], &[5_000, 3_192]),
        state(&[2, 2], &[5_000, 3_192]),
        state(&[1, 3], &[5_000, 3_000]),
        Scalar::null(state_dtype()),
        state(&[7], &[100]),
    ];
    let mut states = builder_with_capacity_in(
        &state_dtype(),
        written.len(),
        BufferAllocatorRef::static_ref(),
    );
    for zone in &written {
        states.append_scalar(zone).unwrap();
    }
    let zones = ColumnZones::from_bounds(
        vortex_buffer::buffer![1u64, 1, 1, 2, 1, 0, 7],
        vortex_buffer::buffer![3u64, 3, 3, 2, 3, 9, 7],
        8_192,
        6 * 8_192 + 100,
    )
    .unwrap()
    .with_recorded(states.finish())
    .unwrap();
    let recorded: Vec<Option<Vec<(u64, u32)>>> = zones
        .recorded()
        .unwrap()
        .iter()
        .map(|zone| zone.as_deref().map(<[_]>::to_vec))
        .collect();
    assert_eq!(
        recorded,
        [
            Some(vec![(1, 5_000), (3, 3_192)]),
            None,
            None,
            None,
            None,
            None,
            Some(vec![(7, 100)]),
        ]
    );
    assert_eq!(
        zones.recorded_rows(1, &ZoneCodes::One(3)),
        None,
        "unequal lists"
    );
    assert_eq!(
        zones.holds(2, &ZoneCodes::One(2)),
        None,
        "codes out of order"
    );
}

/// Crossed bounds, a minimum above the maximum, which no column's rows
/// hold, settle no code: not even one outside them is ruled out.
#[test]
fn crossed_bounds_settle_no_code() {
    for code in [1, 3, 5, 9, 12] {
        assert_eq!(eq_on_bounds(9, 3, code), None, "{code} on 9..=3");
    }
}

/// A zone whose minimum lies above its maximum, as no writer leaves one,
/// refuses its zone map, as zones that do not cover the rows do.
#[test]
fn a_zone_whose_bounds_cross_refuses_the_map() {
    let zones = ColumnZones::from_bounds(
        vortex_buffer::buffer![0u64, 9],
        vortex_buffer::buffer![5u64, 3],
        8_192,
        16_384,
    );
    let Err(err) = zones else {
        panic!("a zone holding codes 9..=3 is accepted");
    };
    assert!(
        matches!(err, crate::error::VortexRdfError::InvalidInput(_)),
        "{err}"
    );
}
