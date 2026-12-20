//! The string layouts' zone maps: a `Default` or `TypedObject` store keeps
//! one for each string column of its base and for the typed object's kind,
//! the same built in memory as read back from its file, constant columns
//! included; a map of other zones is none, an empty store keeps none, and a
//! value of the other kind makes no check.

use super::*;
use crate::zone_stats::quad_zones::QuadZones;
use crate::zone_stats::strings::StringZones;
use crate::zone_stats::zone_set::ColumnMap;
use vortex_array::scalar::Scalar;

/// A column's map as the tests compare it: a string map whole, an unsigned
/// one by its zones' bounds, rows per zone and rows.
#[derive(Debug, PartialEq)]
enum Shown<'a> {
    Terms(&'a StringZones),
    Codes {
        bounds: Vec<(u64, u64)>,
        zone_len: u64,
        rows: u64,
    },
}

/// The maps `zones` keeps beside its code columns', by column, in the
/// table's column order.
fn shown(zones: &QuadZones) -> Vec<(String, Shown<'_>)> {
    zones
        .others()
        .iter()
        .map(|(name, map)| {
            let map = match map {
                ColumnMap::Terms(zones) => Shown::Terms(zones),
                ColumnMap::Codes(zones) => Shown::Codes {
                    bounds: zones.zone_bounds_list(),
                    zone_len: zones.zone_len(),
                    rows: zones.row_count(),
                },
            };
            (name.to_string(), map)
        })
        .collect()
}

/// The columns of a `layout` base that keep such a map: every one of the
/// string layouts' but none of the Dictionary layout's codes.
fn mapped_columns(layout: LayoutStrategy) -> Vec<&'static str> {
    match layout {
        LayoutStrategy::Default => vec!["s", "p", "o", "g"],
        LayoutStrategy::TypedObject => crate::store::layouts::typed_object::COLUMNS.to_vec(),
        other => panic!("{other:?} keeps no string maps"),
    }
}

/// [`zone_quads`] of `graphs` under `layout`, built in memory, keeps the
/// maps the file it writes carries and a load reads: the same columns, the
/// same zones. Under `One`, the graph column is written as one constant,
/// with no zone table, and so are the typed object's kind (every object a
/// literal) and its datatype and language (null throughout): a load takes
/// their maps from the constant, as a build does from the rows.
async fn built_zones_match_the_written_file(layout: LayoutStrategy) {
    for graphs in [Graphs::One, Graphs::Stretches] {
        let built = built_store(zone_quads(graphs), layout, vec![]).await;
        let (_dir, path) = write_store_file(zone_quads(graphs), layout, vec![]).await;
        let read = VortexRdfStore::from_bytes(&std::fs::read(&path).unwrap())
            .await
            .unwrap();
        let built = shown(built.debug_base_zones().expect("an in-memory base"));
        let read = shown(read.debug_base_zones().expect("an in-memory base"));
        let names: Vec<&str> = built.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, mapped_columns(layout), "{layout:?}, {graphs:?}");
        assert_eq!(built, read, "{layout:?}, {graphs:?}");
    }
}

#[tokio::test]
async fn built_zones_match_the_written_file_default() {
    built_zones_match_the_written_file(LayoutStrategy::Default).await;
}

#[tokio::test]
async fn built_zones_match_the_written_file_typed_object() {
    built_zones_match_the_written_file(LayoutStrategy::TypedObject).await;
}

/// The bytes of a store file holding `base`, a string layout's quad rows,
/// with every column zoned every 7 rows: zones a foreign writer could
/// record, which no 8,192-row zone of an in-memory copy lines up with.
async fn seven_row_zoned_file(base: vortex_array::ArrayRef) -> Vec<u8> {
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use vortex_array::stream::ArrayStreamAdapter;
    use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex_layout::layouts::struct_::StructStrategy;
    use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy};

    let zoned = ZonedStrategy::new(
        ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()),
        FlatLayoutStrategy::default(),
        ZonedLayoutOptions {
            block_size: NonZeroUsize::new(7).unwrap(),
            ..Default::default()
        },
    );
    let primary = Arc::new(StructStrategy::new(
        Arc::new(FlatLayoutStrategy::default()),
        Arc::new(zoned),
    ));
    let dtype = base.dtype().clone();
    let mut bytes: Vec<u8> = Vec::new();
    crate::io::container::write_store(
        &crate::session::VORTEX_SESSION,
        &mut bytes,
        ArrayStreamAdapter::new(dtype, Box::pin(stream::iter([Ok(base)]))),
        primary,
        true,
        Vec::new(),
    )
    .await
    .unwrap();
    bytes
}

/// A Default file whose columns are zoned every 7 rows keeps no string
/// map once read: its zones would not line up with the base's. Its rows
/// still answer.
#[tokio::test]
async fn string_maps_of_other_zones_read_as_none() {
    let quads = modular_quads(100, 7, 5);
    let built = build_array::<SortedInMemoryBuilder>(
        quad_stream(quads.clone()),
        LayoutStrategy::Default,
        vec![],
    )
    .await
    .unwrap();
    let bytes = seven_row_zoned_file(built.array).await;
    let store = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    assert_eq!(
        shown(store.debug_base_zones().expect("an in-memory base")),
        []
    );
    let probe = Probe::new(None, Some(iri("p3")), None, None);
    let want = (0..quads.len()).filter(|i| i % 7 == 3).count();
    assert_eq!(store.count_probe(&probe).await.unwrap(), want);
}

/// An empty Default store builds, keeps no map beside its codes' and
/// counts no row for a bound pattern, built in memory and read back from
/// its file.
#[tokio::test]
async fn an_empty_string_store_answers_empty() {
    let probe = Probe::new(Some(iri_subject("s00")), None, None, None);
    let built = built_store(Vec::new(), LayoutStrategy::Default, vec![]).await;
    let (_dir, path) = write_store_file(Vec::new(), LayoutStrategy::Default, vec![]).await;
    let read = VortexRdfStore::from_bytes(&std::fs::read(&path).unwrap())
        .await
        .unwrap();
    for (how, store) in [("built", built), ("read", read)] {
        let zones = store.debug_base_zones().expect("an in-memory base");
        assert_eq!(shown(zones), [], "{how}");
        assert_eq!(store.count_probe(&probe).await.unwrap(), 0, "{how}");
    }
}

/// A value of the other kind makes no check: a string against a code
/// column's map (the Dictionary layout's `s`), a code against a string
/// column's (the Default layout's). Each makes one against a map of its
/// own kind.
#[tokio::test]
async fn values_of_the_other_kind_make_no_check() {
    let quads = modular_quads(100, 7, 5);
    let codes = built_store(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let terms = built_store(quads, LayoutStrategy::Default, vec![]).await;
    let codes = codes.debug_base_zones().expect("an in-memory base");
    let terms = terms.debug_base_zones().expect("an in-memory base");
    let (term, code) = (Scalar::from("<http://example.org/s00>"), Scalar::from(5u64));
    assert!(codes.eq_check(0, "s", &term).is_none(), "a string, codes");
    assert!(terms.eq_check(0, "s", &code).is_none(), "a code, strings");
    assert!(codes.eq_check(0, "s", &code).is_some(), "a code, codes");
    assert!(terms.eq_check(0, "s", &term).is_some(), "a string, strings");
}
