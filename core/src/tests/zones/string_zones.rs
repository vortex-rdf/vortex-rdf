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
    use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy};

    let zoned = ZonedStrategy::new(
        ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()),
        FlatLayoutStrategy::default(),
        ZonedLayoutOptions {
            block_size: NonZeroUsize::new(7).unwrap(),
            ..Default::default()
        },
    );
    file_written_with(base, std::sync::Arc::new(zoned)).await
}

/// The bytes of a store file holding `base`, a string layout's quad rows,
/// with every column written flat, as one segment with no zone table: a
/// layout a foreign writer could make.
async fn flat_columns_file(base: vortex_array::ArrayRef) -> Vec<u8> {
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;

    file_written_with(base, std::sync::Arc::new(FlatLayoutStrategy::default())).await
}

/// The bytes of a store file holding `base`, a string layout's quad rows,
/// each column written by `column`.
async fn file_written_with(
    base: vortex_array::ArrayRef,
    column: std::sync::Arc<dyn vortex_layout::LayoutStrategy>,
) -> Vec<u8> {
    use std::sync::Arc;
    use vortex_array::stream::ArrayStreamAdapter;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex_layout::layouts::struct_::StructStrategy;

    let primary = Arc::new(StructStrategy::new(
        Arc::new(FlatLayoutStrategy::default()),
        column,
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
/// map, loaded or read as a file: a map of zones of another length than
/// [`ZONE_ROWS`] reads as none, as its zones would not line up with the
/// base's. Its rows still answer: a load's count of `p3`, and a file
/// view's count of `p0` over more than one zone's rows, all of them, which
/// takes no zone whole.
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

    // Past one zone's rows a file filter of terms asks its zones; every
    // row holds `p0`, so each of its 7-row zones would be taken whole.
    let rows = ZONE_ROWS + 1;
    let built = build_array::<SortedInMemoryBuilder>(
        quad_stream(modular_quads(rows, 1, 5)),
        LayoutStrategy::Default,
        vec![],
    )
    .await
    .unwrap();
    let (_dir, path) = temp_store_file(&seven_row_zoned_file(built.array).await);
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let probe = Probe::new(None, Some(iri("p0")), None, None);
    let count = || async { file.count_probe(&probe).await.unwrap() };
    let (counted, rec) = zones_agree("a file of 7-row zones: (? p0 ? ?)", count).await;
    assert_eq!(counted, rows, "every row");
    assert_eq!(
        rec.count_where(|e| matches!(e, Event::SplitAllRows(_))),
        0,
        "no zone taken whole"
    );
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

/// The residual patterns a string layout's base answers on its zones: the
/// taxa's run, `link`'s rows in graph 1, `hub`'s rows in graph 2 (a prefix
/// search narrowed by the residual) and a lang-tagged literal no row holds.
fn string_residual_probes() -> Vec<(&'static str, Probe)> {
    let tagged = Literal::new_language_tagged_literal("Taxon", "en").unwrap();
    vec![
        (
            "(? type Taxon ?)",
            Probe::new(None, Some(iri("type")), Some(plain_literal("Taxon")), None),
        ),
        (
            "(? link ? g1)",
            Probe::new(None, Some(iri("link")), None, Some(iri_graph("g1"))),
        ),
        (
            "(hub ? ? g2)",
            Probe::new(Some(iri_subject("hub")), None, None, Some(iri_graph("g2"))),
        ),
        (
            "(? ? Taxon@en ?)",
            Probe::new(None, None, Some(Term::Literal(tagged)), None),
        ),
    ]
}

/// Each of [`string_residual_probes`] answers as the rows do on a `layout`
/// store of `Long` and `Stretches` graphs, zones on as off: its count, a
/// capped count, windows of 1 and 64 rows at its start, middle and end, and
/// every row, those of the quads its pattern binds ([`answers_hold`]).
async fn string_residuals_answer_as_rows_do(layout: LayoutStrategy) {
    for graphs in [Graphs::Long, Graphs::Stretches] {
        let quads = zone_quads(graphs);
        let store = built_store(quads.clone(), layout, vec![]).await;
        for (name, probe) in string_residual_probes() {
            let what = format!("{layout:?}, {graphs:?}: {name}");
            let (answers, _) = zones_agree(&what, || probe_answers(&store, &probe)).await;
            answers_hold(&what, &answers, bound_rows(&quads, &probe));
        }
    }
}

/// The quads of `quads` that `probe`'s pattern of terms binds, each shown
/// as [`quads_of`] shows a string layout's rows.
fn bound_rows(quads: &[Quad], probe: &Probe) -> Vec<String> {
    use crate::store::schema::Slot;

    fn binds<T: PartialEq>(slot: &Option<Slot<T>>, term: &T) -> bool {
        match slot {
            None => true,
            Some(Slot::Term(bound)) => bound == term,
            Some(Slot::Code(_)) => panic!("a pattern of terms binds no code"),
        }
    }
    quads
        .iter()
        .filter(|quad| {
            binds(&probe.subject, &quad.subject)
                && binds(&probe.predicate, &quad.predicate)
                && binds(&probe.object, &quad.object)
                && binds(&probe.graph, &quad.graph_name)
        })
        .map(ToString::to_string)
        .collect()
}

/// Asserts that `answers`, what [`probe_answers`] reads of a pattern, are
/// those of `bound`, the rows the pattern binds: its count and its count
/// capped from its middle, its rows (in any order), and each window the
/// rows of its own reach in that order.
fn answers_hold(what: &str, answers: &ProbeAnswers, mut bound: Vec<String>) {
    let n = bound.len();
    assert_eq!(answers.count, n, "{what}: its count");
    assert_eq!(
        answers.capped,
        100.min(n - n / 2),
        "{what}: its capped count"
    );
    assert_eq!(answers.rows.len(), n, "{what}: its rows");
    let mut rows = answers.rows.clone();
    rows.sort();
    bound.sort();
    assert!(rows == bound, "{what}: its rows are those it binds");
    // The windows `probe_answers` reads, in order: 1 and 64 rows from the
    // first, middle and last row, then every row from the middle on.
    let mut reads: Vec<(usize, Option<usize>)> = Vec::new();
    for offset in [0, n / 2, n.saturating_sub(1)] {
        reads.extend([(offset, Some(1)), (offset, Some(64))]);
    }
    reads.push((n / 2, None));
    assert_eq!(answers.windows.len(), reads.len(), "{what}: its windows");
    for (window, (offset, limit)) in answers.windows.iter().zip(reads) {
        let end = limit.map_or(n, |limit| (offset + limit).min(n));
        assert!(
            window[..] == answers.rows[offset..end],
            "{what}: a window of rows {offset}..{end} holds {} rows, not those",
            window.len()
        );
    }
}

#[tokio::test]
async fn string_residuals_answer_as_rows_do_default() {
    string_residuals_answer_as_rows_do(LayoutStrategy::Default).await;
}

#[tokio::test]
async fn string_residuals_answer_as_rows_do_typed_object() {
    string_residuals_answer_as_rows_do(LayoutStrategy::TypedObject).await;
}

/// `(? type "Taxon" ?)` on a `layout` store: the residual classes its
/// zones against the string maps (and `o_kind`'s, under `TypedObject`),
/// skips the zones of `hub`'s links, which sort first, takes the taxa's
/// whole zones uncompared and compares only the zone where the runs meet.
async fn string_residuals_skip_and_take_zones(layout: LayoutStrategy) {
    let store = built_store(zone_quads(Graphs::Long), layout, vec![]).await;
    let (ty, taxon) = (iri("type"), plain_literal("Taxon"));
    let read = || async {
        let view = store
            .match_pattern(None, Some(&ty), Some(&taxon), None)
            .await
            .unwrap();
        quads_of(&view).await
    };
    let (rows, rec) = zones_agree(&format!("{layout:?}: the taxa"), read).await;
    assert_eq!(rows.len(), RUN, "{layout:?}: the taxa");
    assert!(
        rec.count_where(|e| matches!(e, Event::ZonesClassed(_))) > 0,
        "{layout:?}: its zones classed"
    );
    let rows_of = |taken: bool| -> u64 {
        rec.rows(|e| match (e, taken) {
            (Event::ResidualZoneTaken(rows), true) | (Event::ResidualCompared(rows), false) => {
                Some(*rows)
            }
            _ => None,
        })
    };
    // The taxa are the base's last RUN rows; the zone holding the first of
    // them holds `hub`'s last links too.
    let first_whole = RUN.div_ceil(ZONE_ROWS) * ZONE_ROWS;
    assert_eq!(
        rows_of(true),
        (2 * RUN - first_whole) as u64,
        "{layout:?}: the taxa's whole zones"
    );
    assert_eq!(
        rows_of(false),
        ZONE_ROWS as u64,
        "{layout:?}: the zone where the runs meet"
    );
}

#[tokio::test]
async fn string_residuals_skip_and_take_zones_default() {
    string_residuals_skip_and_take_zones(LayoutStrategy::Default).await;
}

#[tokio::test]
async fn string_residuals_skip_and_take_zones_typed_object() {
    string_residuals_skip_and_take_zones(LayoutStrategy::TypedObject).await;
}

/// `(? type "Taxon" g1)` on a Default store with the copy index, built in
/// memory and read back from its file: the index serves the taxa's run and
/// checks its graph inside the run's component, on the component's string
/// graph map. A count reads the run's rows of only the two zones where
/// graph 1 meets graph 2, and every read answers as the rows do with zones
/// off.
#[tokio::test]
async fn string_index_runs_check_their_graph() {
    let quads = zone_quads(Graphs::Long);
    let indexes = IndexConfig::Copy.types();
    let built = built_store(quads.clone(), LayoutStrategy::Default, indexes.clone()).await;
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Default, indexes).await;
    let read = VortexRdfStore::from_bytes(&std::fs::read(&path).unwrap())
        .await
        .unwrap();
    let probe = Probe::new(
        None,
        Some(iri("type")),
        Some(plain_literal("Taxon")),
        Some(iri_graph("g1")),
    );
    // `index:posg` holds `link`'s run, then the taxa's (its rows RUN..2 *
    // RUN), graph 1 the first half of each: the zone holding the taxa's
    // first row holds `link`'s last rows too, of graph 2, and the zone
    // holding graph 1's last taxa, inside the run, holds graph 2's first.
    // Graph 1's other zones are taken whole, graph 2's skipped.
    let shared = (RUN.div_ceil(ZONE_ROWS) * ZONE_ROWS - RUN) as u64;
    for (how, store) in [("built", &built), ("read", &read)] {
        let what = format!("{how}: (? type Taxon g1)");
        let (answers, _) = zones_agree(&what, || probe_answers(store, &probe)).await;
        assert_eq!(answers.count, RUN / 2, "{how}: graph 1's taxa");
        let count = || async { store.count_probe(&probe).await.unwrap() };
        let (_, rec) = zones_agree(&what, count).await;
        let checked = rec.picked(|e| match e {
            Event::ComponentChecked(rows) => Some(*rows),
            _ => None,
        });
        assert_eq!(
            checked,
            [shared, ZONE_ROWS as u64],
            "{how}: the run's rows of the zones where the graphs meet"
        );
    }
}

/// `(? type "Taxon" ?)` on a `layout` store read as a file, through the
/// general match, answers as with zones off (its count, windows and rows),
/// and its count takes the taxa's whole zones without evaluating the filter
/// there (each term's zone check holds every row of them).
async fn string_files_take_whole_zones_unevaluated(layout: LayoutStrategy) {
    let key = ZoneFile::new(Graphs::Stretches, IndexConfig::NoIndex).layout(layout);
    let (_dir, path) = zone_file(key).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let probe = Probe::new(None, Some(iri("type")), Some(plain_literal("Taxon")), None);
    let what = format!("{layout:?} file: the taxa");
    let (answers, _) = zones_agree(&what, || probe_answers(&store, &probe)).await;
    assert_eq!(answers.count, RUN, "{what}");
    let count = || async { store.count_probe(&probe).await.unwrap() };
    let (_, rec) = zones_agree(&what, count).await;
    let taken = rec.rows(|e| match e {
        Event::SplitAllRows(rows) => Some(*rows),
        _ => None,
    });
    // The taxa are the file's last RUN rows; the zone holding the first of
    // them holds `hub`'s last links too.
    let first_whole = RUN.div_ceil(ZONE_ROWS) * ZONE_ROWS;
    assert_eq!(
        taken,
        (2 * RUN - first_whole) as u64,
        "{layout:?} file: the taxa's whole zones"
    );
}

#[tokio::test]
async fn string_files_take_whole_zones_unevaluated_default() {
    string_files_take_whole_zones_unevaluated(LayoutStrategy::Default).await;
}

#[tokio::test]
async fn string_files_take_whole_zones_unevaluated_typed_object() {
    string_files_take_whole_zones_unevaluated(LayoutStrategy::TypedObject).await;
}

/// A Default file of one graph writes its graph column as one constant,
/// with no zone table: read as a file, `(? ? ? g1)`'s count takes every
/// zone whole from the constant's map, and answers as with zones off.
#[tokio::test]
async fn constant_string_columns_take_every_zone() {
    let key = ZoneFile::new(Graphs::One, IndexConfig::NoIndex).layout(LayoutStrategy::Default);
    let (_dir, path) = zone_file(key).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let probe = Probe::new(None, None, None, Some(numbered_graph(1)));
    let count = || async { store.count_probe(&probe).await.unwrap() };
    let (rows, rec) = zones_agree("(? ? ? g1)", count).await;
    assert_eq!(rows, 2 * RUN, "every row");
    let taken = rec.rows(|e| match e {
        Event::SplitAllRows(rows) => Some(*rows),
        _ => None,
    });
    assert_eq!(taken, (2 * RUN) as u64, "every zone whole");
}

/// A store of more quads than one scan split holds (100,000 rows), all in
/// the default graph, writes its graph column as one constant, and under
/// `TypedObject` its kind, datatype and language too: a load maps each
/// from its constant all the same, as a build does from the rows, and a
/// file view's `(? ? ? default)` count takes every zone whole.
async fn long_constant_columns_keep_their_maps(layout: LayoutStrategy) {
    const QUADS: usize = 120_000;
    let quads = || crate::tests::modular_quads(QUADS, 3, 4);
    let built = built_store(quads(), layout, vec![]).await;
    let (_dir, path) = write_store_file(quads(), layout, vec![]).await;
    let read = VortexRdfStore::from_bytes(&std::fs::read(&path).unwrap())
        .await
        .unwrap();
    assert_eq!(
        shown(read.debug_base_zones().expect("an in-memory base")),
        shown(built.debug_base_zones().expect("an in-memory base")),
        "{layout:?}: a load keeps a build's maps"
    );
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let probe = Probe::new(None, None, None, Some(GraphName::DefaultGraph));
    let count = || async { file.count_probe(&probe).await.unwrap() };
    let (rows, rec) = zones_agree(&format!("{layout:?}: (? ? ? default)"), count).await;
    assert_eq!(rows, QUADS, "{layout:?}: every row");
    let taken = rec.rows(|e| match e {
        Event::SplitAllRows(rows) => Some(*rows),
        _ => None,
    });
    assert_eq!(taken, QUADS as u64, "{layout:?}: every zone whole");
}

#[tokio::test]
async fn long_constant_columns_keep_their_maps_default() {
    long_constant_columns_keep_their_maps(LayoutStrategy::Default).await;
}

#[tokio::test]
async fn long_constant_columns_keep_their_maps_typed_object() {
    long_constant_columns_keep_their_maps(LayoutStrategy::TypedObject).await;
}

/// A file whose string columns are written flat (a foreign writer's, with
/// no zone tables) leaves out every column whose one segment is too long to
/// be a constant's, unread: a count reads no zone map, and answers as with
/// zones off.
#[tokio::test]
async fn long_flat_string_columns_are_left_unread() {
    let built = build_array::<SortedInMemoryBuilder>(
        quad_stream(zone_quads(Graphs::Stretches)),
        LayoutStrategy::Default,
        vec![],
    )
    .await
    .unwrap();
    let (_dir, path) = temp_store_file(&flat_columns_file(built.array).await);
    let native = crate::tests::open_mapped(&path).await;
    let mapped: Vec<String> = native
        .quad_map_columns()
        .iter()
        .map(|(name, _)| name.to_string())
        .collect();
    assert_eq!(mapped, Vec::<String>::new(), "no column mapped");
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let probe = Probe::new(None, Some(iri("type")), Some(plain_literal("Taxon")), None);
    let count = || async { store.count_probe(&probe).await.unwrap() };
    let (rows, rec) = zones_agree("flat columns: the taxa", count).await;
    assert_eq!(rows, RUN, "the taxa");
    assert_eq!(rec.count(&Event::ZoneMapRead), 0, "no zone map read");
}

/// A read of terms whose rows to evaluate fit in one zone asks no zone, as
/// an in-memory residual's selection does: `(s00007 ? ? ?)` on a Default
/// file, narrowed to the one zone the subject's statistics allow, reads no
/// zone map and takes no zone whole, as on a Dictionary file, whose subject
/// probe locates the subject's rows.
#[tokio::test]
async fn point_reads_ask_no_every_row_zones() {
    for layout in [LayoutStrategy::Default, LayoutStrategy::Dictionary] {
        let key = ZoneFile::new(Graphs::Long, IndexConfig::NoIndex).layout(layout);
        let (_dir, path) = zone_file(key).await;
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        let probe = Probe::new(Some(iri_subject("s00007")), None, None, None);
        let count = || async { store.count_probe(&probe).await.unwrap() };
        let (rows, rec) = zones_agree(&format!("{layout:?}: (s00007 ? ? ?)"), count).await;
        assert_eq!(rows, 1, "{layout:?}: s00007's one quad");
        assert_eq!(
            rec.count(&Event::ZoneMapRead),
            0,
            "{layout:?}: no zone map read"
        );
        assert_eq!(
            rec.count_where(|e| matches!(e, Event::SplitAllRows(_))),
            0,
            "{layout:?}: no zone taken whole"
        );
    }
}
