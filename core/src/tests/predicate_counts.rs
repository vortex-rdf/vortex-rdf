//! A Dictionary-layout store's per-predicate counts travel with its file, in
//! its optional `stats:predicates` child: every open reads them back, an open
//! skips a child it cannot trust, and every write counts the rows it writes,
//! a narrowed view's and a store's opened without counts included.

use std::collections::HashSet;
use std::num::NonZeroUsize;

use vortex_array::IntoArray;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::validity::Validity;

use super::*;
use crate::io::container::{self, StoreComponentDescriptor, StoreComponentRole};
use crate::io::write::built_stream_to_vortex_writer;
use crate::store::predicate_counts::PredicateStats;
use crate::store::{DistinctCountHint, RowCountHint};
use crate::{Keep, Probe, QuadColumn, Slot};

/// 240 quads of 40 subjects, six each, alternating predicates `p0` and `p1`
/// three quads at a time and cycling 13 objects: each predicate holds 120
/// quads, all 40 subjects and all 13 objects, so each count tells apart
/// from the others.
fn repeating_quads() -> Vec<Quad> {
    (0..240)
        .map(|i| {
            Quad::new(
                subject_node(i / 6, 2),
                iri(&format!("p{}", (i / 3) % 2)),
                plain_literal(&format!("o{}", i % 13)),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// The rows, distinct subjects and distinct objects of the quads of `quads`
/// that hold `p`, counted term by term.
fn counted(quads: &[Quad], p: &NamedNode) -> (usize, usize, usize) {
    let holding: Vec<&Quad> = quads.iter().filter(|q| &q.predicate == p).collect();
    let distinct = |term: fn(&Quad) -> String| {
        holding
            .iter()
            .map(|q| term(q))
            .collect::<HashSet<_>>()
            .len()
    };
    (
        holding.len(),
        distinct(|q| q.subject.to_string()),
        distinct(|q| q.object.to_string()),
    )
}

/// `store`'s view of `p` reports the counts `want` holds (rows, subjects,
/// objects), exactly: a match binding only the predicate over every base
/// row holds every quad with it, whatever answers the match. With no rows of
/// `p`, it reports no distinct count at all.
async fn assert_reports(
    store: &VortexRdfStore,
    p: &NamedNode,
    want: (usize, usize, usize),
    tag: &str,
) {
    let stats = matched_view(store, None, Some(p), None, None)
        .await
        .view_statistics();
    let (rows, subjects, objects) = want;
    if rows == 0 {
        assert_eq!(stats.distinct_counts, [None; 4], "{tag} {p}");
        return;
    }
    assert_eq!(
        (stats.rows, stats.distinct_counts),
        (
            RowCountHint::exact(rows),
            [
                Some(DistinctCountHint::exact(subjects)),
                None,
                Some(DistinctCountHint::exact(objects)),
                None
            ]
        ),
        "{tag} {p}"
    );
}

/// `store`'s view of `p` reports no distinct count.
async fn assert_reports_none(store: &VortexRdfStore, p: &NamedNode, tag: &str) {
    let view = matched_view(store, None, Some(p), None, None).await;
    assert_eq!(
        view.view_statistics().distinct_counts,
        [None; 4],
        "{tag} {p}"
    );
}

/// A Dictionary-layout file of `quads` as a writer that leaves the optional
/// counts out writes one: its rows, unstamped, and its dictionary, nothing
/// else.
pub(super) async fn file_without_counts(quads: &[Quad]) -> Vec<u8> {
    let parts = built_store(quads.to_vec(), LayoutStrategy::Dictionary, vec![])
        .await
        .to_serializable_parts()
        .await
        .unwrap();
    let dict = parts.dict.as_ref().unwrap().to_write().unwrap();
    unstamped_store_bytes(vec![parts.array], vec![dict]).await
}

/// A table of `u64` columns named `names`, one row per entry of `rows`.
fn u64_table(names: &[&str], rows: &[&[u64]]) -> vortex_array::ArrayRef {
    let column = |at: usize| {
        let values: Vec<u64> = rows.iter().map(|row| row[at]).collect();
        PrimitiveArray::new(vortex_buffer::Buffer::from(values), Validity::NonNullable).into_array()
    };
    StructArray::try_new(
        names.to_vec().into(),
        (0..names.len()).map(column).collect::<Vec<_>>(),
        rows.len(),
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

/// The write of a `stats:predicates` child holding `table`, at `version`,
/// required when `required`.
fn counts_child(
    table: vortex_array::ArrayRef,
    version: u32,
    required: bool,
) -> container::NativeComponentWrite {
    let descriptor = StoreComponentDescriptor {
        name: container::PREDICATE_COUNTS_NAME.into(),
        role: StoreComponentRole::Other,
        implementation: container::PREDICATE_COUNTS_IMPLEMENTATION.into(),
        version,
        required,
        sorted: true,
        bracketed_iris: false,
        sections: None,
        dtype: table.dtype().clone(),
        rules: Default::default(),
    };
    component_write(descriptor, vec![table], container::default_child_strategy())
}

/// The code `store`'s dictionary gives the IRI `<http://example.org/{name}>`.
async fn iri_code(store: &VortexRdfStore, name: &str) -> u64 {
    store
        .dict_reader()
        .unwrap()
        .encode(&format!("<http://example.org/{name}>"))
        .await
        .unwrap()
        .unwrap()
}

/// A file written without counts, as every file before them was, opens on
/// every path and reports no distinct count. Without an index, a
/// predicate's match is a filter or compare its count runs, if no read has,
/// the rows it tests bounding it until then.
#[tokio::test]
async fn a_file_without_counts_reports_none() {
    let (_dir, path) = temp_store_file(&file_without_counts(&repeating_quads()).await);
    for (open, store) in reopened_stores(&path).await {
        assert_eq!(store.size().await.unwrap(), 240, "{open}");
        for p in [iri("p0"), iri("p1")] {
            assert_reports_none(&store, &p, &format!("{open}")).await;
            let view = matched_view(&store, None, Some(&p), None, None).await;
            let stats = view.view_statistics();
            assert_eq!(
                stats.rows.exact.is_none(),
                stats.pending_filter,
                "{open} {p}"
            );
            let rec = Recorder::start();
            assert_eq!(view.size().await.unwrap(), 120, "{open} {p}");
            assert_eq!(
                rec.count_where(counts_rows) > 0,
                stats.pending_filter,
                "{open} {p}: counted by its filter"
            );
        }
    }
}

/// Whether `event` is work toward counting a view's rows: a compare of its
/// in-memory rows, a filter's evaluation over its file's splits or zones, a
/// scan or a stream of them.
pub(super) fn counts_rows(event: &Event) -> bool {
    matches!(
        event,
        Event::ResidualCompared(_)
            | Event::ResidualZoneTaken(_)
            | Event::ZonesClassed(_)
            | Event::ResidualSettled { .. }
            | Event::ResidualPiece(_)
            | Event::CompareSpread(_)
            | Event::SplitEvaluated
            | Event::SplitAllRows(_)
            | Event::SplitFilterRows(_)
            | Event::SplitConsumed(_)
            | Event::ZoneCounted(_)
            | Event::ZoneRecorded(_)
            | Event::ZoneMapRead
            | Event::RowScan
            | Event::FilteredScan
            | Event::MaskedRead(_)
            | Event::ChunkStream
    )
}

/// `quads`' Dictionary stores with `indexes`, beside their names: built in
/// memory, and every open of their file. Keep the `TempDir` alive for the
/// stores' lifetime.
async fn dictionary_stores(
    quads: &[Quad],
    indexes: Indexes,
) -> (tempfile::TempDir, Vec<(String, VortexRdfStore)>) {
    let layout = LayoutStrategy::Dictionary;
    let (dir, path) = write_store_file(quads.to_vec(), layout, indexes.clone()).await;
    let built = built_store(quads.to_vec(), layout, indexes).await;
    let mut stores = vec![("built in memory".to_owned(), built)];
    for (open, store) in reopened_stores(&path).await {
        stores.push((format!("{open}"), store));
    }
    (dir, stores)
}

/// Without an index, a match binding only a predicate holds every quad with
/// it, which the store's counts count: its statistics report them exactly,
/// its distinct subjects and objects with them, and every count of it
/// answers from them, reading no row, a probe's by term or by code alike
/// (a match small enough to compare when matched reads only that). Its
/// reads still read its rows.
#[tokio::test]
async fn a_predicate_alone_is_counted_by_its_counts() {
    let quads = repeating_quads();
    let (_dir, stores) = dictionary_stores(&quads, vec![]).await;
    for (open, store) in &stores {
        for name in ["p0", "p1"] {
            let p = iri(name);
            let tag = format!("{open} {p}");
            let (rows, subjects, objects) = counted(&quads, &p);
            let view = matched_view(store, None, Some(&p), None, None).await;
            let stats = view.view_statistics();
            assert_eq!(
                (stats.rows, stats.distinct_counts),
                (
                    RowCountHint::exact(rows),
                    [
                        Some(DistinctCountHint::exact(subjects)),
                        None,
                        Some(DistinctCountHint::exact(objects)),
                        None
                    ]
                ),
                "{tag}"
            );
            let pending = stats.pending_filter;

            let mut rec = Recorder::start();
            assert_eq!(view.size().await.unwrap(), rows, "{tag}: size");
            assert_eq!(view.size_capped(7).await.unwrap(), 7, "{tag}: capped");
            assert_eq!(
                view.size_capped(rows + 1).await.unwrap(),
                rows,
                "{tag}: capped past its rows"
            );
            assert!(view.exists().await.unwrap(), "{tag}: exists");
            assert_eq!(rec.take(), vec![], "{tag}: counted unread");

            let code = iri_code(store, name).await;
            let probes = [
                ("by term", Probe::new(None, Some(p.clone()), None, None)),
                (
                    "by code",
                    Probe::from_slots([None, Some(Slot::Code(code)), None, None]).unwrap(),
                ),
            ];
            for (how, probe) in probes {
                assert_eq!(
                    store.count_probe(&probe).await.unwrap(),
                    rows,
                    "{tag} {how}"
                );
                let windowed = probe.window(5, Some(1_000));
                assert_eq!(
                    store.count_probe(&windowed).await.unwrap(),
                    rows - 5,
                    "{tag} {how}: past an offset"
                );
                let read = rec.take().into_iter().filter(counts_rows).count();
                assert!(read == 0 || !pending, "{tag} {how}: {read} read");
            }
            assert_eq!(view.quads_vec().await.unwrap().len(), rows, "{tag}: read");
        }
    }
}

/// A match binding the predicate and a graph holds every quad with the
/// predicate when every base quad is in that graph, so the counts count it;
/// with quads in another graph too, they only bound it, and its count runs
/// its filter.
#[tokio::test]
async fn a_predicate_in_every_quads_graph_is_counted_by_its_counts() {
    let quads = repeating_quads();
    let p0 = iri("p0");
    let (_dir, stores) = dictionary_stores(&quads, vec![]).await;
    for (open, store) in &stores {
        let view = matched_view(store, None, Some(&p0), None, Some(&GraphName::DefaultGraph)).await;
        assert_eq!(
            view.view_statistics().rows,
            RowCountHint::exact(120),
            "{open}: the graph of every quad"
        );
        let rec = Recorder::start();
        assert_eq!(view.size().await.unwrap(), 120, "{open}");
        assert_eq!(rec.count_where(counts_rows), 0, "{open}: counted unread");
    }

    // Every other quad in `g1`.
    let g1 = iri_graph("g1");
    let graphed: Vec<Quad> = quads
        .iter()
        .enumerate()
        .map(|(i, quad)| {
            let graph = match i % 2 {
                0 => GraphName::DefaultGraph,
                _ => g1.clone(),
            };
            Quad::new(
                quad.subject.clone(),
                quad.predicate.clone(),
                quad.object.clone(),
                graph,
            )
        })
        .collect();
    let in_g1 = graphed
        .iter()
        .filter(|quad| quad.predicate == p0 && quad.graph_name == g1)
        .count();
    let (_dir, stores) = dictionary_stores(&graphed, vec![]).await;
    for (open, store) in &stores {
        let every_graph = matched_view(store, None, Some(&p0), None, None).await;
        assert_eq!(
            every_graph.view_statistics().rows,
            RowCountHint::exact(120),
            "{open}: the graph free"
        );
        let view = matched_view(store, None, Some(&p0), None, Some(&g1)).await;
        let stats = view.view_statistics();
        assert_eq!(
            stats.rows,
            match stats.pending_filter {
                true => RowCountHint::at_most(120),
                false => RowCountHint::exact(in_g1),
            },
            "{open}: a graph of some quads"
        );
        let rec = Recorder::start();
        assert_eq!(view.size().await.unwrap(), in_g1, "{open}");
        assert_eq!(
            rec.count_where(counts_rows) > 0,
            stats.pending_filter,
            "{open}: counted by its filter"
        );
    }
}

/// On a file without an index, a predicate's match keeps the filter its
/// zone statistics leave, over the zones that may hold the predicate, and
/// the counts count it: `p0`, beside `p1` in the first of three zones and
/// in no other, narrows to that zone and counts unread.
#[tokio::test]
async fn a_predicates_match_the_zones_narrow_is_counted_by_its_counts() {
    let zone = crate::zone_stats::zone_map::ZONE_ROWS;
    let quads: Vec<Quad> = (0..3 * zone)
        .map(|i| {
            let p = match i < zone && i % 2 == 0 {
                true => "p0",
                false => "p1",
            };
            Quad::new(
                subject_node(i, 5),
                iri(p),
                plain_literal("o"),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let p0 = iri("p0");
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let view = matched_view(&store, None, Some(&p0), None, None).await;
    let stats = view.view_statistics();
    assert_eq!(
        (stats.selection, stats.pending_filter, stats.rows),
        (SelectionKind::Range, true, RowCountHint::exact(zone / 2)),
        "the first zone, its filter left"
    );
    let rec = Recorder::start();
    assert_eq!(view.size().await.unwrap(), zone / 2, "size");
    let probe = Probe::new(None, Some(p0.clone()), None, None);
    assert_eq!(store.count_probe(&probe).await.unwrap(), zone / 2, "probed");
    assert_eq!(rec.count_where(counts_rows), 0, "counted unread");
    assert_eq!(view.quads_vec().await.unwrap().len(), zone / 2, "read");
}

/// A view narrowing a predicate's match holds some of its quads: a window,
/// a keep, a partition and a chained match each count their own rows, which
/// the predicate's counts only bound.
#[tokio::test]
async fn a_view_narrowing_a_predicates_match_counts_its_own_rows() {
    let quads = repeating_quads();
    let p0 = iri("p0");
    let (_dir, stores) = dictionary_stores(&quads, vec![]).await;
    for (open, store) in &stores {
        let view = matched_view(store, None, Some(&p0), None, None).await;
        let o3 = store
            .dict_reader()
            .unwrap()
            .encode(&plain_literal("o3").to_string())
            .await
            .unwrap()
            .unwrap();
        let cut = [
            ("a window", view.window(5, 40).await.unwrap()),
            (
                "a keep",
                view.keep(QuadColumn::O, &Keep::set([o3])).await.unwrap(),
            ),
            (
                "a chained match",
                matched_view(&view, None, None, Some(&plain_literal("o3")), None).await,
            ),
        ];
        let partitions = view
            .partitions(NonZeroUsize::new(2).unwrap())
            .await
            .unwrap();
        let parts = partitions.iter().map(|part| ("a partition", part));
        for (name, part) in cut.iter().map(|(name, part)| (*name, part)).chain(parts) {
            let tag = format!("{open} {name}");
            // Described and counted before any read runs what waits on it.
            let stats = part.view_statistics();
            let size = part.size().await.unwrap();
            let held = part.quads_vec().await.unwrap().len();
            assert_eq!(size, held, "{tag}: size");
            if name != "a partition" {
                assert!(held < 120, "{tag}: narrowed, {held} rows");
            }
            assert!(stats.rows.upper_bound >= held, "{tag}: {:?}", stats.rows);
            assert!(
                stats.rows.exact.is_none_or(|rows| rows == held),
                "{tag}: {:?}",
                stats.rows
            );
        }
    }
}

/// The predicate matched again on a view narrowing its match holds that
/// view's rows, not every quad with it: rematched on a window, a keep and a
/// partition, served by an index or not, it counts their rows, which the
/// predicate's counts only bound.
#[tokio::test]
async fn a_predicate_matched_again_on_a_narrowed_view_counts_its_rows() {
    let quads = repeating_quads();
    let p0 = iri("p0");
    for config in IndexConfig::ALL {
        let (_dir, stores) = dictionary_stores(&quads, config.types()).await;
        for (open, store) in &stores {
            let view = matched_view(store, None, Some(&p0), None, None).await;
            let dict = store.dict_reader().unwrap();
            let o3 = dict.encode(&plain_literal("o3").to_string()).await;
            let o3 = o3.unwrap().unwrap();
            let mut narrowed = vec![
                ("a window", view.window(5, 40).await.unwrap()),
                (
                    "a keep",
                    view.keep(QuadColumn::O, &Keep::set([o3])).await.unwrap(),
                ),
            ];
            let parts = view.partitions(NonZeroUsize::new(2).unwrap()).await;
            narrowed.extend(parts.unwrap().into_iter().map(|part| ("a partition", part)));
            for (name, part) in &narrowed {
                let tag = format!("{} {open} {name}", config.name());
                // Matched, described and counted before any read of either.
                let again = matched_view(part, None, Some(&p0), None, None).await;
                let rows = again.view_statistics().rows;
                let size = again.size().await.unwrap();
                let capped = again.size_capped(usize::MAX).await.unwrap();
                let held = part.quads_vec().await.unwrap().len();
                assert!(held < 120, "{tag}: narrowed, {held} rows");
                assert_eq!(again.quads_vec().await.unwrap().len(), held, "{tag}: read");
                assert_eq!((size, capped), (held, held), "{tag}: counted");
                assert!(rows.exact.is_none_or(|n| n == held), "{tag}: {rows:?}");
            }
        }
    }
}

/// A match an index answers is counted by its run, not by the predicate's
/// counts, which an open trusts past the checks it makes: with counts that
/// sum right but give `p0` 100 of its 120 quads, an index's view of `p0`
/// counts 120, served or, on file, a reference run read in base order.
/// Without an index the counts count a view whose filter is still to run,
/// the mapped file's, as
/// [file-format.md §10](../../../docs/file-format.md#10-what-a-file-must-satisfy)
/// lets a wrong count, but not one compared as it matched, as this small
/// store is in memory; every read returns every quad.
#[tokio::test]
async fn a_predicate_an_index_answers_is_counted_by_its_run() {
    let quads = repeating_quads();
    let p0 = iri("p0");
    for config in IndexConfig::ALL {
        let built = built_store(quads.clone(), LayoutStrategy::Dictionary, config.types()).await;
        let (c0, c1) = (iri_code(&built, "p0").await, iri_code(&built, "p1").await);
        let columns = ["p", "rows", "subjects", "objects"];
        let table = u64_table(&columns, &[&[c0, 100, 40, 13], &[c1, 140, 40, 13]]);
        let wrong = PredicateStats::from_array(table).unwrap().unwrap();
        let mut parts = built.to_serializable_parts().await.unwrap();
        parts.predicate_stats = Some(std::sync::Arc::new(wrong));
        let mut bytes = Vec::new();
        built_stream_to_vortex_writer(parts.into_stream().unwrap(), &mut bytes)
            .await
            .unwrap();
        let (_dir, path) = temp_store_file(&bytes);
        let probe = Probe::new(None, Some(p0.clone()), None, None);
        for (open, store) in reopened_stores(&path).await {
            let tag = format!("{} {open}", config.name());
            let counted = match (config, open) {
                (IndexConfig::NoIndex, Open::Mapped) => 100,
                _ => 120,
            };
            let view = matched_view(&store, None, Some(&p0), None, None).await;
            let rows = view.view_statistics().rows;
            assert!(rows.exact.is_none_or(|n| n == counted), "{tag}: {rows:?}");
            assert_eq!(view.size().await.unwrap(), counted, "{tag}: size");
            let capped = view.size_capped(usize::MAX).await.unwrap();
            assert_eq!(capped, counted, "{tag}: capped");
            let probed = store.count_probe(&probe).await.unwrap();
            assert_eq!(probed, counted, "{tag}: probed");
            assert_eq!(view.quads_vec().await.unwrap().len(), 120, "{tag}: read");
        }
    }
}

/// Every open of a file with counts reports them, and writes them back with
/// its bytes: the mapped store copies its file, the others write their rows,
/// whatever index children sit beside them.
#[tokio::test]
async fn every_open_reads_its_counts_and_writes_them_back() {
    let quads = repeating_quads();
    for index in IndexConfig::ALL {
        let (_dir, path) =
            write_store_file(quads.clone(), LayoutStrategy::Dictionary, index.types()).await;
        for (open, store) in reopened_stores(&path).await {
            let written = VortexRdfStore::from_bytes(&store.to_bytes().await.unwrap())
                .await
                .unwrap();
            for p in [iri("p0"), iri("p1")] {
                let want = counted(&quads, &p);
                let tag = format!("{}/{open}", index.name());
                assert_reports(&store, &p, want, &tag).await;
                assert_reports(&written, &p, want, &format!("{tag}, written back")).await;
            }
        }
    }
}

/// An open skips a counts child it cannot trust and reports no distinct
/// count, as for a file without one: a child of another shape, of a newer
/// version, whose counts break a writer's invariants, or that counts other
/// rows than the file holds. A child at this version opens, required or
/// not. A newer child marked required is refused, as every required
/// component this version cannot interpret is.
#[tokio::test]
async fn an_open_skips_counts_it_cannot_trust() {
    let quads = repeating_quads();
    let store = built_store(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let parts = store.to_serializable_parts().await.unwrap();
    let (p0, p1) = (iri_code(&store, "p0").await, iri_code(&store, "p1").await);
    let columns = ["p", "rows", "subjects", "objects"];
    let table = |p0_counts: [u64; 3]| {
        let [rows, subjects, objects] = p0_counts;
        u64_table(
            &columns,
            &[&[p0, rows, subjects, objects], &[p1, 120, 40, 13]],
        )
    };
    let version = container::PREDICATE_COUNTS_VERSION;
    let file = |child: container::NativeComponentWrite| {
        let dict = parts.dict.as_ref().unwrap().to_write().unwrap();
        unstamped_store_bytes(vec![parts.array.clone()], vec![dict, child])
    };

    let trusted = [
        (
            "this version",
            counts_child(table([120, 40, 13]), version, false),
        ),
        (
            "required",
            counts_child(table([120, 40, 13]), version, true),
        ),
    ];
    for (case, child) in trusted {
        let (_dir, path) = temp_store_file(&file(child).await);
        for (open, store) in reopened_stores(&path).await {
            for p in [iri("p0"), iri("p1")] {
                let tag = format!("{case}, {open}");
                assert_reports(&store, &p, counted(&quads, &p), &tag).await;
            }
        }
    }

    let untrusted = [
        (
            "another shape",
            counts_child(
                u64_table(&columns[..3], &[&[p0, 120, 40], &[p1, 120, 40]]),
                version,
                false,
            ),
        ),
        (
            "a newer version",
            counts_child(table([120, 40, 13]), version + 1, false),
        ),
        (
            "subjects past their rows",
            counts_child(table([120, 121, 13]), version, false),
        ),
        (
            "other rows",
            counts_child(table([119, 40, 13]), version, false),
        ),
    ];
    for (case, child) in untrusted {
        let (_dir, path) = temp_store_file(&file(child).await);
        for (open, store) in reopened_stores(&path).await {
            assert_eq!(store.size().await.unwrap(), 240, "{case}, {open}");
            for p in [iri("p0"), iri("p1")] {
                assert_reports_none(&store, &p, &format!("{case}, {open}")).await;
            }
        }
    }

    let refused = file(counts_child(table([120, 40, 13]), version + 1, true)).await;
    let (_dir, path) = temp_store_file(&refused);
    for open in Open::FILE {
        let err = open.open(&path).await.err();
        assert!(
            err.as_ref().is_some_and(|err| err
                .to_string()
                .contains("required component this version cannot interpret")),
            "{open}: {err:?}"
        );
    }
}

/// The counts count codes, so only a Dictionary-layout file's roster reads
/// them: beside string columns, a counts child is left unread.
#[tokio::test]
async fn counts_beside_string_columns_are_left_unread() {
    let quads = repeating_quads();
    let raws: Vec<crate::store::RawQuad> =
        quads.iter().map(crate::store::RawQuad::from_quad).collect();
    let strings =
        crate::store::builders::build_struct_array(&raws, LayoutStrategy::Default, false).unwrap();
    let table = u64_table(&["p", "rows", "subjects", "objects"], &[&[1, 240, 40, 13]]);
    let child = || counts_child(table.clone(), container::PREDICATE_COUNTS_VERSION, false);

    let (_dir, path) = temp_store_file(&unstamped_store_bytes(vec![strings], vec![child()]).await);
    assert!(
        open_mapped(&path)
            .await
            .predicate_counts_reader()
            .unwrap()
            .is_none()
    );

    let (_codes_dir, codes_path) =
        write_store_file(quads, LayoutStrategy::Dictionary, vec![]).await;
    assert!(
        open_mapped(&codes_path)
            .await
            .predicate_counts_reader()
            .unwrap()
            .is_some(),
        "a Dictionary-layout file's counts are read"
    );
}

/// A narrowed view writes the counts of its own rows, which its file reads
/// back: a window, a predicate's view its index serves, an object's view,
/// and a store opened from a file without counts. A file written out of
/// subject order counts its predicates as a file in order does.
#[tokio::test]
async fn a_written_view_counts_its_own_rows() {
    let quads = repeating_quads();
    let store = built_store(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let copy = built_store(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let views = [
        ("a window", store.window(20, 70).await.unwrap()),
        (
            "a served predicate",
            matched_view(&copy, None, Some(&iri("p0")), None, None).await,
        ),
        (
            "an object",
            matched_view(&store, None, None, Some(&plain_literal("o3")), None).await,
        ),
        (
            "a store without counts",
            VortexRdfStore::from_bytes(&file_without_counts(&quads).await)
                .await
                .unwrap(),
        ),
    ];
    for (name, view) in views {
        let held = view.quads_vec().await.unwrap();
        let written = VortexRdfStore::from_bytes(&view.to_bytes().await.unwrap())
            .await
            .unwrap();
        for p in [iri("p0"), iri("p1")] {
            assert_reports(&written, &p, counted(&held, &p), name).await;
        }
    }

    let (_dir, path) = write_unsorted_store_file(&quads, 100).await;
    for (open, store) in reopened_stores(&path).await {
        for p in [iri("p0"), iri("p1")] {
            let tag = format!("out of subject order, {open}");
            assert_reports(&store, &p, counted(&quads, &p), &tag).await;
        }
    }
}

/// `n` quads in `(s, p, o, g)` order over few terms (a subject for each
/// hundred quads, a hundred objects, three predicates), so their codes, not
/// their dictionary, set a build's peak.
fn dense_raws(n: usize) -> Vec<crate::store::RawQuad> {
    let mut raws: Vec<_> = (0..n)
        .map(|i| {
            crate::store::RawQuad::from_quad(&Quad::new(
                iri(&format!("s{:06}", i / 100)),
                iri(&format!("p{}", i % 3)),
                iri(&format!("o{:03}", i % 100)),
                GraphName::DefaultGraph,
            ))
        })
        .collect();
    raws.sort();
    raws
}

#[test]
fn counting_raises_no_peak_of_an_in_memory_build() {
    use crate::store::builders::{build_components, build_parts_from_raws};
    use crate::store::indexes::IndexInput;
    use crate::store::layouts::dictionary::ingest::{InterningQuadBuilder, finish_interned};
    use crate::store::layouts::dictionary::{TermDictionary, build_code_chunk, encode_quads};
    use crate::tests::heap::peak_growth;

    let raws = dense_raws(60_000);
    // The predicate counts, a few dozen bytes, and the allocator's rounding.
    let slack = 64 * 1024;
    // The first build sets up what the process keeps (a pool's threads, a
    // table it fills once): build once before metering, so every metered
    // build starts from the same, settled process.
    build_parts_from_raws(&raws, LayoutStrategy::Dictionary, &[]).unwrap();

    // The sorted builder, against its stages without the count.
    let (_, built) =
        peak_growth(|| build_parts_from_raws(&raws, LayoutStrategy::Dictionary, &[]).unwrap());
    let (_, stages) = peak_growth(|| {
        let (dict, code_map) = TermDictionary::from_quads_with_map(&raws).unwrap();
        let codes = encode_quads(&raws, &code_map).unwrap().sorted();
        let array = build_code_chunk(&codes, 0..raws.len(), true).unwrap();
        let components = build_components(&[], IndexInput::Codes(&codes)).unwrap();
        (dict, array, components)
    });
    assert!(
        built <= stages + slack,
        "the sorted build peaked {built} bytes up, its stages {stages}"
    );

    // The interning builder, against its stages without the count.
    let interned = || {
        let mut interner = InterningQuadBuilder::new();
        for raw in &raws {
            interner.push(raw.clone());
        }
        interner
    };
    let interner = interned();
    let (_, built) = peak_growth(move || finish_interned(interner, &vec![]).unwrap());
    let interner = interned();
    let (_, stages) = peak_growth(move || {
        let (dict, codes) = interner.finish().unwrap();
        let array = build_code_chunk(&codes, 0..codes.s.len(), true).unwrap();
        let components = build_components(&[], IndexInput::Codes(&codes)).unwrap();
        (dict, array, components)
    });
    assert!(
        built <= stages + slack,
        "the interning build peaked {built} bytes up, its stages {stages}"
    );
}
