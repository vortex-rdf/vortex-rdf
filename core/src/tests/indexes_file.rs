//! Secondary indexes on file-backed stores: tombstoning over a file, the
//! copy family's served reads by layout, run location through
//! dictionary-coded index children, and the reference family's file
//! resolution.

use super::indexes::{ServeExpectations, copy_index_script_dataset, run_copy_index_serving_script};
use super::matching::{above_gate_quads, run_subject_range_then_index_routing_above_gate};
use super::*;
use crate::store::test_hooks::ForcedPointCap;

/// A point-read cap the reference tests force, below their fixtures' 300-row
/// runs, so that their windows take the scan past the cap as well as the
/// point reads within it: the production cap
/// ([`LOCATED_POINT_READ_MAX_ROWS`](crate::store::view::selection::LOCATED_POINT_READ_MAX_ROWS))
/// is wider than any of their runs.
pub(super) const NARROW_CAP: usize = 256;

// ─── Deletes over a file ───────────────────────────────────────────────

/// A file's rows are tombstoned in place too, so deleting from a file-backed
/// store keeps its secondary indexes usable and never rewrites the file —
/// covering both the index-resolved delete path and the filter-scan one.
#[tokio::test]
async fn test_file_backed_delete_keeps_indexes() {
    let (_dir, path) = write_store_file(
        modular_quads(12, 2, 3),
        LayoutStrategy::Default,
        vec![IndexType::SecondaryByReference],
    )
    .await;

    let store = VortexRdfStore::from_file(&path).await.unwrap();

    // Index-resolved delete: "object 0" is indexed, so this resolves to
    // exact file row ids (i = 0, 3, 6, 9) without a filter scan.
    let object0 = plain_literal("object 0");
    let after = store
        .delete_matching(None, None, Some(&object0), None)
        .await
        .unwrap();
    assert_eq!(after.size().await.unwrap(), 8);
    assert_eq!(
        after.indexes(),
        &vec![IndexType::SecondaryByReference],
        "tombstoning a file row must not invalidate its index"
    );
    // The source view is untouched — it still sees all 12.
    assert_eq!(store.size().await.unwrap(), 12);

    // The index still routes the lookup after the delete, and the
    // tombstoned rows must not come back.
    assert_eq!(
        matched_size(&after, None, None, Some(&object0), None).await,
        0
    );
    // Predicate p0 (i even: 0,2,4,6,8,10) had rows 0 and 6 tombstoned.
    let p0 = iri("p0");
    let by_p0 = matched_view(&after, None, Some(&p0), None, None).await;
    assert_eq!(by_p0.size().await.unwrap(), 4);
    assert_eq!(by_p0.quads().count().await, 4);

    // Filter-scan delete: a subject isn't index-resolved, so this exercises
    // the pruning + filter evaluation path that resolves the doomed rows.
    let s05 = iri_subject("s05");
    let after2 = after
        .delete_matching(Some(&s05), None, None, None)
        .await
        .unwrap();
    assert_eq!(after2.size().await.unwrap(), 7);
    // s05 is object "object 2" (5 % 3); that lookup now returns one fewer.
    let object2 = plain_literal("object 2");
    assert_eq!(
        matched_size(&after2, None, None, Some(&object2), None).await,
        3,
    );

    // A sort-only compaction reclaims every tombstone and drops the index.
    let compacted = after2.compact_with_indexes(vec![]).await.unwrap();
    assert_eq!(compacted.size().await.unwrap(), 7);
    assert!(compacted.indexes().is_empty());
    assert_eq!(compacted.quads().count().await, 7);
}

// ─── SecondaryByCopy on a file ─────────────────────────────────────────

/// The copy index's serving script over a file of `layout`. A residual
/// graph constraint rides the copy-served scan's filter, so the plan is kept
/// on every layout; what `located` changes is when the ids resolve: a
/// located run (sorted dictionary-code copies) point-reads its small runs'
/// ids at match time and proves an empty run there, an unlocated one leaves
/// the rid scan pending until a consumer needs it.
///
/// Graph-bound patterns first: a bound predicate, or predicate and object,
/// with a graph is still served by the copy family, the graph riding the
/// plan's filter instead of a located range; unknown graphs and tombstones
/// inside a served graph run answer exactly.
async fn run_copy_index_file_test(layout: LayoutStrategy, located: bool) {
    let (quads, graphs) = copy_index_script_dataset();
    let (_dir, path) =
        write_store_file(quads.clone(), layout, vec![IndexType::SecondaryByCopy]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();

    // Predicate and graph (the serving script asserts the rest of this
    // shape): the graph is never one of the keys a copy is searched by (it is
    // the last key of both orders), so the plan filters the child instead of
    // reading a located run.
    let p1 = iri("p1");
    let by_pg = matched_view(&store, None, Some(&p1), None, Some(&graphs[1])).await;
    assert_eq!(
        by_pg.debug_serve_row_range(),
        None,
        "a graph term keeps the located run off the plan"
    );

    // Predicate, object and graph: i ≡ 1 (mod 15) in g0 (even i) → 16.
    let o1 = plain_literal("o1");
    let by_pog = matched_view(&store, None, Some(&p1), Some(&o1), Some(&graphs[0])).await;
    assert_eq!(served_component(&by_pog), Some("index:posg"));
    assert_eq!(by_pog.debug_serve_row_range(), None);
    assert_eq!(selection_pending(&by_pog), !located);
    assert_eq!(by_pog.size().await.unwrap(), 1);
    assert_eq!(
        view_strings(&by_pog).await,
        expected_strings(&quads, |i| i % 15 == 1 && i % 2 == 0)
    );

    // A graph the store never saw matches nothing.
    let unknown = iri_graph("nope");
    let none = matched_view(&store, None, Some(&p1), None, Some(&unknown)).await;
    assert_eq!(none.size().await.unwrap(), 0);
    assert_eq!(view_strings(&none).await, Vec::<String>::new());

    // A tombstone inside the served graph run leaves it.
    let deleted = store.delete_quad(&quads[7]).await.unwrap();
    let after = matched_view(&deleted, None, Some(&p1), None, Some(&graphs[1])).await;
    assert_eq!(served_component(&after), Some("index:posg"));
    assert_eq!(after.size().await.unwrap(), 4);
    assert_eq!(
        view_strings(&after).await,
        expected_strings(&quads, |i| i % 3 == 1 && i % 2 == 1 && i != 7)
    );

    // A located run inside the point-read cap is read point by point through
    // the component's chunk probes, with no row scan; an unlocated one scans
    // the child under the plan's filter.
    {
        let by_p = matched_view(&store, None, Some(&p1), None, None).await;
        assert_eq!(by_p.debug_serve_row_range().is_some(), located);
        let rec = Recorder::start();
        assert_eq!(
            view_strings(&by_p).await,
            expected_strings(&quads, |i| i % 3 == 1)
        );
        assert_eq!(rec.count(&Event::RowScan) > 0, !located, "{layout:?}");
    }

    run_copy_index_serving_script(
        store,
        &quads,
        &graphs,
        ServeExpectations {
            served_pending: !located,
            residual_graph_served: true,
            never_predicate_pending: !located,
        },
    )
    .await;
}

/// A match reads a located run's row ids at once only up to 256 rows, as it
/// reads them whether or not a consumer needs them (a served read, a window
/// or a count reads none): a 300-row run, within the reads of located rows'
/// cap, stays deferred, and a 200-row one is read.
#[tokio::test]
async fn test_copy_index_file_match_reads_ids_of_runs_up_to_256_rows() {
    for (rows, eager) in [(600, true), (900, false)] {
        let quads = modular_quads(rows, 3, 7);
        let (_dir, path) = write_store_file(
            quads.clone(),
            LayoutStrategy::Dictionary,
            vec![IndexType::SecondaryByCopy],
        )
        .await;
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        let by_p = matched_view(&store, None, Some(&iri("p1")), None, None).await;
        assert_eq!(served_component(&by_p), Some("index:posg"), "{rows}");
        assert!(by_p.debug_serve_row_range().is_some(), "{rows}: located");
        assert_eq!(selection_pending(&by_p), !eager, "{rows}: ids deferred");
        assert_eq!(by_p.size().await.unwrap(), rows / 3, "{rows}");
        assert_eq!(
            view_strings(&by_p).await,
            expected_strings(&quads, |i| i % 3 == 1),
            "{rows}"
        );
    }
}

/// A located run wider than the point-read cap keeps the deferred contract:
/// the rid scan stays pending until a consumer needs the selection, and the
/// served stream reads the run by range in several row-count splits — one
/// decoded chunk each — agreeing row for row with the primary read,
/// tombstones inside the run included.
#[tokio::test]
async fn test_copy_index_file_serving_wide_located_run_stays_pending() {
    // 10,000 rows per predicate: several served splits on any host (the
    // split policy floors at 1,024 rows), with the child's lead run longer
    // than the writer's first 8,192-row block, so its `p` column stays a
    // plain flat leaf (the dictionary-coded shape has its own test below).
    let quads = graph_modular_quads(30_000, 5, 3, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();

    let p1 = iri("p1");
    let by_p = matched_view(&store, None, Some(&p1), None, None).await;
    assert_eq!(served_component(&by_p), Some("index:posg"));
    // POSG order puts p1's run right after p0's 10,000 rows.
    assert_eq!(
        by_p.debug_serve_row_range(),
        Some(10_000..20_000),
        "the run must be located for the range scan to serve it"
    );
    assert!(
        selection_pending(&by_p),
        "a 10,000-row run exceeds the point-read cap and must stay deferred"
    );
    assert_eq!(by_p.size().await.unwrap(), 10_000);
    assert_eq!(
        view_strings(&by_p).await,
        expected_strings(&quads, |i| i % 3 == 1)
    );
    // The served stream arrives one chunk per row-count split of the run
    // (plus the empty tail item), never as the single chunk the child's own
    // split would make of it.
    let chunks: Vec<usize> = by_p
        .shared_quad_chunks()
        .map(|chunk| chunk.len())
        .filter(|len| futures::future::ready(*len > 0))
        .collect()
        .await;
    // The splits share one width, the last taking the remainder (`file.rs`'s
    // own tests pin the width for each worker count).
    assert!(chunks.len() >= 2, "{chunks:?}");
    let split = chunks[0];
    assert_eq!(
        chunks.len(),
        10_000usize.div_ceil(split),
        "a wide located run is served in splits of {split} rows, got {chunks:?}"
    );
    assert!(
        chunks[..chunks.len() - 1].iter().all(|len| *len == split),
        "{chunks:?}"
    );
    assert_eq!(chunks.iter().sum::<usize>(), 10_000);

    // A tombstone inside the run leaves every served split through the
    // family's rid column, and the count agrees.
    let deleted = store.delete_quad(&quads[1_501]).await.unwrap();
    let by_p_after = matched_view(&deleted, None, Some(&p1), None, None).await;
    assert_eq!(served_component(&by_p_after), Some("index:posg"));
    assert_eq!(by_p_after.size().await.unwrap(), 9_999);
    assert_eq!(
        view_strings(&by_p_after).await,
        expected_strings(&quads, |i| i % 3 == 1 && i != 1_501)
    );
}

/// Index-child columns the writer dictionary-encodes at the layout level —
/// a lead column whose first block holds a few predicates, a second key with
/// a handful of objects — still locate their runs: the lead search, the
/// windowed second-key search and the point reads all probe through the
/// codes leaves, so every served shape reads by range and agrees with the
/// primary read.
#[tokio::test]
async fn test_copy_index_file_locates_dictionary_coded_columns() {
    // Three predicates of 3,000 rows: the POSG child's first block holds all
    // three, so its `p` column is dictionary-coded; `o` (seven objects) is
    // dictionary-coded in both families.
    let quads = graph_modular_quads(9_000, 4, 3, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();

    // Predicate-bound: the POSG lead run, located through the dictionary-coded
    // `p` column and served by range in several splits.
    let p1 = iri("p1");
    let by_p = matched_view(&store, None, Some(&p1), None, None).await;
    assert_eq!(served_component(&by_p), Some("index:posg"));
    assert_eq!(by_p.debug_serve_row_range(), Some(3_000..6_000));
    assert!(selection_pending(&by_p));
    assert_eq!(by_p.size().await.unwrap(), 3_000);
    assert_eq!(
        view_strings(&by_p).await,
        expected_strings(&quads, |i| i % 3 == 1)
    );
    let chunks: Vec<usize> = by_p
        .shared_quad_chunks()
        .map(|chunk| chunk.len())
        .filter(|len| futures::future::ready(*len > 0))
        .collect()
        .await;
    assert!(
        chunks.len() >= 2,
        "served in several splits, got {chunks:?}"
    );

    // Predicate and object bound: the windowed second-key search inside the
    // lead run, through the dictionary-coded `o` column — `i ≡ 1 (mod 3)`
    // and `i ≡ 1 (mod 7)` is the second of p1's seven object sub-runs.
    let o1 = plain_literal("o1");
    let by_po = matched_view(&store, None, Some(&p1), Some(&o1), None).await;
    assert_eq!(served_component(&by_po), Some("index:posg"));
    assert_eq!(by_po.debug_serve_row_range(), Some(3_429..3_858));
    assert_eq!(by_po.size().await.unwrap(), 429);
    assert_eq!(
        view_strings(&by_po).await,
        expected_strings(&quads, |i| i % 3 == 1 && i % 7 == 1)
    );

    // Object-bound: the OSPG lead run through its dictionary-coded `o`.
    let o2 = plain_literal("o2");
    let by_o = matched_view(&store, None, None, Some(&o2), None).await;
    assert_eq!(served_component(&by_o), Some("index:ospg"));
    assert_eq!(by_o.debug_serve_row_range(), Some(2_572..3_858));
    assert_eq!(by_o.size().await.unwrap(), 1_286);
    assert_eq!(
        view_strings(&by_o).await,
        expected_strings(&quads, |i| i % 7 == 2)
    );

    // A term the store knows but never as a predicate: the located run is
    // empty, proving the pattern matches nothing at match time.
    let subject_as_p = iri("s0000");
    let zero = matched_view(&store, None, Some(&subject_as_p), None, None).await;
    assert!(!selection_pending(&zero));
    assert_eq!(zero.size().await.unwrap(), 0);

    // A tombstone inside a served run leaves every split through the rid
    // column.
    let deleted = store.delete_quad(&quads[1_501]).await.unwrap();
    let by_p_after = matched_view(&deleted, None, Some(&p1), None, None).await;
    assert_eq!(by_p_after.size().await.unwrap(), 2_999);
    assert_eq!(
        view_strings(&by_p_after).await,
        expected_strings(&quads, |i| i % 3 == 1 && i != 1_501)
    );
}

/// A served file view whose row ids are still deferred — a located run past
/// the 256 ids a match reads at once — answers its code columns from the copy
/// family's run: the ids stay unread and no primary row is gathered. A
/// smaller run, whose ids the match read, gathers its rows. Both answer the
/// in-memory store's codes, tombstoned rows dropped. A run within the
/// point-read cap serves its quads by point reads, wherever it sits in the
/// child, whether the match read its ids or not; a wider one by a scan of
/// the run.
#[tokio::test]
async fn test_copy_index_file_serves_code_columns_from_the_run() {
    let p1 = iri("p1");
    let o1 = plain_literal("o1");
    let o2 = plain_literal("o2");
    // 24,000 rows: every run is wider than the point-read cap; 3,600 rows:
    // the (p, o) runs are inside it.
    for rows in [24_000, 3_600] {
        let quads = graph_modular_quads(rows, 4, 3, 7, &[GraphName::DefaultGraph]);
        let (_dir, path) = write_store_file(
            quads.clone(),
            LayoutStrategy::Dictionary,
            vec![IndexType::SecondaryByCopy],
        )
        .await;
        let file = VortexRdfStore::from_file(&path).await.unwrap();
        let memory = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
        let deleted = file.delete_quad(&quads[1]).await.unwrap();
        let memory_deleted = memory.delete_quad(&quads[1]).await.unwrap();
        let patterns: [(Option<&NamedNode>, Option<&Term>, &str); 3] = [
            (Some(&p1), None, "index:posg"),
            (Some(&p1), Some(&o1), "index:posg"),
            (None, Some(&o2), "index:ospg"),
        ];
        for (p, o, component) in patterns {
            // At 3,600 rows the (p, o) run (172 rows, from child row 1,372)
            // has its ids read at the match, the o run (514 rows, from child
            // row 1,030) defers them and is point-read all the same, and p's
            // (1,200 rows) is scanned. At 24,000 rows every run is scanned.
            let width = matched_view(&memory, None, p, o, None)
                .await
                .size()
                .await
                .unwrap();
            for (store, in_memory) in [(&file, &memory), (&deleted, &memory_deleted)] {
                let served = matched_view(store, None, p, o, None).await;
                assert_eq!(
                    served_component(&served),
                    Some(component),
                    "{rows} {p:?} {o:?}"
                );
                let pending = selection_pending(&served);
                assert_eq!(
                    pending,
                    width > 256,
                    "{rows} {p:?} {o:?}: only a run past 256 rows defers its ids"
                );
                let rec = Recorder::start();
                let strings = view_strings(&served).await;
                assert_eq!(
                    rec.count(&Event::RowScan),
                    usize::from(width > 1_024),
                    "{rows} {p:?} {o:?}: a run within the cap is served without a scan"
                );
                assert_eq!(
                    strings,
                    view_strings(&matched_view(in_memory, None, p, o, None).await).await,
                    "{rows} {p:?} {o:?}"
                );
                let reads = file.debug_located_rid_reads().unwrap();
                let codes = sorted_rows(&served).await;
                assert_eq!(
                    file.debug_located_rid_reads().unwrap(),
                    reads,
                    "{rows} {p:?} {o:?}: no row id is read"
                );
                if pending {
                    assert_eq!(served.debug_row_ids_materialized(), Some(false));
                }
                let want = sorted_rows(&matched_view(in_memory, None, p, o, None).await).await;
                assert_eq!(codes, want, "{rows} {p:?} {o:?}");
                assert_eq!(codes.len(), served.size().await.unwrap());
            }
        }
    }
}

#[tokio::test]
async fn test_copy_index_file_default() {
    run_copy_index_file_test(LayoutStrategy::Default, false).await;
}

#[tokio::test]
async fn test_copy_index_file_typed_object() {
    run_copy_index_file_test(LayoutStrategy::TypedObject, false).await;
}

#[tokio::test]
async fn test_copy_index_file_dictionary() {
    run_copy_index_file_test(LayoutStrategy::Dictionary, true).await;
}

/// A bound subject on a file locates its row range first; a residual object
/// over a range at or above the routing gate is then still resolved by the
/// copy index and intersected with the range.
#[tokio::test]
async fn test_file_subject_range_then_index_routing_above_gate() {
    let quads = above_gate_quads();
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    // s1 is the last subject: its two rows follow s0's 5,000.
    run_subject_range_then_index_routing_above_gate(&store, &quads, Some(5_000..5_002)).await;
}

/// A file carrying both index families opens with both, answers the shapes
/// each family covers exactly like the in-memory build, and keeps both
/// through a `to_bytes`/`from_bytes` round trip.
#[tokio::test]
async fn test_file_with_both_index_kinds() {
    let quads = modular_quads(24, 3, 4);
    let both = ALL_INDEX_TYPES.to_vec();
    let (_dir, path) = write_store_file(quads.clone(), LayoutStrategy::Default, both.clone()).await;
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    assert_eq!(file.indexes(), both.as_slice());

    let memory = built_store(quads.clone(), LayoutStrategy::Default, both.clone()).await;
    assert_eq!(memory.indexes(), both.as_slice());

    let adopted = VortexRdfStore::from_bytes(&file.to_bytes().await.unwrap())
        .await
        .unwrap();
    assert_eq!(adopted.indexes(), both.as_slice());

    let p1 = iri("p1");
    let o1 = plain_literal("object 1");
    let patterns: [Pattern<'_>; 3] = [
        ("P", None, Some(&p1), None, None),
        ("O", None, None, Some(&o1), None),
        ("PO", None, Some(&p1), Some(&o1), None),
    ];
    for &(tag, s, p, o, g) in &patterns {
        assert!(matched_size(&memory, s, p, o, g).await > 0, "{tag}");
    }
    assert_patterns_agree(
        &memory,
        &[("file", &file), ("adopted", &adopted)],
        &patterns,
    )
    .await;
}

// ─── SecondaryByReference on a file ────────────────────────────────────

/// The file-backed reference index end to end: on a sorted dictionary-code
/// child every covered shape locates its matched run through the value
/// column's chunk probes (small runs read their row ids point by point, wide
/// ones by a scan restricted to the run); on a string-valued child the same
/// shapes decline the location and answer through the pushed-down scan. Both
/// must agree, row for row, with the in-memory store over the same quads.
async fn run_reference_index_file_test(layout: LayoutStrategy, located: bool) {
    // 900 quads: 300 per predicate (a run wider than the point-read cap, here
    // [`NARROW_CAP`]) and ~129 per object (one narrow enough to point-read).
    let _cap = ForcedPointCap::set(NARROW_CAP);
    let quads = graph_modular_quads(900, 4, 3, 7, &[GraphName::DefaultGraph]);

    let (_dir, path) =
        write_store_file(quads.clone(), layout, vec![IndexType::SecondaryByReference]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    assert_eq!(store.indexes(), &[IndexType::SecondaryByReference]);

    let p1 = iri("p1");
    let o2 = plain_literal("o2");

    // Object-bound: 129 rows — a located run inside the point-read cap.
    let by_o = matched_view(&store, None, None, Some(&o2), None).await;
    assert_eq!(
        store
            .debug_reference_index_located_run(None, Some(&o2))
            .await
            .unwrap()
            .map(|r| (r.end - r.start) as usize),
        located.then_some(129),
        "object location engages exactly on the code-valued child"
    );
    assert_eq!(by_o.size().await.unwrap(), 129);
    assert_eq!(
        view_strings(&by_o).await,
        expected_strings(&quads, |i| i % 7 == 2)
    );
    // This index serves no quads: the reads gather the primary columns.
    assert_eq!(served_component(&by_o), None);

    // Predicate-bound: 300 rows — a located run past the cap, whose ids come
    // from the range-restricted rid scan.
    let by_p = matched_view(&store, None, Some(&p1), None, None).await;
    assert_eq!(
        store
            .debug_reference_index_located_run(Some(&p1), None)
            .await
            .unwrap()
            .map(|r| (r.end - r.start) as usize),
        located.then_some(300),
    );
    assert_eq!(by_p.size().await.unwrap(), 300);
    assert_eq!(
        view_strings(&by_p).await,
        expected_strings(&quads, |i| i % 3 == 1)
    );

    // Predicate and object bound: this index probes the object column only,
    // leaving the predicate as a residual filter over the located rows —
    // i ≡ 2 (mod 7) ∧ i ≡ 1 (mod 3) ⇔ i ≡ 16 (mod 21).
    let by_po = matched_view(&store, None, Some(&p1), Some(&o2), None).await;
    assert_eq!(
        view_strings(&by_po).await,
        expected_strings(&quads, |i| i % 21 == 16)
    );

    // A term the store has never seen short-circuits before any location.
    let missing = plain_literal("nope");
    let none = matched_view(&store, None, None, Some(&missing), None).await;
    assert_eq!(none.size().await.unwrap(), 0);

    // A term the store knows — but never as an object — locates an empty run
    // (or scans to the same conclusion) and answers empty.
    let subject_as_o = Term::NamedNode(iri("s0000"));
    assert_eq!(
        store
            .debug_reference_index_located_run(None, Some(&subject_as_o))
            .await
            .unwrap()
            .map(|r| r.is_empty()),
        located.then_some(true),
    );
    let zero = matched_view(&store, None, None, Some(&subject_as_o), None).await;
    assert_eq!(view_strings(&zero).await, Vec::<String>::new());
    assert_eq!(zero.size().await.unwrap(), 0);

    // Tombstones ride the resolved ids: a deleted row leaves the run.
    let deleted = store.delete_quad(&quads[2]).await.unwrap();
    let after = matched_view(&deleted, None, None, Some(&o2), None).await;
    assert_eq!(after.size().await.unwrap(), 128);
    assert_eq!(
        view_strings(&after).await,
        expected_strings(&quads, |i| i % 7 == 2 && i != 2)
    );

    // Chaining composes the resolutions the same way either path resolves
    // them.
    let chained = matched_view(&by_p, None, None, Some(&o2), None).await;
    assert_eq!(
        view_strings(&chained).await,
        expected_strings(&quads, |i| i % 21 == 16)
    );
}

#[tokio::test]
async fn test_reference_index_file_dictionary() {
    run_reference_index_file_test(LayoutStrategy::Dictionary, true).await;
}

#[tokio::test]
async fn test_reference_index_file_default() {
    run_reference_index_file_test(LayoutStrategy::Default, false).await;
}

#[tokio::test]
async fn test_reference_index_file_typed_object() {
    run_reference_index_file_test(LayoutStrategy::TypedObject, false).await;
}

/// A reference-index count over a located run (predicate-only or
/// object-only, nothing residual) is the run's width: no row id is read — on
/// file the located-rid-read hook stays at 0. `limit` caps it; a window reads
/// only the rows it takes, in base order; a residual or tombstones send the
/// count through the ids, and under a tombstone a file view's statistics
/// bound it by the run's width until they are read.
#[tokio::test]
async fn test_reference_index_counts_located_runs_from_width() {
    use crate::store::{IdsNeed, Probe, RowCountHint};
    let quads = graph_modular_quads(900, 4, 3, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await;
    for (store, on_file) in [
        (VortexRdfStore::from_file(&path).await.unwrap(), true),
        (
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
            false,
        ),
    ] {
        // The rid rows read from located runs: none on the freshly opened
        // file, and no hook in memory, which has no file.
        let no_rid_reads = on_file.then_some(0);
        let p1 = iri("p1");
        let o2 = plain_literal("o2");
        let counted = store
            .match_pattern_for(
                None,
                Some(&p1),
                None,
                None,
                IdsNeed::CountOrWindow { reach: usize::MAX },
            )
            .await
            .unwrap();
        assert!(selection_pending(&counted));
        assert_eq!(counted.size().await.unwrap(), 300);
        assert_eq!(
            counted.debug_row_ids_materialized(),
            Some(false),
            "a count reads no row id"
        );
        assert_eq!(
            store.debug_located_rid_reads(),
            no_rid_reads,
            "size() reads no row id"
        );
        let by_p = Probe::new(None, Some(p1.clone()), None, None);
        let by_o = Probe::new(None, None, Some(o2.clone()), None);
        assert_eq!(
            store
                .count_many(&[by_p.clone(), by_o.clone()])
                .await
                .unwrap(),
            vec![300, 129]
        );
        assert_eq!(
            store
                .count_many(&[
                    by_p.clone().window(0, Some(10)),
                    by_o.clone().window(0, Some(1_000))
                ])
                .await
                .unwrap(),
            vec![10, 129]
        );
        assert_eq!(
            store.debug_located_rid_reads(),
            no_rid_reads,
            "the count of a window(0, 10) probe reads no row id"
        );
        // The public match still computes its ids: its rows may be streamed.
        let matched = matched_view(&store, None, Some(&p1), None, None).await;
        assert!(!selection_pending(&matched));
        let all = matched.code_columns_gathered().await.unwrap();
        for (offset, limit) in [(0usize, 5usize), (7, 20), (295, 10), (300, 3)] {
            let windowed = store
                .run_probe(&by_p.clone().window(offset, Some(limit)))
                .await
                .unwrap();
            let cols = windowed.code_columns_gathered().await.unwrap();
            let end = (offset + limit).min(300);
            assert_eq!(
                cols[0].as_slice(),
                &all[0].as_slice()[offset.min(300)..end],
                "({offset}, {limit})"
            );
        }
        let both = Probe::new(None, Some(p1.clone()), Some(o2.clone()), None);
        assert_eq!(
            store.count_many(&[both]).await.unwrap(),
            vec![expected_strings(&quads, |i| i % 21 == 16).len()]
        );
        let deleted = store.delete_quad(&quads[1]).await.unwrap();
        assert_eq!(deleted.count_many(&[by_p]).await.unwrap(), vec![299]);
        // The counted run under the tombstone: on file its width bounds its
        // rows until its ids are read; in memory they decode to count them.
        let counted = deleted
            .match_pattern_for(
                None,
                Some(&p1),
                None,
                None,
                IdsNeed::CountOrWindow { reach: usize::MAX },
            )
            .await
            .unwrap();
        let rows = |view: &VortexRdfStore| view.view_statistics().unwrap().rows;
        let unread = if on_file {
            RowCountHint::at_most(300)
        } else {
            RowCountHint::exact(299)
        };
        assert_eq!(rows(&counted), unread);
        assert_eq!(counted.size().await.unwrap(), 299);
        assert_eq!(rows(&counted), RowCountHint::exact(299));
    }
}

/// A residual beside a reference index's row ids is checked at those rows
/// through the chunk probes when they are sparse in their splits: the view
/// holds exact ids and no filter, so a count reads nothing more. Ids dense in
/// their splits keep the pushed-down filter. Every answer agrees with the
/// in-memory store's.
#[tokio::test]
async fn test_reference_index_file_checks_sparse_residual_by_point_reads() {
    use crate::store::Probe;
    let p1 = iri("p1");
    let o2 = plain_literal("o2");
    // (rows, objects, residual point-read): 30,000 rows with each object on
    // 20 or 21 of them, then 900 rows with each object on ~129.
    for (rows, o_mod, sparse) in [(30_000, 1_499, true), (900, 7, false)] {
        let quads = graph_modular_quads(rows, 5, 3, o_mod, &[GraphName::DefaultGraph]);
        let (_dir, path) = write_store_file(
            quads.clone(),
            LayoutStrategy::Dictionary,
            vec![IndexType::SecondaryByReference],
        )
        .await;
        let file = VortexRdfStore::from_file(&path).await.unwrap();
        let memory = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
        let want = expected_strings(&quads, |i| i % 3 == 1 && i % o_mod == 2);
        assert!(!want.is_empty(), "{rows}");

        let matched = matched_view(&file, None, Some(&p1), Some(&o2), None).await;
        let stats = matched.view_statistics().unwrap();
        assert_eq!(
            (stats.file_backed, stats.pending_filter),
            (true, !sparse),
            "{rows}"
        );
        assert_eq!(matched.size().await.unwrap(), want.len(), "{rows}");
        assert_eq!(view_strings(&matched).await, want, "{rows}");
        let in_memory = matched_view(&memory, None, Some(&p1), Some(&o2), None).await;
        assert_eq!(view_strings(&in_memory).await, want, "{rows}");
        let probe = Probe::new(None, Some(p1.clone()), Some(o2.clone()), None);
        for store in [&file, &memory] {
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                want.len(),
                "{rows}"
            );
        }

        // A tombstoned match leaves the count and the rows.
        let doomed = quads
            .iter()
            .enumerate()
            .find(|(i, _)| i % 3 == 1 && i % o_mod == 2)
            .map(|(i, _)| i)
            .unwrap();
        let deleted = file.delete_quad(&quads[doomed]).await.unwrap();
        let after = matched_view(&deleted, None, Some(&p1), Some(&o2), None).await;
        assert_eq!(after.size().await.unwrap(), want.len() - 1, "{rows}");
        assert_eq!(
            view_strings(&after).await,
            expected_strings(&quads, |i| i % 3 == 1 && i % o_mod == 2 && i != doomed),
            "{rows}"
        );

        // A residual no located row satisfies — a known term, never a
        // predicate — leaves an empty view.
        let subject_as_p = iri("s00000");
        let none = matched_view(&file, None, Some(&subject_as_p), Some(&o2), None).await;
        assert_eq!(none.size().await.unwrap(), 0, "{rows}");
        assert!(view_strings(&none).await.is_empty(), "{rows}");
    }
}

/// Every `(offset, limit)` window of the run `(p, o)` on `store`, against the
/// row path (the unwindowed rows, which the public match computes):
/// - the window holds the same slice of the rows, and its size is the slice's;
/// - the row ids requested from the located run (the read counter) grow by
///   exactly the window's size — so by none for an empty window, which is no
///   limit, or an offset at or past the run's end;
/// - a read within the point-read cap ([`point_sized`], which a test may
///   force smaller) takes the run's ids by point reads, a wider one by one
///   rid-only scan, wherever the run sits in its child;
/// - the pending view the window is also taken beside keeps its own ids
///   unread;
/// - a count, capped or not, asks for no id.
pub(super) async fn assert_windows_read_only_their_rows(
    store: &VortexRdfStore,
    p: Option<&NamedNode>,
    o: Option<&Term>,
    width: usize,
    windows: &[(usize, usize)],
) {
    use crate::store::view::selection::point_sized;
    use crate::store::{IdsNeed, Probe};
    let reads = || store.debug_located_rid_reads().unwrap();
    let scans = || store.debug_located_rid_scans().unwrap();
    let probe = Probe::new(None, p.cloned(), o.cloned(), None);
    let span =
        |offset: usize, limit: usize| (offset.min(width), offset.saturating_add(limit).min(width));
    let scans_before = scans();
    let all = matched_view(store, None, p, o, None)
        .await
        .code_columns_gathered()
        .await
        .unwrap();
    assert_eq!(all[0].len(), width);
    assert_eq!(
        scans() - scans_before,
        usize::from(!point_sized(width as u64)),
        "the run's {width} ids"
    );

    // A count asks for no id, capped or not.
    let before = reads();
    let counted = store
        .count_many(&[
            probe.clone(),
            probe.clone().window(5, Some(10)),
            probe.clone().window(0, Some(1_000)),
        ])
        .await
        .unwrap();
    let (from, to) = span(5, 10);
    assert_eq!(counted, vec![width, to - from, width.min(1_000)]);
    assert_eq!(reads(), before, "a count reads no row id");

    let pending = store
        .match_pattern_for(
            None,
            p,
            o,
            None,
            IdsNeed::CountOrWindow { reach: usize::MAX },
        )
        .await
        .unwrap();
    assert_eq!(pending.debug_row_ids_materialized(), Some(false));
    for &(offset, limit) in windows {
        let (from, to) = span(offset, limit);
        let (before, scans_before) = (reads(), scans());
        let window = store
            .run_probe(&probe.clone().window(offset, Some(limit)))
            .await
            .unwrap();
        assert_eq!(
            reads() - before,
            to - from,
            "({offset}, {limit}) reads exactly its own rows"
        );
        assert_eq!(
            scans() - scans_before,
            usize::from(!point_sized((to - from) as u64)),
            "({offset}, {limit}) scans only past the point-read cap"
        );
        // The same window taken beside the pending view leaves its ids unread.
        let beside = pending.window(offset, limit).await.unwrap();
        assert_eq!(
            pending.debug_row_ids_materialized(),
            Some(false),
            "({offset}, {limit}) leaves the run's ids unread"
        );
        for view in [&window, &beside] {
            assert_eq!(view.size().await.unwrap(), to - from, "({offset}, {limit})");
            let cols = view.code_columns_gathered().await.unwrap();
            for (col, whole) in cols.iter().zip(&all) {
                assert_eq!(
                    col.as_slice(),
                    &whole.as_slice()[from..to],
                    "({offset}, {limit})"
                );
            }
        }
    }
}

/// A window of a located run asks for exactly its own rows from the run — a
/// deep page costs its limit, one that reaches the run's end no more than
/// its rows, and an empty one (no limit, or an offset at or past the end)
/// none — point-read inside the point-read cap and taken by a range scan
/// beyond it, under a cap of [`NARROW_CAP`] rows, which the fixture's runs
/// straddle. What the run's width cannot answer (a residual term, a
/// tombstone) reads the run in the general match.
#[tokio::test]
async fn test_reference_index_window_reads_only_its_rows() {
    use crate::store::Probe;
    let _cap = ForcedPointCap::set(NARROW_CAP);
    let quads = graph_modular_quads(900, 4, 3, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let p1 = iri("p1");
    let o2 = plain_literal("o2");
    // The 300-row predicate run: windows of 280 and 299 rows, and the whole
    // run, are past the cap.
    assert_windows_read_only_their_rows(
        &store,
        Some(&p1),
        None,
        300,
        &[
            (0, 0),
            (0, 1),
            (0, 5),
            (7, 20),
            (40, 0),
            (100, 180),
            (0, 299),
            (298, 1),
            (250, 10),
            (200, 50),
            (150, 150),
            (295, 10),
            (299, 1),
            (299, usize::MAX),
            (0, 300),
            (0, usize::MAX),
            (300, 3),
            (400, 5),
            (usize::MAX, 5),
        ],
    )
    .await;
    // The 129-row object run, inside the cap throughout.
    assert_windows_read_only_their_rows(
        &store,
        None,
        Some(&o2),
        129,
        &[
            (0, 0),
            (0, 5),
            (10, 50),
            (0, 128),
            (127, 1),
            (100, 29),
            (120, 20),
            (128, 1),
            (0, 129),
            (129, 5),
            (usize::MAX, 1),
        ],
    )
    .await;

    // What the run's width cannot answer reads the run in the general match:
    // a residual term leaves the object's 129 ids to be filtered by the
    // predicate (the probe itself takes the located run, as a probe with no
    // keep does), and a tombstone, on which no located run answers, sends
    // the predicate's 300 through the ids.
    let reads = || store.debug_located_rid_reads().unwrap();
    let both = Probe::new(None, Some(p1.clone()), Some(o2.clone()), None);
    assert_eq!(
        store.count_many(std::slice::from_ref(&both)).await.unwrap(),
        vec![43]
    );
    let before = reads();
    assert_eq!(store.matched_count(&both).await.unwrap(), 43);
    assert_eq!(reads() - before, 129);
    let deleted = store.delete_quad(&quads[1]).await.unwrap();
    let before = reads();
    let by_p = Probe::new(None, Some(p1.clone()), None, None);
    assert_eq!(deleted.count_many(&[by_p]).await.unwrap(), vec![299]);
    assert_eq!(reads() - before, 300);
}

/// A pending located run resolves wherever a consumer needs its ids: a keep
/// and a chained match first read the run, and an appended tail's rows follow
/// the base's in a count and across a window's end — every answer agreeing
/// with the exact view.
#[tokio::test]
async fn test_reference_index_pending_run_composes() {
    use crate::store::IdsNeed;
    let quads = graph_modular_quads(900, 4, 3, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await;
    let p1 = iri("p1");
    let o2 = plain_literal("o2");
    for store in [
        VortexRdfStore::from_file(&path).await.unwrap(),
        VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
    ] {
        let all = matched_view(&store, None, Some(&p1), None, None)
            .await
            .code_columns_gathered()
            .await
            .unwrap();

        // A keep reads the pending run's ids, then narrows like any other.
        let pending = store
            .match_pattern_for(
                None,
                Some(&p1),
                None,
                None,
                IdsNeed::CountOrWindow { reach: usize::MAX },
            )
            .await
            .unwrap();
        assert!(selection_pending(&pending));
        // A residual term keeps the run's ids from staying pending: the
        // filter over them needs the ids.
        let residual = store
            .match_pattern_for(
                None,
                Some(&p1),
                Some(&o2),
                None,
                IdsNeed::CountOrWindow { reach: usize::MAX },
            )
            .await
            .unwrap();
        assert!(!selection_pending(&residual));
        let o_code = all[2][0];
        let kept_rows: Vec<usize> = (0..all[2].len()).filter(|&i| all[2][i] == o_code).collect();
        assert!(kept_rows.len() > 1 && kept_rows.len() < all[2].len());
        let kept = pending
            .keep(QuadColumn::O, &Keep::set([o_code]))
            .await
            .unwrap();
        let kept_cols = kept.code_columns_gathered().await.unwrap();
        for (col, whole) in kept_cols.iter().zip(&all) {
            let want: Vec<TermCode> = kept_rows.iter().map(|&i| whole[i]).collect();
            assert_eq!(col.as_slice(), want.as_slice());
        }
        // The same keep as a probe's, counted and windowed.
        let probe =
            Probe::new(None, Some(p1.clone()), None, None).keep(QuadColumn::O, Keep::set([o_code]));
        assert_eq!(
            store
                .count_many(&[probe.clone(), probe.clone().window(1, Some(2))])
                .await
                .unwrap(),
            vec![kept_rows.len(), 2]
        );

        // A chained match intersects the run's ids with its own.
        let chained = matched_view(&pending, None, None, Some(&o2), None).await;
        assert_eq!(
            view_strings(&chained).await,
            expected_strings(&quads, |i| i % 21 == 16)
        );

        // A view that is already restricted never counts a run by its width:
        // the run's rows are intersected with the view's own — whether the
        // restriction is a row selection or also a pending filter.
        let by_p_view = matched_view(&store, None, Some(&p1), None, None).await;
        let by_po_view = matched_view(&store, None, Some(&p1), Some(&o2), None).await;
        let by_o = Probe::new(None, None, Some(o2.clone()), None);
        let by_p = Probe::new(None, Some(p1.clone()), None, None);
        assert_eq!(
            by_p_view
                .count_many(&[by_o.clone(), by_o.clone().window(0, Some(5))])
                .await
                .unwrap(),
            vec![43, 5]
        );
        assert_eq!(by_po_view.count_probe(&by_p).await.unwrap(), 43);
        // i ≡ 16 (mod 21): the 43 rows are in subject order, so the window
        // (2, 3) is the third to fifth of them.
        let window = by_p_view
            .run_probe(&by_o.clone().window(2, Some(3)))
            .await
            .unwrap();
        assert_eq!(
            view_strings(&window).await,
            expected_strings(&quads, |i| [58, 79, 100].contains(&i))
        );

        // An appended tail follows the base: its row counts after the run's
        // 300, and a window across the boundary takes both sides.
        let appended = make_quad(
            "http://example.org/s9999",
            "http://example.org/p1",
            "o9",
            GraphName::DefaultGraph,
        );
        let tailed = store.add_quad(appended.clone()).await.unwrap();
        let by_p = Probe::new(None, Some(p1.clone()), None, None);
        assert_eq!(
            tailed
                .count_many(&[
                    by_p.clone(),
                    by_p.clone().window(295, Some(10)),
                    by_p.clone().window(0, Some(5)),
                    by_p.clone().window(300, Some(5)),
                ])
                .await
                .unwrap(),
            vec![301, 6, 5, 1]
        );
        let base_rows: Vec<&Quad> = quads.iter().skip(1).step_by(3).collect();
        assert_eq!(base_rows.len(), 300);
        let strings = |rows: Vec<&Quad>| {
            let mut strings: Vec<String> = rows.iter().map(|q| q.to_string()).collect();
            strings.sort();
            strings
        };
        for (offset, limit, want) in [
            (
                295usize,
                10usize,
                [&base_rows[295..], &[&appended][..]].concat(),
            ),
            (0, 5, base_rows[..5].to_vec()),
            (300, 5, vec![&appended]),
            (298, 1, vec![base_rows[298]]),
        ] {
            let window = tailed
                .run_probe(&by_p.clone().window(offset, Some(limit)))
                .await
                .unwrap();
            assert_eq!(
                view_strings(&window).await,
                strings(want),
                "({offset}, {limit})"
            );
        }
    }
}

/// A view built only to be counted or windowed is pending without a serve
/// plan — the one state nothing that reads rows may hold — and no view a
/// caller gets back is: not the row path's, nor a window, a keep, or a
/// probe's, windowed or not, with keeps or without.
#[tokio::test]
async fn test_only_a_counted_view_is_pending_without_a_plan() {
    use crate::store::{IdsNeed, Probe};
    let quads = graph_modular_quads(900, 4, 3, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_store_file(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await;
    let p1 = iri("p1");
    for store in [
        VortexRdfStore::from_file(&path).await.unwrap(),
        VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
    ] {
        let counted = store
            .match_pattern_for(
                None,
                Some(&p1),
                None,
                None,
                IdsNeed::CountOrWindow { reach: usize::MAX },
            )
            .await
            .unwrap();
        assert!(counted.debug_pending_without_plan());
        // Resolving it leaves none behind, and the row path never builds one.
        let admit_all = Keep::range(0..TermCode::MAX);
        let window = counted.window(3, 10).await.unwrap();
        assert!(!window.debug_pending_without_plan());
        let kept = counted.keep(QuadColumn::O, &admit_all).await.unwrap();
        assert!(!kept.debug_pending_without_plan());
        let rows = matched_view(&store, None, Some(&p1), None, None).await;
        assert!(!rows.debug_pending_without_plan());

        let by_p = Probe::new(None, Some(p1.clone()), None, None);
        let probes = [
            by_p.clone(),
            by_p.clone().window(0, Some(5)),
            by_p.clone().window(5, None),
            by_p.clone().window(0, Some(0)),
            by_p.clone().keep(QuadColumn::O, admit_all.clone()),
            by_p.clone()
                .keep(QuadColumn::O, admit_all.clone())
                .window(1, Some(2)),
        ];
        for probe in &probes {
            let view = store.run_probe(probe).await.unwrap();
            assert!(!view.debug_pending_without_plan(), "{probe:?}");
        }
    }
}

/// Streaming the rows of a view built only to be counted is refused loudly,
/// not answered from a selection nobody read.
async fn stream_a_counted_view(open: impl AsyncFnOnce(&std::path::Path) -> VortexRdfStore) {
    use crate::store::IdsNeed;
    let quads = graph_modular_quads(60, 3, 3, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_store_file(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await;
    let store = open(&path).await;
    let p1 = iri("p1");
    let counted = store
        .match_pattern_for(
            None,
            Some(&p1),
            None,
            None,
            IdsNeed::CountOrWindow { reach: usize::MAX },
        )
        .await
        .unwrap();
    assert!(counted.debug_pending_without_plan());
    let _ = counted.quads_vec().await;
}

#[tokio::test]
#[should_panic(expected = "count/window view")]
async fn test_a_counted_file_view_cannot_be_streamed() {
    stream_a_counted_view(async |path| VortexRdfStore::from_file(path).await.unwrap()).await;
}

#[tokio::test]
#[should_panic(expected = "count/window view")]
async fn test_a_counted_in_memory_view_cannot_be_streamed() {
    stream_a_counted_view(async |path| VortexRdfStore::from_file_in_memory(path).await.unwrap())
        .await;
}

/// The reference children's columns written as several flat leaves — as a
/// large file has them — change nothing for a located run that crosses a leaf
/// boundary: its count is its width, and every window, whether it straddles a
/// boundary or sits inside a leaf, point-read or range-scanned (under a cap
/// of [`NARROW_CAP`] rows), holds its rows and asks for exactly them.
#[tokio::test]
async fn test_reference_index_runs_across_rid_leaves() {
    let _cap = ForcedPointCap::set(NARROW_CAP);
    let quads = graph_modular_quads(900, 4, 3, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_chunked_reference_store_file(&quads, 128).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    assert_eq!(store.indexes(), &[IndexType::SecondaryByReference]);
    // 900 rows in 128-row leaves: seven full ones and a short one, in every
    // column of both children.
    for component in ["index:ref-p", "index:ref-o"] {
        for column in ["val", "rid"] {
            assert_eq!(
                store.debug_component_column_chunks(component, column),
                Some((900, 8)),
                "{component}.{column}"
            );
        }
    }

    let p1 = iri("p1");
    let o2 = plain_literal("o2");
    // p1's run is child rows 300..600, o2's 258..387: each holds a leaf
    // boundary (384 and 512; 384), so a window can straddle one.
    let p_run = store
        .debug_reference_index_located_run(Some(&p1), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p_run, 300..600);
    let o_run = store
        .debug_reference_index_located_run(None, Some(&o2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(o_run, 258..387);
    for run in [&p_run, &o_run] {
        assert!(
            run.start / 128 < (run.end - 1) / 128,
            "{run:?} crosses a leaf"
        );
    }
    // Positions 84 and 212 of p1's run, and 126 of o2's, are the first rows
    // of a leaf.
    assert_windows_read_only_their_rows(
        &store,
        Some(&p1),
        None,
        300,
        &[
            (83, 2),
            (84, 1),
            (80, 10),
            (205, 15),
            (211, 2),
            (212, 1),
            (80, 140),
            (20, 270),
            (0, 129),
            (0, 300),
        ],
    )
    .await;
    assert_windows_read_only_their_rows(
        &store,
        None,
        Some(&o2),
        129,
        &[(125, 2), (126, 1), (120, 15), (100, 29), (0, 129)],
    )
    .await;
}

/// A run at the very start of a reference child (child row 0), and one that
/// ends at its last row, count and window like any other — on a child of one
/// leaf and on one of several, the 300-row runs past a cap of [`NARROW_CAP`]
/// rows.
#[tokio::test]
async fn test_reference_index_runs_at_the_children_edges() {
    let _cap = ForcedPointCap::set(NARROW_CAP);
    let quads = graph_modular_quads(900, 4, 3, 7, &[GraphName::DefaultGraph]);
    let single = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await;
    let leaves = write_chunked_reference_store_file(&quads, 128).await;
    for (_dir, path) in [&single, &leaves] {
        let store = VortexRdfStore::from_file(path).await.unwrap();
        // The lowest and the highest predicate and object codes: the first
        // and the last run of each child.
        for (p, o, run) in [
            (Some(iri("p0")), None, 0..300u64),
            (Some(iri("p2")), None, 600..900),
            (None, Some(plain_literal("o0")), 0..129),
            (None, Some(plain_literal("o6")), 772..900),
        ] {
            let located = store
                .debug_reference_index_located_run(p.as_ref(), o.as_ref())
                .await
                .unwrap();
            assert_eq!(located, Some(run.clone()), "{p:?} {o:?}");
            let width = (run.end - run.start) as usize;
            assert_windows_read_only_their_rows(
                &store,
                p.as_ref(),
                o.as_ref(),
                width,
                &[
                    (0, 1),
                    (0, 5),
                    (width - 5, 5),
                    (width - 1, 1),
                    (width - 1, 10),
                    (0, width),
                    (width, 1),
                ],
            )
            .await;
        }
    }
}

/// With named graphs the graph term is the one a reference index's keys do
/// not cover: a predicate-only or object-only count through the general
/// match is the located run's width while the graph is free. Once the
/// pattern binds one, a file count goes through the run's ids, and an
/// in-memory one (zones on) checks the graph inside the run's component, its
/// ids still pending. The counts and windows are the row path's either way,
/// on both backends, a probe's included.
#[tokio::test]
async fn test_reference_index_counts_with_named_graphs() {
    use crate::store::{IdsNeed, Probe};
    // Four graphs against three predicates and seven objects: none of the
    // three determines another.
    let graphs = [
        GraphName::DefaultGraph,
        iri_graph("g1"),
        iri_graph("g2"),
        iri_graph("g3"),
    ];
    let quads = graph_modular_quads(900, 4, 3, 7, &graphs);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await;
    let p1 = iri("p1");
    let o2 = plain_literal("o2");
    for (in_memory, store) in [
        (false, VortexRdfStore::from_file(&path).await.unwrap()),
        (
            true,
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ] {
        let checks_graphs = in_memory && crate::zone_stats::rules::zones_enabled();
        for (p, o, run) in [(Some(&p1), None, 300usize), (None, Some(&o2), 129)] {
            for graph in [None, Some(&graphs[0]), Some(&graphs[1]), Some(&graphs[3])] {
                let label = format!("p {p:?} o {o:?} graph {graph:?}");
                let want = quads
                    .iter()
                    .filter(|q| {
                        p.is_none_or(|p| q.predicate == *p)
                            && o.is_none_or(|o| q.object == *o)
                            && graph.is_none_or(|g| q.graph_name == *g)
                    })
                    .count();
                assert!(want > 25, "{label}: {want}");

                // The row path.
                let rows = matched_view(&store, None, p, o, graph).await;
                assert_eq!(rows.size().await.unwrap(), want, "{label}");
                let all = rows.code_columns_gathered().await.unwrap();

                // Counted: the run's width while the graph is free; once the
                // graph is bound, on file the run's ids (a residual the child
                // does not cover), in memory the run checked against the graph
                // inside its component, still pending.
                let counted = store
                    .match_pattern_for(
                        None,
                        p,
                        o,
                        graph,
                        IdsNeed::CountOrWindow { reach: usize::MAX },
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    selection_pending(&counted),
                    graph.is_none() || checks_graphs,
                    "{label}"
                );
                assert_eq!(counted.size().await.unwrap(), want, "{label}");
                let probe = Probe::new(None, p.cloned(), o.cloned(), graph.cloned());
                assert_eq!(store.count_probe(&probe).await.unwrap(), want, "{label}");
                // The general match's count, which a probe takes where no
                // located run answers it.
                let before = store.debug_located_rid_reads();
                assert_eq!(store.matched_count(&probe).await.unwrap(), want, "{label}");
                if let Some(before) = before {
                    let read = store.debug_located_rid_reads().unwrap() - before;
                    assert_eq!(read, if graph.is_none() { 0 } else { run }, "{label}");
                }
                let capped = [
                    probe.clone().window(3, Some(20)),
                    probe.clone().window(want - 4, Some(10)),
                    probe.clone().window(want, Some(5)),
                ];
                assert_eq!(
                    store.count_many(&capped).await.unwrap(),
                    vec![20, 4, 0],
                    "{label}"
                );

                // Windows hold the same slice of the rows as the row path.
                for (offset, limit) in [(0usize, 5usize), (3, 20), (want - 4, 10), (want, 3)] {
                    let window = store
                        .run_probe(&probe.clone().window(offset, Some(limit)))
                        .await
                        .unwrap();
                    let (from, to) = (offset.min(want), (offset + limit).min(want));
                    assert_eq!(window.size().await.unwrap(), to - from, "{label}");
                    let cols = window.code_columns_gathered().await.unwrap();
                    for (col, whole) in cols.iter().zip(&all) {
                        assert_eq!(
                            col.as_slice(),
                            &whole.as_slice()[from..to],
                            "{label} ({offset}, {limit})"
                        );
                    }
                }
            }
        }
    }
}

/// Exact ids past the point-read cap but sparse in their splits — a
/// reference index's object run of 300 rows, one per 333 rows of a
/// 100,000-row file — are gathered by taking them, not by a scan filtering
/// every split: from the chunk probes' leaves under the Dictionary layout,
/// split by split under a string layout, whose columns have no chunk probes.
/// The `quads` stream and the N-Quads export's raw stream take them as
/// `quads_vec` does, none of them runs a row scan, and the export lifts no
/// dictionary. The rows are the in-memory store's, tombstoned rows dropped.
#[tokio::test]
async fn test_reference_index_file_takes_sparse_ids() {
    /// `view`'s N-Quads export, as sorted lines.
    async fn export_lines(view: &VortexRdfStore) -> Vec<String> {
        let mut out = Vec::new();
        crate::export_rdf(view.clone(), &mut out, oxrdfio::RdfFormat::NQuads)
            .await
            .unwrap();
        let mut lines: Vec<String> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        lines.sort();
        lines
    }

    let quads = graph_modular_quads(100_000, 6, 3, 333, &[GraphName::DefaultGraph]);
    let o5 = plain_literal("o5");
    let doomed = 5 + 333 * 7;
    for (layout, through_chunks) in [
        (LayoutStrategy::Dictionary, true),
        (LayoutStrategy::Default, false),
    ] {
        let (_dir, path) =
            write_store_file(quads.clone(), layout, vec![IndexType::SecondaryByReference]).await;
        let file = VortexRdfStore::from_file(&path).await.unwrap();
        let memory = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
        let deleted = file.delete_quad(&quads[doomed]).await.unwrap();
        let memory_deleted = memory.delete_quad(&quads[doomed]).await.unwrap();
        for (store, in_memory, rows) in [(&file, &memory, 301), (&deleted, &memory_deleted, 300)] {
            let matched = matched_view(store, None, None, Some(&o5), None).await;
            let want = expected_strings(&quads, |i| i % 333 == 5 && (rows == 301 || i != doomed));
            let in_memory_matched = matched_view(in_memory, None, None, Some(&o5), None).await;
            let want_lines = export_lines(&in_memory_matched).await;
            assert_eq!(want_lines.len(), rows, "{layout:?} {rows}");
            for read in ["quads_vec", "quads", "export"] {
                let label = format!("{layout:?} {rows} {read}");
                let rec = Recorder::start();
                let (got, expected) = match read {
                    "quads_vec" => (view_strings(&matched).await, &want),
                    "quads" => {
                        let decoded: Vec<Quad> = matched.quads().try_collect().await.unwrap();
                        (quad_strings(&decoded), &want)
                    }
                    _ => (export_lines(&matched).await, &want_lines),
                };
                let takes = |through_chunks| rec.count(&Event::Take { through_chunks });
                if through_chunks {
                    assert!(takes(true) > 0, "{label}: taken through the chunk probes");
                    assert_eq!(takes(false), 0, "{label}");
                } else {
                    assert!(takes(false) > 0, "{label}: taken split by split");
                    assert_eq!(takes(true), 0, "{label}");
                }
                assert_eq!(rec.count(&Event::RowScan), 0, "{label}: no row scan");
                assert_eq!(&got, expected, "{label}");
            }
            let label = format!("{layout:?} {rows}");
            if through_chunks {
                assert_eq!(matched.debug_dict_lifts(), Some(0), "{label}: no lift");
            }
            assert_eq!(view_strings(&in_memory_matched).await, want, "{label}");
            if through_chunks {
                let codes = sorted_rows(&matched).await;
                assert_eq!(codes.len(), rows, "{label}");
                assert_eq!(codes, sorted_rows(&in_memory_matched).await, "{label}");
            }
        }
    }
}
