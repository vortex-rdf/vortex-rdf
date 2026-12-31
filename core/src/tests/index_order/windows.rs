//! Windows and partitions of a served view are slices of its rows in the
//! index's order, served in turn: plain, nested, through the probe API, over
//! wide row ids and child chunks, and of a file run located only when first
//! read.

use super::*;

/// A window of a served view is the slice of its rows in the index's order
/// and stays served: neither the window nor its count and read sorts ids,
/// windows nest, and a window's streams and quads read its rows in order. In
/// memory and on file.
#[tokio::test]
async fn windows_are_slices_of_index_order() {
    for (tag, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let n = want.len();
        for (offset, limit) in [
            (0, 10),
            (10, 100),
            (n / 2, n / 4),
            (n - 1, 5),
            (n, 5),
            (0, 0),
        ] {
            let rec = Recorder::start();
            let w = p.window(offset, limit).await.unwrap();
            let got = window_rows(&w).await;
            assert_eq!(
                got,
                slice_of(&want, offset, limit),
                "{tag} ({offset}, {limit})"
            );
            assert_eq!(
                w.size().await.unwrap(),
                got.len(),
                "{tag} ({offset}, {limit}) size"
            );
            assert_eq!(
                ids_sorted(&rec),
                0,
                "{tag} ({offset}, {limit}) sorts no ids"
            );
            if !got.is_empty() {
                assert_eq!(
                    served_component(&w),
                    Some("index:posg"),
                    "{tag} ({offset}, {limit})"
                );
            }
        }
        let w = p.window(10, 100).await.unwrap();
        let inner = w.window(5, 50).await.unwrap();
        assert_eq!(row_list(&inner).await, want[15..65], "{tag} nested");
        assert_eq!(served_component(&inner), Some("index:posg"), "{tag} nested");
        assert_eq!(
            row_list(&w.window(95, 50).await.unwrap()).await,
            want[105..110],
            "{tag} nested past the outer window"
        );
        assert_eq!(
            collect_code_chunks(&w, &QuadColumn::ALL, 32).await.0,
            want[10..110],
            "{tag} chunks"
        );
        assert_eq!(
            struct_chunk_codes(&collect_row_chunks(&w, 32).await),
            want[10..110],
            "{tag} rows"
        );
        let quads = p.quads_vec().await.unwrap();
        assert_eq!(w.quads_vec().await.unwrap(), quads[10..110], "{tag} quads");
    }
}

/// The partitions of a served view are served windows that read, in turn,
/// the view in the index's order. In memory and on file.
#[tokio::test]
async fn partitions_concatenate_to_index_order() {
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        assert_eq!(served_component(&p), Some("index:posg"), "{residency}");
        let (parts, got) = partition_rows(&p, 4).await;
        assert_eq!(parts, 4, "{residency}");
        assert_eq!(got, want, "{residency}");
    }
}

/// The probe API, as the bindings call it: a windowed probe of a served
/// pattern is the index-order slice, and its count is the view's size. In
/// memory and on file.
#[tokio::test]
async fn probe_windows_follow_index_order() {
    for (residency, _dir, store) in served_stores().await {
        let (p, want) = p2_view(&store).await;
        let probe = Probe::parse(None, Some("<http://example.org/p2>"), None, None).unwrap();
        let w = store
            .run_probe(&probe.clone().window(10, Some(100)))
            .await
            .unwrap();
        assert_eq!(row_list(&w).await, want[10..110], "{residency}");
        assert_eq!(
            store.count_probe(&probe).await.unwrap(),
            p.size().await.unwrap(),
            "{residency}"
        );
    }
}

/// Row ids past `u32::MAX` through served windows and partitions: the same
/// rows as the index-order slices of an unindexed twin's.
#[tokio::test]
async fn wide_row_ids_through_served_windows() {
    let _base = crate::store::test_hooks::RowIdBase::set((1 << 32) + 5);
    let quads = modular_quads(2_000, 7, 11);
    let store = built_store(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let twin = built_store(quads, LayoutStrategy::Dictionary, vec![]).await;
    let p = matched_view(&store, None, Some(&iri("p2")), None, None).await;
    assert_eq!(served_component(&p), Some("index:posg"));
    let want = posg(row_list(&matched_view(&twin, None, Some(&iri("p2")), None, None).await).await);
    for (offset, limit) in [(0, 10), (100, 50), (200, 1_000)] {
        let w = p.window(offset, limit).await.unwrap();
        assert_eq!(
            row_list(&w).await,
            slice_of(&want, offset, limit),
            "({offset}, {limit})"
        );
    }
    assert_eq!(partition_rows(&p, 3).await.1, want);
    // A keep of half the objects, and a chain of one, filter the same rows.
    let objects = objects_of(&want);
    let kept_objects: Vec<TermCode> = objects.iter().copied().step_by(2).collect();
    let kept = p
        .keep(QuadColumn::O, &Keep::set(kept_objects.iter().copied()))
        .await
        .unwrap();
    let filtered: Vec<[TermCode; 4]> = want
        .iter()
        .copied()
        .filter(|row| kept_objects.contains(&row[2]))
        .collect();
    assert_eq!(row_list(&kept).await, filtered, "a keep");
    assert_eq!(kept.size().await.unwrap(), filtered.len(), "its count");
    let o3 = plain_literal("object 3");
    let o3_code = store
        .dict_reader()
        .unwrap()
        .encode(&o3.to_string())
        .await
        .unwrap()
        .unwrap();
    let window = p.window(0, want.len()).await.unwrap();
    let chained = window
        .match_pattern(None, None, Some(&o3), None)
        .await
        .unwrap();
    let o3_rows: Vec<[TermCode; 4]> = want
        .iter()
        .copied()
        .filter(|row| row[2] == o3_code)
        .collect();
    assert!(!o3_rows.is_empty());
    assert_eq!(row_list(&chained).await, o3_rows, "a chain");
}

/// A located file run spanning several child leaves, windowed across their
/// boundaries: each window is the index-order slice.
#[tokio::test]
async fn windows_across_child_chunks() {
    let quads = modular_quads(2_000, 7, 11);
    let (_dir, path) =
        write_chunked_store(&quads, 32, Some(IndexType::SecondaryByCopy), false, None).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let (p, want) = p2_view(&store).await;
    assert_eq!(served_component(&p), Some("index:posg"));
    let n = want.len();
    for (offset, limit) in [(31, 2), (30, 70), (0, n)] {
        let w = p.window(offset, limit).await.unwrap();
        assert_eq!(
            row_list(&w).await,
            slice_of(&want, offset, limit),
            "({offset}, {limit})"
        );
        assert_eq!(
            collect_code_chunks(&w, &QuadColumn::ALL, 16).await.0,
            slice_of(&want, offset, limit),
            "({offset}, {limit}) chunks"
        );
    }
}

/// A served file run the index cannot locate (a string layout's, whose
/// keys are not binary-searched, or a run a residual graph filters) is read
/// once by row index, then narrowed: a run whose rows are contiguous in the
/// child (no residual) as a located range, a residual one's scattered rows
/// as kept rows. Two windows and a partitioning of each give the quads in
/// the index's order, and the run is located once across them.
#[tokio::test]
async fn unlocated_runs_read_once_then_narrow() {
    let quads = modular_quads(5_000, 7, 11);
    let graphed = graphed_quads(5_000);
    let p2 = iri("p2");
    let default = GraphName::DefaultGraph;
    // Each view beside the unindexed twin's match, sorted (p, o, s, g) as
    // its layout's index sorts, by spelling or by code, and whether its
    // narrowings are located ranges.
    let mut views = Vec::new();
    let mut dirs = Vec::new();
    let twin = built_store(quads.clone(), LayoutStrategy::Default, vec![]).await;
    let want = posg_quads(
        &matched_view(&twin, None, Some(&p2), None, None)
            .await
            .quads_vec()
            .await
            .unwrap(),
    );
    for layout in [LayoutStrategy::Default, LayoutStrategy::TypedObject] {
        let (dir, path) =
            write_store_file(quads.clone(), layout, vec![IndexType::SecondaryByCopy]).await;
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        views.push((
            format!("{layout:?} ?p2??"),
            matched_view(&store, None, Some(&p2), None, None).await,
            want.clone(),
            true,
        ));
        dirs.push(dir);
    }
    let (dir, path) = write_store_file(
        graphed.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let twin = built_store(graphed, LayoutStrategy::Default, vec![]).await;
    // The scattered run: its kept rows are those the residual graph keeps.
    views.push((
        "Dictionary ?p2?g".into(),
        matched_view(&store, None, Some(&p2), None, Some(&default)).await,
        posg_coded_quads(
            &matched_view(&twin, None, Some(&p2), None, Some(&default))
                .await
                .quads_vec()
                .await
                .unwrap(),
        ),
        false,
    ));
    dirs.push(dir);

    for (tag, view, want, located) in views {
        let n = want.len();
        assert!(n > 100, "{tag}: a run to narrow");
        assert!(served_component(&view).is_some(), "{tag}: served");
        assert_eq!(view.debug_serve_row_range(), None, "{tag}: unlocated");
        let rec = Recorder::start();
        for (offset, limit) in [(10, 100), (n / 2, n / 4)] {
            let w = view.window(offset, limit).await.unwrap();
            let got: Vec<[String; 4]> =
                w.quads_vec().await.unwrap().iter().map(spellings).collect();
            assert_eq!(
                got,
                slice_of(&want, offset, limit),
                "{tag} ({offset}, {limit})"
            );
            assert!(
                served_component(&w).is_some(),
                "{tag} ({offset}, {limit}): served"
            );
            assert_eq!(
                w.debug_serve_row_range().is_some(),
                located,
                "{tag} ({offset}, {limit}): a located range, else kept rows"
            );
        }
        let parts = view
            .partitions(std::num::NonZeroUsize::new(3).unwrap())
            .await
            .unwrap();
        let mut got = Vec::new();
        for part in &parts {
            assert!(
                served_component(part).is_some(),
                "{tag}: a served partition"
            );
            got.extend(part.quads_vec().await.unwrap().iter().map(spellings));
        }
        assert_eq!(got, want, "{tag}: partitions");
        assert_eq!(
            rec.count(&Event::ServedRunLocated),
            1,
            "{tag}: located once"
        );
    }
}

/// A served view of a string-layout file (Default or TypedObject, by copy),
/// whose columns no probe reads, reads its narrowed rows from the child at
/// their positions: a 4-row window from its middle, each of 4 partitions,
/// and a match on an object chained on a window answer as the same view of
/// the store read into memory, in the same order.
#[tokio::test]
async fn string_served_views_read_their_positions() {
    // The run lists its rows by object, so its first 400 hold objects 0 and 1.
    let object = plain_literal("object 1");
    for layout in [LayoutStrategy::Default, LayoutStrategy::TypedObject] {
        let (_dir, path) = write_store_file(
            modular_quads(20_000, 7, 11),
            layout,
            vec![IndexType::SecondaryByCopy],
        )
        .await;
        let file = VortexRdfStore::from_file(&path).await.unwrap();
        let memory = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
        let tag = format!("{layout:?}");
        let on_file = matched_view(&file, None, Some(&iri("p2")), None, None).await;
        let in_memory = matched_view(&memory, None, Some(&iri("p2")), None, None).await;
        assert_eq!(served_component(&on_file), Some("index:posg"), "{tag}");
        let n = on_file.size().await.unwrap();
        assert_eq!(n, in_memory.size().await.unwrap(), "{tag}: size");
        assert_eq!(
            on_file
                .window(n / 2, 4)
                .await
                .unwrap()
                .quads_vec()
                .await
                .unwrap(),
            in_memory
                .window(n / 2, 4)
                .await
                .unwrap()
                .quads_vec()
                .await
                .unwrap(),
            "{tag}: a window"
        );
        let four = std::num::NonZeroUsize::new(4).unwrap();
        let file_parts = on_file.partitions(four).await.unwrap();
        let memory_parts = in_memory.partitions(four).await.unwrap();
        assert_eq!(file_parts.len(), memory_parts.len(), "{tag}: partitions");
        for (k, (file_part, memory_part)) in file_parts.iter().zip(&memory_parts).enumerate() {
            assert_eq!(
                file_part.quads_vec().await.unwrap(),
                memory_part.quads_vec().await.unwrap(),
                "{tag}: partition {k}"
            );
        }
        let chained = |view: VortexRdfStore| {
            let object = object.clone();
            async move {
                let window = view.window(0, 400).await.unwrap();
                let matched = window
                    .match_pattern(None, None, Some(&object), None)
                    .await
                    .unwrap();
                matched.quads_vec().await.unwrap()
            }
        };
        let file_chained = chained(on_file.clone()).await;
        assert!(!file_chained.is_empty(), "{tag}: the chain matches rows");
        assert_eq!(
            file_chained,
            chained(in_memory.clone()).await,
            "{tag}: chained"
        );
    }
}

/// A narrowed served view of a string-layout file reads its positions by a
/// scan bounded to the rows they span, never to the whole index child: the
/// scan's row range bounds the splits Vortex plans, which it would otherwise
/// plan over every chunk of the child's columns on each read.
#[tokio::test]
async fn string_served_positions_scan_their_span() {
    let (_dir, path) = write_store_file(
        graphed_quads(20_000),
        LayoutStrategy::Default,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    // The default graph, a residual, keeps rows scattered over the run, so
    // the partitions' positions have holes.
    let view = matched_view(
        &store,
        None,
        Some(&iri("p2")),
        None,
        Some(&GraphName::DefaultGraph),
    )
    .await;
    assert_eq!(served_component(&view), Some("index:posg"));
    let n = view.size().await.unwrap();
    let rec = Recorder::start();
    for part in view
        .partitions(std::num::NonZeroUsize::new(4).unwrap())
        .await
        .unwrap()
    {
        part.quads_vec().await.unwrap();
    }
    view.window(n / 2, 4)
        .await
        .unwrap()
        .quads_vec()
        .await
        .unwrap();
    let spans = rec.picked(|e| match e {
        Event::ServedPositionsScanned(rows) => Some(rows.clone()),
        _ => None,
    });
    assert!(!spans.is_empty(), "the reads scan their positions");
    for rows in &spans {
        assert!(
            rows.end - rows.start <= n as u64,
            "a positions scan spans at most the {n}-row view, not the child: {rows:?}"
        );
    }
}

/// 2,000 subjects, `s0000` to `s1999`, each with four `big` objects, two of
/// them in `g0` and two in `g1`, and two `small` ones in `g0`: the run of
/// `big` a bound graph narrows to half its rows.
fn checked_run_quads() -> Vec<Quad> {
    let mut quads = Vec::new();
    for i in 0..2_000 {
        let subject = format!("http://example.org/s{i:04}");
        for k in 0..4 {
            let (object, graph) = (format!("v{k}"), numbered_graph(k % 2));
            quads.push(make_quad(
                &subject,
                "http://example.org/big",
                &object,
                graph,
            ));
        }
        for k in 0..2 {
            let object = format!("w{k}");
            let small = "http://example.org/small";
            quads.push(make_quad(&subject, small, &object, numbered_graph(0)));
        }
    }
    quads
}

/// The codes, in a store of [`checked_run_quads`], of `big`, of `g1`, then of
/// each subject `subjects` numbers, in that order.
async fn checked_run_codes(store: &VortexRdfStore, subjects: &[usize]) -> Vec<TermCode> {
    let dict = store.dict_reader().unwrap();
    let mut spellings = vec![
        "<http://example.org/big>".to_string(),
        "<http://example.org/g1>".to_string(),
    ];
    spellings.extend(
        subjects
            .iter()
            .map(|i| format!("<http://example.org/s{i:04}>")),
    );
    let mut codes = Vec::new();
    for spelling in &spellings {
        codes.push(dict.encode(spelling).await.unwrap().expect(spelling));
    }
    codes
}

/// A probe's code rows through the general match (`run_probe`), or through
/// the probe reads (`probe_codes`), in its order.
async fn checked_rows(store: &VortexRdfStore, probe: &Probe, general: bool) -> Vec<[TermCode; 4]> {
    match general {
        true => row_list(&store.run_probe(probe).await.unwrap()).await,
        false => probe_rows(store, probe).await,
    }
}

/// Every window of a probe whose run its graph check narrows is the slice
/// of the probe's whole read from the window's offset, and its count that
/// slice's rows: through the general match and the probe reads, plain and
/// with subject keeps its run declines, in every residency and under either
/// index. Over 2,000 subjects of four `big` objects each, half of them in
/// `g1`, `(? big ? g1)`: whole, and kept to its first 1,500 subjects and to
/// five subjects, four of them in the range. By copy in memory, where the
/// graph is checked inside the run, the run serves every read of the match
/// in the index's order, a window as far as its last row.
#[tokio::test]
async fn windows_of_a_checked_run_are_slices_of_its_read() {
    let quads = checked_run_quads();
    for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![index]).await;
        for (residency, store) in &stores {
            let codes = checked_run_codes(store, &[0, 1_500, 3, 120, 700, 1_400, 1_800]).await;
            let whole = Probe::from(CodePattern::new(None, Some(codes[0]), None, Some(codes[1])));
            let kept = whole
                .clone()
                .keep(QuadColumn::S, Keep::range(codes[2]..codes[3]))
                .keep(QuadColumn::S, Keep::set(codes[4..].to_vec()));
            let cases = [
                (
                    "whole",
                    whole,
                    4_000,
                    vec![
                        (0, Some(7)),
                        (1, Some(3)),
                        (100, Some(50)),
                        (3_990, Some(50)),
                        (5, None),
                    ],
                ),
                (
                    "kept",
                    kept,
                    8,
                    vec![
                        (0, Some(7)),
                        (0, Some(3)),
                        (1, Some(3)),
                        (3, Some(4)),
                        (6, Some(5)),
                        (2, None),
                    ],
                ),
            ];
            for (label, probe, len, windows) in cases {
                for (via, general) in [("general match", true), ("probe reads", false)] {
                    let what = format!("{index:?}, {residency}, {label} through the {via}");
                    let rows = checked_rows(store, &probe, general).await;
                    assert_eq!(rows.len(), len, "{what}: its rows");
                    for (offset, limit) in windows.iter().copied() {
                        let window = probe.clone().window(offset, limit);
                        let end = limit.map_or(len, |limit| len.min(offset + limit));
                        let got = checked_rows(store, &window, general).await;
                        assert_eq!(
                            got,
                            rows[offset..end],
                            "{what}: the window ({offset}, {limit:?})"
                        );
                        let count = store.count_probe(&window).await.unwrap();
                        assert_eq!(
                            count,
                            end - offset,
                            "{what}: the window's ({offset}, {limit:?}) count"
                        );
                    }
                }
            }
        }
    }
}

/// A small subject set kept of a whole run its graph check narrows is
/// located in the base, which is sorted by subject, and every read of the
/// probe takes it from there, in base order: its whole read, its windows,
/// its counts, through the general match and the probe reads. In memory none
/// of them checks the run's graph, which a location needs none of the run's
/// rows for: by copy, `(? big ? g1)` of [`checked_run_quads`] kept to five
/// subjects, two rows of each in `g1`.
#[tokio::test]
async fn subjects_kept_of_a_checked_run_leave_its_check_unrun() {
    let quads = checked_run_quads();
    let copy = vec![IndexType::SecondaryByCopy];
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, copy).await;
    for (residency, store) in &stores {
        let codes = checked_run_codes(store, &[3, 120, 700, 1_400, 1_800]).await;
        let probe = Probe::from(CodePattern::new(None, Some(codes[0]), None, Some(codes[1])))
            .keep(QuadColumn::S, Keep::set(codes[2..].to_vec()));
        for (via, general) in [("general match", true), ("probe reads", false)] {
            let what = format!("{residency}, through the {via}");
            let rec = Recorder::start();
            let rows = checked_rows(store, &probe, general).await;
            let window = checked_rows(store, &probe.clone().window(3, Some(4)), general).await;
            let count = store.count_probe(&probe).await.unwrap();
            let capped = store
                .count_probe(&probe.clone().window(1, Some(5)))
                .await
                .unwrap();
            assert_eq!(rows.len(), 10, "{what}: its rows");
            assert!(rows.is_sorted(), "{what}: its rows in base order");
            assert_eq!(window, rows[3..7], "{what}: its window");
            assert_eq!((count, capped), (10, 5), "{what}: its counts");
            assert!(
                rec.count_where(|e| matches!(e, Event::SubjectsLocated(_))) > 0,
                "{what}: its subjects located in the base"
            );
            if *residency != "on file" {
                let checked: u64 = rec
                    .picked(|e| match e {
                        Event::ComponentChecked(rows) => Some(*rows),
                        _ => None,
                    })
                    .iter()
                    .sum();
                assert_eq!(checked, 0, "{what}: rows of the run checked");
            }
        }
    }
}
