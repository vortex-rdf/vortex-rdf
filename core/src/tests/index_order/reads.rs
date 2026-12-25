//! A served view's streams, one-shot reads and export read its rows off the
//! index, in the index's order: on every layout, in memory and on file, over
//! an encoded base, for a TypedObject view and for runs small enough to read
//! point by point. What does not depend on order reads as
//! before, and `sort_order` reports the order the reads follow.

use super::*;
use crate::store::view::selection::point_sized;

/// Every stream of a served view reads its rows off the index, in its
/// order, once off the plan with no read of the base chosen, a row at a
/// time or many, any columns in any order, and the one-shot read agrees:
/// `?p2??` over the run the index locates, in `index:posg`'s (o, s) order;
/// `??o?` and `?po?`, whose index order is base order, in base order; and
/// `?p2?g`, the default graph every row is in, in `index:posg`'s order: on
/// file over the rows the plan's filter keeps, in memory as `?p2??`, the
/// graph leaving the match. In memory and on file.
#[tokio::test]
async fn streams_follow_index_order() {
    for (residency, _dir, store) in served_stores().await {
        let (p2, o3) = (iri("p2"), plain_literal("object 3"));
        let o3_view = matched_view(&store, None, None, Some(&o3), None).await;
        assert_eq!(
            served_component(&o3_view),
            Some("index:ospg"),
            "{residency} ??o?"
        );
        let default = GraphName::DefaultGraph;
        let views = vec![
            (
                "?p2??",
                matched_view(&store, None, Some(&p2), None, None).await,
                true,
            ),
            ("??o?", o3_view, false),
            (
                "?po?",
                matched_view(&store, None, Some(&p2), Some(&o3), None).await,
                false,
            ),
            (
                "?p2?g",
                matched_view(&store, None, Some(&p2), None, Some(&default)).await,
                true,
            ),
        ];
        for (name, view, object_free) in views {
            let tag = format!("{residency} {name}");
            assert!(served_component(&view).is_some(), "{tag}: served");
            let base = base_ordered_codes(&view).await;
            let want = if object_free {
                posg(base.clone())
            } else {
                base.clone()
            };
            if object_free {
                assert_eq!(served_component(&view), Some("index:posg"), "{tag}");
                assert_ne!(want, base, "{tag}: the orders differ");
            }
            for batch in [1, 64, 65_536] {
                let rec = Recorder::start();
                assert_eq!(
                    collect_code_chunks(&view, &QuadColumn::ALL, batch).await.0,
                    want,
                    "{tag} at {batch}"
                );
                assert_eq!(served_streams(&rec), 1, "{tag} at {batch}: off the plan");
                assert_eq!(
                    rec.count(&Event::ExactRead),
                    0,
                    "{tag} at {batch}: no read of the base chosen"
                );
            }
            let objects_subjects: Vec<[TermCode; 2]> = want.iter().map(|r| [r[2], r[0]]).collect();
            assert_eq!(
                collect_code_chunks(&view, &[QuadColumn::O, QuadColumn::S], 64)
                    .await
                    .0,
                objects_subjects,
                "{tag}: o, s"
            );
            let rec = Recorder::start();
            assert_eq!(
                struct_chunk_codes(&collect_row_chunks(&view, 256).await),
                want,
                "{tag}: rows"
            );
            assert_eq!(served_streams(&rec), 1, "{tag}: rows off the plan");
            assert_eq!(row_list(&view).await, want, "{tag}: one-shot");
        }
    }
}

/// A view a graph bound beside its predicate leaves scattered over the
/// predicate's run (`?p2? <default>` of [`graphed_quads`], whose every third
/// quad is in `g1`) is served by `index:posg` in memory, the graph checked
/// inside the run, as on file: its rows are the run's rows of the graph, in
/// the index's order, read one-shot and in chunks off the plan, counted (in
/// memory with no sort), and a window and an object keep of it stay served;
/// a graph keep takes its pinned code. Built in memory, read into memory and
/// on file.
#[tokio::test]
async fn graph_checked_runs_are_served() {
    let quads = graphed_quads(5_000);
    let (_dir, stores) = residencies(
        &quads,
        LayoutStrategy::Dictionary,
        IndexConfig::Copy.types(),
    )
    .await;
    let (p2, default) = (iri("p2"), GraphName::DefaultGraph);
    for (tag, store) in stores {
        let dict = store.dict_reader().unwrap();
        let default_code = dict.encode("").await.unwrap().unwrap();
        // The predicate's rows of every graph, in the index's order, those
        // of the default graph kept.
        let (_, every_graph) = p2_view(&store).await;
        let want: Vec<[TermCode; 4]> = every_graph
            .iter()
            .copied()
            .filter(|row| row[3] == default_code)
            .collect();
        assert!(
            !want.is_empty() && want.len() < every_graph.len(),
            "{tag}: some of the run"
        );
        let view = matched_view(&store, None, Some(&p2), None, Some(&default)).await;
        assert_eq!(served_component(&view), Some("index:posg"), "{tag}");
        assert_eq!(row_list(&view).await, want, "{tag}: in the index's order");
        let rec = Recorder::start();
        assert_eq!(view.size().await.unwrap(), want.len(), "{tag}: size");
        // A file run read under the graph's filter sorts its ids to
        // count them.
        if tag != "on file" {
            assert_eq!(ids_sorted(&rec), 0, "{tag}: counted without a sort");
        }
        for batch in [1, 64, 65_536] {
            let rec = Recorder::start();
            assert_eq!(
                collect_code_chunks(&view, &QuadColumn::ALL, batch).await.0,
                want,
                "{tag} at {batch}"
            );
            assert_eq!(served_streams(&rec), 1, "{tag} at {batch}: off the plan");
        }
        let window = view.window(5, 100).await.unwrap();
        assert_eq!(served_component(&window), Some("index:posg"), "{tag}");
        assert_eq!(row_list(&window).await, want[5..105], "{tag}: a window");
        let objects = objects_of(&want);
        let keep = Keep::set([objects[1], objects[4]]);
        let kept = view.keep(QuadColumn::O, &keep).await.unwrap();
        let expected: Vec<[TermCode; 4]> = want
            .iter()
            .copied()
            .filter(|row| keep.admits(row[2]))
            .collect();
        assert!(!expected.is_empty(), "{tag}");
        assert_eq!(served_component(&kept), Some("index:posg"), "{tag}");
        assert_eq!(row_list(&kept).await, expected, "{tag}: an object keep");
        let graph = view
            .keep(QuadColumn::G, &Keep::set([default_code]))
            .await
            .unwrap();
        assert_eq!(row_list(&graph).await, want, "{tag}: a graph keep");
    }
}

/// The same on a string layout: a served `?p??` view's row chunks and its
/// `quads_vec` follow (p, o, s, g) over the terms' N-Triples spellings.
#[tokio::test]
async fn memory_string_streams_follow_index_order() {
    let (_dir, store) = memory_store(LayoutStrategy::Default).await;
    let p = matched_view(&store, None, Some(&iri("p2")), None, None).await;
    assert_eq!(served_component(&p), Some("index:posg"));
    let unserved = p.debug_unserved().await.unwrap().quads_vec().await.unwrap();
    let want = posg_quads(&unserved);
    let chunks = collect_row_chunks(&p, 256).await;
    let rows: Vec<(String, String)> = chunk_subjects(&chunks)
        .into_iter()
        .zip(chunk_strings(&chunks, "o"))
        .collect();
    let want_rows: Vec<(String, String)> =
        want.iter().map(|q| (q[0].clone(), q[2].clone())).collect();
    assert_eq!(rows, want_rows);
    let quads: Vec<[String; 4]> = p.quads_vec().await.unwrap().iter().map(spellings).collect();
    assert_eq!(quads, want);
}

/// The N-Quads export of a served view writes its rows in the order
/// `quads_vec` reads them, the index's, not base order. In memory and on
/// file.
#[tokio::test]
async fn export_follows_index_order() {
    for (residency, _dir, store) in served_stores().await {
        let p = matched_view(&store, None, Some(&iri("p2")), None, None).await;
        let mut out = Vec::new();
        crate::export_rdf(p.clone(), &mut out, oxrdfio::RdfFormat::NQuads)
            .await
            .unwrap();
        let exported: Vec<Quad> = oxrdfio::RdfParser::from_format(oxrdfio::RdfFormat::NQuads)
            .for_reader(out.as_slice())
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        let quads = p.quads_vec().await.unwrap();
        assert_eq!(exported, quads, "{residency}");
        let unserved = p.debug_unserved().await.unwrap().quads_vec().await.unwrap();
        assert_ne!(
            quads, unserved,
            "{residency}: the index's order is not base order"
        );
    }
}

/// On file too, a served view's code and row streams keep the index's
/// order, and a string layout's row chunks decode, in order, to the quads
/// `quads_vec` reads.
#[tokio::test]
async fn file_streams_of_codes_and_strings() {
    let (_dir, store) = file_store().await;
    let (p, want) = p2_view(&store).await;
    assert_eq!(collect_code_chunks(&p, &QuadColumn::ALL, 100).await.0, want);
    assert_eq!(struct_chunk_codes(&collect_row_chunks(&p, 100).await), want);

    let (_dir, path) = write_store_file(
        modular_quads(2_000, 7, 11),
        LayoutStrategy::Default,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let p = matched_view(&store, None, Some(&iri("p2")), None, None).await;
    assert_eq!(served_component(&p), Some("index:posg"));
    assert_eq!(
        decoded_chunks(&p, 50).await,
        p.shared_quads_vec().await.unwrap()
    );
}

/// TypedObject's row chunks, in both residencies, read a served view in the
/// index's order: decoded, they are `quads_vec`'s rows in its order.
#[tokio::test]
async fn typed_object_row_chunks_follow_index_order() {
    let (_dir, path) = write_store_file(
        modular_quads(5_000, 7, 11),
        LayoutStrategy::TypedObject,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    for in_memory in [false, true] {
        let store = if in_memory {
            VortexRdfStore::from_file_in_memory(&path).await
        } else {
            VortexRdfStore::from_file(&path).await
        }
        .unwrap();
        let p = matched_view(&store, None, Some(&iri("p2")), None, None).await;
        assert_eq!(served_component(&p), Some("index:posg"));
        assert_eq!(
            decoded_chunks(&p, 256).await,
            p.shared_quads_vec().await.unwrap(),
            "in_memory={in_memory}"
        );
    }
}

/// An in-memory store read off a file keeps its columns encoded, so its
/// base cannot hand out code primitives, and a gather at a served run's ids,
/// in the index's order, would decode them out of order. Its served code and
/// row streams read their chunks off the index component instead, chunks
/// exactly `batch_rows` long but the last, in the index's order: slices of
/// the run for a plain view and a window, read ahead a piece of whole chunks
/// at a time from the first chunk on, every row once
/// ([`encoded_memory_code_streams_read_a_wide_run_ahead`]), and the rows read
/// point by point at their positions for a keep, a chunk at a time, as a file
/// view reads them. A built store, whose code columns its shared cache hands
/// out, keeps gathering the base.
#[tokio::test]
async fn encoded_memory_streams_read_off_the_component() {
    // The chunks read off the component point by point (`pointed`), else
    // those sliced off it.
    let component_rows = |rec: &Recorder, pointed: bool| {
        rec.picked(|e| match (e, pointed) {
            (Event::ServedComponentChunk(rows), false)
            | (Event::ServedComponentPoints(rows), true) => Some(*rows),
            _ => None,
        })
    };
    let (_dir, store) = memory_store(LayoutStrategy::Dictionary).await;
    let p2 = iri("p2");
    let p = matched_view(&store, None, Some(&p2), None, None).await;
    let want = posg(base_ordered_codes(&p).await);
    let window = p.window(100, 2_000).await.unwrap();
    let kept = p
        .keep(
            QuadColumn::O,
            &Keep::set(objects_of(&want).into_iter().step_by(2)),
        )
        .await
        .unwrap();
    let mut views = vec![
        ("plain", p.clone(), want.clone(), false),
        ("window", window, slice_of(&want, 100, 2_000), false),
    ];
    let kept_want = row_list(&kept).await;
    views.push(("keep", kept, kept_want, true));
    for (tag, view, want, pointed) in views {
        assert!(served_component(&view).is_some(), "{tag}: served");
        // How a stream that handed out chunks of `sizes` rows read them off
        // the component: each one point by point for a keep, else slices
        // read ahead from the first chunk on, every row once.
        let read_off_the_component = |rec: &Recorder, sizes: &[usize], what: &str| {
            let read = component_rows(rec, pointed);
            if pointed {
                assert_eq!(read, sizes, "{tag}: each {what} chunk off the component");
            } else {
                assert_eq!(
                    read[0], sizes[0],
                    "{tag}: the first {what} chunk alone first"
                );
                assert_eq!(
                    read.iter().sum::<usize>(),
                    want.len(),
                    "{tag}: every row off the component once"
                );
                assert!(
                    read.len() < sizes.len(),
                    "{tag}: whole {what} chunks a piece: {read:?}"
                );
            }
            assert!(component_rows(rec, !pointed).is_empty(), "{tag}: one way");
        };
        let rec = Recorder::start();
        let (rows, sizes) = collect_code_chunks(&view, &QuadColumn::ALL, 64).await;
        assert_eq!(rows, want, "{tag}: code chunks in the index's order");
        assert!(
            sizes[..sizes.len() - 1].iter().all(|&n| n == 64),
            "{tag}: code chunks of exactly 64 rows but the last: {sizes:?}"
        );
        read_off_the_component(&rec, &sizes, "code");
        let rec = Recorder::start();
        let chunks = collect_row_chunks(&view, 256).await;
        assert_eq!(struct_chunk_codes(&chunks), want, "{tag}: row chunks");
        let lens: Vec<usize> = chunks.iter().map(|c| c.len()).collect();
        read_off_the_component(&rec, &lens, "row");
    }
    // A built store's code columns come from its shared cache: no chunk off
    // the component.
    let built = built_store(
        modular_quads(20_000, 7, 11),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let p = matched_view(&built, None, Some(&p2), None, None).await;
    let rec = Recorder::start();
    assert_eq!(
        collect_code_chunks(&p, &QuadColumn::ALL, 64).await.0,
        posg(base_ordered_codes(&p).await)
    );
    assert!(
        component_rows(&rec, false).is_empty() && component_rows(&rec, true).is_empty(),
        "a built store gathers its base"
    );
}

/// The rows of each chunk an in-memory served stream read off its index
/// component by Vortex (a slice of its run, or a take), in order.
fn component_chunks(rec: &Recorder) -> Vec<usize> {
    rec.picked(|e| match e {
        Event::ServedComponentChunk(rows) => Some(*rows),
        _ => None,
    })
}

/// The copy's columns each read of a served view's codes took off it, in
/// order: those asked that the view's terms leave free.
fn served_codes_read(rec: &Recorder) -> Vec<Vec<&'static str>> {
    rec.picked(|e| match e {
        Event::ServedCodesRead(columns) => Some(columns.clone()),
        _ => None,
    })
}

/// The columns each chunk a served read took off its copy handed its
/// decode, by the chunk's field names, in order.
fn served_columns_read(rec: &Recorder) -> Vec<Vec<String>> {
    rec.picked(|e| match e {
        Event::ServedColumnsRead(columns) => Some(columns.clone()),
        _ => None,
    })
}

/// An encoded in-memory code stream over a run wider than the point-read
/// cap reads it ahead, as a file stream's scan does: slices of the run off
/// the component, the first one chunk long, the next four chunks, and each
/// later one as many whole chunks as an in-memory chunk's rows hold (1,000
/// rows here: fifteen 64-row chunks), each decoded once and cut into the
/// chunks it holds, exactly `batch_rows` long but the last. A stream stopped
/// after its first chunk has read that chunk alone.
#[tokio::test]
async fn encoded_memory_code_streams_read_a_wide_run_ahead() {
    let (_dir, store) = memory_store(LayoutStrategy::Dictionary).await;
    let p = matched_view(&store, None, Some(&iri("p2")), None, None).await;
    let want = posg(base_ordered_codes(&p).await);
    assert!(!point_sized(want.len() as u64), "a run past the cap");
    let _chunk = crate::store::test_hooks::ForcedChunkRows::set(1_000);
    let rec = Recorder::start();
    let (rows, sizes) = collect_code_chunks(&p, &QuadColumn::ALL, 64).await;
    assert_eq!(rows, want, "the view's rows in the index's order");
    assert!(
        sizes[..sizes.len() - 1].iter().all(|&n| n == 64),
        "chunks of exactly 64 rows but the last: {sizes:?}"
    );
    let mut pieces = vec![64, 256];
    pieces.extend(crate::store::array::batch_ranges(want.len() - 320, 960).map(|rows| rows.len()));
    assert_eq!(
        component_chunks(&rec),
        pieces,
        "read ahead in growing pieces"
    );
    assert_eq!(
        rec.count(&Event::CodeBatchCut),
        sizes.len() - 1,
        "every chunk cut off its piece but the first, a piece of its own"
    );
    let rec = Recorder::start();
    let mut stream = p.code_chunks(&QuadColumn::ALL, 64).unwrap();
    let first = stream.next().await.unwrap().unwrap();
    drop(stream);
    assert_eq!(first[0].len(), 64, "the first chunk");
    assert_eq!(component_chunks(&rec), [64], "the first chunk alone read");
}

/// An encoded in-memory code stream reading a wide run ahead decodes off
/// each piece only the columns asked that the view's terms leave free, each
/// once however often it is asked, and fills a pinned one with its code, as
/// a point-sized run's point reads do
/// ([`point_sized_served_runs_read_only_the_unpinned_codes_asked`]): each
/// piece is cut to those columns before its decode, so a piece small enough
/// to read point by point (the first ones of 64-row chunks) reads only them,
/// and a stream asked only for pinned columns reads none.
#[tokio::test]
async fn encoded_memory_code_streams_decode_only_the_free_columns() {
    let (_dir, store) = memory_store(LayoutStrategy::Dictionary).await;
    let p = matched_view(&store, None, Some(&iri("p2")), None, None).await;
    let want = posg(base_ordered_codes(&p).await);
    let _chunk = crate::store::test_hooks::ForcedChunkRows::set(1_000);
    let each_piece = |rec: &Recorder, free: &[&'static str]| {
        let pieces = component_chunks(rec).len();
        assert!(pieces > 1, "a run read in pieces");
        vec![free.to_vec(); pieces]
    };
    // The columns each piece's decode was handed: the free ones, by name.
    let handed = |rec: &Recorder, free: &[&str]| {
        vec![
            free.iter().map(|name| name.to_string()).collect::<Vec<_>>();
            component_chunks(rec).len()
        ]
    };
    let rec = Recorder::start();
    let (rows, _) =
        collect_code_chunks(&p, &[QuadColumn::O, QuadColumn::S, QuadColumn::O], 64).await;
    let asked: Vec<_> = want.iter().map(|&[s, _, o, _]| [o, s, o]).collect();
    assert_eq!(rows, asked, "the columns asked, in their order");
    assert_eq!(
        served_codes_read(&rec),
        each_piece(&rec, &["s", "o"]),
        "each free column once"
    );
    assert_eq!(
        served_columns_read(&rec),
        handed(&rec, &["s", "o"]),
        "each piece cut to the free columns"
    );
    let rec = Recorder::start();
    let (rows, _) = collect_code_chunks(&p, &QuadColumn::ALL, 64).await;
    assert_eq!(rows, want, "the pinned predicate filled");
    assert_eq!(
        served_codes_read(&rec),
        each_piece(&rec, &["s", "o", "g"]),
        "all but the predicate"
    );
    assert_eq!(
        served_columns_read(&rec),
        handed(&rec, &["s", "o", "g"]),
        "each piece cut to all but the predicate"
    );
    let rec = Recorder::start();
    let (rows, _) = collect_code_chunks(&p, &[QuadColumn::P], 64).await;
    let asked: Vec<_> = want.iter().map(|&[_, p, _, _]| [p]).collect();
    assert_eq!(rows, asked, "the pinned predicate alone");
    assert_eq!(
        served_codes_read(&rec),
        each_piece(&rec, &[]),
        "no column decoded"
    );
    assert_eq!(
        served_columns_read(&rec),
        handed(&rec, &[]),
        "each piece cut to no column"
    );
}

/// An encoded in-memory row stream over a run wider than the point-read cap
/// reads it as the code stream does
/// ([`encoded_memory_code_streams_read_a_wide_run_ahead`]): slices of the
/// run off the component growing from one chunk to as many whole chunks as
/// an in-memory chunk's rows hold (1,000 rows here: three 256-row chunks),
/// only the columns the view's terms leave free decoded off each, and each
/// chunk the rows' primary-named `(s, p, o, g)` struct, exactly
/// `batch_rows` long but the last.
#[tokio::test]
async fn encoded_memory_row_streams_read_a_wide_run_ahead() {
    let (_dir, store) = memory_store(LayoutStrategy::Dictionary).await;
    let p = matched_view(&store, None, Some(&iri("p2")), None, None).await;
    let want = posg(base_ordered_codes(&p).await);
    let _chunk = crate::store::test_hooks::ForcedChunkRows::set(1_000);
    let rec = Recorder::start();
    let chunks = collect_row_chunks(&p, 256).await;
    assert_eq!(
        struct_chunk_codes(&chunks),
        want,
        "the rows in the index's order"
    );
    let sizes: Vec<usize> = chunks.iter().map(|chunk| chunk.len()).collect();
    assert!(
        sizes[..sizes.len() - 1].iter().all(|&n| n == 256),
        "chunks of exactly 256 rows but the last: {sizes:?}"
    );
    let mut pieces = vec![256];
    pieces.extend(crate::store::array::batch_ranges(want.len() - 256, 768).map(|rows| rows.len()));
    assert_eq!(
        component_chunks(&rec),
        pieces,
        "read ahead in growing pieces"
    );
    assert_eq!(
        rec.count(&Event::CodeBatchCut),
        sizes.len() - 1,
        "every chunk cut off its piece but the first, a piece of its own"
    );
    assert_eq!(
        served_codes_read(&rec),
        vec![vec!["s", "o", "g"]; pieces.len()],
        "the pinned predicate filled"
    );
}

/// Asserts that `view`, an in-memory view served off a Dictionary store's
/// index component, reads its rows (`want`, in the index's order) as a file
/// view reads them: point by point through the component's probes, never
/// sliced or taken off the component by Vortex. Its code chunks and row
/// chunks a chunk of the stream's batch at a time, its one-shot code read at
/// once, and its decoded chunks a forced 64 rows at a time.
async fn reads_point_by_point(view: &VortexRdfStore, want: &[[TermCode; 4]], tag: &str) {
    let pointed = |rec: &Recorder| {
        rec.picked(|e| match e {
            Event::ServedComponentPoints(rows) => Some(*rows),
            _ => None,
        })
    };
    let taken = |rec: &Recorder| {
        rec.picked(|e| match e {
            Event::ServedComponentChunk(rows) => Some(*rows),
            _ => None,
        })
    };
    for batch in [64, 512, 65_536] {
        let rec = Recorder::start();
        let (rows, sizes) = collect_code_chunks(view, &QuadColumn::ALL, batch).await;
        assert_eq!(
            rows, want,
            "{tag}, batch {batch}: code chunks in the index's order"
        );
        assert_eq!(
            pointed(&rec),
            sizes,
            "{tag}, batch {batch}: each code chunk point by point"
        );
        assert!(
            taken(&rec).is_empty(),
            "{tag}, batch {batch}: no code chunk off the component"
        );
        assert_eq!(
            rec.count(&Event::CodeBatchCut),
            0,
            "{tag}, batch {batch}: each code chunk handed out as read"
        );
        let rec = Recorder::start();
        let chunks = collect_row_chunks(view, batch).await;
        assert_eq!(
            struct_chunk_codes(&chunks),
            want,
            "{tag}, batch {batch}: row chunks"
        );
        let lens: Vec<usize> = chunks.iter().map(|c| c.len()).collect();
        assert_eq!(
            pointed(&rec),
            lens,
            "{tag}, batch {batch}: each row chunk point by point"
        );
        assert!(
            taken(&rec).is_empty(),
            "{tag}, batch {batch}: no row chunk off the component"
        );
        assert_eq!(
            rec.count(&Event::CodeBatchCut),
            0,
            "{tag}, batch {batch}: each row chunk handed out as read"
        );
    }
    let rec = Recorder::start();
    let codes = view
        .code_columns()
        .unwrap()
        .expect("a served Dictionary view reads codes");
    assert_eq!(code_rows(&codes), want, "{tag}: the one-shot code read");
    assert_eq!(
        pointed(&rec),
        vec![want.len()],
        "{tag}: the one-shot code read, point by point"
    );
    assert!(
        taken(&rec).is_empty(),
        "{tag}: the one-shot code read, nothing off the component"
    );
    let quads = view.shared_quads_vec().await.unwrap();
    let _forced = crate::store::test_hooks::ForcedChunkRows::set(64);
    let rec = Recorder::start();
    let chunks: Vec<Vec<_>> = view.shared_quad_chunks().collect().await;
    let sizes: Vec<usize> = chunks.iter().map(Vec::len).collect();
    assert_eq!(
        pointed(&rec),
        sizes,
        "{tag}: each decoded chunk point by point"
    );
    let chunked: Vec<crate::store::SharedQuad> =
        chunks.into_iter().flatten().map(|r| r.unwrap()).collect();
    assert_eq!(chunked, quads, "{tag}: the decoded chunks");
}

/// An in-memory view's kept rows read as a file view's do: point by point
/// through the index component's probes whatever their count
/// ([`reads_point_by_point`]).
#[tokio::test]
async fn kept_rows_read_point_by_point_at_any_count() {
    let (_dir, store) = memory_store(LayoutStrategy::Dictionary).await;
    let (p, rows) = p2_view(&store).await;
    let objects: Vec<TermCode> = objects_of(&rows).into_iter().step_by(2).collect();
    let kept = p
        .keep(QuadColumn::O, &Keep::set(objects.iter().copied()))
        .await
        .unwrap();
    let want: Vec<[TermCode; 4]> = rows
        .into_iter()
        .filter(|row| objects.contains(&row[2]))
        .collect();
    assert!(
        !point_sized(want.len() as u64),
        "{} kept rows: more than a point read",
        want.len()
    );
    reads_point_by_point(&kept, &want, "kept rows").await;
}

/// An in-memory view of a run small enough to read point by point
/// ([`point_sized`]) reads it as a file view does, through the index
/// component's cached probes, in its streams too: each chunk off those
/// probes, never sliced off the component, whose slice would resolve probes
/// of its own a chunk at a time ([`reads_point_by_point`]).
#[tokio::test]
async fn point_sized_runs_read_point_by_point_in_their_streams() {
    let (_dir, store) = memory_store(LayoutStrategy::Dictionary).await;
    let (p, rows) = p2_view(&store).await;
    let window = p.window(100, 100).await.unwrap();
    let want = slice_of(&rows, 100, 100);
    assert!(point_sized(want.len() as u64), "{} rows", want.len());
    reads_point_by_point(&window, &want, "a point-sized run").await;
}

/// A keep that locates one run of the view longer than a point read
/// ([`point_sized`]), here a range of objects, reads in memory as on file:
/// its rows listed and read point by point through the index component's
/// probes ([`reads_point_by_point`]), where a range that long is sliced off
/// the component.
#[tokio::test]
async fn one_run_keeps_read_point_by_point_past_a_point_read() {
    let (_dir, store) = memory_store(LayoutStrategy::Dictionary).await;
    let (p, rows) = p2_view(&store).await;
    let objects = objects_of(&rows);
    let kept_objects = objects[0]..objects[objects.len() / 2];
    let kept = p
        .keep(QuadColumn::O, &Keep::range(kept_objects.clone()))
        .await
        .unwrap();
    let want: Vec<[TermCode; 4]> = rows
        .into_iter()
        .filter(|row| kept_objects.contains(&row[2]))
        .collect();
    assert!(
        !point_sized(want.len() as u64),
        "{} kept rows: more than a point read",
        want.len()
    );
    reads_point_by_point(&kept, &want, "a one-run keep").await;
}

/// What does not depend on order reads a narrowed served view as before:
/// its bytes, reopened, hold its rows.
#[tokio::test]
async fn order_free_consumers_unchanged() {
    let (_dir, store) = memory_store(LayoutStrategy::Dictionary).await;
    let (p, _) = p2_view(&store).await;
    let w = p.window(10, 100).await.unwrap();
    let reopened = VortexRdfStore::from_bytes(&w.to_bytes().await.unwrap())
        .await
        .unwrap();
    // Sorted, so order-free.
    let want = quad_strings(&w.quads_vec().await.unwrap());
    assert_eq!(quad_strings(&reopened.quads_vec().await.unwrap()), want);
}

/// `view_statistics().sort_order` reports the order a served view's reads
/// follow: `Posg` for `?p2??`, whose object is unbound, and for its window,
/// keep, partitions and a pattern chained on its window; `Spog` where the
/// index's order is base order (`?p2 "object 3"`, `??"object 3"`). In both
/// residencies.
#[tokio::test]
async fn sort_order_reports_the_reads_order() {
    let (_memory_dir, memory) = memory_store(LayoutStrategy::Dictionary).await;
    let (_file_dir, file) = file_store().await;
    let (p2, o3) = (iri("p2"), plain_literal("object 3"));
    let order = |view: &VortexRdfStore| view.view_statistics().sort_order;
    for (tag, store) in [("memory", memory), ("file", file)] {
        let p = matched_view(&store, None, Some(&p2), None, None).await;
        assert_eq!(served_component(&p), Some("index:posg"), "{tag}");
        assert_eq!(order(&p), Some(SortOrder::Posg), "{tag} ?p2??");
        let window = p.window(10, 100).await.unwrap();
        assert_eq!(order(&window), Some(SortOrder::Posg), "{tag}: its window");
        let objects = objects_of(&row_list(&p).await);
        let kept = p
            .keep(QuadColumn::O, &Keep::set(objects.into_iter().step_by(2)))
            .await
            .unwrap();
        assert_eq!(order(&kept), Some(SortOrder::Posg), "{tag}: its keep");
        let parts = p
            .partitions(std::num::NonZeroUsize::new(3).unwrap())
            .await
            .unwrap();
        for part in &parts {
            assert_eq!(order(part), Some(SortOrder::Posg), "{tag}: a partition");
        }
        let chained = window
            .match_pattern(None, None, None, Some(&GraphName::DefaultGraph))
            .await
            .unwrap();
        assert_eq!(
            order(&chained),
            Some(SortOrder::Posg),
            "{tag}: a chain on its window"
        );
        let po = matched_view(&store, None, Some(&p2), Some(&o3), None).await;
        assert_eq!(served_component(&po), Some("index:posg"), "{tag}");
        assert_eq!(order(&po), Some(SortOrder::Spog), "{tag} ?p2 o3");
        let o = matched_view(&store, None, None, Some(&o3), None).await;
        assert_eq!(served_component(&o), Some("index:ospg"), "{tag}");
        assert_eq!(order(&o), Some(SortOrder::Spog), "{tag} ??o3");
    }
}

/// A point-sized served file run's reads (its codes one-shot and chunked,
/// and its row chunks) bind none of the plan's expressions: the rows are
/// read point by point, with no scan to bind them for.
#[tokio::test]
async fn point_sized_served_reads_bind_nothing() {
    let (_dir, path) = write_store_file(
        modular_quads(2_000, 7, 11),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let (p2, o3) = (iri("p2"), plain_literal("object 3"));
    for (shape, view) in [
        (
            "??o?",
            matched_view(&store, None, None, Some(&o3), None).await,
        ),
        (
            "?po?",
            matched_view(&store, None, Some(&p2), Some(&o3), None).await,
        ),
    ] {
        assert!(served_component(&view).is_some(), "{shape}: served");
        let bound = view.debug_bound_exprs().unwrap();
        view.code_columns_gathered().await.unwrap();
        collect_code_chunks(&view, &QuadColumn::ALL, 64).await;
        collect_row_chunks(&view, 64).await;
        assert_eq!(
            view.debug_bound_exprs().unwrap(),
            bound,
            "{shape}: nothing bound"
        );
    }
}

/// A point-sized served run (`??o?`, `?po?`) reads its codes point by point
/// straight into code buffers, in memory as on file, for the one-shot
/// gather and the chunk stream alike: it reads off the copy only the
/// columns asked that its terms do not pin, fills the pinned ones with
/// their codes, and reads no row id. A chunk stream asked for some columns
/// reads only those, a batch at a time, and hands them out in the order
/// asked. The codes are the view's rows in its order (base order, for these
/// shapes).
#[tokio::test]
async fn point_sized_served_runs_read_only_the_unpinned_codes_asked() {
    let (_dir, path) = write_store_file(
        modular_quads(2_000, 7, 11),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let (p2, o3) = (iri("p2"), plain_literal("object 3"));
    let codes_read = |rec: &Recorder| {
        rec.picked(|e| match e {
            Event::ServedCodesRead(columns) => Some(columns.clone()),
            _ => None,
        })
    };
    for (backend, store) in [
        ("file", VortexRdfStore::from_file(&path).await.unwrap()),
        (
            "memory",
            VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
        ),
    ] {
        for (tag, view, unpinned) in [
            (
                "??o?",
                matched_view(&store, None, None, Some(&o3), None).await,
                vec!["s", "p", "g"],
            ),
            (
                "?po?",
                matched_view(&store, None, Some(&p2), Some(&o3), None).await,
                vec!["s", "g"],
            ),
        ] {
            let tag = format!("{backend} {tag}");
            assert!(served_component(&view).is_some(), "{tag}: served");
            let want = base_ordered_codes(&view).await;
            assert!(
                !want.is_empty() && point_sized(want.len() as u64),
                "{tag}: a point-sized run"
            );
            let rec = Recorder::start();
            assert_eq!(row_list(&view).await, want, "{tag}: gathered");
            assert_eq!(
                codes_read(&rec),
                vec![unpinned.clone()],
                "{tag}: gathered reads"
            );
            // One read a batch of the run's rows, which are the view's.
            let batches = want.len().div_ceil(64);
            let rec = Recorder::start();
            let (rows, _) = collect_code_chunks(&view, &QuadColumn::ALL, 64).await;
            assert_eq!(rows, want, "{tag}: chunks");
            assert_eq!(
                codes_read(&rec),
                vec![unpinned.clone(); batches],
                "{tag}: chunk reads, one a batch"
            );
            // Asked for the object and the subject, a stream reads the
            // subject alone and fills the pinned object.
            let rec = Recorder::start();
            let (rows, _) = collect_code_chunks(&view, &[QuadColumn::O, QuadColumn::S], 64).await;
            let asked: Vec<[TermCode; 2]> = want.iter().map(|row| [row[2], row[0]]).collect();
            assert_eq!(rows, asked, "{tag}: chunks of the columns asked");
            assert_eq!(
                codes_read(&rec),
                vec![vec!["s"]; batches],
                "{tag}: chunk reads of the columns asked"
            );
        }
    }
}

/// An in-memory served run checked against a bound graph pins the graph:
/// every row the check keeps holds it, so a point read of the run's codes
/// fills the graph's column with its code, as it fills the predicate's, and
/// reads only the free columns asked. `?p2?g1` over three graphs, in
/// `index:posg`'s order.
#[tokio::test]
async fn a_checked_point_sized_run_fills_its_graph() {
    let _zones = crate::store::test_hooks::ForcedZones::set(true);
    let graphs: Vec<GraphName> = (0..3).map(numbered_graph).collect();
    let (_dir, path) = write_store_file(
        graph_modular_quads(2_000, 4, 7, 11, &graphs),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let (p2, g1) = (iri("p2"), numbered_graph(1));
    let view = matched_view(&store, None, Some(&p2), None, Some(&g1)).await;
    assert_eq!(served_component(&view), Some("index:posg"), "served");
    let want = posg(base_ordered_codes(&view).await);
    assert!(
        !want.is_empty() && point_sized(want.len() as u64),
        "a point-sized run"
    );
    let rec = Recorder::start();
    let columns = [QuadColumn::G, QuadColumn::S, QuadColumn::P];
    let (rows, _) = collect_code_chunks(&view, &columns, 64).await;
    let asked: Vec<[TermCode; 3]> = want.iter().map(|row| [row[3], row[0], row[1]]).collect();
    assert_eq!(rows, asked, "chunks of the columns asked");
    let reads = rec.picked(|e| match e {
        Event::ServedCodesRead(columns) => Some(columns.clone()),
        _ => None,
    });
    assert_eq!(
        reads,
        vec![vec!["s"]; want.len().div_ceil(64)],
        "the subject alone read"
    );
}

/// An in-memory copy component projects its quad columns once, on the first
/// match it serves, and every later match's plan shares them: a served match
/// pays no projection of its own, whether or not it reads a chunk.
#[tokio::test]
async fn a_component_projects_its_quads_once() {
    let (_dir, store) = memory_store(LayoutStrategy::Dictionary).await;
    let rec = Recorder::start();
    for object in ["object 3", "object 4", "object 5"] {
        let o = plain_literal(object);
        let view = matched_view(&store, None, Some(&iri("p2")), Some(&o), None).await;
        assert_eq!(served_component(&view), Some("index:posg"), "{object}");
    }
    assert_eq!(rec.count(&Event::ServedQuadsProjected), 1);
}

/// A served read takes the quad's four columns off the copy, not the row id,
/// wherever it reads the copy's rows as chunks: on file, a Dictionary run
/// wider than the point-read cap by one scan, and a Default-layout run (a
/// string key is never located) by its filtered scan, or, narrowed, at its
/// positions (`rows_at`), a window's range and a chained match's kept rows
/// alike; in memory, the component sliced to a run or a window, or taken at
/// a chained match's kept rows. Every read reads the quads of the store
/// built without the index; the window and the chain cut them in the
/// index's order. (A narrowed Dictionary view reads its rows point by point
/// as codes, taking no chunk.)
#[tokio::test]
async fn a_served_read_takes_no_row_id() {
    let (p2, default) = (iri("p2"), GraphName::DefaultGraph);
    for (layout, rows) in [
        (LayoutStrategy::Dictionary, 20_000),
        (LayoutStrategy::Default, 5_000),
    ] {
        let quads = graphed_quads(rows);
        let unindexed = built_store(quads.clone(), layout, vec![]).await;
        let mut want: Vec<[String; 4]> = matched_view(&unindexed, None, Some(&p2), None, None)
            .await
            .quads_vec()
            .await
            .unwrap()
            .iter()
            .map(spellings)
            .collect();
        want.sort();
        let (_dir, path) = write_store_file(quads, layout, vec![IndexType::SecondaryByCopy]).await;
        for in_memory in [false, true] {
            let store = if in_memory {
                VortexRdfStore::from_file_in_memory(&path).await
            } else {
                VortexRdfStore::from_file(&path).await
            }
            .unwrap();
            let tag = format!("{layout:?}, in memory: {in_memory}");
            let view = matched_view(&store, None, Some(&p2), None, None).await;
            let full = served_quads(&view, &tag).await;
            let mut sorted = full.clone();
            sorted.sort();
            assert_eq!(sorted, want, "{tag}: the unindexed store's quads");
            if layout == LayoutStrategy::Dictionary {
                assert!(!point_sized(full.len() as u64), "{tag}: a wide run");
                continue;
            }
            let rec = Recorder::start();
            let window = view.window(10, 500).await.unwrap();
            let rows = served_quads(&window, &format!("{tag}, a window")).await;
            assert_eq!(rows, full[10..510], "{tag}: a window");
            let chained = window
                .match_pattern(None, None, None, Some(&default))
                .await
                .unwrap();
            let kept = served_quads(&chained, &format!("{tag}, a chained graph")).await;
            let want_kept: Vec<[String; 4]> = rows
                .iter()
                .filter(|quad| quad[3].is_empty())
                .cloned()
                .collect();
            assert!(
                !want_kept.is_empty() && want_kept.len() < rows.len(),
                "{tag}: the chain keeps scattered rows"
            );
            assert_eq!(kept, want_kept, "{tag}: a chained graph");
            if !in_memory {
                assert!(
                    rec.count_where(|e| matches!(e, Event::ServedPositionsScanned(_))) >= 2,
                    "{tag}: the narrowed reads take their positions (`rows_at`)"
                );
            }
        }
    }
}

/// `view`'s quads, spelled, in its order, read while recording that every
/// chunk the read took off its copy holds the quad's four columns, and that
/// it took one.
async fn served_quads(view: &VortexRdfStore, tag: &str) -> Vec<[String; 4]> {
    assert_eq!(served_component(view), Some("index:posg"), "{tag}: served");
    let rec = Recorder::start();
    let quads = view
        .quads_vec()
        .await
        .unwrap()
        .iter()
        .map(spellings)
        .collect();
    let read = rec.picked(|e| match e {
        Event::ServedColumnsRead(columns) => Some(columns.clone()),
        _ => None,
    });
    assert!(!read.is_empty(), "{tag}: a chunk read off the copy");
    for columns in read {
        assert_eq!(columns, ["s", "p", "o", "g"], "{tag}");
    }
    quads
}

/// A view's code-chunk stream at `batch_rows`, drained, and whether it was read off its serving index's run.
async fn drain_served(view: &VortexRdfStore, batch_rows: usize) -> (Vec<[TermCode; 4]>, bool) {
    let rec = Recorder::start();
    let (rows, _) = collect_code_chunks(view, &QuadColumn::ALL, batch_rows).await;
    let served = served_streams(&rec);
    assert!(served <= 1, "one stream, one run");
    (rows, served == 1)
}

/// A served file run of any width streams off the index, whatever the batch.
#[tokio::test]
async fn served_runs_of_any_width() {
    // p0 holds every even row: a run of 4,096 rows, which chunks of 256 divide and chunks of 255 leave a short last
    // one of.
    let (_dir, path) = write_store_file(
        modular_quads(8_192, 2, 3),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let p0 = iri("p0");
    let view = matched_view(&store, None, Some(&p0), None, None).await;
    let expected = read_order_codes(&view).await;
    assert_eq!(expected.len(), 4_096);
    for batch_rows in [256, 255] {
        let (rows, served) = drain_served(&view, batch_rows).await;
        assert!(served, "at {batch_rows}: read off the index");
        assert_eq!(rows, expected, "at {batch_rows}: the run in read order");
    }
}

/// Which runs stream off their index: an in-memory copy's, off its plan, and a point-sized file run, point by point
/// with no scan; a by-reference index's run is read off the base.
#[tokio::test]
async fn which_runs_stream_off_the_index() {
    let (_copy_dir, copy) = stock_file(LayoutStrategy::Dictionary, IndexConfig::Copy).await;
    let (_reference_dir, reference) =
        stock_file(LayoutStrategy::Dictionary, IndexConfig::Reference).await;
    let memory = VortexRdfStore::from_file_in_memory(&copy).await.unwrap();
    let reference = VortexRdfStore::from_file(&reference).await.unwrap();
    for (name, store, off_the_index) in [
        ("copy in memory", memory, true),
        ("reference on file", reference, false),
    ] {
        let view = matched_view(&store, None, Some(&iri("p2")), None, None).await;
        let expected = read_order_codes(&view).await;
        for batch_rows in [256, 65_536] {
            let (rows, served) = drain_served(&view, batch_rows).await;
            assert_eq!(served, off_the_index, "{name} at {batch_rows}");
            assert_eq!(rows, expected, "{name} at {batch_rows}: in read order");
        }
    }
    let mut quads = modular_quads(2_000, 7, 11);
    for s in ["rare-a", "rare-b"] {
        quads.push(make_quad(
            &format!("http://example.org/{s}"),
            "http://example.org/p0",
            "rare",
            GraphName::DefaultGraph,
        ));
    }
    let (_rare_dir, rare) = write_store_file(
        quads,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&rare).await.unwrap();
    let view = matched_view(&store, None, None, Some(&plain_literal("rare")), None).await;
    let rec = Recorder::start();
    let (rows, served) = drain_served(&view, 256).await;
    assert_eq!(rows.len(), 2);
    assert!(served, "a point-sized run is read off the index");
    assert_eq!(
        rec.count(&Event::RowScan),
        0,
        "point by point, with no scan"
    );
    assert_eq!(
        rows,
        read_order_codes(&view).await,
        "point-sized: in read order"
    );
}
