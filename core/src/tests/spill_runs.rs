//! The out-of-core build's spill runs leave no trace in the store it writes:
//! its bytes do not depend on the width its ranks spill at, on how many runs
//! a merge opens, nor on whether it spilled at all; and no merge opens more
//! runs than its fan-in (#224).

use super::*;
use crate::store::builders::runs::RankWidth;
use crate::store::builders::{BuildSizes, BuiltStream, DEFAULT_FAN_IN, sorted_stream};
use crate::store::test_hooks::{ForcedCores, ForcedRankWidth};

/// 60 distinct quads, each pushed twice: quad `i` comes again right after
/// quad `i + 1`'s first push, so a repeat meets its first push in the same
/// run of five or in the next. Subjects `s00`…`s59`, four predicates,
/// objects that are IRIs, plain, `xsd:integer` and language-tagged literals,
/// in the default graph and two named ones.
pub(super) fn spill_quads() -> Vec<Quad> {
    let quad = |i: usize| {
        let object = match i % 4 {
            0 => Term::NamedNode(iri(&format!("o{}", i % 5))),
            1 => plain_literal(&format!("plain {}", i % 6)),
            2 => Term::Literal(Literal::new_typed_literal(
                (i % 9).to_string(),
                oxrdf::vocab::xsd::INTEGER,
            )),
            _ => {
                let lang = if i.is_multiple_of(2) { "en" } else { "fr" };
                Term::Literal(
                    Literal::new_language_tagged_literal(format!("word {}", i % 3), lang).unwrap(),
                )
            }
        };
        Quad::new(
            iri_subject(&format!("s{i:02}")),
            iri(&format!("p{}", i % 4)),
            object,
            numbered_graph(i % 3),
        )
    };
    (0..60)
        .flat_map(|i| [quad(i), quad((i + 59) % 60)])
        .collect()
}

/// The bytes of the store the out-of-core builder writes from `quads` with
/// `sizes`.
async fn store_bytes(
    quads: Vec<Quad>,
    layout: LayoutStrategy,
    indexes: Indexes,
    sizes: BuildSizes,
) -> Vec<u8> {
    store_bytes_from(Box::new(quad_stream(quads)), layout, indexes, sizes).await
}

/// The bytes of the store the out-of-core builder writes from the quads
/// `quads` yields, as they arrive, with `sizes`.
pub(super) async fn store_bytes_from(
    quads: Box<
        dyn futures::Stream<Item = crate::error::Result<crate::store::RawQuad>>
            + Unpin
            + Send
            + 'static,
    >,
    layout: LayoutStrategy,
    indexes: Indexes,
    sizes: BuildSizes,
) -> Vec<u8> {
    let built = sorted_stream::build_chunk_stream(quads, layout, indexes, sizes, None)
        .await
        .unwrap();
    let mut bytes = Vec::new();
    crate::io::write::built_stream_to_vortex_writer(built, &mut bytes)
        .await
        .unwrap();
    bytes
}

/// A build writes the same store whatever the cores its writer's
/// concurrency is sized for, under every layout and index set: one chunk in
/// compression a column (one core), as many as the default budget's writer
/// share holds (64 cores), or this machine's count; and that is the store
/// Vortex's default write makes of the same build, a chunk a core with no
/// root chunks held back. Chunks of eight quads put seven through the gate
/// of the root chunks, which lets two out at a time.
#[tokio::test]
async fn concurrency_leaves_the_file_unchanged() {
    let sizes = BuildSizes {
        chunk_rows: 8,
        ..BuildSizes::DEFAULT
    };
    let build = |layout, indexes| {
        sorted_stream::build_chunk_stream(
            Box::new(quad_stream(spill_quads())),
            layout,
            indexes,
            sizes,
            None,
        )
    };
    for layout in LAYOUTS {
        for indexes in index_sets() {
            let want = store_bytes(spill_quads(), layout, indexes.clone(), sizes).await;
            for cores in [64, 1] {
                let _cores = ForcedCores::set(cores);
                let got = store_bytes(spill_quads(), layout, indexes.clone(), sizes).await;
                assert!(got == want, "{layout:?} {indexes:?} on {cores} cores");
            }
            let built = build(layout, indexes.clone()).await.unwrap();
            assert!(built.write_concurrency.is_some(), "a build sizes its write");
            let stock = BuiltStream {
                write_concurrency: None,
                ..built
            };
            let mut bytes = Vec::new();
            crate::io::write::built_stream_to_vortex_writer(stock, &mut bytes)
                .await
                .unwrap();
            assert!(
                bytes == want,
                "{layout:?} {indexes:?} written as by default"
            );
        }
    }
}

/// A build's write takes its root chunks through the gate: each of the
/// quad table's chunks (eight quads a chunk, eight chunks) takes a permit,
/// and never more than two are out ahead of the quad table, under every
/// layout.
#[tokio::test]
async fn a_builds_write_holds_its_root_chunks_at_the_gate() {
    use crate::io::container::gate::ROOT_CHUNKS_AHEAD;

    let sizes = BuildSizes {
        chunk_rows: 8,
        ..BuildSizes::DEFAULT
    };
    for layout in LAYOUTS {
        let rec = Recorder::start();
        store_bytes(spill_quads(), layout, Vec::new(), sizes).await;
        let out: Vec<usize> = (rec.events().iter())
            .filter_map(|event| match event {
                Event::RootChunkOut { out } => Some(*out),
                _ => None,
            })
            .collect();
        assert_eq!(out.len(), 8, "{layout:?}: a permit a chunk");
        assert!(
            out.iter().all(|&n| n <= ROOT_CHUNKS_AHEAD),
            "{layout:?}: {out:?} out at once"
        );
    }
}

/// A build that spills (24 runs of five quads, 12 of each index family)
/// writes the same store as one that never does, whether its ranks spill
/// in four bytes or in eight, and whether its merges open all of its runs,
/// seven at a time (passes of seven, seven and six quad runs, one of six
/// runs a family, so each last merge reads spilled and pre-merged runs
/// together) or two at a time (the runs past two pre-merged), under every
/// layout and index set.
#[tokio::test]
async fn files_are_the_same_whatever_the_rank_width_and_fan_in() {
    let unspilled = BuildSizes {
        chunk_rows: 16,
        run_rows: 1_000_000,
        ..BuildSizes::DEFAULT
    };
    for layout in LAYOUTS {
        for indexes in index_sets() {
            let want = store_bytes(spill_quads(), layout, indexes.clone(), unspilled).await;
            for fan_in in [DEFAULT_FAN_IN, 7, 2] {
                let spilled = BuildSizes {
                    chunk_rows: 16,
                    run_rows: 5,
                    fan_in,
                    ..BuildSizes::DEFAULT
                };
                for forced in [None, Some(RankWidth::Eight)] {
                    let _width = forced.map(ForcedRankWidth::set);
                    let got = store_bytes(spill_quads(), layout, indexes.clone(), spilled).await;
                    assert!(
                        got == want,
                        "{layout:?} {indexes:?}: fan-in {fan_in}, forced width {forced:?}"
                    );
                }
            }
        }
    }
}

/// A build never reads more runs at once than its fan-in, whatever it
/// merges: the quad runs' pre-merges and the first pass over them, each
/// index family's pre-merges, the quad chunks' merge and each child's own.
/// Under a fan-in of two, with both index types over the Dictionary layout
/// (24 quad runs, 12 of each family), every merge opens two runs at most,
/// never two merges at once, and every run opened is closed by the end.
/// `build_array` polls every merge on this thread, so the recorder sees
/// them all.
#[tokio::test]
async fn a_build_reads_at_most_fan_in_runs_at_once() {
    let sizes = BuildSizes {
        chunk_rows: 16,
        run_rows: 5,
        fan_in: 2,
        ..BuildSizes::DEFAULT
    };
    let rec = Recorder::start();
    sorted_stream::build_array(
        Box::new(quad_stream(spill_quads())),
        LayoutStrategy::Dictionary,
        ALL_INDEX_TYPES.to_vec(),
        sizes,
    )
    .await
    .unwrap();
    let (most, open, merges) = run_files_seen(&rec.events());
    assert!(most <= 2, "{most} runs open at once");
    assert_eq!(open, 0, "runs left open");
    assert!(merges.contains(&2), "{merges:?}");
    assert!(merges.iter().all(|&runs| runs <= 2), "{merges:?}");
}

/// A build the store writer pulls reads no more runs at once than one
/// `build_array` materializes: the writer takes the components after the
/// quad table, one at a time, so a family's merge never opens beside the
/// quad chunks' or another family's. It makes the same merges, so the
/// recorder, which sees what this thread polls, saw every one.
#[tokio::test]
async fn a_written_build_reads_at_most_fan_in_runs_at_once() {
    let sizes = BuildSizes {
        chunk_rows: 16,
        run_rows: 5,
        fan_in: 2,
        ..BuildSizes::DEFAULT
    };
    let mut rec = Recorder::start();
    sorted_stream::build_array(
        Box::new(quad_stream(spill_quads())),
        LayoutStrategy::Dictionary,
        ALL_INDEX_TYPES.to_vec(),
        sizes,
    )
    .await
    .unwrap();
    let (_, _, materialized) = run_files_seen(&rec.take());
    store_bytes(
        spill_quads(),
        LayoutStrategy::Dictionary,
        ALL_INDEX_TYPES.to_vec(),
        sizes,
    )
    .await;
    let (most, open, merges) = run_files_seen(&rec.events());
    assert!(most <= 2, "{most} runs open at once");
    assert_eq!(open, 0, "runs left open");
    assert_eq!(merges, materialized);
}

/// What `events` show of a build's run files: the most open at once, how
/// many were still open at the end, and how many runs each merge opened,
/// in order.
pub(super) fn run_files_seen(events: &[Event]) -> (usize, usize, Vec<usize>) {
    let (mut open, mut most) = (0usize, 0usize);
    let mut merges = Vec::new();
    for event in events {
        match event {
            Event::RunFileOpened => {
                open += 1;
                most = most.max(open);
            }
            Event::RunFileClosed => open -= 1,
            Event::MergeOpened(runs) => merges.push(*runs),
            _ => {}
        }
    }
    (most, open, merges)
}

/// A family whose runs are gone when its turn to be written comes fails the
/// write with the I/O error its open gave, the kind kept, as the build's own
/// spill failures do: the error crosses the store writer, which pulls the
/// family, without becoming a Vortex error.
#[tokio::test]
async fn a_family_whose_runs_are_gone_fails_its_write_with_an_io_error() {
    let sizes = BuildSizes {
        chunk_rows: 16,
        run_rows: 5,
        ..BuildSizes::DEFAULT
    };
    let rec = Recorder::start();
    let built = sorted_stream::build_chunk_stream(
        Box::new(quad_stream(spill_quads())),
        LayoutStrategy::Dictionary,
        ALL_INDEX_TYPES.to_vec(),
        sizes,
        None,
    )
    .await
    .unwrap();
    let dir = last_spill_dir(&rec);
    let mut removed = 0;
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if !path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("quads_")
        {
            std::fs::remove_file(path).unwrap();
            removed += 1;
        }
    }
    assert!(removed > 0, "no family runs in {}", dir.display());
    let error = crate::io::write::built_stream_to_vortex_writer(built, &mut Vec::new())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, VortexRdfError::Io(e) if e.kind() == std::io::ErrorKind::NotFound),
        "{error:?}"
    );
    assert!(
        error
            .to_string()
            .starts_with("IO error: spill run open failed in "),
        "{error}"
    );
}
