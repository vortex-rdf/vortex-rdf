//! Views whose rows are one run of base rows, read as a located run of the
//! quad table: a subject's match, a window of such a view, the whole store.

use super::*;

/// A hub subject of 1,500 quads (ten predicates, an object each), then 300
/// subjects of five quads each: over a base sorted by subject, a run past
/// the point-read caps and runs within them.
fn hub_quads() -> Vec<Quad> {
    let hub = (0..1_500usize).map(|i| {
        make_quad(
            "http://example.org/hub",
            &format!("http://example.org/p{}", i % 10),
            &format!("object {i}"),
            GraphName::DefaultGraph,
        )
    });
    let spokes = (0..1_500usize).map(|i| {
        make_quad(
            &format!("http://example.org/s{:03}", i / 5),
            &format!("http://example.org/p{}", i % 5),
            &format!("object {}", i % 97),
            GraphName::DefaultGraph,
        )
    });
    hub.chain(spokes).collect()
}

/// The code reads each suite makes, as `code_rows_read` takes them: the
/// one-shot read, and streams of every column (small and large batches) and
/// of two, reordered.
const READS: [(&[QuadColumn], Option<usize>); 4] = [
    (&QuadColumn::ALL, None),
    (&QuadColumn::ALL, Some(7)),
    (&QuadColumn::ALL, Some(1_024)),
    (&[QuadColumn::O, QuadColumn::S], Some(3)),
];

/// `view`'s rows of `columns`, in its order: without a batch its one-shot
/// code read (every column), else its stream of `batch_rows`, each chunk
/// holding at least one row and at most `batch_rows`.
async fn code_rows_read(
    view: &VortexRdfStore,
    columns: &[QuadColumn],
    batch_rows: Option<usize>,
) -> Vec<Vec<TermCode>> {
    let chunks: Vec<Vec<vortex_buffer::Buffer<TermCode>>> = match batch_rows {
        None => vec![view.code_columns_gathered().await.unwrap().to_vec()],
        Some(batch_rows) => {
            let chunks: Vec<_> = (view.code_chunks(columns, batch_rows).unwrap())
                .try_collect()
                .await
                .unwrap();
            for chunk in &chunks {
                let rows = chunk[0].len();
                assert!(
                    (1..=batch_rows).contains(&rows),
                    "a chunk of {rows} rows in batches of {batch_rows}"
                );
            }
            chunks
        }
    };
    chunks
        .iter()
        .flat_map(|chunk| {
            (0..chunk[0].len()).map(move |i| chunk.iter().map(|column| column[i]).collect())
        })
        .collect()
}

/// The views of one run of base rows the suites read, by name: a subject's
/// match past the caps and within them, a window of the first, a subject and
/// predicate's match, a window of the store across two subjects, and the
/// store itself.
async fn one_run_views(store: &VortexRdfStore) -> Vec<(&'static str, VortexRdfStore)> {
    let (hub, spoke, p3) = (iri_subject("hub"), iri_subject("s007"), iri("p3"));
    let matched = async |s, p| store.match_pattern(Some(s), p, None, None).await.unwrap();
    let hub_view = matched(&hub, None).await;
    vec![
        ("hub window", hub_view.window(5, 40).await.unwrap()),
        ("hub", hub_view),
        ("spoke", matched(&spoke, None).await),
        ("hub p3", matched(&hub, Some(&p3)).await),
        ("store window", store.window(700, 1_000).await.unwrap()),
        ("store", store.clone()),
    ]
}

/// A code view whose rows are one run of base rows, neither served nor
/// filtered, reads them as a located run of the quad table, through its
/// probes, not by the base read: on file (written whole, and in leaves of
/// 700 rows), read into memory and adopted, with no index, a copy or a
/// reference index, by the one-shot code read and by streams of any
/// columns. Each read records one `ViewLocated` and returns, in base order,
/// the rows a built store's view returns off its primitive columns.
#[tokio::test]
async fn views_of_one_run_read_it_as_a_located_run() {
    let quads = hub_quads();
    let (_leaves_dir, leaves) = write_chunked_store_file(&quads, 700).await;
    for config in IndexConfig::ALL {
        let built = built_store(quads.clone(), LayoutStrategy::Dictionary, config.types()).await;
        let (_dir, path) =
            write_store_file(quads.clone(), LayoutStrategy::Dictionary, config.types()).await;
        let mut stores = Vec::new();
        for open in Open::FILE {
            let tag = format!("{} {open}", config.name());
            stores.push((tag, open.open(&path).await.unwrap()));
        }
        if config == IndexConfig::NoIndex {
            let store = VortexRdfStore::from_file(&leaves).await.unwrap();
            stores.push(("leaves of 700 rows".to_string(), store));
        }
        let want = one_run_views(&built).await;
        for (tag, store) in &stores {
            for ((name, view), (_, built_view)) in one_run_views(store).await.iter().zip(&want) {
                for (columns, batch_rows) in READS {
                    let tag = format!("{tag} {name} {columns:?} in {batch_rows:?}");
                    let expected = code_rows_read(built_view, columns, batch_rows).await;
                    assert!(!expected.is_empty(), "{tag}");
                    let rec = Recorder::start();
                    let got = code_rows_read(view, columns, batch_rows).await;
                    assert_eq!(got, expected, "{tag}");
                    assert_eq!(rec.count(&Event::ViewLocated), 1, "{tag}");
                }
            }
        }
    }
}

/// A view the located run does not read keeps its read, and its rows: a
/// view a copy serves, the rows a reference index lists, a filter pending on
/// file and a compare left pending in memory (no index), and every view of
/// a built store, whose primitive columns are sliced and gathered zero-copy.
/// No read records `ViewLocated`.
#[tokio::test]
async fn other_views_keep_their_reads() {
    let quads = hub_quads();
    let (spoke, p3, object) = (iri_subject("s042"), iri("p3"), plain_literal("object 18"));
    for config in IndexConfig::ALL {
        // No index: the subject's run with its object's filter left over it.
        // An index: a predicate's rows, the copy's run or the reference's.
        let (s, p, o) = match config {
            IndexConfig::NoIndex => (Some(&spoke), None, Some(&object)),
            _ => (None, Some(&p3), None),
        };
        let built = built_store(quads.clone(), LayoutStrategy::Dictionary, config.types()).await;
        let built_view = built.match_pattern(s, p, o, None).await.unwrap();
        let (_dir, path) =
            write_store_file(quads.clone(), LayoutStrategy::Dictionary, config.types()).await;
        let mut views = Vec::new();
        for open in Open::FILE {
            let store = open.open(&path).await.unwrap();
            let tag = format!("{} {open}", config.name());
            views.push((tag, store.match_pattern(s, p, o, None).await.unwrap()));
        }
        for (name, view) in one_run_views(&built).await {
            views.push((format!("{} built {name}", config.name()), view));
        }
        views.push((format!("{} built", config.name()), built_view.clone()));
        for (tag, view) in &views {
            for (columns, batch_rows) in READS {
                let tag = format!("{tag} {columns:?} in {batch_rows:?}");
                let rec = Recorder::start();
                let got = code_rows_read(view, columns, batch_rows).await;
                assert!(!got.is_empty(), "{tag}");
                assert_eq!(rec.count(&Event::ViewLocated), 0, "{tag}");
                if !tag.contains(" built ") {
                    let expected = code_rows_read(&built_view, columns, batch_rows).await;
                    assert_eq!(got, expected, "{tag}");
                }
            }
        }
    }
}

/// A window past the last row of a view of one run is a run of no rows:
/// every code read of it returns none, with no error, on file, read into
/// memory and adopted.
#[tokio::test]
async fn a_run_of_no_rows_reads_none() {
    let (_dir, path) = write_store_file(hub_quads(), LayoutStrategy::Dictionary, vec![]).await;
    for open in Open::FILE {
        let store = open.open(&path).await.unwrap();
        let hub = iri_subject("hub");
        let hub_view = store
            .match_pattern(Some(&hub), None, None, None)
            .await
            .unwrap();
        let views = [
            ("store", store.window(5_000, 10).await.unwrap()),
            ("hub", hub_view.window(2_000, 10).await.unwrap()),
        ];
        for (name, view) in &views {
            for (columns, batch_rows) in READS {
                let rows = code_rows_read(view, columns, batch_rows).await;
                assert!(
                    rows.is_empty(),
                    "{open} {name} {columns:?} in {batch_rows:?}"
                );
            }
        }
    }
}
