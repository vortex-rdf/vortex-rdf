//! Listed reads: an in-memory id list past the point cap, over a base whose
//! columns stay encoded, read a piece at a time through the base's probes
//! rather than by one take.

use super::*;

/// The column reads `rec` recorded a piece at a time, each as its rows.
fn listed_reads(rec: &Recorder) -> Vec<usize> {
    rec.picked(|event| match event {
        Event::ListedColumnRead { rows, .. } => Some(*rows),
        _ => None,
    })
}

/// 20,000 quads whose objects recur one row in 37, written in 512-row
/// leaves and read into memory (a base whose columns stay encoded), beside
/// that file opened on file and the quads built in memory (a resident
/// base). Keep the `TempDir` alive while the stores are used.
async fn stores() -> (
    tempfile::TempDir,
    VortexRdfStore,
    VortexRdfStore,
    VortexRdfStore,
) {
    let quads = modular_quads(20_000, 7, 37);
    let (dir, path) = write_chunked_store_file(&quads, 512).await;
    let encoded = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let file = VortexRdfStore::from_file(&path).await.unwrap();
    let built = built_store(quads, LayoutStrategy::Dictionary, vec![]).await;
    (dir, encoded, file, built)
}

/// `store` kept to the rows whose `column` holds one of `terms`
/// (N-Triples spellings).
async fn kept(store: &VortexRdfStore, column: QuadColumn, terms: &[&str]) -> VortexRdfStore {
    let dict = store.dict_reader().unwrap();
    let mut codes = Vec::new();
    for term in terms {
        codes.push(dict.encode(term).await.unwrap().expect(term));
    }
    store.keep(column, &Keep::set(codes)).await.unwrap()
}

/// A keep's rows past the cap, over the encoded base, read a piece at a
/// time: the quads the built store reads, the codes the file reads, one
/// listed read a column; the built store's resident base reads none.
#[tokio::test]
async fn an_encoded_base_reads_listed_rows_a_piece_at_a_time() {
    let (_dir, encoded, file, built) = stores().await;
    let object = ["\"object 5\""];
    let want = kept(&built, QuadColumn::O, &object)
        .await
        .quads_vec()
        .await
        .unwrap();
    assert!(want.len() > 256, "{} rows", want.len());
    let codes = kept(&file, QuadColumn::O, &object)
        .await
        .code_columns_gathered()
        .await
        .unwrap();

    let view = kept(&encoded, QuadColumn::O, &object).await;
    let rec = Recorder::start();
    assert_eq!(view.quads_vec().await.unwrap(), want);
    assert_eq!(listed_reads(&rec), vec![want.len(); 4]);
    let view = kept(&encoded, QuadColumn::O, &object).await;
    let rec = Recorder::start();
    assert_eq!(view.code_columns_gathered().await.unwrap(), codes);
    assert_eq!(listed_reads(&rec), vec![want.len(); 4]);

    let view = kept(&built, QuadColumn::O, &object).await;
    let rec = Recorder::start();
    assert_eq!(view.quads_vec().await.unwrap(), want);
    assert!(listed_reads(&rec).is_empty());
}

/// A keep leaving at most 256 rows still reads them point by point.
#[tokio::test]
async fn a_few_listed_rows_still_read_point_by_point() {
    let (_dir, encoded, _file, built) = stores().await;
    let object = ["\"object 5\""];
    let predicate = ["<http://example.org/p3>"];
    let few = kept(
        &kept(&built, QuadColumn::O, &object).await,
        QuadColumn::P,
        &predicate,
    )
    .await;
    let want = few.quads_vec().await.unwrap();
    assert!((1..=256).contains(&want.len()), "{} rows", want.len());

    let view = kept(
        &kept(&encoded, QuadColumn::O, &object).await,
        QuadColumn::P,
        &predicate,
    )
    .await;
    let rec = Recorder::start();
    assert_eq!(view.quads_vec().await.unwrap(), want);
    assert!(listed_reads(&rec).is_empty());
    let points = rec.picked(|event| match event {
        Event::PointCodesRead(rows) => Some(*rows),
        _ => None,
    });
    assert_eq!(points, vec![want.len()]);
}
