//! Listed reads: an in-memory id list past the point cap, over a base whose
//! columns stay encoded, read a piece at a time through the base's probes
//! rather than by one take.

use super::*;

use vortex_buffer::Buffer;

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

/// The items of `stream`, unwrapped, beside the column reads a piece at a
/// time ([`listed_reads`]) each item's pull recorded.
async fn drained<T>(
    mut stream: futures::stream::BoxStream<'static, crate::error::Result<T>>,
) -> (Vec<T>, Vec<Vec<usize>>) {
    let mut items = Vec::new();
    let mut reads = Vec::new();
    loop {
        let rec = Recorder::start();
        let Some(item) = stream.next().await else {
            break;
        };
        items.push(item.unwrap());
        reads.push(listed_reads(&rec));
    }
    (items, reads)
}

/// Each code buffer of `chunks` joined, column by column, in order.
fn joined(chunks: &[Vec<Buffer<TermCode>>]) -> Vec<Vec<TermCode>> {
    let mut columns = vec![Vec::new(); chunks.first().map_or(0, Vec::len)];
    for chunk in chunks {
        for (column, codes) in columns.iter_mut().zip(chunk) {
            column.extend_from_slice(codes);
        }
    }
    columns
}

/// Five of the 37 objects: about 2,700 rows, a 2,000-row window and a
/// window of the rest.
const FIVE: [&str; 5] = [
    "\"object 1\"",
    "\"object 2\"",
    "\"object 3\"",
    "\"object 4\"",
    "\"object 5\"",
];

/// A keep's rows streamed in 2,000-row windows over the encoded base: a
/// window past the point size reads each of its columns a piece at a time,
/// the rest point by point, and the codes are the whole read's on file.
#[tokio::test]
async fn an_encoded_base_streams_listed_windows() {
    let (_dir, encoded, file, _built) = stores().await;
    let want = kept(&file, QuadColumn::O, &FIVE)
        .await
        .code_columns_gathered()
        .await
        .unwrap();
    let rows = want[0].len();
    assert!((2_001..=3_024).contains(&rows), "{rows} rows");
    let view = kept(&encoded, QuadColumn::O, &FIVE).await;

    let (chunks, reads) = drained(view.code_chunks(&QuadColumn::ALL, 2_000).unwrap()).await;
    assert_eq!(chunks[0][0].len(), 2_000);
    assert_eq!(reads, vec![vec![2_000; 4], vec![]]);
    let want: Vec<Vec<TermCode>> = want.iter().map(|codes| codes.to_vec()).collect();
    assert_eq!(joined(&chunks), want);

    let (chunks, reads) = drained(view.code_chunks(&[QuadColumn::O], 2_000).unwrap()).await;
    assert_eq!(reads, vec![vec![2_000], vec![]]);
    assert_eq!(joined(&chunks), vec![want[2].clone()]);
}

/// The same keep's rows streamed as row chunks: the first window's four
/// columns read a piece at a time, the rows the whole read's on file.
#[tokio::test]
async fn an_encoded_base_streams_listed_row_windows() {
    let (_dir, encoded, file, _built) = stores().await;
    let want = kept(&file, QuadColumn::O, &FIVE)
        .await
        .code_columns_gathered()
        .await
        .unwrap();
    let want: Vec<[TermCode; 4]> = (0..want[0].len())
        .map(|row| std::array::from_fn(|k| want[k][row]))
        .collect();
    let view = kept(&encoded, QuadColumn::O, &FIVE).await;
    let (chunks, reads) = drained(view.row_chunks(2_000).unwrap()).await;
    assert_eq!(reads, vec![vec![2_000; 4], vec![]]);
    assert_eq!(struct_chunk_codes(&chunks), want);
}
