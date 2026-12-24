//! The chunk streams' read of a window of ids over a base whose columns
//! stay encoded: a piece at a time only where the ids ascend, each once;
//! any other window by one take of the base.

use super::*;

use crate::observe::{Event, Recorder};
use crate::store::Backend;
use crate::tests::{modular_quads, write_chunked_store_file};

/// The four code columns' names, in the base's order.
fn names() -> Vec<&'static str> {
    QuadColumn::ALL.iter().map(|column| column.name()).collect()
}

/// 20,000 quads written in 512-row leaves and read into memory, a base
/// whose columns stay encoded. Keep the `TempDir` alive while the store
/// is used.
async fn encoded() -> (tempfile::TempDir, VortexRdfStore) {
    let quads = modular_quads(20_000, 7, 37);
    let (dir, path) = write_chunked_store_file(&quads, 512).await;
    let store = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    (dir, store)
}

/// The in-memory base of `store`.
fn memory(store: &VortexRdfStore) -> &MemoryBase {
    match &store.quads.backend {
        Backend::InMemory(memory) => memory,
        #[cfg(feature = "file-io")]
        Backend::File(_) => panic!("a store read into memory"),
    }
}

/// The codes one take of the base gives at `ids`, in their order.
fn taken(memory: &MemoryBase, ids: &Buffer<RowId>) -> Vec<Buffer<TermCode>> {
    let projected = projected(&memory.base, &names()).unwrap();
    let rows = gather_rows_at(&projected, ids, Some(&memory.probes)).unwrap();
    extract_codes(rows, &names()).unwrap()
}

/// The codes each stream gives for the one window `ids`, the code chunks'
/// and the row chunks', beside the column reads they record a piece at a
/// time.
async fn streamed(
    memory: &MemoryBase,
    ids: &Buffer<RowId>,
) -> (Vec<Buffer<TermCode>>, Vec<Buffer<TermCode>>, usize) {
    let rec = Recorder::start();
    let window = std::iter::once(ids.clone());
    let mut codes = gathered_base_code_chunks(memory, names(), window).unwrap();
    let codes = codes.next().await.unwrap().unwrap();
    let window = std::iter::once(ids.clone());
    let mut rows = gathered_row_chunks(memory, &names(), window).unwrap();
    let rows = extract_codes(rows.next().await.unwrap().unwrap(), &names()).unwrap();
    let listed = rec.count_where(|event| matches!(event, Event::ListedColumnRead { .. }));
    (codes, rows, listed)
}

/// A window whose ids ascend but name a row twice is taken, not read a
/// piece at a time: a piece whose ids are as many as its span's rows is
/// copied whole, which would put the row the window skips in place of the
/// repeated one. Both streams give the take's codes.
#[tokio::test]
async fn a_window_naming_a_row_twice_is_taken() {
    let (_dir, store) = encoded().await;
    let memory = memory(&store);
    // Rows 0..2,000, row 599 named twice and row 600 left out: the piece of
    // rows 512..1,024 holds as many ids as rows.
    let ids: Buffer<RowId> = (0..2_000)
        .flat_map(|row| match row {
            599 => vec![599, 599],
            600 => vec![],
            row => vec![row],
        })
        .collect();
    assert!(!point_sized(ids.len() as u64), "{} ids", ids.len());
    let (codes, rows, listed) = streamed(memory, &ids).await;
    let want = taken(memory, &ids);
    assert_eq!(codes, want, "code chunks");
    assert_eq!(rows, want, "row chunks");
    assert_eq!(listed, 0, "no column read a piece at a time");
}

/// A window whose ids do not ascend is taken, not read a piece at a time:
/// the walk takes its pieces in base order. Ids descending, two ascending
/// halves swapped, and ids shuffled; both streams give the take's codes.
#[tokio::test]
async fn a_window_out_of_order_is_taken() {
    let (_dir, store) = encoded().await;
    let memory = memory(&store);
    let descending: Buffer<RowId> = (0..2_000).rev().collect();
    let swapped: Buffer<RowId> = (1_024..2_048).chain(0..1_024).collect();
    // 7,919 is prime to 2,000: every row once, out of order.
    let shuffled: Buffer<RowId> = (0..2_000).map(|i| i * 7_919 % 2_000).collect();
    for (name, ids) in [
        ("descending", &descending),
        ("swapped", &swapped),
        ("shuffled", &shuffled),
    ] {
        assert!(!point_sized(ids.len() as u64), "{name}: {} ids", ids.len());
        let (codes, rows, listed) = streamed(memory, ids).await;
        let want = taken(memory, ids);
        assert_eq!(codes, want, "{name}: code chunks");
        assert_eq!(rows, want, "{name}: row chunks");
        assert_eq!(listed, 0, "{name}: no column read a piece at a time");
    }
}
