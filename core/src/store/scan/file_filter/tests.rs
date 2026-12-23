use super::*;

/// Only a fold stopping at fewer matches than the first piece's rows is
/// cut into pieces.
#[test]
fn only_a_fold_short_of_the_first_piece_is_cut() {
    assert!(cut_into_pieces(1));
    assert!(cut_into_pieces(FIRST_PIECE_ROWS - 1));
    assert!(!cut_into_pieces(FIRST_PIECE_ROWS));
    assert!(!cut_into_pieces(usize::MAX));
}

/// An id selection evaluates only the splits holding its ids, each whole,
/// its mask narrowing it to the ids; a range evaluates the splits it
/// touches, clamped to its bounds; a whole-file selection, every split.
#[tokio::test]
async fn selection_split_ranges_skip_splits_holding_no_id() {
    let quads = crate::tests::modular_quads(8 * 32, 3, 4);
    let (_dir, path) = crate::tests::write_chunked_store_file(&quads, 32).await;
    let file = crate::tests::open_mapped(&path).await;
    let splits = file.splits().unwrap().to_vec();
    assert_eq!(splits.len(), 8, "one split per 32-row leaf");
    let ranges = |selection: RowSelection| selection_split_ranges(&file, &selection).unwrap().1;
    let ids = Buffer::from_iter([33u64, 40, 70, 200]);
    assert_eq!(
        ranges(RowSelection::Ids(ids)),
        [1, 2, 6].map(|k| splits[k].clone()),
        "the splits holding an id, the one holding two once"
    );
    assert_eq!(
        ranges(RowSelection::Range(40..100)),
        [40..64, 64..96, 96..100]
    );
    assert_eq!(ranges(RowSelection::All), splits);
}
