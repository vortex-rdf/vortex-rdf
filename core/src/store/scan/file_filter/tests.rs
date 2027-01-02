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

/// Matches past an offset are found to the last while they are not enough to
/// tell, and, however many they are, while they are at most one in sixteen of
/// the rows from the first of them on, the splits that hold none between them
/// counted too. Enough of them and denser, they are read by the filter from
/// the first of them on, the splits after those left unevaluated.
#[tokio::test]
async fn matches_past_an_offset_are_weighed_by_their_number_and_density() {
    use crate::observe::{Event, Recorder};
    use oxrdf::{GraphName, Literal, NamedNode, Quad};
    const ROWS: usize = 8 * 64;
    let iri = |name: String| NamedNode::new_unchecked(format!("http://example.org/{name}"));
    // A match every so many rows but in a gap, the offset, the splits of 64
    // rows evaluated, and whether the matches past the offset are left to the
    // filter.
    for (every, gap, offset, evaluated, dense) in [
        (16, 0..0, 0, 8, false),
        (16, 0..0, 3, 8, false),
        (15, 0..0, 0, 2, true),
        (15, 0..0, 1, 4, true),
        (15, 0..0, 4, 8, false),
        (2, 0..0, 0, 1, true),
        (2, 0..0, 248, 8, true),
        (2, 0..0, 249, 8, false),
        (2, 0..0, 300, 8, false),
        (8, 64..448, 1, 8, false),
        (1, 64..448, 57, 8, true),
    ] {
        let matches = |i: &usize| i.is_multiple_of(every) && !gap.contains(i);
        let quads: Vec<Quad> = (0..ROWS)
            .map(|i| {
                let p = if matches(&i) { "p0" } else { "p1" };
                let (s, p) = (iri(format!("s{i:03}")), iri(p.to_string()));
                Quad::new(s, p, Literal::from("o"), GraphName::DefaultGraph)
            })
            .collect();
        let (_dir, path) = crate::tests::write_chunked_store_file(&quads, 64).await;
        let store = crate::VortexRdfStore::from_file(&path).await.unwrap();
        let p0 = iri("p0".to_string());
        let view = (store.match_pattern(None, Some(&p0), None, None).await).unwrap();
        let base = view.quads.file().unwrap();
        let filter = base.filter.to_evaluate().expect("a filter left pending");
        let rec = Recorder::start();
        let all = RowSelection::All;
        let found = matches_past(&base.file, filter, &all, offset, 8).await;
        let splits = rec.count_where(|event| matches!(event, Event::SplitConsumed(_)));
        let label = format!("one in {every} but {gap:?} past {offset}");
        assert_eq!(splits, evaluated, "{label}: the splits evaluated");
        let rows = (0..ROWS).filter(matches).map(|i| i as u64);
        let want: Vec<RowId> = rows.skip(offset).collect();
        match found.unwrap() {
            MatchesPast::Ids(ids) => {
                assert!(!dense, "{label}: found to the last");
                assert_eq!(ids.as_slice(), want, "{label}: the ids");
            }
            MatchesPast::From(first) => {
                assert!(dense, "{label}: left to the filter");
                assert_eq!(first, want[0], "{label}: the first match");
            }
        }
    }
}
