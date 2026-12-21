//! A located run declines a file view whose filter is still pending over
//! its base's every row.

use super::*;

/// A file view whose pushed filter is still pending over its base's every
/// row (no index serves the match and the zone maps rule out no row, so its
/// selection stays whole) holds fewer rows than its base: a located run over
/// the base would skip the filter, so none answers. `locate_codes` declines,
/// and the probe reads (count, codes, chunks) answer the view's own rows.
#[tokio::test]
async fn a_pending_file_filter_over_every_row_declines_the_located_run() {
    if !locate_enabled() {
        return;
    }
    let (_dir, path) = write_store_file(
        multiplicity_quads(),
        LayoutStrategy::Dictionary,
        IndexConfig::NoIndex.types(),
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let o3 = code_of(&store, "\"o3\"").await;
    let view = matched_view(&store, None, None, Some(&plain_literal("o3")), None).await;
    assert_eq!(view.view_statistics().selection, SelectionKind::All);
    let base = row_list(&store).await;
    // A subject holding o3 and other objects: the base's run of it is
    // longer than the view's.
    let s = base
        .iter()
        .filter(|r| r[2] == o3)
        .map(|r| r[0])
        .find(|&s| base.iter().any(|r| r[0] == s && r[2] != o3))
        .expect("a subject holding o3 and other objects");
    let mut want: Vec<[TermCode; 4]> = base
        .iter()
        .filter(|r| r[0] == s && r[2] == o3)
        .copied()
        .collect();
    want.sort_unstable();
    let pattern = crate::CodePattern::new(Some(s), None, None, None);
    assert!(view.locate_codes(pattern, 0, None).await.unwrap().is_none());
    let probe = Probe::from(pattern);
    assert_eq!(view.count_probe(&probe).await.unwrap(), want.len());
    let mut rows = probe_rows(&view, &probe).await;
    rows.sort_unstable();
    assert_eq!(rows, want, "probe_codes");
    let mut rows = chunked_rows(&view, &probe, 2).await;
    rows.sort_unstable();
    assert_eq!(rows, want, "probe_code_chunks");
}
