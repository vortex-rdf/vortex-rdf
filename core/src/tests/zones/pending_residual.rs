//! A residual compare left pending: an in-memory match over more rows than
//! the first piece holds leaves its residual compare pending until a read
//! needs it, and a keep a binary search locates narrows its rows first. A
//! count or a window compares only as far as it needs: with zones off (or no
//! zone map for its columns) in pieces, a zone's rows first and four times as
//! many each after, only until it has its live rows (the pins of those pieces
//! run with zones off); with zones on by its zone classes
//! (`tests::zones::residual`). Its answers are the eager compare's, over
//! every kind of selection, under tombstones and with a tail, either way; a
//! count or a window that reaches every row takes the compare whole, and a
//! read of rows compares it once and keeps the matches.

use super::*;
use crate::store::scan::pieces::FIRST_PIECE_ROWS;
use crate::store::test_hooks::ForcedZones;

/// The rows of each piece of a pending residual `rec` saw compared since its
/// last take, in order.
fn pieces(rec: &mut Recorder) -> Vec<usize> {
    rec.take_picked(|e| match e {
        Event::ResidualPiece(rows) => Some(*rows),
        _ => None,
    })
}

/// The rows of [`residual_quads`]: three pieces, the last of a thousand rows.
const ROWS: usize = 5 * ZONE_ROWS + 1_000;

/// [`ROWS`] quads, one per subject `s{i:06}`, so in row order, with the
/// predicate `p{i % 3}`, the object `"o{i % 50}"` and the default graph:
/// `p0` holds every third row, `"o7"` every fiftieth, both every 150th.
fn residual_quads() -> Vec<Quad> {
    graph_modular_quads(ROWS, 6, 3, 50, &[GraphName::DefaultGraph])
}

/// [`residual_quads`]' in-memory Dictionary stores without an index: built,
/// and its file loaded whole and adopted from its bytes (whose code columns
/// read through their probes). The file is written once per process (see
/// [`cached_store_file`]). Keep the `TempDir` alive for the stores'
/// lifetime.
async fn residual_stores() -> (tempfile::TempDir, Vec<(&'static str, VortexRdfStore)>) {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    let (dir, path) =
        cached_store_file(&BYTES, residual_quads, LayoutStrategy::Dictionary, vec![]).await;
    let mut stores = vec![(
        "built",
        built_store(residual_quads(), LayoutStrategy::Dictionary, vec![]).await,
    )];
    for open in [Open::Loaded, Open::BytesOwned] {
        stores.push((open.tag(), open.open(&path).await.unwrap()));
    }
    (dir, stores)
}

/// The probe of `(p, o)`, each `None` or the term of that name.
fn probe(p: Option<&str>, o: Option<&str>) -> Probe {
    Probe::new(None, p.map(iri), o.map(plain_literal), None)
}

/// A count at a limit compares the residual only until it has the limit's
/// rows: an ASK stops after the first piece, a count of more rows than it
/// holds after the next one, four times as large, and a count that finds
/// too few compares every piece to the end; each answer is the full
/// compare's.
#[tokio::test]
async fn a_count_compares_only_the_pieces_its_limit_needs() {
    // The pieces' route: zones off.
    let _zones = ForcedZones::set(false);
    let (_dir, stores) = residual_stores().await;
    // `p0` matches every third row: 2,731 in the first piece, 13,654 in the
    // first two.
    let first = FIRST_PIECE_ROWS.div_ceil(3);
    let two = (5 * FIRST_PIECE_ROWS).div_ceil(3);
    let p0 = probe(Some("p0"), None);
    for (label, store) in &stores {
        let deferred = Recorder::start();
        let mut compared = Recorder::start();
        let count = |limit: usize| {
            let probe = p0.clone().window(0, Some(limit));
            async move { store.count_probe(&probe).await }
        };
        assert_eq!(count(1).await.unwrap(), 1, "{label}: ASK");
        assert_eq!(
            pieces(&mut compared),
            [FIRST_PIECE_ROWS],
            "{label}: ASK compares the first piece"
        );
        assert_eq!(count(first + 1).await.unwrap(), first + 1, "{label}");
        assert_eq!(
            pieces(&mut compared),
            [FIRST_PIECE_ROWS, 4 * FIRST_PIECE_ROWS],
            "{label}: one row past the first piece's compares the second"
        );
        assert_eq!(count(two + 1).await.unwrap(), two + 1, "{label}");
        assert_eq!(
            pieces(&mut compared),
            [FIRST_PIECE_ROWS, 4 * FIRST_PIECE_ROWS, 1_000],
            "{label}: one row past the second piece's compares the rest"
        );
        // `"o7"` in `p0` (every 150th row, from row 57) has far fewer rows
        // than the limit: every piece is compared, to the end.
        let p0_o7 = probe(Some("p0"), Some("o7")).window(0, Some(ROWS / 2));
        let want = (ROWS - 57).div_ceil(150);
        assert_eq!(store.count_probe(&p0_o7).await.unwrap(), want, "{label}");
        assert_eq!(
            pieces(&mut compared),
            [FIRST_PIECE_ROWS, 4 * FIRST_PIECE_ROWS, 1_000],
            "{label}: a limit the rows never reach compares every piece"
        );
        assert_eq!(
            deferred.count(&Event::ResidualDeferred),
            4,
            "{label}: every count left its compare pending"
        );
    }
}

/// A window compares the residual only until it has the window's last row,
/// its rows the eager match's: a first page stops after the first piece.
#[tokio::test]
async fn a_window_compares_only_the_pieces_it_reaches() {
    // The pieces' route: zones off.
    let _zones = ForcedZones::set(false);
    let (_dir, stores) = residual_stores().await;
    let p0 = probe(Some("p0"), None);
    for (label, store) in &stores {
        let eager = matched_view(store, None, Some(&iri("p0")), None, None)
            .await
            .quads_vec()
            .await
            .unwrap();
        let mut compared = Recorder::start();
        let page = store
            .run_probe(&p0.clone().window(10, Some(64)))
            .await
            .unwrap();
        assert_eq!(
            pieces(&mut compared),
            [FIRST_PIECE_ROWS],
            "{label}: a first page compares the first piece"
        );
        assert_eq!(page.quads_vec().await.unwrap(), eager[10..74], "{label}");
    }
}

/// A window of no rows reads nothing on every route of a pending compare:
/// by zones (zones on), by pieces whose compares skip zones by their bounds
/// (zones off), and by pieces over columns without zone maps (the Default
/// layout's strings), at the matches' start, past it, and at and past the
/// last selected row, where a window of one row or more would take the
/// compare whole. It holds no row.
#[tokio::test]
async fn limit_zero_windows_read_nothing_on_every_route() {
    let (_dir, mut stores) = residual_stores().await;
    stores.push((
        "default",
        built_store(residual_quads(), LayoutStrategy::Default, vec![]).await,
    ));
    for zones in [true, false] {
        let _zones = ForcedZones::set(zones);
        for (label, store) in &stores {
            for offset in [0, 5, ROWS, ROWS + 1] {
                let window = probe(Some("p0"), None).window(offset, Some(0));
                let rec = Recorder::start();
                let page = store.run_probe(&window).await.unwrap();
                let read = rec.count_where(|e| {
                    matches!(
                        e,
                        Event::ResidualCompared(_)
                            | Event::ResidualPiece(_)
                            | Event::ZoneRecorded(_)
                            | Event::ZoneCounted(_)
                    )
                });
                drop(rec);
                let tag = format!("{label} zones {zones} offset {offset}");
                assert_eq!(read, 0, "{tag}: nothing read");
                assert!(page.quads_vec().await.unwrap().is_empty(), "{tag}");
            }
        }
    }
}

/// Every count and window of a pending compare answers as the eager match,
/// zones off (by pieces) and on (by zone classes):
/// patterns whose rows every piece holds (`p0`, `"o7"`, the default graph)
/// and fewer (`p1` with `"o7"`), at windows that end in each piece, at the
/// matches' end and past it, over the store, a window of it (a range from
/// its 1,000th row), a chained match's id list,
/// tombstones (among them every `p0` row with `"o0"`, the first `p0` row
/// included) and a tail holding matches of every pattern.
#[tokio::test]
async fn a_pending_compare_answers_as_the_eager_match() {
    let (_dir, stores) = residual_stores().await;
    let tail_quads = [
        make_quad(
            "http://example.org/tail0",
            "http://example.org/p0",
            "o7",
            GraphName::DefaultGraph,
        ),
        make_quad(
            "http://example.org/tail1",
            "http://example.org/p1",
            "o7",
            GraphName::DefaultGraph,
        ),
    ];
    let probes = [
        probe(Some("p0"), None),
        probe(None, Some("o7")),
        probe(Some("p1"), Some("o7")),
        Probe::new(None, None, None, Some(GraphName::DefaultGraph)),
    ];
    for ((label, store), on) in stores
        .iter()
        .flat_map(|store| [(store, false), (store, true)])
    {
        let _zones = ForcedZones::set(on);
        let label = format!("{label} (zones {})", if on { "on" } else { "off" });
        let views = [
            ("plain", store.clone()),
            ("windowed", store.window(1_000, ROWS).await.unwrap()),
            (
                "chained",
                matched_view(store, None, Some(&iri("p0")), None, None).await,
            ),
            (
                "tombstoned",
                store
                    .delete_matching(None, Some(&iri("p0")), Some(&plain_literal("o0")), None)
                    .await
                    .unwrap(),
            ),
            ("tailed", store.add_quads(tail_quads.clone()).await.unwrap()),
        ];
        for (shape, view) in &views {
            for probe in &probes {
                let eager = view
                    .match_pattern(
                        None,
                        probe.predicate.as_ref(),
                        probe.object.as_ref(),
                        probe.graph.as_ref(),
                    )
                    .await
                    .unwrap()
                    .quads_vec()
                    .await
                    .unwrap();
                let n = eager.len();
                let tag = format!(
                    "{label}, {shape}, ({:?}, {:?}, {:?})",
                    probe.predicate, probe.object, probe.graph
                );
                for (offset, limit) in [
                    (0, 1),
                    (0, 64),
                    (5, 2_000),
                    (100, 3_000),
                    (0, 12_000),
                    (n.saturating_sub(3), 2),
                    (n.saturating_sub(3), 10),
                    (0, n.saturating_sub(1).max(1)),
                    (n, 1),
                    (n + 1, 5),
                ] {
                    let windowed = probe.clone().window(offset, Some(limit));
                    let end = offset.saturating_add(limit).min(n);
                    let want = &eager[offset.min(n)..end];
                    assert_eq!(
                        view.count_probe(&windowed).await.unwrap(),
                        want.len(),
                        "{tag}: count ({offset}, {limit})"
                    );
                    let got = view.run_probe(&windowed).await.unwrap();
                    assert_eq!(
                        got.quads_vec().await.unwrap(),
                        want,
                        "{tag}: window ({offset}, {limit})"
                    );
                    assert_eq!(
                        got.size().await.unwrap(),
                        want.len(),
                        "{tag}: window ({offset}, {limit}) size"
                    );
                }
            }
        }
    }
}

/// Tombstones that leave a pending compare no live row: a count compares
/// every piece and finds none, and a window takes nothing.
#[tokio::test]
async fn a_pending_compare_counts_only_live_rows() {
    // The pieces' route: zones off.
    let _zones = ForcedZones::set(false);
    let (_dir, stores) = residual_stores().await;
    let p0_o0 = probe(Some("p0"), Some("o0"));
    for (label, store) in &stores {
        let deleted = store
            .delete_matching(None, Some(&iri("p0")), Some(&plain_literal("o0")), None)
            .await
            .unwrap();
        let mut compared = Recorder::start();
        let ask = p0_o0.clone().window(0, Some(1));
        assert_eq!(deleted.count_probe(&ask).await.unwrap(), 0, "{label}");
        assert_eq!(
            pieces(&mut compared),
            [FIRST_PIECE_ROWS, 4 * FIRST_PIECE_ROWS, 1_000],
            "{label}: no live row stops the count early"
        );
        let page = deleted.run_probe(&ask).await.unwrap();
        assert!(page.quads_vec().await.unwrap().is_empty(), "{label}");
    }
}

/// Every match over more rows than the first piece holds leaves its compare
/// pending, whatever its caller does next: counts with no limit, capped
/// counts and windows that reach every row, a probe with keeps and a match
/// a caller reads row by row, each with the eager match's answer. A count
/// with no limit is counted by its zones, with no row compared. Only a
/// selection no wider than the first piece compares its match at once.
#[tokio::test]
async fn only_a_selection_of_one_piece_compares_its_match_at_once() {
    let _zones_on = crate::store::test_hooks::ForcedZones::set(true);
    let (_dir, stores) = residual_stores().await;
    let p0 = probe(Some("p0"), None);
    let p0_rows = ROWS.div_ceil(3);
    for (label, store) in &stores {
        let count = |probe: Probe| async move { store.count_probe(&probe).await.unwrap() };
        let rec = Recorder::start();
        assert_eq!(count(p0.clone()).await, p0_rows, "{label}: no limit");
        assert_eq!(
            count(p0.clone().window(3, None)).await,
            p0_rows - 3,
            "{label}: an offset alone"
        );
        assert!(compared_rows(&rec).is_empty(), "{label}: counted by zones");
        assert_eq!(
            count(p0.clone().window(0, Some(ROWS))).await,
            p0_rows,
            "{label}: a limit of every row"
        );
        assert_eq!(
            count(p0.clone().window(3, Some(ROWS - 3))).await,
            p0_rows - 3,
            "{label}: an offset and a limit that reach every row"
        );
        let kept = p0
            .clone()
            .keep(QuadColumn::O, Keep::range(0..TermCode::MAX))
            .window(0, Some(1));
        assert_eq!(count(kept).await, 1, "{label}: a probe with keeps");
        let page = store
            .run_probe(&p0.clone().window(0, Some(ROWS)))
            .await
            .unwrap();
        assert_eq!(page.size().await.unwrap(), p0_rows, "{label}: a window");
        assert!(
            matched_view(store, None, Some(&iri("p0")), None, None)
                .await
                .exists()
                .await
                .unwrap(),
            "{label}: match_pattern"
        );
        assert_eq!(
            rec.count(&Event::ResidualDeferred),
            7,
            "{label}: each match left its compare pending"
        );
        let narrow = store.window(0, FIRST_PIECE_ROWS).await.unwrap();
        let one_piece = Recorder::start();
        assert_eq!(
            narrow
                .count_probe(&p0.clone().window(0, Some(1)))
                .await
                .unwrap(),
            1,
            "{label}: a selection of one piece"
        );
        assert_eq!(
            one_piece.count(&Event::ResidualDeferred),
            0,
            "{label}: compared at once"
        );
    }
}

/// A pending compare a count runs to the end keeps its matches: later counts
/// and windows of the same view compare nothing more, and under tombstones
/// still count and take only the live rows.
#[tokio::test]
async fn a_pending_compare_run_to_the_end_keeps_its_matches() {
    // The pieces' route: zones off.
    let _zones = ForcedZones::set(false);
    use crate::store::IdsNeed;

    let (_dir, stores) = residual_stores().await;
    let p0 = iri("p0");
    for (label, store) in &stores {
        // Every `p0` row with `"o0"` deleted, the first `p0` row among them.
        let store = store
            .delete_matching(None, Some(&p0), Some(&plain_literal("o0")), None)
            .await
            .unwrap();
        let eager = matched_view(&store, None, Some(&p0), None, None)
            .await
            .quads_vec()
            .await
            .unwrap();
        let need = IdsNeed::CountOrWindow { reach: 1 };
        let view = store
            .match_pattern_for(None, Some(&p0), None, None, need)
            .await
            .unwrap();
        assert_eq!(
            view.debug_row_ids_materialized(),
            Some(false),
            "{label}: pending"
        );
        let mut compared = Recorder::start();
        assert_eq!(
            view.size_capped(usize::MAX).await.unwrap(),
            eager.len(),
            "{label}: every live row"
        );
        assert_eq!(
            pieces(&mut compared),
            [ROWS],
            "{label}: a count of every row compares one piece"
        );
        assert_eq!(
            view.size_capped(usize::MAX).await.unwrap(),
            eager.len(),
            "{label}: every live row, again"
        );
        assert_eq!(view.size_capped(1).await.unwrap(), 1, "{label}");
        let page = view.window(2, 3).await.unwrap();
        assert_eq!(page.quads_vec().await.unwrap(), eager[2..5], "{label}");
        assert!(
            pieces(&mut compared).is_empty(),
            "{label}: the kept matches answer"
        );
    }
}

/// The code of subject `s{i:06}` of [`residual_quads`] in `store`.
async fn subject_code(store: &VortexRdfStore, i: usize) -> TermCode {
    code_of(store, &format!("<http://example.org/s{i:06}>")).await
}

/// A keep a binary search locates in the rows a pending compare still has to
/// compare narrows those rows before the compare runs: a few subjects compare
/// only their rows, a range of subjects leaves the compare pending over the
/// range alone, and subjects whose rows the compare drops leave no row. A
/// keep no search locates (on the object) compares the whole selection first.
#[tokio::test]
async fn a_located_keep_narrows_a_pending_compare_before_it_runs() {
    let (_dir, stores) = residual_stores().await;
    let p0 = iri("p0");
    let quads = residual_quads();
    let summed = |rec: &Recorder| compared_rows(rec).iter().sum::<u64>();
    for (label, store) in &stores {
        let view = matched_view(store, None, Some(&p0), None, None).await;

        let rec = Recorder::start();
        let mut few = Vec::new();
        for i in [0, 3, 4] {
            few.push(subject_code(store, i).await);
        }
        let kept = view.keep(QuadColumn::S, &Keep::set(few)).await.unwrap();
        let subjects: Vec<NamedOrBlankNode> = kept
            .quads_vec()
            .await
            .unwrap()
            .into_iter()
            .map(|quad| quad.subject)
            .collect();
        assert_eq!(
            subjects,
            [iri_subject("s000000"), iri_subject("s000003")],
            "{label}: a few subjects"
        );
        assert_eq!(summed(&rec), 3, "{label}: their rows alone compared");

        let rec = Recorder::start();
        let range =
            Keep::range(subject_code(store, 2_000).await..subject_code(store, 30_000).await);
        let kept = view.keep(QuadColumn::S, &range).await.unwrap();
        assert_eq!(
            rec.count(&Event::ResidualDeferred),
            1,
            "{label}: a range of subjects left pending"
        );
        assert_eq!(summed(&rec), 0, "{label}: nothing compared yet");
        let want: Vec<Quad> = quads[2_000..30_000]
            .iter()
            .filter(|quad| quad.predicate == p0)
            .cloned()
            .collect();
        assert_eq!(kept.quads_vec().await.unwrap(), want, "{label}: the range");
        assert_eq!(
            summed(&rec),
            28_000,
            "{label}: the range's rows alone compared"
        );

        let dropped = Keep::set([subject_code(store, 1).await, subject_code(store, 2).await]);
        let kept = view.keep(QuadColumn::S, &dropped).await.unwrap();
        assert_eq!(
            kept.size().await.unwrap(),
            0,
            "{label}: rows the compare drops"
        );

        let rec = Recorder::start();
        let o7 = Keep::set([code_of(store, "\"o7\"").await]);
        let kept = view.keep(QuadColumn::O, &o7).await.unwrap();
        assert_eq!(summed(&rec), ROWS as u64, "{label}: compared first");
        let o7 = plain_literal("o7");
        let want: Vec<Quad> = quads
            .iter()
            .filter(|quad| quad.predicate == p0 && quad.object == o7)
            .cloned()
            .collect();
        assert_eq!(kept.quads_vec().await.unwrap(), want, "{label}: an object");
    }
}

/// A keep a binary search locates in no row at all (a code no subject holds)
/// leaves no row and compares nothing: the compare over the rows it located,
/// none, runs at once.
#[tokio::test]
async fn a_located_keep_that_admits_no_row_compares_nothing() {
    let (_dir, stores) = residual_stores().await;
    let p0 = iri("p0");
    for (label, store) in &stores {
        let view = matched_view(store, None, Some(&p0), None, None).await;
        let rec = Recorder::start();
        let absent = Keep::set([code_of(store, "\"o7\"").await]);
        let kept = view.keep(QuadColumn::S, &absent).await.unwrap();
        assert_eq!(kept.size().await.unwrap(), 0, "{label}: no row");
        assert_eq!(
            compared_rows(&rec).iter().sum::<u64>(),
            0,
            "{label}: nothing compared"
        );
    }
}

/// A match's compare not yet run is described as a pending filter is: the
/// rows it compares bound the count (their live rows under tombstones), and
/// the selection is theirs; nothing is compared to describe it. Once a read
/// compares it, the count is exact and the selection the matches'.
#[tokio::test]
async fn a_pending_compare_is_described_as_a_pending_filter() {
    let (_dir, stores) = residual_stores().await;
    let p0 = iri("p0");
    let stats = |view: &VortexRdfStore| {
        let stats = view.view_statistics().unwrap();
        (stats.rows, stats.selection, stats.pending_filter)
    };
    for (label, store) in &stores {
        let o0 = plain_literal("o0");
        let deleted = store
            .delete_matching(None, Some(&p0), Some(&o0), None)
            .await
            .unwrap();
        let rec = Recorder::start();
        let view = matched_view(store, None, Some(&p0), None, None).await;
        assert_eq!(
            stats(&view),
            (RowCountHint::at_most(ROWS), SelectionKind::All, true),
            "{label}"
        );
        let ranged = store
            .window(0, 3 * ZONE_ROWS)
            .await
            .unwrap()
            .match_pattern(None, Some(&p0), None, None)
            .await
            .unwrap();
        assert_eq!(
            stats(&ranged),
            (
                RowCountHint::at_most(3 * ZONE_ROWS),
                SelectionKind::Range,
                true
            ),
            "{label}: a window's match"
        );
        let tombstoned = matched_view(&deleted, None, Some(&p0), None, None).await;
        let live = ROWS - ROWS.div_ceil(150);
        assert_eq!(
            stats(&tombstoned),
            (RowCountHint::at_most(live), SelectionKind::All, true),
            "{label}: the live rows to compare"
        );
        assert!(compared_rows(&rec).is_empty(), "{label}: nothing compared");
        view.quads_vec().await.unwrap();
        assert_eq!(
            stats(&view),
            (
                RowCountHint::exact(ROWS.div_ceil(3)),
                SelectionKind::Ids,
                false
            ),
            "{label}: compared"
        );
    }
}

/// A window that reaches every row of a pending compare compares the whole
/// selection once, as the eager compare does, rather than zone by zone; a
/// capped count that reaches every row counts it by its zones, comparing
/// none.
#[tokio::test]
async fn reaching_every_row_takes_a_pending_compare_whole() {
    use crate::store::IdsNeed;

    let _zones = ForcedZones::set(true);
    let (_dir, stores) = residual_stores().await;
    let p0 = iri("p0");
    let p0_rows = ROWS.div_ceil(3);
    for (label, store) in &stores {
        let need = IdsNeed::CountOrWindow { reach: 1 };
        let view = store
            .match_pattern_for(None, Some(&p0), None, None, need)
            .await
            .unwrap();
        let rec = Recorder::start();
        assert_eq!(view.size_capped(ROWS).await.unwrap(), p0_rows, "{label}");
        assert!(compared_rows(&rec).is_empty(), "{label}: counted by zones");
        let page = view.window(0, ROWS).await.unwrap();
        assert_eq!(page.size().await.unwrap(), p0_rows, "{label}");
        assert_eq!(
            compared_rows(&rec),
            [ROWS as u64],
            "{label}: one compare of the whole selection"
        );
    }
}

/// A count that compares the whole selection by zones (no zone counted
/// unread: both equalities are left to compare in every zone) keeps the
/// matches it found, so a second count and a read compare nothing more.
#[tokio::test]
async fn a_count_that_compares_every_row_keeps_the_matches() {
    let _zones = ForcedZones::set(true);
    let (_dir, stores) = residual_stores().await;
    let (p0, o7) = (iri("p0"), plain_literal("o7"));
    let want: Vec<Quad> = residual_quads()
        .into_iter()
        .filter(|quad| quad.predicate == p0 && quad.object == o7)
        .collect();
    for (label, store) in &stores {
        let view = matched_view(store, None, Some(&p0), Some(&o7), None).await;
        let rec = Recorder::start();
        assert_eq!(view.size().await.unwrap(), want.len(), "{label}: a count");
        assert_eq!(view.size().await.unwrap(), want.len(), "{label}: again");
        assert_eq!(view.quads_vec().await.unwrap(), want, "{label}: a read");
        assert_eq!(
            compared_rows(&rec),
            [ROWS as u64],
            "{label}: the first count's compare alone"
        );
    }
}

/// The quads of `quads` whose predicate is `p0`, in order.
fn p0_quads(quads: impl IntoIterator<Item = Quad>) -> Vec<Quad> {
    let p0 = iri("p0");
    quads.into_iter().filter(|q| q.predicate == p0).collect()
}

/// A match read row by row leaves its compare pending over more rows than a
/// piece holds: the match compares nothing, the first read compares the
/// selection, and later reads take the kept matches.
#[tokio::test]
async fn a_match_leaves_its_compare_pending_until_a_read_needs_it() {
    let (_dir, stores) = residual_stores().await;
    let want = p0_quads(residual_quads());
    for (label, store) in &stores {
        let rec = Recorder::start();
        let view = matched_view(store, None, Some(&iri("p0")), None, None).await;
        assert_eq!(
            rec.count(&Event::ResidualDeferred),
            1,
            "{label}: left pending"
        );
        assert!(
            compared_rows(&rec).is_empty(),
            "{label}: the match compares nothing"
        );
        assert_eq!(view.quads_vec().await.unwrap(), want, "{label}");
        let after_read = compared_rows(&rec).len();
        assert!(after_read > 0, "{label}: the read compares");
        assert_eq!(view.quads_vec().await.unwrap(), want, "{label}: again");
        assert_eq!(
            compared_rows(&rec).len(),
            after_read,
            "{label}: the matches are kept"
        );
    }
}

/// Every read of a match whose compare is left pending answers as the eager
/// compare: its rows, its count, a window, its partitions, its chunk streams
/// and a chained match, over the store, with tombstones (every `p0` row with
/// `"o0"`) and with a tail quad of `p0` (chunk streams aside, which a tailed
/// Dictionary view does not serve).
#[tokio::test]
async fn every_read_of_a_pending_compare_answers_as_the_eager_match() {
    use futures::StreamExt;
    use std::num::NonZeroUsize;

    let (_dir, stores) = residual_stores().await;
    let (p0, o0, o7) = (iri("p0"), plain_literal("o0"), plain_literal("o7"));
    let tail = make_quad(
        "http://example.org/tail0",
        "http://example.org/p0",
        "o7",
        GraphName::DefaultGraph,
    );
    for (label, store) in &stores {
        let shapes = [
            ("plain", store.clone(), p0_quads(residual_quads())),
            (
                "tombstoned",
                store
                    .delete_matching(None, Some(&p0), Some(&o0), None)
                    .await
                    .unwrap(),
                p0_quads(residual_quads())
                    .into_iter()
                    .filter(|q| q.object != o0)
                    .collect(),
            ),
            (
                "tailed",
                store.add_quads([tail.clone()]).await.unwrap(),
                p0_quads(residual_quads().into_iter().chain([tail.clone()])),
            ),
        ];
        for (shape, base, want) in &shapes {
            let tag = format!("{label}, {shape}");
            let view = || matched_view(base, None, Some(&p0), None, None);
            assert_eq!(view().await.quads_vec().await.unwrap(), *want, "{tag}");
            assert_eq!(view().await.size().await.unwrap(), want.len(), "{tag}");
            let page = view().await.window(5, 10).await.unwrap();
            assert_eq!(page.quads_vec().await.unwrap(), want[5..15], "{tag}");
            for n in [1, 4] {
                let parts = view()
                    .await
                    .partitions(NonZeroUsize::new(n).unwrap())
                    .await
                    .unwrap();
                let mut read = Vec::new();
                for part in &parts {
                    read.extend(part.quads_vec().await.unwrap());
                }
                assert_eq!(read, *want, "{tag}: {n} partitions");
            }
            if *shape != "tailed" {
                let mut rows = 0;
                let mut chunks = view().await.row_chunks(1_000).unwrap();
                while let Some(chunk) = chunks.next().await {
                    rows += chunk.unwrap().len();
                }
                assert_eq!(rows, want.len(), "{tag}: row chunks");
                let mut rows = 0;
                let mut chunks = view().await.code_chunks(&QuadColumn::ALL, 1_000).unwrap();
                while let Some(chunk) = chunks.next().await {
                    rows += chunk.unwrap()[0].len();
                }
                assert_eq!(rows, want.len(), "{tag}: code chunks");
            }
            let chained = view()
                .await
                .match_pattern(None, None, Some(&o7), None)
                .await
                .unwrap();
            let with_o7: Vec<Quad> = want.iter().filter(|q| q.object == o7).cloned().collect();
            assert_eq!(
                chained.quads_vec().await.unwrap(),
                with_o7,
                "{tag}: chained"
            );
        }
    }
}
