use super::*;
use std::ops::Range;

#[tokio::test]
async fn test_keep_on_file_matches_brute_force() {
    for fixture in file_stores().await {
        assert_keeps_match_brute_force(&fixture.store, &fixture.tag()).await;
    }
}

#[tokio::test]
async fn test_window_on_file_matches_slicing() {
    for fixture in file_stores().await {
        assert_windows_match_slicing(&fixture.store, &fixture.tag()).await;
    }
}

/// A very wide set — too many codes to look up run by run — is streamed
/// and tested in memory over the column and still agrees with brute force,
/// over a pending filter too.
#[tokio::test]
async fn test_keep_wide_set_on_file() {
    let (_dir, path) = write_store_file(fixture_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let dict = store.dict_reader().unwrap();
    let (lo, hi) = dict.prefix_range("<http://example.org/s").await.unwrap();
    assert!(hi - lo > 2_000);
    let wide = Keep::set((lo..hi).filter(|c| c % 3 != 0).chain([0, 1, 2]));
    let p1 = iri("p1");
    for (tag, view) in [
        ("whole", store.clone()),
        (
            "filtered",
            matched_view(&store, None, Some(&p1), None, None).await,
        ),
    ] {
        let rows = sorted_rows(&view).await;
        let narrowed = view.keep(QuadColumn::S, &wide).await.unwrap();
        assert_eq!(
            sorted_rows(&narrowed).await,
            brute_keep(&rows, QuadColumn::S, &wide),
            "{tag}"
        );
        assert_eq!(
            narrowed.size().await.unwrap(),
            brute_keep(&rows, QuadColumn::S, &wide).len()
        );
    }
}

/// A copy-indexed file store serves a predicate + object + graph match
/// from the index and keeps the graph test as a residual filter on the
/// served view. Counting that view up to a cap, and asking whether it
/// holds anything, count through the filter.
#[tokio::test]
async fn test_a_served_view_with_a_residual_filter_counts_up_to_a_cap() {
    let quads = fixture_quads();
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let p1 = iri("p1");
    let o3 = plain_literal("o3");
    let g1 = iri_graph("g1");
    let expected = quads
        .iter()
        .filter(|q| q.predicate == p1 && q.object == o3 && q.graph_name == g1)
        .count();
    assert!(expected > 2, "the fixture has matches to cap");

    let view = matched_view(&store, None, Some(&p1), Some(&o3), Some(&g1)).await;

    assert_eq!(view.size().await.unwrap(), expected);
    assert_eq!(view.size_capped(2).await.unwrap(), 2);
    assert_eq!(view.size_capped(usize::MAX).await.unwrap(), expected);
    assert!(view.exists().await.unwrap());
}

/// A keep on a file view is applied by the store's own kernel, never as a
/// filter expression: however many distinct code sets and ranges are
/// kept, the file handle binds no shape beyond the ones a first keep and
/// a first row read bind.
#[tokio::test]
async fn test_file_keeps_bind_no_expressions() {
    let quads = modular_quads(64, 3, 8);
    let (_dir, path) = write_store_file(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let dict = store.dict_reader().unwrap();
    let p0 = iri("p0");
    let view = matched_view(&store, None, Some(&p0), None, None).await;
    let first = dict.encode("\"object 0\"").await.unwrap().unwrap();
    // One keep and one row read bind every shape the loop uses: the
    // keep's filter and column projection, and the row read's projection.
    let warm = view.keep(QuadColumn::O, &Keep::set([first])).await.unwrap();
    view_strings(&warm).await;
    let bound = store.debug_bound_exprs().unwrap();
    for i in 0..8 {
        let code = dict
            .encode(&format!("\"object {i}\""))
            .await
            .unwrap()
            .unwrap();
        let kept = view.keep(QuadColumn::O, &Keep::set([code])).await.unwrap();
        assert_eq!(
            view_strings(&kept).await,
            expected_strings(&quads, |j| j % 3 == 0 && j % 8 == i),
            "object {i}"
        );
        let ranged = view
            .keep(QuadColumn::O, &Keep::range(code..code + 1))
            .await
            .unwrap();
        assert_eq!(ranged.size().await.unwrap(), kept.size().await.unwrap());
    }
    assert_eq!(store.debug_bound_exprs().unwrap(), bound);
}

/// Every new constant asked about on an unindexed role binds a new
/// expression, and Vortex's reader caches key their entries by that
/// identity without evicting any. Past the bound tree memo's cap — which
/// clears wholesale — the file's reader tree is retired: the tree that
/// was current at the start is gone once the loop has run, answers stay
/// exact across the retirement, and the memo stays within its cap.
#[tokio::test]
async fn test_distinct_constants_retire_the_reader_tree() {
    let distinct = crate::store::persist::memo::BIND_MEMO_MAX + 200;
    let quads: Vec<Quad> = (0..distinct)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i}"),
                "http://example.org/p0",
                &format!("o{i}"),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let first_tree = {
        let reader = store.debug_root_reader().unwrap();
        std::sync::Arc::downgrade(&reader)
    };

    for i in 0..distinct {
        let object = plain_literal(&format!("o{i}"));
        let matched = matched_view(&store, None, None, Some(&object), None).await;
        assert_eq!(matched.size().await.unwrap(), 1, "object o{i}");
    }

    assert!(
        store.debug_bound_exprs().unwrap() <= crate::store::persist::memo::BIND_MEMO_MAX,
        "the bound tree memo is capped"
    );
    assert!(
        first_tree.upgrade().is_none(),
        "the reader tree from before the memo cleared is still alive"
    );
}

/// One 160,000-row file, past one scan split's worth of rows, opened mapped
/// once, serves both multi-split keep checks below over the same views.
#[tokio::test]
async fn test_keeps_on_a_multi_split_file() {
    let (_dir, path) = multi_window_dictionary_file().await;
    let opened = crate::tests::open_mapped(&path).await;
    assert!(
        opened.splits().unwrap().len() > 1,
        "the fixture must span several scan splits"
    );
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let views = split_file_views(&store).await;
    keep_spans_scan_splits(&store, &views).await;
    s_keeps_match_brute_force(&store, &views).await;
}

/// The views of the multi-split file both of its keep checks narrow, each
/// beside its tag: the whole file, a pending filter (`p0`) and a row window.
async fn split_file_views(store: &VortexRdfStore) -> Vec<(&'static str, VortexRdfStore)> {
    let p0 = iri("p0");
    vec![
        ("whole", store.clone()),
        (
            "filtered",
            matched_view(store, None, Some(&p0), None, None).await,
        ),
        ("window", store.window(10_000, 140_000).await.unwrap()),
    ]
}

/// Past one scan split's worth of rows the column streams in several
/// chunks: the positions a keep admits must carry across the chunk
/// boundaries, over the whole file, a pending filter, a row window and a
/// keep chained on a keep.
async fn keep_spans_scan_splits(store: &VortexRdfStore, views: &[(&str, VortexRdfStore)]) {
    let dict = store.dict_reader().unwrap();
    let (o_lo, _) = dict.prefix_range("\"").await.unwrap();
    let (s_lo, s_hi) = dict.prefix_range("<http://example.org/s").await.unwrap();
    let objects = Keep::set([o_lo + 1, o_lo + 5]);
    let subjects = Keep::range(s_lo..s_lo + (s_hi - s_lo) / 2);
    for (tag, view) in views {
        let rows = sorted_rows(view).await;
        let narrowed = view.keep(QuadColumn::O, &objects).await.unwrap();
        let expected = brute_keep(&rows, QuadColumn::O, &objects);
        assert!(!expected.is_empty() && expected.len() < rows.len(), "{tag}");
        assert_eq!(sorted_rows(&narrowed).await, expected, "{tag}");
        let chained = narrowed.keep(QuadColumn::S, &subjects).await.unwrap();
        let chained_expected = brute_keep(&expected, QuadColumn::S, &subjects);
        assert!(
            !chained_expected.is_empty() && chained_expected.len() < expected.len(),
            "{tag} chained"
        );
        assert_eq!(
            sorted_rows(&chained).await,
            chained_expected,
            "{tag} chained"
        );
    }
}

// ─── Keeps on the sorted subject column: located runs ─────────────────

/// 12,000 distinct quads in subject runs of five rows (2,400 subjects,
/// three predicates, eight objects).
fn run_quads() -> Vec<Quad> {
    (0..12_000)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{:05}", i / 5),
                &format!("http://example.org/p{}", i % 3),
                &format!("object {}", i % 8),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// How a view's selection reads, which fixes the selection a keep leaves.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Sel {
    /// Every row or one range of rows, nothing pending.
    Range,
    /// Every row or one range of rows, with a filter still pending.
    Pending,
    /// An explicit id list.
    Ids,
}

/// How a set keep on the sorted subject column reads the file.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SetRead {
    /// Looked up code by code, or several ranges range by range, by the
    /// column's own search of its chunks.
    ByCode,
    /// Located as the range its consecutive codes fill: two searches, none
    /// a code.
    AsRange,
    /// Streamed: too many codes for its selection to look up.
    Streamed,
}

/// A view over the store with the shape of its selection.
struct View {
    tag: &'static str,
    view: VortexRdfStore,
    sel: Sel,
}

/// A mapped store file sorted by subject whose columns are twelve
/// 1,001-row leaves (so a five-row subject run straddles nine of the
/// eleven leaf boundaries), with its rows in file order as the oracle
/// every located keep is checked against.
struct RunStore {
    _dir: tempfile::TempDir,
    store: VortexRdfStore,
    /// Every row's codes, in file order.
    rows: Vec<[TermCode; 4]>,
    /// The subject namespace's code range.
    subjects: Range<TermCode>,
    /// The first row of every leaf after the first.
    boundaries: Vec<usize>,
}

impl RunStore {
    async fn open() -> Self {
        let (dir, path) = write_chunked_store_file(&run_quads(), 1_001).await;
        let opened = crate::tests::open_mapped(&path).await;
        let boundaries: Vec<usize> = opened
            .splits()
            .unwrap()
            .iter()
            .skip(1)
            .map(|split| split.start as usize)
            .collect();
        assert_eq!(boundaries.len(), 11, "twelve leaves");
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        assert_eq!(store.debug_file_mapped(), Some(true));
        let rows = row_list(&store).await;
        assert!(rows.is_sorted_by_key(|row| row[0]), "the file is s-sorted");
        assert!(
            boundaries.iter().any(|&b| rows[b - 1][0] == rows[b][0]),
            "a subject's run must straddle a leaf boundary"
        );
        let (lo, hi) = store
            .dict_reader()
            .unwrap()
            .prefix_range("<http://example.org/s")
            .await
            .unwrap();
        Self {
            _dir: dir,
            store,
            rows,
            subjects: lo..hi,
            boundaries,
        }
    }

    /// Views over every selection shape the located kernel meets: the
    /// whole store, a pending filter, an id list (an `o` keep's result),
    /// a row window and a window over the pending filter.
    async fn views(&self) -> Vec<View> {
        let p0 = iri("p0");
        let pending = matched_view(&self.store, None, Some(&p0), None, None).await;
        let (o_lo, _) = self
            .store
            .dict_reader()
            .unwrap()
            .prefix_range("\"")
            .await
            .unwrap();
        let objects = self
            .store
            .keep(QuadColumn::O, &Keep::set([o_lo + 1, o_lo + 5]))
            .await
            .unwrap();
        // A window of its every row, which runs its keep: the id list a keep
        // of it meets, no keep waiting on it (a subject keep of a view with
        // the objects' keep waiting, read or not, plans the two together).
        let rows = objects.size().await.unwrap();
        let ids = objects.window(0, rows).await.unwrap();
        vec![
            View {
                tag: "whole",
                view: self.store.clone(),
                sel: Sel::Range,
            },
            View {
                tag: "pending",
                view: pending.clone(),
                sel: Sel::Pending,
            },
            View {
                tag: "ids",
                view: ids,
                sel: Sel::Ids,
            },
            View {
                tag: "window",
                view: self.store.window(1_000, 10_000).await.unwrap(),
                sel: Sel::Range,
            },
            View {
                tag: "pending-window",
                view: pending.window(5, 3_000).await.unwrap(),
                sel: Sel::Ids,
            },
        ]
    }

    /// Range keeps from the block's ends to the runs a leaf boundary cuts.
    fn range_keeps(&self) -> Vec<(String, Keep)> {
        let Range { start: lo, end: hi } = self.subjects.clone();
        let mid = lo + (hi - lo) / 2;
        let mut keeps = vec![
            ("every subject".to_string(), Keep::range(lo..hi)),
            ("first half".to_string(), Keep::range(lo..mid)),
            ("second half".to_string(), Keep::range(mid..hi)),
            ("a slice".to_string(), Keep::range(lo + 7..lo + 1_500)),
            ("one subject".to_string(), Keep::range(mid..mid + 1)),
            ("past the first".to_string(), Keep::range(lo - 3..lo + 3)),
            ("past the last".to_string(), Keep::range(hi - 3..hi + 3)),
            ("every code".to_string(), Keep::range(0..TermCode::MAX)),
            ("below the subjects".to_string(), Keep::range(0..lo)),
            ("above the subjects".to_string(), Keep::range(hi..hi + 100)),
            ("empty".to_string(), Keep::range(hi..hi)),
        ];
        for &b in &self.boundaries {
            // The subject run a leaf boundary cuts: alone, among its
            // neighbours, and as the end of a range and the start of one.
            let (before, after) = (self.rows[b - 1][0], self.rows[b][0]);
            keeps.extend([
                (format!("{b}: the cut run"), Keep::range(after..after + 1)),
                (
                    format!("{b}: with neighbours"),
                    Keep::range(before - 1..after + 2),
                ),
                (format!("{b}: up to it"), Keep::range(lo..after)),
                (format!("{b}: from it"), Keep::range(after..hi)),
            ]);
        }
        keeps
    }

    /// Set keeps with how each reads the file, and whether the rows it
    /// admits form one contiguous run.
    fn set_keeps(&self) -> Vec<(&'static str, Keep, SetRead, bool)> {
        use SetRead::{AsRange, ByCode, Streamed};
        let Range { start: lo, end: hi } = self.subjects.clone();
        let mid = lo + (hi - lo) / 2;
        let cut = self.rows[self.boundaries[0]][0];
        vec![
            ("one", Keep::set([mid]), ByCode, true),
            // Codes outside the subject block name no row.
            (
                "few",
                Keep::set([0, lo + 3, mid, mid + 9, hi - 1, hi + 5]),
                ByCode,
                false,
            ),
            ("the cut run", Keep::set([cut]), ByCode, true),
            // Consecutive subjects' runs are one run, located as the range
            // they fill.
            (
                "adjacent",
                Keep::set([mid, mid + 1, mid + 2]),
                AsRange,
                true,
            ),
            (
                "the cut run among its neighbours",
                Keep::set([cut - 1, cut, cut + 1]),
                AsRange,
                true,
            ),
            // Several ranges, each located by the searches of its two ends:
            // two runs of every view.
            (
                "two ranges",
                Keep::ranges([mid - 300..mid - 260, mid..mid + 100]),
                ByCode,
                false,
            ),
            // 1,200 codes: more than one per sixteen rows of any view.
            ("many", Keep::set((lo..hi).step_by(2)), Streamed, false),
            // As many, but consecutive.
            (
                "adjacent many",
                Keep::set(mid - 500..mid + 500),
                AsRange,
                true,
            ),
        ]
    }

    /// The run of file rows holding exactly the subjects `lo..hi`.
    fn run(&self, lo: TermCode, hi: TermCode) -> Range<u64> {
        let start = self.rows.partition_point(|row| row[0] < lo);
        let end = self.rows.partition_point(|row| row[0] < hi);
        start as u64..end.max(start) as u64
    }
}

/// The located run is exactly the rows whose subject code is in range:
/// at the block's ends, around absent codes, around the run a leaf
/// boundary cuts, and for an inverted range.
#[tokio::test]
async fn test_locate_subject_code_range_is_exact() {
    let fx = RunStore::open().await;
    let Range { start: lo, end: hi } = fx.subjects.clone();
    let mut edges = vec![
        0,
        1,
        lo - 1,
        lo,
        lo + 1,
        (lo + hi) / 2,
        hi - 1,
        hi,
        hi + 1,
        TermCode::MAX - 1,
        TermCode::MAX,
    ];
    for &b in &fx.boundaries {
        for code in [fx.rows[b - 1][0], fx.rows[b][0]] {
            edges.extend([code - 1, code, code + 1]);
        }
    }
    edges.sort_unstable();
    edges.dedup();
    for &a in &edges {
        for &b in &edges {
            assert_eq!(
                fx.store.debug_subject_code_range(a..b).await.unwrap(),
                Some(fx.run(a, b)),
                "subject codes {a}..{b}"
            );
        }
    }
}

/// A range keep on the sorted subject column is a located run: every
/// selection shape agrees with brute force in file order, nothing is
/// streamed, and a run stays a range wherever the selection was one.
#[tokio::test]
async fn test_s_range_keeps_are_located() {
    let fx = RunStore::open().await;
    let views = fx.views().await;
    let streams = fx.store.debug_column_streams();
    for View { tag, view, sel } in &views {
        let base = row_list(view).await;
        let mut partial = 0;
        for (name, keep) in fx.range_keeps() {
            let rec = Recorder::start();
            let narrowed = view.keep(QuadColumn::S, &keep).await.unwrap();
            let want = brute_keep(&base, QuadColumn::S, &keep);
            partial += usize::from(!want.is_empty() && want.len() < base.len());
            assert_eq!(row_list(&narrowed).await, want, "{tag}: {name}");
            assert_eq!(
                narrowed.size().await.unwrap(),
                want.len(),
                "{tag}: {name}: size"
            );
            if rec.count(&Event::KeepSettled { none: false }) == 1 {
                // The column's bounds hold only the keep's codes: the view
                // as it was.
                assert_eq!(
                    narrowed.debug_selection_range(),
                    view.debug_selection_range(),
                    "{tag}: {name}: the view unchanged"
                );
            } else if !want.is_empty() {
                assert_eq!(
                    narrowed.debug_selection_range().is_some(),
                    *sel != Sel::Ids,
                    "{tag}: {name}: a range selection stays a range"
                );
            }
        }
        assert!(partial >= 6, "{tag}: the keeps must tell rows apart");
        // A keep chains on a keep: the located run of a located run.
        let Range { start: lo, end: hi } = fx.subjects.clone();
        let first_half = Keep::range(lo..(lo + hi) / 2);
        let slice = Keep::range(lo + 7..lo + 1_500);
        let once = view.keep(QuadColumn::S, &first_half).await.unwrap();
        let twice = once.keep(QuadColumn::S, &slice).await.unwrap();
        let want = brute_keep(
            &brute_keep(&base, QuadColumn::S, &first_half),
            QuadColumn::S,
            &slice,
        );
        assert!(!want.is_empty(), "{tag}: chained");
        assert_eq!(row_list(&twice).await, want, "{tag}: chained");
    }
    assert_eq!(
        fx.store.debug_column_streams(),
        streams,
        "no range keep streamed a column"
    );

    // On the whole store the located run is the selection itself (every
    // subject but the first, which the column's bounds leave open).
    let Range { start: lo, end: hi } = fx.subjects.clone();
    let whole = fx
        .store
        .keep(QuadColumn::S, &Keep::range(lo + 1..hi))
        .await
        .unwrap();
    assert_eq!(whole.debug_selection_range(), Some(fx.run(lo + 1, hi)));
    let half = fx
        .store
        .keep(QuadColumn::S, &Keep::range(lo..(lo + hi) / 2))
        .await
        .unwrap();
    assert_eq!(
        half.debug_selection_range(),
        Some(fx.run(lo, (lo + hi) / 2))
    );
}

/// A set keep on the sorted subject column is looked up code by code, by the
/// column's own search of its chunks, while the set is small relative to its
/// selection, and streamed past that; a set of consecutive codes is located
/// as the range they fill, however many, and several ranges each by the
/// searches of its two ends: all agree with brute force in file order, and
/// the admitted rows stay one range whenever they form one run. A set of
/// codes outside the subject block is settled by the column's bounds: neither
/// looked up nor streamed.
#[tokio::test]
async fn test_s_set_keeps_are_located_up_to_a_bound() {
    let fx = RunStore::open().await;
    let views = fx.views().await;
    let hi = fx.subjects.end;
    for View { tag, view, sel } in &views {
        let base = row_list(view).await;
        let before = fx.store.debug_column_streams().unwrap();
        let rec = Recorder::start();
        let absent = view.keep(QuadColumn::S, &Keep::set([0, 1, hi + 1])).await;
        assert!(row_list(&absent.unwrap()).await.is_empty(), "{tag}: absent");
        assert_eq!(
            (
                rec.count(&Event::WholeColumnSearched),
                fx.store.debug_column_streams().unwrap() - before,
            ),
            (0, 0),
            "{tag}: absent: settled"
        );
        for (name, keep, read, contiguous) in fx.set_keeps() {
            let located = read != SetRead::Streamed;
            let before = fx.store.debug_column_streams().unwrap();
            let rec = Recorder::start();
            let narrowed = view.keep(QuadColumn::S, &keep).await.unwrap();
            // The keep waits for the view's first read, which runs it.
            narrowed.size().await.unwrap();
            assert_eq!(
                fx.store.debug_column_streams().unwrap() - before,
                usize::from(!located),
                "{tag}: {name}: streamed only past the bound"
            );
            assert_eq!(
                rec.count(&Event::WholeColumnSearched),
                usize::from(read == SetRead::ByCode),
                "{tag}: {name}: looked up by the column's own search"
            );
            let want = brute_keep(&base, QuadColumn::S, &keep);
            assert_eq!(row_list(&narrowed).await, want, "{tag}: {name}");
            assert_eq!(
                narrowed.size().await.unwrap(),
                want.len(),
                "{tag}: {name}: size"
            );
            if !want.is_empty() {
                // Looked up, a run stays a range over a pending filter
                // too; streamed, the filter is resolved to ids first.
                let range_kept = match (located, sel) {
                    (_, Sel::Ids) => false,
                    (true, _) => contiguous,
                    (false, sel) => contiguous && *sel == Sel::Range,
                };
                assert_eq!(
                    narrowed.debug_selection_range().is_some(),
                    range_kept,
                    "{tag}: {name}: selection kind"
                );
            }
        }
    }
    // The run of consecutive subjects is exactly their rows.
    let Range { start: lo, end: hi } = fx.subjects.clone();
    let mid = lo + (hi - lo) / 2;
    let adjacent = fx
        .store
        .keep(QuadColumn::S, &Keep::set([mid, mid + 1, mid + 2]))
        .await
        .unwrap();
    assert_eq!(adjacent.debug_selection_range(), Some(fx.run(mid, mid + 3)));
}

/// A set of more than one code per sixteen rows of its selection is
/// cheaper to stream than to look up: of 160 rows, ten codes apart are
/// looked up and eleven streamed. Eleven consecutive codes are located as
/// the range they fill, streaming nothing.
#[tokio::test]
async fn test_s_set_keep_dense_in_its_selection_streams() {
    let (_dir, path) = write_store_file(fixture_quads(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let rows = row_list(&store).await;
    let window = store.window(100, 160).await.unwrap();
    // Subjects are unique, so each code names one of the window's rows:
    // every other row's, no two codes consecutive.
    let apart: Vec<[TermCode; 4]> = rows[100..122].iter().step_by(2).copied().collect();
    let own: Vec<TermCode> = apart.iter().map(|row| row[0]).collect();
    let streams = store.debug_column_streams().unwrap();

    let ten = window
        .keep(QuadColumn::S, &Keep::set(own[..10].iter().copied()))
        .await
        .unwrap();
    ten.size().await.unwrap();
    assert_eq!(store.debug_column_streams().unwrap(), streams);
    assert_eq!(row_list(&ten).await, apart[..10]);

    let eleven = window
        .keep(QuadColumn::S, &Keep::set(own.iter().copied()))
        .await
        .unwrap();
    // The keep waits for the view's first read, which runs it.
    eleven.size().await.unwrap();
    assert_eq!(store.debug_column_streams().unwrap(), streams + 1);
    assert_eq!(row_list(&eleven).await, apart);

    let consecutive = rows[100..111].iter().map(|row| row[0]);
    let adjacent = window
        .keep(QuadColumn::S, &Keep::set(consecutive))
        .await
        .unwrap();
    adjacent.size().await.unwrap();
    assert_eq!(store.debug_column_streams().unwrap(), streams + 1);
    assert_eq!(row_list(&adjacent).await, rows[100..111]);
}

/// Located keeps bind no expression and read no column: however many
/// distinct subject ranges and sets are kept, over the whole store or a
/// pending filter, the file handle binds nothing new and streams nothing.
/// Another column's keep still streams.
#[tokio::test]
async fn test_s_keeps_bind_no_expressions_and_stream_nothing() {
    let quads = fixture_quads();
    let (_dir, path) = write_store_file(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let (lo, hi) = store
        .dict_reader()
        .unwrap()
        .prefix_range("<http://example.org/s")
        .await
        .unwrap();
    assert!(hi - lo >= quads.len() as TermCode);
    let p1 = iri("p1");
    let pending = matched_view(&store, None, Some(&p1), None, None).await;
    // Warm the shapes a count and a row read bind on the pending view.
    let warm = pending.size().await.unwrap();
    view_strings(&pending).await;
    let bound = store.debug_bound_exprs().unwrap();
    let streams = store.debug_column_streams().unwrap();

    // Every subject but the first (`s0000`, a `p0` row): a keep the
    // column's bounds leave to the located run.
    let but_first = Keep::range(lo + 1..hi);
    let whole = store.keep(QuadColumn::S, &but_first).await.unwrap();
    assert_eq!(whole.debug_selection_range(), Some(1..quads.len() as u64));
    assert_eq!(whole.size().await.unwrap(), quads.len() - 1);
    let kept = pending.keep(QuadColumn::S, &but_first).await.unwrap();
    assert_eq!(kept.size().await.unwrap(), warm);

    for i in 0..32u64 {
        let from = lo + 11 * i;
        let ranged = pending
            .keep(QuadColumn::S, &Keep::range(from..from + 100 + i))
            .await
            .unwrap();
        let set = Keep::set([from, from + 3, from + 9 + i]);
        let picked = store.keep(QuadColumn::S, &set).await.unwrap();
        assert_eq!(picked.size().await.unwrap(), 3, "keep {i}");
        assert!(ranged.size().await.unwrap() > 0, "keep {i}");
    }
    assert_eq!(store.debug_bound_exprs().unwrap(), bound);
    assert_eq!(store.debug_column_streams().unwrap(), streams);

    let (o_lo, _) = store
        .dict_reader()
        .unwrap()
        .prefix_range("\"")
        .await
        .unwrap();
    let objects = pending
        .keep(QuadColumn::O, &Keep::set([o_lo]))
        .await
        .unwrap();
    // The keep waits for the view's first read, which runs it.
    objects.size().await.unwrap();
    assert_eq!(store.debug_column_streams().unwrap(), streams + 1);
}

/// A keep on another column reads the column in one pass and binds no
/// expression of its own: past a first round, however many distinct object
/// and predicate ranges and sets are kept, over the whole store or a pending
/// filter, the file handle binds nothing new, each keep the column's bounds
/// leave open reads the column once, and every result agrees with brute
/// force.
#[tokio::test]
async fn test_other_column_keeps_bind_nothing_per_keep() {
    let quads = fixture_quads();
    let (_dir, path) = write_store_file(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let dict = store.dict_reader().unwrap();
    let (o_lo, o_hi) = dict.prefix_range("\"").await.unwrap();
    let (p_lo, p_hi) = dict.prefix_range("<http://example.org/p").await.unwrap();
    // The fixture's seven objects and five predicates.
    assert_eq!((o_hi - o_lo, p_hi - p_lo), (7, 5));
    let p1 = iri("p1");
    let pending = matched_view(&store, None, Some(&p1), None, None).await;
    let whole_rows = row_list(&store).await;
    let pending_rows = row_list(&pending).await;

    // Round `i`'s keeps: a range and a set on each column, over each view.
    let columns = [(QuadColumn::O, o_lo, o_hi), (QuadColumn::P, p_lo, p_hi)];
    let views = [(&store, &whole_rows[..]), (&pending, &pending_rows[..])];
    async fn round(
        i: u64,
        columns: &[(QuadColumn, TermCode, TermCode)],
        views: &[(&VortexRdfStore, &[[TermCode; 4]])],
    ) -> usize {
        let mut kept = 0usize;
        for &(column, lo, hi) in columns {
            let span = hi - lo;
            let from = lo + (i * 7) % span;
            let range = Keep::range(from..(from + 3 + i).min(hi));
            let set = Keep::set([from, lo + (i * 13) % span, hi - 1]);
            for &(view, rows) in views {
                for keep in [&range, &set] {
                    let narrowed = view.keep(column, keep).await.unwrap();
                    let want = brute_keep(rows, column, keep);
                    assert_eq!(
                        row_list(&narrowed).await,
                        want,
                        "round {i}: {column:?} {keep:?}"
                    );
                    kept += 1;
                }
            }
        }
        kept
    }
    // The first round binds each column's projection and the reads' shapes.
    round(0, &columns, &views).await;
    let bound = store.debug_bound_exprs().unwrap();
    let streams = store.debug_column_streams().unwrap();
    let rec = Recorder::start();
    let mut kept = 0;
    for i in 1..16 {
        kept += round(i, &columns, &views).await;
    }
    // A range reaching every code of its column is settled unread.
    let settled = rec.count_where(|e| matches!(e, Event::KeepSettled { .. }));
    assert_eq!(
        store.debug_bound_exprs().unwrap(),
        bound,
        "a keep bound an expression of its own"
    );
    assert_eq!(
        store.debug_column_streams().unwrap(),
        streams + kept - settled,
        "each keep the column's bounds leave open reads its column once"
    );
}

/// A file that is not stamped sorted declines the located kernel whatever
/// the range, and its keeps answer through the stream instead — still
/// agreeing with brute force, and keeping a contiguous result a range.
#[tokio::test]
async fn test_s_keeps_on_an_unsorted_file_stream() {
    let (_dir, path) = write_unsorted_store_file(&fixture_quads(), 7).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let (lo, hi) = store
        .dict_reader()
        .unwrap()
        .prefix_range("<http://example.org/s")
        .await
        .unwrap();
    let mid = lo + (hi - lo) / 2;
    for range in [lo..hi, lo..mid, 0..TermCode::MAX, mid..mid + 1] {
        assert_eq!(
            store.debug_subject_code_range(range).await.unwrap(),
            None,
            "an unsorted file declines"
        );
    }
    let p1 = iri("p1");
    let views = [
        ("whole", store.clone()),
        (
            "pending",
            matched_view(&store, None, Some(&p1), None, None).await,
        ),
    ];
    let keeps = [
        ("range", Keep::range(lo..mid)),
        // Past the seven rows the rotation moved to the end.
        ("run", Keep::range(lo + 10..mid)),
        // Subject i is quad i: these three are on the `p1` rows (i % 5 == 1).
        ("set", Keep::set([lo + 1, lo + 1501, lo + 2996])),
        ("many", Keep::set((lo..hi).step_by(8))),
    ];
    for (tag, view) in &views {
        let base = row_list(view).await;
        for (name, keep) in &keeps {
            let before = store.debug_column_streams().unwrap();
            let narrowed = view.keep(QuadColumn::S, keep).await.unwrap();
            // The keep waits for the view's first read, which runs it.
            narrowed.size().await.unwrap();
            assert_eq!(
                store.debug_column_streams().unwrap(),
                before + 1,
                "{tag}: {name}: streamed"
            );
            let want = brute_keep(&base, QuadColumn::S, keep);
            assert!(!want.is_empty() && want.len() < base.len(), "{tag}: {name}");
            assert_eq!(row_list(&narrowed).await, want, "{tag}: {name}");
            assert_eq!(narrowed.size().await.unwrap(), want.len());
        }
    }
    // A range of consecutive file rows is one range once streamed.
    let run = views[0]
        .1
        .keep(QuadColumn::S, &Keep::range(lo + 10..mid))
        .await
        .unwrap();
    run.size().await.unwrap();
    assert!(run.debug_selection_range().is_some());
}

/// The same unsorted file read into memory: its subject column carries no
/// sorted stamp, so a subject keep searches no run of it, over every row or
/// a window of them, and compares the column instead, agreeing with brute
/// force.
#[tokio::test]
async fn test_s_keeps_on_an_unsorted_file_in_memory_compare() {
    let (_dir, path) = write_unsorted_store_file(&fixture_quads(), 7).await;
    let store = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let (lo, hi) = store
        .dict_reader()
        .unwrap()
        .prefix_range("<http://example.org/s")
        .await
        .unwrap();
    let mid = lo + (hi - lo) / 2;
    let views = [
        ("whole", store.clone()),
        ("window", store.window(5, 2_000).await.unwrap()),
    ];
    let keeps = [
        ("range", Keep::range(lo..mid)),
        ("set", Keep::set([lo + 1, lo + 1501, lo + 2996])),
    ];
    for (tag, view) in &views {
        let base = row_list(view).await;
        for (name, keep) in &keeps {
            let narrowed = view.keep(QuadColumn::S, keep).await.unwrap();
            let want = brute_keep(&base, QuadColumn::S, keep);
            assert!(!want.is_empty() && want.len() < base.len(), "{tag}: {name}");
            assert_eq!(row_list(&narrowed).await, want, "{tag}: {name}");
        }
    }
}

/// The default writer's file past one scan split's worth of rows: subject
/// keeps — ranges, small and mid-size sets looked up, a wide set streamed
/// — over the whole file, a pending filter, a row window and an id list
/// agree with brute force.
async fn s_keeps_match_brute_force(store: &VortexRdfStore, views: &[(&str, VortexRdfStore)]) {
    let dict = store.dict_reader().unwrap();
    let (o_lo, _) = dict.prefix_range("\"").await.unwrap();
    let (lo, hi) = dict.prefix_range("<http://example.org/s").await.unwrap();
    let mut views = views.to_vec();
    // A window of its every row, which runs its keep: an id list, no keep
    // waiting on it (a subject keep of a view with the objects' keep
    // waiting, read or not, plans the two together).
    let objects = store
        .keep(QuadColumn::O, &Keep::set([o_lo + 1, o_lo + 5]))
        .await
        .unwrap();
    let rows = objects.size().await.unwrap();
    views.push(("ids", objects.window(0, rows).await.unwrap()));
    // (name, keep, looked up rather than streamed)
    let keeps = [
        ("first half", Keep::range(lo..lo + (hi - lo) / 2), true),
        ("1%", Keep::range(lo + 70_000..lo + 71_600), true),
        ("one", Keep::set([lo + 80_000]), true),
        (
            "few",
            Keep::set([lo + 5, lo + 40_000, lo + 80_001, lo + 159_999]),
            true,
        ),
        ("500", Keep::set((lo..hi).step_by(320)), true),
        ("20,000", Keep::set((lo..hi).step_by(8)), false),
    ];
    for (tag, view) in &views {
        let rows = sorted_rows(view).await;
        for (name, keep, located) in &keeps {
            let before = store.debug_column_streams().unwrap();
            let narrowed = view.keep(QuadColumn::S, keep).await.unwrap();
            // The keep waits for the view's first read, which runs it.
            narrowed.size().await.unwrap();
            assert_eq!(
                store.debug_column_streams().unwrap() - before,
                usize::from(!located),
                "{tag}: {name}: streamed or looked up"
            );
            let want = brute_keep(&rows, QuadColumn::S, keep);
            if *tag == "whole" {
                // Every subject has one row, so every keep admits some.
                assert!(!want.is_empty(), "{name}");
            }
            assert_eq!(sorted_rows(&narrowed).await, want, "{tag}: {name}");
            assert_eq!(narrowed.size().await.unwrap(), want.len(), "{tag}: {name}");
        }
    }
}
