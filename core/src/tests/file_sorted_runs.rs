//! On file, a keep on the column that orders a run of the `(s, p, o, g)`
//! sorted base — every earlier column constant over the run, as a
//! subject-bound match leaves — is a binary search inside the run, as in
//! memory: a range always, a set of at most one code per 16 rows of the run
//! or, if fewer, 64 codes plus one per 24 of its first 87,382 rows and one
//! per 128 past them, and several ranges as a set of two codes a range.
//! Every keep equals brute force over the view's rows.

use super::*;
use crate::store::query::located::locate_enabled;
use crate::store::{Keep, QuadColumn, TermCode};

/// 256 quads: subjects `s0`..`s7`, each with 32 predicates `p00`..`p31`, an
/// object `o0`..`o2` a row: a subject's run is 32 rows, one row a predicate.
fn subjects_by_predicates() -> Vec<Quad> {
    (0..256)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{}", i / 32),
                &format!("http://example.org/p{:02}", i % 32),
                &format!("o{}", i % 3),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// 256 quads: subjects `s0`..`s3`, each with predicates `p0`..`p3`, each
/// over objects `o00`..`o15`: a subject's run is 64 rows, a predicate's 16.
fn subjects_by_predicate_runs() -> Vec<Quad> {
    (0..256)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{}", i / 64),
                &format!("http://example.org/p{}", i / 16 % 4),
                &format!("o{:02}", i % 16),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// 192 quads: subjects `s0`, `s1`, each with 96 predicates `p00`..`p95`, an
/// object `o0`..`o2` a row: a subject's run is 96 rows, one row a predicate.
fn subjects_by_many_predicates() -> Vec<Quad> {
    (0..192)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{}", i / 96),
                &format!("http://example.org/p{:02}", i % 96),
                &format!("o{}", i % 3),
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// `quads` written with `indexes` and opened off the file, beside the
/// `TempDir` that holds it.
async fn file_store(quads: Vec<Quad>, indexes: Indexes) -> (tempfile::TempDir, VortexRdfStore) {
    let (dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, indexes).await;
    (dir, VortexRdfStore::from_file(&path).await.unwrap())
}

/// The codes of `terms`, spelled as the dictionary spells them.
async fn codes(store: &VortexRdfStore, terms: impl IntoIterator<Item = String>) -> Vec<TermCode> {
    let dict = store.dict_reader().unwrap();
    let mut codes = Vec::new();
    for term in terms {
        codes.push(dict.encode(&term).await.unwrap().unwrap());
    }
    codes
}

/// The codes of predicates `p00`..`p31`.
async fn predicate_codes(store: &VortexRdfStore) -> Vec<TermCode> {
    let terms = (0..32).map(|i| format!("<http://example.org/p{i:02}>"));
    codes(store, terms).await
}

/// 256 quads: subjects `s0`, `s1`, each with predicates `p0`, `p1`, each
/// over objects `o0`, `o1`, each in the default graph and the named graphs
/// `g01`..`g31`: an `(s, p, o)` run is 32 rows, one row a graph, the default
/// graph's first.
fn subjects_by_graphs() -> Vec<Quad> {
    (0..256)
        .map(|i| {
            let graph = match i % 32 {
                0 => GraphName::DefaultGraph,
                g => iri_graph(&format!("g{g:02}")),
            };
            make_quad(
                &format!("http://example.org/s{}", i / 128),
                &format!("http://example.org/p{}", i / 64 % 2),
                &format!("o{}", i / 32 % 2),
                graph,
            )
        })
        .collect()
}

/// The codes of the default graph (the spelling `""`, the smallest) and of
/// the named graphs `g01`..`g31`, in the order the column sorts them.
async fn graph_codes(store: &VortexRdfStore) -> Vec<TermCode> {
    let named = (1..32).map(|g| format!("<http://example.org/g{g:02}>"));
    codes(store, std::iter::once(String::new()).chain(named)).await
}

/// 128 quads: subjects `s0`..`s3`, each with 32 of the predicates
/// `p00`..`p63`, the even ones for an even subject and the odd ones for an
/// odd: a subject's run lacks every predicate of the other parity, though
/// the column's bounds hold them all.
fn subjects_by_alternate_predicates() -> Vec<Quad> {
    (0..128)
        .map(|i| {
            let (s, j) = (i / 32, i % 32);
            make_quad(
                &format!("http://example.org/s{s}"),
                &format!("http://example.org/p{:02}", 2 * j + s % 2),
                "o0",
                GraphName::DefaultGraph,
            )
        })
        .collect()
}

/// `view` kept on `column` by `keep` and counted, as `searched` says the
/// keep is answered: by a binary search inside a sorted run, or not; the
/// kept rows equal brute force over `rows`, the view's.
async fn assert_kept(
    view: &VortexRdfStore,
    rows: &[[TermCode; 4]],
    column: QuadColumn,
    keep: &Keep,
    searched: bool,
    tag: &str,
) {
    let rec = Recorder::start();
    let narrowed = view.keep(column, keep).await.unwrap();
    narrowed.size().await.unwrap();
    assert_eq!(
        rec.count(&Event::SortedRunKeep),
        usize::from(searched),
        "{tag}: keep {keep:?}"
    );
    drop(rec);
    assert_eq!(
        sorted_rows(&narrowed).await,
        brute_keep(rows, column, keep),
        "{tag}: keep {keep:?}"
    );
}

/// Inside a subject run of 32 rows on file, a range keep on `p` and sets of
/// up to two codes (one per 16 rows of the run) are searched inside the
/// run; a set of three takes the next way the file keeps a view (point
/// reads, a listing or the pass), unless its codes are consecutive: it is
/// searched as the range they fill. Two ranges, priced as four codes, take
/// the next way too.
#[tokio::test]
async fn sorted_run_keeps_engage_on_file() {
    for index in IndexConfig::ALL {
        let tag = index.name();
        let (_dir, store) = file_store(subjects_by_predicates(), index.types()).await;
        let run = matched_view(&store, Some(&iri_subject("s3")), None, None, None).await;
        assert_eq!(run.debug_selection_range(), Some(96..128), "{tag}");
        let rows = sorted_rows(&run).await;
        let p = predicate_codes(&store).await;
        let every_other = |n| p.iter().copied().step_by(2).take(n);
        assert!(p.windows(2).all(|pair| pair[1] == pair[0] + 1), "{tag}");
        for (keep, searched) in [
            (Keep::range(p[2]..p[5]), true),
            (Keep::set([p[4]]), true),
            (Keep::set([p[31]]), true),
            (Keep::set(every_other(2)), true),
            (Keep::set(every_other(3)), false),
            (Keep::set(p[4..12].iter().copied()), true),
            (Keep::ranges([p[2]..p[5], p[8]..p[12]]), false),
        ] {
            assert_kept(&run, &rows, QuadColumn::P, &keep, searched, tag).await;
        }
    }
}

/// Inside a subject run of 96 rows on file, several ranges on `p` are
/// searched at their two ends each while their searches, two a range, are
/// within the run's one code per 16 rows: three ranges are searched, and
/// four take the next way the file keeps a view.
#[tokio::test]
async fn several_ranges_are_searched_in_a_file_run_two_codes_a_range() {
    for index in IndexConfig::ALL {
        let tag = index.name();
        let (_dir, store) = file_store(subjects_by_many_predicates(), index.types()).await;
        let run = matched_view(&store, Some(&iri_subject("s1")), None, None, None).await;
        assert_eq!(run.debug_selection_range(), Some(96..192), "{tag}");
        let rows = sorted_rows(&run).await;
        let terms = (0..96).map(|i| format!("<http://example.org/p{i:02}>"));
        let p = codes(&store, terms).await;
        assert!(p.windows(2).all(|pair| pair[1] == pair[0] + 1), "{tag}");
        // Ranges of four codes, six codes between any two.
        let ranges = |n: usize| Keep::ranges((0..n).map(|i| p[10 * i + 1]..p[10 * i + 5]));
        for (keep, searched) in [(ranges(2), true), (ranges(3), true), (ranges(4), false)] {
            assert!(matches!(keep, Keep::Ranges(_)), "{tag}: {keep:?}");
            assert_kept(&run, &rows, QuadColumn::P, &keep, searched, tag).await;
        }
    }
}

/// Inside a run of one subject's one predicate, a keep on `o` is searched;
/// over the subject's whole run, where `p` varies, it is not.
#[tokio::test]
async fn a_file_run_of_one_predicate_searches_its_objects() {
    for index in IndexConfig::ALL {
        let tag = index.name();
        let (_dir, store) = file_store(subjects_by_predicate_runs(), index.types()).await;
        let o = codes(&store, (0..16).map(|i| format!("\"o{i:02}\""))).await;
        let (s1, p2) = (iri_subject("s1"), iri("p2"));
        let pair = matched_view(&store, Some(&s1), Some(&p2), None, None).await;
        assert_eq!(pair.debug_selection_range(), Some(96..112), "{tag}");
        let rows = sorted_rows(&pair).await;
        for keep in [Keep::range(o[3]..o[7]), Keep::set([o[5]])] {
            assert_kept(&pair, &rows, QuadColumn::O, &keep, true, tag).await;
        }
        let subject = matched_view(&store, Some(&s1), None, None, None).await;
        assert_eq!(subject.debug_selection_range(), Some(64..128), "{tag}");
        let rows = sorted_rows(&subject).await;
        let keep = Keep::set([o[5]]);
        assert_kept(&subject, &rows, QuadColumn::O, &keep, false, tag).await;
    }
}

/// A keep on `o` over a subject's run whose match bound no predicate is
/// listed from the object's own index before the run's ends are read to
/// tell whether `p` varies over it: no leaf of the predicate column is
/// fetched. With no index, or with locating off, nothing short of a pass is
/// left, so the ends are read; `p` varies, and the pass keeps the rows.
#[tokio::test]
async fn a_run_past_its_matched_prefix_is_listed_unread() {
    for index in IndexConfig::ALL {
        let tag = index.name();
        let (_dir, store) = file_store(subjects_by_predicate_runs(), index.types()).await;
        let o = codes(&store, (0..16).map(|i| format!("\"o{i:02}\""))).await;
        let keep = Keep::set([o[5]]);
        let subject = matched_view(&store, Some(&iri_subject("s1")), None, None, None).await;
        let rec = Recorder::start();
        let narrowed = subject.keep(QuadColumn::O, &keep).await.unwrap();
        narrowed.size().await.unwrap();
        assert_eq!(rec.count(&Event::SortedRunKeep), 0, "{tag}");
        drop(rec);
        let file = store.debug_native_file().unwrap();
        let fetched = file.column_chunks("p").unwrap().fetched_chunks();
        let read = usize::from(matches!(index, IndexConfig::NoIndex) || !locate_enabled());
        assert_eq!(fetched, read, "{tag}: predicate leaves");
        let rows = sorted_rows(&subject).await;
        let kept = brute_keep(&rows, QuadColumn::O, &keep);
        assert_eq!(sorted_rows(&narrowed).await, kept, "{tag}");
    }
}

/// A file view of several subjects kept on `p` is not searched, and its
/// whole run is told from one subject's by the footer's bounds on `s`: the
/// keep and its count fetch no leaf of the subject column (a read of the
/// rows would, so they are read off a handle of their own).
#[tokio::test]
async fn a_file_view_of_several_subjects_is_not_searched() {
    for index in IndexConfig::ALL {
        let tag = index.name();
        let (dir, store) = file_store(subjects_by_predicates(), index.types()).await;
        let path = dir.path().join("store.vortex");
        let rows = sorted_rows(&VortexRdfStore::from_file(&path).await.unwrap()).await;
        let keep = Keep::set([predicate_codes(&store).await[4]]);
        let rec = Recorder::start();
        let narrowed = store.keep(QuadColumn::P, &keep).await.unwrap();
        narrowed.size().await.unwrap();
        assert_eq!(rec.count(&Event::SortedRunKeep), 0, "{tag}");
        drop(rec);
        let file = store.debug_native_file().unwrap();
        let subjects = file.column_chunks("s").unwrap();
        assert_eq!(subjects.fetched_chunks(), 0, "{tag}: no subject leaf");
        let kept = brute_keep(&rows, QuadColumn::P, &keep);
        assert_eq!(sorted_rows(&narrowed).await, kept, "{tag}");
    }
}

/// A file of one subject is one run that `p` orders: its whole column is
/// searched by its encoding.
#[tokio::test]
async fn a_file_of_one_subject_searches_its_whole_column() {
    let quads: Vec<Quad> = subjects_by_predicates().into_iter().take(32).collect();
    for index in IndexConfig::ALL {
        let tag = index.name();
        let (_dir, store) = file_store(quads.clone(), index.types()).await;
        let rows = sorted_rows(&store).await;
        let p = predicate_codes(&store).await;
        let rec = Recorder::start();
        assert_kept(&store, &rows, QuadColumn::P, &Keep::set([p[4]]), true, tag).await;
        assert_eq!(rec.count(&Event::WholeColumnSearched), 1, "{tag}");
    }
}

/// A run whose match left a bound object to its pending filter is searched
/// for a keep on `p`, and the filter still applies to the rows found.
#[tokio::test]
async fn a_pending_filter_stays_on_a_searched_run() {
    for index in IndexConfig::ALL {
        let tag = index.name();
        let (_dir, store) = file_store(subjects_by_predicates(), index.types()).await;
        let o1 = Term::Literal(Literal::new_simple_literal("o1"));
        let s3 = iri_subject("s3");
        let view = matched_view(&store, Some(&s3), None, Some(&o1), None).await;
        assert_eq!(view.debug_selection_range(), Some(96..128), "{tag}");
        let rows = sorted_rows(&view).await;
        assert!(rows.len() < 32, "{tag}: the filter leaves rows out");
        let p = predicate_codes(&store).await;
        let keep = Keep::range(p[2]..p[8]);
        assert_kept(&view, &rows, QuadColumn::P, &keep, true, tag).await;
    }
}

/// Inside a run of one subject's one predicate's one object, a keep on `g`,
/// the last column of the sort, is searched, the default graph's code among
/// those it finds; a set of three codes in 32 rows takes the next way,
/// unless they are consecutive: it is searched as the range they fill.
#[tokio::test]
async fn a_file_run_of_one_object_searches_its_graphs() {
    for index in IndexConfig::ALL {
        let tag = index.name();
        let (_dir, store) = file_store(subjects_by_graphs(), index.types()).await;
        let g = graph_codes(&store).await;
        let (s1, p1) = (iri_subject("s1"), iri("p1"));
        let o1 = Term::Literal(Literal::new_simple_literal("o1"));
        let run = matched_view(&store, Some(&s1), Some(&p1), Some(&o1), None).await;
        assert_eq!(run.debug_selection_range(), Some(224..256), "{tag}");
        let rows = sorted_rows(&run).await;
        let default_graph = brute_keep(&rows, QuadColumn::G, &Keep::set([g[0]]));
        assert_eq!(default_graph.len(), 1, "{tag}: the default graph's row");
        for (keep, searched) in [
            (Keep::range(g[3]..g[9]), true),
            (Keep::set([g[0]]), true),
            (Keep::set([g[7], g[31]]), true),
            (Keep::set([g[1], g[3], g[5]]), false),
            (Keep::set([g[1], g[2], g[3]]), true),
        ] {
            assert_kept(&run, &rows, QuadColumn::G, &keep, searched, tag).await;
        }
    }
}

/// A window of a subject's run is searched for a keep on `g` where its
/// first and last rows show `p` and `o` constant over it, the match having
/// bound the subject alone; a window across two objects is not, and either
/// keeps the rows brute force does.
#[tokio::test]
async fn a_window_of_one_object_searches_its_graphs_by_its_ends() {
    for index in IndexConfig::ALL {
        let tag = index.name();
        let (_dir, store) = file_store(subjects_by_graphs(), index.types()).await;
        let g = graph_codes(&store).await;
        let subject = matched_view(&store, Some(&iri_subject("s1")), None, None, None).await;
        assert_eq!(subject.debug_selection_range(), Some(128..256), "{tag}");
        for (offset, searched) in [(80, false), (96, true)] {
            let window = subject.window(offset, 32).await.unwrap();
            let rows = sorted_rows(&window).await;
            let tag = format!("{tag}, window at {offset}");
            for keep in [Keep::range(g[3]..g[9]), Keep::set([g[5]])] {
                assert_kept(&window, &rows, QuadColumn::G, &keep, searched, &tag).await;
            }
        }
    }
}

/// Codes a run lacks, though the column's bounds hold them, are searched
/// for and found nowhere: the view is empty, with no error. Codes past the
/// column's bounds are settled by them before any search: empty too.
#[tokio::test]
async fn a_keep_the_run_lacks_empties_a_searched_run() {
    for index in IndexConfig::ALL {
        let tag = index.name();
        let quads = subjects_by_alternate_predicates();
        let (_dir, store) = file_store(quads, index.types()).await;
        let p = codes(
            &store,
            (0..64).map(|i| format!("<http://example.org/p{i:02}>")),
        )
        .await;
        let s2 = matched_view(&store, Some(&iri_subject("s2")), None, None, None).await;
        assert_eq!(s2.debug_selection_range(), Some(64..96), "{tag}");
        let rows = sorted_rows(&s2).await;
        let lacked = [
            Keep::set([p[33]]),
            Keep::set([p[63]]),
            Keep::set([p[1], p[3]]),
            Keep::range(p[1]..p[2]),
        ];
        for keep in &lacked {
            assert!(brute_keep(&rows, QuadColumn::P, keep).is_empty(), "{tag}");
            assert_kept(&s2, &rows, QuadColumn::P, keep, true, tag).await;
        }
        let above = codes(&store, ["<http://example.org/s0>".to_string()]).await;
        let below = codes(&store, ["\"o0\"".to_string()]).await;
        for keep in [Keep::set(above), Keep::range(below[0]..p[0])] {
            assert!(brute_keep(&rows, QuadColumn::P, &keep).is_empty(), "{tag}");
            let rec = Recorder::start();
            s2.keep(QuadColumn::P, &keep).await.unwrap();
            let settled = rec.picked(|e| match e {
                Event::KeepSettled { none } => Some(*none),
                _ => None,
            });
            assert_eq!(settled, [true], "{tag}: keep {keep:?} settled empty");
            drop(rec);
            assert_kept(&s2, &rows, QuadColumn::P, &keep, false, tag).await;
        }
    }
}

/// A file whose predicate column has no chunk probes is not searched: a
/// keep on `p` takes the next way the file keeps a view. With probes on
/// every chunk but the last, a run inside the last chunk is not searched
/// either, its search declining where it reaches that chunk, and a run
/// before it is; every keep equals brute force.
#[tokio::test]
async fn a_column_without_chunk_probes_is_not_searched() {
    let quads = subjects_by_predicates();
    let cases = [
        ("no probes", Unprobed::Column("p"), "s3", false),
        ("last chunk unprobed", Unprobed::LastChunk("p"), "s7", false),
        ("last chunk unprobed", Unprobed::LastChunk("p"), "s3", true),
    ];
    for (shape, unprobed, subject, searched) in cases {
        let (_dir, path) = write_chunked_store(&quads, 32, None, false, Some(unprobed)).await;
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        let probed = store.debug_quad_column_chunks("p").is_some();
        assert_eq!(
            probed,
            matches!(unprobed, Unprobed::LastChunk(_)),
            "{shape}"
        );
        let run = matched_view(&store, Some(&iri_subject(subject)), None, None, None).await;
        let rows = sorted_rows(&run).await;
        assert_eq!(rows.len(), 32, "{shape}, {subject}");
        let p = predicate_codes(&store).await;
        let tag = format!("{shape}, {subject}");
        for keep in [
            Keep::range(p[2]..p[5]),
            Keep::set([p[4]]),
            Keep::set([p[3], p[30]]),
        ] {
            assert_kept(&run, &rows, QuadColumn::P, &keep, searched, &tag).await;
        }
    }
}
