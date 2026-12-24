//! On file, a keep on the column that orders a run of the `(s, p, o, g)`
//! sorted base — every earlier column constant over the run, as a
//! subject-bound match leaves — is a binary search inside the run, as in
//! memory: a range always, a set of at most one code per 16 rows of the run.
//! Every keep equals brute force over the view's rows.

use super::narrowing::brute_keep;
use super::*;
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
/// reads, a listing or the pass).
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
        for (keep, searched) in [
            (Keep::range(p[2]..p[5]), true),
            (Keep::set([p[4]]), true),
            (Keep::set([p[31]]), true),
            (Keep::set(every_other(2)), true),
            (Keep::set(every_other(3)), false),
        ] {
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
/// fetched. With no index nothing short of a pass is left, so the ends are
/// read; `p` varies, and the pass keeps the rows.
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
        let read = usize::from(matches!(index, IndexConfig::NoIndex));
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
