//! A keep on a column a view's pattern binds, settled by the code the
//! match resolved for it when the keep is called: the view kept whole where
//! the keep holds the code, emptied where it does not, no row, id or run
//! read. A by-reference view's run names its pattern, as by copy's served
//! view pins its key.

use super::*;
use crate::observe::{Event, Recorder};
use crate::store::indexes::IndexType;
use crate::{Keep, QuadColumn};

/// 2,000 subjects of one `big` row each over 500 objects (four rows an
/// object), and `hub`'s 100 `hp` rows: `? big ?` is a run of 2,000 rows,
/// past the width at which a match names its pattern.
fn bound_quads() -> Vec<Quad> {
    let big = (0..2_000).map(|i| {
        Quad::new(
            iri_subject(&format!("s{i:04}")),
            iri("big"),
            Term::NamedNode(iri(&format!("o{:03}", i % 500))),
            GraphName::DefaultGraph,
        )
    });
    let hub = (0..100).map(|j| {
        Quad::new(
            iri_subject("hub"),
            iri("hp"),
            Term::NamedNode(iri(&format!("h{j:03}"))),
            GraphName::DefaultGraph,
        )
    });
    big.chain(hub).collect()
}

/// The three residencies of [`bound_quads`] by reference.
async fn bound_stores() -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 3]) {
    let indexes = vec![IndexType::SecondaryByReference];
    residencies(&bound_quads(), LayoutStrategy::Dictionary, indexes).await
}

/// The code of [`iri`] `name` in `store`'s dictionary.
async fn code(store: &VortexRdfStore, name: &str) -> TermCode {
    let dict = store.dict_reader().unwrap();
    let spelling = format!("<http://example.org/{name}>");
    dict.encode(&spelling)
        .await
        .unwrap()
        .expect("a term's code")
}

/// `store`'s `? big ?` view.
async fn big_view(store: &VortexRdfStore) -> VortexRdfStore {
    matched_view(store, None, Some(&iri("big")), None, None).await
}

/// How many `PendingKeepsLocated` events `rec` saw.
fn located(rec: &Recorder) -> usize {
    rec.count_where(|e| matches!(e, Event::PendingKeepsLocated(_)))
}

/// `? big ?` kept to `{big, hp}`, the store's two predicates: the keep
/// holds the code the pattern binds, so it is settled when called, and the
/// count reads no id.
#[tokio::test]
async fn a_keep_holding_the_bound_code_keeps_the_view() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let keep = Keep::set([code(store, "big").await, code(store, "hp").await]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        let size = kept.size().await.unwrap();
        let settled = rec.count(&Event::KeepSettled { none: false });
        assert_eq!(settled, 1, "{residency}: settled");
        assert_eq!(located(&rec), 0, "{residency}: no run located");
        drop(rec);
        assert_eq!(size, 2_000, "{residency}: size");
        assert_eq!(row_list(&kept).await, row_list(&view).await, "{residency}");
    }
}

/// `? big ?` kept to `{hp}`, a predicate inside the store's bounds that no
/// row of the view holds: settled when called, the view empty.
#[tokio::test]
async fn a_keep_without_the_bound_code_empties_the_view() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let keep = Keep::set([code(store, "hp").await]);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        let size = kept.size().await.unwrap();
        let settled = rec.count(&Event::KeepSettled { none: true });
        assert_eq!(settled, 1, "{residency}: settled");
        assert_eq!(located(&rec), 0, "{residency}: no run located");
        assert_eq!(size, 0, "{residency}: size");
    }
}

/// A range from `big` up to `hp`, which holds the bound code and not the
/// store's other predicate, is settled as a set is.
#[tokio::test]
async fn a_range_holding_the_bound_code_keeps_the_view() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let (big, hp) = (code(store, "big").await, code(store, "hp").await);
        let keep = Keep::range(big..hp);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::P, &keep).await.unwrap();
        let size = kept.size().await.unwrap();
        let settled = rec.count(&Event::KeepSettled { none: false });
        assert_eq!(settled, 1, "{residency}: settled");
        assert_eq!(located(&rec), 0, "{residency}: no run located");
        assert_eq!(size, 2_000, "{residency}: size");
    }
}

/// `keep_many` of the bound keep and three objects: the bound keep is
/// settled before the objects' keep runs, which keeps their 12 rows.
#[tokio::test]
async fn keep_many_settles_the_bound_keep_before_another() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let mut objects = Vec::new();
        for name in ["o000", "o007", "o123"] {
            objects.push(code(store, name).await);
        }
        let keeps = [
            (
                QuadColumn::P,
                Keep::set([code(store, "big").await, code(store, "hp").await]),
            ),
            (QuadColumn::O, Keep::set(objects)),
        ];
        let want = admitted(&row_list(&view).await, &keeps);
        let rec = Recorder::start();
        let kept = view.keep_many(&keeps).await.unwrap();
        let settled = rec.count(&Event::KeepSettled { none: false });
        assert_eq!(settled, 1, "{residency}: settled");
        drop(rec);
        assert_eq!(want.len(), 12, "{residency}: wanted rows");
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// A keep on the object, which the pattern leaves unbound, takes its own
/// path: nothing settles it.
#[tokio::test]
async fn a_keep_on_an_unbound_column_takes_its_path() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let mut objects = Vec::new();
        for name in ["o000", "o007", "o123"] {
            objects.push(code(store, name).await);
        }
        let keeps = [(QuadColumn::O, Keep::set(objects))];
        let want = admitted(&row_list(&view).await, &keeps);
        let rec = Recorder::start();
        let kept = view.keep(QuadColumn::O, &keeps[0].1).await.unwrap();
        let settled = rec.count_where(|e| matches!(e, Event::KeepSettled { .. }));
        assert_eq!(settled, 0, "{residency}: not settled");
        drop(rec);
        assert_eq!(row_list(&kept).await, want, "{residency}: rows");
    }
}

/// A view whose run names its pattern reports the code the pattern binds
/// as its bounds on that column.
#[tokio::test]
async fn a_named_run_reports_its_bound_code() {
    let (_dir, stores) = bound_stores().await;
    for (residency, store) in &stores {
        let view = big_view(store).await;
        let big = code(store, "big").await;
        let bounds = view.view_statistics().code_bounds[QuadColumn::P.index()];
        assert_eq!(bounds, Some((big, big)), "{residency}");
    }
}
