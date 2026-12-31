//! A keep admitting one code on a probe's free subject, predicate or object
//! binds that slot before the probe resolves: the probe reads as the one
//! binding the code, by the same run, to the same rows, count and order,
//! and as its keeps read it, every keep a keep. Whatever binds, a probe's
//! rows keep its view's order: a predicate with the subject and object free
//! stays a keep on a store a copy reads, whose bound predicate reads
//! `(o, s)` order, and so does every keep over a base not sorted by subject
//! that a copy reads. A probe of a view no located run may read, and the
//! reads that build a probe's view, bind nothing. With `VORTEX_RDF_LOCATE=0`
//! no probe binds a keep, and each reads the same rows by its keeps' own
//! reads.

use super::*;
use crate::observe::Recorder;
use crate::store::indexes::IndexType;
use crate::store::query::located::locate_enabled;
use crate::store::test_hooks::{ForcedGapRows, ForcedKeepsBound};
use crate::{Keep, Probe, QuadColumn, Slot, ViewStatistics};
use vortex_buffer::Buffer;

const S: u8 = 1;
const P: u8 = 2;
const O: u8 = 4;
const G: u8 = 8;

/// 1,000 subjects of one `big` row each, every second one a `small` row
/// and every tenth a `type` row, over 300 objects, and `s0500`'s 100 `hp`
/// rows: runs of every width from one row to 1,000, over three graphs.
fn one_code_quads() -> Vec<Quad> {
    let graph = |k: usize| match k % 3 {
        0 => GraphName::DefaultGraph,
        k => iri_graph(&format!("g{k}")),
    };
    let object = |name: String| Term::NamedNode(iri(&name));
    let mut quads = Vec::new();
    for i in 0..1_000 {
        let s = iri_subject(&format!("s{i:04}"));
        let big = object(format!("o{:03}", (i * 7 + 11) % 300));
        quads.push(Quad::new(s.clone(), iri("big"), big, graph(i)));
        if i % 2 == 0 {
            let small = object(format!("o{:03}", (i * 13 + 5) % 300));
            quads.push(Quad::new(s.clone(), iri("small"), small, graph(i / 2)));
        }
        if i % 10 == 0 {
            let class = object(format!("o{:03}", i % 5));
            quads.push(Quad::new(s, iri("type"), class, GraphName::DefaultGraph));
        }
    }
    for j in 0..100 {
        let hub = iri_subject("s0500");
        quads.push(Quad::new(
            hub,
            iri("hp"),
            object(format!("h{j:03}")),
            graph(j),
        ));
    }
    quads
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

/// Rows of `store` whose slots make runs of many widths: `s0500`'s first
/// `hp` row (a 103-row subject, a 100-row predicate), a `type` row (a
/// 100-row predicate), and a `big` row (a 1,000-row predicate).
async fn sample_rows(store: &VortexRdfStore) -> Vec<[TermCode; 4]> {
    let rows = row_list(store).await;
    let hub = code(store, "s0500").await;
    let [hp, class, big] = [
        code(store, "hp").await,
        code(store, "type").await,
        code(store, "big").await,
    ];
    let first = |pick: &dyn Fn(&[TermCode; 4]) -> bool| *rows.iter().find(|r| pick(r)).unwrap();
    vec![
        first(&|r| r[0] == hub && r[1] == hp),
        first(&|r| r[1] == class),
        first(&|r| r[1] == big && r[0] != hub),
    ]
}

/// A probe binding `row`'s code on each slot `bound` names (`S`, `P`, `O`,
/// `G`), every other slot free.
fn probe_of(row: [TermCode; 4], bound: u8) -> Probe {
    let slot = |i: usize| (bound & (1 << i) != 0).then_some(row[i]);
    Probe::from(CodePattern::new(slot(0), slot(1), slot(2), slot(3)))
}

/// The keeps admitting `code` alone, the `n`th of three: a set, the set
/// naming it twice as built directly, the range of it alone.
fn one_code_keep(code: TermCode, n: usize) -> Keep {
    match n % 3 {
        0 => Keep::set([code]),
        1 => Keep::Set(Buffer::from(vec![code, code])),
        _ => Keep::range(code..code + 1),
    }
}

/// `probe_of(row, bound)` with a keep of `row`'s code on each of `columns`.
fn kept_probe(row: [TermCode; 4], bound: u8, columns: &[QuadColumn], n: usize) -> Probe {
    columns.iter().fold(probe_of(row, bound), |probe, &column| {
        probe.keep(column, one_code_keep(row[column.index()], n))
    })
}

/// The slots `columns` name, as `probe_of` takes them.
fn mask(columns: &[QuadColumn]) -> u8 {
    columns
        .iter()
        .fold(0, |mask, column| mask | (1 << column.index()))
}

/// Every read of a probe, as [`reads`] takes them.
#[derive(Debug, PartialEq)]
struct Reads {
    rows: Vec<[TermCode; 4]>,
    count: usize,
    chunks: Vec<[TermCode; 4]>,
    window: Vec<[TermCode; 4]>,
    /// The window's count, as a batch counts it.
    window_count: usize,
}

/// Every read of `probe`: its rows, its count, its rows seven at a time,
/// and a window's rows and count, the count in a batch (of one, so that its
/// events keep one order).
async fn reads(store: &VortexRdfStore, probe: &Probe) -> Reads {
    let windowed = probe.clone().window(2, Some(5));
    let batch = std::slice::from_ref(&windowed);
    Reads {
        rows: probe_rows(store, probe).await,
        count: store.count_probe(probe).await.unwrap(),
        chunks: chunked_rows(store, probe, 7).await,
        window: probe_rows(store, &windowed).await,
        window_count: store.count_many(batch).await.unwrap()[0],
    }
}

/// [`reads`] of `probe` with every keep a keep, none bound.
async fn unbound_reads(store: &VortexRdfStore, probe: &Probe) -> Reads {
    let _keeps_unbound = ForcedKeepsBound::set(false);
    reads(store, probe).await
}

/// The rows of `probe`'s view and its statistics, as `run_probe` and
/// `probe_statistics` build the view.
async fn view_reads(store: &VortexRdfStore, probe: &Probe) -> (Vec<[TermCode; 4]>, ViewStatistics) {
    let view = store.run_probe(probe).await.unwrap();
    (
        row_list(&view).await,
        store.probe_statistics(probe).await.unwrap(),
    )
}

/// Asserts that `kept` reads on `store` as `binding` does, by the same
/// events where locating is on, to the same rows, and as it reads with every
/// keep a keep, and that its view's reads bind nothing; whether the keeps'
/// own reads take other events.
async fn assert_reads_as(
    store: &VortexRdfStore,
    kept: &Probe,
    binding: &Probe,
    what: &str,
) -> bool {
    // Each read once beforehand, so none reads a cache another filled.
    reads(store, kept).await;
    reads(store, binding).await;
    unbound_reads(store, kept).await;
    view_reads(store, kept).await;
    let mut rec = Recorder::start();
    let kept_reads = reads(store, kept).await;
    let kept_events = rec.take();
    let binding_reads = reads(store, binding).await;
    let binding_events = rec.take();
    let unbound = unbound_reads(store, kept).await;
    let unbound_events = rec.take();
    assert_eq!(kept_reads, binding_reads, "{what}: the reads");
    assert!(!kept_reads.rows.is_empty(), "{what}: rows");
    if locate_enabled() {
        assert_eq!(kept_events, binding_events, "{what}: the events");
    }
    assert_eq!(unbound, kept_reads, "{what}: the reads, every keep a keep");
    let view = view_reads(store, kept).await;
    let view_events = rec.take();
    let unbound_view = {
        let _keeps_unbound = ForcedKeepsBound::set(false);
        view_reads(store, kept).await
    };
    assert_eq!(view, unbound_view, "{what}: the view");
    assert_eq!(view_events, rec.take(), "{what}: the view's events");
    unbound_events != kept_events
}

/// Keeps (by column) and bound slots every store binds the keeps of.
const BINDS_EVERYWHERE: &[(&[QuadColumn], u8)] = &[
    (&[QuadColumn::S], 0),
    (&[QuadColumn::S], P),
    (&[QuadColumn::S], O),
    (&[QuadColumn::S], G),
    (&[QuadColumn::S], P | G),
    (&[QuadColumn::O], 0),
    (&[QuadColumn::O], S),
    (&[QuadColumn::O], P),
    (&[QuadColumn::O], G),
    (&[QuadColumn::O], P | G),
    (&[QuadColumn::P], S),
    (&[QuadColumn::P], O),
    (&[QuadColumn::P], S | G),
    (&[QuadColumn::P], O | G),
    // The subject's keep binds first, so the predicate's binds too.
    (&[QuadColumn::P, QuadColumn::S], 0),
    (&[QuadColumn::P, QuadColumn::O], G),
];

/// Keeps and bound slots only a store no copy reads binds: a predicate with
/// the subject and object free.
const BINDS_WITHOUT_COPY: &[(&[QuadColumn], u8)] = &[(&[QuadColumn::P], 0), (&[QuadColumn::P], G)];

/// Asserts each of `shapes` on `store`: a probe with keeps of one code reads
/// as the probe binding them, by the same events, to the same rows
/// ([`assert_reads_as`]), where its keeps' own reads take other events. With
/// locating off, it takes those own reads, to the same rows.
async fn assert_binds(store: &VortexRdfStore, what: &str, shapes: &[(&[QuadColumn], u8)]) {
    let mut apart = 0;
    for (n, row) in sample_rows(store).await.into_iter().enumerate() {
        for &(columns, bound) in shapes {
            let kept = kept_probe(row, bound, columns, n);
            let binding = probe_of(row, bound | mask(columns));
            let what = format!("{what}, sample {n}, keeps {columns:?} bound {bound:04b}");
            apart += usize::from(assert_reads_as(store, &kept, &binding, &what).await);
        }
    }
    assert_eq!(
        apart > 0,
        locate_enabled(),
        "{what}: the keeps read as their binding, unbound too"
    );
}

#[tokio::test]
async fn a_one_code_keep_reads_as_the_probe_binding_its_code() {
    let quads = one_code_quads();
    for indexes in index_sets() {
        let by_copy = indexes.contains(&IndexType::SecondaryByCopy);
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let what = format!("{indexes:?} {residency}");
            assert_binds(store, &what, BINDS_EVERYWHERE).await;
            if !by_copy {
                assert_binds(store, &what, BINDS_WITHOUT_COPY).await;
            }
        }
    }
    // A base not sorted by subject that no copy reads reads every run in
    // its own order, so its keeps bind as a sorted one's do.
    for index in [None, Some(IndexType::SecondaryByReference)] {
        let (_dir, path) = write_unsorted_store(&quads, 600, index).await;
        let stores = [
            (
                "read into memory",
                VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
            ),
            ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
        ];
        for (residency, store) in &stores {
            let what = format!("unsorted {index:?} {residency}");
            assert_binds(store, &what, BINDS_EVERYWHERE).await;
            assert_binds(store, &what, BINDS_WITHOUT_COPY).await;
        }
    }
}

/// Asserts that `store`'s probes with keeps of one code, in every shape some
/// store binds, read in the order of their views, whole, seven rows at a
/// time and windowed.
async fn assert_view_order(store: &VortexRdfStore, what: &str) {
    let (mut probes, mut ordered) = (0, 0);
    for (n, row) in sample_rows(store).await.into_iter().enumerate() {
        for &(columns, bound) in BINDS_EVERYWHERE.iter().chain(BINDS_WITHOUT_COPY) {
            let kept = kept_probe(row, bound, columns, n);
            let what = format!("{what}, sample {n}, keeps {columns:?} bound {bound:04b}");
            let view = row_list(&store.run_probe(&kept).await.unwrap()).await;
            probes += 1;
            ordered += usize::from(view.len() > 1);
            assert_eq!(probe_rows(store, &kept).await, view, "{what}: rows");
            assert_eq!(chunked_rows(store, &kept, 7).await, view, "{what}: chunks");
            let windowed = kept.clone().window(2, Some(5));
            let window = view.iter().skip(2).take(5).copied().collect::<Vec<_>>();
            assert_eq!(probe_rows(store, &windowed).await, window, "{what}: window");
        }
    }
    // Over half of the probes have rows to order; one binding an object's
    // single row has none.
    assert!(
        2 * ordered > probes,
        "{what}: {ordered} of {probes} probes of several rows"
    );
}

#[tokio::test]
async fn one_code_keeps_read_in_their_views_order() {
    let quads = one_code_quads();
    for gap_rows in [None, Some(8)] {
        let _gap_rows = gap_rows.map(ForcedGapRows::set);
        for indexes in index_sets() {
            let (_dir, stores) =
                residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
            for (residency, store) in &stores {
                let what = format!("gap rows {gap_rows:?}, {indexes:?} {residency}");
                assert_view_order(store, &what).await;
            }
        }
        let unsorted = [
            None,
            Some(IndexType::SecondaryByCopy),
            Some(IndexType::SecondaryByReference),
        ];
        for index in unsorted {
            let (_dir, path) = write_unsorted_store(&quads, 600, index).await;
            let stores = [
                (
                    "read into memory",
                    VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
                ),
                ("on file", VortexRdfStore::from_file(&path).await.unwrap()),
            ];
            for (residency, store) in &stores {
                let what = format!("gap rows {gap_rows:?}, unsorted {index:?} {residency}");
                assert_view_order(store, &what).await;
            }
        }
    }
}

#[tokio::test]
async fn one_code_keeps_of_codes_no_quad_holds_match_nothing() {
    let quads = one_code_quads();
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let past = store.dict_reader().unwrap().len() as TermCode + 5;
            let row = sample_rows(store).await[0];
            for column in [QuadColumn::S, QuadColumn::P, QuadColumn::O] {
                for (n, bound) in [0, P, O, S].into_iter().enumerate() {
                    if bound == mask(&[column]) {
                        continue;
                    }
                    let probe = probe_of(row, bound).keep(column, one_code_keep(past, n));
                    let what = format!("{indexes:?} {residency}, keep {column:?} {bound:04b}");
                    let reads = reads(store, &probe).await;
                    let rows = [&reads.rows, &reads.chunks, &reads.window];
                    assert!(rows.iter().all(|rows| rows.is_empty()), "{what}");
                    assert_eq!((reads.count, reads.window_count), (0, 0), "{what}: counts");
                }
            }
        }
    }
}

#[tokio::test]
async fn a_second_keep_on_a_bound_column_still_narrows() {
    let quads = one_code_quads();
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let [hub, other] = [code(store, "s0500").await, code(store, "s0002").await];
            let [hp, h0, h1] = [
                code(store, "hp").await,
                code(store, "h000").await,
                code(store, "h001").await,
            ];
            let hub_rows = probe_rows(
                store,
                &Probe::from(CodePattern::new(Some(hub), None, None, None)),
            )
            .await;
            let two = admitted(&hub_rows, &[(QuadColumn::O, Keep::set([h0, h1]))]);
            assert_eq!(two.len(), 2, "{indexes:?} {residency}: two rows");
            let (s, p, o) = (QuadColumn::S, QuadColumn::P, QuadColumn::O);
            let cases = [
                (
                    "a wider keep after",
                    vec![(s, vec![hub]), (s, vec![hub, other])],
                    &hub_rows,
                ),
                (
                    "a wider keep before",
                    vec![(s, vec![hub, other]), (s, vec![hub])],
                    &hub_rows,
                ),
                (
                    "a disjoint keep after",
                    vec![(s, vec![hub]), (s, vec![other])],
                    &vec![],
                ),
                (
                    "a disjoint keep before",
                    vec![(s, vec![other]), (s, vec![hub])],
                    &vec![],
                ),
                (
                    "an object's keep before",
                    vec![(o, vec![h0, h1]), (s, vec![hub])],
                    &two,
                ),
                (
                    "an object's keep before two that bind",
                    vec![(o, vec![h0, h1]), (s, vec![hub]), (p, vec![hp])],
                    &two,
                ),
            ];
            for (case, keeps, expected) in cases {
                let probe = (keeps.into_iter()).fold(Probe::default(), |probe, (column, codes)| {
                    probe.keep(column, Keep::set(codes))
                });
                let what = format!("{indexes:?} {residency}: {case}");
                let reads = reads(store, &probe).await;
                assert_eq!(&reads.rows, expected, "{what}");
                assert_eq!(reads.count, expected.len(), "{what}: its count");
                assert_eq!(unbound_reads(store, &probe).await, reads, "{what}: unbound");
            }
        }
    }
}

/// A term's spelling, as [`Probe::from_slots`] takes it.
async fn spelling(store: &VortexRdfStore, code: TermCode) -> String {
    let dict = store.dict_reader().unwrap();
    dict.decode(code).await.unwrap().expect("a code's term")
}

#[tokio::test]
async fn a_one_code_keep_beside_a_term_reads_as_the_probe_binding_its_code() {
    let quads = one_code_quads();
    // The slot a term binds, and the column of a keep of one code.
    let shapes = [
        (1, QuadColumn::S),
        (1, QuadColumn::O),
        (0, QuadColumn::P),
        (0, QuadColumn::O),
        (2, QuadColumn::S),
        (2, QuadColumn::P),
    ];
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            let mut apart = 0;
            for (n, row) in sample_rows(store).await.into_iter().enumerate() {
                for (slot, column) in shapes {
                    let term = spelling(store, row[slot]).await;
                    let mut slots = [None, None, None, None];
                    slots[slot] = Some(Slot::Term(term.as_str()));
                    let keep = one_code_keep(row[column.index()], n);
                    let kept = Probe::from_slots(slots).unwrap().keep(column, keep);
                    slots[column.index()] = Some(Slot::Code(row[column.index()]));
                    let binding = Probe::from_slots(slots).unwrap();
                    let what =
                        format!("{indexes:?} {residency}, sample {n}, term {slot} {column:?}");
                    apart += usize::from(assert_reads_as(store, &kept, &binding, &what).await);
                }
            }
            assert_eq!(
                apart > 0,
                locate_enabled(),
                "{indexes:?} {residency}: unbound, as bound"
            );
        }
    }
}

/// Views of `store` a probe may read: the rows of graph `g1`, of predicate
/// `big` and of subject `s0500`.
async fn derived_views(store: &VortexRdfStore) -> Vec<(&'static str, VortexRdfStore)> {
    let g1 = iri_graph("g1");
    let (big, hub) = (iri("big"), iri_subject("s0500"));
    vec![
        (
            "g1",
            store
                .match_pattern(None, None, None, Some(&g1))
                .await
                .unwrap(),
        ),
        (
            "big",
            store
                .match_pattern(None, Some(&big), None, None)
                .await
                .unwrap(),
        ),
        (
            "s0500",
            store
                .match_pattern(Some(&hub), None, None, None)
                .await
                .unwrap(),
        ),
    ]
}

/// Asserts that probes of `view` with keeps of one code, in every shape some
/// store binds, read as they do with every keep a keep; how many take other
/// events so, as only a probe whose keeps bind can.
async fn assert_reads_unbound_alike(view: &VortexRdfStore, what: &str) -> usize {
    let rows = row_list(view).await;
    let samples = [rows[0], rows[rows.len() / 2], rows[rows.len() - 1]];
    let mut apart = 0;
    for (n, row) in samples.into_iter().enumerate() {
        for &(columns, bound) in BINDS_EVERYWHERE.iter().chain(BINDS_WITHOUT_COPY) {
            let kept = kept_probe(row, bound, columns, n);
            let what = format!("{what}, sample {n}, keeps {columns:?} bound {bound:04b}");
            reads(view, &kept).await;
            unbound_reads(view, &kept).await;
            let mut rec = Recorder::start();
            let kept_reads = reads(view, &kept).await;
            let kept_events = rec.take();
            assert_eq!(
                unbound_reads(view, &kept).await,
                kept_reads,
                "{what}: unbound"
            );
            assert!(!kept_reads.rows.is_empty(), "{what}: rows");
            apart += usize::from(rec.take() != kept_events);
        }
    }
    apart
}

#[tokio::test]
async fn one_code_keeps_on_views_read_as_their_keeps_do() {
    let quads = one_code_quads();
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
        for (residency, store) in &stores {
            for (name, view) in derived_views(store).await {
                let what = format!("{indexes:?} {residency}, view {name}");
                let apart = assert_reads_unbound_alike(&view, &what).await;
                // Only a view of every row binds, and only with locating on:
                // on file, a graph's, and a predicate's no index serves, each
                // left to a filter. Any other view here selects some rows or
                // waits on them.
                let binds = locate_enabled()
                    && *residency == "on file"
                    && (name == "g1" || (name == "big" && indexes.is_empty()));
                assert_eq!(apart > 0, binds, "{what}: {apart} probes bound");
            }
        }
    }
}
