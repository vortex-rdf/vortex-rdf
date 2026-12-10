//! In-memory pattern matching: every term kind under every layout, the
//! prefix probe over the (s, p, o, g) order, and view derivation.

use super::*;

// ─── In-memory matching ────────────────────────────────────────────────

/// Every term kind in every role round-trips through each layout and binds
/// exactly its rows: a blank-node subject, a blank-node graph, the default
/// graph bound explicitly, and IRI / blank / plain / language-tagged / typed
/// objects — with and without the copy index, whose sorted copies carry the
/// same terms. An absent term matches nothing, and that empty result carries
/// no index set.
#[tokio::test]
async fn test_term_kinds_match_under_every_layout() {
    let quads = term_kind_quads();
    let blank_subject = quads
        .iter()
        .find_map(|q| match &q.subject {
            NamedOrBlankNode::BlankNode(_) => Some(q.subject.clone()),
            _ => None,
        })
        .unwrap();
    let blank_graph = quads
        .iter()
        .find_map(|q| match &q.graph_name {
            GraphName::BlankNode(_) => Some(q.graph_name.clone()),
            _ => None,
        })
        .unwrap();
    for layout in LAYOUTS {
        for indexes in [vec![], vec![IndexType::SecondaryByCopy]] {
            let tag = format!("{layout:?} {indexes:?}");
            let store = built_store(quads.clone(), layout, indexes).await;
            assert_eq!(view_strings(&store).await, quad_strings(&quads), "{tag}");

            let by_blank_s = matched_view(&store, Some(&blank_subject), None, None, None).await;
            assert_eq!(
                view_strings(&by_blank_s).await,
                expected_strings(&quads, |i| quads[i].subject == blank_subject),
                "{tag}: blank subject"
            );
            let by_blank_g = matched_view(&store, None, None, None, Some(&blank_graph)).await;
            assert_eq!(
                view_strings(&by_blank_g).await,
                expected_strings(&quads, |i| quads[i].graph_name == blank_graph),
                "{tag}: blank graph"
            );
            let by_default_g =
                matched_view(&store, None, None, None, Some(&GraphName::DefaultGraph)).await;
            let default_rows = by_default_g.quads_vec().await.unwrap();
            assert_eq!(
                quad_strings(&default_rows),
                expected_strings(&quads, |i| quads[i].graph_name == GraphName::DefaultGraph),
                "{tag}: default graph"
            );
            assert!(
                default_rows
                    .iter()
                    .all(|q| q.graph_name == GraphName::DefaultGraph),
                "{tag}: default graph rows must decode to the default graph"
            );
            for quad in &quads {
                let by_o = matched_view(&store, None, None, Some(&quad.object), None).await;
                assert_eq!(
                    view_strings(&by_o).await,
                    vec![quad.to_string()],
                    "{tag}: object {}",
                    quad.object
                );
            }
            // An empty result carries no index set, so a match chained on it
            // looks nothing up.
            let absent = Term::NamedNode(iri("absent"));
            let none = matched_view(&store, None, None, Some(&absent), None).await;
            assert_eq!(none.size().await.unwrap(), 0, "{tag}: absent object");
            assert!(none.indexes().is_empty(), "{tag}: empty result's indexes");
        }
    }
}

/// One subject wide enough to sit at or above the index-routing gate
/// (5,000 rows over 3 predicates and 1,667 objects) and a second, narrow
/// one sharing its objects — so a subject-then-object match can only be
/// right when the index resolution is intersected with the subject range.
pub(super) fn above_gate_quads() -> Vec<Quad> {
    let mut quads: Vec<Quad> = (0..5_000)
        .map(|i| {
            make_quad(
                "http://example.org/s0",
                &format!("http://example.org/p{}", i % 3),
                &format!("o{}", i % 1_667),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    quads.push(make_quad(
        "http://example.org/s1",
        "http://example.org/p0",
        "o5",
        GraphName::DefaultGraph,
    ));
    quads.push(make_quad(
        "http://example.org/s1",
        "http://example.org/p1",
        "o7",
        GraphName::DefaultGraph,
    ));
    quads
}

/// Over [`above_gate_quads`] with the copy index: a bound subject resolves
/// to its row range first, and the residual object is then resolved by the
/// index whenever the range is at or above the routing gate — the result is
/// the intersection (exact ids, no longer a range, and never served, since
/// the subject already restricts the view). Below the gate the residual is
/// filtered column-wise to the same answer, over `below_range`: on file the
/// subject's range stays the selection with the object filter pending over
/// it; in memory none is left.
pub(super) async fn run_subject_range_then_index_routing_above_gate(
    store: &VortexRdfStore,
    quads: &[Quad],
    below_range: Option<std::ops::Range<u64>>,
) {
    let s0 = iri_subject("s0");
    let s1 = iri_subject("s1");
    let o5 = plain_literal("o5");

    // "o5" is on s0 at i ≡ 5 (mod 1667) — 3 rows — and once on s1.
    let by_o = matched_view(store, None, None, Some(&o5), None).await;
    assert_eq!(by_o.size().await.unwrap(), 4);

    let above = matched_view(store, Some(&s0), None, Some(&o5), None).await;
    assert_eq!(above.debug_selection_range(), None);
    assert_eq!(served_component(&above), None);
    assert_eq!(
        view_strings(&above).await,
        expected_strings(quads, |i| quads[i].subject == s0 && quads[i].object == o5)
    );

    let below = matched_view(store, Some(&s1), None, Some(&o5), None).await;
    assert_eq!(below.debug_selection_range(), below_range);
    assert_eq!(served_component(&below), None);
    assert_eq!(
        view_strings(&below).await,
        expected_strings(quads, |i| quads[i].subject == s1 && quads[i].object == o5)
    );
}

/// In memory the routing also shows in the row ids the index decodes: above
/// the gate the copy index resolves the residual object and decodes its run
/// (`o5` is on four rows), below it the object is filtered column-wise and
/// no row id is decoded.
#[tokio::test]
async fn test_subject_range_then_index_routing_above_gate() {
    let quads = above_gate_quads();
    let store = built_store(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    run_subject_range_then_index_routing_above_gate(&store, &quads, None).await;

    let o5 = plain_literal("o5");
    for (subject, rids) in [("s0", 4), ("s1", 0)] {
        let s = iri_subject(subject);
        let rec = Recorder::start();
        let matched = matched_view(&store, Some(&s), None, Some(&o5), None).await;
        assert_eq!(rids_decoded(&rec), rids, "{subject}");
        assert_eq!(
            view_strings(&matched).await,
            expected_strings(&quads, |i| quads[i].subject == s && quads[i].object == o5),
            "{subject}"
        );
    }
}

// ─── Prefix probe: nested binary search over the (s, p, o, g) order ────

/// Four subjects × three predicates × two objects × two graphs, except that
/// the last subject carries only `p0` — so every predicate exists in the
/// dictionary while `s03 p1` matches nothing. Row `i` of the sorted base is
/// `((si * 3 + pi) * 2 + oi) * 2 + gi` for the first three subjects; `s03`
/// occupies rows 36..40.
fn prefix_quads() -> Vec<Quad> {
    let mut quads = Vec::new();
    for si in 0..4 {
        for pi in 0..3 {
            if si == 3 && pi > 0 {
                continue;
            }
            for oi in 0..2 {
                for gi in 0..2 {
                    let g = if gi == 0 {
                        GraphName::DefaultGraph
                    } else {
                        iri_graph("g")
                    };
                    quads.push(make_quad(
                        &format!("http://example.org/s{si:02}"),
                        &format!("http://example.org/p{pi}"),
                        &format!("o{oi}"),
                        g,
                    ));
                }
            }
        }
    }
    quads
}

fn prefix_terms() -> (NamedOrBlankNode, NamedNode, Term, GraphName) {
    (
        iri_subject("s01"),
        iri("p1"),
        plain_literal("o1"),
        iri_graph("g"),
    )
}

/// The bound prefixes of the sort order past `(s, p)` of [`prefix_terms`]
/// over [`prefix_quads`]: the object and graph each binds beside the subject
/// and predicate, and the run of sorted rows it resolves to. They are
/// `(s, p)`, `(s, p, o)`, `(s, p, o, g)`, and `(s, p, o)` in the default
/// graph, a dictionary term like any other (`""`).
fn prefix_runs() -> [(Option<Term>, Option<GraphName>, std::ops::Range<u64>); 4] {
    let (_, _, o, g) = prefix_terms();
    [
        (None, None, 16..20),
        (Some(o.clone()), None, 18..20),
        (Some(o.clone()), Some(g), 19..20),
        (Some(o), Some(GraphName::DefaultGraph), 18..19),
    ]
}

/// Every bound prefix of the sort order resolves to one exact row range —
/// under the Dictionary layout, with and without secondary indexes (a
/// subject-narrowed view skips index routing, so the ranges must agree).
#[tokio::test]
async fn test_prefix_probe_resolves_bound_prefixes_to_ranges() {
    let (s, p, _, _) = prefix_terms();
    for indexes in [vec![], vec![IndexType::SecondaryByCopy]] {
        let store = built_store(prefix_quads(), LayoutStrategy::Dictionary, indexes.clone()).await;

        let label = format!("{indexes:?}");
        let label = &label;
        let expect = |view: VortexRdfStore, range: std::ops::Range<u64>| async move {
            assert_eq!(
                view.debug_selection_range(),
                Some(range.clone()),
                "{label}: prefix must resolve to exactly the sorted run"
            );
            assert_eq!(
                view.size().await.unwrap(),
                (range.end - range.start) as usize
            );
            view
        };

        let by_s = matched_view(&store, Some(&s), None, None, None).await;
        expect(by_s, 12..24).await;
        for (object, graph, run) in prefix_runs() {
            let view =
                matched_view(&store, Some(&s), Some(&p), object.as_ref(), graph.as_ref()).await;
            for q in expect(view, run).await.quads_vec().await.unwrap() {
                assert_eq!(q.subject.to_string(), s.to_string());
                assert_eq!(q.predicate, p);
            }
        }
        // A run that narrows to nothing: `p1` exists, but not under `s03`.
        let s03 = iri_subject("s03");
        let none = matched_view(&store, Some(&s03), Some(&p), None, None).await;
        assert_eq!(none.size().await.unwrap(), 0);
        assert!(none.quads_vec().await.unwrap().is_empty());
    }
}

/// The prefix ends at the first unbound role: a bound object or graph behind
/// an unbound predicate is left to the residual scan, whose ids are exact but
/// no longer a range. The subject's range and the residual compose the same
/// way with a reference index: the residual keeps the subject's rows that
/// hold the object, and a subject and an object that both exist but never
/// meet match nothing.
#[tokio::test]
async fn test_prefix_probe_stops_at_the_first_unbound_role() {
    let (s, _, o, g) = prefix_terms();
    // `prefix_quads()` gives every subject both objects; `s04`'s one object,
    // `o2`, no other subject holds, so `s04` never meets `o1`.
    let mut quads = prefix_quads();
    quads.push(make_quad(
        "http://example.org/s04",
        "http://example.org/p0",
        "o2",
        GraphName::DefaultGraph,
    ));
    let s04 = iri_subject("s04");
    for indexes in [vec![], vec![IndexType::SecondaryByReference]] {
        let store = built_store(quads.clone(), LayoutStrategy::Dictionary, indexes.clone()).await;

        let by_so = matched_view(&store, Some(&s), None, Some(&o), None).await;
        assert_eq!(by_so.debug_selection_range(), None, "{indexes:?}");
        assert_eq!(by_so.size().await.unwrap(), 6, "{indexes:?}"); // 3 predicates × 2 graphs
        assert_eq!(
            view_strings(&by_so).await,
            expected_strings(&quads, |i| quads[i].subject == s && quads[i].object == o),
            "{indexes:?}: the S+O hit decodes to exactly its rows"
        );
        assert_eq!(
            matched_size(&store, Some(&s04), None, Some(&o), None).await,
            0,
            "{indexes:?}: s04 and o1 never meet"
        );
        let by_sg = matched_view(&store, Some(&s), None, None, Some(&g)).await;
        assert_eq!(by_sg.debug_selection_range(), None, "{indexes:?}");
        assert_eq!(by_sg.size().await.unwrap(), 6, "{indexes:?}"); // 3 predicates × 2 objects
    }
}

/// Under a string layout only the subject has a searchable column: the
/// prefix stops after it and the rest is answered by the residual scan. A
/// subject the store never saw narrows to an empty range.
#[tokio::test]
async fn test_prefix_probe_string_layout_narrows_by_subject_only() {
    let (s, p, o, _) = prefix_terms();
    let s99 = iri_subject("s99");
    for layout in [LayoutStrategy::Default, LayoutStrategy::TypedObject] {
        let store = built_store(prefix_quads(), layout, vec![]).await;
        let by_s = matched_view(&store, Some(&s), None, None, None).await;
        assert_eq!(by_s.debug_selection_range(), Some(12..24), "{layout:?}");
        let by_spo = matched_view(&store, Some(&s), Some(&p), Some(&o), None).await;
        assert_eq!(by_spo.debug_selection_range(), None, "{layout:?}");
        assert_eq!(by_spo.size().await.unwrap(), 2, "{layout:?}");

        let by_missing = matched_view(&store, Some(&s99), None, None, None).await;
        assert!(
            by_missing
                .debug_selection_range()
                .is_some_and(|r| r.is_empty()),
            "{layout:?}: a missing subject must narrow to an empty range"
        );
        assert_eq!(by_missing.size().await.unwrap(), 0, "{layout:?}");
    }
}

/// A chained match nests inside the range the previous one left: the rows
/// of any sub-run of the sorted base are still in (s, p, o, g) order.
#[tokio::test]
async fn test_prefix_probe_chains_within_a_range() {
    let (s, p, o, _) = prefix_terms();
    let store = built_store(prefix_quads(), LayoutStrategy::Dictionary, vec![]).await;

    let by_s = matched_view(&store, Some(&s), None, None, None).await;
    let by_sp = matched_view(&by_s, Some(&s), Some(&p), None, None).await;
    assert_eq!(by_sp.debug_selection_range(), Some(16..20));
    let by_spo = matched_view(&by_sp, Some(&s), Some(&p), Some(&o), None).await;
    assert_eq!(by_spo.debug_selection_range(), Some(18..20));
    // Without the subject re-bound there is no prefix to probe; the residual
    // scan over the inherited range still answers exactly.
    let by_p_within = matched_view(&by_s, None, Some(&p), None, None).await;
    assert_eq!(by_p_within.debug_selection_range(), None);
    assert_eq!(by_p_within.size().await.unwrap(), 4);
}

/// Rows without sorted provenance never see the probe: the arm declines and
/// the scan answers, so a foreign writer's unsorted file still matches
/// exactly.
#[tokio::test]
async fn test_prefix_probe_declines_an_unstamped_base() {
    let (s, p, o, _) = prefix_terms();
    let mut quads = prefix_quads();
    quads.reverse();
    let store = unstamped_store(&quads);
    assert_eq!(store.view_statistics().unwrap().sort_order, None);

    let by_s = matched_view(&store, Some(&s), None, None, None).await;
    assert_eq!(by_s.debug_selection_range(), None);
    assert_eq!(by_s.size().await.unwrap(), 12);
    let by_spo = matched_view(&store, Some(&s), Some(&p), Some(&o), None).await;
    assert_eq!(by_spo.debug_selection_range(), None);
    assert_eq!(by_spo.size().await.unwrap(), 2);
}

/// The base a view was derived from stays reachable: matching narrows a
/// selection, it does not throw the unselected rows away.
#[tokio::test]
async fn test_derived_view_does_not_lose_base_rows() {
    let quads: Vec<Quad> = (0..10)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{}", i),
                "http://example.org/p",
                &format!("object {}", i % 2),
                GraphName::DefaultGraph,
            )
        })
        .collect();

    let store = built_store(quads.clone(), LayoutStrategy::Default, vec![]).await;

    let object = plain_literal("object 0");
    let matched = matched_view(&store, None, None, Some(&object), None).await;
    assert_eq!(matched.size().await.unwrap(), 5);

    // Widening back out from the derived view reaches only what the view
    // selects (5 rows) — but the store it came from is untouched, and a
    // fresh match against it still sees all 10.
    let widened = matched_view(&matched, None, None, None, None).await;
    assert_eq!(widened.size().await.unwrap(), 5);
    assert_eq!(store.size().await.unwrap(), 10);
}

/// A residual over an in-memory base reads its probe-bound columns through
/// the probes the store resolved for its base, so a match resolves none: a
/// reference index answers `o` of `(?, p, o)` by searching its component's
/// cached probe, and `p` is read at its rows through the base's.
#[tokio::test]
async fn test_in_memory_residual_reads_through_the_store_probes() {
    let quads = graph_modular_quads(900, 4, 3, 7, &[GraphName::DefaultGraph]);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await;
    let store = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let p1 = iri("p1");
    let o2 = plain_literal("o2");
    for _ in 0..2 {
        let rec = Recorder::start();
        let matched = matched_view(&store, None, Some(&p1), Some(&o2), None).await;
        let (cached, resolved) = probe_binds(&rec);
        assert_eq!(resolved, 0, "no probe is resolved per match");
        assert_eq!(
            cached, 2,
            "`o`'s run is searched, and `p` read, through the store's probes"
        );
        assert_eq!(
            view_strings(&matched).await,
            expected_strings(&quads, |i| i % 21 == 16)
        );
    }
}

/// A graph that every quad of a base is in constrains nothing, in memory as
/// on file, zones on or off, so it leaves the base's match, and only such a
/// graph does: `?p2? <default>` over a base of the default graph alone is
/// matched as `?p2??`, comparing the same rows and keeping the store's
/// indexes, and over a by-copy base it is the `?p2??` view, served by
/// `index:posg` in its order. Whatever the graphs, the index configuration
/// and the residency, `?p2? <default>` and `?p2? <g1>` hold the quads of
/// their graph, tail quads of either graph included: `g1` is a term of the
/// base (an object) that no base quad of one graph is in, and over a base of
/// both graphs each stays a term.
#[tokio::test]
async fn test_a_graph_every_base_quad_is_in_leaves_the_match() {
    use crate::store::test_hooks::ForcedZones;

    // The rows a match compares: a residual's, or a graph check's.
    let compared = |rec: &Recorder| -> u64 {
        rec.rows(|e| match e {
            Event::ResidualCompared(rows) | Event::ComponentChecked(rows) => Some(*rows),
            _ => None,
        })
    };
    let (p2, g1) = (iri("p2"), iri_graph("g1"));
    let default = GraphName::DefaultGraph;
    let named = Quad::new(iri_subject("named"), iri("p3"), iri("g1"), default.clone());
    let one_graph: Vec<Quad> = modular_quads(2_000, 7, 11)
        .into_iter()
        .chain([named])
        .collect();
    // Every third quad in `g1`.
    let two_graphs: Vec<Quad> = one_graph
        .iter()
        .cloned()
        .enumerate()
        .map(|(i, mut quad)| {
            if i % 3 == 0 {
                quad.graph_name = g1.clone();
            }
            quad
        })
        .collect();
    let tail = [
        make_quad(
            "http://example.org/t0",
            "http://example.org/p2",
            "tail",
            default.clone(),
        ),
        make_quad(
            "http://example.org/t1",
            "http://example.org/p2",
            "tail",
            g1.clone(),
        ),
    ];
    for (data, quads) in [("one graph", one_graph), ("two graphs", two_graphs)] {
        for index in IndexConfig::ALL {
            let (_dir, stores) =
                residencies(&quads, LayoutStrategy::Dictionary, index.types()).await;
            for (residency, store) in stores {
                let name = index.name();
                if index == IndexConfig::Copy && data == "one graph" {
                    let view = matched_view(&store, None, Some(&p2), None, Some(&default)).await;
                    let every = matched_view(&store, None, Some(&p2), None, None).await;
                    assert_eq!(served_component(&view), Some("index:posg"), "{residency}");
                    assert_eq!(
                        row_list(&view).await,
                        row_list(&every).await,
                        "{residency}: the `?p2??` rows, in the index's order"
                    );
                }
                let tailed = store.add_quads(tail.clone()).await.unwrap();
                let with_tail: Vec<Quad> = quads.iter().chain(&tail).cloned().collect();
                for (written, store, quads) in [
                    ("as written", store, &quads),
                    ("tailed", tailed, &with_tail),
                ] {
                    for (zones, graph) in [true, false]
                        .into_iter()
                        .flat_map(|zones| [(zones, &default), (zones, &g1)])
                    {
                        let _zones = ForcedZones::set(zones);
                        let tag = format!(
                            "{data}, {name}, {residency}, {written}, zones {zones}: {graph}"
                        );
                        let rec = Recorder::start();
                        let view = matched_view(&store, None, Some(&p2), None, Some(graph)).await;
                        let (implied, view_compared) =
                            (rec.count(&Event::GraphImplied), compared(&rec));
                        drop(rec);
                        if data == "one graph" && *graph == default {
                            assert_eq!(implied, 1, "{tag}: the base's match left the graph out");
                            let rec = Recorder::start();
                            matched_view(&store, None, Some(&p2), None, None).await;
                            assert_eq!(view_compared, compared(&rec), "{tag}: matched as `?p2??`");
                            assert_eq!(view.indexes(), store.indexes(), "{tag}: indexes kept");
                        } else {
                            assert_eq!(implied, 0, "{tag}: the graph stays a term");
                        }
                        let expected = expected_strings(quads, |i| {
                            quads[i].predicate == p2 && quads[i].graph_name == *graph
                        });
                        assert!(!expected.is_empty() || written == "as written", "{tag}");
                        assert_eq!(view_strings(&view).await, expected, "{tag}");
                    }
                }
            }
        }
    }
}

/// On a sorted Dictionary file, the roles behind a bound subject narrow its
/// run through the chunk probes, as the in-memory prefix probe narrows it:
/// every bound prefix of the sort order is one exact row range and leaves no
/// filter, with and without secondary indexes. The prefix ends at the first
/// unbound role, whose bound successors stay a filter over the run.
#[tokio::test]
async fn test_file_prefix_probe_resolves_bound_prefixes_to_ranges() {
    let (s, p, o, _) = prefix_terms();
    for indexes in IndexConfig::ALL.map(IndexConfig::types) {
        let (_dir, path) =
            write_store_file(prefix_quads(), LayoutStrategy::Dictionary, indexes.clone()).await;
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        let label = format!("{indexes:?}");
        let expect = |view: &VortexRdfStore, range: std::ops::Range<u64>| {
            assert_eq!(view.debug_selection_range(), Some(range), "{label}");
            let stats = view.view_statistics().unwrap();
            assert_eq!(
                (stats.file_backed, stats.pending_filter),
                (true, false),
                "{label}"
            );
        };

        for (object, graph, run) in prefix_runs() {
            let view =
                matched_view(&store, Some(&s), Some(&p), object.as_ref(), graph.as_ref()).await;
            let rows = (run.end - run.start) as usize;
            expect(&view, run);
            assert_eq!(view.size().await.unwrap(), rows, "{label}");
            let quads = view.quads_vec().await.unwrap();
            assert_eq!(quads.len(), rows, "{label}");
            for q in quads {
                assert_eq!(q.subject.to_string(), s.to_string());
                assert_eq!(q.predicate, p);
            }
        }
        // `p1` exists, but not under `s03`: the run narrows to nothing.
        let s03 = iri_subject("s03");
        let none = matched_view(&store, Some(&s03), Some(&p), None, None).await;
        assert_eq!(none.size().await.unwrap(), 0, "{label}");
        assert!(none.quads_vec().await.unwrap().is_empty(), "{label}");

        // An unbound predicate ends the prefix: the object stays a filter
        // over the subject's run.
        let by_so = matched_view(&store, Some(&s), None, Some(&o), None).await;
        assert_eq!(by_so.debug_selection_range(), Some(12..24), "{label}");
        let stats = by_so.view_statistics().unwrap();
        assert_eq!(
            (stats.file_backed, stats.pending_filter),
            (true, true),
            "{label}"
        );
        assert_eq!(by_so.size().await.unwrap(), 6, "{label}");
    }
}

/// The match prelude looks a resident dictionary's bound terms up in `s`,
/// `p`, `o` order and stops at the first the dictionary lacks: the pattern is
/// then provably empty, and the terms after it are never searched for.
#[tokio::test]
async fn test_match_prelude_stops_at_the_first_absent_term() {
    let quads = modular_quads(30, 3, 4);
    let store = built_store(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let (s, p, o) = (&quads[1].subject, &quads[1].predicate, &quads[1].object);
    let absent = NamedNode::new_unchecked("http://example.org/absent");
    let absent_s = NamedOrBlankNode::NamedNode(absent.clone());
    let absent_o = Term::NamedNode(absent.clone());
    for (pattern, lookups, rows) in [
        ((s, p, o), 3, 1),
        ((&absent_s, p, o), 1, 0),
        ((s, &absent, o), 2, 0),
        ((s, p, &absent_o), 3, 0),
    ] {
        let (s, p, o) = pattern;
        let rec = Recorder::start();
        assert_eq!(
            matched_size(&store, Some(s), Some(p), Some(o), None).await,
            rows
        );
        assert_eq!(rec.count(&Event::TermResolved), lookups, "{s} {p} {o}");
    }
}
