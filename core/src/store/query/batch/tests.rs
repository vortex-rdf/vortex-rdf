use super::*;
use crate::error::VortexRdfError;
use oxrdf::Literal;

/// The batch future (`count_many`) and the one-probe futures the
/// bindings spawn (`count_probe`, `probe_codes`) are `Send`, so a binding
/// layer can spawn probes onto its runtime's workers.
#[test]
fn batch_and_probe_futures_are_send() {
    fn assert_send<T: Send>(_: &T) {}
    fn check(store: &VortexRdfStore, probes: &[Probe]) {
        let fut = store.count_many(probes);
        assert_send(&fut);
        let fut = store.count_probe(&probes[0]);
        assert_send(&fut);
        let fut = store.probe_codes(&probes[0]);
        assert_send(&fut);
    }
    let _ = check;
}

/// Each slot takes its position's spellings, a bare IRI included; a free
/// slot stays free, and the probe is not narrowed.
#[test]
fn parse_binds_each_slot() {
    let probe = Probe::parse(
        Some("_:b0"),
        Some("<http://example.org/p>"),
        Some("\"v\"@en"),
        Some("http://example.org/g"),
    )
    .unwrap();
    assert!(
        matches!(&probe.subject, Some(Slot::Term(NamedOrBlankNode::BlankNode(b))) if b.as_str() == "b0")
    );
    assert_eq!(
        probe.predicate,
        Some(Slot::Term(NamedNode::new("http://example.org/p").unwrap()))
    );
    assert_eq!(
        probe.object,
        Some(Slot::Term(Term::Literal(
            Literal::new_language_tagged_literal("v", "en").unwrap()
        )))
    );
    assert_eq!(
        probe.graph,
        Some(Slot::Term(GraphName::NamedNode(
            NamedNode::new("http://example.org/g").unwrap()
        )))
    );
    assert!(probe.keeps.is_empty() && probe.offset == 0 && probe.limit.is_none());

    // A bare IRI (no angle brackets) in the object slot is a named node.
    let probe = Probe::parse(None, None, Some("http://example.org/x"), None).unwrap();
    assert_eq!(
        probe.object,
        Some(Slot::Term(Term::NamedNode(
            NamedNode::new("http://example.org/x").unwrap()
        )))
    );

    // A `None` slot stays free; "default" names the default graph.
    let probe = Probe::parse(None, None, None, Some("default")).unwrap();
    assert!(probe.subject.is_none() && probe.predicate.is_none() && probe.object.is_none());
    assert_eq!(probe.graph, Some(Slot::Term(GraphName::DefaultGraph)));
}

/// Pattern slots are user-typed, so an invalid term in any slot must
/// error rather than silently match nothing, with a message that names
/// the slot and then the invalid part (oxrdf's own reason follows the
/// `: `).
#[test]
fn parse_names_the_failing_slot() {
    let in_slot = |slot: usize, spelling| {
        let mut slots: [Option<&str>; 4] = [None; 4];
        slots[slot] = Some(spelling);
        Probe::parse(slots[0], slots[1], slots[2], slots[3])
    };
    for (slot, spelling, message) in [
        (
            0,
            "no spaces allowed",
            "pattern subject: invalid IRI \"no spaces allowed\": ",
        ),
        (
            0,
            "_:a b",
            "pattern subject: invalid blank node \"_:a b\": ",
        ),
        (
            1,
            "not an iri",
            "pattern predicate: invalid IRI \"not an iri\": ",
        ),
        (
            1,
            "<not an iri>",
            "pattern predicate: invalid IRI \"not an iri\": ",
        ),
        (
            2,
            "\"unterminated",
            "pattern object: malformed literal \"\\\"unterminated\"",
        ),
        (
            2,
            "\"v\"@not a tag",
            "pattern object: invalid language tag \"not a tag\": ",
        ),
        (
            2,
            "\"x\"^^<not an iri>",
            "pattern object: invalid IRI \"not an iri\": ",
        ),
        (2, "_:a b", "pattern object: invalid blank node \"_:a b\": "),
        (
            3,
            "bad graph iri",
            "pattern graph: invalid IRI \"bad graph iri\": ",
        ),
        (3, "_:a b", "pattern graph: invalid blank node \"_:a b\": "),
    ] {
        match in_slot(slot, spelling) {
            Err(VortexRdfError::InvalidInput(got)) => {
                assert!(
                    got.starts_with(message),
                    "slot {slot} {spelling:?}: {got:?}"
                )
            }
            other => panic!("slot {slot} {spelling:?}: {other:?}"),
        }
    }

    // With several invalid slots, the first in s, p, o, g order is the
    // one reported.
    let all_invalid = Probe::parse(
        Some("bad subject"),
        Some("bad predicate"),
        Some("\"bad"),
        Some("bad graph"),
    );
    match all_invalid {
        Err(VortexRdfError::InvalidInput(got)) => {
            assert!(got.starts_with("pattern subject: "), "{got:?}")
        }
        other => panic!("{other:?}"),
    }
}

/// A probe's count and codes fall back to its general match where its
/// located run declines it, and an executor moves a future whole, so the
/// match's future is paid by every such read. It holds the larger of the
/// match's future and its keeps' with the view they run on, and its
/// locals: neither the future of keeps left waiting (`keep_many`), which
/// only `run_probe` takes, nor the view beside the match's future.
#[tokio::test]
async fn a_probes_general_match_holds_no_waiting_keeps_future() {
    let quads = futures::stream::iter(Vec::<Result<crate::RawQuad>>::new());
    let view = VortexRdfStore::from_quads(
        quads,
        crate::LayoutStrategy::Dictionary,
        crate::Indexes::default(),
    )
    .await
    .expect("store");
    let probe = Probe::parse(None, None, None, None).unwrap();
    let need = IdsNeed::CountOrWindow { reach: 10 };
    let general = size_of_val(&view.run_pattern_and_keeps(&probe, need, true));
    let slots = size_of_val(&view.match_slots(probe.pattern(), IdsNeed::Kept));
    let reaching = size_of_val(&view.keep_reaching(&probe.keeps, 10));
    let unkept = size_of::<VortexRdfStore>();
    let locals = 32 * size_of::<usize>();
    assert!(
        general <= slots.max(reaching + unkept) + locals,
        "{general} bytes: more than the match's {slots}, or the keeps' \
         {reaching} and a view's {unkept}, and {locals} of locals"
    );
}
