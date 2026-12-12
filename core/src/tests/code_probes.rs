//! Probes whose positions are term codes: a code slot answers what the term
//! it codes answers, alone or beside term slots, with keeps and windows, in
//! every residency and under every index set; the prelude resolves no term
//! for it; a probe of codes alone and no keep reads the located run that
//! answers its pattern; a code no quad can hold at its position matches
//! nothing; and a store without a term dictionary refuses a code slot.

use std::collections::BTreeSet;

use super::*;
use crate::observe::Event;
use crate::store::query::located::locate_enabled;
use crate::{CodePattern, Keep, Probe, QuadColumn, Slot};

/// The stock modular dataset plus one quad with a blank subject, so that
/// every term kind has a code.
fn coded_quads() -> Vec<Quad> {
    let mut quads = modular_quads(160, 3, 5);
    quads.push(Quad::new(
        NamedOrBlankNode::BlankNode(oxrdf::BlankNode::new("b0").unwrap()),
        iri("p0"),
        plain_literal("object 0"),
        GraphName::DefaultGraph,
    ));
    quads
}

/// A probe's code rows, as `probe_codes` reads them, in its order.
async fn probe_rows(store: &VortexRdfStore, probe: &Probe) -> Vec<[TermCode; 4]> {
    code_rows(&store.probe_codes(probe).await.unwrap())
}

/// Which slots of `(s, p, o, g)` a probe binds by code rather than by
/// term: none, all, or the even ones.
#[derive(Clone, Copy, Debug)]
enum Mix {
    Terms,
    Codes,
    Mixed,
}

impl Mix {
    fn code_at(self, slot: usize) -> bool {
        match self {
            Mix::Terms => false,
            Mix::Codes => true,
            Mix::Mixed => slot.is_multiple_of(2),
        }
    }
}

/// The probe binding the slots of `mask` (bit `i`: slot `i`) to `row`'s
/// codes or, where `mix` says, to the terms they code.
async fn probe_of(store: &VortexRdfStore, row: [TermCode; 4], mask: u8, mix: Mix) -> Probe {
    let dict = store.dict_reader().unwrap();
    let mut spelled: [Option<String>; 4] = Default::default();
    for (slot, spelling) in spelled.iter_mut().enumerate() {
        if mask & (1 << slot) != 0 && !mix.code_at(slot) {
            *spelling = Some(dict.decode(row[slot]).await.unwrap().unwrap());
        }
    }
    let [s, p, o, g] = spelled;
    let mut probe = Probe::parse(s.as_deref(), p.as_deref(), o.as_deref(), g.as_deref()).unwrap();
    let code = |slot: usize| (mask & (1 << slot) != 0 && mix.code_at(slot)).then_some(row[slot]);
    if let Some(c) = code(0) {
        probe.subject = Some(Slot::Code(c));
    }
    if let Some(c) = code(1) {
        probe.predicate = Some(Slot::Code(c));
    }
    if let Some(c) = code(2) {
        probe.object = Some(Slot::Code(c));
    }
    if let Some(c) = code(3) {
        probe.graph = Some(Slot::Code(c));
    }
    probe
}

/// Every mix of code and term slots answers the term probe's rows and
/// count, with a keep on a free column and without, and each window of a
/// probe is that probe's rows from the offset, in its order.
#[tokio::test]
async fn code_slots_answer_what_their_terms_answer() {
    let quads = coded_quads();
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
        for (residency, store) in &stores {
            let all = row_list(store).await;
            for row in all.iter().step_by(29) {
                for mask in 0..16u8 {
                    let terms = probe_of(store, *row, mask, Mix::Terms).await;
                    let want: BTreeSet<_> = probe_rows(store, &terms).await.into_iter().collect();
                    // A keep on the first free column, holding the row's own code.
                    let free = (0..4).find(|slot| mask & (1 << slot) == 0);
                    for mix in [Mix::Terms, Mix::Codes, Mix::Mixed] {
                        let what = format!("{residency}, mask {mask:04b}, {mix:?}");
                        let probe = probe_of(store, *row, mask, mix).await;
                        let got = probe_rows(store, &probe).await;
                        assert_eq!(got.len(), want.len(), "{what}: rows");
                        assert_eq!(got.iter().copied().collect::<BTreeSet<_>>(), want, "{what}");
                        assert_eq!(
                            store.count_probe(&probe).await.unwrap(),
                            want.len(),
                            "{what}"
                        );
                        for (offset, limit) in [(0, Some(1)), (1, Some(2)), (2, None)] {
                            let window = probe.clone().window(offset, limit);
                            let end = limit.map_or(got.len(), |l| (offset + l).min(got.len()));
                            let cut = got.get(offset..end).unwrap_or_default();
                            assert_eq!(probe_rows(store, &window).await, cut, "{what}: window");
                            assert_eq!(
                                store.count_probe(&window).await.unwrap(),
                                cut.len(),
                                "{what}: windowed count"
                            );
                        }
                        let Some(slot) = free else { continue };
                        let column = QuadColumn::ALL[slot];
                        let kept = probe.clone().keep(column, Keep::set([row[slot]]));
                        let want_kept: BTreeSet<_> = want
                            .iter()
                            .filter(|r| r[slot] == row[slot])
                            .copied()
                            .collect();
                        let got_kept: BTreeSet<_> =
                            probe_rows(store, &kept).await.into_iter().collect();
                        assert_eq!(got_kept, want_kept, "{what}: kept");
                        assert_eq!(
                            store.count_probe(&kept).await.unwrap(),
                            want_kept.len(),
                            "{what}: kept count"
                        );
                    }
                }
            }
        }
    }
}

/// A probe of codes alone, with no keep, reads the located run answering
/// its pattern: its rows are the run's, window for window and in the run's
/// order, and its count the run's.
#[tokio::test]
async fn code_probes_read_the_located_run() {
    if !locate_enabled() {
        return;
    }
    let quads = coded_quads();
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
        for (residency, store) in &stores {
            let all = row_list(store).await;
            let mut located = 0;
            for row in all.iter().step_by(17) {
                for mask in 1..16u8 {
                    let slot = |i: usize| (mask & (1 << i) != 0).then_some(row[i]);
                    let pattern = CodePattern::new(slot(0), slot(1), slot(2), slot(3));
                    let Some(whole) = store.locate_codes(pattern, 0, None).await.unwrap() else {
                        continue;
                    };
                    located += 1;
                    let what = format!("{residency}: {pattern:?}");
                    let probe = Probe::from(pattern);
                    assert_eq!(
                        store.count_probe(&probe).await.unwrap() as u64,
                        whole.total,
                        "{what}: count"
                    );
                    for (offset, limit) in [(0, None), (0, Some(1)), (1, Some(3))] {
                        let found = store.locate_codes(pattern, offset, limit).await.unwrap();
                        let found = found.expect("a pattern a run answers, every window");
                        let window = probe.clone().window(offset, limit);
                        assert_eq!(
                            store.probe_codes(&window).await.unwrap(),
                            found.columns,
                            "{what}: window {offset}, {limit:?}"
                        );
                    }
                }
            }
            assert!(located > 0, "{residency}: some pattern is located");
        }
    }
}

/// A code slot is its own resolution: the prelude resolves the probe's term
/// slots alone, one dictionary search each.
#[tokio::test]
async fn code_slots_resolve_no_term() {
    let quads = coded_quads();
    let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, vec![]).await;
    // A file-backed dictionary resolves its terms in one batch, unobserved.
    for (residency, store) in &stores[..2] {
        let row = row_list(store).await[7];
        for (mix, resolved) in [(Mix::Codes, 0), (Mix::Mixed, 2), (Mix::Terms, 4)] {
            // A keep sends the probe through the general match.
            let probe = probe_of(store, row, 0b1111, mix)
                .await
                .keep(QuadColumn::S, Keep::set([row[0]]));
            let rec = Recorder::start();
            assert_eq!(
                store.count_probe(&probe).await.unwrap(),
                1,
                "{residency}, {mix:?}"
            );
            assert_eq!(
                rec.count(&Event::TermResolved),
                resolved,
                "{residency}, {mix:?}: terms resolved"
            );
        }
    }
}

/// A code no quad holds at its slot (a literal's as a subject or a graph, a
/// blank node's as a predicate, one past the dictionary anywhere) matches
/// nothing, through the located run and through the general match alike.
#[tokio::test]
async fn codes_no_quad_holds_match_nothing() {
    let quads = coded_quads();
    for indexes in index_sets() {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes).await;
        for (residency, store) in &stores {
            let dict = store.dict_reader().unwrap();
            let kinds = dict.kind_ranges().await.unwrap();
            let past = dict.len() as TermCode + 3;
            let p = row_list(store).await[0][1];
            for pattern in [
                CodePattern::new(Some(kinds.literals.start), None, None, None),
                CodePattern::new(Some(kinds.literals.start), Some(p), None, None),
                CodePattern::new(None, Some(kinds.blanks.start), None, None),
                CodePattern::new(None, None, Some(past), None),
                CodePattern::new(None, Some(p), None, Some(kinds.literals.start)),
                CodePattern::new(None, None, None, Some(past)),
            ] {
                for probe in [
                    Probe::from(pattern),
                    Probe::from(pattern).keep(QuadColumn::G, Keep::range(0..past)),
                ] {
                    let what = format!("{residency}: {pattern:?}, {} keeps", probe.keeps.len());
                    assert_eq!(store.count_probe(&probe).await.unwrap(), 0, "{what}");
                    assert!(probe_rows(store, &probe).await.is_empty(), "{what}: rows");
                }
            }
        }
    }
}

/// A store without a term dictionary refuses a code slot, before matching
/// anything; its term probes still answer.
#[tokio::test]
async fn code_slots_need_a_term_dictionary() {
    let (_dir, path) =
        write_store_file(modular_quads(20, 3, 5), LayoutStrategy::Default, vec![]).await;
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let probe = Probe::from(CodePattern::new(None, Some(0), None, None));
    let refused = |error: VortexRdfError| matches!(&error, VortexRdfError::InvalidOperation(m) if m.contains("no term dictionary"));
    assert!(refused(store.count_probe(&probe).await.unwrap_err()));
    assert!(refused(
        store.run_probe(&probe).await.err().expect("refused")
    ));
    assert!(refused(store.probe_codes(&probe).await.unwrap_err()));
    let terms = Probe::parse(None, Some("<http://example.org/p0>"), None, None).unwrap();
    assert!(store.count_probe(&terms).await.unwrap() > 0);
}
