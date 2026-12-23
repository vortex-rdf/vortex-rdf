//! A wide in-memory compare spread over morsels (`store::scan::spread`):
//! the mask scan, the typed loop over code columns and the one over string
//! columns each answer a count and a read of rows over every row of a
//! store without an index as the compare on the caller's thread alone
//! does, and each spreads from its gate's morsels and no fewer.

use vortex_buffer::Buffer;

use super::*;
use crate::store::scan::spread::{FIRST_PIECE_PART, TYPED_LOOP_MIN_MORSELS, mask_scan_min_morsels};
use crate::store::test_hooks::{ForcedSpread, ForcedZones};

/// The rows of [`spread_quads`]: twenty morsels and a fraction of
/// [`MORSEL`], past every compare's gate.
const ROWS: usize = 41_960;

/// The rows of a morsel these tests force.
const MORSEL: usize = 2_048;

/// [`ROWS`] quads, one per subject `s{i:06}`, so in row order, with the
/// predicate `p{i % 3}`, the object `"o{i % 50}"` and the default graph:
/// `p0` holds every third row, `"o7"` every fiftieth, both every 150th.
fn spread_quads() -> Vec<Quad> {
    graph_modular_quads(ROWS, 6, 3, 50, &[GraphName::DefaultGraph])
}

/// The morsels of `morsel` rows a spread compare of every row shares out,
/// past the first piece its caller answers alone.
fn spread_morsels(morsel: usize) -> usize {
    (ROWS - morsel / FIRST_PIECE_PART).div_ceil(morsel)
}

/// [`spread_quads`]' in-memory stores without an index, beside their names:
/// built under the Dictionary layout (code columns, compared by the typed
/// loop) and the Default layout (string columns, compared by the typed loop
/// over strings), and the Dictionary file loaded whole and adopted from its
/// bytes (encoded code columns, compared by the mask scan). The file is
/// written once per process. Keep the `TempDir` alive for the stores'
/// lifetime.
async fn spread_stores() -> (tempfile::TempDir, Vec<(&'static str, VortexRdfStore)>) {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    let (dir, path) =
        cached_store_file(&BYTES, spread_quads, LayoutStrategy::Dictionary, vec![]).await;
    let mut stores = vec![
        (
            "built",
            built_store(spread_quads(), LayoutStrategy::Dictionary, vec![]).await,
        ),
        (
            "built with strings",
            built_store(spread_quads(), LayoutStrategy::Default, vec![]).await,
        ),
    ];
    for open in [Open::Loaded, Open::BytesOwned] {
        stores.push((open.tag(), open.open(&path).await.unwrap()));
    }
    (dir, stores)
}

/// The probe of `(p, o)`, each `None` or the term of that name.
fn probe(p: Option<&str>, o: Option<&str>) -> Probe {
    Probe::new(None, p.map(iri), o.map(plain_literal), None)
}

/// The morsels each compare `rec` saw spread since its last take, in order.
fn spreads(rec: &mut Recorder) -> Vec<usize> {
    rec.take_picked(|e| match e {
        Event::CompareSpread(morsels) => Some(*morsels),
        _ => None,
    })
}

/// A read's rows: their code columns on a store with a term dictionary,
/// else their terms.
#[derive(Debug, PartialEq)]
enum Rows {
    Codes(Vec<Buffer<TermCode>>),
    Terms(Vec<SharedQuad>),
}

/// A probe's count and its rows, each read by a match of its own.
async fn answers(store: &VortexRdfStore, probe: &Probe) -> (usize, Rows) {
    let rows = match store.probe_rows(probe).await.unwrap() {
        QuadRows::Codes { columns, .. } => Rows::Codes(columns),
        QuadRows::Terms(quads) => Rows::Terms(quads),
    };
    (store.count_probe(probe).await.unwrap(), rows)
}

/// A compare over every row, spread over twenty-one morsels and three helpers,
/// answers the count and the rows the compare on one thread does, whichever
/// compare it is: a lone equality is the mask scan's on every store, two
/// equalities the typed loop's on a built store (over its code or its
/// string columns) and the mask scan's on one read from a file. A count its
/// statistics count exactly, a predicate's bound alone where the store
/// counts its predicates, compares nothing: only the read spreads.
#[tokio::test]
async fn a_spread_compare_answers_as_one_thread_does() {
    // The compare whole, not zone by zone.
    let _zones = ForcedZones::set(false);
    let (_dir, stores) = spread_stores().await;
    let morsels = spread_morsels(MORSEL);
    for (label, store) in &stores {
        for (p, o, want) in [
            (Some("p0"), None, ROWS.div_ceil(3)),
            (None, Some("o7"), (ROWS - 7).div_ceil(50)),
            (Some("p0"), Some("o7"), (ROWS - 57).div_ceil(150)),
        ] {
            let probe = probe(p, o);
            let (p_term, o_term) = (p.map(iri), o.map(plain_literal));
            let view = matched_view(store, None, p_term.as_ref(), o_term.as_ref(), None).await;
            let compares = match view.view_statistics().rows.exact {
                Some(_) => vec![morsels],
                None => vec![morsels, morsels],
            };
            let mut rec = Recorder::start();
            let alone = {
                let _alone = ForcedSpread::set((MORSEL, 0));
                answers(store, &probe).await
            };
            assert_eq!(spreads(&mut rec), [0; 0], "{label} {p:?} {o:?}: no helper");
            let spread = {
                let _spread = ForcedSpread::set((MORSEL, 3));
                answers(store, &probe).await
            };
            assert_eq!(
                spreads(&mut rec),
                compares,
                "{label} {p:?} {o:?}: the count and the read spread, where they compare"
            );
            assert_eq!(alone.0, want, "{label} {p:?} {o:?}");
            assert_eq!(spread, alone, "{label} {p:?} {o:?}");
        }
    }
}

/// A compare spreads over every row once they fill its gate's morsels, and
/// stays on the caller's thread when they fall short of them: the typed
/// loop spreads from fewer morsels than the mask scan, which spreads from
/// fewer the more equalities it compares.
#[tokio::test]
async fn a_compare_spreads_from_its_gate() {
    let _zones = ForcedZones::set(false);
    let (_dir, stores) = spread_stores().await;
    for (label, store) in &stores {
        let two_gate = match label.starts_with("built") {
            true => TYPED_LOOP_MIN_MORSELS,
            false => mask_scan_min_morsels(2),
        };
        for (p, o, gate) in [
            // An object alone: a predicate's is counted by the store's counts.
            (None, Some("o7"), mask_scan_min_morsels(1)),
            (Some("p0"), Some("o7"), two_gate),
        ] {
            let probe = probe(p, o);
            // The widest morsels every row fills the gate's number of,
            // then morsels a row wider, which they fall short of.
            let filled = ROWS / gate;
            for (morsel, want) in [(filled, vec![spread_morsels(filled)]), (filled + 1, vec![])] {
                let _spread = ForcedSpread::set((morsel, 3));
                let mut rec = Recorder::start();
                store.count_probe(&probe).await.unwrap();
                assert_eq!(
                    spreads(&mut rec),
                    want,
                    "{label} {p:?} {o:?}, morsels of {morsel}"
                );
            }
        }
    }
}
