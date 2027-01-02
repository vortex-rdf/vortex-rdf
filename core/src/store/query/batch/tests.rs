use super::*;

/// The batch future (`count_many`) and the one-probe futures the
/// bindings spawn (`count_probe`, `probe_codes`, `probe_code_bounds`,
/// `probe_value_counts`) are `Send`, so a binding layer can spawn probes
/// onto its runtime's workers; so are a found probe and its reads
/// (`find_probe`), so it can find a probe in one place and read it in
/// another.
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
        let fut = store.find_probe(&probes[0]);
        assert_send(&fut);
        let fut = store.probe_code_bounds(&probes[0], QuadColumn::O);
        assert_send(&fut);
        let fut = store.probe_value_counts(&probes[0], QuadColumn::O);
        assert_send(&fut);
    }
    async fn check_found(store: &VortexRdfStore, probe: &Probe) {
        let mut found = store.find_probe(probe).await.expect("found");
        assert_send(&found);
        assert_send(&found.count());
        assert_send(&found.codes());
    }
    let _ = (check, check_found);
}

/// A probe's count and codes fall back to its general match where its
/// located run declines it, and an executor moves a future whole, so the
/// match's future is paid by every such read. It holds the larger of the
/// match's future and its keeps' with the view they run on, and its
/// locals: neither the future of keeps left waiting (`keep_many`), which
/// only `run_probe` takes, nor the view beside the match's future. Windowed,
/// it holds the larger of that and the window's future with the matched
/// view, which is not beside the match's future either.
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
    let windowed = size_of_val(&view.matched_probe(&probe, true));
    let window = size_of_val(&view.window_cutting(1, 10));
    assert!(
        windowed <= general.max(window + unkept) + locals,
        "{windowed} bytes: more than the kept match's {general}, or the \
         window's {window} and a view's {unkept}, and {locals} of locals"
    );
}
