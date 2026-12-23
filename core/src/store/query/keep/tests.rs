use super::*;

/// The keep futures are `Send`, so a binding layer can await a keep on
/// its runtime's workers.
#[test]
fn keep_futures_are_send() {
    fn assert_send<T: Send>(_: &T) {}
    fn check(view: &VortexRdfStore, keep: &Keep, keeps: &[(QuadColumn, Keep)]) {
        let fut = view.keep(QuadColumn::S, keep);
        assert_send(&fut);
        let fut = view.keep_many(keeps);
        assert_send(&fut);
    }
    let _ = check;
}
