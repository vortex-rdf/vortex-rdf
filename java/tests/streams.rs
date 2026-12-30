//! The native term and code streams against the per-term reference read (which tests/engine.rs holds to a naive
//! scan of the quads the stores were built from, in base order but a pattern the copy index serves in its order),
//! row for row, on every build, chunk size and payload limit; the empty stream of a pattern no quad can match, the
//! errors a caller can cause, and a stream that outlives its store's handle.

mod common;

use common::{
    JAVA_LIMITS, Quad, as_refs, builds, drain, in_base_order, patterns, probe, quads as make_quads,
    reference_quads, scan, write,
};
use vortex_rdf_core::blocking::Token;
use vortex_rdf_core::{CodePattern, LayoutStrategy, Probe, VortexRdfError};
use vortex_rdf_jni::engine::Store;
use vortex_rdf_jni::payload::{Limits, ROW_BYTES};
use vortex_rdf_jni::streams::{CodeStream, TermStream};

fn quads() -> Vec<Quad> {
    make_quads(400)
}

/// Every row a code stream writes, `rows` at a time, as its four codes.
fn drain_codes(mut stream: CodeStream, rows: usize) -> Vec<[u64; 4]> {
    let mut out = vec![[0u8; ROW_BYTES]; rows];
    let mut codes = Vec::new();
    loop {
        let n = stream.next(&mut out).unwrap();
        assert!(n <= rows);
        if n == 0 {
            break;
        }
        for row in &out[..n] {
            codes.push(std::array::from_fn(|i| {
                u64::from_ne_bytes(row.as_chunks::<8>().0[i])
            }));
        }
    }
    assert_eq!(
        stream.next(&mut out).unwrap(),
        0,
        "an ended stream stays ended"
    );
    codes
}

#[test]
fn term_streams_yield_the_match_in_read_order() {
    // Chunks of the Java side's limits, and cut to one row or seven, every term over 16 or 64 bytes crossing on
    // its own.
    let every_limits = [
        JAVA_LIMITS,
        Limits::new(1, 64, 16).unwrap(),
        Limits::new(7, 256, 64).unwrap(),
    ];
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    for built in builds() {
        let path = write(dir.path(), &built, &quads);
        for in_memory in [false, true] {
            let store = Store::open(&path, in_memory).unwrap();
            for pattern in patterns(&quads) {
                let r = as_refs(&pattern);
                let want = reference_quads(&path, in_memory, r);
                for limits in every_limits {
                    let tag = format!(
                        "{} in_memory={in_memory} {pattern:?} {limits:?}",
                        built.name
                    );
                    // Read whole, then sent a payload at a time.
                    let (whole, rows) = store.quads(&probe(r), limits).unwrap();
                    assert_eq!(rows, want.len(), "{tag} whole rows");
                    assert_eq!(drain(whole, limits), want, "{tag} whole");
                    for batch_rows in [1, 7, 65_536] {
                        // One row a chunk is a pull per row: small matches hold the case.
                        if batch_rows == 1 && want.len() > 64 {
                            continue;
                        }
                        let stream = store
                            .term_stream(probe(r), batch_rows, limits, None)
                            .unwrap();
                        assert_eq!(drain(stream, limits), want, "{tag} batch {batch_rows}");
                    }
                }
            }
        }
    }
}

#[test]
fn code_streams_yield_the_match_in_read_order() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    for built in builds()
        .into_iter()
        .filter(|b| b.layout == LayoutStrategy::Dictionary)
    {
        let path = write(dir.path(), &built, &quads);
        for in_memory in [false, true] {
            let store = Store::open(&path, in_memory).unwrap();
            let terms = store.term_count().unwrap();
            for pattern in patterns(&quads) {
                let r = as_refs(&pattern);
                let want = reference_quads(&path, in_memory, r);
                // An absent term: a code past the dictionary.
                let code = |i: usize| r[i].map(|t| store.encode(t).unwrap().unwrap_or(terms + 7));
                let codes = Probe::from(CodePattern::new(code(0), code(1), code(2), code(3)));
                for batch_rows in [7, 65_536] {
                    for rows in [1, 5, 4_096] {
                        let tag = format!(
                            "{} in_memory={in_memory} {pattern:?} batch {batch_rows} out {rows}",
                            built.name
                        );
                        let stream = store.code_stream(codes.clone(), batch_rows, None).unwrap();
                        let spelled: Vec<Quad> = drain_codes(stream, rows)
                            .iter()
                            .map(|codes| {
                                codes.map(|c| {
                                    store
                                        .decode_with(c, str::to_owned)
                                        .unwrap()
                                        .expect("a stored code decodes")
                                })
                            })
                            .collect();
                        assert_eq!(spelled, want, "{tag}");
                    }
                }
            }
        }
    }
}

#[test]
fn code_streams_of_impossible_codes_are_empty() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&write(dir.path(), &builds()[0], &quads), false).unwrap();
    let literal = store
        .encode(&quads.iter().find(|q| q[2].starts_with("\"plain")).unwrap()[2])
        .unwrap()
        .unwrap();
    let past = store.term_count().unwrap() + 5;
    for pattern in [
        CodePattern::new(Some(literal), None, None, None),
        CodePattern::new(None, None, Some(past), None),
    ] {
        let mut stream = store.code_stream(Probe::from(pattern), 7, None).unwrap();
        let mut out = [[0u8; ROW_BYTES]; 4];
        assert_eq!(stream.next(&mut out).unwrap(), 0, "{pattern:?}");
    }
}

#[test]
fn streams_refuse_what_their_store_cannot_serve() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    let flat = Store::open(&write(dir.path(), &builds()[3], &quads), false).unwrap();
    let error = flat
        .code_stream(Probe::default(), 7, None)
        .err()
        .expect("no code stream without a dictionary")
        .to_string();
    assert!(error.contains("no term dictionary"), "{error}");
    let store = Store::open(&write(dir.path(), &builds()[0], &quads), false).unwrap();
    assert!(
        store
            .term_stream(Probe::default(), 0, JAVA_LIMITS, None)
            .is_err()
    );
    assert!(store.code_stream(Probe::default(), 0, None).is_err());
}

#[test]
fn streams_outlive_their_store_handle() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    for built in builds() {
        let path = write(dir.path(), &built, &quads);
        let want = in_base_order(&path, &built, scan(&quads, &[None; 4]));
        let store = Store::open(&path, false).unwrap();
        let terms = store
            .term_stream(Probe::default(), 64, JAVA_LIMITS, None)
            .unwrap();
        let codes = (built.layout == LayoutStrategy::Dictionary)
            .then(|| store.code_stream(Probe::default(), 64, None).unwrap());
        drop(store);
        assert_eq!(drain(terms, JAVA_LIMITS), want, "{}", built.name);
        if let Some(codes) = codes {
            let reader = Store::open(&path, false).unwrap();
            let spelled: Vec<Quad> = drain_codes(codes, 100)
                .iter()
                .map(|codes| codes.map(|c| reader.decode_with(c, str::to_owned).unwrap().unwrap()))
                .collect();
            assert_eq!(spelled, want, "{} codes", built.name);
        }
    }
}

#[test]
fn streams_can_cross_threads() {
    fn send<T: Send>() {}
    send::<TermStream>();
    send::<CodeStream>();
}

/// A token cancelled before a read refuses it: the read answers `Cancelled` and reads nothing.
#[test]
fn a_cancelled_token_refuses_every_raced_read() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    let path = write(dir.path(), &builds()[0], &quads);
    let token = Token::new();
    token.cancel();
    for in_memory in [false, true] {
        let store = Store::open(&path, in_memory).unwrap();
        let all = Probe::default;
        let mut out = [[0u8; ROW_BYTES]; 4];
        let cancelled =
            |read: vortex_rdf_core::Result<bool>| matches!(read, Err(VortexRdfError::Cancelled));
        assert!(cancelled(store.count(all(), Some(&token)).map(|_| true)));
        assert!(cancelled(
            store
                .count_many(vec![all(); 3], 2, Some(&token))
                .map(|_| true)
        ));
        let terms = store.term_stream(all(), 7, JAVA_LIMITS, Some(&token));
        assert!(cancelled(terms.map(|_| true)));
        assert!(cancelled(
            store.code_stream(all(), 7, Some(&token)).map(|_| true)
        ));
        assert!(cancelled(
            store
                .match_codes(all(), &mut out, Some(&token))
                .map(|_| true)
        ));
    }
}

/// A cancel lands at a stream's next pull of a chunk: the stream answers `Cancelled` there, dropping what it read
/// from, and is spent after.
#[test]
fn a_cancel_ends_a_stream_at_its_next_chunk() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    let path = write(dir.path(), &builds()[0], &quads);
    for in_memory in [false, true] {
        let store = Store::open(&path, in_memory).unwrap();
        let token = Token::new();
        let terms = store.term_stream(Probe::default(), 1, JAVA_LIMITS, Some(&token));
        let mut terms = terms.unwrap();
        let mut codes = store
            .code_stream(Probe::default(), 1, Some(&token))
            .unwrap();
        let mut out = [[0u8; ROW_BYTES]; 4];
        assert!(terms.next_payload().unwrap().is_some());
        assert_eq!(codes.next(&mut out).unwrap(), 1);
        token.cancel();
        assert!(matches!(
            terms.next_payload(),
            Err(VortexRdfError::Cancelled)
        ));
        assert!(matches!(
            codes.next(&mut out),
            Err(VortexRdfError::Cancelled)
        ));
        let spent = "a cancelled stream is spent";
        assert!(terms.next_payload().unwrap().is_none(), "{spent}");
        assert_eq!(codes.next(&mut out).unwrap(), 0, "{spent}");
    }
}

/// A cancel lands while a term stream spells a chunk it already holds: with the match in one chunk sent a row per
/// payload, the payload after the cancel answers `Cancelled` rather than one spelled unraced, and the stream is spent
/// after, the chunk it held dropped.
#[test]
fn a_cancel_lands_while_a_held_chunk_is_spelled() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    let path = write(dir.path(), &builds()[0], &quads);
    for in_memory in [false, true] {
        let store = Store::open(&path, in_memory).unwrap();
        let token = Token::new();
        let one_row = Limits::new(1, 64, 16).unwrap();
        let mut terms = store
            .term_stream(Probe::default(), 65_536, one_row, Some(&token))
            .unwrap();
        assert!(terms.next_payload().unwrap().is_some());
        token.cancel();
        assert!(matches!(
            terms.next_payload(),
            Err(VortexRdfError::Cancelled)
        ));
        assert!(
            terms.next_payload().unwrap().is_none(),
            "a cancelled stream is spent"
        );
    }
}
