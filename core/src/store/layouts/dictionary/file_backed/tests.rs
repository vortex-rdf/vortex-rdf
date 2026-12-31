mod values;

use super::fixtures::{native_over, windowed_handle};
use super::*;
use crate::store::layouts::dictionary::order::cmp_terms;
use futures::FutureExt as _;
use vortex_array::arrays::VarBinViewArray;

/// The public handle on `fbd`, which shares its window cache.
fn reader(fbd: &FileBackedDict) -> crate::DictReader {
    super::super::handles::DictAccess::FileBacked(fbd.clone()).reader()
}

/// A window's first and last term are answered from the bounds alone, an
/// interior term rebuilds exactly one window, and a term between two
/// windows, below the first or past the last reads no leaf at all.
#[tokio::test]
async fn window_search_reads_one_window_at_most() {
    let (fbd, terms) = windowed_handle(600, 100).await;
    for w in 0..6 {
        let (before, asked) = (fbd.debug_windows_rebuilt(), fbd.debug_windows_requested());
        assert_eq!(
            fbd.encode_exact(&terms[w * 100]).await.unwrap(),
            Some((w * 100) as TermCode)
        );
        assert_eq!(
            fbd.encode_exact(&terms[w * 100 + 99]).await.unwrap(),
            Some((w * 100 + 99) as TermCode)
        );
        assert_eq!(fbd.debug_windows_rebuilt(), before, "window {w}'s edges");
        assert_eq!(fbd.debug_windows_requested(), asked, "window {w}'s edges");
        assert_eq!(
            fbd.encode_exact(&terms[w * 100 + 37]).await.unwrap(),
            Some((w * 100 + 37) as TermCode)
        );
        assert_eq!(
            fbd.debug_windows_rebuilt(),
            before + 1,
            "window {w}'s interior"
        );
        assert_eq!(
            fbd.debug_windows_requested(),
            asked + 1,
            "window {w}'s interior"
        );
    }
    // All six windows are cached here, so a stray read would be a hit that
    // moves no rebuild count: the request count is what pins "no leaf".
    let (before, asked) = (fbd.debug_windows_rebuilt(), fbd.debug_windows_requested());
    let between = format!("{}~", terms[99]);
    assert_eq!(fbd.encode_exact(&between).await.unwrap(), None);
    assert_eq!(fbd.lower_bound(&between).await.unwrap(), 100);
    // Terms of sections the dictionary lacks, before its IRIs and after.
    assert_eq!(fbd.encode_exact("").await.unwrap(), None);
    assert_eq!(fbd.lower_bound("").await.unwrap(), 0);
    assert_eq!(fbd.encode_exact("\"a\"").await.unwrap(), None);
    assert_eq!(fbd.lower_bound("\"a\"").await.unwrap(), 0);
    assert_eq!(fbd.encode_exact("~").await.unwrap(), None);
    assert_eq!(fbd.lower_bound("~").await.unwrap(), 600);
    // An IRI below the first, and one above the last.
    assert_eq!(fbd.encode_exact("<a>").await.unwrap(), None);
    assert_eq!(fbd.lower_bound("<a>").await.unwrap(), 0);
    assert_eq!(fbd.encode_exact("<z>").await.unwrap(), None);
    assert_eq!(fbd.lower_bound("<z>").await.unwrap(), 600);
    assert_eq!(fbd.debug_windows_rebuilt(), before);
    assert_eq!(fbd.debug_windows_requested(), asked);
    let inside = format!("{}~", terms[150]);
    assert_eq!(fbd.lower_bound(&inside).await.unwrap(), 151);
    assert_eq!(fbd.debug_windows_requested(), asked + 1);
}

/// A decode rebuilds only the windows holding its codes.
#[tokio::test]
async fn decode_rebuilds_only_the_windows_holding_codes() {
    let (fbd, terms) = windowed_handle(600, 100).await;
    let codes = [105u64, 150, 199, 401, 450];
    let before = fbd.debug_windows_rebuilt();
    let got = fbd.decode_many(&codes).await.unwrap();
    assert_eq!(fbd.debug_windows_rebuilt(), before + 2);
    for (code, term) in codes.iter().zip(&got) {
        assert_eq!(&**term, terms[*code as usize].as_str());
    }
    assert!(matches!(
        fbd.decode_many(&[600]).await,
        Err(VortexRdfError::Deserialization(_))
    ));
}

/// Probes inside one window rebuild it once: a repeated term, another
/// term of the window and a lower bound inside it read the same window.
#[tokio::test]
async fn probes_of_one_window_rebuild_it_once() {
    let (fbd, terms) = windowed_handle(600, 100).await;
    let before = fbd.debug_windows_rebuilt();
    for _ in 0..3 {
        assert_eq!(fbd.encode_exact(&terms[137]).await.unwrap(), Some(137));
    }
    assert_eq!(fbd.debug_windows_rebuilt() - before, 1);
    assert_eq!(fbd.encode_exact(&terms[142]).await.unwrap(), Some(142));
    let inside = format!("{}~", terms[150]);
    assert_eq!(fbd.lower_bound(&inside).await.unwrap(), 151);
    assert_eq!(fbd.debug_windows_rebuilt() - before, 1);

    fbd.debug_clear_cache();
    assert_eq!(fbd.encode_exact(&terms[137]).await.unwrap(), Some(137));
    assert_eq!(fbd.debug_windows_rebuilt() - before, 2);
}

/// Repeated decodes of the same codes rebuild their windows once, through
/// both decode entry points.
#[tokio::test]
async fn repeated_decodes_rebuild_once() {
    let (fbd, terms) = windowed_handle(600, 100).await;
    let codes = [105u64, 150, 199, 401, 450];
    let before = fbd.debug_windows_rebuilt();
    for _ in 0..3 {
        let got = fbd.decode_many(&codes).await.unwrap();
        for (code, term) in codes.iter().zip(&got) {
            assert_eq!(&**term, terms[*code as usize].as_str());
        }
    }
    assert_eq!(fbd.debug_windows_rebuilt() - before, 2);
    let any = reader(&fbd)
        .decode_many(&[450, 105, 450, 9999])
        .await
        .unwrap();
    assert_eq!(any[0].as_deref(), Some(terms[450].as_str()));
    assert_eq!(any[1].as_deref(), Some(terms[105].as_str()));
    assert_eq!(any[3], None);
    assert_eq!(fbd.debug_windows_rebuilt() - before, 2);
}

/// A cached window's 32-bit code offsets are the leaf's own bytes: a
/// fresh rebuild of the same leaf has its offsets at the address the
/// cached chunk's offsets sit at.
#[tokio::test]
async fn cached_windows_view_their_leafs_offsets() {
    use vortex_array::arrays::PrimitiveArray;
    use vortex_fsst::{FSST, FSSTArraySlotsExt as _};

    let (fbd, _) = windowed_handle(600, 100).await;
    for w in [0, 2, 5] {
        let chunk = fbd.0.window_chunk(w).await.unwrap();
        let leaf = fetch_flat(&fbd.0.windows[w].layout, &fbd.0.source, &VORTEX_SESSION)
            .await
            .unwrap();
        let fsst = leaf.try_downcast::<FSST>().expect("an FSST leaf");
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let stored = fsst
            .codes_offsets()
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)
            .unwrap();
        assert_eq!(
            chunk.offsets_addr(),
            Some(stored.as_slice::<i32>().as_ptr() as usize),
            "window {w}"
        );
    }
}

/// Windows holding terms of widely varying lengths resolve every probe,
/// positional read and batch, however the codes are ordered.
#[tokio::test]
async fn windows_of_widely_varying_term_lengths_resolve() {
    let terms = crate::tests::widely_varying_terms();
    let n = terms.len();
    for window in [n, 6] {
        let (native, d) = native_over(&terms, window).await;
        let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
        for (i, term) in terms.iter().enumerate() {
            assert_eq!(fbd.encode_exact(term).await.unwrap(), Some(i as TermCode));
            assert_eq!(fbd.lower_bound(term).await.unwrap(), i as TermCode);
        }
        let past_the_longest = format!("{}~", terms[9]);
        assert_eq!(fbd.encode_exact(&past_the_longest).await.unwrap(), None);
        assert_eq!(
            fbd.lower_bound(&past_the_longest).await.unwrap(),
            d.lower_bound(&past_the_longest)
        );
        // Ascending codes decode short, long and short terms through one
        // cursor per window.
        let codes: Vec<TermCode> = (0..n as TermCode).collect();
        let decoded = fbd.decode_many(&codes).await.unwrap();
        assert!(decoded.iter().zip(&terms).all(|(got, want)| &**got == want));
        // Any order, repeats included.
        let scattered: Vec<TermCode> = [9, 0, 5, 9, 15, 2, 1, 5, 7, 12, 3, 9].into();
        let got = reader(&fbd).decode_many(&scattered).await.unwrap();
        for (code, term) in scattered.iter().zip(&got) {
            assert_eq!(term.as_deref(), Some(terms[*code as usize].as_str()));
        }
    }
}

/// Six spellings, in windows of two, of which a store this crate writes
/// holds only the default graph's empty one and the plain forms: an IRI
/// with a space and an upper-case language tag come from elsewhere.
fn stored_spellings() -> Vec<String> {
    [
        "",
        "\"y\"",
        "\"x\"@EN",
        "<http://ex/a b>",
        "<http://ex/c>",
        "_:b0",
    ]
    .map(String::from)
    .to_vec()
}

/// `decode_terms_with` reads a file-backed dictionary's spellings as they
/// are stored, window by window: no IRI or language tag is checked or
/// normalized again. Out-of-range positions are visited first, then the
/// windows in order, so the default graph's code in window 0 ends the
/// visits before windows 1 and 2.
#[tokio::test]
async fn decode_terms_with_reads_stored_spellings_window_by_window() {
    use oxrdf::{BlankNode, Literal, NamedNode, Term};

    let (native, _) = native_over(&stored_spellings(), 2).await;
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    let reader = reader(&fbd);

    let codes = [4, 3, 2, 99, 1, 5];
    let mut terms = vec![None; codes.len()];
    let mut visits = [0usize; 6];
    reader
        .decode_terms_with(&codes, |i, term| {
            visits[i] += 1;
            terms[i] = term;
        })
        .await
        .unwrap();
    assert_eq!(visits, [1; 6]);
    assert_eq!(
        terms,
        [
            Some(Term::from(NamedNode::new_unchecked("http://ex/c"))),
            Some(Term::from(NamedNode::new_unchecked("http://ex/a b"))),
            Some(Term::from(Literal::new_language_tagged_literal_unchecked(
                "x", "EN"
            ))),
            None,
            Some(Term::from(Literal::new_simple_literal("y"))),
            Some(Term::from(BlankNode::new_unchecked("b0"))),
        ]
    );

    let codes = [5, 0, 99, 3];
    let mut visits = [0usize; 4];
    let result = reader
        .decode_terms_with(&codes, |i, _| visits[i] += 1)
        .await;
    assert!(
        matches!(result, Err(VortexRdfError::InvalidInput(_))),
        "{result:?}"
    );
    assert_eq!(visits, [0, 0, 1, 0]);
}

/// A spelling's failure is `decode_terms_with`'s error even when a later
/// window's read then fails: window 0 is served from the cache and fails
/// on the default graph's code, and window 2's read fails after it.
#[tokio::test]
async fn decode_terms_with_reports_a_spelling_failure_before_a_later_failed_read() {
    let (native, _) = native_over(&stored_spellings(), 2).await;
    let fail = Arc::new(AtomicBool::new(false));
    let fbd = FileBackedDict::open_with_failing_reads(&native, Arc::clone(&fail))
        .await
        .unwrap()
        .unwrap();
    fbd.decode_many(&[1]).await.unwrap();
    fail.store(true, std::sync::atomic::Ordering::Relaxed);
    fbd.decode_many(&[1]).await.expect("window 0 is cached");
    assert!(
        fbd.decode_many(&[5]).await.is_err(),
        "window 2's read fails"
    );

    let result = reader(&fbd).decode_terms_with(&[0, 5], |_, _| {}).await;
    assert!(
        matches!(result, Err(VortexRdfError::InvalidInput(_))),
        "{result:?}"
    );
}

/// The visitor delivers each position once, in any order with repeats and
/// out-of-range codes, reading each window holding a code once: the
/// out-of-range positions first, then window by window, each window's
/// positions in input order.
#[tokio::test]
async fn decode_many_with_visits_each_position_once_across_windows() {
    let (fbd, terms) = windowed_handle(600, 100).await;
    let codes: [TermCode; 12] = [450, 5, 450, 105, 9999, 5, 599, 0, 105, 600, 450, u64::MAX];
    let mut got = vec![None; codes.len()];
    let mut visits = vec![0usize; codes.len()];
    let mut order = Vec::new();
    let before = fbd.debug_windows_rebuilt();
    fbd.decode_many_with(&codes, |i, term| {
        visits[i] += 1;
        order.push(i);
        got[i] = term.map(str::to_owned);
    })
    .await
    .unwrap();
    // Windows 0, 1, 4 and 5 hold codes.
    assert_eq!(fbd.debug_windows_rebuilt() - before, 4);
    assert!(visits.iter().all(|&n| n == 1), "{visits:?}");
    // Out of range: 4, 9, 11. Window 0: 1, 5, 7; 1: 3, 8; 4: 0, 2, 10; 5: 6.
    assert_eq!(order, [4, 9, 11, 1, 5, 7, 3, 8, 0, 2, 10, 6]);
    let want: Vec<Option<String>> = codes
        .iter()
        .map(|&code| terms.get(code as usize).cloned())
        .collect();
    assert_eq!(got, want);
    assert_eq!(reader(&fbd).decode_many(&codes).await.unwrap(), want);

    // Inside one window (4): the out-of-range position, then input order,
    // the window asked for once.
    let codes: [TermCode; 5] = [450, 405, 9999, 450, 499];
    let mut order = Vec::new();
    let mut got = vec![None; codes.len()];
    let before = fbd.debug_windows_requested();
    fbd.decode_many_with(&codes, |i, term| {
        order.push(i);
        got[i] = term.map(str::to_owned);
    })
    .await
    .unwrap();
    assert_eq!(fbd.debug_windows_requested() - before, 1);
    assert_eq!(order, [2, 0, 1, 3, 4]);
    let want: Vec<Option<String>> = codes
        .iter()
        .map(|&code| terms.get(code as usize).cloned())
        .collect();
    assert_eq!(got, want);
}

/// A decode whose windows are all cached reads them in place, with no read
/// in flight, and visits as a decode that reads them does: out-of-range
/// positions first, then window by window in input order. One that misses a
/// window reads it, each window asked for once either way.
#[tokio::test]
async fn a_decode_of_cached_windows_reads_them_in_place() {
    use crate::observe::{Event, Recorder};
    let (fbd, terms) = windowed_handle(600, 100).await;
    let codes: [TermCode; 7] = [450, 5, 105, 9999, 599, 5, 405];
    let decode = |codes: &[TermCode]| {
        let mut visits = Vec::new();
        fbd.decode_many_with(codes, |i, term| visits.push((i, term.map(str::to_owned))))
            .now_or_never()
            .expect("a mapped file's reads complete on their first poll")
            .unwrap();
        visits
    };
    let want: Vec<(usize, Option<String>)> = [3, 1, 5, 2, 0, 6, 4]
        .into_iter()
        .map(|i| (i, terms.get(codes[i] as usize).cloned()))
        .collect();
    let mut rec = Recorder::start();
    let asked = fbd.debug_windows_requested();
    // Windows 0, 1, 4 and 5, none cached yet: read.
    assert_eq!(decode(&codes), want);
    assert_eq!(rec.take_count(&Event::CachedWindowsRead(4)), 0);
    assert_eq!(fbd.debug_windows_requested() - asked, 4);
    // All cached now: read in place, each asked for once.
    assert_eq!(decode(&codes), want);
    assert_eq!(rec.take_count(&Event::CachedWindowsRead(4)), 1);
    assert_eq!(fbd.debug_windows_requested() - asked, 8);
    // One window, cached: in place too.
    assert_eq!(
        decode(&[499, 9999, 450]),
        [
            (1, None),
            (0, Some(terms[499].clone())),
            (2, Some(terms[450].clone()))
        ]
    );
    assert_eq!(rec.take_count(&Event::CachedWindowsRead(1)), 1);
    // One window of four evicted: the decode reads it, the others from the
    // cache, each asked for once.
    fbd.debug_evict(4);
    let (rebuilt, asked) = (fbd.debug_windows_rebuilt(), fbd.debug_windows_requested());
    assert_eq!(decode(&codes), want);
    assert_eq!(rec.take_count(&Event::CachedWindowsRead(4)), 0);
    assert_eq!(fbd.debug_windows_rebuilt() - rebuilt, 1);
    assert_eq!(fbd.debug_windows_requested() - asked, 4);
}

/// A batch decode reads every term into one scratch buffer, however many
/// windows it reads and whether the cache holds them or not: it allocates
/// one buffer. So does a decode of ascending codes.
#[tokio::test]
async fn a_batch_decode_allocates_one_scratch_across_windows() {
    use crate::observe::{Event, Recorder};
    let (fbd, terms) = windowed_handle(600, 100).await;
    // Windows 0, 1, 4 and 5.
    let codes: [TermCode; 6] = [450, 5, 105, 599, 5, 405];
    let want: Vec<Option<String>> = codes
        .iter()
        .map(|&code| terms.get(code as usize).cloned())
        .collect();
    let mut rec = Recorder::start();
    for round in ["read", "cached"] {
        let mut got = vec![None; codes.len()];
        fbd.decode_many_with(&codes, |i, term| got[i] = term.map(str::to_owned))
            .await
            .unwrap();
        assert_eq!(got, want, "{round}");
        assert_eq!(
            rec.take_count(&Event::ScratchGrown { fresh: true }),
            1,
            "{round}"
        );
    }
    let ascending: [TermCode; 5] = [5, 105, 405, 450, 599];
    let got = fbd.decode_many(&ascending).await.unwrap();
    let want: Vec<&str> = ascending
        .iter()
        .map(|&c| terms[c as usize].as_str())
        .collect();
    assert_eq!(got.iter().map(|t| &**t).collect::<Vec<_>>(), want);
    assert_eq!(rec.take_count(&Event::ScratchGrown { fresh: true }), 1);
}

/// A code list that is not strictly ascending is an error, however far
/// the last code is in range: `[700, 800, 5]` once passed the last-code
/// check and then looped on a run of nothing, `[150, 50]` underflowed
/// `code - window.start`.
#[tokio::test]
async fn unsorted_code_lists_are_errors_not_loops() {
    let (fbd, terms) = windowed_handle(600, 100).await;
    for codes in [
        vec![700u64, 800, 5],
        vec![150, 50],
        vec![5, 5],
        vec![0, 450, 449],
        vec![599, 0],
    ] {
        assert!(
            matches!(
                fbd.decode_many(&codes).await,
                Err(VortexRdfError::InvalidInput(_))
            ),
            "{codes:?}"
        );
    }
    // Ascending, unique and in range still decodes, window edges included.
    let codes = [0u64, 99, 100, 599];
    let got = fbd.decode_many(&codes).await.unwrap();
    for (code, term) in codes.iter().zip(&got) {
        assert_eq!(&**term, terms[*code as usize].as_str());
    }
    assert!(fbd.decode_many(&[]).await.unwrap().is_empty());
}

/// A lookup decompresses the same terms, and the starts of the same long
/// texts, whether the dictionary is resident or left in the file: both find
/// the window by its bounds, then search its inner terms alike, one at a
/// time and in a batch, cold and once the window's search samples are held.
#[tokio::test]
async fn lookups_decompress_alike_on_either_residency() {
    use crate::observe::{Event, Recorder};
    type Spell = fn(&str) -> String;
    let iri = |at: &str| format!("<http://example.org/term/{at}>");
    let text = |at: &str| format!("\"{at} {}\"@en", "of a long text ".repeat(40));
    let cases: [(Spell, usize, usize); 3] =
        [(iri, 4096, 256), (iri, 8192, 2048), (text, 4096, 2048)];
    for (spell, n, window) in cases {
        let terms: Vec<String> = (0..n).map(|i| spell(&format!("{i:04}"))).collect();
        let (native, d) = native_over(&terms, window).await;
        let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
        let absent = ["0255x", "1000x", "!", "zzz"].map(spell);
        let probes: Vec<&str> = terms.iter().chain(&absent).map(String::as_str).collect();
        let mut rec = Recorder::start();
        // The terms read whole, then those read by their starts.
        let mut decompressed = || {
            let starts = rec.count(&Event::TermStartDecompressed);
            (rec.take_count(&Event::TermDecompressed), starts)
        };
        for pass in ["cold", "warm"] {
            for probe in &probes {
                let resident = d.encode_exact(probe);
                let read_resident = decompressed();
                assert_eq!(fbd.encode_exact(probe).await.unwrap(), resident, "{probe}");
                assert_eq!(
                    decompressed(),
                    read_resident,
                    "{pass} encode {probe}, windows of {window}"
                );
                // A long text is read whole where it is found, and only there.
                let (whole, _) = read_resident;
                assert!(
                    probe.starts_with('<') || whole <= usize::from(resident.is_some()),
                    "{pass} encode {probe}: {whole} whole"
                );
                let resident = d.lower_bound(probe);
                let read_resident = decompressed();
                assert_eq!(fbd.lower_bound(probe).await.unwrap(), resident);
                assert_eq!(
                    decompressed(),
                    read_resident,
                    "{pass} lower_bound {probe}, windows of {window}"
                );
            }
        }
        for batch in [&probes[..], &probes[100..140], &probes[n - 6..]] {
            let resident = d.encode_many(batch).unwrap();
            let read_resident = decompressed();
            assert_eq!(fbd.encode_many(batch).await.unwrap(), resident);
            assert_eq!(
                decompressed(),
                read_resident,
                "a batch of {}, windows of {window}",
                batch.len()
            );
        }
    }
}

/// Searches that cross windows — lower bounds, prefix ranges, the kind
/// ranges and predicates over candidate codes — answer exactly like the
/// resident dictionary they were written from, over terms of every kind:
/// window boundaries fall inside the literal and IRI runs, and each change
/// of kind falls inside a window.
#[tokio::test]
async fn window_searches_match_the_resident_dictionary() {
    let mut terms: Vec<String> = vec![String::new()];
    terms.extend((0..150).map(|i| format!("\"lit {i:03}\"")));
    terms.extend((0..30).map(|i| format!("\"lit {i:03}\"@en")));
    terms.extend(
        (0..30).map(|i| format!("\"{}\"^^<http://www.w3.org/2001/XMLSchema#integer>", i * 10)),
    );
    terms.extend((0..300).map(|i| format!("<http://example.org/iri/{i:04}>")));
    terms.extend((0..80).map(|i| format!("_:b{i:03}")));
    terms.sort_by(|a, b| cmp_terms(a, b));
    terms.dedup();
    assert_eq!(terms.len(), 591);
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let d = TermDictionary::compress_windowed(plain, 100).unwrap();
    let native = crate::tests::open_native_bytes(crate::tests::write_dict_only_store(&d).await);
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    assert_eq!(fbd.debug_window_count(), 6);

    assert_eq!(fbd.kind_ranges().clone(), *d.kind_ranges());
    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    let sparse: Vec<TermCode> = all.iter().copied().step_by(7).collect();
    let mut probes: Vec<String> = [
        "",
        "\"",
        "\"lit 1",
        "<",
        "<http://example.org/iri/00",
        "_:",
        "_:b0",
        "~",
    ]
    .map(String::from)
    .into();
    for term in &terms {
        probes.push(term.clone());
        probes.push(format!("{term} "));
        probes.push(term.strip_suffix('>').unwrap_or(term).to_owned());
    }
    for probe in &probes {
        assert_eq!(
            fbd.lower_bound(probe).await.unwrap(),
            d.lower_bound(probe),
            "lower_bound {probe:?}"
        );
        // A prefix inside a literal is refused, alike.
        assert_eq!(
            fbd.prefix_range(probe).await.map_err(|e| e.to_string()),
            d.prefix_range(probe).map_err(|e| e.to_string()),
            "prefix_range {probe:?}"
        );
    }
    for (kind, arg) in [
        ("is_literal", ""),
        ("is_iri", ""),
        ("is_blank", ""),
        ("str_prefix", "lit 1"),
        ("lang", "en"),
        ("datatype", "http://www.w3.org/2001/XMLSchema#integer"),
        ("num_lt", "95"),
    ] {
        let predicate = TermPredicate::parse(kind, arg).unwrap();
        for codes in [&all, &sparse] {
            assert_eq!(
                fbd.filter_codes(&predicate, codes).await.unwrap(),
                d.filter_codes(&predicate, codes).unwrap(),
                "filter_codes {kind} {arg:?}"
            );
        }
    }
}

/// A candidate evaluation rebuilds only the windows holding the codes it
/// must read.
#[tokio::test]
async fn filter_codes_rebuilds_only_candidate_windows() {
    let (fbd, _) = windowed_handle(600, 100).await;
    let (before, asked) = (fbd.debug_windows_rebuilt(), fbd.debug_windows_requested());
    // An IRI is a text only under `STR()`; a `contains` reads it, where a
    // prefix is a code range (below).
    let predicate = TermPredicate::parse_with(
        "contains",
        "\"term/01\"",
        &super::super::predicates::TextOptions {
            as_str: true,
            ..Default::default()
        },
    )
    .unwrap();
    let (passed, undecided) = fbd
        .filter_codes(&predicate, &[105, 150, 450])
        .await
        .unwrap();
    assert_eq!(fbd.debug_windows_rebuilt(), before + 2);
    assert_eq!(fbd.debug_windows_requested(), asked + 2);
    assert_eq!(passed.as_slice(), &[105, 150]);
    assert!(undecided.is_empty());

    // The two windows are cached: the request count, which a hit moves as
    // a miss does, is what pins that the next two steps read nothing.
    // A kind test is decided by the kind ranges: nothing is read.
    let (before, asked) = (fbd.debug_windows_rebuilt(), fbd.debug_windows_requested());
    let is_iri = TermPredicate::parse("is_iri", "").unwrap();
    let (passed, undecided) = fbd.filter_codes(&is_iri, &[105, 150, 450]).await.unwrap();
    assert_eq!(fbd.debug_windows_rebuilt(), before);
    assert_eq!(fbd.debug_windows_requested(), asked);
    assert_eq!(passed.as_slice(), &[105, 150, 450]);
    assert!(undecided.is_empty());

    // Without `STR()` an IRI has no text: its kind fails it, nothing is read.
    let (before, asked) = (fbd.debug_windows_rebuilt(), fbd.debug_windows_requested());
    let plain = TermPredicate::parse("str_prefix", "http://example.org/term/01").unwrap();
    let (passed, undecided) = fbd.filter_codes(&plain, &[105, 150, 450]).await.unwrap();
    assert_eq!(fbd.debug_windows_rebuilt(), before);
    assert_eq!(fbd.debug_windows_requested(), asked);
    assert!(passed.is_empty() && undecided.is_empty());
}

/// Over bracketed IRIs a `STR()` prefix (`str_prefix`, or `strstarts` with
/// a plain string) decides the IRI candidates by its code range: nothing is
/// read when both bounds are windows' first terms, and only the bounds'
/// window when they fall inside one, not the candidates' windows.
#[tokio::test]
async fn an_iri_prefix_under_str_is_a_code_range() {
    use super::super::predicates::TextOptions;

    let (fbd, _) = windowed_handle(600, 100).await;
    assert!(fbd.bracketed_iris());
    let options = TextOptions {
        as_str: true,
        ..Default::default()
    };
    for (kind, arg) in [
        ("str_prefix", "http://example.org/term/01"),
        ("strstarts", "\"http://example.org/term/01\""),
    ] {
        let predicate = TermPredicate::parse_with(kind, arg, &options).unwrap();
        let (before, asked) = (fbd.debug_windows_rebuilt(), fbd.debug_windows_requested());
        let (passed, undecided) = fbd
            .filter_codes(&predicate, &[105, 150, 450])
            .await
            .unwrap();
        // `<…/term/01` and `<…/term/02` lead windows 1 and 2.
        assert_eq!(fbd.debug_windows_requested(), asked, "{kind}");
        assert_eq!(fbd.debug_windows_rebuilt(), before, "{kind}");
        assert_eq!(passed.as_slice(), &[105, 150], "{kind}");
        assert!(undecided.is_empty(), "{kind}");
    }
    // `<…/term/015` and `<…/term/016` both fall inside window 1.
    let predicate =
        TermPredicate::parse_with("str_prefix", "http://example.org/term/015", &options).unwrap();
    let (before, asked) = (fbd.debug_windows_rebuilt(), fbd.debug_windows_requested());
    let (passed, undecided) = fbd
        .filter_codes(&predicate, &[105, 150, 155, 450])
        .await
        .unwrap();
    assert_eq!(fbd.debug_windows_requested(), asked + 2);
    assert_eq!(fbd.debug_windows_rebuilt(), before + 1);
    assert_eq!(passed.as_slice(), &[150, 155]);
    assert!(undecided.is_empty());
}

/// The code range stands in for reading the IRIs only over bracketed ones:
/// claimed over an IRI that does not close, a prefix passes it by its
/// spelling where reading it leaves it undecided. A prefix holding a `>`,
/// a case wrapper and a tagged constant still read. Both residencies agree,
/// the file-backed one taking the claim from the descriptor it was written
/// with.
#[tokio::test]
async fn the_iri_range_stands_in_only_for_bracketed_iris() {
    use super::super::predicates::{CaseMap, TextOptions};

    let terms: Vec<String> = ["<a", "<ab>", "<b>"].map(String::from).into();
    let (honest_native, honest) = native_over(&terms, 2).await;
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let mut claimed = TermDictionary::compress_windowed(plain, 2).unwrap();
    assert!(!honest.bracketed_iris() && !claimed.bracketed_iris());
    claimed.claim_bracketed_iris(true);
    let claimed_native =
        crate::tests::open_native_bytes(crate::tests::write_dict_only_store(&claimed).await);
    let honest_fbd = FileBackedDict::open(&honest_native).await.unwrap().unwrap();
    let claimed_fbd = FileBackedDict::open(&claimed_native)
        .await
        .unwrap()
        .unwrap();
    assert!(!honest_fbd.bracketed_iris() && claimed_fbd.bracketed_iris());

    // `(passed, undecided)`: what reading the three terms gives, and what a
    // prefix decided by its range gives over them.
    type Verdicts<'a> = (&'a [TermCode], &'a [TermCode]);
    let all: [TermCode; 3] = [0, 1, 2];
    let read: Verdicts = (&[1], &[0]);
    let cases: [(&str, &str, Option<CaseMap>, Verdicts, Verdicts); 5] = [
        ("str_prefix", "a", None, (&[0, 1], &[]), read),
        ("strstarts", "\"a\"", None, (&[0, 1], &[]), read),
        ("str_prefix", "ab>", None, (&[], &[0]), (&[], &[0])),
        ("str_prefix", "a", Some(CaseMap::Lower), read, read),
        ("strstarts", "\"a\"@en", None, (&[], &[0]), (&[], &[0])),
    ];
    for (kind, arg, case, claimed_want, honest_want) in cases {
        let options = TextOptions {
            as_str: true,
            case,
            ..Default::default()
        };
        let predicate = TermPredicate::parse_with(kind, arg, &options).unwrap();
        let why = format!("{kind} {arg:?} {case:?}");
        for (got, want, residency) in [
            (
                claimed.filter_codes(&predicate, &all).unwrap(),
                claimed_want,
                "claimed, resident",
            ),
            (
                claimed_fbd.filter_codes(&predicate, &all).await.unwrap(),
                claimed_want,
                "claimed, file-backed",
            ),
            (
                honest.filter_codes(&predicate, &all).unwrap(),
                honest_want,
                "honest, resident",
            ),
            (
                honest_fbd.filter_codes(&predicate, &all).await.unwrap(),
                honest_want,
                "honest, file-backed",
            ),
        ] {
            assert_eq!(
                (got.0.as_slice(), got.1.as_slice()),
                want,
                "{why}: {residency}"
            );
        }
    }
}

/// A candidate list that is not ascending, unique and inside the
/// dictionary is refused before any window is read.
#[tokio::test]
async fn filter_codes_refuses_bad_candidates_before_reading() {
    let (fbd, _) = windowed_handle(600, 100).await;
    let (before, asked) = (fbd.debug_windows_rebuilt(), fbd.debug_windows_requested());
    let predicate = TermPredicate::parse("str_prefix", "http://").unwrap();
    for codes in [
        vec![700u64, 800, 5],
        vec![150, 50],
        vec![5, 5],
        vec![0, 600],
    ] {
        assert!(
            matches!(
                fbd.filter_codes(&predicate, &codes).await,
                Err(VortexRdfError::InvalidInput(_))
            ),
            "{codes:?}"
        );
    }
    assert_eq!(fbd.debug_windows_rebuilt(), before);
    assert_eq!(fbd.debug_windows_requested(), asked);
}

/// Spellings no writer of this crate produces — a lone `<`, a `<` and a
/// multi-byte character with no closing `>`, a bare `_`, `_:` or `"` — in
/// a foreign file's dictionary: every string kind reads them without
/// panicking and passes none. One in the IRI or blank-node range fails
/// unless the text is `STR()`, where it is undecided; a `_` between the
/// ranges and a `"` that is no literal are undecided throughout. Both
/// residencies agree.
#[tokio::test]
async fn filter_codes_survives_foreign_spellings() {
    use super::super::predicates::{CaseMap, TextOptions};

    let mut terms: Vec<String> = [
        "\"",
        "\"a\"",
        "<",
        "<é",
        "<http://ex.org/a>",
        "_",
        "_:",
        "_:b0",
    ]
    .map(String::from)
    .into();
    terms.sort_by(|a, b| cmp_terms(a, b));
    let code = |spelling: &str| terms.iter().position(|t| t == spelling).unwrap() as TermCode;
    let plain = VarBinViewArray::from_iter_str(terms.iter().map(String::as_str));
    let d = TermDictionary::compress_windowed(plain, 3).unwrap();
    let native = crate::tests::open_native_bytes(crate::tests::write_dict_only_store(&d).await);
    let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
    assert_eq!(fbd.debug_window_count(), 3);
    assert_eq!(fbd.kind_ranges().clone(), *d.kind_ranges());

    let all: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    let (quote, lt, lt_e, underscore, blank) =
        (code("\""), code("<"), code("<é"), code("_"), code("_:"));
    let foreign = [quote, lt, lt_e, underscore, blank];
    for (kind, arg) in [
        ("str_prefix", ""),
        ("str_prefix", "a"),
        ("contains", "\"\""),
        ("contains", "\"a\""),
        ("strstarts", "\"\""),
        ("strends", "\"a\"@en"),
    ] {
        for (as_str, case) in [
            (false, None),
            (true, None),
            (false, Some(CaseMap::Lower)),
            (true, Some(CaseMap::Upper)),
        ] {
            let options = TextOptions {
                as_str,
                case,
                ..Default::default()
            };
            let predicate = TermPredicate::parse_with(kind, arg, &options).unwrap();
            let (passed, undecided) = fbd.filter_codes(&predicate, &all).await.unwrap();
            assert_eq!(
                (passed.clone(), undecided.clone()),
                d.filter_codes(&predicate, &all).unwrap(),
                "{kind} {arg:?} {options:?}: residencies"
            );
            let undecided_foreign: &[TermCode] = if as_str {
                &foreign
            } else {
                &[quote, underscore]
            };
            for term in foreign {
                let why = format!("{kind} {arg:?} {options:?} on {:?}", terms[term as usize]);
                assert!(!passed.as_slice().contains(&term), "{why}: passed");
                assert_eq!(
                    undecided.as_slice().contains(&term),
                    undecided_foreign.contains(&term),
                    "{why}: undecided"
                );
            }
        }
    }
    // The well-formed terms beside them are still decided.
    let literal = TermPredicate::parse("str_prefix", "a").unwrap();
    let (passed, _) = fbd.filter_codes(&literal, &all).await.unwrap();
    assert_eq!(passed.as_slice(), &[code("\"a\"")]);
    let iri = TermPredicate::parse_with(
        "str_prefix",
        "http",
        &TextOptions {
            as_str: true,
            ..Default::default()
        },
    )
    .unwrap();
    let (passed, _) = fbd.filter_codes(&iri, &all).await.unwrap();
    assert_eq!(passed.as_slice(), &[code("<http://ex.org/a>")]);
}

/// Lookups answer as a plain bisection of the sorted terms does, on either
/// residency, in a first pass, which makes the search samples (a batch
/// first), and again once they are made, at the window
/// sizes where the samples' arithmetic changes: none (2, 3 and 513 rows),
/// one at the last row inside (514), one with rows after it (515, 1,025),
/// two (1,026) and a full window (65,536), each dictionary ending in a
/// shorter window, one with samples of its own where it can hold any. A
/// third of the terms are too long for every sample to keep its spelling.
/// Probed: every term of the small windows, and around each sample and bound
/// of the full ones with a spread between, each beside a spelling just past
/// it, with spellings past both ends; and batches, sorted with repeats and
/// absent spellings, as dense and as sparse as either side of the gallop
/// crossover (about 22.6 rows a needle), and a sample apart.
#[tokio::test]
async fn lookups_answer_as_bisection_at_every_window_size() {
    let spelled = |i: usize| {
        let pad = if i.is_multiple_of(3) {
            150 + i % 50
        } else {
            i % 7
        };
        format!("<http://example.org/term/{i:06}{}>", "-".repeat(pad))
    };
    // Spelled just past term `i`, before term `i + 1`.
    let past = |i: usize| format!("<http://example.org/term/{i:06}x>");
    for (window, n) in [
        (2, 7),
        (3, 11),
        (513, 2 * 513 + 514),
        (514, 2 * 514 + 513),
        (515, 2 * 515 + 514),
        (1_025, 2 * 1_025 + 1_024),
        (1_026, 1_026 + 515),
        (65_536, 65_536 + 1_026),
    ] {
        let terms: Vec<String> = (0..n).map(spelled).collect();
        let (native, d) = native_over(&terms, window).await;
        let fbd = FileBackedDict::open(&native).await.unwrap().unwrap();
        let probed = |i: usize| {
            n <= 4_000 || matches!(i % 512, 0..=2 | 510..) || i + 3 >= n || i.is_multiple_of(97)
        };
        let mut probes = vec![
            "<http://example.org/a>".to_owned(),
            "<http://example.org/zzz>".to_owned(),
        ];
        for i in (0..n).filter(|&i| probed(i)) {
            probes.extend([terms[i].clone(), past(i)]);
        }
        let found = |probe: &str| {
            let rank = terms.partition_point(|t| t.as_str() < probe);
            (terms.get(rank).map(String::as_str) == Some(probe)).then(|| d.code_at(rank))
        };
        let bound = |probe: &str| d.code_at(terms.partition_point(|t| t.as_str() < probe));
        let absent: Vec<String> = (0..n).map(past).collect();
        let mut batches: Vec<Vec<&str>> = [16, 32, 512]
            .iter()
            .map(|&step| {
                (0..n)
                    .step_by(step)
                    .flat_map(|i| [terms[i].as_str(), terms[i].as_str(), absent[i].as_str()])
                    .collect()
            })
            .collect();
        batches.push(probes.iter().map(String::as_str).collect());
        for pass in ["first", "again"] {
            for batch in &batches {
                let want: Vec<Option<TermCode>> = batch.iter().map(|p| found(p)).collect();
                let case = format!("{pass}: a batch of {} in windows of {window}", batch.len());
                assert_eq!(d.encode_many(batch).unwrap(), want, "{case}");
                assert_eq!(fbd.encode_many(batch).await.unwrap(), want, "{case}");
            }
            for probe in &probes {
                let case = format!("{pass}: {probe} in windows of {window}");
                assert_eq!(d.encode_exact(probe), found(probe), "{case}");
                assert_eq!(
                    fbd.encode_exact(probe).await.unwrap(),
                    found(probe),
                    "{case}"
                );
                assert_eq!(d.lower_bound(probe), bound(probe), "{case}");
                assert_eq!(
                    fbd.lower_bound(probe).await.unwrap(),
                    bound(probe),
                    "{case}"
                );
            }
        }
    }
}
