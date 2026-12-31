//! The engine against a naive scan of the quads it was built from: every pattern shape, by terms and by codes,
//! on each way a store can be built, with windows, absent terms and the errors a caller can cause.

mod common;

use std::collections::BTreeSet;
use std::ops::Range;

use common::{
    Built, JAVA_LIMITS, Quad, as_refs, builds, filter_cases, filter_stores, in_base_order,
    patterns, probe, quads as make_quads, reference_filter, reference_quads, reference_ranges,
    reference_sections, reference_values_of_codes, reference_values_of_range, scan, term,
    typed_terms, write,
};
use vortex_rdf_core::{
    CodePattern, IndexType, LayoutStrategy, Probe, TermPredicate, ValueColumn, VortexRdfError,
};
use vortex_rdf_jni::engine::Store;
use vortex_rdf_jni::payload::{Limits, ROW_BYTES};

fn quads() -> Vec<Quad> {
    make_quads(400)
}

/// The code at `position` of a row [`Store::match_codes`] wrote.
fn code_at(row: &[u8; ROW_BYTES], position: usize) -> u64 {
    u64::from_ne_bytes(row.as_chunks::<8>().0[position])
}

#[test]
fn term_patterns_match_a_scan_on_every_layout() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    for built in builds() {
        let path = write(dir.path(), &built, &quads);
        for in_memory in [false, true] {
            let store = Store::open(&path, in_memory)
                .unwrap_or_else(|e| panic!("{}: open: {e}", built.name));
            let tag = format!("{} in_memory={in_memory}", built.name);
            assert_eq!(store.size(), quads.len() as u64, "{tag}: size");
            assert_eq!(
                store.has_dictionary(),
                built.layout == LayoutStrategy::Dictionary,
                "{tag}: dictionary"
            );
            // Every pattern counted in one batch and alone, each as a scan counts it; its rows are the
            // reference's, row for row (below), which are the scan's.
            let patterns = patterns(&quads);
            let probes: Vec<Probe> = patterns.iter().map(|p| probe(as_refs(p))).collect();
            let counts = store.count_many(probes.clone(), 8, None).unwrap();
            assert_eq!(counts.len(), patterns.len(), "{tag}: a count apiece");
            for ((pattern, probe), count) in patterns.iter().zip(&probes).zip(counts) {
                let want = scan(&quads, &as_refs(pattern));
                assert_eq!(count, want.len() as u64, "{tag} {pattern:?}: count");
                assert_eq!(
                    store.count(probe.clone(), None).unwrap(),
                    count,
                    "{tag} {pattern:?}: alone"
                );
            }
        }
    }
}

/// The per-term read the tests compare the packed transfer against is itself right: on every build, both
/// residencies and every pattern it gives the scan's rows, once each, in base order
/// ([`in_base_order`](common::in_base_order)) on a build without the copy index, which reads a pattern it serves
/// in its order.
#[test]
fn reference_reads_the_scan_on_every_build() {
    let quads = quads();
    // The oracle carries the hard spellings: an astral character only they hold.
    assert!(quads.iter().any(|q| q[2].contains('\u{10348}')));
    let dir = tempfile::tempdir().unwrap();
    let all = builds();
    assert_eq!(all.len(), 5, "five builds");
    for built in all {
        let path = write(dir.path(), &built, &quads);
        if built.name == "typed" {
            assert_eq!(Store::open(&path, false).unwrap().layout(), "typed-object");
        }
        for in_memory in [false, true] {
            for pattern in patterns(&quads) {
                let r = as_refs(&pattern);
                let want = scan(&quads, &r);
                let tag = format!("{} in_memory={in_memory} {pattern:?}", built.name);
                let rows = reference_quads(&path, in_memory, r);
                assert_eq!(rows.len(), want.len(), "{tag}: no duplicate rows");
                if built.indexes.contains(&IndexType::SecondaryByCopy) {
                    assert_eq!(rows.into_iter().collect::<BTreeSet<_>>(), want, "{tag}");
                } else {
                    assert_eq!(
                        rows,
                        in_base_order(&path, &built, want),
                        "{tag}: base order"
                    );
                }
            }
        }
    }
}

/// After a chunk the byte budget cut, the next one offers the rows that fit, growing back at most twofold a
/// chunk: rows of long literals followed by short ones never jump from a few rows a chunk to many.
#[test]
fn quads_reads_pace_chunks_by_the_last_fit() {
    let long = "x".repeat(200);
    let quads: Vec<Quad> = (0..40)
        .map(|i| format!("\"{long} {i}\""))
        .chain((0..400).map(|i| format!("\"{i}\"")))
        .enumerate()
        .map(|(i, o)| {
            [
                format!("<http://example.org/s{i:03}>"),
                "<http://example.org/p>".to_string(),
                o,
                String::new(),
            ]
        })
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let limits = Limits::new(1024, 2048, 512).unwrap();
    for (name, layout) in [
        ("dictionary", LayoutStrategy::Dictionary),
        ("default", LayoutStrategy::Default),
    ] {
        let built = Built {
            name,
            layout,
            indexes: vec![],
        };
        let store = Store::open(&write(dir.path(), &built, &quads), false).unwrap();
        let mut stream = store
            .term_stream(Probe::default(), 65_536, limits, None)
            .unwrap();
        let mut held = Vec::new();
        while let Some(payload) = stream.next_payload().unwrap() {
            held.push(payload.positions() / 4);
        }
        assert_eq!(held.iter().sum::<usize>(), quads.len(), "{name}");
        assert!(held[0] < 10, "{name}: long rows cut early: {held:?}");
        for pair in held.windows(2) {
            assert!(pair[1] <= 2 * pair[0], "{name}: {held:?}");
        }
        assert!(
            held.iter().any(|&n| n > 20),
            "{name}: short rows grow back: {held:?}"
        );
    }
}

#[test]
fn decode_payload_matches_decode() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    for built in builds()
        .into_iter()
        .filter(|b| b.layout == LayoutStrategy::Dictionary)
    {
        let path = write(dir.path(), &built, &quads);
        for in_memory in [false, true] {
            let store = Store::open(&path, in_memory).unwrap();
            let tag = format!("{} in_memory={in_memory}", built.name);
            let distinct: BTreeSet<&String> = quads.iter().flat_map(|q| q.iter()).collect();
            let mut codes: Vec<u64> = distinct
                .iter()
                .map(|t| store.encode(t).unwrap().unwrap())
                .collect();
            codes.extend([u64::MAX, codes[0], codes[3], codes[0]]);
            let check = |from: usize, payload: &vortex_rdf_jni::payload::Payload, n: usize| {
                for i in 0..n {
                    let want = store.decode_with(codes[from + i], str::to_owned).unwrap();
                    assert_eq!(
                        term(payload, i),
                        want.as_deref(),
                        "{tag}: code {}",
                        from + i
                    );
                }
            };
            let (payload, n) = store.decode_payload(&codes, JAVA_LIMITS).unwrap();
            assert_eq!(n, codes.len(), "{tag}: one call");
            check(0, &payload, n);
            let three = Limits::new(3, 16 << 20, 1 << 20).unwrap();
            let mut from = 0;
            while from < codes.len() {
                let (payload, n) = store.decode_payload(&codes[from..], three).unwrap();
                assert_eq!(n, 3.min(codes.len() - from), "{tag}: three a call");
                check(from, &payload, n);
                from += n;
            }
        }
    }
}

/// An in-memory store's dictionary answers `encode`, `decode`, `decode_many` and `ranges` in place: they answer on a
/// thread that is already inside a runtime, where blocking on the bindings' runtime would panic. Their answers are
/// those of the file-backed store, which still blocks on the runtime: each term's code and each code's term, a term
/// or code the dictionary lacks, the spellings a lookup tolerates, a malformed term's error and the kinds' ranges.
#[test]
fn in_memory_lookups_answer_in_place_as_the_file_does() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    for built in builds()
        .into_iter()
        .filter(|b| b.layout == LayoutStrategy::Dictionary)
    {
        let path = write(dir.path(), &built, &quads);
        let file = Store::open(&path, false).unwrap();
        let memory = Store::open(&path, true).unwrap();
        let tag = built.name;
        let distinct: BTreeSet<&str> = quads
            .iter()
            .flat_map(|q| q.iter())
            .map(String::as_str)
            .collect();
        let plain = distinct.iter().find(|t| t.starts_with("\"plain ")).unwrap();
        let tagged = distinct.iter().find(|t| t.ends_with("\"@en")).unwrap();
        // Another spelling of a stored term each: an IRI without its brackets, the default graph by name, a plain
        // literal typed `xsd:string`, a language tag in upper case.
        let tolerated = [
            "http://example.org/s1".to_string(),
            "default".to_string(),
            format!("{plain}^^<http://www.w3.org/2001/XMLSchema#string>"),
            format!("{}@EN", tagged.strip_suffix("@en").unwrap()),
        ];
        let mut spellings: Vec<&str> = distinct.iter().copied().collect();
        spellings.push("<http://example.org/absent>");
        spellings.extend(tolerated.iter().map(String::as_str));
        let encoded: Vec<Option<u64>> = spellings.iter().map(|t| file.encode(t).unwrap()).collect();
        let mut codes: Vec<u64> = (0..file.term_count().unwrap()).collect();
        codes.extend([
            u64::MAX,
            file.term_count().unwrap(),
            codes[3],
            codes[0],
            codes[3],
        ]);
        let decoded: Vec<Option<String>> = codes
            .iter()
            .map(|&c| file.decode_with(c, str::to_owned).unwrap())
            .collect();
        let malformed = file.encode("\"unterminated").unwrap_err().to_string();
        let ranges = file.ranges().unwrap();

        let inside = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        inside.block_on(async {
            for (term, want) in spellings.iter().zip(&encoded) {
                assert_eq!(memory.encode(term).unwrap(), *want, "{tag}: encode {term}");
            }
            for (&code, want) in codes.iter().zip(&decoded) {
                assert_eq!(
                    memory.decode_with(code, str::to_owned).unwrap(),
                    *want,
                    "{tag}: decode {code}"
                );
            }
            assert_eq!(
                memory.decode_many(&codes).unwrap(),
                decoded,
                "{tag}: decode_many"
            );
            assert_eq!(
                memory.decode_many(&[]).unwrap(),
                Vec::<Option<String>>::new(),
                "{tag}: no codes"
            );
            assert_eq!(
                memory.encode("\"unterminated").unwrap_err().to_string(),
                malformed,
                "{tag}: a malformed term"
            );
            assert_eq!(memory.ranges().unwrap(), ranges, "{tag}: ranges");
        });
        assert!(
            encoded.iter().filter(|c| c.is_some()).count() > 100,
            "{tag}: the terms were found"
        );
        assert!(
            encoded[encoded.len() - 4..].iter().all(Option::is_some),
            "{tag}: tolerated spellings"
        );
    }
}

/// `Store::filter_codes` answers every filter case over every code as core's dictionary answers it on the file,
/// from the file and from memory: the same passed and undecided codes, or the same refusal. Python's `filter_codes`
/// tests read two of these stores (`numbers` and `people`), so the Java tests, which replay these answers
/// (`filters.tsv`), hold the binding to Python's.
#[test]
fn filter_codes_answer_as_the_dictionary_does() {
    let dir = tempfile::tempdir().unwrap();
    for (built, quads) in filter_stores() {
        let path = write(dir.path(), &built, &quads);
        for in_memory in [false, true] {
            let store = Store::open(&path, in_memory).unwrap();
            let every: Vec<u64> = (0..store.term_count().unwrap()).collect();
            let (mut passing, mut refused) = (0, 0);
            for case in filter_cases() {
                let got = case
                    .predicate()
                    .map_err(|e| e.to_string())
                    .and_then(|predicate| {
                        let (passed, undecided) = store
                            .filter_codes(&predicate, &every)
                            .map_err(|e| e.to_string())?;
                        Ok((passed.to_vec(), undecided.to_vec()))
                    });
                let want = reference_filter(&path, false, &case, &every);
                assert_eq!(
                    got, want,
                    "{} (in memory: {in_memory}) {case:?}",
                    built.name
                );
                passing += usize::from(got.as_ref().is_ok_and(|(passed, _)| !passed.is_empty()));
                refused += usize::from(got.is_err());
            }
            assert!(
                passing >= 10 && refused >= 50,
                "{}: {passing} cases pass a code, {refused} are refused",
                built.name
            );
        }
    }
}

/// `Store::sections` and `Store::filter_ranges` answer as core's dictionary does on the same file, from the file and
/// from memory: the same section map and, for every filter case, the same passed and undecided code ranges, or the same
/// refusal. The typed terms' numbers below 10 are of two runs of codes.
#[test]
fn sections_and_filter_ranges_answer_as_the_dictionary_does() {
    let dir = tempfile::tempdir().unwrap();
    for (built, quads) in filter_stores().into_iter().chain([typed_terms()]) {
        let path = write(dir.path(), &built, &quads);
        for in_memory in [false, true] {
            let tag = format!("{} (in memory: {in_memory})", built.name);
            let store = Store::open(&path, in_memory).unwrap();
            assert_eq!(
                store.sections().unwrap(),
                &reference_sections(&path, in_memory),
                "{tag}"
            );
            let (mut passing, mut refused) = (0, 0);
            for case in filter_cases() {
                let got = case
                    .predicate()
                    .and_then(|predicate| store.filter_ranges(&predicate))
                    .map_err(|e| e.to_string());
                let want = reference_ranges(&path, in_memory, &case);
                assert_eq!(got, want, "{tag} {case:?}");
                passing += usize::from(got.as_ref().is_ok_and(|ranges| !ranges.passed.is_empty()));
                refused += usize::from(got.is_err());
            }
            assert!(
                passing >= 5 && refused >= 50,
                "{tag}: {passing} cases pass a range, {refused} are refused"
            );
            if built.name == "typed-terms" {
                let below_ten = TermPredicate::parse("num_lt", "10").unwrap();
                let ranges = store.filter_ranges(&below_ten).unwrap();
                assert_eq!(ranges.passed, [8..10, 13..16], "{tag}");
            }
        }
    }
}

/// The engine reads each value column as core's dictionary does, over every code as a range and over a list that
/// neither ascends nor is unique, read from the file and from memory, and refuses a code outside the dictionary and a
/// reversed range with its message.
#[test]
fn values_answer_as_the_dictionary_does() {
    // Each column beside the number of typed terms with a value in it.
    let columns = [
        (ValueColumn::Boolean, 2),
        (ValueColumn::Int, 5),
        (ValueColumn::Decimal, 3),
        (ValueColumn::Float, 1),
        (ValueColumn::Double, 1),
        (ValueColumn::Number, 1),
        (ValueColumn::Datetime, 2),
        (ValueColumn::Date, 3),
        (ValueColumn::TzOffset, 3),
    ];
    assert_eq!(columns.map(|(column, _)| column), ValueColumn::ALL);
    let dir = tempfile::tempdir().unwrap();
    let (built, quads) = typed_terms();
    let path = write(dir.path(), &built, &quads);
    for in_memory in [false, true] {
        let store = Store::open(&path, in_memory).unwrap();
        for (column, valued) in columns {
            let tag = format!("{column:?} (in memory: {in_memory})");
            let of_range = |codes: Range<u64>| {
                let got = store.values_of_range(column, codes.clone());
                let got = got.map_err(|e| e.to_string());
                let want = reference_values_of_range(&path, in_memory, column, codes);
                assert_eq!(got, want, "{tag}");
                got
            };
            let of_codes = |codes: &[u64]| {
                let got = store.values_of_codes(column, codes);
                let got = got.map_err(|e| e.to_string());
                let want = reference_values_of_codes(&path, in_memory, column, codes);
                assert_eq!(got, want, "{tag}");
                got
            };
            let every = of_range(0..54).unwrap().validity;
            assert_eq!((every.len(), every.true_count()), (54, valued), "{tag}");
            assert_eq!(of_range(54..54).unwrap().validity.len(), 0, "{tag}");
            let listed = of_codes(&[18, 14, 18, 19, 0]).unwrap();
            assert_eq!(listed.validity.len(), 5, "{tag}");

            let outside = "Invalid input: code 54 is outside the dictionary (54 terms)";
            assert_eq!(of_codes(&[54]).unwrap_err(), outside, "{tag}");
            assert_eq!(of_range(0..55).unwrap_err(), outside, "{tag}");
            let end = 3;
            assert_eq!(
                of_range(5..end).unwrap_err(),
                "Invalid input: the code range 5..3 ends before it starts",
                "{tag}"
            );
        }
    }
}

/// A missing file is an I/O error (the Java side raises `UncheckedIOException` for one); the default graph is
/// `""`, a free graph is `None`.
#[test]
fn a_missing_file_is_io_and_the_default_graph_is_spelled_empty() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.vortex");
    assert!(matches!(
        Store::open(missing.to_str().unwrap(), false),
        Err(VortexRdfError::Io(_))
    ));
    let store = Store::open(&write(dir.path(), &builds()[0], &quads), false).unwrap();
    let default_graph = quads.iter().filter(|q| q[3].is_empty()).count() as u64;
    assert!(default_graph > 0 && default_graph < quads.len() as u64);
    let probes = vec![probe([None, None, None, Some("")]), Probe::default()];
    let counts = store.count_many(probes, 1, None).unwrap();
    assert_eq!(counts, [default_graph, quads.len() as u64]);
}

#[test]
fn code_patterns_match_a_scan_on_dictionary_stores() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    for built in builds()
        .into_iter()
        .filter(|b| b.layout == LayoutStrategy::Dictionary)
    {
        let path = write(dir.path(), &built, &quads);
        for in_memory in [false, true] {
            let store = Store::open(&path, in_memory).unwrap();
            let tag = format!("{} in_memory={in_memory}", built.name);
            let terms = store.term_count().unwrap();
            let ranges = store.ranges().unwrap();
            let default_graph = store.encode("").unwrap();
            assert_eq!(
                ranges.default_graph, default_graph,
                "{tag}: default graph code"
            );
            // The kind ranges and the default graph's name tile the codes.
            let kinds: u64 = [&ranges.literals, &ranges.iris, &ranges.blanks]
                .iter()
                .map(|r| r.end - r.start)
                .sum();
            assert_eq!(
                kinds + u64::from(default_graph.is_some()),
                terms,
                "{tag}: ranges tile the dictionary"
            );

            // encode / decode round trip over every distinct stored term.
            let distinct: BTreeSet<&String> = quads.iter().flat_map(|q| q.iter()).collect();
            let codes: Vec<u64> = distinct
                .iter()
                .map(|t| {
                    store
                        .encode(t)
                        .unwrap()
                        .unwrap_or_else(|| panic!("{tag}: {t} has no code"))
                })
                .collect();
            let (decoded, n) = store.decode_payload(&codes, JAVA_LIMITS).unwrap();
            assert_eq!(n, codes.len(), "{tag}: one chunk");
            let strings = store.decode_many(&codes).unwrap();
            for (i, spelling) in distinct.iter().enumerate() {
                assert_eq!(
                    term(&decoded, i),
                    Some(spelling.as_str()),
                    "{tag}: round trip"
                );
                assert_eq!(
                    strings[i].as_deref(),
                    Some(spelling.as_str()),
                    "{tag}: a string apiece"
                );
            }
            assert_eq!(
                store
                    .decode_with(codes[0], str::to_owned)
                    .unwrap()
                    .as_deref(),
                Some(distinct.iter().next().unwrap().as_str())
            );
            assert_eq!(store.encode("<http://example.org/absent>").unwrap(), None);
            assert_eq!(store.decode_with(terms + 5, str::to_owned).unwrap(), None);

            for pattern in patterns(&quads) {
                let r = as_refs(&pattern);
                let want = scan(&quads, &r);
                // An absent term: a code past the dictionary.
                let code = |i: usize| r[i].map(|t| store.encode(t).unwrap().unwrap_or(terms + 7));
                let codes = Probe::from(CodePattern::new(code(0), code(1), code(2), code(3)));
                let tag = format!("{tag} {pattern:?}");
                assert_eq!(
                    store.count_many(vec![codes.clone()], 1, None).unwrap(),
                    [want.len() as u64],
                    "{tag}: count"
                );
                let spell = |row: &[u8; ROW_BYTES]| -> Quad {
                    std::array::from_fn(|i| {
                        let code = code_at(row, i);
                        store
                            .decode_with(code, str::to_owned)
                            .unwrap()
                            .expect("a stored code decodes")
                    })
                };
                let mut seen = BTreeSet::new();
                let mut all = Vec::new();
                let page = 5usize;
                let mut out = vec![[0u8; ROW_BYTES]; page];
                loop {
                    let window = codes.clone().window(all.len(), None);
                    let n = store.match_codes(window, &mut out, None).unwrap();
                    for row in &out[..n] {
                        let spelled = spell(row);
                        assert!(seen.insert(spelled.clone()), "{tag}: repeated row");
                        all.push(spelled);
                    }
                    if n < page {
                        break;
                    }
                }
                assert_eq!(seen, want, "{tag}: match_codes pages");
                // A probe's own limit under the rows `out` holds takes the fewer.
                let mut out = vec![[0u8; ROW_BYTES]; 8];
                let window = codes.clone().window(1, Some(2));
                let n = store.match_codes(window, &mut out, None).unwrap();
                let taken: Vec<Quad> = out[..n].iter().map(spell).collect();
                assert_eq!(
                    taken,
                    all.iter().skip(1).take(2).cloned().collect::<Vec<_>>(),
                    "{tag}: limit 2"
                );
            }
        }
    }
}

#[test]
fn code_patterns_that_cannot_match_are_empty_not_errors() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&write(dir.path(), &builds()[0], &quads), false).unwrap();
    // A literal's code in the subject position, a blank node's in the predicate position.
    let literal = store
        .encode(&quads.iter().find(|q| q[2].starts_with("\"plain")).unwrap()[2])
        .unwrap()
        .unwrap();
    let blank = store.encode("_:b0").unwrap().unwrap();
    let mut out = [[0u8; ROW_BYTES]; 2];
    for pattern in [
        CodePattern::new(Some(literal), None, None, None),
        CodePattern::new(None, Some(blank), None, None),
    ] {
        let probe = Probe::from(pattern);
        let count = store.count_many(vec![probe.clone()], 1, None).unwrap();
        assert_eq!(count, [0]);
        assert_eq!(store.match_codes(probe, &mut out, None).unwrap(), 0);
    }
}

/// A store without a dictionary refuses the calls that read codes: a code slot, a read of codes and the
/// dictionary's own calls. A count of every row reads no code, so it answers on every layout.
#[test]
fn a_store_without_a_dictionary_refuses_code_calls_only() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&write(dir.path(), &builds()[3], &quads), false).unwrap();
    assert!(!store.has_dictionary());
    assert_eq!(store.layout(), "default");
    let mut out = [[0u8; ROW_BYTES]; 2];
    let bound = Probe::from(CodePattern::new(Some(0), None, None, None));
    for result in [
        store.term_count().map(|_| ()),
        store.encode("<http://example.org/s1>").map(|_| ()),
        store.count_many(vec![bound], 1, None).map(|_| ()),
        store
            .match_codes(Probe::default(), &mut out, None)
            .map(|_| ()),
        store.decode_payload(&[0], JAVA_LIMITS).map(|_| ()),
        store.filter_codes(&TermPredicate::IsIri, &[0]).map(|_| ()),
        store.sections().map(|_| ()),
        store.filter_ranges(&TermPredicate::IsIri).map(|_| ()),
        store.values_of_codes(ValueColumn::Int, &[0]).map(|_| ()),
        store.values_of_range(ValueColumn::Int, 0..1).map(|_| ()),
    ] {
        let error = result.unwrap_err().to_string();
        assert!(error.contains("no term dictionary"), "{error}");
    }
    assert_eq!(
        store.count_many(vec![Probe::default()], 1, None).unwrap(),
        [quads.len() as u64]
    );
}

#[test]
fn indexes_and_layout_are_reported() {
    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    let all = builds();
    let plain = Store::open(&write(dir.path(), &all[0], &quads), false).unwrap();
    assert_eq!(
        (plain.layout().as_str(), plain.indexes()),
        ("dictionary", vec![])
    );
    let copy = Store::open(&write(dir.path(), &all[1], &quads), false).unwrap();
    assert_eq!(copy.indexes(), vec!["secondary-by-copy".to_string()]);
    let reference = Store::open(&write(dir.path(), &all[2], &quads), false).unwrap();
    assert_eq!(
        reference.indexes(),
        vec!["secondary-by-reference".to_string()]
    );
}

/// A probe's statistics are core's `probe_statistics` of the probe, its rows and distinct-count hints: on every build,
/// both residencies, every pattern, and each pattern windowed and, on a Dictionary build, kept. A Dictionary build
/// counts the subjects and objects of a view that binds the predicate alone: exactly while its rows count an exact
/// number, every quad of the predicate (the copy index's one run, say), otherwise bounded by the predicate's own
/// counts. A layout without codes counts none.
#[test]
fn view_statistics_are_cores_for_every_probe() {
    use vortex_rdf_core::{DistinctCountHint, Keep, QuadColumn, RowCountHint};

    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    // The first stored quad's predicate, bound alone: every quad of it, its distinct subjects and objects.
    let p = quads[0][1].clone();
    let with_p: Vec<&Quad> = quads.iter().filter(|q| q[1] == p).collect();
    let distinct = |i: usize| with_p.iter().map(|q| &q[i]).collect::<BTreeSet<_>>().len();
    for built in builds() {
        let path = write(dir.path(), &built, &quads);
        let dictionary = built.layout == LayoutStrategy::Dictionary;
        for in_memory in [false, true] {
            let store = Store::open(&path, in_memory).unwrap();
            let tag = format!("{} in_memory={in_memory}", built.name);
            let mut probes = Vec::new();
            for pattern in patterns(&quads) {
                let plain = probe(as_refs(&pattern));
                let mut windowed = plain.clone();
                (windowed.offset, windowed.limit) = (1, Some(3));
                probes.extend([plain.clone(), windowed]);
                if dictionary {
                    probes.push(plain.keep(QuadColumn::O, Keep::Range(0, 40)));
                }
            }
            for probe in probes {
                let stats = store.view_statistics(probe.clone(), None).unwrap();
                assert_eq!(
                    (stats.rows, stats.distinct_counts),
                    common::reference_statistics(&path, in_memory, &probe),
                    "{tag} {probe:?}"
                );
            }
            // The predicate alone: hints that bound the true counts, a distinct count for the subjects and objects
            // of a Dictionary build only, and exact ones where the copy index serves the predicate as a run.
            let stats = store
                .view_statistics(probe([None, Some(p.as_str()), None, None]), None)
                .unwrap();
            let rows = stats.rows;
            assert!(
                rows.upper_bound >= with_p.len() && rows.exact.is_none_or(|n| n == with_p.len()),
                "{tag}: rows {rows:?}, {} quads",
                with_p.len()
            );
            for (i, hint) in stats.distinct_counts.iter().enumerate() {
                match (dictionary && (i == 0 || i == 2), hint) {
                    (true, Some(hint)) => assert!(
                        hint.upper_bound >= distinct(i)
                            && hint.exact.is_none_or(|n| n == distinct(i)),
                        "{tag}: position {i}: {hint:?}, {} distinct",
                        distinct(i)
                    ),
                    (false, None) => {}
                    (_, hint) => panic!("{tag}: position {i}: {hint:?}"),
                }
            }
            if !dictionary {
                continue;
            }
            // A Dictionary build: rows that count an exact number are every quad of the predicate, and its distinct
            // subjects and objects count exactly too; otherwise the predicate's own counts bound all three. The copy
            // index serves the predicate as one run, exact.
            let (rows_want, hint): (_, fn(usize) -> DistinctCountHint) = match rows.exact {
                Some(_) => (RowCountHint::exact(with_p.len()), DistinctCountHint::exact),
                None => (
                    RowCountHint::at_most(with_p.len()),
                    DistinctCountHint::at_most,
                ),
            };
            assert_eq!(rows, rows_want, "{tag}: rows");
            assert_eq!(
                stats.distinct_counts,
                [Some(hint(distinct(0))), None, Some(hint(distinct(2))), None],
                "{tag}: distinct counts"
            );
            if built.name == "copy" {
                assert!(rows.exact.is_some(), "{tag}: one run");
            }
        }
    }
}

/// A keep only a pass over the rows answers waits, as Rust's `keep` leaves it: on the build with no index, both
/// residencies, a keep on one object of the first quad's predicate leaves the predicate's quads as the bound of the
/// rows, which count no exact number, and its distinct subjects and objects as theirs. A window runs the waiting keep
/// to its last row and counts what it keeps.
#[test]
fn a_keep_only_a_pass_answers_waits_and_bounds_the_rows() {
    use vortex_rdf_core::{DistinctCountHint, Keep, QuadColumn, RowCountHint};

    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    let [_, p, o, _] = quads[0].clone();
    let with_p: Vec<&Quad> = quads.iter().filter(|q| q[1] == p).collect();
    let distinct = |i: usize| with_p.iter().map(|q| &q[i]).collect::<BTreeSet<_>>().len();
    let built = builds()
        .into_iter()
        .find(|b| b.name == "dictionary")
        .unwrap();
    let path = write(dir.path(), &built, &quads);
    for in_memory in [false, true] {
        let store = Store::open(&path, in_memory).unwrap();
        let o = store.encode(&o).unwrap().expect("a stored object");
        let kept = probe([None, Some(p.as_str()), None, None]).keep(QuadColumn::O, Keep::set([o]));
        let count = store.count(kept.clone(), None).unwrap() as usize;
        assert!(
            (1..with_p.len()).contains(&count),
            "in_memory={in_memory}: {count} of {} quads",
            with_p.len()
        );
        let stats = store.view_statistics(kept.clone(), None).unwrap();
        assert_eq!(
            (stats.rows, stats.distinct_counts),
            (
                RowCountHint::at_most(with_p.len()),
                [
                    Some(DistinctCountHint::at_most(distinct(0))),
                    None,
                    Some(DistinctCountHint::at_most(distinct(2))),
                    None,
                ]
            ),
            "in_memory={in_memory}"
        );
        let windowed = store
            .view_statistics(kept.window(0, Some(1)), None)
            .unwrap();
        assert_eq!(
            windowed.rows,
            RowCountHint::exact(1),
            "in_memory={in_memory}: windowed"
        );
    }
}

/// A Dictionary file written without the optional per-predicate counts (core's fixture of one) has no distinct
/// counts, and its row-count hints are core's.
#[test]
fn a_file_without_predicate_counts_has_no_distinct_counts() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../core/src/tests/fixtures/store-dictionary-without-counts.vortex"
    );
    for in_memory in [false, true] {
        let store = Store::open(path, in_memory).unwrap();
        assert_eq!(store.layout(), "dictionary");
        let p = reference_quads(path, in_memory, [None; 4])[0][1].clone();
        for probe in [
            Probe::default(),
            probe([None, Some(p.as_str()), None, None]),
        ] {
            let stats = store.view_statistics(probe.clone(), None).unwrap();
            assert_eq!(
                stats.distinct_counts, [None; 4],
                "in_memory={in_memory} {probe:?}"
            );
            assert_eq!(
                (stats.rows, stats.distinct_counts),
                common::reference_statistics(path, in_memory, &probe),
                "in_memory={in_memory} {probe:?}"
            );
        }
    }
}

/// Statistics cross JNI as ten longs: the rows' exact count (`-1` for none) and bound, then each position's
/// distinct-count hint the same way, `-1` twice for none; a count past `long` is `Long.MAX_VALUE`.
#[test]
fn statistics_cross_as_ten_longs() {
    use vortex_rdf_core::{DistinctCountHint, RowCountHint};
    use vortex_rdf_jni::engine::statistics_longs;

    assert_eq!(
        statistics_longs(
            RowCountHint::exact(7),
            [
                Some(DistinctCountHint::exact(3)),
                None,
                Some(DistinctCountHint::at_most(5)),
                None
            ]
        ),
        [7, 7, 3, 3, -1, -1, -1, 5, -1, -1]
    );
    assert_eq!(
        statistics_longs(RowCountHint::at_most(usize::MAX), [None; 4]),
        [-1, i64::MAX, -1, -1, -1, -1, -1, -1, -1, -1]
    );
}

/// A probe's code bounds and value counts of a column are those of the rows `match_codes` reads of it: on every
/// build with a dictionary, both residencies, every pattern and each position.
#[test]
fn code_bounds_and_value_counts_are_the_rows() {
    use std::collections::BTreeMap;

    use vortex_rdf_core::QuadColumn;

    let quads = quads();
    let dir = tempfile::tempdir().unwrap();
    for built in builds() {
        if built.layout != LayoutStrategy::Dictionary {
            continue;
        }
        let path = write(dir.path(), &built, &quads);
        for in_memory in [false, true] {
            let store = Store::open(&path, in_memory).unwrap();
            let mut rows = vec![[0u8; ROW_BYTES]; quads.len()];
            for pattern in patterns(&quads) {
                let probe = probe(as_refs(&pattern));
                let len = store.match_codes(probe.clone(), &mut rows, None).unwrap();
                for (position, column) in QuadColumn::ALL.into_iter().enumerate() {
                    let tag = format!(
                        "{} in_memory={in_memory} {pattern:?} {column:?}",
                        built.name
                    );
                    let mut want: BTreeMap<u64, u64> = BTreeMap::new();
                    for row in &rows[..len] {
                        *want.entry(code_at(row, position)).or_default() += 1;
                    }
                    let bounds = want.keys().next().copied().zip(want.keys().last().copied());
                    assert_eq!(
                        store.code_bounds(probe.clone(), column, None).unwrap(),
                        bounds,
                        "{tag}: bounds"
                    );
                    let (codes, counts) = store.value_counts(probe.clone(), column, None).unwrap();
                    let got: Vec<(u64, u64)> =
                        codes.iter().copied().zip(counts.iter().copied()).collect();
                    assert_eq!(codes.len(), counts.len(), "{tag}: a count a code");
                    assert_eq!(got, want.into_iter().collect::<Vec<_>>(), "{tag}: counts");
                }
            }
        }
    }
}
