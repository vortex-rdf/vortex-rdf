//! The Dictionary layout on files: the residency axis (a dictionary left in
//! its serialized child, probed by point reads, versus lifted resident) and
//! the native container round-trips of the dictionary child.

use super::*;
use crate::io::container::{self, DICT_COMPONENT_NAME};
use crate::store::layouts::dictionary::FileBackedDict;
use crate::store::layouts::dictionary::order::cmp_terms;
use vortex_layout::layouts::zoned::Zoned;

// ─── File-backed dictionary ────────────────────────────────────────────

/// A dictionary reader's reads are `Send`, so a binding layer can await
/// one on its runtime's workers.
#[test]
fn dictionary_reads_are_send() {
    fn assert_send<T: Send>(_: &T) {}
    fn check(reader: &crate::store::DictReader, predicate: &TermPredicate) {
        assert_send(&reader.filter_codes(predicate, &[]));
        assert_send(&reader.filter_ranges(predicate));
        assert_send(&reader.encode(""));
        assert_send(&reader.encode_many(&[]));
        assert_send(&reader.lower_bound(""));
        assert_send(&reader.prefix_range(""));
        assert_send(&reader.decode(0));
        assert_send(&reader.decode_many(&[]));
        assert_send(&reader.values_of_codes(crate::ValueColumn::Int, &[]));
        assert_send(&reader.values_of_range(crate::ValueColumn::Int, 0..0));
    }
    let _ = check;
}

/// A file-backed dictionary's shared reads equal the resident open's, whole
/// and index-served: each chunk's distinct codes resolve through one
/// dictionary scan into shared strings, and the chunk decodes against them.
#[tokio::test]
async fn test_file_backed_dictionary_shared_quads_match_resident() {
    let (_dir, path) = write_store_file(
        modular_quads(64, 3, 4),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let fb = VortexRdfStore::from_file(&path).await.unwrap();
    assert!(fb.dict_reader().unwrap().is_file_backed());

    let p0 = iri("p0");
    for (tag, a, b) in [
        ("full", resident.clone(), fb.clone()),
        (
            "served",
            matched_view(&resident, None, Some(&p0), None, None).await,
            matched_view(&fb, None, Some(&p0), None, None).await,
        ),
    ] {
        let want = assert_shared_matches_quads(&a, &format!("resident {tag}")).await;
        let got = assert_shared_matches_quads(&b, &format!("file-backed {tag}")).await;
        assert_eq!(got, want, "{tag}");
    }
}

/// A file store (mapped, its dictionary left in the file) must answer every
/// pattern family identically to the whole-store load of the same file. Hands
/// back the temp dir guard with both opens for further probes.
async fn assert_file_backed_matches_resident(
    indexes: Indexes,
    tag: &str,
) -> (tempfile::TempDir, VortexRdfStore, VortexRdfStore) {
    let quads = dictionary_test_quads();
    let (dir, path) = write_store_file(quads.clone(), LayoutStrategy::Dictionary, indexes).await;

    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let fb = VortexRdfStore::from_file(&path).await.unwrap();

    // A file open must actually stay file-backed: the written child's shape
    // is window-searchable, so it never falls back to the resident arm.
    let fb_reader = fb.dict_reader().expect(tag);
    assert!(fb_reader.is_file_backed(), "{tag}");
    assert!(
        !resident.dict_reader().expect(tag).is_file_backed(),
        "{tag}"
    );
    // Residency is observable through the sync dictionary surface: a
    // file-backed dictionary has no snapshot and no sync code translation.
    assert!(fb_reader.snapshot().is_none(), "{tag}");
    // The resident open hands one out, and it translates codes both ways.
    let snapshot = resident
        .dict_reader()
        .and_then(|reader| reader.snapshot())
        .expect(tag);
    let code = snapshot
        .encode("<http://example.org/p0>")
        .unwrap()
        .expect(tag);
    assert_eq!(
        snapshot.decode(code).as_deref(),
        Some("<http://example.org/p0>"),
        "{tag}"
    );

    let s3 = iri_subject("s03");
    let p0 = iri("p0");
    let o1 = plain_literal("object 1");
    let g = iri_graph("g");
    let default_g = GraphName::DefaultGraph;
    let absent = iri("absent");

    // Full reconstruction, then one pattern per family: subject / predicate /
    // object / graph bound and multi-role.
    let patterns: [Pattern<'_>; 7] = [
        ("full scan", None, None, None, None),
        ("subject-bound", Some(&s3), None, None, None),
        ("predicate-bound", None, Some(&p0), None, None),
        ("object-bound", None, None, Some(&o1), None),
        ("graph-bound", None, None, None, Some(&g)),
        ("default-graph-bound", None, None, None, Some(&default_g)),
        ("predicate+object", None, Some(&p0), Some(&o1), None),
    ];
    assert_patterns_agree(&resident, &[(tag, &fb)], &patterns).await;
    assert_eq!(fb.size().await.unwrap(), quads.len(), "{tag}");

    let q0 = &quads[3];
    assert!(fb.contains(q0).await.unwrap(), "{tag}: contains");
    // A term absent from the dictionary matches nothing.
    let empty = view_strings(&matched_view(&fb, None, Some(&absent), None, None).await).await;
    assert!(empty.is_empty(), "{tag}: absent term matches nothing");
    (dir, fb, resident)
}

#[tokio::test]
async fn test_file_backed_dictionary_matches_resident() {
    assert_file_backed_matches_resident(vec![], "dict-child").await;
}

/// With a copy index present, an index-served read on a file-backed store
/// must stream through the async decode path and still agree with resident.
#[tokio::test]
async fn test_file_backed_dictionary_serves_from_copy_index() {
    let (_dir, fb, _resident) =
        assert_file_backed_matches_resident(vec![IndexType::SecondaryByCopy], "copy_index").await;

    // And explicitly confirm the serving plan engages on the file-backed
    // store (the equality above would hold even off the fallback path).
    let p0 = iri("p0");
    let matched = matched_view(&fb, None, Some(&p0), None, None).await;
    assert_eq!(served_component(&matched), Some("index:posg"));
    // The located run is small, so its ids resolved eagerly by rid point
    // reads at match time — no deferred rid scan remains.
    assert!(!selection_pending(&matched));
    let served: Vec<Quad> = matched.quads().try_collect().await.unwrap();
    assert_eq!(served.len(), 4);
}

/// Serialization, which writes the whole dictionary, stays correct over a
/// file-backed one: the store as opened writes its file's bytes, and a
/// narrowed view lifts the dictionary transiently, once, and writes it as the
/// dictionary child, the view's dictionary left file-backed. A fresh store
/// decodes either standalone.
#[tokio::test]
async fn test_file_backed_dictionary_serializes() {
    let quads = dictionary_test_quads();
    let (_dir, path) = write_store_file(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
    let fb = VortexRdfStore::from_file(&path).await.unwrap();

    let bytes = fb.to_bytes().await.unwrap();
    let reread = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    let got: Vec<Quad> = reread.quads().try_collect().await.unwrap();
    assert_eq!(quad_strings(&got), quad_strings(&quads), "the whole store");

    let p0 = iri("p0");
    let view = matched_view(&fb, None, Some(&p0), None, None).await;
    let want: Vec<Quad> = view.quads().try_collect().await.unwrap();
    assert!(!want.is_empty(), "the view holds rows");
    assert_eq!(view.debug_dict_lifts(), Some(0), "nothing lifted yet");
    let bytes = view.to_bytes().await.unwrap();
    assert_eq!(view.debug_dict_lifts(), Some(1), "the write lifts once");
    assert!(
        view.dict_reader().unwrap().is_file_backed(),
        "a transient lift"
    );
    let reread = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    let got: Vec<Quad> = reread.quads().try_collect().await.unwrap();
    assert_eq!(quad_strings(&got), quad_strings(&want), "the narrowed view");
}

/// An N-Quads export of a file-backed store reads each scan chunk's terms
/// from the dictionary windows holding them: over several scan splits it
/// never lifts the whole dictionary, and it writes the bytes the whole-store
/// load of the same file writes.
#[tokio::test]
async fn export_of_a_file_backed_store_never_lifts_the_dictionary() {
    let graphs = [GraphName::DefaultGraph, iri_graph("g")];
    let quads = graph_modular_quads(1_000, 4, 3, 7, &graphs);
    let (_dir, path) = write_chunked_store_file(&quads, 256).await;
    let splits = crate::tests::open_mapped(&path)
        .await
        .splits()
        .unwrap()
        .len();
    assert!(splits >= 3, "the fixture spans {splits} scan splits");

    let fb = VortexRdfStore::from_file(&path).await.unwrap();
    assert!(fb.dict_reader().unwrap().is_file_backed());
    let mut exported = Vec::new();
    crate::export_rdf(fb.clone(), &mut exported, oxrdfio::RdfFormat::NQuads)
        .await
        .unwrap();
    assert_eq!(
        fb.debug_dict_lifts(),
        Some(0),
        "the export over {splits} scan splits lifted the dictionary"
    );

    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let mut want = Vec::new();
    crate::export_rdf(resident, &mut want, oxrdfio::RdfFormat::NQuads)
        .await
        .unwrap();
    let want = String::from_utf8(want).unwrap();
    assert_eq!(want.lines().count(), quads.len());
    assert_eq!(String::from_utf8(exported).unwrap(), want);
}

/// Direct probe parity at multi-chunk scale: every sampled term must resolve
/// to the same code through the child's point-read probe as through the
/// resident dictionary, and altered terms it lacks must come back `None`.
#[tokio::test]
async fn test_file_backed_dictionary_probe_parity() {
    // Enough unique terms to spread the dictionary across several chunk
    // leaves, so the probe's binary search genuinely crosses between them.
    // Serialized once per process (see `cached_store_file`).
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    let (_dir, path) = cached_store_file(
        &BYTES,
        || {
            (0..20_000)
                .map(|i| {
                    make_quad(
                        &format!("http://example.org/s{i:06}"),
                        &format!("http://example.org/p{}", i % 3),
                        &format!("object {i:06}"),
                        GraphName::DefaultGraph,
                    )
                })
                .collect()
        },
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await;

    // The reference answers, from a whole-store load of the same file.
    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let dict = resident.dict_reader().unwrap().snapshot().unwrap().0;

    // The probe target, built exactly as `from_file` does file-backed: the
    // dictionary child's layout, with each window's bounds read at open.
    let outer = crate::tests::open_mapped(&path).await;
    let len = dict.len() as u64;
    let fb = FileBackedDict::open(&outer)
        .await
        .unwrap()
        .expect("the dictionary child's chunk shape must resolve");

    // Every ~397th term plus both extremes, probed twice (nothing is cached:
    // both read the window).
    let sample: Vec<TermCode> = (0..len as TermCode)
        .step_by(397)
        .chain([0, len as TermCode - 1])
        .collect();
    for &code in &sample {
        let term = dict.decode(code).unwrap();
        assert_eq!(fb.encode_exact(&term).await.unwrap(), Some(code), "{term}");
        assert_eq!(fb.encode_exact(&term).await.unwrap(), Some(code), "{term}");

        // A control character sorts immediately after the stored term, so
        // the search lands on it and must still report absent.
        let absent = format!("{term}\u{1}");
        assert_eq!(fb.encode_exact(&absent).await.unwrap(), None, "{absent}");
    }
    // Above every stored term: the search runs off the end.
    assert_eq!(fb.encode_exact("\u{10FFFF}").await.unwrap(), None);

    // code → term parity in one window and across many.
    for k in [64usize, 300] {
        let codes: Vec<TermCode> = (0..len as TermCode)
            .step_by((len as usize / k).max(1))
            .take(k)
            .collect();
        let want: Vec<String> = codes.iter().map(|&c| dict.decode(c).unwrap()).collect();
        let got: Vec<String> = fb
            .decode_many(&codes)
            .await
            .unwrap()
            .iter()
            .map(|t| t.to_string())
            .collect();
        assert_eq!(got, want);
    }
    // A code past the last term is rejected, an empty batch resolves to
    // nothing.
    assert!(matches!(
        fb.decode_many(&[len as TermCode]).await,
        Err(VortexRdfError::Deserialization(_))
    ));
    assert!(fb.decode_many(&[]).await.unwrap().is_empty());
}

/// A file-backed reader answers every lookup as the resident reader of the
/// same file does, on a dictionary of three or more windows. The probes are
/// each window's first two, middle and last two terms (a window's search
/// runs strictly between its first and last term), the absent spelling
/// sorting right after each (between two windows after a window's last term,
/// past every term after the dictionary's last), one between the default
/// graph and the first literal, and a prefix of each probe.
#[tokio::test]
async fn lookups_agree_with_a_resident_oracle_across_window_edges() {
    let (_dir, path) = multi_window_dictionary_file().await;
    let starts = FileBackedDict::open(&crate::tests::open_mapped(&path).await)
        .await
        .unwrap()
        .expect("the written dictionary child is window-searchable")
        .debug_window_starts();
    assert!(starts.len() >= 3);

    let oracle = VortexRdfStore::from_file_in_memory(&path)
        .await
        .unwrap()
        .dict_reader()
        .unwrap();
    let fb = VortexRdfStore::from_file(&path)
        .await
        .unwrap()
        .dict_reader()
        .unwrap();
    assert!(fb.is_file_backed());
    assert!(!oracle.is_file_backed());
    let len = oracle.len();
    assert_eq!(fb.len(), len);
    let kinds = oracle.kind_ranges().await.unwrap();
    assert_eq!(fb.kind_ranges().await.unwrap(), kinds);

    // Each window's first two, middle and last two terms.
    let ends = starts.iter().skip(1).copied().chain([len]);
    let codes: Vec<TermCode> = starts
        .iter()
        .zip(ends)
        .flat_map(|(&start, end)| {
            [
                start,
                start + 1,
                start + (end - start) / 2,
                end - 2,
                end - 1,
            ]
        })
        .map(|rank| kinds.start + rank as TermCode)
        .collect();
    let present: Vec<String> = oracle
        .decode_many(&codes)
        .await
        .unwrap()
        .into_iter()
        .map(Option::unwrap)
        .collect();
    // The fixture's terms close with `>` or `"`, and a stored text that
    // extends another goes on with a digit, so `!` before the closing byte
    // spells the absent term sorting right after.
    let after = |term: &str| {
        let (head, close) = term.split_at(term.len() - 1);
        format!("{head}!{close}")
    };
    for (&code, term) in codes.iter().zip(&present).filter(|(_, t)| !t.is_empty()) {
        assert_eq!(oracle.lower_bound(&after(term)).await.unwrap(), code + 1);
    }
    let mut probes = present.clone();
    probes.extend(present.iter().filter(|t| !t.is_empty()).map(|t| after(t)));
    probes.push("!".to_string());
    let prefixes: Vec<String> = probes
        .iter()
        .filter(|t| !t.is_empty())
        .map(|t| t[..t.len() - 1].to_string())
        .collect();

    for probe in &probes {
        assert_eq!(
            fb.encode(probe).await.map_err(|e| e.to_string()),
            oracle.encode(probe).await.map_err(|e| e.to_string()),
            "encode {probe:?}"
        );
        assert_eq!(
            fb.lower_bound(probe).await.unwrap(),
            oracle.lower_bound(probe).await.unwrap(),
            "lower_bound {probe:?}"
        );
    }
    // A prefix inside a literal is refused alike.
    let mut ranges = 0;
    for prefix in probes.iter().chain(&prefixes) {
        let range = fb.prefix_range(prefix).await.map_err(|e| e.to_string());
        assert_eq!(
            range,
            oracle.prefix_range(prefix).await.map_err(|e| e.to_string()),
            "prefix_range {prefix:?}"
        );
        ranges += usize::from(range.is_ok());
    }
    assert!(ranges > 0 && ranges < probes.len() + prefixes.len());

    // In any order, repeated, and one past the last code.
    let mut batch: Vec<TermCode> = codes.iter().rev().copied().collect();
    batch.extend([codes[0], kinds.len]);
    assert_eq!(
        fb.decode_many(&batch).await.unwrap(),
        oracle.decode_many(&batch).await.unwrap()
    );
    for (kind, arg) in [
        ("is_iri", ""),
        ("str_prefix", "http://example.org/s1"),
        ("str_prefix", "object"),
    ] {
        let predicate = TermPredicate::parse(kind, arg).unwrap();
        assert_eq!(
            fb.filter_codes(&predicate, &codes).await.unwrap(),
            oracle.filter_codes(&predicate, &codes).await.unwrap(),
            "{kind}({arg})"
        );
    }
}

/// A copy-served run wider than the point-read cap on a file-backed
/// dictionary is decoded chunk by chunk through the async term resolution,
/// agreeing row for row with the resident open of the same file.
#[tokio::test]
async fn test_file_backed_dictionary_serves_wide_run() {
    let quads = modular_quads(3_600, 3, 4);
    let (_dir, path) = write_store_file(
        quads.clone(),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let fb = VortexRdfStore::from_file(&path).await.unwrap();
    assert!(fb.dict_reader().unwrap().is_file_backed());
    assert!(!resident.dict_reader().unwrap().is_file_backed());

    // 1,200 rows per predicate: past the point-read cap, so the run is read
    // by range.
    let p1 = iri("p1");
    let served = matched_view(&fb, None, Some(&p1), None, None).await;
    assert_eq!(served_component(&served), Some("index:posg"));
    assert_eq!(served.size().await.unwrap(), 1_200);
    assert!(
        served.size().await.unwrap() > crate::store::view::selection::LOCATED_POINT_READ_MAX_ROWS
    );
    let want = expected_strings(&quads, |i| i % 3 == 1);
    assert_eq!(view_strings(&served).await, want);
    assert_eq!(
        view_strings(&matched_view(&resident, None, Some(&p1), None, None).await).await,
        want
    );
    let shared = assert_shared_matches_quads(&served, "file-backed wide run").await;
    assert_eq!(shared.len(), 1_200);
}

/// A probe sorting below every dictionary term must come back absent rather
/// than matching row 0 — the search's `lo == 0` edge, where the bisection
/// never moves and the final equality check is the only thing rejecting it.
/// The fixture's lowest term is a plain string, probed with a plain string
/// of a lesser text, so the search runs in the first term's own section.
#[tokio::test]
async fn test_file_backed_dictionary_rejects_below_first_term() {
    let g = iri_graph("g");
    let quads: Vec<Quad> = (0..3)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i}"),
                "http://example.org/p",
                &format!("object {i}"),
                g.clone(),
            )
        })
        .collect();

    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, vec![]).await;

    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let dict = resident.dict_reader().unwrap().snapshot().unwrap().0;
    let first_term = dict.decode(0).unwrap();
    let probe = "\"alpha\"";
    assert!(
        first_term.starts_with('"') && cmp_terms(probe, &first_term).is_lt(),
        "the fixture's first term must be a string above {probe}, got {first_term:?}"
    );

    let outer = crate::tests::open_mapped(&path).await;
    let fb = FileBackedDict::open(&outer)
        .await
        .unwrap()
        .expect("the dictionary child's chunk shape must resolve");

    assert_eq!(fb.lower_bound(probe).await.unwrap(), 0);
    assert_eq!(fb.encode_exact(probe).await.unwrap(), None);
    // And row 0 itself still resolves.
    assert_eq!(fb.encode_exact(&first_term).await.unwrap(), Some(0));
}

/// A dictionary child whose layout shape cannot be point-read — one flat
/// leaf holding the whole struct, with no struct layout to find the term
/// column under — declines the file-backed handle, and the open lifts it
/// resident instead, answering every pattern exactly.
#[tokio::test]
async fn test_file_backed_dictionary_unaddressable_child_lifts_resident() {
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;

    let quads = dictionary_test_quads();
    let built = build_array::<SortedInMemoryBuilder>(
        quad_stream(quads.clone()),
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await
    .unwrap();
    let dict = built
        .dict
        .clone()
        .expect("a Dictionary build carries its dictionary");
    // The dictionary component written as a single flat leaf.
    let mut flat = dict.to_write().unwrap();
    flat.strategy = std::sync::Arc::new(FlatLayoutStrategy::default());
    let mut bytes: Vec<u8> = Vec::new();
    container::write_store(
        &crate::session::VORTEX_SESSION,
        &mut bytes,
        vortex_array::stream::ArrayStreamAdapter::new(
            built.array.dtype().clone(),
            Box::pin(stream::iter([Ok(built.array.clone())])),
        ),
        container::default_child_strategy(),
        true,
        vec![flat],
    )
    .await
    .unwrap();
    let (_dir, path) = temp_store_file(&bytes);

    let outer = crate::tests::open_mapped(&path).await;
    assert!(
        FileBackedDict::open(&outer).await.unwrap().is_none(),
        "a flat dictionary child must decline the point-read handle"
    );

    let store = VortexRdfStore::from_file(&path).await.unwrap();
    assert!(!store.dict_reader().unwrap().is_file_backed());
    let snapshot = store.dict_reader().unwrap().snapshot().unwrap();
    // The descriptor's provenance comes along: the IRIs are bracketed.
    assert!(dict.bracketed_iris() && snapshot.0.bracketed_iris());
    assert_eq!(view_strings(&store).await, quad_strings(&quads));
    let p0 = iri("p0");
    assert_eq!(
        view_strings(&matched_view(&store, None, Some(&p0), None, None).await).await,
        expected_strings(&quads, |i| i % 3 == 0)
    );

    // An empty dictionary child declines the same way (nothing to
    // point-read) and opens resident.
    let (_dir, empty_path) = write_store_file(Vec::new(), LayoutStrategy::Dictionary, vec![]).await;
    let empty_file = crate::tests::open_mapped(&empty_path).await;
    assert!(FileBackedDict::open(&empty_file).await.unwrap().is_none());
    let empty = VortexRdfStore::from_file(&empty_path).await.unwrap();
    assert!(!empty.dict_reader().unwrap().is_file_backed());
    assert!(empty.dict_reader().unwrap().snapshot().is_some());
    assert_eq!(empty.size().await.unwrap(), 0);
}

// ─── Dictionary child round-trips ──────────────────────────────────────

/// The term column stays FSST-encoded through a to_bytes/from_bytes round
/// trip — read back compressed, not canonicalized on open — and the terms
/// still resolve through the compressed form.
#[tokio::test]
async fn test_dictionary_terms_stay_fsst_through_bytes() {
    let store = built_store(fsst_dictionary_quads(), LayoutStrategy::Dictionary, vec![]).await;

    let bytes = store.to_bytes().await.unwrap();
    let reread = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    assert_dictionary_terms_fsst(&reread, "reread");

    // And the terms still resolve, through the compressed representation.
    assert_eq!(reread.size().await.unwrap(), 2_000);
    let p = iri("predicate/3");
    let matched = matched_view(&reread, None, Some(&p), None, None).await;
    assert_eq!(matched.size().await.unwrap(), 125);
}

/// The native container end to end through the path-based writer: one
/// self-contained file whose root carries the transparent quad-source child
/// and the dictionary child, reopening with identical results.
#[tokio::test]
async fn test_dictionary_native_file_roundtrip() {
    let quads = dictionary_test_quads();
    let (_dir, path) = write_store_file(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;

    // One self-contained file: the native root with the quad-source child
    // and the dictionary as an auxiliary child.
    assert!(!path.with_extension("dict.vortex").exists());
    let file = crate::io::file::open_vortex_file(&path, crate::io::file::FileAccess::Mapped)
        .await
        .unwrap();
    assert!(container::is_native_file(&file));
    let names: Vec<_> = file.footer().layout().child_names().collect();
    assert_eq!(names.first().map(|n| n.as_ref()), Some("quad-source"));
    assert!(names.iter().any(|n| n.as_ref() == "dictionary"));

    let store = VortexRdfStore::from_file(&path).await.unwrap();
    assert_eq!(store.layout(), LayoutStrategy::Dictionary);
    assert_eq!(store.size().await.unwrap(), quads.len());

    let p0 = iri("p0");
    let matched = matched_view(&store, None, Some(&p0), None, None).await;
    assert_eq!(matched.size().await.unwrap(), 4);
    let decoded: Vec<Quad> = store.quads().try_collect().await.unwrap();
    assert_eq!(quad_strings(&decoded), quad_strings(&quads));
}

/// An empty Dictionary store still writes (and reopens through) the
/// dictionary segment — the key's presence is unconditional for the layout.
/// Its dictionary, opened from the file every way or built in memory,
/// answers as an empty one, and a bound predicate matches nothing, as it
/// does on an empty file of the other layouts.
#[tokio::test]
async fn test_dictionary_empty_store_roundtrip() {
    use crate::store::{RowCountHint, TermPredicate};

    let p0 = iri("p0");
    let (_dir, path) = write_store_file(Vec::new(), LayoutStrategy::Dictionary, vec![]).await;
    let built = built_store(Vec::new(), LayoutStrategy::Dictionary, vec![]).await;
    assert!(
        built.dict_reader().unwrap().snapshot().is_some(),
        "a built store's dictionary is resident"
    );
    let mut stores: Vec<(&str, VortexRdfStore)> = reopened_stores(&path)
        .await
        .into_iter()
        .map(|(open, store)| (open.tag(), store))
        .collect();
    stores.push(("built", built));

    // Both handles of an empty dictionary are empty, its kind ranges hold no
    // code, a predicate over no candidate answers nothing, and the empty view
    // counts exactly 0 rows within no code bounds.
    for (tag, store) in &stores {
        assert_eq!(store.layout(), LayoutStrategy::Dictionary, "{tag}");
        assert_eq!(store.size().await.unwrap(), 0, "{tag}");
        let reader = store.dict_reader().unwrap();
        assert_eq!(reader.len(), 0, "{tag}");
        assert!(reader.is_empty(), "{tag}");
        if let Some(snapshot) = reader.snapshot() {
            assert_eq!(snapshot.len(), 0, "{tag}: snapshot");
            assert!(snapshot.is_empty(), "{tag}: snapshot");
        }
        let kinds = reader.kind_ranges().await.unwrap();
        assert!(
            kinds.default_graph.is_none()
                && kinds.literals.is_empty()
                && kinds.iris.is_empty()
                && kinds.blanks.is_empty()
                && kinds.len == 0,
            "{tag}: {kinds:?}"
        );
        let (passed, undecided) = reader
            .filter_codes(&TermPredicate::IsLiteral, &[])
            .await
            .unwrap();
        assert!(passed.is_empty() && undecided.is_empty(), "{tag}");
        let stats = store.view_statistics();
        assert_eq!(stats.rows, RowCountHint::exact(0), "{tag}");
        assert_eq!(stats.code_bounds, [None; 4], "{tag}");
        assert_eq!(
            matched_size(store, None, Some(&p0), None, None).await,
            0,
            "{tag}"
        );
    }

    // The same empty file under the string layouts, which compile a bound
    // term to a filter instead of looking it up: the file's empty row count
    // prunes it to no row.
    for layout in [LayoutStrategy::Default, LayoutStrategy::TypedObject] {
        let (_dir, path) = write_store_file(Vec::new(), layout, vec![]).await;
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        assert_eq!(
            matched_size(&store, None, Some(&p0), None, None).await,
            0,
            "{layout:?}"
        );
    }
}

/// A dictionary big enough that the writer splits its child into several
/// chunks must survive the resident lift still FSST-compressed, chunk by
/// chunk, with probe parity — the multi-chunk arm of the term store.
#[tokio::test]
async fn test_large_dictionary_child_lift_keeps_fsst() {
    use crate::store::RawQuad;
    use crate::store::layouts::dictionary::TermDictionary;
    use vortex_buffer::ByteBuffer;
    use vortex_file::OpenOptionsSessionExt as _;

    // ~200k unique terms → several independent FSST windows, so the child is
    // written (verbatim, through the pass-through strategy) as several flat
    // leaves and splits back into several chunks.
    let quads: Vec<RawQuad> = (0..50_000u64)
        .map(|i| RawQuad {
            s: format!("<http://example.org/subject/{i:07}>"),
            p: format!("<http://example.org/predicate/{i:07}>"),
            o: format!("\"object value number {i:07}\""),
            g: format!("<http://example.org/graph/{i:07}>"),
        })
        .collect();
    let (dict, _code_map) = TermDictionary::from_quads_with_map(&quads).unwrap();
    let len = dict.len() as u64;

    let bytes = write_dict_only_store(&dict).await;
    assert!(bytes.len() > 1 << 20, "file too small to force chunking");

    let file = crate::session::VORTEX_SESSION
        .open_options()
        .open_buffer(ByteBuffer::from(bytes))
        .unwrap();
    let typed = file
        .footer()
        .layout()
        .as_::<container::RdfStoreLayoutVTable>();
    assert_eq!(
        typed.data().components[0].name,
        container::DICT_COMPONENT_NAME
    );
    let child = container::component_child(typed, 0).unwrap();
    assert_eq!(child.row_count(), len);
    let reader = child
        .new_reader(
            container::DICT_COMPONENT_NAME.into(),
            file.segment_source(),
            file.session(),
            &Default::default(),
        )
        .unwrap();
    let lifted =
        TermDictionary::from_child_reader(reader, dict.sections().clone(), dict.bracketed_iris())
            .await
            .unwrap();

    // Multi-chunk, and every chunk still FSST.
    let chunks = lifted.term_chunks();
    assert!(chunks.len() > 1, "large dictionary should lift multi-chunk");
    for chunk in &chunks {
        assert_eq!(chunk.encoding_id().to_string(), "vortex.fsst");
    }

    // Probe parity across chunk boundaries, both directions.
    for code in (0..len as TermCode).step_by(7919) {
        let term = dict.decode(code).unwrap();
        assert_eq!(lifted.encode_exact(&term), Some(code), "{term}");
        assert_eq!(lifted.decode(code).as_deref(), Some(term.as_str()));
    }
    assert_eq!(lifted.encode_exact("\u{10FFFF}"), None);
}

/// A written store carries its dictionary's window bounds in an optional
/// component beside the dictionary child, and a mapped open takes each
/// window's first and last term from it: its one read is of the bounds, and
/// it reads no window. The term column itself carries no zone map.
#[tokio::test]
async fn test_written_store_carries_its_window_bounds() {
    use std::sync::atomic::Ordering;

    // Subjects, predicates and objects all distinct: 72,000 terms and the
    // default graph's, in two windows.
    let quads: Vec<Quad> = (0..24_000)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:05}"),
                &format!("http://example.org/p{i:05}"),
                &format!("object {i:05}"),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let (_dir, path) = write_store_file(quads, LayoutStrategy::Dictionary, vec![]).await;
    let resident = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    let snapshot = resident.dict_reader().unwrap().snapshot().unwrap();
    let len = snapshot.len() as TermCode;
    assert_eq!(len, 72_001);
    let written = [
        ("a file", std::fs::read(&path).unwrap()),
        ("to_bytes", resident.to_bytes().await.unwrap()),
    ];
    for (writer, bytes) in written {
        let (_, components) = container::store_metadata_of_bytes(&bytes);
        let bounds: Vec<_> = components
            .iter()
            .filter(|c| c.name == container::DICT_BOUNDS_NAME)
            .collect();
        let [bounds] = bounds[..] else {
            panic!("{writer}: {} bounds components", bounds.len());
        };
        assert_eq!(
            (
                bounds.implementation.as_str(),
                bounds.version,
                bounds.required
            ),
            (
                container::DICT_BOUNDS_IMPLEMENTATION,
                container::DICT_BOUNDS_VERSION,
                false
            ),
            "{writer}"
        );
        let native = crate::tests::open_native_bytes(bytes);
        assert!(!dict_term_column(&native).is::<Zoned>(), "{writer}");

        let (fb, reads) = FileBackedDict::open_counting_reads(&native).await.unwrap();

        let fb = fb.expect("a written dictionary child is window-searchable");
        assert_eq!(reads.load(Ordering::Relaxed), 1, "{writer}: the bounds");
        assert_eq!(fb.debug_window_count(), 2, "{writer}");
        // The terms at the windows' edges are answered from the bounds.
        for code in [0, 65_535, 65_536, len - 1] {
            let term = snapshot.decode(code).unwrap();
            assert_eq!(
                fb.encode_exact(&term).await.unwrap(),
                Some(code),
                "{writer}: {term:?}"
            );
        }
        assert_eq!(fb.debug_windows_rebuilt(), 0, "{writer}");
    }
}

/// A dictionary child written with no bounds component beside it opens
/// memory-mapped by the bounds of its own windows, and answers exactly like
/// its in-memory load.
#[tokio::test]
async fn test_dictionary_child_without_stored_bounds_opens_mapped() {
    use crate::store::layouts::dictionary::TermDictionary;

    let raws: Vec<crate::store::RawQuad> = dictionary_test_quads()
        .iter()
        .map(crate::store::RawQuad::from_quad)
        .collect();
    let (dict, _code_map) = TermDictionary::from_quads_with_map(&raws).unwrap();
    let bytes = write_dict_only_store_without_bounds(&dict).await;
    let (_dir, path) = temp_store_file(&bytes);
    let (_, components) = container::store_metadata_of_bytes(&bytes);
    let names: Vec<&str> = components.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, [DICT_COMPONENT_NAME]);
    let mapped = VortexRdfStore::from_file(&path).await.unwrap();
    let reader = mapped.dict_reader().unwrap();
    assert!(reader.is_file_backed());
    let loaded = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    let oracle = loaded.dict_reader().unwrap().snapshot().unwrap();
    assert_eq!(reader.len(), oracle.len());
    assert!(!oracle.is_empty());
    for code in 0..oracle.len() as TermCode {
        let term = oracle.decode(code).unwrap();
        assert_eq!(reader.encode(&term).await.unwrap(), Some(code), "{term}");
        assert_eq!(
            reader.decode(code).await.unwrap().as_deref(),
            Some(term.as_str())
        );
    }
}

/// A dictionary child with no bounds component beside it still opens
/// file-backed, its window bounds read from the leaves themselves.
#[tokio::test]
async fn test_child_without_stored_bounds_reads_them_from_leaves() {
    use crate::store::layouts::dictionary::TermDictionary;

    let terms: Vec<String> = (0..20_000)
        .map(|i| format!("\"object value {i:06}\""))
        .collect();
    let dict = TermDictionary::from_sorted_column(
        vortex_array::arrays::VarBinViewArray::from_iter_str(terms.iter().map(String::as_str)),
    )
    .unwrap();
    let bytes = write_dict_only_store_without_bounds(&dict).await;
    let (_dir, path) = temp_store_file(&bytes);
    let native = crate::tests::open_mapped(&path).await;
    let fb = FileBackedDict::open(&native)
        .await
        .unwrap()
        .expect("a chunked child is point-readable");
    for i in (0..20_000).step_by(997).chain([0, 19_999]) {
        assert_eq!(
            fb.encode_exact(&terms[i]).await.unwrap(),
            Some(i as TermCode),
            "{}",
            terms[i]
        );
    }
    assert_eq!(
        fb.encode_exact("\"object value 0099999\"").await.unwrap(),
        None
    );
}

/// A build's `bracketed_iris` is written in the dictionary child's
/// descriptor and read back by every open: file-backed, lifted resident
/// from it, and loaded from the bytes. A dictionary with an IRI that does
/// not close writes it unset, and every open reads it so.
#[tokio::test]
async fn test_bracketed_iris_survive_every_open() {
    use crate::store::layouts::dictionary::TermDictionary;
    use vortex_array::arrays::VarBinViewArray;

    for (iri, bracketed) in [("<http://ex.org/a>", true), ("<http://ex.org/a", false)] {
        let dict =
            TermDictionary::from_sorted_column(VarBinViewArray::from_iter_str(["\"a\"", iri]))
                .unwrap();
        assert_eq!(dict.bracketed_iris(), bracketed, "{iri}");
        let bytes = crate::tests::write_dict_only_store(&dict).await;
        let native = crate::tests::open_native_bytes(bytes.clone());
        assert_eq!(native.dict_bracketed_iris(), bracketed, "{iri}");
        let fb = FileBackedDict::open(&native).await.unwrap().unwrap();
        assert_eq!(fb.bracketed_iris(), bracketed, "{iri}");
        let lifted = fb.lift_resident().await.unwrap();
        assert_eq!(lifted.bracketed_iris(), bracketed, "{iri}");
        let loaded = VortexRdfStore::from_bytes(&bytes).await.unwrap();
        let snapshot = loaded.dict_reader().unwrap().snapshot().unwrap();
        assert_eq!(snapshot.0.bracketed_iris(), bracketed, "{iri}");
    }
}
