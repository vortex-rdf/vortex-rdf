//! The dictionary's order (#351): every build ranks its terms by type and
//! then by value, its rows by those codes, and a dictionary answers alike
//! whether it is resident or read in place from its file.

use std::cmp::Ordering;

use futures::TryStreamExt as _;
use vortex_array::ArrayRef;

use super::*;
use crate::store::RawQuad;
use crate::store::array::serialized_bytes;
use crate::store::builders::interner::{TermInterner, TermOrder};
use crate::store::builders::{BuildSizes, build_parts_from_raws, sorted_stream};
use crate::store::layouts::dictionary::order::cmp_terms;
use crate::store::layouts::dictionary::order::testing::{generated_terms, in_order, mixed_terms};
use crate::store::layouts::dictionary::{DictionaryQuadSink, TermDictionary};
use crate::store::test_hooks::ForcedTermShare;

const LAYOUT: LayoutStrategy = LayoutStrategy::Dictionary;

/// Quads whose objects are terms of every class and of both parts of a
/// section, each under one of nine subjects and three predicates, in the
/// default graph or one of two named ones; in no order.
pub(super) fn typed_quads() -> Vec<RawQuad> {
    let mut objects = mixed_terms();
    objects.extend(generated_terms(700, 3));
    // The empty spelling is the default graph's name alone.
    objects.retain(|term| !term.is_empty());
    objects
        .into_iter()
        .enumerate()
        .map(|(i, o)| RawQuad {
            s: format!("<http://x/s{}>", (i * 7) % 9),
            p: format!("<http://x/p{}>", i % 3),
            o,
            g: match i % 4 {
                0 => "<http://x/g>".to_owned(),
                1 => "_:g".to_owned(),
                _ => String::new(),
            },
        })
        .collect()
}

/// The distinct terms of `quads`, in the dictionary's order.
pub(super) fn terms_of(quads: &[RawQuad]) -> Vec<String> {
    in_order(
        quads
            .iter()
            .flat_map(|q| [q.s.clone(), q.p.clone(), q.o.clone(), q.g.clone()])
            .collect(),
    )
}

/// `quads` as the stream a build reads.
pub(super) fn raw_stream(
    quads: Vec<RawQuad>,
) -> Box<dyn futures::Stream<Item = crate::error::Result<RawQuad>> + Unpin + Send + 'static> {
    Box::new(stream::iter(quads.into_iter().map(Ok)))
}

/// Chunks of 64 rows and runs of 50 quads, so a build spills several runs.
fn sizes() -> BuildSizes {
    BuildSizes {
        chunk_rows: 64,
        run_rows: 50,
        ..BuildSizes::DEFAULT
    }
}

/// What a batch of a build costs once it holds the terms of `quads`.
fn cost_of(quads: &[RawQuad]) -> u64 {
    let mut terms = TermInterner::new(TermOrder::Dictionary);
    for quad in quads {
        terms.intern_quad(quad.clone());
    }
    terms.cost()
}

/// `quads` through every build of a Dictionary store, each beside its name:
/// the in-memory builder, the push sink, the rows a string sort hands over,
/// and the out-of-core build in one batch and in many.
pub(super) async fn every_build(quads: &[RawQuad]) -> Vec<(&'static str, BuiltArray)> {
    let indexes = || ALL_INDEX_TYPES.to_vec();
    let mut builds = Vec::new();
    builds.push((
        "in memory",
        build_array::<SortedInMemoryBuilder>(raw_stream(quads.to_vec()), LAYOUT, indexes())
            .await
            .unwrap(),
    ));
    let mut sink = DictionaryQuadSink::new(indexes());
    for quad in quads {
        sink.push(quad.clone());
    }
    builds.push(("pushed", sink.finish().unwrap()));
    let mut sorted = quads.to_vec();
    sorted.sort();
    sorted.dedup();
    builds.push((
        "from sorted rows",
        build_parts_from_raws(&sorted, LAYOUT, &indexes()).unwrap(),
    ));
    let stream_build =
        || sorted_stream::build_array(raw_stream(quads.to_vec()), LAYOUT, indexes(), sizes());
    builds.push(("out of core, one batch", stream_build().await.unwrap()));
    let rec = Recorder::start();
    let _share = ForcedTermShare::set(cost_of(&quads[..40]));
    builds.push(("out of core, many batches", stream_build().await.unwrap()));
    let batches = rec.count_where(|event| matches!(event, Event::BatchClosed { .. }));
    assert!(batches >= 5, "{batches} batches");
    builds
}

/// The dictionary child `built` writes: its descriptor, and its chunks as
/// serialized.
pub(super) async fn dict_child(
    built: &BuiltArray,
) -> (crate::io::container::StoreComponentDescriptor, Vec<Vec<u8>>) {
    let write = built
        .dict
        .as_ref()
        .expect("a dictionary")
        .to_write()
        .unwrap();
    let chunks: Vec<ArrayRef> = write.source.open().unwrap().try_collect().await.unwrap();
    (
        write.descriptor.clone(),
        chunks.iter().map(serialized_bytes).collect(),
    )
}

/// Every build writes its windows' bounds beside its dictionary: the first
/// and the last of the dataset's terms in the dictionary's order, which fit
/// one window.
#[tokio::test]
async fn every_build_writes_its_windows_bounds() {
    use crate::store::layouts::dictionary::bounds::testing::rows_of;

    let quads = typed_quads();
    let terms = terms_of(&quads);
    let want = vec![(terms[0].clone(), terms[terms.len() - 1].clone())];
    for (build, built) in every_build(&quads).await {
        let dict = built.dict.as_ref().expect("a dictionary");

        let write = dict.to_bounds_write().unwrap();

        assert_eq!(rows_of(&write).await, want, "{build}");
    }
}

/// Every build ranks its terms in the one order, by type and then by value:
/// a term's code is its rank among the dataset's distinct terms in that
/// order, whichever build made the dictionary, and the builds write the same
/// dictionary child, the type section map in its descriptor included.
#[tokio::test]
async fn every_build_ranks_its_terms_in_the_one_order() {
    let quads = typed_quads();
    let want = terms_of(&quads);
    // Not byte order: the builds would agree on that too.
    assert!(want.windows(2).any(|pair| pair[0] > pair[1]));
    let builds = every_build(&quads).await;
    let (_, first) = &builds[0];
    let child = dict_child(first).await;
    assert!(
        child.0.sections.is_some(),
        "the descriptor holds the sections"
    );
    for (name, built) in &builds {
        let dict = built.dict.as_ref().expect("a dictionary");
        let codes: Vec<TermCode> = (0..want.len() as TermCode).collect();
        let terms: Vec<String> = dict.decode_many(&codes).into_iter().flatten().collect();
        assert_eq!(dict.len(), want.len(), "{name}");
        assert!(terms == want, "{name}: terms out of the order");
        assert!(
            dict_child(built).await == child,
            "{name}: another dictionary child"
        );
    }
}

/// Every build hands over its rows sorted by code, each quad once: the
/// store's (s, p, o, g) order is the order of the codes, which is the
/// dictionary's order of the terms.
#[tokio::test]
async fn every_build_sorts_its_rows_by_code() {
    let mut quads = typed_quads();
    // Repeats, which a build drops.
    quads.extend(typed_quads().into_iter().step_by(5));
    let want = terms_of(&quads);
    let rank =
        |term: &str| want.binary_search_by(|held| cmp_terms(held, term)).unwrap() as TermCode;
    let mut rows: Vec<[TermCode; 4]> = quads
        .iter()
        .map(|q| [rank(&q.s), rank(&q.p), rank(&q.o), rank(&q.g)])
        .collect();
    rows.sort_unstable();
    rows.dedup();
    for (name, built) in every_build(&quads).await {
        let store = VortexRdfStore::from_built(built).unwrap();
        let all = store.match_pattern(None, None, None, None).await.unwrap();
        let [s, p, o, g] = all.code_columns_gathered().await.unwrap();
        let got: Vec<[TermCode; 4]> = (0..s.len()).map(|i| [s[i], p[i], o[i], g[i]]).collect();
        assert!(
            got == rows,
            "{name}: {} rows, {} wanted",
            got.len(),
            rows.len()
        );
    }
}

/// A resident dictionary and one read in place from its file answer every
/// lookup alike: a term's code, a term the dictionary lacks, a lower bound,
/// a batch, a prefix's range, the kind ranges and the type section map.
#[tokio::test]
async fn a_resident_and_a_file_backed_dictionary_agree_on_every_lookup() {
    let quads = typed_quads();
    let held = terms_of(&quads);
    let built = build_array::<SortedInMemoryBuilder>(raw_stream(quads), LAYOUT, vec![])
        .await
        .unwrap();
    let store = VortexRdfStore::from_built(built).unwrap();
    let bytes = store.to_bytes().await.unwrap();
    let (_dir, path) = temp_store_file(&bytes);
    let on_file = VortexRdfStore::from_file(&path).await.unwrap();
    let (resident, file_backed) = (
        store.dict_reader().expect("a dictionary"),
        on_file.dict_reader().expect("a dictionary"),
    );
    assert!(resident.snapshot().is_some(), "resident");
    assert!(file_backed.snapshot().is_none(), "left in its file");
    assert_eq!(file_backed.sections(), resident.sections());
    assert_eq!(
        file_backed.kind_ranges().await.unwrap(),
        resident.kind_ranges().await.unwrap()
    );
    // Held terms, and others of the same sections, of other sections and of
    // none.
    let mut needles: Vec<String> = held.clone();
    needles.extend(generated_terms(500, 11));
    needles.extend(
        [
            "\"a\"@es",
            "\"1\"^^<http://example.org/Z>",
            "~",
            "<zzz>",
            "_:zzz",
        ]
        .map(str::to_owned),
    );
    for needle in &needles {
        let rank = held.partition_point(|term| cmp_terms(term, needle) == Ordering::Less);
        let is_held = held.get(rank) == Some(needle);
        for (name, dict) in [("resident", &resident), ("file-backed", &file_backed)] {
            assert_eq!(
                dict.lower_bound(needle).await.unwrap(),
                rank as TermCode,
                "{name} {needle:?}"
            );
            if is_held {
                let code = dict.encode(needle).await.unwrap();
                assert_eq!(code, Some(rank as TermCode), "{name} {needle:?}");
            }
        }
        // A term the dictionary lacks takes its canonical spelling's lookup,
        // an error for a malformed one: alike.
        assert_eq!(
            file_backed.encode(needle).await.map_err(|e| e.to_string()),
            resident.encode(needle).await.map_err(|e| e.to_string()),
            "{needle:?}"
        );
    }
    let batch: Vec<&str> = needles.iter().rev().map(String::as_str).collect();
    assert_eq!(
        file_backed
            .encode_many(&batch)
            .await
            .map_err(|e| e.to_string()),
        resident
            .encode_many(&batch)
            .await
            .map_err(|e| e.to_string())
    );
    let mut well_formed = Vec::new();
    for needle in &batch {
        if resident.encode(needle).await.is_ok() {
            well_formed.push(*needle);
        }
    }
    assert!(well_formed.len() > held.len());
    assert_eq!(
        file_backed.encode_many(&well_formed).await.unwrap(),
        resident.encode_many(&well_formed).await.unwrap()
    );
    for prefix in [
        "",
        "\"",
        "<",
        "_",
        "_:b",
        "<http://x/s",
        "<http://example.org/1",
        "f",
        "~",
    ] {
        let spelled: Vec<TermCode> = (0..held.len())
            .filter(|&rank| held[rank].starts_with(prefix))
            .map(|rank| rank as TermCode)
            .collect();
        let want = match (spelled.first(), spelled.last()) {
            (Some(&first), Some(&last)) => (first, last + 1),
            _ => {
                let at = resident.lower_bound(prefix).await.unwrap();
                (at, at)
            }
        };
        assert_eq!(
            want.1 - want.0,
            spelled.len() as TermCode,
            "{prefix:?}: one range"
        );
        for (name, dict) in [("resident", &resident), ("file-backed", &file_backed)] {
            assert_eq!(
                dict.prefix_range(prefix).await.unwrap(),
                want,
                "{name} {prefix:?}"
            );
        }
    }
    for dict in [&resident, &file_backed] {
        let error = dict.prefix_range("\"a").await.unwrap_err();
        assert!(matches!(error, VortexRdfError::InvalidInput(_)), "{error}");
    }
}

/// A store file whose dictionary child is of an earlier version, its terms
/// sorted by spelling, is refused at open, and so is one whose descriptor
/// holds no type sections or sections of another number of terms.
#[tokio::test]
async fn a_dictionary_without_the_order_is_refused_at_open() {
    use crate::io::container;

    let parts = built_store(dictionary_test_quads(), LAYOUT, vec![])
        .await
        .to_serializable_parts()
        .await
        .unwrap();
    let dict = parts.dict.as_ref().unwrap();
    /// A change to the dictionary's descriptor.
    type Change = Box<dyn Fn(&mut container::StoreComponentDescriptor)>;
    let cases: [(&str, Change, &str); 3] = [
        (
            "an earlier version",
            Box::new(|descriptor| descriptor.version = container::DICT_VERSION - 1),
            "sorted by spelling",
        ),
        (
            "no sections",
            Box::new(|descriptor| descriptor.sections = None),
            "holds no type sections",
        ),
        (
            "sections of other terms",
            Box::new(|descriptor| {
                let fewer = TermDictionary::from_sorted_column(
                    vortex_array::arrays::VarBinViewArray::from_iter_str(["<a>", "<b>"]),
                )
                .unwrap();
                descriptor.sections = Some(fewer.sections().to_wire());
            }),
            "the type sections hold 2 terms",
        ),
    ];
    for (case, change, message) in cases {
        let mut write = dict.to_write().unwrap();
        change(&mut write.descriptor);
        let bytes = unstamped_store_bytes(vec![parts.array.clone()], vec![write]).await;
        let (_dir, path) = temp_store_file(&bytes);
        for (how, opened) in [
            ("from bytes", VortexRdfStore::from_bytes(&bytes).await),
            ("from a file", VortexRdfStore::from_file(&path).await),
            (
                "from a file into memory",
                VortexRdfStore::from_file_in_memory(&path).await,
            ),
        ] {
            let error = opened
                .err()
                .unwrap_or_else(|| panic!("{case} opened {how}"));
            assert!(
                matches!(error, VortexRdfError::Deserialization(_)),
                "{case} {how}: {error}"
            );
            assert!(error.to_string().contains(message), "{case} {how}: {error}");
        }
    }
}
