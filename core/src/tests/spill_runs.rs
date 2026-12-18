//! The out-of-core build's spill runs leave no trace in the store it writes:
//! its bytes do not depend on the width its ranks spill at, nor on whether
//! it spilled at all (#224).

use super::*;
use crate::store::builders::runs::RankWidth;
use crate::store::builders::{BuildSizes, sorted_stream};
use crate::store::test_hooks::ForcedRankWidth;

/// 60 distinct quads, each pushed twice: quad `i` comes again right after
/// quad `i + 1`'s first push, so a repeat meets its first push in the same
/// run of five or in the next. Subjects `s00`…`s59`, four predicates,
/// objects that are IRIs, plain, `xsd:integer` and language-tagged literals,
/// in the default graph and two named ones.
fn spill_quads() -> Vec<Quad> {
    let quad = |i: usize| {
        let object = match i % 4 {
            0 => Term::NamedNode(iri(&format!("o{}", i % 5))),
            1 => plain_literal(&format!("plain {}", i % 6)),
            2 => Term::Literal(Literal::new_typed_literal(
                (i % 9).to_string(),
                oxrdf::vocab::xsd::INTEGER,
            )),
            _ => {
                let lang = if i % 2 == 0 { "en" } else { "fr" };
                Term::Literal(
                    Literal::new_language_tagged_literal(format!("word {}", i % 3), lang).unwrap(),
                )
            }
        };
        Quad::new(
            iri_subject(&format!("s{i:02}")),
            iri(&format!("p{}", i % 4)),
            object,
            numbered_graph(i % 3),
        )
    };
    (0..60)
        .flat_map(|i| [quad(i), quad((i + 59) % 60)])
        .collect()
}

/// The bytes of the store the out-of-core builder writes from `quads` with
/// `sizes`.
async fn store_bytes(
    quads: Vec<Quad>,
    layout: LayoutStrategy,
    indexes: Indexes,
    sizes: BuildSizes,
) -> Vec<u8> {
    let built = sorted_stream::build_chunk_stream(
        Box::new(quad_stream(quads)),
        layout,
        indexes,
        sizes,
        None,
    )
    .await
    .unwrap();
    let mut bytes = Vec::new();
    crate::io::write::built_stream_to_vortex_writer(built, &mut bytes)
        .await
        .unwrap();
    bytes
}

/// Ranks spilled in eight bytes write the same store as ranks spilled in
/// four, and a build that spills (24 runs of five quads) writes the same
/// store as one that never does, under every layout and index set.
#[tokio::test]
async fn files_are_the_same_whatever_the_rank_width() {
    let spilled = BuildSizes {
        chunk_rows: 16,
        run_rows: 5,
    };
    let unspilled = BuildSizes {
        chunk_rows: 16,
        run_rows: 1_000_000,
    };
    for layout in LAYOUTS {
        for indexes in index_sets() {
            let label = format!("{layout:?} {indexes:?}");
            let want = store_bytes(spill_quads(), layout, indexes.clone(), unspilled).await;
            let narrow = store_bytes(spill_quads(), layout, indexes.clone(), spilled).await;
            let wide = {
                let _wide = ForcedRankWidth::set(RankWidth::Eight);
                store_bytes(spill_quads(), layout, indexes.clone(), spilled).await
            };
            assert!(narrow == want, "{label}: spilled at width four");
            assert!(wide == want, "{label}: spilled at width eight");
        }
    }
}
