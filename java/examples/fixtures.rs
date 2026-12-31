//! `cargo run -p vortex-rdf-java --example fixtures -- <dir>`: the stores the Java tests open, one per layout
//! and index set (`dictionary.vortex`, `copy.vortex`, `reference.vortex`, `default.vortex`, `typed.vortex`), and
//! `oracle.tsv`, their quads as four tab-separated N-Triples spellings per line (the default graph is an empty
//! field), sorted by spelling, the row order of the stores without a dictionary; `quads.nq`, the same quads as an
//! N-Quads file; `long.vortex`, 10,000 quads of one predicate in the default graph, longer than a default batch;
//! the filter tests' stores (`numbers.vortex`, `people.vortex`, `texts.vortex`) with `filters.tsv`, what their
//! dictionaries answer for every filter case over every code ([`common::FilterCase::line`]);
//! `typed-terms.vortex`, core's typed terms ([`common::typed_terms`]), whose sections and code ranges the Java
//! tests hold written out; and `repeats-copy.vortex` and `repeats-reference.vortex`, quads whose objects repeat
//! ([`common::repeats`]).

#[path = "../tests/common/mod.rs"]
mod common;

fn main() {
    let dir = std::path::PathBuf::from(std::env::args().nth(1).expect("usage: fixtures <dir>"));
    std::fs::create_dir_all(&dir).expect("create the fixture directory");
    let quads = common::quads(150);
    for built in common::builds() {
        common::write(&dir, &built, &quads);
    }
    let oracle: String = quads.iter().map(|q| q.join("\t") + "\n").collect();
    std::fs::write(dir.join("oracle.tsv"), oracle).expect("write the oracle");
    std::fs::write(dir.join("quads.nq"), common::nquads(&quads)).expect("write the quads");
    // `without-counts.vortex`: a Dictionary store written without the optional per-predicate counts (core's
    // fixture of one), whose views have no distinct-count hints.
    std::fs::copy(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../core/src/tests/fixtures/store-dictionary-without-counts.vortex"
        ),
        dir.join("without-counts.vortex"),
    )
    .expect("copy the store without counts");
    let long: Vec<common::Quad> = (0..10_000)
        .map(|i| {
            [
                format!("<http://example.org/s{i}>"),
                "<http://example.org/p>".to_string(),
                format!("<http://example.org/o{i}>"),
                String::new(),
            ]
        })
        .collect();
    let built = common::Built {
        name: "long",
        layout: vortex_rdf_core::LayoutStrategy::Dictionary,
        indexes: vec![],
    };
    common::write(&dir, &built, &long);
    let mut filters = String::new();
    for (built, quads) in common::filter_stores() {
        let path = common::write(&dir, &built, &quads);
        let every = common::every_code(&path);
        for case in common::filter_cases() {
            let answer = common::reference_filter(&path, false, &case, &every);
            filters += &case.line(built.name, &answer);
        }
    }
    std::fs::write(dir.join("filters.tsv"), filters).expect("write the filter answers");
    let (built, quads) = common::typed_terms();
    common::write(&dir, &built, &quads);
    for (built, quads) in common::repeats() {
        common::write(&dir, &built, &quads);
    }
}
