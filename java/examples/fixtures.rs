//! `cargo run -p vortex-rdf-java --example fixtures -- <dir>`: the stores the Java tests open, one per layout
//! and index set (`dictionary.vortex`, `copy.vortex`, `reference.vortex`, `default.vortex`, `typed.vortex`), and
//! `oracle.tsv`, their quads as four tab-separated N-Triples spellings per line (the default graph is an empty
//! field), in the stores' row order; and `long.vortex`, 10,000 quads of one predicate in the default graph, longer
//! than a default batch.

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
}
