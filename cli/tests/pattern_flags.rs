//! The `match` command's pattern flags: each filters on its own position, and
//! a malformed one is refused under the hint for that flag; its window flags
//! (`--offset`, `--limit`) and `--count`. And the flags of `serialize` that
//! choose the store's layout and indexes.

mod common;

use common::{Scratch, TRIPLE, cli, flag, run};
use std::path::{Path, PathBuf};
use std::process::Output;
use vortex_rdf_core::{IndexType, LayoutStrategy, VortexRdfStore};

const IN_G1: &str = "<http://example.org/s1> <http://example.org/p1> <http://example.org/o1> <http://example.org/g1> .\n";
const IN_DEFAULT: &str = "<http://example.org/s2> <http://example.org/p2> \"o2\"@en .\n";

/// `match -i input name value`.
fn matching(input: &Path, name: &str, value: &str) -> Output {
    cli(
        &[
            Path::new("match"),
            &flag("-i"),
            input,
            &flag(name),
            Path::new(value),
        ],
        &[],
    )
}

/// Each flag binds its own position: a bare IRI or an angle-bracket one, a
/// language-tagged literal, a named graph and the default graph. The RDF
/// source, matched directly, gives the same output as its store.
#[test]
fn each_flag_filters_its_own_position() {
    let scratch = Scratch::new("pattern-flags");
    let rdf = scratch.file("data.nq", &format!("{IN_G1}{IN_DEFAULT}"));
    let store = scratch.path("data.vortex");
    assert!(run("serialize", &rdf, &store).status.success());
    for (name, value, want) in [
        ("--subject", "http://example.org/s2", IN_DEFAULT),
        ("--predicate", "<http://example.org/p1>", IN_G1),
        ("--object", "\"o2\"@en", IN_DEFAULT),
        ("--graph", "http://example.org/g1", IN_G1),
        ("--graph", "default", IN_DEFAULT),
    ] {
        for input in [&store, &rdf] {
            let result = matching(input, name, value);
            assert!(
                result.status.success(),
                "{input:?} {name} {value}: {result:?}"
            );
            assert_eq!(
                String::from_utf8(result.stdout).unwrap(),
                want,
                "{input:?} {name} {value}"
            );
        }
    }
}

/// `match -i input args..`.
fn matching_with(input: &Path, args: &[&str]) -> Output {
    let mut all = vec![Path::new("match"), Path::new("-i"), input];
    all.extend(args.iter().map(Path::new));
    cli(&all, &[])
}

/// `--offset` and `--limit` window the matches in the order the unwindowed
/// match exports them, and `--count` prints how many quads the window holds
/// instead of exporting them: windows inside the matches, past their end and
/// reaching it, over a store and over its RDF source.
#[test]
fn window_flags_narrow_the_matches_and_count_prints_their_number() {
    let scratch = Scratch::new("window-flags");
    let quads: String = (0..5)
        .map(|i| format!("<http://example.org/s{i}> <http://example.org/p> \"o{i}\" .\n"))
        .collect();
    let rdf = scratch.file("data.nq", &format!("{quads}{IN_G1}"));
    let store = scratch.path("data.vortex");
    assert!(run("serialize", &rdf, &store).status.success());
    let pattern = ["--predicate", "http://example.org/p"];
    for input in [&store, &rdf] {
        let all = matching_with(input, &pattern);
        assert!(all.status.success(), "{input:?}: {all:?}");
        let all = String::from_utf8(all.stdout).unwrap();
        let all: Vec<&str> = all.lines().collect();
        assert_eq!(all.len(), 5, "{input:?}: every match");
        for (offset, limit) in [
            (0, Some(2)),
            (1, Some(3)),
            (3, None),
            (4, Some(9)),
            (6, Some(1)),
            (0, Some(0)),
        ] {
            let (offset_text, limit_text) = (offset.to_string(), limit.map(|l| l.to_string()));
            let mut args = pattern.to_vec();
            args.extend(["--offset", offset_text.as_str()]);
            if let Some(limit) = &limit_text {
                args.extend(["--limit", limit.as_str()]);
            }
            let end = limit
                .map_or(all.len(), |limit| offset + limit)
                .min(all.len());
            let want = &all[offset.min(all.len())..end.max(offset.min(all.len()))];
            let tag = format!("{input:?} offset {offset} limit {limit:?}");
            let exported = matching_with(input, &args);
            assert!(exported.status.success(), "{tag}: {exported:?}");
            let exported = String::from_utf8(exported.stdout).unwrap();
            assert_eq!(
                exported.lines().collect::<Vec<_>>(),
                want,
                "{tag}: the quads"
            );
            args.push("--count");
            let counted = matching_with(input, &args);
            assert!(counted.status.success(), "{tag}: {counted:?}");
            assert_eq!(
                String::from_utf8(counted.stdout).unwrap(),
                format!("{}\n", want.len()),
                "{tag}: the count"
            );
        }
    }
}

/// `serialize --layout` and `--indexes` choose the store's layout and its
/// secondary indexes: every value of each flag, and `--indexes` given twice,
/// with the store read back as its input. Every layout under every index set
/// is core's matrix, through the same writer
/// (`tests::unique_quads::test_every_pipeline_builds_each_quad_once`).
#[tokio::test]
async fn serialize_flags_choose_the_layout_and_the_indexes() {
    let scratch = Scratch::new("serialize-flags");
    let input = format!("{IN_G1}{IN_DEFAULT}");
    let rdf = scratch.file("data.nq", &input);
    for (layout, layout_flag, indexes, index_flags) in [
        (LayoutStrategy::Default, "default", vec![], &[][..]),
        (
            LayoutStrategy::TypedObject,
            "typed-object",
            vec![IndexType::SecondaryByCopy],
            &["secondary-by-copy"][..],
        ),
        (
            LayoutStrategy::Dictionary,
            "dictionary",
            vec![IndexType::SecondaryByReference],
            &["secondary-by-reference"][..],
        ),
        (
            LayoutStrategy::Dictionary,
            "dictionary",
            vec![IndexType::SecondaryByCopy, IndexType::SecondaryByReference],
            &["secondary-by-copy", "secondary-by-reference"][..],
        ),
    ] {
        let tag = format!("{layout_flag} {index_flags:?}");
        let store = scratch.path(&format!("{layout_flag}-{}.vortex", index_flags.join("+")));
        let mut args = vec![
            PathBuf::from("serialize"),
            flag("-i"),
            rdf.clone(),
            flag("-o"),
            store.clone(),
            flag("--layout"),
            PathBuf::from(layout_flag),
        ];
        for index in index_flags {
            args.extend([flag("--indexes"), PathBuf::from(index)]);
        }
        let refs: Vec<&Path> = args.iter().map(PathBuf::as_path).collect();
        let result = cli(&refs, &[]);
        assert!(result.status.success(), "{tag}: {result:?}");

        let opened = VortexRdfStore::from_file(&store).await.unwrap();
        assert_eq!(opened.layout(), layout, "{tag}");
        assert_eq!(opened.indexes(), indexes.as_slice(), "{tag}");
        let printed = cli(&[Path::new("deserialize"), &flag("-i"), &store], &[]);
        assert!(printed.status.success(), "{tag}: {printed:?}");
        assert_eq!(String::from_utf8(printed.stdout).unwrap(), input, "{tag}");
    }
}

/// A malformed flag reports its hint, caused by the position core names.
#[test]
fn a_malformed_flag_is_refused_under_its_own_hint() {
    let scratch = Scratch::new("pattern-flags-refused");
    let rdf = scratch.file("data.nt", TRIPLE);
    for (name, value, hint, cause) in [
        (
            "--subject",
            "bad iri",
            "Invalid --subject pattern (expected <iri>, an IRI, or _:blank)",
            "Invalid input: pattern subject: invalid IRI \"bad iri\": ",
        ),
        (
            "--predicate",
            "bad iri",
            "Invalid --predicate pattern (expected <iri> or an IRI)",
            "Invalid input: pattern predicate: invalid IRI \"bad iri\": ",
        ),
        (
            "--object",
            "\"unterminated",
            "Invalid --object pattern (expected <iri>, _:blank, \"literal\", \
             \"literal\"@lang, or \"literal\"^^<datatype>)",
            "Invalid input: pattern object: malformed literal ",
        ),
        (
            "--graph",
            "bad iri",
            "Invalid --graph pattern (expected <iri>, _:blank, or default)",
            "Invalid input: pattern graph: invalid IRI \"bad iri\": ",
        ),
    ] {
        let result = matching(&rdf, name, value);
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(!result.status.success(), "{name}: {result:?}");
        assert!(result.stdout.is_empty(), "{name}: {result:?}");
        assert!(
            stderr.starts_with(&format!("Error: {hint}\n\nCaused by:\n    {cause}")),
            "{name}: {stderr}"
        );
    }
}
