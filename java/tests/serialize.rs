//! [`serialize_rdf`] against core's writer: the bytes of every layout and index set, where the format comes from, and
//! what each failure is and leaves behind.

mod common;

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use common::{Built, nquads, quads, write};
use vortex_rdf_core::{IndexType, LayoutStrategy, Result, VortexRdfError};
use vortex_rdf_jni::engine::Store;
use vortex_rdf_jni::serialize::serialize_rdf;

/// Two quads, in a document only a Turtle parser reads.
const TURTLE: &str = "@prefix ex: <http://example.org/> .\nex:s ex:p ex:o , \"v\" .\n";

/// A `name` in `dir` holding `text`.
fn file(dir: &Path, name: &str, text: &str) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, text).unwrap();
    path
}

/// The names in `dir`, sorted: a temp file a build left would be among them.
fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// `input` written to `output` with the Java call's defaults: the extension's format, the Dictionary layout and no
/// index.
fn serialize(input: &Path, output: &Path) -> Result<()> {
    serialize_rdf(input, output, None, "dictionary", &[])
}

/// The number of quads in the store at `path`.
fn size(path: &Path) -> u64 {
    Store::open(path.to_str().unwrap(), false).unwrap().size()
}

#[test]
fn a_store_is_written_byte_for_byte_as_core_writes_it() {
    let quads = quads(400);
    let dir = tempfile::tempdir().unwrap();
    let input = file(dir.path(), "quads.nq", &nquads(&quads));
    let output = dir.path().join("written.vortex");
    for layout in [
        LayoutStrategy::Dictionary,
        LayoutStrategy::Default,
        LayoutStrategy::TypedObject,
    ] {
        for indexes in [
            vec![],
            vec![IndexType::SecondaryByCopy],
            vec![IndexType::SecondaryByReference],
            vec![IndexType::SecondaryByCopy, IndexType::SecondaryByReference],
        ] {
            let names: Vec<String> = indexes.iter().map(ToString::to_string).collect();
            let tag = format!("{layout} {names:?}");
            let name = "core";
            let core = write(
                dir.path(),
                &Built {
                    name,
                    layout,
                    indexes,
                },
                &quads,
            );
            serialize_rdf(&input, &output, None, &layout.to_string(), &names)
                .unwrap_or_else(|e| panic!("{tag}: {e}"));
            assert!(
                fs::read(&output).unwrap() == fs::read(core).unwrap(),
                "{tag}: other bytes than core's"
            );
        }
    }
    assert_eq!(
        names(dir.path()),
        ["core.vortex", "quads.nq", "written.vortex"]
    );
}

#[test]
fn the_format_is_the_extensions_unless_one_is_given() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("out.vortex");
    let detected = file(dir.path(), "data.ttl", TURTLE);
    serialize(&detected, &output).unwrap();
    assert_eq!(size(&output), 2);
    // Without an extension, and against one that says otherwise.
    for name in ["data", "data.nt"] {
        fs::remove_file(&output).unwrap();
        let input = file(dir.path(), name, TURTLE);
        serialize_rdf(&input, &output, Some("turtle"), "dictionary", &[])
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(size(&output), 2, "{name}");
    }
}

#[test]
fn a_failure_is_typed_by_its_cause_and_leaves_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let input = file(dir.path(), "data.ttl", TURTLE);
    let malformed = file(dir.path(), "malformed.ttl", &format!("{TURTLE}ex:s ex:p"));
    let unnamed = file(dir.path(), "data", TURTLE);
    let folder = dir.path().join("folder.ttl");
    fs::create_dir(&folder).unwrap();
    let output = dir.path().join("out.vortex");
    let missing = dir.path().join("missing.ttl");
    let before = names(dir.path());
    let by_copy = "secondary-by-copy".to_string();

    // The caller's: a name nothing goes by, or a format nothing tells. No file is asked, not even a missing one.
    for (input, format, layout, index, message) in [
        (
            &missing,
            Some("nope"),
            "dictionary",
            &by_copy,
            "unknown RDF format \"nope\"",
        ),
        (
            &missing,
            None,
            "nope",
            &by_copy,
            "unknown layout strategy \"nope\"",
        ),
        (
            &missing,
            None,
            "dictionary",
            &"nope".to_string(),
            "unknown index type \"nope\"",
        ),
        (&unnamed, None, "dictionary", &by_copy, "data\""),
    ] {
        let indexes = std::slice::from_ref(index);
        let error = serialize_rdf(input, &output, format, layout, indexes).unwrap_err();
        assert!(
            matches!(error, VortexRdfError::InvalidInput(_)),
            "{message}: {error:?}"
        );
        assert!(error.to_string().contains(message), "{message}: {error}");
        assert_eq!(names(dir.path()), before, "{message}");
    }

    // The files': each error names the file it is about.
    let nowhere = dir.path().join("nowhere").join("out.vortex");
    #[cfg(target_os = "linux")]
    let full = PathBuf::from("/dev/full");
    for (input, output, about, kind) in [
        (&missing, &output, &missing, ErrorKind::NotFound),
        #[cfg(unix)]
        (&folder, &output, &folder, ErrorKind::IsADirectory),
        (&input, &nowhere, &nowhere, ErrorKind::NotFound),
        (&input, &folder, &folder, ErrorKind::IsADirectory),
        // Opened and only then found to have no room, as a volume that fills up is.
        #[cfg(target_os = "linux")]
        (&input, &full, &full, ErrorKind::StorageFull),
    ] {
        match serialize(input, output).unwrap_err() {
            VortexRdfError::Io(e) => {
                assert_eq!(e.kind(), kind, "{about:?}: {e}");
                assert!(e.to_string().contains(&format!("{about:?}")), "{e}");
            }
            other => panic!("{about:?}: expected an Io error, got {other:?}"),
        }
        assert_eq!(names(dir.path()), before, "{about:?}");
    }

    // The document's.
    match serialize(&malformed, &output).unwrap_err() {
        VortexRdfError::Deserialization(e) => assert!(e.starts_with("Parse error"), "{e}"),
        other => panic!("expected a parse error, got {other:?}"),
    }
    assert_eq!(names(dir.path()), before);
}

#[test]
fn a_store_is_replaced_only_by_a_whole_one() {
    let dir = tempfile::tempdir().unwrap();
    let output = file(dir.path(), "out.vortex", "the old store");
    let malformed = file(dir.path(), "malformed.ttl", &format!("{TURTLE}ex:s ex:p"));
    serialize(&malformed, &output).unwrap_err();
    assert_eq!(fs::read(&output).unwrap(), b"the old store");
    let input = file(dir.path(), "data.ttl", TURTLE);
    serialize(&input, &output).unwrap();
    assert_eq!(size(&output), 2);
}
