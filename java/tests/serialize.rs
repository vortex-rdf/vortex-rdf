//! [`serialize_rdf`] against core's writer: the bytes of every layout and index set, where the format comes from,
//! what each failure is and leaves behind, and what stops at a cancel.

mod common;

use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use common::{Built, nquads, quads, write};
use vortex_rdf_core::blocking::Token;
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

/// The names in `dir`, sorted: a temp file or a spill directory a build left would be among them.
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
fn serialize(input: &Path, output: &Path, token: Option<&Token>) -> Result<()> {
    serialize_rdf(input, output, None, "dictionary", &[], token)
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
            serialize_rdf(&input, &output, None, &layout.to_string(), &names, None)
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
    serialize(&detected, &output, None).unwrap();
    assert_eq!(size(&output), 2);
    // Without an extension, and against one that says otherwise.
    for name in ["data", "data.nt"] {
        fs::remove_file(&output).unwrap();
        let input = file(dir.path(), name, TURTLE);
        serialize_rdf(&input, &output, Some("turtle"), "dictionary", &[], None)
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
        let error = serialize_rdf(input, &output, format, layout, indexes, None).unwrap_err();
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
        match serialize(input, output, None).unwrap_err() {
            VortexRdfError::Io(e) => {
                assert_eq!(e.kind(), kind, "{about:?}: {e}");
                assert!(e.to_string().contains(&format!("{about:?}")), "{e}");
            }
            other => panic!("{about:?}: expected an Io error, got {other:?}"),
        }
        assert_eq!(names(dir.path()), before, "{about:?}");
    }

    // The document's.
    match serialize(&malformed, &output, None).unwrap_err() {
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
    serialize(&malformed, &output, None).unwrap_err();
    assert_eq!(fs::read(&output).unwrap(), b"the old store");
    let input = file(dir.path(), "data.ttl", TURTLE);
    serialize(&input, &output, None).unwrap();
    assert_eq!(size(&output), 2);
}

#[test]
fn a_cancelled_token_refuses_a_build() {
    let dir = tempfile::tempdir().unwrap();
    let input = file(dir.path(), "data.ttl", TURTLE);
    let token = Token::new();
    token.cancel();
    let error = serialize(&input, &dir.path().join("out.vortex"), Some(&token)).unwrap_err();
    assert!(matches!(error, VortexRdfError::Cancelled), "{error:?}");
    assert_eq!(names(dir.path()), ["data.ttl"]);
}

/// Cancels in the middle of a build: a pipe holds it where the cancel finds it. The pipe's other end is on a thread
/// of its own, which waits for the build to open the pipe and is left behind if it never does.
#[cfg(unix)]
mod cancels {
    use std::io::{Read, Write};
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    use super::*;

    /// How long a pipe's other end goes on for a build that does not stop.
    const PATIENCE: Duration = Duration::from_secs(30);

    /// Makes a pipe at `path` with `mkfifo`; false when the tool is not there.
    fn make_pipe(path: &Path) -> bool {
        let made = std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .is_ok_and(|status| status.success());
        if !made {
            eprintln!("skipped: mkfifo is not available");
        }
        made
    }

    /// The build is reading its input, an endless one, when the cancel comes: it reads no further, and the store it
    /// would have replaced is as it was.
    #[test]
    fn a_cancel_stops_the_read_of_the_input() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.nq");
        if !make_pipe(&input) {
            return;
        }
        let output = file(dir.path(), "out.vortex", "the old store");
        let before = names(dir.path());
        let token = Token::new();
        let writer = thread::spawn({
            let (input, token) = (input.clone(), token.clone());
            move || {
                let mut pipe = File::create(input).unwrap();
                let quads =
                    b"<http://example.org/s> <http://example.org/p> \"o\" .\n".repeat(1_000);
                // More than a pipe holds, so the build has read some of it.
                for _ in 0..10 {
                    pipe.write_all(&quads).unwrap();
                }
                token.cancel();
                // The build closes the pipe when it stops, and the next write fails.
                let start = Instant::now();
                while start.elapsed() < PATIENCE {
                    if pipe.write_all(&quads).is_err() {
                        return true;
                    }
                }
                false
            }
        });
        let error = serialize(&input, &output, Some(&token)).unwrap_err();
        assert!(matches!(error, VortexRdfError::Cancelled), "{error:?}");
        assert!(writer.join().unwrap(), "the build read on after the cancel");
        assert_eq!(names(dir.path()), before);
        assert_eq!(fs::read(&output).unwrap(), b"the old store");
    }

    /// The build is waiting on its output, a pipe that takes no more, when the cancel comes: the wait ends.
    #[test]
    fn a_cancel_stops_the_write_of_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("pipe");
        if !make_pipe(&output) {
            return;
        }
        // A store several times what a pipe holds: its literals share nothing.
        let quads: String = (0..20_000u64)
            .map(|i| {
                let text = i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
                format!(
                    "<http://example.org/s{i}> <http://example.org/p> \"{text:016x}{:016x}\" .\n",
                    text.swap_bytes()
                )
            })
            .collect();
        let input = file(dir.path(), "data.nq", &quads);
        let token = Token::new();
        let (returned, end) = mpsc::channel();
        thread::spawn({
            let (output, token) = (output.clone(), token.clone());
            move || {
                let mut pipe = File::open(output).unwrap();
                // The first byte says that the store is being written. The rest stays in the pipe, which is held
                // open until the build has returned.
                pipe.read_exact(&mut [0]).unwrap();
                token.cancel();
                let _ = end.recv_timeout(PATIENCE);
            }
        });
        let result = serialize(&input, &output, Some(&token));
        let _ = returned.send(());
        let error = result.unwrap_err();
        assert!(matches!(error, VortexRdfError::Cancelled), "{error:?}");
    }
}
