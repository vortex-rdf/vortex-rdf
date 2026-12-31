use super::*;
use std::os::unix::fs::{PermissionsExt as _, symlink};

const MODE_MASK: u32 = 0o7777;

fn mode_of(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & MODE_MASK
}

fn is_link(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .unwrap()
        .file_type()
        .is_symlink()
}

/// The number of quads the store file at `path` holds, opened mapped.
async fn stored_size(path: &Path) -> usize {
    VortexRdfStore::from_file(path)
        .await
        .unwrap()
        .size()
        .await
        .unwrap()
}

/// `error` is an I/O error of kind `PermissionDenied`.
fn assert_permission_denied(error: &VortexRdfError) {
    assert!(
        matches!(error, VortexRdfError::Io(e) if e.kind() == std::io::ErrorKind::PermissionDenied),
        "{error}"
    );
}

async fn rebuild(path: &Path, quads: Vec<Quad>) -> crate::error::Result<()> {
    crate::io::quads_stream_to_vortex_file(
        quad_stream(quads),
        path,
        LayoutStrategy::Default,
        vec![],
    )
    .await
}

/// `dir/versions/v3.vortex` holding twelve quads, and `dir/current` a
/// relative link to it.
async fn versioned_store() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let versions = dir.path().join("versions");
    std::fs::create_dir(&versions).unwrap();
    let v3 = versions.join("v3.vortex");
    crate::io::quads_stream_to_vortex_file(
        quad_stream(modular_quads(12, 3, 4)),
        &v3,
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await
    .unwrap();
    let current = dir.path().join("current");
    symlink("versions/v3.vortex", &current).unwrap();
    (dir, v3, current)
}

/// A store written through a link replaces the file the link points to
/// and leaves the link as it was; nothing else is left beside either.
#[tokio::test]
async fn test_a_symlink_to_a_store_keeps_its_link() {
    let (dir, v3, current) = versioned_store().await;

    rebuild(&current, modular_quads(5, 2, 2)).await.unwrap();

    assert!(is_link(&current), "the link must survive the rebuild");
    assert_eq!(
        std::fs::read_link(&current).unwrap(),
        PathBuf::from("versions/v3.vortex")
    );
    assert!(!is_link(&v3));
    for path in [&current, &v3] {
        let store = VortexRdfStore::from_file(path).await.unwrap();
        assert_eq!(store.size().await.unwrap(), 5, "{path:?}");
        assert_eq!(store.layout(), LayoutStrategy::Default, "{path:?}");
    }
    assert_eq!(
        entries(dir.path()),
        vec![current.clone(), dir.path().join("versions")]
    );
    assert_eq!(entries(&dir.path().join("versions")), vec![v3]);
}

/// Absolute targets and chains of links are followed to the file at the
/// end, and every link on the way stays.
#[tokio::test]
async fn test_a_chain_of_symlinks_is_followed_to_the_end() {
    let (dir, v3, current) = versioned_store().await;
    std::fs::remove_file(&current).unwrap();
    symlink(&v3, &current).unwrap(); // absolute
    let latest = dir.path().join("latest");
    symlink("current", &latest).unwrap(); // a link to a link

    rebuild(&latest, modular_quads(7, 2, 2)).await.unwrap();

    assert!(is_link(&latest) && is_link(&current) && !is_link(&v3));
    assert_eq!(
        std::fs::read_link(&latest).unwrap(),
        PathBuf::from("current")
    );
    assert_eq!(std::fs::read_link(&current).unwrap(), v3);
    assert_eq!(stored_size(&v3).await, 7);
}

/// A link to a file that is not there yet is written through: the file is
/// created where the link points.
#[tokio::test]
async fn test_a_dangling_symlink_gets_its_target_created() {
    let dir = tempfile::tempdir().unwrap();
    let versions = dir.path().join("versions");
    std::fs::create_dir(&versions).unwrap();
    let next = dir.path().join("next");
    symlink("versions/v4.vortex", &next).unwrap();

    rebuild(&next, modular_quads(6, 2, 2)).await.unwrap();

    assert!(is_link(&next));
    let v4 = versions.join("v4.vortex");
    assert!(!is_link(&v4));
    assert_eq!(stored_size(&next).await, 6);
    assert_eq!(entries(&versions), vec![v4]);
}

/// A link that ends at a directory, or never ends, is refused before the
/// input is read, and nothing is replaced.
#[tokio::test]
async fn test_a_symlink_to_a_directory_or_a_loop_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let target_dir = dir.path().join("target");
    std::fs::create_dir(&target_dir).unwrap();
    let to_dir = dir.path().join("to-dir");
    symlink("target", &to_dir).unwrap();
    let (a, b) = (dir.path().join("a"), dir.path().join("b"));
    symlink("b", &a).unwrap();
    symlink("a", &b).unwrap();

    for (path, what) in [(&to_dir, "to a directory"), (&a, "loop")] {
        let polled = Arc::new(AtomicBool::new(false));
        let error = crate::io::quads_stream_to_vortex_file(
            recording_stream(polled.clone()),
            path,
            LayoutStrategy::Default,
            vec![],
        )
        .await
        .expect_err(what);
        assert!(matches!(error, VortexRdfError::Io(_)), "{what}: {error}");
        assert!(!polled.load(Ordering::SeqCst), "{what}: the input was read");
        assert!(is_link(path), "{what}: the link was replaced");
    }
    assert_eq!(entries(&target_dir), Vec::<PathBuf>::new());
}

/// The new store has the permission bits of the one it replaces, however
/// restrictive or permissive they are.
#[tokio::test]
async fn test_a_rebuild_keeps_the_permission_bits_of_the_store_it_replaces() {
    for mode in [0o600, 0o640, 0o664, 0o755] {
        let (_dir, path) =
            write_store_file(modular_quads(12, 3, 4), LayoutStrategy::Default, vec![]).await;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();

        rebuild(&path, modular_quads(5, 2, 2)).await.unwrap();

        assert_eq!(mode_of(&path), mode, "{mode:o}");
        assert_eq!(stored_size(&path).await, 5);
    }
}

/// Through a link, the permissions are those of the file it ends at.
#[tokio::test]
async fn test_a_rebuild_through_a_symlink_keeps_the_targets_permissions() {
    let (_dir, v3, current) = versioned_store().await;
    std::fs::set_permissions(&v3, std::fs::Permissions::from_mode(0o640)).unwrap();

    rebuild(&current, modular_quads(5, 2, 2)).await.unwrap();

    // v3 is the file that was replaced (it holds the new five quads), and
    // it kept its bits.
    assert_eq!(stored_size(&v3).await, 5);
    assert_eq!(mode_of(&v3), 0o640);
}

/// A path with no store yet gets the permissions any new file does.
#[tokio::test]
async fn test_a_fresh_path_gets_the_default_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("plain");
    std::fs::File::create(&plain).unwrap();
    let path = dir.path().join("store.vortex");

    rebuild(&path, modular_quads(5, 2, 2)).await.unwrap();

    assert_eq!(mode_of(&path), mode_of(&plain));
}

/// While the replacement is being written it already has the old store's
/// permissions, so a private store is never copied into a more readable
/// temp file.
#[tokio::test]
async fn test_the_temp_file_has_the_old_permissions_while_it_is_written() {
    use vortex_io::VortexWrite as _;

    let (dir, path) =
        write_store_file(modular_quads(12, 3, 4), LayoutStrategy::Default, vec![]).await;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let watched = dir.path().to_path_buf();
    let store = path.clone();

    write_store_atomically(&path, |mut writer| async move {
        writer.write_all(b"half a store".to_vec()).await?;
        let temp = entries(&watched)
            .into_iter()
            .find(|entry| *entry != store)
            .expect("the temp file exists while the store is written");
        assert_eq!(mode_of(&temp), 0o600);
        Ok(())
    })
    .await
    .unwrap();

    assert_eq!(mode_of(&path), 0o600);
}

/// A temp file that stands in for an existing store is born private
/// (`0o600`), whatever the umask would give a new file, so no byte of a
/// private store is ever in a file others can read, not even before the
/// old permissions are copied on. A temp for a fresh path gets what any
/// new file gets.
#[tokio::test]
async fn test_a_temp_standing_in_for_a_store_is_born_private() {
    use crate::io::pending::create_temp;

    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("plain");
    std::fs::File::create(&plain).unwrap();
    let default = mode_of(&plain);
    if default == 0o600 {
        eprintln!("skipped: the umask already makes new files private");
        return;
    }
    let replacing = dir.path().join("replacing.tmp");
    let fresh = dir.path().join("fresh.tmp");

    create_temp(&replacing, true).unwrap();
    create_temp(&fresh, false).unwrap();

    assert_eq!(mode_of(&replacing), 0o600);
    assert_eq!(mode_of(&fresh), default);
}

/// Make `path` read-only, and say whether the process can write it anyway
/// (root and `CAP_DAC_OVERRIDE` bypass the mode): the refusal can only be
/// observed where the mode is honoured.
fn read_only_is_honoured(path: &Path) -> bool {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o444)).unwrap();
    let bypassed = std::fs::OpenOptions::new().write(true).open(path).is_ok();
    if bypassed {
        eprintln!("skipped: this process can write a 0444 file (root?)");
    }
    !bypassed
}

/// A store the process cannot write is never replaced, as `File::create`
/// never replaced one: the rebuild is refused with `PermissionDenied`
/// naming the path, before any input is read, and the store stays
/// byte-identical with nothing left beside it.
#[tokio::test]
async fn test_a_store_the_process_cannot_write_is_never_replaced() {
    let (dir, path) =
        write_store_file(modular_quads(12, 3, 4), LayoutStrategy::Default, vec![]).await;
    if !read_only_is_honoured(&path) {
        return;
    }
    let before = std::fs::read(&path).unwrap();
    let polled = Arc::new(AtomicBool::new(false));

    let error = crate::io::quads_stream_to_vortex_file(
        recording_stream(polled.clone()),
        &path,
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await
    .expect_err("a read-only store must not be replaced");

    assert_permission_denied(&error);
    assert!(
        error.to_string().contains(&format!("{path:?}")),
        "the error must name the path: {error}"
    );
    assert!(
        !polled.load(Ordering::SeqCst),
        "the input was read although the store cannot be replaced"
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(mode_of(&path), 0o444);
    assert_eq!(entries(dir.path()), vec![path.clone()]);
}

/// Through a link, the file the link ends at is the one probed: a link to
/// a read-only store is refused and left as it was, and so is the store.
#[tokio::test]
async fn test_a_symlink_to_a_store_the_process_cannot_write_is_refused() {
    let (dir, v3, current) = versioned_store().await;
    if !read_only_is_honoured(&v3) {
        return;
    }
    let before = std::fs::read(&v3).unwrap();

    let error = rebuild(&current, modular_quads(5, 2, 2))
        .await
        .expect_err("a read-only store must not be replaced");

    assert_permission_denied(&error);
    assert!(
        error.to_string().contains(&format!("{current:?}")),
        "the error must name the path it was asked to write: {error}"
    );
    assert!(is_link(&current));
    assert_eq!(std::fs::read(&v3).unwrap(), before);
    assert_eq!(entries(&dir.path().join("versions")), vec![v3]);
}

/// Puts a directory's mode back when dropped, so the temp directory can
/// still be removed whatever a test did to it.
struct RestoreMode {
    path: PathBuf,
    mode: u32,
}

impl RestoreMode {
    fn new(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
            mode: mode_of(path),
        }
    }
}

impl Drop for RestoreMode {
    fn drop(&mut self) {
        let _ = std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(self.mode));
    }
}

/// Make `path` a directory the process cannot create files in (`0o555`)
/// until the guard drops. `None` where the process creates files in such
/// a directory anyway (root): the refusal can only be observed where the
/// mode is honoured.
fn read_only_dir(path: &Path) -> Option<RestoreMode> {
    let restore = RestoreMode::new(path);
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o555)).unwrap();
    let probe = path.join("probe");
    if std::fs::File::create(&probe).is_ok() {
        std::fs::remove_file(&probe).unwrap();
        eprintln!("skipped: this process can create files in a 0555 directory (root?)");
        return None;
    }
    Some(restore)
}

/// The replacement also needs the directory (the temp file is created
/// beside the store, then renamed over it), so a writable store file in a
/// directory that takes no new files is refused too: with
/// `PermissionDenied` naming the path, before any input is read, and the
/// store stays byte-identical with nothing left beside it.
#[tokio::test]
async fn test_a_store_in_a_directory_the_process_cannot_write_is_never_replaced() {
    let (dir, path) =
        write_store_file(modular_quads(12, 3, 4), LayoutStrategy::Default, vec![]).await;
    let before = std::fs::read(&path).unwrap();
    let Some(_read_only) = read_only_dir(dir.path()) else {
        return;
    };
    let polled = Arc::new(AtomicBool::new(false));

    let error = crate::io::quads_stream_to_vortex_file(
        recording_stream(polled.clone()),
        &path,
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await
    .expect_err("a store in a read-only directory must not be replaced");

    assert_permission_denied(&error);
    assert!(
        error.to_string().contains(&format!("{path:?}")),
        "the error must name the path: {error}"
    );
    assert!(
        !polled.load(Ordering::SeqCst),
        "the input was read although the store cannot be replaced"
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(entries(dir.path()), vec![path.clone()]);
}

/// A write's spill runs go where its temp file goes — beside the file it
/// replaces, links followed — not beside the link it was asked to write
/// through. Through `current -> versions/v3.vortex` in a directory that
/// takes no new files, the write succeeds because `versions/` does, and
/// nothing is left in either directory. The run directory is named after
/// the file it sits beside, not after the link.
#[tokio::test]
async fn test_a_write_through_a_link_spills_beside_the_file_it_replaces() {
    // `VORTEX_RDF_SPILL_DIR` outranks any placement by design: only assert
    // the default placement when it is absent.
    if std::env::var_os("VORTEX_RDF_SPILL_DIR").is_some() {
        eprintln!("skipped: VORTEX_RDF_SPILL_DIR is set");
        return;
    }
    let (dir, v3, current) = versioned_store().await;
    let Some(_read_only) = read_only_dir(dir.path()) else {
        return;
    };
    let _spills = every_build_spills();
    let rec = Recorder::start();

    rebuild(&current, modular_quads(13, 3, 4))
        .await
        .expect("the link's directory takes no spill runs, the target's directory does");

    assert!(is_link(&current) && !is_link(&v3));
    assert_eq!(stored_size(&v3).await, 13);
    let versions = dir.path().join("versions");
    let spilled = last_spill_dir(&rec);
    assert_eq!(spilled.parent(), Some(versions.as_path()));
    let name = spilled.file_name().unwrap().to_string_lossy().into_owned();
    assert!(name.starts_with(".v3.vortex.spill-"), "{name}");
    assert_eq!(entries(dir.path()), vec![current.clone(), versions.clone()]);
    assert_eq!(entries(&versions), vec![v3]);
}

/// A spill run that cannot be written fails with an error that names the
/// directory it was to be written in and the `VORTEX_RDF_SPILL_DIR` way
/// out (a writable directory), and keeps the I/O error's kind: here, a
/// run file in a directory that takes no new files.
#[test]
fn test_spill_write_error_names_the_directory_and_the_hint() {
    use crate::store::builders::runs::RecordWriter;
    let dir = tempfile::tempdir().unwrap();
    let Some(_read_only) = read_only_dir(dir.path()) else {
        return;
    };

    let error = RecordWriter::create(&dir.path().join("quads_run_0.bin"))
        .err()
        .expect("a directory that takes no new files takes no spill run");

    assert_permission_denied(&error);
    let message = error.to_string();
    assert!(
        message.contains(&dir.path().display().to_string()),
        "{message}"
    );
    assert!(
        message.ends_with("; set VORTEX_RDF_SPILL_DIR to a writable directory"),
        "{message}"
    );
}

/// A run directory that cannot be created fails the same way, naming the
/// directory it was to be created in: `.` for the working directory, the
/// one a bare relative output path is in.
#[test]
fn test_spill_directory_error_names_the_directory_and_the_hint() {
    use crate::store::builders::spill::{TempRunsGuard, make_run_dir, spill_io_error};
    // `VORTEX_RDF_SPILL_DIR` outranks the base by design: only assert
    // where it is absent.
    if std::env::var_os("VORTEX_RDF_SPILL_DIR").is_some() {
        eprintln!("skipped: VORTEX_RDF_SPILL_DIR is set");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let Some(_read_only) = read_only_dir(dir.path()) else {
        return;
    };

    let error = make_run_dir(TempRunsGuard::new(None, Some(dir.path())).path())
        .expect_err("a directory that takes no new files takes no run directory");

    assert_permission_denied(&error);
    let message = error.to_string();
    assert!(
        message.contains(&dir.path().display().to_string()),
        "{message}"
    );
    assert!(
        message.ends_with("; set VORTEX_RDF_SPILL_DIR to a writable directory"),
        "{message}"
    );
    let in_cwd = spill_io_error(
        Path::new(""),
        "directory creation",
        std::io::ErrorKind::PermissionDenied.into(),
    );
    assert!(in_cwd.to_string().contains(" failed in .: "), "{in_cwd}");
}

/// A serialization to a file spills beside it, on the volume that takes
/// the store: the run directory is a hidden sibling named after the
/// output, and it is gone once the write is done.
#[tokio::test]
async fn test_serialize_spills_beside_the_output() {
    // `VORTEX_RDF_SPILL_DIR` outranks any placement by design: only assert
    // the default placement when it is absent.
    if std::env::var_os("VORTEX_RDF_SPILL_DIR").is_some() {
        eprintln!("skipped: VORTEX_RDF_SPILL_DIR is set");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.vortex");
    let _spills = every_build_spills();
    let rec = Recorder::start();

    rebuild(&path, modular_quads(12, 3, 4)).await.unwrap();

    let spilled = last_spill_dir(&rec);
    assert_eq!(spilled.parent(), Some(dir.path()));
    let name = spilled.file_name().unwrap().to_string_lossy().into_owned();
    assert!(name.starts_with(".out.vortex.spill-"), "{name}");
    assert_eq!(entries(dir.path()), vec![path]);
}
