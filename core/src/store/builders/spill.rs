//! Temp-file spill machinery behind the out-of-core builder: the per-build
//! run directory ([`TempRunsGuard`]), where it is placed, when it is removed
//! ([`RunsRemoval`]), and the error a failed spill reports. The runs written
//! into it, term-id quad runs and index-entry runs, are [`runs`](super::runs).

use std::ffi::{OsStr, OsString};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::DEFAULT_FAN_IN;
use crate::error::{Result, VortexRdfError};
use crate::observe::observe;

/// Environment variable overriding where spill directories are created: a
/// volume with room for runs that exist because the data outgrew memory (the
/// OS temp dir is often a size-capped, RAM-backed tmpfs).
const SPILL_DIR_ENV: &str = "VORTEX_RDF_SPILL_DIR";

/// The parent-directory precedence behind [`TempRunsGuard::new`]: the env
/// override (empty counts as unset), then `base`, then the OS temp dir.
fn resolve_spill_parent(env_override: Option<std::ffi::OsString>, base: Option<&Path>) -> PathBuf {
    env_override
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| base.map(Path::to_path_buf))
        .unwrap_or_else(std::env::temp_dir)
}

/// A spill run's I/O failure: `what` failed in `dir` (shown as `.`, the
/// working directory, when empty). The error keeps the I/O error's kind, and
/// its message names the directory and the way out: the open-file limit when
/// the process is out of file descriptors (a pass creates its output while
/// its inputs are open), else a [`SPILL_DIR_ENV`] directory with more room
/// when the volume or a quota is full, a writable one otherwise.
pub(crate) fn spill_io_error(dir: &Path, what: &str, e: std::io::Error) -> VortexRdfError {
    let dir = shown_dir(dir).display();
    let hint = if out_of_descriptors(&e) {
        descriptor_hint()
    } else {
        let room = match e.kind() {
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded => "a directory with more room",
            _ => "a writable directory",
        };
        format!("set {SPILL_DIR_ENV} to {room}")
    };
    VortexRdfError::Io(std::io::Error::new(
        e.kind(),
        format!("spill run {what} failed in {dir}: {e}; {hint}"),
    ))
}

/// A spill run that cannot be opened for its merge: the error keeps the I/O
/// error's kind and names the directory the run is in (shown as `.` when
/// empty). When the process is out of file descriptors the message says to
/// raise the open-file limit ([`descriptor_hint`]); `VORTEX_RDF_SPILL_DIR`
/// would not help there, and is not suggested.
pub(crate) fn spill_open_error(dir: &Path, e: std::io::Error) -> VortexRdfError {
    let dir = shown_dir(dir).display();
    let hint = if out_of_descriptors(&e) {
        format!("; {}", descriptor_hint())
    } else {
        String::new()
    };
    VortexRdfError::Io(std::io::Error::new(
        e.kind(),
        format!("spill run open failed in {dir}: {e}{hint}"),
    ))
}

/// `dir` as a message shows it: `.`, the working directory, when empty.
fn shown_dir(dir: &Path) -> &Path {
    if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    }
}

/// The way out of an open-file limit: a merge opens up to
/// [`DEFAULT_FAN_IN`] runs at once.
fn descriptor_hint() -> String {
    format!(
        "a merge opens up to {DEFAULT_FAN_IN} spill runs at once: raise the open-file limit (ulimit -n)"
    )
}

/// Whether `e` is the process's or the system's open-file limit (`EMFILE`,
/// `ENFILE`: 24 and 23 on Linux and macOS).
fn out_of_descriptors(e: &std::io::Error) -> bool {
    cfg!(unix) && matches!(e.raw_os_error(), Some(23 | 24))
}

/// The longest file name, in bytes, the common filesystems take.
const MAX_NAME_BYTES: usize = 255;

/// A unique spill directory for one build's runs, named up front and made with
/// the first of them ([`make_run_dir`]). It is deleted when the guard drops, so
/// the runs go even when the chunk stream is abandoned unfinished.
pub(crate) struct TempRunsGuard {
    dir: PathBuf,
}

impl TempRunsGuard {
    /// The run directory's name, under the spill parent and after the file the
    /// build writes: `.<output>.spill-<uuid>`, by default a hidden sibling of
    /// the output, or `.vortex-rdf.spill-<uuid>` when there is no output name
    /// (a build into memory or into a caller's writer) or it would make the
    /// directory's name longer than a file name may be.
    ///
    /// The parent is, in precedence order: the `VORTEX_RDF_SPILL_DIR`
    /// environment variable, the caller's `base` (a build that writes a file
    /// passes its temp file's directory, beside the file it writes or
    /// replaces, so spills share the output's volume), then
    /// [`std::env::temp_dir`]. Never the working directory: an embedding
    /// server or binding can run with any cwd, even a read-only one.
    pub(crate) fn new(output: Option<&OsStr>, base: Option<&Path>) -> Self {
        let parent = resolve_spill_parent(std::env::var_os(SPILL_DIR_ENV), base);
        let suffix = format!(".spill-{}", uuid::Uuid::new_v4());
        let output = output
            .filter(|output| 1 + output.len() + suffix.len() <= MAX_NAME_BYTES)
            .unwrap_or(OsStr::new("vortex-rdf"));
        let mut name = OsString::from(".");
        name.push(output);
        name.push(suffix);
        Self {
            dir: parent.join(name),
        }
    }

    /// The directory spill files go in.
    pub(crate) fn path(&self) -> &Path {
        &self.dir
    }

    /// Delete the directory and the runs in it, as far as they can be.
    fn remove(&self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Drop for TempRunsGuard {
    fn drop(&mut self) {
        self.remove();
    }
}

/// Make `dir`, the run directory a [`TempRunsGuard`] names. A build does so for
/// its first run of quads, which every other file it spills follows: one whose
/// quads fit a run and its terms a batch leaves the disk alone, and needs no
/// writable place.
pub(crate) fn make_run_dir(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir)
        .map_err(|e| spill_io_error(dir.parent().unwrap_or(dir), "directory creation", e))?;
    observe!(Spilled(dir.to_path_buf()));
    Ok(())
}

/// Deletes a build's run directory when dropped, whoever still holds the
/// directory's guard. Vortex's file writer reads the runs on a task it spawns,
/// which a write that fails or is dropped stops only at the task's next
/// await: the directory would outlive the write, and stay for good if the
/// process ended first. A run the task writes or keeps open meanwhile goes
/// with the guard, once the task lets go of it.
pub(crate) struct RunsRemoval(Arc<TempRunsGuard>);

impl RunsRemoval {
    pub(crate) fn of(runs: &Arc<TempRunsGuard>) -> Self {
        Self(Arc::clone(runs))
    }
}

impl Drop for RunsRemoval {
    fn drop(&mut self) {
        self.0.remove();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The spill parent, by `(env override, base)`: the override wins over
    /// `base`, `base` over the OS temp dir, and an empty override counts as
    /// unset.
    #[test]
    fn spill_parent_resolves_env_then_base_then_os_temp() {
        for (env, base, parent) in [
            (
                Some("/custom/spill"),
                Some("/base"),
                PathBuf::from("/custom/spill"),
            ),
            (None, Some("/base"), PathBuf::from("/base")),
            (Some(""), None, std::env::temp_dir()),
        ] {
            assert_eq!(
                resolve_spill_parent(env.map(std::ffi::OsString::from), base.map(Path::new)),
                parent,
                "env {env:?}, base {base:?}"
            );
        }
    }

    #[test]
    fn temp_runs_guard_honors_base_and_cleans_up() {
        // The env override outranks `base` by design, so a preset override in
        // the test environment would (correctly) redirect this spill; only
        // assert placement when it is absent.
        if std::env::var_os(SPILL_DIR_ENV).is_some() {
            return;
        }
        let base = std::env::temp_dir().join(format!("vortex_spill_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        let guard = TempRunsGuard::new(None, Some(&base));
        let dir = guard.path().to_path_buf();
        assert!(dir.starts_with(&base));
        assert!(!dir.exists(), "made with the first run, not before");
        make_run_dir(&dir).unwrap();
        assert!(dir.is_dir());
        drop(guard);
        assert!(!dir.exists());
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn temp_runs_guard_names_the_directory_after_its_output() {
        // As above: a preset override would (correctly) take the directory
        // away from `base`, so only assert where it is absent.
        if std::env::var_os(SPILL_DIR_ENV).is_some() {
            return;
        }
        let base = std::env::temp_dir().join(format!("vortex_spill_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        for (output, prefix) in [
            (Some(OsStr::new("out.vortex")), ".out.vortex.spill-"),
            (None, ".vortex-rdf.spill-"),
        ] {
            let guard = TempRunsGuard::new(output, Some(&base));
            let dir = guard.path();
            assert_eq!(dir.parent(), Some(base.as_path()), "{output:?}");
            let name = dir.file_name().unwrap().to_str().unwrap();
            let id = name
                .strip_prefix(prefix)
                .unwrap_or_else(|| panic!("{output:?}: {name} does not start with {prefix}"));
            assert!(uuid::Uuid::parse_str(id).is_ok(), "{output:?}: {name}");
        }
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn temp_runs_guard_falls_back_when_the_output_name_is_too_long() {
        // `.<output>.spill-<uuid>` is the output's length plus 44 bytes: a
        // 211-byte output makes a name of 255 bytes, as long as a file name
        // may be, and a longer one (212, and 250: 294 bytes) takes the name a
        // build without an output has.
        for (len, fits) in [(211, true), (212, false), (250, false)] {
            let output = "x".repeat(len);
            let guard = TempRunsGuard::new(Some(OsStr::new(&output)), None);
            let dir = guard.path();
            make_run_dir(dir).unwrap_or_else(|e| panic!("{len}: {e}"));
            let name = dir.file_name().unwrap().to_str().unwrap();
            let prefix = if fits {
                format!(".{output}.spill-")
            } else {
                ".vortex-rdf.spill-".to_owned()
            };
            let id = name
                .strip_prefix(prefix.as_str())
                .unwrap_or_else(|| panic!("{len}: {name} does not start with {prefix}"));
            assert!(uuid::Uuid::parse_str(id).is_ok(), "{len}: {name}");
            if fits {
                assert_eq!(name.len(), MAX_NAME_BYTES, "{len}");
            }
        }
    }

    /// A run that cannot be opened because the process is out of file
    /// descriptors (a merge opens up to 128 runs at once) says to raise the
    /// open-file limit; any other open failure names the directory only.
    #[cfg(unix)]
    #[test]
    fn spill_open_error_suggests_the_open_file_limit_when_out_of_descriptors() {
        // EMFILE and ENFILE on Linux and macOS.
        for errno in [24, 23] {
            let error = spill_open_error(
                Path::new("/spill/runs"),
                std::io::Error::from_raw_os_error(errno),
            );
            let message = error.to_string();
            assert!(
                message.contains("spill run open failed in /spill/runs: "),
                "{message}"
            );
            assert!(
                message.ends_with(
                    "; a merge opens up to 128 spill runs at once: raise the open-file limit (ulimit -n)"
                ),
                "{message}"
            );
        }
        let error = spill_open_error(Path::new("/spill/runs"), ErrorKind::NotFound.into());
        assert!(
            matches!(&error, VortexRdfError::Io(e) if e.kind() == ErrorKind::NotFound),
            "{error}"
        );
        assert!(!error.to_string().contains("ulimit"), "{error}");
    }

    /// A spill file that cannot be created or written because the process
    /// is out of file descriptors (a pass's output, made while its inputs are
    /// open) says to raise the open-file limit, not to move the spill
    /// directory.
    #[cfg(unix)]
    #[test]
    fn spill_io_error_suggests_the_open_file_limit_when_out_of_descriptors() {
        for errno in [24, 23] {
            let error = spill_io_error(
                Path::new("/spill/runs"),
                "file creation",
                std::io::Error::from_raw_os_error(errno),
            );
            let message = error.to_string();
            assert!(
                message.contains("spill run file creation failed in /spill/runs: "),
                "{message}"
            );
            assert!(
                message.ends_with(
                    "; a merge opens up to 128 spill runs at once: raise the open-file limit (ulimit -n)"
                ),
                "{message}"
            );
            assert!(!message.contains(SPILL_DIR_ENV), "{message}");
        }
    }

    #[test]
    fn spill_io_error_suggests_room_for_a_full_volume() {
        for kind in [ErrorKind::StorageFull, ErrorKind::QuotaExceeded] {
            let error = spill_io_error(Path::new("/spill/runs"), "write", kind.into());
            assert!(
                matches!(&error, VortexRdfError::Io(e) if e.kind() == kind),
                "{error}"
            );
            let message = error.to_string();
            assert!(
                message.contains("spill run write failed in /spill/runs: "),
                "{message}"
            );
            assert!(
                message.ends_with("; set VORTEX_RDF_SPILL_DIR to a directory with more room"),
                "{message}"
            );
        }
    }
}
