use super::*;
use std::os::unix::fs::FileTypeExt as _;

fn file_type(path: &Path) -> std::fs::FileType {
    std::fs::symlink_metadata(path).unwrap().file_type()
}

/// Make a pipe at `path` with `mkfifo`; false when the tool is not there.
fn make_fifo(path: &Path) -> bool {
    std::process::Command::new("mkfifo")
        .arg(path)
        .status()
        .is_ok_and(|status| status.success())
}

async fn write_to(path: &Path) -> crate::error::Result<()> {
    crate::io::quads_stream_to_vortex_file(
        quad_stream(modular_quads(12, 3, 4)),
        path,
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await
}

/// `/dev/null` takes the store and remains a character device.
#[tokio::test]
async fn test_a_character_device_is_written_through_not_replaced() {
    let device = Path::new("/dev/null");
    write_to(device).await.unwrap();
    assert!(file_type(device).is_char_device(), "/dev/null was replaced");
}

/// A device with no room fails the write with its own I/O error, which names
/// the device.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_a_full_device_fails_the_write_with_its_io_error() {
    let error = write_to(Path::new("/dev/full"))
        .await
        .expect_err("/dev/full takes nothing");
    assert!(
        matches!(&error, VortexRdfError::Io(e)
            if e.kind() == std::io::ErrorKind::StorageFull
                && e.to_string().starts_with("write \"/dev/full\": ")),
        "{error}"
    );
}

/// A pipe is written into while a reader drains it: the reader gets a
/// whole store, and the pipe is still a pipe.
#[tokio::test]
async fn test_a_pipe_is_written_through_while_a_reader_drains_it() {
    let dir = tempfile::tempdir().unwrap();
    let fifo = dir.path().join("pipe");
    if !make_fifo(&fifo) {
        eprintln!("skipped: mkfifo is not available");
        return;
    }
    let (sender, received) = std::sync::mpsc::channel();
    let reader_path = fifo.clone();
    std::thread::spawn(move || {
        use std::io::Read as _;
        let mut bytes = Vec::new();
        let result = std::fs::File::open(&reader_path)
            .and_then(|mut pipe| pipe.read_to_end(&mut bytes))
            .map(|_| bytes);
        let _ = sender.send(result);
    });

    write_to(&fifo).await.unwrap();

    let bytes = received
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the reader saw the end of the stream")
        .unwrap();
    assert!(file_type(&fifo).is_fifo(), "the pipe was replaced");
    let store = VortexRdfStore::from_bytes(&bytes).await.unwrap();
    assert_eq!(store.size().await.unwrap(), 12);
    assert_eq!(entries(dir.path()), vec![fifo]);
}

/// A socket cannot take a store: the write is refused with an error that
/// names the path and the kinds of file a store can go to, before any
/// input is read, and the socket stays.
#[tokio::test]
async fn test_other_special_files_are_refused_and_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("socket");
    let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let polled = Arc::new(AtomicBool::new(false));

    let error = crate::io::quads_stream_to_vortex_file(
        recording_stream(polled.clone()),
        &socket,
        LayoutStrategy::Dictionary,
        vec![],
    )
    .await
    .expect_err("a socket cannot be replaced by a store");

    assert!(matches!(error, VortexRdfError::Io(_)), "{error}");
    assert!(
        error.to_string().contains(&format!("{socket:?}"))
            && error
                .to_string()
                .contains("not a regular file, a character device or a pipe"),
        "the error must name the path and say why: {error}"
    );
    assert!(!polled.load(Ordering::SeqCst), "the input was read");
    assert!(file_type(&socket).is_socket(), "the socket was replaced");
    assert_eq!(entries(dir.path()), vec![socket]);
}
