// Modified by Ryuz Corp (Cello): a second cancel() on a closed or errored
// ReadableStream is a no-op (#371). Apache-2.0.

// A black-box runner, not node code: it boots the binary, copies the
// fixture, and reads TCP with wall-clock deadlines, so the execution
// boundary's injected clock/filesystem/async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! Conformance for `ReadableStream` cancel semantics (#371).
//!
//! WHATWG Streams `ReadableStreamCancel`: a stream that is already closed
//! resolves without running the underlying source's `cancel()` again, and an
//! errored stream rejects with its stored error, also without running the
//! source. Cello's shared `__cancelStream` re-ran the source's `cancel()` on
//! every call, so cancelling a stream that had ended (or cancelling it
//! twice) re-entered application code. `fetch_stream_body_conformance` saw a
//! producer's cancel counter double when the receiver-gone watcher and the
//! upload pump both cancelled the same body; #367 guarded that one call site
//! instead of the stream.
//!
//! The fixture asserts all of it inside the isolate -- cancel after a
//! natural close, two cancels while the source's own cancel promise is
//! parked, cancel after `controller.error()`, and `reader.cancel()` after
//! `releaseLock()` -- and the test only checks that it reported no
//! failures. The same shapes are pinned against real workerd by the
//! `readable-cancel-states` case in `scripts/workerd-diff`.

use super::common;
use common::{announced, cello_command, forward_announce};
use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/stream-cancel")
        .canonicalize()
        .expect("fixture exists")
}

fn fixture_tempdir(prefix: &str) -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    match builder.tempdir_in("/dev/shm") {
        Ok(dir) => dir,
        Err(error) => {
            eprintln!("fixture tempdir fell back to disk (/dev/shm unusable: {error})");
            builder.tempdir().expect("fixture tempdir")
        }
    }
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    for entry in std::fs::read_dir(src).expect("read fixture dir") {
        let entry = entry.expect("fixture entry");
        let to = dst.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_dir(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).expect("copy fixture file");
        }
    }
}

/// A booted `cello dev` and its address. Kills the child on drop, so a
/// failing assertion cannot leak a server onto its port.
struct TestNode {
    child: Child,
    public: String,
}

impl TestNode {
    fn boot(project: &Path) -> Self {
        // Port zero: the OS assigns the worker port, so parallel boots never
        // claim the same one; discovery below learns it.
        let mut child = cello_command(project, common::NO_EXTRA_ENV)
            .arg("dev")
            .arg(project)
            .arg("--port")
            .arg("0")
            .arg("--no-watch")
            .arg("--clean")
            .arg("--logs")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn cello dev");
        let mut stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        std::thread::spawn(move || {
            let mut sink = Vec::new();
            let _ = stdout.read_to_end(&mut sink);
        });
        let announced_lines: Arc<Mutex<Vec<String>>> = Arc::default();
        forward_announce(stderr, Arc::clone(&announced_lines));
        let mut node = Self {
            child,
            public: String::new(),
        };
        // The announce line names the public address; `/health` answers once
        // the node is serving. Both waits share one deadline.
        let deadline = Instant::now() + Duration::from_secs(180);
        let public = loop {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!(
                    "cello dev exited during boot: {status}: {}",
                    announced_lines.lock().expect("announce lock").join("\n")
                );
            }
            if let Some(public) = announced(&announced_lines, "cello listening on ") {
                if probe(&public, "/health") {
                    break public;
                }
            }
            if Instant::now() > deadline {
                panic!(
                    "boot: no healthy node within the deadline: {}",
                    announced_lines.lock().expect("announce lock").join("\n")
                );
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        node.public = public;
        node
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One complete HTTP/1.1 exchange, for the fixture's JSON routes.
fn request(addr: &str, path: &str, timeout: Duration) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|error| format!("timeout: {error}"))?;
    let wire =
        format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nAccept: */*\r\n\r\n");
    stream
        .write_all(wire.as_bytes())
        .map_err(|error| format!("write: {error}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|error| format!("read: {error}"))?;
    let raw = String::from_utf8(raw).map_err(|error| format!("utf8: {error}"))?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("no header/body split in {raw:?}"))?;
    let status: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| format!("no status in {head:?}"))?;
    Ok((status, body.to_string()))
}

fn get(addr: &str, path: &str) -> Result<(u16, String), String> {
    request(addr, path, Duration::from_secs(120))
}

fn probe(addr: &str, path: &str) -> bool {
    matches!(request(addr, path, Duration::from_secs(2)), Ok((200, _)))
}

/// The in-isolate checks: cancelling a naturally closed stream resolves twice
/// without running the source; two cancels of a live stream whose source
/// cancel promise is parked resolve undefined with one source call; an
/// errored stream rejects a cancel with its stored error and runs no source
/// cancel; and a released reader refuses a cancel while the stream's own
/// cancel still runs the source once.
#[test]
fn repeated_readable_cancel_is_a_noop() {
    let dir = fixture_tempdir("cello-stream-cancel-");
    let app_project = dir.path().join("app");
    copy_dir(&fixture_dir(), &app_project);
    let node = TestNode::boot(&app_project);
    let (status, body) = get(&node.public, "/conformance").expect("conformance answers");
    assert_eq!(status, 200, "conformance failed: {body}");
    let report: Value = serde_json::from_str(&body).expect("conformance json");
    let failures: Vec<String> = report["failures"]
        .as_array()
        .expect("failures array")
        .iter()
        .map(|failure| failure.as_str().unwrap_or_default().to_string())
        .collect();
    assert!(
        failures.is_empty(),
        "ReadableStream cancel conformance failed:\n  {}",
        failures.join("\n  ")
    );
}
