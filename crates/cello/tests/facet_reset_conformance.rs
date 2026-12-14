// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): facet reset/abort regression (cellDST v0.7.0 #17).

// A black-box runner, not node code: it boots the binary, serves the
// fixture, and polls TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! A parent Durable Object that a throwing `blockConcurrencyWhile()` resets,
//! or that `ctx.abort()` stops, takes its facets down with it, as workerd
//! does. The facet run the old instance started used to survive beside the
//! run its replacement starts: it held the facet database's write lock, so
//! the replacement's first write failed with `facet storage open failed:
//! database is locked` after the 5 s busy timeout, and the old run went on
//! running.
//!
//! The facet holds a write transaction open (it never commits), and its
//! `console.log` marker is the evidence that the lock is held: the reply to
//! the call that started the transaction waits on that transaction's write.
//! After the parent resets or aborts, the replacement's run must write at
//! once -- nothing else may hold the database.
//!
//! One `cello dev` boots the fixture. There are no fixed sleeps: every wait
//! polls an observable condition with a deadline, and the server guard kills
//! the child on every exit path.

mod common;

use common::{announced, cello_command, forward_announce, NO_EXTRA_ENV};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The facet's marker line, followed by the run's identity.
const MARKER: &str = "facet-reset held ";
/// A write the old run no longer blocks lands in milliseconds; pre-fix it
/// waited out the 5 s SQLite busy timeout and then failed.
const WRITE_DEADLINE: Duration = Duration::from_secs(3);

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/facet-reset")
        .canonicalize()
        .expect("fixture exists")
}

fn fixture_tempdir(prefix: &str) -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    match builder.tempdir_in("/dev/shm") {
        Ok(dir) => dir,
        Err(error) => {
            eprintln!("fixture tempdir fell back to disk (/dev/shm unusable: {error}");
            builder.tempdir().expect("fixture tempdir")
        }
    }
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    for file in ["wrangler.json", "worker.js"] {
        std::fs::copy(src.join(file), dst.join(file)).expect("copy fixture");
    }
}

/// A booted `cello dev` and its address. Kills the child on drop, so a
/// failing assertion cannot leak a server onto its port.
struct TestNode {
    child: Child,
    public: String,
    /// The node's stderr lines, which carry its announce lines and, with
    /// `--logs`, the Worker's console output.
    lines: Arc<Mutex<Vec<String>>>,
}

impl TestNode {
    fn boot(project: &Path) -> Self {
        let mut child = cello_command(project, NO_EXTRA_ENV)
            .arg("dev")
            .arg(project)
            .arg("--port")
            .arg("0")
            .arg("--no-watch")
            .arg("--logs")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn cello dev");
        let mut stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        // Drain stdout so a chatty child can never block on a full pipe.
        std::thread::spawn(move || {
            let mut sink = Vec::new();
            let _ = stdout.read_to_end(&mut sink);
        });
        let lines: Arc<Mutex<Vec<String>>> = Arc::default();
        forward_announce(stderr, Arc::clone(&lines));
        // The kill-on-drop guard exists before the readiness poll, so a boot
        // timeout or an early child exit cannot leak the server.
        let mut node = Self {
            child,
            public: String::new(),
            lines,
        };
        node.public = poll_until("boot", Duration::from_secs(120), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!(
                    "cello dev exited during boot: {status}: {}",
                    node.log().join("\n")
                );
            }
            let public = announced(&node.lines, "cello listening on ")?;
            if !probe(&public, "/health") {
                return None;
            }
            Some(public)
        });
        node
    }

    fn log(&self) -> Vec<String> {
        self.lines.lock().expect("log lock").clone()
    }

    /// The facet markers logged so far, in order.
    fn markers(&self) -> Vec<String> {
        self.log()
            .iter()
            .filter_map(|line| line.split_once(MARKER).map(|(_, born)| born.trim()))
            .map(str::to_string)
            .collect()
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn poll_until(
    name: &str,
    deadline: Duration,
    mut condition: impl FnMut() -> Option<String>,
) -> String {
    let start = Instant::now();
    loop {
        if let Some(done) = condition() {
            return done;
        }
        if start.elapsed() > deadline {
            panic!("{name}: condition unmet within the deadline");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Readiness probe with a short timeout: a bound-but-not-ready node holds
/// connections open, so a long read would eat the boot deadline.
fn probe(addr: &str, path: &str) -> bool {
    matches!(http_get(addr, path, Duration::from_secs(2)), Ok((200, _)))
}

fn http_get(addr: &str, path: &str, timeout: Duration) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|error| format!("timeout: {error}"))?;
    let wire = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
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

fn request(node: &TestNode, path: &str, timeout: Duration) -> (u16, String) {
    http_get(&node.public, path, timeout)
        .unwrap_or_else(|error| panic!("{path}: request failed: {error}"))
}

/// Write one value through the facet, returning `(run, value)` the facet
/// answered. Pre-fix the first write after a reset failed instead, so the
/// status is part of the answer.
fn write(node: &TestNode, value: &str) -> (u16, String, Duration) {
    let started = Instant::now();
    let (status, body) = request(
        node,
        &format!("/write?a={value}"),
        Duration::from_secs(30),
    );
    (status, body, started.elapsed())
}

/// Start the facet's held transaction and return the run that holds it. The
/// call's reply waits on the transaction's write, so the marker in the node's
/// log is the signal that the database is locked.
fn hold(node: &TestNode) -> String {
    let seen = node.markers().len();
    let addr = node.public.clone();
    std::thread::spawn(move || {
        // The reply never arrives while the transaction is open; the
        // connection stays until the node stops or the client deadline.
        let _ = http_get(&addr, "/hold", Duration::from_secs(120));
    });
    poll_until("a facet run holds its transaction", Duration::from_secs(30), || {
        node.markers().get(seen).cloned()
    })
}

/// Five writes of the replacement's run, each answered by that run at once.
fn writes_land_after(node: &TestNode, before: &str, first: usize) -> String {
    let mut run = String::new();
    for value in first..first + 5 {
        let (status, body, elapsed) = write(node, &value.to_string());
        assert_eq!(
            status, 200,
            "write {value} after the stop answered {status}: {body}"
        );
        let (born, stored) = body
            .split_once('|')
            .unwrap_or_else(|| panic!("write {value} answered {body:?}"));
        assert_eq!(stored, value.to_string(), "write {value} read back {body}");
        if run.is_empty() {
            run = born.to_string();
        } else {
            assert_eq!(born, run, "write {value} reached another run: {body}");
        }
        assert!(
            elapsed < WRITE_DEADLINE,
            "write {value} waited {elapsed:?}: the earlier run still holds the database"
        );
    }
    assert_ne!(run, before, "the replacement starts a new facet run");
    run
}

#[test]
fn a_parent_reset_and_abort_stop_its_facets() {
    let dir = fixture_tempdir("cello-facet-reset-");
    let project = dir.path().join("app");
    copy_dir(&fixture_dir(), &project);
    let node = TestNode::boot(&project);

    // The served run, and the run that holds the database.
    let (status, body, _) = write(&node, "0");
    assert_eq!(status, 200, "the first write answered {status}: {body}");
    let (born, _) = body.split_once('|').expect("run and value");
    let born = born.to_string();
    assert_eq!(hold(&node), born, "the served run is the one that holds");

    // A throwing critical section resets the parent, which must stop the
    // facet's run with it.
    let (status, body) = request(&node, "/throw", Duration::from_secs(20));
    assert_eq!(status, 500, "the block's failure answered {status}: {body}");
    let rebuilt = writes_land_after(&node, &born, 1);

    // `ctx.abort()` terminates the event that stops the parent, and the
    // facets go the same way.
    assert_eq!(hold(&node), rebuilt, "the rebuilt run holds");
    let (status, body) = request(&node, "/abort", Duration::from_secs(20));
    assert_eq!(status, 500, "the abort answered {status}: {body}");
    let _ = writes_land_after(&node, &rebuilt, 6);
}
