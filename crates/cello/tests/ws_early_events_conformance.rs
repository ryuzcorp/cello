// Modified by Ryuz Corp (Cello): early WebSocket events before accept() and
// host-selected delivery for background Facets (port of meln1k/cellDST#151).
// Apache-2.0.

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and speaks HTTP over TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! A WebSocket returned by a `fetch()` upgrade delivers nothing until the
//! caller accepts it. The peer can speak and hang up before that: workerd
//! keeps the socket OPEN, holds the greeting and the close, and dispatches
//! them after `accept()` in wire order (verified against workerd
//! 1.20261121.1: with the peer's greeting and close already read, an
//! unaccepted socket reported OPEN and `accept()` still delivered
//! `42, ready, 1000`). Cello used to dispatch them into the cell at once,
//! so an unaccepted socket lost the greeting, turned CLOSED early, and
//! never fired the close the caller subscribed to.
//!
//! The held backlog is bounded by the 32 MiB per-message cap, the same
//! limit an oversized message closes 1009 with: a message is refused only
//! when the backlog already holds the cap, so nothing one legal message
//! carries is lost before accept. A Facet's background socket takes the
//! host's delivery mode and already polled its queue at accept, so it keeps
//! the same events without this change.

mod common;

use common::{announced, cello_command, forward_announce};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/ws-early-events")
        .canonicalize()
        .expect("fixture exists")
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    for file in ["wrangler.json", "worker.js"] {
        std::fs::copy(src.join(file), dst.join(file)).expect("copy fixture");
    }
}

struct TestNode {
    child: Child,
    public: String,
}

impl TestNode {
    fn boot(project: &Path) -> Self {
        let mut child = cello_command(project, [("NO_COLOR", "1")])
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
        let lines: Arc<Mutex<Vec<String>>> = Arc::default();
        forward_announce(stderr, Arc::clone(&lines));
        let mut node = Self {
            child,
            public: String::new(),
        };
        let start = Instant::now();
        node.public = loop {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!(
                    "cello dev exited during boot: {status}: {}",
                    lines.lock().expect("announce lock").join("\n")
                );
            }
            if let Some(public) = announced(&lines, "cello listening on ") {
                if matches!(get(&public, "/"), Ok((200, _))) {
                    break public;
                }
            }
            assert!(start.elapsed() < Duration::from_secs(120), "boot deadline");
            std::thread::sleep(Duration::from_millis(200));
        };
        node
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn get(addr: &str, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .map_err(|error| format!("timeout: {error}"))?;
    let wire = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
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
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| format!("no status in {head:?}"))?;
    Ok((status, body.to_string()))
}

fn boot() -> (tempfile::TempDir, TestNode) {
    let dir = tempfile::tempdir().expect("tempdir");
    let project = dir.path().join("app");
    copy_dir(&fixture_dir(), &project);
    let node = TestNode::boot(&project);
    (dir, node)
}

fn body(node: &TestNode, path: &str) -> String {
    let (status, body) = get(&node.public, path).expect(path);
    assert_eq!(status, 200, "{path}: {body}");
    body
}

/// The cell-owned upgrade: the object accepts only after the peer greeted
/// and hung up, and nobody accepts at all in the `state` leg.
#[test]
fn a_cell_upgrade_holds_early_messages_and_close_until_accept() {
    let (_dir, node) = boot();
    assert_eq!(body(&node, "/cell?mode=echo"), "42,ready,echo,1000");
    assert_eq!(body(&node, "/cell?mode=late"), "42,ready,1000");
    // Never accepted: workerd leaves the socket OPEN and holds the close.
    assert_eq!(body(&node, "/cell?mode=state"), "state=OPEN");
}

/// Two legal 20 MiB messages sent before the caller accepts are held, and
/// the frame behind them finds the cap already held: the socket closes 1009
/// at the peer and the backlog it held is dropped, so the later `accept()`
/// has nothing to deliver. The two are paced so the host's read-ahead
/// staging drains between them: a burst is bounded there first, with 1011.
#[test]
fn a_cell_upgrade_pre_accept_backlog_over_the_message_cap_closes_1009() {
    let (_dir, node) = boot();
    assert_eq!(body(&node, "/cell?mode=overflow"), "state=CLOSED");
    let start = Instant::now();
    loop {
        let (status, codes) = get(&node.public, "/codes").expect("/codes");
        assert_eq!(status, 200, "/codes: {codes}");
        if codes.contains("\"1009\"") {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "no 1009 at the peer: {codes}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A background Facet's dial takes the host's delivery mode, so the host
/// pushes its open and frames without an isolate poll.
#[test]
fn a_background_facet_constructor_receives_host_events_without_polling() {
    let (_dir, node) = boot();
    assert_eq!(body(&node, "/greet?mode=dial"), "open,42,ready,echo,1000");
}

/// The Facet's upgrade socket is host-polled, so it queued the greeting
/// before `accept()` already and needs no buffer of its own.
#[test]
fn a_background_facet_upgrade_keeps_early_events_until_accept() {
    let (_dir, node) = boot();
    assert_eq!(body(&node, "/greet?mode=late"), "42,ready,1000");
}
