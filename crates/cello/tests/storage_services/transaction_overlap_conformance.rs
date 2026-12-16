// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): overlapping-transaction regression (upstream denoland/celld#325).

// A black-box runner, not node code: it boots the binary, serves the
// fixture, and polls TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! Conformance for overlapping `storage.transaction()` calls from one event
//! (upstream denoland/celld#325): two transactions started together, with a
//! third started after the first settles (`overlap-then-third`), and a
//! background job settling one transaction while the handler claims the
//! next (`background-settle`), must serialize in call order and commit --
//! every transaction `ok`, its callback run once, its write stored -- well
//! under a second, the way workerd runs the reporter's Worker (4-5 ms).
//!
//! Before the fix both modes stalled until the 30 s `blockConcurrencyWhile`
//! limit reset the object: the gate wakes waiters asynchronously without
//! transferring ownership, so the transaction started after `await` took the
//! gate synchronously ahead of the still-queued earlier one, then waited
//! inside the block for its tail while it waited outside for the gate. The
//! request here uses a 25 s read timeout, so on the broken code it fails at
//! the timeout instead of waiting out the 30 s limit plus reset.
//!
//! One `cello dev` boots the fixture per test. Each mode runs on its own
//! object (`idFromName(mode)`), so the two legs share no state. There are no
//! fixed sleeps: every wait polls an observable condition with a deadline,
//! and the server guard kills the child on every exit path.

use super::common;
use common::{announced, cello_command, forward_announce, NO_EXTRA_ENV};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/transaction-overlap")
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
        // Stderr is collected line by line: it carries the node's announce
        // lines, the only channel to its bound addresses now that the node
        // is non-dumpable (patch 0053).
        std::thread::spawn(move || {
            let mut sink = Vec::new();
            let _ = stdout.read_to_end(&mut sink);
        });
        let announced_lines: Arc<Mutex<Vec<String>>> = Arc::default();
        forward_announce(stderr, Arc::clone(&announced_lines));
        // The kill-on-drop guard exists before the readiness poll, so a
        // boot timeout or an early child exit cannot leak the server.
        let mut node = Self {
            child,
            public: String::new(),
        };
        // Readiness is the announced public address answering with the app
        // loaded. The port is ephemeral (`--port 0`): the announce line is
        // the node's own report of where it bound, so no probe-then-bind
        // race can hand us another test's node.
        node.public = poll_until("boot", Duration::from_secs(120), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!(
                    "cello dev exited during boot: {status}: {}",
                    announced_lines.lock().expect("announce lock").join("\n")
                );
            }
            let public = announced(&announced_lines, "cello listening on ")?;
            if !probe(&public, "/health") {
                return None;
            }
            Some(public)
        });
        node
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
    let start = std::time::Instant::now();
    loop {
        if let Some(done) = condition() {
            return done;
        }
        if start.elapsed() > deadline {
            panic!("{name}: condition unmet within the deadline");
        }
        std::thread::sleep(Duration::from_millis(200));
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

/// Run one overlap mode and assert workerd's shape: every transaction's
/// callback ran exactly once and settled `ok`, every write committed, all
/// well under a second. `labels` names the mode's transactions in the call
/// order they must settle in.
fn assert_mode_serializes(node: &TestNode, mode: &str, labels: &[&str]) {
    // Pre-fix this read timed out: the overlapping transactions deadlocked
    // until the 30 s block limit reset the object, so only the deadline
    // spoke.
    let (status, body) = http_get(
        &node.public,
        &format!("/?mode={mode}"),
        Duration::from_secs(25),
    )
    .unwrap_or_else(|error| panic!("{mode}: request failed: {error}"));
    assert_eq!(status, 200, "{mode}: status {status}: {body}");
    let result: serde_json::Value = serde_json::from_str(&body).expect("JSON result");
    assert_eq!(result["mode"], mode, "{result}");
    let log: Vec<&str> = result["log"]
        .as_array()
        .expect("log array")
        .iter()
        .map(|entry| entry.as_str().expect("log string"))
        .collect();
    for label in labels {
        assert_eq!(
            log.iter().filter(|entry| entry.starts_with(label)).count(),
            2,
            "{mode}: {label} ran and settled exactly once: {log:?}",
        );
        assert!(
            log.iter()
                .any(|entry| entry.starts_with(&format!("{label} ok"))),
            "{mode}: {label} settled ok, not rejected: {log:?}",
        );
    }
    // Settle order follows call order: no transaction waits on one behind it.
    // Only settlements count here; each callback run is asserted above.
    let settled: Vec<&str> = log
        .iter()
        .filter(|entry| !entry.ends_with("callback ran"))
        .map(|entry| entry.split_whitespace().next().expect("label first"))
        .collect();
    assert_eq!(
        settled, labels,
        "{mode}: transactions settled in call order: {log:?}"
    );
    for label in labels {
        assert_eq!(
            result["stored"][*label],
            format!("{label}-committed"),
            "{mode}: {label} committed its write: {result}",
        );
    }
    let ms = result["ms"].as_u64().expect("ms number");
    assert!(
        ms < 1000,
        "{mode}: completed well under a second, not at the 30 s block limit: {ms}ms: {result}",
    );
}

#[test]
fn overlap_then_third_serializes() {
    let dir = fixture_tempdir("cello-transaction-overlap-");
    let project = dir.path().join("app");
    copy_dir(&fixture_dir(), &project);
    let node = TestNode::boot(&project);
    assert_mode_serializes(&node, "overlap-then-third", &["a", "b", "c"]);
}

#[test]
fn background_settle_serializes() {
    let dir = fixture_tempdir("cello-transaction-overlap-");
    let project = dir.path().join("app");
    copy_dir(&fixture_dir(), &project);
    let node = TestNode::boot(&project);
    assert_mode_serializes(
        &node,
        "background-settle",
        &["stage", "claim-next", "settle", "rearm"],
    );
}

/// The scopes a transaction's callback hands its descendants, and the
/// readiness an enclosing block owes work it did not await. workerd's
/// transcripts, taken from the same Worker: overlaps inside one critical
/// section serialize in call order and each reads the one ahead of it, a
/// rolled-back sibling leaves its neighbours' writes, a descendant resuming
/// after its inner callback ended starts a fresh transaction, and a
/// constructor's block is not ready before both of its transactions settle,
/// and an unawaited nested transaction does not join or delay the outer commit.
/// none of these may wait for the 30 s block limit.
#[test]
fn transaction_scopes_match_workerd() {
    let dir = fixture_tempdir("cello-transaction-overlap-");
    let project = dir.path().join("app");
    copy_dir(&fixture_dir(), &project);
    let node = TestNode::boot(&project);

    let check = |mode: &str| -> serde_json::Value {
        let started = std::time::Instant::now();
        let (status, body) = http_get(
            &node.public,
            &format!("/?mode={mode}"),
            Duration::from_secs(25),
        )
        .unwrap_or_else(|error| panic!("{mode}: request failed: {error}"));
        assert_eq!(status, 200, "{mode}: status {status}: {body}");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{mode}: completed without the block limit: {:?}",
            started.elapsed()
        );
        serde_json::from_str(&body).expect("JSON result")
    };
    let log = |result: &serde_json::Value| -> Vec<String> {
        result["log"]
            .as_array()
            .expect("log array")
            .iter()
            .map(|entry| entry.as_str().expect("log string").to_string())
            .collect()
    };

    let shared = check("shared-counter");
    assert_eq!(
        log(&shared),
        ["a read 0", "a ok", "b read 1", "b ok", "c read 2", "c ok"],
        "{shared}"
    );
    assert_eq!(
        shared["stored"],
        serde_json::json!({ "a": 1, "b": 1, "c": 1, "n": 3 }),
        "{shared}"
    );

    let rollback = check("sibling-rollback");
    assert_eq!(
        log(&rollback),
        [
            "a read 0",
            "a ok",
            "b read 1",
            "b rolled back",
            "c read 1",
            "c ok"
        ],
        "{rollback}"
    );
    assert_eq!(
        rollback["stored"],
        serde_json::json!({ "a": 1, "c": 1, "n": 2 }),
        "{rollback}"
    );

    // #380: an unawaited nested transaction does not join or delay the outer
    // commit; workerd answers 11 here (1 + 2 + 8), and the deferred inner
    // transaction runs afterwards.
    let nested = check("nested");
    assert_eq!(nested["n"], 11, "{nested}");
    assert_eq!(nested["stored"], serde_json::json!({ "n": 11 }), "{nested}");
    assert!(log(&nested).is_empty(), "{nested}");

    let after = check("after-callback");
    assert!(log(&after).is_empty(), "{after}");
    assert_eq!(after["stored"], serde_json::json!({ "n": 6 }), "{after}");

    let constructor = check("constructor");
    assert_eq!(
        constructor["keys"],
        serde_json::json!(["init-a", "init-b"]),
        "{constructor}"
    );
    assert_eq!(constructor["ready"], 1, "{constructor}");
}
